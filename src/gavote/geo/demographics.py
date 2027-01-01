#!/usr/bin/env python3
"""
Build precinct-, county-, and state-level demographic JSONs for Georgia from
US Census Bureau ACS 5-Year Block Group estimates, allocated to voting precincts
using 2020 Census tabulation blocks (POP20 for person counts, HOUSING20 for
household counts) via DuckDB Spatial.

Outputs (matching frontend static/demographics/ layout):
  - demographics-precinct-{mapYear}.json
  - demographics-county-{mapYear}.json
  - demographics-state-{mapYear}.json
"""

from __future__ import annotations

import argparse
import json
import os
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd

from gavote.common.normalization import normalize_county_upper

# Georgia FIPS = 13
GA_STATE_FIPS = "13"

# ACS 5-year variable groups (each <= 50 vars per Census API limit)
ACS_GROUPS: dict[str, list[str]] = {
    "race": [
        "B03002_001E",  # Total pop
        "B03002_003E",  # White alone, not Hispanic
        "B03002_004E",  # Black alone, not Hispanic
        "B03002_006E",  # Asian alone, not Hispanic
        "B03002_012E",  # Hispanic or Latino
    ],
    "sex_age_male": [
        "B01001_002E",  # Male total
        *[f"B01001_{i:03d}E" for i in range(7, 26)],  # Male 18+ (007..025)
    ],
    "sex_age_female": [
        "B01001_026E",  # Female total
        *[f"B01001_{i:03d}E" for i in range(31, 50)],  # Female 18+ (031..049)
    ],
    "education": [
        "B15003_001E",  # Total pop 25+
        "B15003_022E",  # Bachelor's
        "B15003_023E",  # Master's
        "B15003_024E",  # Professional school
        "B15003_025E",  # Doctorate
    ],
    "income": [
        "B19001_001E",  # Total households
        *[f"B19001_{i:03d}E" for i in range(2, 18)],  # 16 household income brackets
    ],
}

# Exact B19001 bracket lower/upper dollar bounds (B19001_002E .. B19001_017E)
INCOME_BRACKETS: list[tuple[str, float, float]] = [
    ("inc_002", 0.0, 10000.0),
    ("inc_003", 10000.0, 15000.0),
    ("inc_004", 15000.0, 20000.0),
    ("inc_005", 20000.0, 25000.0),
    ("inc_006", 25000.0, 30000.0),
    ("inc_007", 30000.0, 35000.0),
    ("inc_008", 35000.0, 40000.0),
    ("inc_009", 40000.0, 45000.0),
    ("inc_010", 45000.0, 50000.0),
    ("inc_011", 50000.0, 60000.0),
    ("inc_012", 60000.0, 75000.0),
    ("inc_013", 75000.0, 100000.0),
    ("inc_014", 100000.0, 125000.0),
    ("inc_015", 125000.0, 150000.0),
    ("inc_016", 150000.0, 200000.0),
    ("inc_017", 200000.0, 250000.0),  # Open-ended $200k+; capped at $250k for interpolation
]

PERSON_COUNT_COLS = [
    "pop",
    "vap",
    "white",
    "black",
    "hispanic",
    "asian",
    "other",
    "male",
    "female",
    "age18to29",
    "age30to44",
    "age45to64",
    "age65Plus",
    "eduPop25Plus",
    "college",
]

HOUSEHOLD_COUNT_COLS = [
    "households",
    *[name for name, _, _ in INCOME_BRACKETS],
]


def load_spatial(con: duckdb.DuckDBPyConnection, ext_dir: str) -> None:
    if os.path.isdir(ext_dir):
        con.execute(f"SET extension_directory='{ext_dir}';")
    con.execute("LOAD spatial;")


def _parse_census_num(val: Any) -> float:
    if val is None or val == "":
        return 0.0
    try:
        x = float(val)
    except (TypeError, ValueError):
        return 0.0
    # Census uses large negative sentinel values (e.g. -666666666) for missing/suppressed
    return x if x >= 0 else 0.0


def _normalize_acs_var_name(col: str) -> str:
    """Normalize Census table-based SF header 'B03002_E001' -> API style 'B03002_001E'."""
    c = col.strip().upper()
    if "_" in c:
        table, code = c.split("_", 1)
        if code.startswith("E") and code[1:].isdigit():
            return f"{table}_{code[1:]}E"
    return c


def _fetch_via_summary_file(acs_year: int) -> dict[str, dict[str, float]]:
    """
    Stream official keyless Census ACS 5-Year Table-Based Summary Files (.dat)
    from www2.census.gov, retaining only Georgia Block Groups (GEO_ID prefix '1500000US13').
    """
    tables = ["b03002", "b01001", "b15003", "b19001"]
    needed_vars = {v for vs in ACS_GROUPS.values() for v in vs}
    base_url = f"https://www2.census.gov/programs-surveys/acs/summary_file/{acs_year}/table-based-SF/data/5YRData"
    ga_bg_prefix = f"1500000US{GA_STATE_FIPS}"

    merged: dict[str, dict[str, float]] = {}
    for tbl in tables:
        url = f"{base_url}/acsdt5y{acs_year}-{tbl}.dat"
        print(f"Streaming ACS {acs_year} table '{tbl.upper()}' from Census Summary File...")
        req = urllib.request.Request(url, headers={"User-Agent": "gavote-demographics/1.0"})
        with urllib.request.urlopen(req, timeout=180) as resp:
            header_line = resp.readline().decode("utf-8").strip()
            headers = [_normalize_acs_var_name(h) for h in header_line.split("|")]
            idx_geo = headers.index("GEO_ID")
            var_indices = [(h, i) for i, h in enumerate(headers) if h in needed_vars]
            if not var_indices:
                raise RuntimeError(f"No expected variables found in {url}; sample headers={headers[:10]}")

            matched_rows = 0
            for raw_line in resp:
                if not raw_line.startswith(ga_bg_prefix.encode("ascii")):
                    continue
                parts = raw_line.decode("utf-8").rstrip("\r\n").split("|")
                geo_id = parts[idx_geo]
                bg_geoid = geo_id.split("US", 1)[1]
                rec = merged.setdefault(bg_geoid, {})
                for v, idx in var_indices:
                    rec[v] = _parse_census_num(parts[idx])
                matched_rows += 1
            print(f"  -> parsed {matched_rows:,} Georgia block groups for {tbl.upper()}")
    return merged


def _fetch_via_census_api(acs_year: int, api_key: str) -> dict[str, dict[str, float]]:
    """Fetch ACS 5-Year Block Group tables for Georgia via api.census.gov (requires API key)."""
    base_url = f"https://api.census.gov/data/{acs_year}/acs/acs5"
    merged: dict[str, dict[str, float]] = {}

    for group_name, variables in ACS_GROUPS.items():
        params: list[tuple[str, str]] = [
            ("get", ",".join(variables)),
            ("for", "block group:*"),
            ("in", f"state:{GA_STATE_FIPS}"),
            ("in", "county:*"),
            ("in", "tract:*"),
            ("key", api_key),
        ]
        url = f"{base_url}?{urllib.parse.urlencode(params, safe=':,*')}"
        print(f"Fetching ACS {acs_year} group '{group_name}' ({len(variables)} vars)...")
        req = urllib.request.Request(url, headers={"User-Agent": "gavote-demographics/1.0"})
        with urllib.request.urlopen(req, timeout=90) as resp:
            raw_body = resp.read().decode("utf-8")
            if not raw_body.strip():
                raise RuntimeError(f"Empty response (HTTP {resp.status}) from Census API for {url}")
            try:
                payload = json.loads(raw_body)
            except json.JSONDecodeError as exc:
                raise RuntimeError(
                    f"Non-JSON response (HTTP {resp.status}) from {url}: {raw_body[:300]!r}"
                ) from exc

        headers: list[str] = payload[0]
        idx_state = headers.index("state")
        idx_county = headers.index("county")
        idx_tract = headers.index("tract")
        idx_bg = headers.index("block group")
        var_indices = [(v, headers.index(v)) for v in variables]

        for row in payload[1:]:
            bg_geoid = f"{row[idx_state]}{row[idx_county]}{row[idx_tract]}{row[idx_bg]}"
            rec = merged.setdefault(bg_geoid, {})
            for v, idx in var_indices:
                rec[v] = _parse_census_num(row[idx])
    return merged


def fetch_acs_block_groups(
    acs_year: int = 2024,
    api_key: str | None = None,
    cache_path: Path | None = None,
    force_refresh: bool = False,
) -> pd.DataFrame:
    """Fetch ACS 5-Year Block Group tables for Georgia (FIPS 13) and return a normalized DataFrame."""
    if cache_path and cache_path.is_file() and not force_refresh:
        print(f"Loading cached ACS {acs_year} 5-year block groups from {cache_path}")
        return pd.read_parquet(cache_path)

    if api_key:
        merged = _fetch_via_census_api(acs_year, api_key)
    else:
        merged = _fetch_via_summary_file(acs_year)

    records: list[dict[str, Any]] = []
    for bg_geoid, r in sorted(merged.items()):
        pop = r.get("B03002_001E", 0.0)
        white = r.get("B03002_003E", 0.0)
        black = r.get("B03002_004E", 0.0)
        asian = r.get("B03002_006E", 0.0)
        hispanic = r.get("B03002_012E", 0.0)
        other = max(0.0, pop - white - black - asian - hispanic)

        male = r.get("B01001_002E", 0.0)
        female = r.get("B01001_026E", 0.0)

        age_18_29 = sum(r.get(f"B01001_{i:03d}E", 0.0) for i in (*range(7, 12), *range(31, 36)))
        age_30_44 = sum(r.get(f"B01001_{i:03d}E", 0.0) for i in (*range(12, 15), *range(36, 39)))
        age_45_64 = sum(r.get(f"B01001_{i:03d}E", 0.0) for i in (*range(15, 20), *range(39, 44)))
        age_65_plus = sum(r.get(f"B01001_{i:03d}E", 0.0) for i in (*range(20, 26), *range(44, 50)))
        vap = age_18_29 + age_30_44 + age_45_64 + age_65_plus

        edu_pop_25 = r.get("B15003_001E", 0.0)
        college = sum(r.get(f"B15003_{i:03d}E", 0.0) for i in (22, 23, 24, 25))

        rec: dict[str, Any] = {
            "bg_geoid": bg_geoid,
            "pop": pop,
            "vap": vap,
            "white": white,
            "black": black,
            "hispanic": hispanic,
            "asian": asian,
            "other": other,
            "male": male,
            "female": female,
            "age18to29": age_18_29,
            "age30to44": age_30_44,
            "age45to64": age_45_64,
            "age65Plus": age_65_plus,
            "eduPop25Plus": edu_pop_25,
            "college": college,
            "households": r.get("B19001_001E", 0.0),
        }
        for col, _, _ in INCOME_BRACKETS:
            suffix = col.split("_")[1]
            rec[col] = r.get(f"B19001_{suffix}E", 0.0)
        records.append(rec)

    df = pd.DataFrame(records)
    if cache_path:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(cache_path, index=False)
        print(f"Cached {len(df):,} Georgia block groups to {cache_path}")
    return df


def interpolate_median_income(bracket_counts: list[float] | np.ndarray) -> int | None:
    """Compute linear-interpolated median household income from the 16 ACS B19001 brackets."""
    counts = np.asarray(bracket_counts, dtype=np.float64)
    total = float(np.sum(counts))
    if total <= 0:
        return None
    half = total / 2.0
    cum = 0.0
    for count, (_, lo, hi) in zip(counts, INCOME_BRACKETS, strict=True):
        if count <= 0:
            continue
        if cum + count >= half:
            frac = (half - cum) / count
            return int(round(lo + frac * (hi - lo)))
        cum += count
    return int(round(INCOME_BRACKETS[-1][1]))


def build_bg_to_precinct_weights(
    con: duckdb.DuckDBPyConnection,
    precinct_shp_path: str,
    census_blocks_path: str,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Map every 2020 Census block interior point to a voting precinct polygon (using ST_Within,
    falling back to nearest precinct within the same county for edge/water slivers) and compute
    Block Group -> Precinct weights based on POP20 and HOUSING20.

    Returns:
      - weights_df: columns (bg_geoid, county, precinct, pop_weight, housing_weight)
      - precincts_df: all distinct (county, precinct) pairs from the precinct shapefile
    """
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _precincts AS
        SELECT
            UPPER(TRIM(CAST(CTYNAME AS VARCHAR))) AS county_raw,
            UPPER(TRIM(CAST(PRECINCT_I AS VARCHAR))) AS precinct,
            ANY_VALUE(LPAD(CAST(FIPS2 AS VARCHAR), 3, '0')) AS county_fips3,
            ST_Union_Agg(ST_MakeValid(geom)) AS geom
        FROM ST_Read('{precinct_shp_path}')
        WHERE CTYNAME IS NOT NULL AND PRECINCT_I IS NOT NULL
        GROUP BY 1, 2
        """
    )

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _blocks AS
        SELECT
            CAST(GEOID20 AS VARCHAR) AS block_geoid,
            LEFT(CAST(GEOID20 AS VARCHAR), 12) AS bg_geoid,
            LPAD(CAST(COUNTYFP20 AS VARCHAR), 3, '0') AS county_fips3,
            CAST(POP20 AS DOUBLE) AS pop20,
            CAST(HOUSING20 AS DOUBLE) AS housing20,
            ST_Point(CAST(INTPTLON20 AS DOUBLE), CAST(INTPTLAT20 AS DOUBLE)) AS pt
        FROM ST_Read('{census_blocks_path}')
        WHERE POP20 > 0 OR HOUSING20 > 0
        """
    )

    # 1. Exact point-in-polygon within same county FIPS
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _block_matched AS
        SELECT
            b.block_geoid,
            b.bg_geoid,
            p.county_raw,
            p.precinct,
            b.pop20,
            b.housing20
        FROM _blocks b
        JOIN _precincts p
          ON b.county_fips3 = p.county_fips3
         AND ST_Within(b.pt, p.geom)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY b.block_geoid ORDER BY p.precinct) = 1
        """
    )

    # 2. Nearest same-county precinct fallback for any boundary-sliver blocks
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _block_fallback AS
        SELECT
            b.block_geoid,
            b.bg_geoid,
            p.county_raw,
            p.precinct,
            b.pop20,
            b.housing20
        FROM _blocks b
        JOIN _precincts p ON b.county_fips3 = p.county_fips3
        WHERE b.block_geoid NOT IN (SELECT block_geoid FROM _block_matched)
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY b.block_geoid
            ORDER BY ST_Distance(b.pt, p.geom) ASC, p.precinct ASC
        ) = 1
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _block_all AS
        SELECT * FROM _block_matched
        UNION ALL
        SELECT * FROM _block_fallback
        """
    )

    weights_df = con.execute(
        """
        WITH bg_prec AS (
            SELECT
                bg_geoid,
                county_raw,
                precinct,
                SUM(pop20) AS pop_overlap,
                SUM(housing20) AS housing_overlap
            FROM _block_all
            GROUP BY 1, 2, 3
        ),
        bg_tot AS (
            SELECT
                bg_geoid,
                SUM(pop_overlap) AS bg_pop,
                SUM(housing_overlap) AS bg_housing,
                COUNT(*) AS n_precincts
            FROM bg_prec
            GROUP BY 1
        )
        SELECT
            bp.bg_geoid,
            bp.county_raw,
            bp.precinct,
            CASE
                WHEN bt.bg_pop > 0 THEN bp.pop_overlap / bt.bg_pop
                WHEN bt.bg_housing > 0 THEN bp.housing_overlap / bt.bg_housing
                ELSE 1.0 / bt.n_precincts
            END AS pop_weight,
            CASE
                WHEN bt.bg_housing > 0 THEN bp.housing_overlap / bt.bg_housing
                WHEN bt.bg_pop > 0 THEN bp.pop_overlap / bt.bg_pop
                ELSE 1.0 / bt.n_precincts
            END AS housing_weight
        FROM bg_prec bp
        JOIN bg_tot bt USING (bg_geoid)
        """
    ).fetchdf()

    precincts_df = con.execute(
        "SELECT county_raw, precinct FROM _precincts ORDER BY 1, 2"
    ).fetchdf()

    weights_df["county"] = weights_df["county_raw"].map(normalize_county_upper)
    precincts_df["county"] = precincts_df["county_raw"].map(normalize_county_upper)
    return weights_df[["bg_geoid", "county", "precinct", "pop_weight", "housing_weight"]], precincts_df[
        ["county", "precinct"]
    ]


def _format_output_row(
    row: pd.Series,
    *,
    row_id: str,
    county: str | None = None,
    precinct: str | None = None,
    ctyname: str | None = None,
    source: str,
) -> dict[str, Any]:
    out: dict[str, Any] = {"id": row_id}
    if county is not None:
        out["county"] = county
    if ctyname is not None:
        out["CTYNAME"] = ctyname
    if precinct is not None:
        out["precinct"] = precinct

    for col in PERSON_COUNT_COLS:
        out[col] = int(round(float(row[col])))
    out["households"] = int(round(float(row["households"])))

    brackets = [float(row[col]) for col, _, _ in INCOME_BRACKETS]
    median_inc = interpolate_median_income(brackets)
    if median_inc is not None:
        out["medianIncome"] = median_inc
    out["source"] = source
    return out


def allocate_demographics(
    acs_df: pd.DataFrame,
    weights_df: pd.DataFrame,
    precincts_df: pd.DataFrame,
    source_label: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Allocate ACS block-group counts to precincts, counties, and state."""
    joined = weights_df.merge(acs_df, on="bg_geoid", how="inner")

    weighted = pd.DataFrame(
        {
            "county": joined["county"],
            "precinct": joined["precinct"],
        }
    )
    for col in PERSON_COUNT_COLS:
        weighted[col] = joined[col] * joined["pop_weight"]
    for col in HOUSEHOLD_COUNT_COLS:
        weighted[col] = joined[col] * joined["housing_weight"]

    all_count_cols = PERSON_COUNT_COLS + HOUSEHOLD_COUNT_COLS

    # 1. Precinct-level (preserve every shapefile precinct, zero-filling unpopulated ones)
    prec_agg = weighted.groupby(["county", "precinct"], as_index=False)[all_count_cols].sum()
    prec_full = precincts_df.merge(prec_agg, on=["county", "precinct"], how="left").fillna(0.0)
    prec_rows = [
        _format_output_row(
            r,
            row_id=f"{r['county']}##{r['precinct']}",
            county=str(r["county"]),
            precinct=str(r["precinct"]),
            source=source_label,
        )
        for _, r in prec_full.iterrows()
    ]

    # 2. County-level
    county_agg = weighted.groupby("county", as_index=False)[all_count_cols].sum().sort_values("county")
    county_rows = [
        _format_output_row(
            r,
            row_id=str(r["county"]),
            county=str(r["county"]),
            ctyname=str(r["county"]),
            source=source_label,
        )
        for _, r in county_agg.iterrows()
    ]

    # 3. State-level
    state_series = weighted[all_count_cols].sum()
    state_rows = [
        _format_output_row(
            state_series,
            row_id="GA",
            county="GA",
            ctyname="GA",
            source=source_label,
        )
    ]
    return prec_rows, county_rows, state_rows


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="gavote demographics",
        description="Build Census ACS 5-year precinct/county/state demographic JSONs for the GA map.",
    )
    parser.add_argument("--mapYear", default="2024", help="Target precinct shapefile year (default: 2024)")
    parser.add_argument("--acsYear", type=int, default=2024, help="ACS 5-year vintage year (default: 2024)")
    parser.add_argument(
        "--precinctShapefile",
        default="data/geojson/precincts/2024/GaPrec_2024-Website-Shapefile.shp",
        help="Path to target precinct shapefile",
    )
    parser.add_argument(
        "--censusBlocks",
        default="data/geojson/census/tl_2023_13_tabblock20.shp",
        help="Path to Georgia 2020 Census tabulation blocks shapefile",
    )
    parser.add_argument(
        "--outDir",
        default="data/frontend/demographics",
        help="Output directory for demographic JSON files",
    )
    parser.add_argument(
        "--cacheFile",
        default=None,
        help="Optional parquet cache path for raw ACS block group data",
    )
    parser.add_argument("--refresh", action="store_true", help="Re-fetch ACS data even if cache exists")
    parser.add_argument(
        "--fetch-only",
        action="store_true",
        help="Only fetch and cache ACS block-group parquet without running spatial allocation",
    )
    parser.add_argument(
        "--apiKey",
        default=os.environ.get("CENSUS_API_KEY"),
        help="Optional US Census API key (or set CENSUS_API_KEY)",
    )
    parser.add_argument(
        "--extDir",
        default=".duckdb_extensions",
        help="Local DuckDB extensions directory",
    )
    args = parser.parse_args(argv)

    cache_path = Path(args.cacheFile or f"data/geojson/census/acs5_{args.acsYear}_ga_bg.parquet")
    acs_df = fetch_acs_block_groups(
        acs_year=args.acsYear,
        api_key=args.apiKey,
        cache_path=cache_path,
        force_refresh=args.refresh,
    )
    if args.fetch_only:
        return

    con = duckdb.connect()
    load_spatial(con, args.extDir)
    print(f"Building block-group -> {args.mapYear} precinct weights via DuckDB Spatial...")
    weights_df, precincts_df = build_bg_to_precinct_weights(
        con,
        precinct_shp_path=args.precinctShapefile,
        census_blocks_path=args.censusBlocks,
    )

    source_label = f"ACS 5-Year ({args.acsYear - 4}-{args.acsYear})"
    prec_rows, county_rows, state_rows = allocate_demographics(
        acs_df, weights_df, precincts_df, source_label=source_label
    )

    out_dir = Path(args.outDir)
    out_dir.mkdir(parents=True, exist_ok=True)

    outputs = [
        (out_dir / f"demographics-precinct-{args.mapYear}.json", prec_rows),
        (out_dir / f"demographics-county-{args.mapYear}.json", county_rows),
        (out_dir / f"demographics-state-{args.mapYear}.json", state_rows),
    ]
    for path, rows in outputs:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(rows, f, separators=(",", ":"))
        print(f"Wrote {len(rows):,} records -> {path}")

    by_county_dir = out_dir / "byCounty"
    by_county_dir.mkdir(parents=True, exist_ok=True)
    prec_by_county: dict[str, list[dict[str, Any]]] = {}
    for row in prec_rows:
        county = str(row.get("county") or "").strip()
        if not county or county == "FAKECOUNTY":
            continue
        prec_by_county.setdefault(county, []).append(row)
    for county, rows in sorted(prec_by_county.items()):
        county_path = by_county_dir / f"demographics-precinct-{args.mapYear}-{county}.json"
        with open(county_path, "w", encoding="utf-8") as f:
            json.dump(rows, f, separators=(",", ":"))
    print(f"Wrote {len(prec_by_county)} per-county demographic files -> {by_county_dir}")

    st = state_rows[0]
    pop = st["pop"]
    print(
        f"\nStatewide {source_label} sanity check: "
        f"pop={pop:,}, vap={st['vap']:,} ({st['vap']/pop*100:.1f}%), "
        f"white={st['white']/pop*100:.1f}%, black={st['black']/pop*100:.1f}%, "
        f"hispanic={st['hispanic']/pop*100:.1f}%, asian={st['asian']/pop*100:.1f}%, "
        f"college(25+)={st['college']/st['eduPop25Plus']*100:.1f}%, "
        f"medianIncome=${st.get('medianIncome', 0):,}"
    )


if __name__ == "__main__":
    main()
