#!/usr/bin/env python3
"""
Map election results or absentee precinct codes/names to same-year Georgia
precinct shapefile IDs.

Source precinct shapefiles come from the Georgia Legislative and Congressional
Reapportionment Office: https://www.legis.ga.gov/joint-office/reapportionment
"""

from __future__ import annotations

import argparse
import glob
import os
import sys

import duckdb
import pandas as pd

from gavote.common.config import get_project_root
from gavote.common.normalization import (
    load_map_precinct_index,
    match_precinct,
    normalize_county_upper,
)


def find_manual_overrides_file(race: str, race_year: str, map_year: str) -> str | None:
    """Locate a year-specific manual precinct override CSV (config/ first, then data/)."""
    filename = f"{race}_map_{map_year}_ids_manual.csv"
    candidates = [
        str(get_project_root() / "config" / "precinct_overrides" / filename),
        f"data/electionResults/{race_year}/{filename}",
    ]
    for path in candidates:
        if os.path.isfile(path):
            return path
    return None


def map_results_precincts(
    race: str,
    *,
    race_year: str | None = None,
    map_year: str = "2024",
    county_filter: str | None = None,
) -> str:
    effective_race_year = race_year if isinstance(race_year, str) else race

    election_results_path = f"data/electionResults/{effective_race_year}/{race}.csv"
    if not os.path.isfile(election_results_path):
        raise FileNotFoundError(f"Election File Doesn't Exist: {election_results_path}")

    election_results = pd.read_csv(election_results_path, low_memory=False)
    county_precincts = election_results[["county", "precinct"]].dropna().drop_duplicates()
    county_precincts["county"] = county_precincts["county"].apply(normalize_county_upper)
    county_precincts["precinct"] = county_precincts["precinct"].astype(str)
    if county_filter:
        county_precincts = county_precincts[
            county_precincts["county"] == normalize_county_upper(county_filter)
        ]

    map_csv = f"data/geojson/precincts/{map_year}_simple/GA_precincts_id_to_name.csv"
    county_index = load_map_precinct_index(map_csv)

    manual_path = find_manual_overrides_file(race, effective_race_year, map_year)
    manual_lookup: dict[tuple[str, str], str] = {}
    if manual_path:
        manual_df = pd.read_csv(manual_path, dtype={"precinct": "string"})
        if len(manual_df) > 0:
            for _, row in manual_df.iterrows():
                c = normalize_county_upper(str(row["county"]))
                er_name = str(row["electionResultsPrecinctName"])
                manual_lookup[(c, er_name)] = str(row["precinct"]).upper().strip()

    out_path = f"data/electionResults/{effective_race_year}/{race}_map_{map_year}_ids.csv"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)

    with open(out_path, "w", encoding="utf-8") as f:
        f.write("county,precinct,mapPrecinctName,electionResultsPrecinctName,score\n")
        for county in county_precincts["county"].unique().tolist():
            if county not in county_index:
                continue
            idx = county_index[county]
            precincts_in_county = county_precincts[county_precincts["county"] == county][
                "precinct"
            ].tolist()
            for precinct in precincts_in_county:
                matched = match_precinct(
                    precinct,
                    idx,
                    manual_override_id=manual_lookup.get((county, precinct)),
                    match_leading_token_nozero=False,
                    fuzzy_match_id_fallback=False,
                    unmatched_id="??",
                )
                safe_map_label = matched.map_label.replace('"', '""')
                safe_er_name = precinct.replace('"', '""')
                line = (
                    f'{county},{matched.precinct_id},"{safe_map_label}",'
                    f'"{safe_er_name}",{matched.score:.2f}'
                )
                f.write(line + "\n")
                if matched.score < 85:
                    print(line)

    return out_path


def collect_absentee_precincts(absentee_dir: str) -> list[tuple[str, str]]:
    csv_files = sorted(glob.glob(os.path.join(absentee_dir, "*.csv")))
    if len(csv_files) > 1:
        csv_files = [f for f in csv_files if os.path.basename(f).upper() != "STATEWIDE.CSV"]
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {absentee_dir}")

    con = duckdb.connect()
    rows = con.execute(
        """
        SELECT DISTINCT
            CASE
                WHEN UPPER(TRIM(County)) LIKE 'BENHILL%' THEN 'BEN HILL'
                WHEN UPPER(TRIM(County)) LIKE 'JEFFDAVIS%' THEN 'JEFF DAVIS'
                ELSE UPPER(TRIM(County))
            END AS county,
            CAST("County Precinct" AS VARCHAR) AS raw_precinct
        FROM read_csv(?, all_varchar=true, ignore_errors=true)
        WHERE "Ballot Status" = 'A'
          AND "County Precinct" IS NOT NULL
          AND TRIM(CAST("County Precinct" AS VARCHAR)) <> ''
        ORDER BY 1, 2
        """,
        [csv_files],
    ).fetchall()
    return rows


def map_absentee_precincts(
    election: str,
    *,
    absentee_dir: str,
    map_year: str = "2024",
    out_file: str | None = None,
) -> str:
    map_csv = f"data/geojson/precincts/{map_year}_simple/GA_precincts_id_to_name.csv"
    county_index = load_map_precinct_index(map_csv)
    pairs = collect_absentee_precincts(absentee_dir)

    resolved_out = (
        out_file or f"data/absenteeSummary/{election}/{election}_map_{map_year}_ids.csv"
    )
    os.makedirs(os.path.dirname(resolved_out), exist_ok=True)

    ge95 = 0
    ge85 = 0
    lt85 = 0
    with open(resolved_out, "w", encoding="utf-8") as f:
        f.write("county,precinct,absenteePrecinct,score\n")
        for county, raw_p in pairs:
            if county not in county_index:
                continue
            matched = match_precinct(
                raw_p,
                county_index[county],
                match_leading_token_nozero=True,
                fuzzy_match_id_fallback=True,
                unmatched_id=raw_p.strip().upper(),
            )
            if matched.score >= 95:
                ge95 += 1
            if matched.score >= 85:
                ge85 += 1
            else:
                lt85 += 1

            safe_raw = raw_p.replace('"', '""')
            f.write(f'{county},{matched.precinct_id},"{safe_raw}",{matched.score:.2f}\n')

    total = len(pairs)
    pct95 = (100 * ge95 / total) if total else 0.0
    pct85 = (100 * ge85 / total) if total else 0.0
    print(
        f"{election:20s} -> {map_year}: total={total:4d} | "
        f">=95: {ge95:4d} ({pct95:5.1f}%) | "
        f">=85: {ge85:4d} ({pct85:5.1f}%) | <85: {lt85:3d} -> {resolved_out}"
    )
    return resolved_out


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gavote map",
        description="Map election results or absentee precincts to Georgia shapefile IDs.",
    )
    subparsers = parser.add_subparsers(dest="target", required=True)

    p_res = subparsers.add_parser(
        "results",
        help="Map election result precinct names to shapefile precinct IDs",
    )
    p_res.add_argument("race")
    p_res.add_argument("--raceYear", help="the year of the election")
    p_res.add_argument("--mapYear", default="2024", help="specifies the precinct shapefile year")
    p_res.add_argument("--county", help="specifies the county")

    p_abs = subparsers.add_parser(
        "absentee",
        help="Map absentee County Precinct values to shapefile precinct IDs",
    )
    p_abs.add_argument("election", help="Election name (e.g., 2024_general)")
    p_abs.add_argument(
        "--absenteeDir",
        required=True,
        help="Directory containing raw absentee CSV files",
    )
    p_abs.add_argument("--mapYear", default="2024", help="Precinct shapefile year to match against")
    p_abs.add_argument(
        "--outFile",
        help="Output CSV path (defaults to data/absenteeSummary/<election>/<election>_map_<mapYear>_ids.csv)",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.target == "results":
            map_results_precincts(
                args.race,
                race_year=args.raceYear,
                map_year=args.mapYear,
                county_filter=args.county,
            )
        elif args.target == "absentee":
            map_absentee_precincts(
                args.election,
                absentee_dir=args.absenteeDir,
                map_year=args.mapYear,
                out_file=args.outFile,
            )
    except FileNotFoundError as exc:
        print(exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
