"""DuckDB voter history processing, cleaning, and DynamoDB export pipeline."""

from __future__ import annotations

import argparse
import glob
import gzip
import json
import os
import shutil
from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from gavote.common.config import find_excludes_file, load_elections
from gavote.common.duck import connect_duckdb
from gavote.voter_history.normalize import (
    extract_zip5,
    normalize_city_deterministic,
    normalize_county,
    normalize_person_name,
    normalize_street_deterministic,
)

VOTER_PROFILES_OUTPUT = "data/votehistory/dataVoters.parquet"
VOTER_PROFILES_OUTPUT_TMP = "data/votehistory/dataVoters_tmp.parquet"
VOTER_PROFILES_CLEAN_OUTPUT = "data/votehistory/dataVoters_clean.parquet"
VOTER_HISTORY_PARQUET = "data/votehistory/data.parquet"
OVERRIDES_DIR = "data/voterHistory_overrides"


def _parquet_glob(path: str) -> str:
    return os.path.join(path, "**", "*.parquet") if os.path.isdir(path) else path


def _load_exclude_ids() -> list[int]:
    excludes_path = find_excludes_file()
    if not excludes_path.exists():
        return []
    with open(excludes_path, encoding="utf-8") as f:
        return [int(line.strip()) for line in f if line.strip()]


def _write_partitioned_parquet(
    con: duckdb.DuckDBPyConnection,
    sql_select: str,
    dest_dir: str,
    partition_col: str,
    *,
    dynamic_overwrite: bool = False,
) -> None:
    tmp_dir = f"{dest_dir}_tmp"
    if os.path.exists(tmp_dir):
        shutil.rmtree(tmp_dir)
    os.makedirs(tmp_dir, exist_ok=True)
    con.execute(
        f"COPY ({sql_select}) TO '{tmp_dir}' "
        f"(FORMAT PARQUET, PARTITION_BY ({partition_col}), OVERWRITE_OR_IGNORE)"
    )

    if dynamic_overwrite and os.path.exists(dest_dir):
        for entry in os.listdir(tmp_dir):
            src_part = os.path.join(tmp_dir, entry)
            dst_part = os.path.join(dest_dir, entry)
            if os.path.isdir(src_part):
                if os.path.exists(dst_part):
                    shutil.rmtree(dst_part)
                shutil.move(src_part, dst_part)
        shutil.rmtree(tmp_dir)
    else:
        if os.path.exists(dest_dir):
            shutil.rmtree(dest_dir)
        shutil.move(tmp_dir, dest_dir)


def _register_distinct_transform(
    con: duckdb.DuckDBPyConnection,
    source_table: str,
    col: str,
    fn: Callable[[str | None], str | None],
    map_table_name: str,
) -> None:
    """Apply a Python normalizer once per distinct value and register a DuckDB Arrow lookup table."""
    raw_vals = [
        r[0]
        for r in con.execute(
            f'SELECT DISTINCT "{col}" FROM {source_table} WHERE "{col}" IS NOT NULL'
        ).fetchall()
    ]
    mapped_vals = [fn(v) for v in raw_vals]
    tbl = pa.table(
        {
            "raw_val": pa.array(raw_vals, type=pa.string()),
            "norm_val": pa.array(mapped_vals, type=pa.string()),
        }
    )
    con.register(map_table_name, tbl)


def _initcap(val: str | None) -> str | None:
    if val is None:
        return None
    return val.title()


def build_voter_profiles_from_absentee(con: duckdb.DuckDBPyConnection, incremental: bool = False) -> None:
    """Build voter profiles from absentee data files using DuckDB."""
    elections = [
        e for e in load_elections() if e.voter_history_priority is not None and e.absentee_files
    ]
    elections.sort(key=lambda e: e.voter_history_priority or 0.0, reverse=True)

    union_parts: list[str] = []
    params: list[Any] = []
    for election in elections:
        if incremental and not election.voter_history_new:
            continue
        files = sorted(glob.glob(os.path.join(election.absentee_files, "*.csv")))
        if not files:
            continue
        union_parts.append(
            """
            SELECT
                TRY_CAST("Voter Registration #" AS INTEGER) AS id,
                CAST(? AS DOUBLE) AS absenteeDataYear,
                TRIM(CAST("Last Name" AS VARCHAR)) AS lastName,
                TRIM(CAST("First Name" AS VARCHAR)) AS firstName,
                TRIM(CAST("Middle Name" AS VARCHAR)) AS middleName,
                TRIM(CAST("Suffix" AS VARCHAR)) AS "Suffix",
                TRIM(CAST("Street #" AS VARCHAR)) AS streetNumber,
                TRIM(CAST("Street Name" AS VARCHAR)) AS streetName,
                TRIM(CAST("Apt/Unit" AS VARCHAR)) AS "Apt/Unit",
                TRIM(CAST("City" AS VARCHAR)) AS city,
                TRIM(CAST("State" AS VARCHAR)) AS state,
                TRIM(CAST("Zip Code" AS VARCHAR)) AS zip,
                TRIM(CAST(COALESCE("CountyName", "County") AS VARCHAR)) AS countyCurrent
            FROM read_csv(?, delim=',', quote='"', escape='"', header=true, all_varchar=true, ignore_errors=true, union_by_name=true)
            """
        )
        params.extend([float(election.voter_history_priority), files])

    if incremental and not union_parts:
        print("No new absentee files found since last run, skipping voter profile rebuild.")
        return

    con.execute(f"CREATE OR REPLACE TEMP TABLE _vp_new AS {' UNION ALL '.join(union_parts)}", params)

    # Apply initcap once per distinct value on display columns
    initcap_cols = ("firstName", "middleName", "lastName", "streetName", "city", "zip", "countyCurrent")
    for col in initcap_cols:
        _register_distinct_transform(con, "_vp_new", col, _initcap, f"_ic_{col}")

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _vp_formatted AS
        SELECT
            n.id,
            n.absenteeDataYear,
            ic_ln.norm_val AS lastName,
            ic_fn.norm_val AS firstName,
            ic_mn.norm_val AS middleName,
            n."Suffix",
            n.streetNumber,
            ic_sn.norm_val AS streetName,
            n."Apt/Unit",
            ic_ct.norm_val AS city,
            n.state,
            ic_zp.norm_val AS zip,
            ic_cc.norm_val AS countyCurrent
        FROM _vp_new n
        LEFT JOIN _ic_lastName ic_ln ON n.lastName = ic_ln.raw_val
        LEFT JOIN _ic_firstName ic_fn ON n.firstName = ic_fn.raw_val
        LEFT JOIN _ic_middleName ic_mn ON n.middleName = ic_mn.raw_val
        LEFT JOIN _ic_streetName ic_sn ON n.streetName = ic_sn.raw_val
        LEFT JOIN _ic_city ic_ct ON n.city = ic_ct.raw_val
        LEFT JOIN _ic_zip ic_zp ON n.zip = ic_zp.raw_val
        LEFT JOIN _ic_countyCurrent ic_cc ON n.countyCurrent = ic_cc.raw_val
        """
    )

    if incremental and os.path.exists(VOTER_PROFILES_OUTPUT):
        existing_glob = _parquet_glob(VOTER_PROFILES_OUTPUT)
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _vp_combined AS
            SELECT * FROM _vp_formatted
            UNION ALL BY NAME
            SELECT * FROM read_parquet('{existing_glob}', hive_partitioning=true, union_by_name=true)
            """
        )
        src_table = "_vp_combined"
    else:
        src_table = "_vp_formatted"

    dedup_sql = f"""
        SELECT * FROM {src_table}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY id
            ORDER BY
                absenteeDataYear DESC NULLS LAST,
                countyCurrent ASC NULLS LAST,
                city ASC NULLS LAST,
                streetName ASC NULLS LAST
        ) = 1
    """
    _write_partitioned_parquet(con, dedup_sql, VOTER_PROFILES_OUTPUT, "countyCurrent")
    print(f"Wrote voter profiles to {VOTER_PROFILES_OUTPUT}")


def load_voter_history_pre2023_to_parquet(con: duckdb.DuckDBPyConnection) -> None:
    expected_columns = [
        "County Number",
        "Registration Number",
        "Election Date",
        "Election Type",
        "Party",
        "Absentee",
        "Provisional",
        "Supplemental",
    ]
    files = sorted(glob.glob("data/votehistory/data/*.csv"))
    if not files:
        raise FileNotFoundError("No CSV files found in data/votehistory/data/*.csv")

    union_parts: list[str] = []
    params: list[Any] = []
    for file in files:
        cols = [
            r[0]
            for r in con.execute(
                "DESCRIBE SELECT * FROM read_csv(?, delim=',', quote='\"', escape='\"', header=true, all_varchar=true, ignore_errors=true)",
                [file],
            ).fetchall()
        ]
        missing = [c for c in expected_columns if c not in cols]
        if missing:
            raise ValueError(f"{file} is missing expected column(s): {missing}")

        union_parts.append(
            """
            SELECT
                TRY_CAST(TRIM("County Number") AS INTEGER) AS county,
                TRY_CAST(TRIM("Registration Number") AS INTEGER) AS id,
                TRY_STRPTIME(TRIM("Election Date"), '%Y%m%d')::DATE AS election,
                TRY_CAST(TRIM("Election Type") AS INTEGER) AS "Election Type",
                TRIM("Party") AS party,
                (TRIM("Absentee") = 'Y') AS absentee,
                (TRIM("Provisional") = 'Y') AS provisional,
                (TRIM("Supplemental") = 'Y') AS supplemental
            FROM read_csv(?, delim=',', quote='"', escape='"', header=true, all_varchar=true, ignore_errors=true)
            """
        )
        params.append(file)

    con.execute(f"CREATE OR REPLACE TEMP TABLE _vh_pre2023 AS {' UNION ALL '.join(union_parts)}", params)
    _write_partitioned_parquet(con, "SELECT * FROM _vh_pre2023", VOTER_HISTORY_PARQUET, "election")
    print(f"Wrote pre-2023 voter history to {VOTER_HISTORY_PARQUET}")


def load_voter_history_2023_to_parquet(con: duckdb.DuckDBPyConnection) -> None:
    expected_columns = [
        "County Name",
        "Voter Registration Number",
        "Election Date",
        "Election Type",
        "Party",
        "Ballot Style",
        "Absentee",
        "Provisional",
        "Supplemental",
    ]
    files = sorted(glob.glob("data/votehistory/data/*.csv"))
    if not files:
        raise FileNotFoundError("No CSV files found in data/votehistory/data/*.csv")

    union_parts: list[str] = []
    params: list[Any] = []
    for file in files:
        cols = [
            r[0]
            for r in con.execute(
                "DESCRIBE SELECT * FROM read_csv(?, delim=',', quote='\"', escape='\"', header=true, all_varchar=true, ignore_errors=true)",
                [file],
            ).fetchall()
        ]
        missing = [c for c in expected_columns if c not in cols]
        if missing:
            raise ValueError(f"{file} is missing expected column(s): {missing}")

        union_parts.append(
            """
            SELECT
                TRIM("County Name") AS "County Name",
                TRY_CAST(TRIM("Voter Registration Number") AS INTEGER) AS id,
                TRY_STRPTIME(TRIM("Election Date"), '%m/%d/%Y')::DATE AS election,
                TRIM("Election Type") AS "Election Type Description",
                CASE
                    WHEN TRIM("Party") = 'DEMOCRAT' THEN 'D'
                    WHEN TRIM("Party") = 'REPUBLICAN' THEN 'R'
                    ELSE ''
                END AS party,
                TRIM("Ballot Style") AS "Ballot Style",
                (TRIM("Absentee") = 'Y') AS absentee,
                (TRIM("Provisional") = 'Y') AS provisional,
                (TRIM("Supplemental") = 'Y') AS supplemental
            FROM read_csv(?, delim=',', quote='"', escape='"', header=true, all_varchar=true, ignore_errors=true)
            """
        )
        params.append(file)

    con.execute(f"CREATE OR REPLACE TEMP TABLE _vh_2023 AS {' UNION ALL '.join(union_parts)}", params)
    _write_partitioned_parquet(
        con,
        "SELECT * FROM _vh_2023",
        VOTER_HISTORY_PARQUET,
        "election",
        dynamic_overwrite=True,
    )
    print(f"Updated 2023+ voter history partitions in {VOTER_HISTORY_PARQUET}")


def clean_voter_profiles(
    con: duckdb.DuckDBPyConnection,
    overrides_dir: str = OVERRIDES_DIR,
) -> None:
    """Apply Tier 1 (deterministic), Tier 2 (TIGER/ZIP), and Tier 3 (fuzzy) overrides."""
    raw_glob = _parquet_glob(VOTER_PROFILES_OUTPUT)
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _vp_dedup AS
        SELECT *
        FROM read_parquet('{raw_glob}', hive_partitioning=true, union_by_name=true)
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY id
            ORDER BY
                absenteeDataYear DESC NULLS LAST,
                countyCurrent ASC NULLS LAST,
                city ASC NULLS LAST,
                streetName ASC NULLS LAST
        ) = 1
        """
    )

    # Apply Tier 1 Python normalizers once per distinct value (fast Arrow joins)
    _register_distinct_transform(con, "_vp_dedup", "countyCurrent", normalize_county, "_t1_county")
    _register_distinct_transform(con, "_vp_dedup", "city", normalize_city_deterministic, "_t1_city")
    _register_distinct_transform(con, "_vp_dedup", "streetName", normalize_street_deterministic, "_t1_street")
    _register_distinct_transform(con, "_vp_dedup", "zip", extract_zip5, "_t1_zip5")
    _register_distinct_transform(con, "_vp_dedup", "firstName", normalize_person_name, "_t1_first")
    _register_distinct_transform(con, "_vp_dedup", "middleName", normalize_person_name, "_t1_middle")
    _register_distinct_transform(con, "_vp_dedup", "lastName", normalize_person_name, "_t1_last")

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _vp_t1 AS
        SELECT
            d.id,
            d.absenteeDataYear,
            ln.norm_val AS lastName,
            fn.norm_val AS firstName,
            mn.norm_val AS middleName,
            d."Suffix",
            d.streetNumber,
            d."Apt/Unit",
            d.state,
            d.zip,
            c.norm_val AS countyCurrent,
            ct.norm_val AS city_t1,
            st.norm_val AS street_t1,
            z.norm_val AS zip5
        FROM _vp_dedup d
        LEFT JOIN _t1_county c ON d.countyCurrent = c.raw_val
        LEFT JOIN _t1_city ct ON d.city = ct.raw_val
        LEFT JOIN _t1_street st ON d.streetName = st.raw_val
        LEFT JOIN _t1_zip5 z ON d.zip = z.raw_val
        LEFT JOIN _t1_first fn ON d.firstName = fn.raw_val
        LEFT JOIN _t1_middle mn ON d.middleName = mn.raw_val
        LEFT JOIN _t1_last ln ON d.lastName = ln.raw_val
        """
    )

    # Tier 2A: ZIP fallback for blank/ZIP-in-city rows
    zip_csv = os.path.join(overrides_dir, "zip_city_fallback.csv")
    if os.path.exists(zip_csv):
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _zip_map AS
            SELECT county, zip5, canonical_city
            FROM read_csv(?, header=true, all_varchar=true)
            """,
            [zip_csv],
        )
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _zip_only AS
            SELECT zip5, canonical_city
            FROM read_csv(?, header=true, all_varchar=true)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY zip5 ORDER BY TRY_CAST(voter_count AS BIGINT) DESC NULLS LAST
            ) = 1
            """,
            [zip_csv],
        )
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _vp_t2a AS
            SELECT
                t.* EXCLUDE (city_t1),
                COALESCE(t.city_t1, zm.canonical_city, zo.canonical_city) AS city_t1
            FROM _vp_t1 t
            LEFT JOIN _zip_map zm ON t.countyCurrent = zm.county AND t.zip5 = zm.zip5
            LEFT JOIN _zip_only zo ON t.zip5 = zo.zip5
            """
        )
    else:
        con.execute("CREATE OR REPLACE TEMP TABLE _vp_t2a AS SELECT * FROM _vp_t1")

    # Tier 2A: City typo overrides
    city_csv = os.path.join(overrides_dir, "city_overrides.csv")
    if os.path.exists(city_csv):
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _vp_city AS
            SELECT
                t.*,
                COALESCE(cm.canonical_city, t.city_t1) AS city
            FROM _vp_t2a t
            LEFT JOIN read_csv(?, header=true, all_varchar=true) cm
              ON t.countyCurrent = cm.county AND t.city_t1 = cm.city_t1
            """,
            [city_csv],
        )
    else:
        con.execute("CREATE OR REPLACE TEMP TABLE _vp_city AS SELECT *, city_t1 AS city FROM _vp_t2a")

    # Tier 2B/3: Street overrides
    street_csv = os.path.join(overrides_dir, "street_overrides.csv")
    if os.path.exists(street_csv):
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _vp_final AS
            SELECT
                t.* EXCLUDE (city_t1, street_t1, zip5),
                COALESCE(sm.canonical_street, t.street_t1) AS streetName
            FROM _vp_city t
            LEFT JOIN read_csv(?, header=true, all_varchar=true) sm
              ON t.countyCurrent = sm.county
             AND t.city = sm.city
             AND t.street_t1 = sm.street_t1
            """,
            [street_csv],
        )
    else:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _vp_final AS
            SELECT * EXCLUDE (city_t1, street_t1, zip5), street_t1 AS streetName
            FROM _vp_city
            """
        )

    _write_partitioned_parquet(
        con, "SELECT * FROM _vp_final", VOTER_PROFILES_CLEAN_OUTPUT, "countyCurrent"
    )
    print(f"Wrote cleaned voter profiles to {VOTER_PROFILES_CLEAN_OUTPUT}")


def build_counties_json(
    con: duckdb.DuckDBPyConnection,
    use_clean: bool = True,
    out_dir: str = "data/voterHistory/counties",
) -> int:
    """Regenerate data/voterHistory/counties/<County>.json from voter profiles."""
    source = (
        VOTER_PROFILES_CLEAN_OUTPUT
        if (use_clean and os.path.exists(VOTER_PROFILES_CLEAN_OUTPUT))
        else VOTER_PROFILES_OUTPUT
    )
    src_glob = _parquet_glob(source)
    rows = con.execute(
        f"""
        SELECT
            countyCurrent,
            LIST(DISTINCT city ORDER BY city) AS cities
        FROM read_parquet('{src_glob}', hive_partitioning=true, union_by_name=true)
        WHERE countyCurrent IS NOT NULL AND TRIM(countyCurrent) <> ''
          AND city IS NOT NULL AND TRIM(city) <> ''
        GROUP BY countyCurrent
        ORDER BY countyCurrent
        """
    ).fetchall()

    os.makedirs(out_dir, exist_ok=True)
    for fpath in glob.glob(os.path.join(out_dir, "*.json")):
        os.remove(fpath)
    for county, cities in rows:
        with open(os.path.join(out_dir, f"{county}.json"), "w", encoding="utf-8") as f:
            json.dump({"cities": list(cities), "id": county}, f)
    print(f"Wrote {len(rows)} county JSON files to {out_dir}")
    return len(rows)


def _fmt_date(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, date):
        return val.isoformat()
    return str(val)


def _write_sharded_gzip_jsonl(
    cursor: duckdb.DuckDBPyConnection,
    out_dir: str,
    row_to_item: Callable[[tuple[Any, ...]], dict[str, Any] | None],
    *,
    rows_per_shard: int = 250_000,
    fetch_batch: int = 25_000,
) -> int:
    """Stream DuckDB query rows into gzipped DynamoDB JSON shards (`part-XXXXX.json.gz`)."""
    out_path = Path(out_dir)
    if out_path.exists():
        shutil.rmtree(out_path)
    out_path.mkdir(parents=True, exist_ok=True)

    shard_idx = 0
    rows_in_shard = 0
    total_written = 0
    gz_file = None

    try:
        while True:
            batch = cursor.fetchmany(fetch_batch)
            if not batch:
                break
            lines: list[str] = []
            for row in batch:
                item = row_to_item(row)
                if item is None:
                    continue
                lines.append(json.dumps({"Item": item}, separators=(",", ":")) + "\n")
                rows_in_shard += 1
                total_written += 1

                if gz_file is None:
                    gz_file = gzip.open(
                        out_path / f"part-{shard_idx:05d}.json.gz", "wt", encoding="utf-8", compresslevel=6
                    )
                if rows_in_shard >= rows_per_shard:
                    gz_file.writelines(lines)
                    lines.clear()
                    gz_file.close()
                    gz_file = None
                    shard_idx += 1
                    rows_in_shard = 0

            if lines:
                if gz_file is None:
                    gz_file = gzip.open(
                        out_path / f"part-{shard_idx:05d}.json.gz", "wt", encoding="utf-8", compresslevel=6
                    )
                gz_file.writelines(lines)
    finally:
        if gz_file is not None:
            gz_file.close()

    return total_written


def _voter_row_to_dynamo_item(row: tuple[Any, ...]) -> dict[str, Any]:
    (
        vid,
        abs_year,
        first_name,
        middle_name,
        last_name,
        street_num,
        street_name,
        city,
        state,
        zip_code,
        county_cur,
        history,
    ) = row
    item: dict[str, Any] = {}
    if vid is not None:
        item["id"] = {"N": str(vid)}
    if abs_year is not None:
        item["absenteeDataYear"] = {"N": str(float(abs_year))}
    for key, val in (
        ("firstName", first_name),
        ("middleName", middle_name),
        ("lastName", last_name),
        ("streetNumber", street_num),
        ("streetName", street_name),
        ("city", city),
        ("state", state),
        ("zip", zip_code),
        ("countyCurrent", county_cur),
    ):
        if val is not None:
            item[key] = {"S": str(val)}

    if history is not None:
        hist_list: list[dict[str, Any]] = []
        for h in history:
            m: dict[str, Any] = {}
            if h.get("election") is not None:
                m["election"] = {"S": _fmt_date(h["election"])}
            if h.get("county") is not None:
                m["county"] = {"N": str(h["county"])}
            if h.get("party") is not None:
                m["party"] = {"S": str(h["party"])}
            if h.get("absentee") is not None:
                m["absentee"] = {"BOOL": bool(h["absentee"])}
            if h.get("provisional") is not None:
                m["provisional"] = {"BOOL": bool(h["provisional"])}
            if h.get("supplemental") is not None:
                m["supplemental"] = {"BOOL": bool(h["supplemental"])}
            hist_list.append({"M": m})
        item["voterHistory"] = {"L": hist_list}
    return item


def _street_row_to_dynamo_item(row: tuple[Any, ...]) -> dict[str, Any]:
    county_cur, city, street_name, voters = row
    key_parts = [p for p in (county_cur, city, street_name) if p is not None]
    item: dict[str, Any] = {"id": {"S": "_".join(key_parts)}}
    if county_cur is not None and county_cur.strip():
        item["countyCurrent"] = {"S": county_cur}
    if city is not None and city.strip():
        item["city"] = {"S": city}
    if street_name is not None and street_name.strip():
        item["streetName"] = {"S": street_name}

    if voters:
        voter_list: list[dict[str, Any]] = []
        for v in voters:
            m: dict[str, Any] = {}
            if v.get("id") is not None:
                m["id"] = {"N": str(v["id"])}
            if v.get("firstName") is not None and str(v["firstName"]).strip():
                m["firstName"] = {"S": str(v["firstName"])}
            if v.get("lastName") is not None and str(v["lastName"]).strip():
                m["lastName"] = {"S": str(v["lastName"])}
            if v.get("electionLastVoted") is not None:
                last_str = _fmt_date(v["electionLastVoted"])
                if last_str and last_str.strip():
                    m["electionLastVoted"] = {"S": last_str}
            voter_list.append({"M": m})
        item["voters"] = {"L": voter_list}
    return item


def _city_row_to_dynamo_item(row: tuple[Any, ...]) -> dict[str, Any]:
    county_cur, city, streets = row
    key_parts = [p for p in (county_cur, city) if p is not None]
    item: dict[str, Any] = {"id": {"S": "_".join(key_parts)}}
    if county_cur is not None and county_cur.strip():
        item["countyCurrent"] = {"S": county_cur}
    if city is not None and city.strip():
        item["city"] = {"S": city}
    clean_streets = [s for s in (streets or []) if s is not None and str(s).strip()]
    if clean_streets:
        item["streets"] = {"SS": clean_streets}
    return item


def build_voter_history(con: duckdb.DuckDBPyConnection, use_clean: bool = True) -> None:
    """Build gzipped DynamoDB JSON exports for voters, streets, and cities."""
    exclude_ids = _load_exclude_ids()
    profiles_path = (
        VOTER_PROFILES_CLEAN_OUTPUT
        if (use_clean and os.path.exists(VOTER_PROFILES_CLEAN_OUTPUT))
        else VOTER_PROFILES_OUTPUT
    )
    print(f"Building voter history DynamoDB exports from {profiles_path}...")
    profiles_glob = _parquet_glob(profiles_path)
    history_glob = _parquet_glob(VOTER_HISTORY_PARQUET)

    con.register("_excludes", pa.table({"id": pa.array(exclude_ids, type=pa.int32())}))
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _vh_voters AS
        SELECT *
        FROM read_parquet('{profiles_glob}', hive_partitioning=true, union_by_name=true)
        WHERE id NOT IN (SELECT id FROM _excludes)
        """
    )

    # 1. Voters table export
    voters_cursor = con.execute(
        f"""
        WITH grouped_hist AS (
            SELECT
                id,
                LIST({{
                    'election': election,
                    'county': county,
                    'party': party,
                    'absentee': absentee,
                    'provisional': provisional,
                    'supplemental': supplemental
                }}) AS voterHistory
            FROM read_parquet('{history_glob}', hive_partitioning=true, union_by_name=true)
            GROUP BY id
        )
        SELECT
            v.id,
            v.absenteeDataYear,
            v.firstName,
            v.middleName,
            v.lastName,
            v.streetNumber,
            v.streetName,
            v.city,
            v.state,
            v.zip,
            v.countyCurrent,
            h.voterHistory
        FROM _vh_voters v
        LEFT JOIN grouped_hist h ON v.id = h.id
        """
    )
    n_voters = _write_sharded_gzip_jsonl(
        voters_cursor,
        "./data/voterHistory/voters_dynamodb.json.gz",
        _voter_row_to_dynamo_item,
    )
    print(f"Wrote {n_voters:,} voter DynamoDB items")

    # Shared last-voted table for streets & cities
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _vh_voters_last AS
        WITH last_voted AS (
            SELECT id, MAX(election) AS electionLastVoted
            FROM read_parquet('{history_glob}', hive_partitioning=true, union_by_name=true)
            GROUP BY id
        )
        SELECT
            v.id,
            v.firstName,
            v.lastName,
            v.countyCurrent,
            v.city,
            v.streetName,
            l.electionLastVoted
        FROM _vh_voters v
        LEFT JOIN last_voted l ON v.id = l.id
        """
    )

    # 2. Streets table export
    streets_cursor = con.execute(
        """
        SELECT
            countyCurrent,
            city,
            streetName,
            LIST({
                'id': id,
                'firstName': firstName,
                'lastName': lastName,
                'electionLastVoted': electionLastVoted
            }) AS voters
        FROM _vh_voters_last
        GROUP BY countyCurrent, city, streetName
        """
    )
    n_streets = _write_sharded_gzip_jsonl(
        streets_cursor,
        "./data/voterHistory/county_city_street_dynamodb.json.gz",
        _street_row_to_dynamo_item,
    )
    print(f"Wrote {n_streets:,} street DynamoDB items")

    # 3. Cities table export
    cities_cursor = con.execute(
        """
        SELECT
            countyCurrent,
            city,
            LIST(DISTINCT streetName) AS streets
        FROM _vh_voters_last
        GROUP BY countyCurrent, city
        """
    )
    n_cities = _write_sharded_gzip_jsonl(
        cities_cursor,
        "./data/voterHistory/county_city_dynamodb.json.gz",
        _city_row_to_dynamo_item,
    )
    print(f"Wrote {n_cities:,} city DynamoDB items")


def summarize_voter_history(con: duckdb.DuckDBPyConnection) -> None:
    exclude_ids = _load_exclude_ids()
    con.register("_excludes", pa.table({"id": pa.array(exclude_ids, type=pa.int32())}))
    profiles_glob = _parquet_glob(VOTER_PROFILES_OUTPUT)
    history_glob = _parquet_glob(VOTER_HISTORY_PARQUET)

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _vh_summary AS
        SELECT
            v.id,
            COUNT(v.id) AS totalElections,
            COUNT(*) FILTER (WHERE h.party = 'D') AS primaryElectionsD,
            COUNT(*) FILTER (WHERE h.party = 'R') AS primaryElectionsR,
            COUNT(*) FILTER (WHERE h.party = 'NP') AS primaryElectionsNP,
            SUM(CAST(h.absentee AS BIGINT)) AS absentee,
            SUM(CAST(h.provisional AS BIGINT)) AS provisional,
            SUM(CAST(h.supplemental AS BIGINT)) AS supplemental,
            MAX(h.election) AS lastElection
        FROM read_parquet('{profiles_glob}', hive_partitioning=true, union_by_name=true) v
        LEFT JOIN read_parquet('{history_glob}', hive_partitioning=true, union_by_name=true) h
          ON v.id = h.id
        WHERE v.id NOT IN (SELECT id FROM _excludes)
        GROUP BY v.id
        """
    )
    print(
        con.execute(
            """
            SELECT *, totalElections - absentee - provisional - supplemental AS inPerson
            FROM _vh_summary
            WHERE lastElection > DATE '2024-01-01'
            LIMIT 20
            """
        ).fetchdf()
    )
    print(con.execute("SELECT AVG(totalElections) AS avgTotalElections FROM _vh_summary").fetchdf())


def search_voter(
    last_name: str,
    first_name: str,
    city: str,
    con: duckdb.DuckDBPyConnection | None = None,
) -> None:
    db = con if con is not None else connect_duckdb()
    profiles_glob = _parquet_glob(VOTER_PROFILES_OUTPUT)
    df = db.execute(
        f"""
        SELECT *
        FROM read_parquet('{profiles_glob}', hive_partitioning=true, union_by_name=true)
        WHERE lastName = ? AND firstName = ? AND city = ?
        LIMIT 10
        """,
        [last_name, first_name, city],
    ).fetchdf()
    print(df)


def pull_election_history(
    con: duckdb.DuckDBPyConnection,
    *,
    elections_out_dir: str = "./data/voterHistory/elections",
    ndjson_out_path: str = "./data/voterHistory/elections.json",
) -> list[dict[str, Any]]:
    history_glob = _parquet_glob(VOTER_HISTORY_PARQUET)
    cols = {
        r[0]
        for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{history_glob}', hive_partitioning=true, union_by_name=true)"
        ).fetchall()
    }
    et_expr = 'CAST(MIN("Election Type") AS INTEGER)' if "Election Type" in cols else "CAST(NULL AS INTEGER)"
    etd_expr = 'MIN("Election Type Description")' if "Election Type Description" in cols else "CAST(NULL AS VARCHAR)"

    rows = con.execute(
        f"""
        WITH agg AS (
            SELECT
                election,
                COUNT(id) AS voters,
                {et_expr} AS raw_electionType,
                {etd_expr} AS raw_electionTypeDesc
            FROM read_parquet('{history_glob}', hive_partitioning=true, union_by_name=true)
            WHERE election IS NOT NULL
            GROUP BY election
        ),
        coerced AS (
            SELECT
                election,
                voters,
                COALESCE(
                    raw_electionType,
                    CASE
                        WHEN TRIM(raw_electionTypeDesc) = 'GENERAL PRIMARY' THEN 1
                        WHEN TRIM(raw_electionTypeDesc) = 'GENERAL PRIMARY RUNOFF' THEN 2
                        WHEN TRIM(raw_electionTypeDesc) = 'GENERAL' THEN 3
                        WHEN TRIM(raw_electionTypeDesc) = 'GENERAL ELECTION RUNOFF' THEN 4
                        WHEN TRIM(raw_electionTypeDesc) IN ('SPECIAL ELECTION', 'SPECIAL PRIMARY') THEN 5
                        WHEN TRIM(raw_electionTypeDesc) IN ('SPECIAL RUNOFF', 'SPECIAL ELECTION RUNOFF', 'SPECIAL PRIMARY RUNOFF') THEN 6
                        WHEN REGEXP_REPLACE(TRIM(raw_electionTypeDesc), '[- ]', '', 'g') = 'NONPARTISAN' THEN 7
                        WHEN TRIM(raw_electionTypeDesc) = 'SPECIAL/NON-PARTISAN' THEN 8
                        WHEN TRIM(raw_electionTypeDesc) = 'RECALL' THEN 9
                        WHEN TRIM(raw_electionTypeDesc) = 'PPP' THEN 10
                        ELSE NULL
                    END
                ) AS electionType
            FROM agg
        ),
        codes AS (
            SELECT
                CAST(electionType AS INTEGER) AS electionType,
                electionTypeName
            FROM read_csv('data/votehistory/codes.txt', header=true)
        )
        SELECT
            strftime(c.election, '%Y-%m-%d') AS id,
            c.voters,
            c.electionType,
            strftime(c.election, '%Y-%m-%d') AS name,
            codes.electionTypeName
        FROM coerced c
        LEFT JOIN codes ON c.electionType = codes.electionType
        ORDER BY c.election
        """
    ).fetchall()

    os.makedirs(elections_out_dir, exist_ok=True)
    ndjson_target = Path(ndjson_out_path)
    if ndjson_target.is_dir():
        shutil.rmtree(ndjson_target)
    ndjson_target.parent.mkdir(parents=True, exist_ok=True)

    records: list[dict[str, Any]] = []
    with open(ndjson_target, "w", encoding="utf-8") as nf:
        for eid, voters, etype, ename, etype_name in rows:
            rec = {
                "id": eid,
                "voters": int(voters),
                "electionType": etype,
                "name": ename,
                "electionTypeName": etype_name,
            }
            records.append(rec)
            nf.write(json.dumps(rec) + "\n")

            if eid:
                with open(os.path.join(elections_out_dir, f"{eid}.json"), "w", encoding="utf-8") as ef:
                    json.dump({"id": eid, "electionTypeName": etype_name, "voters": int(voters)}, ef)

    print(f"Wrote {len(records)} election JSON files to {elections_out_dir}")
    return records


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gavote voter-history process",
        description="Run DuckDB voter history processing stages.",
    )
    sub = parser.add_subparsers(dest="stage", required=True)

    p_prof = sub.add_parser("build-profiles", help="Build voter profiles from absentee CSVs")
    p_prof.add_argument("--incremental", action="store_true", help="Only process elections marked voterHistoryNew")

    sub.add_parser("load-pre2023", help="Load pre-2023 fixed-width voter history CSVs to Parquet")
    sub.add_parser("load-2023", help="Load 2023+ voter history CSVs to Parquet")
    sub.add_parser("clean-profiles", help="Apply Tier 1-3 normalization & overrides to voter profiles")
    sub.add_parser("build-counties", help="Build per-county JSON city lists")

    p_hist = sub.add_parser("build-history", help="Build gzipped DynamoDB JSON exports")
    p_hist.add_argument("--raw", action="store_true", help="Use uncleaned dataVoters.parquet instead of cleaned")

    sub.add_parser("pull-elections", help="Aggregate voter counts per election and write per-election JSON files")
    sub.add_parser("summarize", help="Print voter history summary statistics")

    p_search = sub.add_parser("search", help="Search voter profiles by name and city")
    p_search.add_argument("--last-name", required=True)
    p_search.add_argument("--first-name", required=True)
    p_search.add_argument("--city", required=True)

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    con = connect_duckdb()

    if args.stage == "search":
        search_voter(args.last_name, args.first_name, args.city, con=con)
    elif args.stage == "build-profiles":
        build_voter_profiles_from_absentee(con, incremental=args.incremental)
    elif args.stage == "load-pre2023":
        load_voter_history_pre2023_to_parquet(con)
    elif args.stage == "load-2023":
        load_voter_history_2023_to_parquet(con)
    elif args.stage == "clean-profiles":
        clean_voter_profiles(con)
    elif args.stage == "build-counties":
        build_counties_json(con)
    elif args.stage == "build-history":
        build_voter_history(con, use_clean=not args.raw)
    elif args.stage == "pull-elections":
        pull_election_history(con)
    elif args.stage == "summarize":
        summarize_voter_history(con)


if __name__ == "__main__":
    main()
