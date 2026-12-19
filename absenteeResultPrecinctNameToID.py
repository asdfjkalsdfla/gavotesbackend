#!/usr/bin/env python3
"""
Map absentee ballot County Precinct codes/names to same-year Georgia precinct
shapefile IDs.

Source precinct shapefiles come from the Georgia Legislative and Congressional
Reapportionment Office: https://www.legis.ga.gov/joint-office/reapportionment
"""

import argparse
import glob
import os
import re
import duckdb
import pandas as pd
from thefuzz import process

ABBREV_MAP = {
    "ST": "SAINT",
    "CTR": "CENTER",
    "COMM": "COMMUNITY",
    "REC": "RECREATION",
    "COMPX": "COMPLEX",
    "ELEM": "ELEMENTARY",
    "SCH": "SCHOOL",
    "CH": "CHURCH",
    "CHUR": "CHURCH",
    "BLDG": "BUILDING",
    "DEPT": "DEPARTMENT",
    "RD": "ROAD",
    "MT": "MOUNT",
    "BAPT": "BAPTIST",
    "METH": "METHODIST",
    "PRESB": "PRESBYTERIAN",
    "ADMIN": "ADMINISTRATION",
    "SR": "SENIOR",
    "JR": "JUNIOR",
    "CO": "COUNTY",
    "LIB": "LIBRARY",
    "MEM": "MEMORIAL",
    "ASSOC": "ASSOCIATION",
    "N": "NORTH",
    "S": "SOUTH",
    "E": "EAST",
    "W": "WEST",
}


def normalize_name(name: str) -> str:
    s = str(name).upper().strip()
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"[^A-Z0-9\s]", " ", s)
    tokens = [ABBREV_MAP.get(tok, tok) for tok in s.split()]
    return " ".join(tokens)


def collect_absentee_precincts(absentee_dir: str) -> list[tuple[str, str]]:
    csv_files = sorted(glob.glob(os.path.join(absentee_dir, "*.csv")))
    if len(csv_files) > 1:
        csv_files = [
            f for f in csv_files if os.path.basename(f).upper() != "STATEWIDE.CSV"
        ]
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


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Map absentee County Precinct values to same-year shapefile precinct IDs."
    )
    parser.add_argument("election", help="Election name (e.g., 2024_general)")
    parser.add_argument(
        "--absenteeDir",
        required=True,
        help="Directory containing raw absentee CSV files",
    )
    parser.add_argument(
        "--mapYear",
        default="2024",
        help="Precinct shapefile year to match against",
    )
    parser.add_argument(
        "--outFile",
        help="Output CSV path (defaults to data/absenteeSummary/<election>/<election>_map_<mapYear>_ids.csv)",
    )
    args = parser.parse_args()

    map_csv = f"data/geojson/precincts/{args.mapYear}_simple/GA_precincts_id_to_name.csv"
    if not os.path.isfile(map_csv):
        raise FileNotFoundError(f"Map precinct CSV not found: {map_csv}")

    mp = pd.read_csv(map_csv, dtype=str).dropna(subset=["county", "precinct"])
    mp["county"] = mp["county"].str.upper().str.strip()
    mp["precinct"] = mp["precinct"].str.upper().str.strip()
    mp["precinctName"] = mp["precinctName"].fillna("").str.strip()
    mp["normLabel"] = mp["precinctName"].apply(normalize_name)

    # Pre-index map precincts by county
    county_index = {}
    for county, grp in mp.groupby("county"):
        id_to_name = dict(zip(grp["precinct"], grp["precinctName"]))
        id_nz = {}
        for pid in grp["precinct"]:
            nz = pid.lstrip("0") or "0"
            if nz not in id_nz:
                id_nz[nz] = pid
            else:
                id_nz[nz] = None
        upper_name_to_id = dict(zip(grp["precinctName"].str.upper(), grp["precinct"]))
        norm_name_to_id = dict(zip(grp["normLabel"], grp["precinct"]))
        county_index[county] = (
            id_to_name,
            id_nz,
            upper_name_to_id,
            norm_name_to_id,
            list(norm_name_to_id.keys()),
        )

    pairs = collect_absentee_precincts(args.absenteeDir)

    out_file = (
        args.outFile
        or f"data/absenteeSummary/{args.election}/{args.election}_map_{args.mapYear}_ids.csv"
    )
    os.makedirs(os.path.dirname(out_file), exist_ok=True)

    ge95 = 0
    ge85 = 0
    lt85 = 0
    with open(out_file, "w") as f:
        f.write("county,precinct,absenteePrecinct,score\n")
        for county, raw_p in pairs:
            if county not in county_index:
                continue
            id_to_name, id_nz, upper_name_to_id, norm_name_to_id, norm_labels = (
                county_index[county]
            )
            p_stripped = raw_p.strip()
            p_upper = p_stripped.upper()
            p_norm = normalize_name(p_stripped)
            first_space_tok = p_upper.split(" ")[0].strip() if p_upper else ""
            first_tok = first_space_tok.split("-")[0].strip() if first_space_tok else ""

            pid = None
            score = 0.0

            # 1. Single-precinct county
            if len(id_to_name) == 1:
                pid = next(iter(id_to_name.keys()))
                score = 100.0
            # 2. Exact precinct ID
            elif p_upper in id_to_name:
                pid = p_upper
                score = 100.0
            # 3. Precinct ID ignoring leading zeros
            elif (p_upper.lstrip("0") or "0") in id_nz and id_nz[
                p_upper.lstrip("0") or "0"
            ] is not None:
                pid = id_nz[p_upper.lstrip("0") or "0"]
                score = 100.0
            # 4. Exact precinctName (raw or normalized)
            elif p_upper in upper_name_to_id:
                pid = upper_name_to_id[p_upper]
                score = 100.0
            elif p_norm in norm_name_to_id:
                pid = norm_name_to_id[p_norm]
                score = 99.0
            else:
                # 5. Leading-token precinct ID match (e.g., "307 EAST KINGSLAND", "051 - MT YONAH", "1-01 ...")
                for cand in [
                    first_space_tok,
                    first_space_tok + "C",
                    first_tok,
                    first_tok + "C",
                ]:
                    if not cand:
                        continue
                    if cand in id_to_name:
                        pid = cand
                        score = 98.0
                        break
                    cand_nz = cand.lstrip("0") or "0"
                    if cand_nz in id_nz and id_nz[cand_nz] is not None:
                        pid = id_nz[cand_nz]
                        score = 97.0
                        break

                # 6. Fuzzy match on normalized precinctName, then on precinct ID
                if pid is None:
                    best_name = process.extractOne(p_norm, norm_labels)
                    best_id = process.extractOne(p_upper, list(id_to_name.keys()))
                    if best_name and (not best_id or best_name[1] >= best_id[1]):
                        pid = norm_name_to_id[best_name[0]]
                        score = float(best_name[1])
                    elif best_id:
                        pid = best_id[0]
                        score = float(best_id[1])
                    else:
                        pid = p_upper
                        score = 0.0

            if score >= 95:
                ge95 += 1
            if score >= 85:
                ge85 += 1
            else:
                lt85 += 1

            safe_raw = raw_p.replace('"', '""')
            f.write(f'{county},{pid},"{safe_raw}",{score:.2f}\n')

    total = len(pairs)
    print(
        f"{args.election:20s} -> {args.mapYear}: total={total:4d} | "
        f">=95: {ge95:4d} ({100*ge95/total:5.1f}%) | "
        f">=85: {ge85:4d} ({100*ge85/total:5.1f}%) | <85: {lt85:3d} -> {out_file}"
    )


if __name__ == "__main__":
    main()
