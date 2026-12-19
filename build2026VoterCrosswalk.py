#!/usr/bin/env python3
"""
Build an empirical 2026 -> 2024 precinct crosswalk and 2026 election-results
to 2026 precinct mapping using Georgia's 2026 and 2024 absentee/early-voting
voter records (joined by Voter Registration #) plus (Advance, Mail) vote-count
fingerprinting.

Used until the official 2026 Georgia precinct shapefile is published at:
  https://www.legis.ga.gov/joint-office/reapportionment

Outputs:
  1. data/geojson/precincts/crosswalks/crosswalk_2026_to_2024.csv
     (county, source_precinct [p26], target_precinct [map_2024], weight, method, voter_overlap)
  2. data/electionResults/2026/2026_general_map_2026_ids.csv
     (county, precinct [p26], mapPrecinctName, electionResultsPrecinctName, score)
"""

import argparse
import glob
import os
import re
import duckdb
import numpy as np
import pandas as pd
from thefuzz import fuzz


ABBREV_MAP = {
    "ST": "SAINT", "CTR": "CENTER", "COMM": "COMMUNITY", "REC": "RECREATION",
    "COMPX": "COMPLEX", "ELEM": "ELEMENTARY", "SCH": "SCHOOL", "CH": "CHURCH",
    "CHUR": "CHURCH", "BLDG": "BUILDING", "DEPT": "DEPARTMENT", "RD": "ROAD",
    "MT": "MOUNT", "BAPT": "BAPTIST", "METH": "METHODIST", "PRESB": "PRESBYTERIAN",
    "ADMIN": "ADMINISTRATION", "SR": "SENIOR", "JR": "JUNIOR", "CO": "COUNTY",
    "LIB": "LIBRARY", "MEM": "MEMORIAL", "ASSOC": "ASSOCIATION",
    "N": "NORTH", "S": "SOUTH", "E": "EAST", "W": "WEST",
}


def normalize_name(name: str) -> str:
    s = re.sub(r"\([^)]*\)", " ", str(name).upper().strip())
    s = re.sub(r"[^A-Z0-9\s]", " ", s)
    return " ".join(ABBREV_MAP.get(t, t) for t in s.split())


def hungarian(cost_matrix: np.ndarray) -> list[tuple[int, int]]:
    """Standard O(N^3) Hungarian algorithm for rectangular cost matrix (rows <= cols or rows > cols)."""
    orig_rows, orig_cols = cost_matrix.shape
    transposed = False
    C = cost_matrix.astype(np.float64)
    if orig_rows > orig_cols:
        C = C.T
        transposed = True
    n, m = C.shape  # n <= m
    u = np.zeros(n + 1, dtype=np.float64)
    v = np.zeros(m + 1, dtype=np.float64)
    p = np.zeros(m + 1, dtype=np.int64)
    way = np.zeros(m + 1, dtype=np.int64)

    for i in range(1, n + 1):
        p[0] = i
        j0 = 0
        minv = np.full(m + 1, np.inf, dtype=np.float64)
        used = np.zeros(m + 1, dtype=bool)
        while True:
            used[j0] = True
            i0 = p[j0]
            delta = np.inf
            j1 = 0
            row_cost = C[i0 - 1]
            for j in range(1, m + 1):
                if not used[j]:
                    cur = row_cost[j - 1] - u[i0] - v[j]
                    if cur < minv[j]:
                        minv[j] = cur
                        way[j] = j0
                    if minv[j] < delta:
                        delta = minv[j]
                        j1 = j
            for j in range(m + 1):
                if used[j]:
                    u[p[j]] += delta
                    v[j] -= delta
                else:
                    minv[j] -= delta
            j0 = j1
            if p[j0] == 0:
                break
        while True:
            j1 = way[j0]
            p[j0] = p[j1]
            j0 = j1
            if j0 == 0:
                break

    pairs = []
    for j in range(1, m + 1):
        if p[j] > 0:
            r, c = int(p[j] - 1), int(j - 1)
            pairs.append((c, r) if transposed else (r, c))
    return pairs


def build_voter_crosswalk(
    con: duckdb.DuckDBPyConnection,
    absentee_2026_dir: str,
    absentee_2024_dir: str,
    map_2024_absentee_ids: str,
    map_2026_fallback_ids: str,
    geo_2024_ids_csv: str,
    out_path: str,
    min_weight: float = 0.03,
    min_repeat_voters: int = 5,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    c26 = sorted(glob.glob(os.path.join(absentee_2026_dir, "*.csv")))
    if len(c26) > 1:
        c26 = [f for f in c26 if os.path.basename(f).upper() != "STATEWIDE.CSV"]
    c24 = sorted(glob.glob(os.path.join(absentee_2024_dir, "*.csv")))
    if len(c24) > 1:
        c24 = [f for f in c24 if os.path.basename(f).upper() != "STATEWIDE.CSV"]

    con.execute(
        """
        CREATE OR REPLACE TABLE a26 AS
        SELECT
            CASE
                WHEN UPPER(TRIM(County)) LIKE 'BENHILL%' THEN 'BEN HILL'
                WHEN UPPER(TRIM(County)) LIKE 'JEFFDAVIS%' THEN 'JEFF DAVIS'
                ELSE UPPER(TRIM(County))
            END AS county,
            TRIM(CAST("Voter Registration #" AS VARCHAR)) AS vid,
            UPPER(TRIM(CAST("County Precinct" AS VARCHAR))) AS p26,
            UPPER(TRIM(CAST("Ballot Style" AS VARCHAR))) AS ballot_style
        FROM read_csv(?, all_varchar=true, ignore_errors=true)
        WHERE "Ballot Status" = 'A'
          AND "County Precinct" IS NOT NULL
          AND TRIM(CAST("County Precinct" AS VARCHAR)) <> ''
        """,
        [c26],
    )

    con.execute(
        """
        CREATE OR REPLACE TABLE a24 AS
        SELECT
            CASE
                WHEN UPPER(TRIM(County)) LIKE 'BENHILL%' THEN 'BEN HILL'
                WHEN UPPER(TRIM(County)) LIKE 'JEFFDAVIS%' THEN 'JEFF DAVIS'
                ELSE UPPER(TRIM(County))
            END AS county,
            TRIM(CAST("Voter Registration #" AS VARCHAR)) AS vid,
            UPPER(TRIM(CAST("County Precinct" AS VARCHAR))) AS p24_raw
        FROM read_csv(?, all_varchar=true, ignore_errors=true)
        WHERE "Ballot Status" = 'A'
          AND "County Precinct" IS NOT NULL
          AND TRIM(CAST("County Precinct" AS VARCHAR)) <> ''
        """,
        [c24],
    )

    # Deduplicate (county, vid) in case a voter appears twice
    con.execute(
        """
        CREATE OR REPLACE TABLE a26_dedup AS
        SELECT county, vid, ANY_VALUE(p26) AS p26 FROM a26 GROUP BY 1, 2;
        CREATE OR REPLACE TABLE a24_dedup AS
        SELECT county, vid, ANY_VALUE(p24_raw) AS p24_raw FROM a24 GROUP BY 1, 2;
        """
    )

    con.execute(
        f"""
        CREATE OR REPLACE TABLE m24 AS
        SELECT
            UPPER(TRIM(county)) AS county,
            UPPER(TRIM(absenteePrecinct)) AS p24_raw,
            UPPER(TRIM(precinct)) AS p24
        FROM read_csv('{map_2024_absentee_ids}', all_varchar=true);

        CREATE OR REPLACE TABLE geo24 AS
        SELECT DISTINCT
            UPPER(TRIM(county)) AS county,
            UPPER(TRIM(precinct)) AS p24
        FROM read_csv('{geo_2024_ids_csv}', all_varchar=true)
        WHERE county IS NOT NULL AND precinct IS NOT NULL;

        CREATE OR REPLACE TABLE m26_fb AS
        SELECT
            UPPER(TRIM(county)) AS county,
            UPPER(TRIM(absenteePrecinct)) AS p26,
            UPPER(TRIM(precinct)) AS p24
        FROM read_csv('{map_2026_fallback_ids}', all_varchar=true);
        """
    )

    # Compute 2026 absentee counts per (county, p26) split by Early In-Person vs Mail
    ab26_stats = con.execute(
        """
        SELECT
            county,
            p26,
            COUNT(*) AS ab_tot,
            COUNT(*) FILTER (WHERE ballot_style = 'EARLY IN-PERSON') AS ab_adv,
            COUNT(*) FILTER (WHERE ballot_style IN ('ABSENTEE BY MAIL', 'ELECTRONIC BALLOT DELIVERY')) AS ab_mail
        FROM a26
        GROUP BY 1, 2
        """
    ).df()

    # Build empirical voter-ID crosswalk for every (county, p26)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE voter_overlaps AS
        SELECT
            a26_dedup.county,
            a26_dedup.p26 AS source_precinct,
            COALESCE(m24.p24, a24_dedup.p24_raw) AS target_precinct,
            COUNT(*) AS voter_overlap
        FROM a26_dedup
        JOIN a24_dedup
          ON a26_dedup.county = a24_dedup.county
         AND a26_dedup.vid = a24_dedup.vid
        LEFT JOIN m24
          ON a24_dedup.county = m24.county
         AND a24_dedup.p24_raw = m24.p24_raw
        JOIN geo24
          ON a26_dedup.county = geo24.county
         AND COALESCE(m24.p24, a24_dedup.p24_raw) = geo24.p24
        GROUP BY 1, 2, 3;

        CREATE OR REPLACE TABLE src_totals AS
        SELECT county, source_precinct, SUM(voter_overlap) AS tot_voters
        FROM voter_overlaps
        GROUP BY 1, 2;

        CREATE OR REPLACE TABLE crosswalk_raw AS
        WITH emp AS (
            SELECT
                v.county,
                v.source_precinct,
                v.target_precinct,
                v.voter_overlap * 1.0 / s.tot_voters AS raw_weight,
                'voter_id' AS method,
                v.voter_overlap,
                ROW_NUMBER() OVER (PARTITION BY v.county, v.source_precinct ORDER BY v.voter_overlap DESC, v.target_precinct ASC) AS rn
            FROM voter_overlaps v
            JOIN src_totals s
              ON v.county = s.county AND v.source_precinct = s.source_precinct
            WHERE s.tot_voters >= {min_repeat_voters}
        ),
        emp_trimmed AS (
            SELECT county, source_precinct, target_precinct, raw_weight, method, voter_overlap
            FROM emp
            WHERE raw_weight >= {min_weight} OR rn = 1
        ),
        all_p26 AS (
            SELECT DISTINCT county, p26 AS source_precinct FROM a26
        ),
        fb AS (
            SELECT
                a.county,
                a.source_precinct,
                COALESCE(m.p24, a.source_precinct) AS target_precinct,
                1.0 AS raw_weight,
                'name_fallback' AS method,
                0::BIGINT AS voter_overlap
            FROM all_p26 a
            LEFT JOIN (SELECT DISTINCT county, source_precinct FROM emp_trimmed) e
              ON a.county = e.county AND a.source_precinct = e.source_precinct
            LEFT JOIN m26_fb m
              ON a.county = m.county AND a.source_precinct = m.p26
            WHERE e.source_precinct IS NULL
        ),
        unioned AS (
            SELECT * FROM emp_trimmed
            UNION ALL
            SELECT * FROM fb
        ),
        normed AS (
            SELECT
                county,
                source_precinct,
                target_precinct,
                ROUND(raw_weight / SUM(raw_weight) OVER (PARTITION BY county, source_precinct), 10) AS weight,
                method,
                voter_overlap,
                ROW_NUMBER() OVER (PARTITION BY county, source_precinct ORDER BY raw_weight DESC, target_precinct ASC) AS rn
            FROM unioned
        ),
        exact AS (
            SELECT
                county,
                source_precinct,
                target_precinct,
                CASE
                    WHEN rn = 1 THEN ROUND(weight + (1.0 - SUM(weight) OVER (PARTITION BY county, source_precinct)), 10)
                    ELSE weight
                END AS weight,
                method,
                voter_overlap
            FROM normed
        )
        SELECT * FROM exact ORDER BY county, source_precinct, weight DESC, target_precinct;
        """
    )

    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    con.execute(f"COPY crosswalk_raw TO '{out_path}' (HEADER, DELIMITER ',');")
    cw_df = con.execute("SELECT * FROM crosswalk_raw").df()
    return cw_df, ab26_stats


def name_similarity(er_name: str, p26: str, map24_name_to_id: dict, map24_norm_to_id: dict) -> float:
    """Return a [0, 1] similarity score between an election result precinct name and a 2026 absentee precinct code/name."""
    eu = er_name.strip().upper()
    pu = p26.strip().upper()
    en = normalize_name(eu)
    pn = normalize_name(pu)

    if eu == pu:
        return 1.0
    if (eu.lstrip("0") or "0") == (pu.lstrip("0") or "0"):
        return 0.99
    if en and en == pn:
        return 0.98

    # Check common 2026 code patterns:
    # - Glynn: ER='BWKN', p26='500BWKN' (p26 ends with ER after digits)
    if re.fullmatch(r"\d+" + re.escape(eu), pu):
        return 0.97
    # - Spalding: ER='P4', p26='PRECINCT 4'
    m_sp = re.fullmatch(r"P(\d+)", eu)
    if m_sp and pu == f"PRECINCT {m_sp.group(1)}":
        return 0.97
    # - Grady: ER='Grady 04 - B&G Club', p26='G04'
    m_gr = re.match(r"GRADY\s+(\d+)", eu)
    if m_gr and pu == f"G{m_gr.group(1).zfill(2)}":
        return 0.97
    # - Leading token match (e.g. '01-Broad St' vs '01 - BROAD ST', '1-01C ...' vs '1-01C')
    first_tok = eu.split(" ")[0].split("-")[0].strip()
    first_space = eu.split(" ")[0].strip()
    if first_space and (first_space == pu or (first_space.lstrip("0") or "0") == (pu.lstrip("0") or "0")):
        return 0.95
    if first_tok and (first_tok == pu or (first_tok.lstrip("0") or "0") == (pu.lstrip("0") or "0")):
        return 0.92

    # Check if ER name resolves to a 2024 map ID that equals p26
    if eu in map24_name_to_id:
        m24_id = map24_name_to_id[eu]
        if m24_id == pu or (m24_id.lstrip("0") or "0") == (pu.lstrip("0") or "0"):
            return 0.96
    if en in map24_norm_to_id:
        m24_id = map24_norm_to_id[en]
        if m24_id == pu or (m24_id.lstrip("0") or "0") == (pu.lstrip("0") or "0"):
            return 0.94

    # Fuzzy token similarity
    if en and pn:
        return 0.7 * (fuzz.token_sort_ratio(en, pn) / 100.0)
    return 0.0


def map_er26_to_p26(
    er26_csv: str,
    ab26_stats: pd.DataFrame,
    geo_2024_ids_csv: str,
    manual_2026_csv: str | None,
    out_csv: str,
) -> None:
    er = pd.read_csv(er26_csv, low_memory=False)
    er = er[er["candidate"] != "Under/Over Votes"].copy()
    er["county"] = er["county"].astype(str).str.upper().str.strip()
    er["precinct"] = er["precinct"].astype(str)
    er["votes"] = pd.to_numeric(er["votes"], errors="coerce").fillna(0)

    # Use US Senate (statewide, highest turnout) for Advance & Mail counts per (county, precinct)
    all_er_cp = er[["county", "precinct"]].dropna().drop_duplicates()
    sen = er[er["race"] == "US Senate"]
    adv = (
        sen[sen["mode"] == "Advance Voting Votes"]
        .groupby(["county", "precinct"])["votes"]
        .sum()
    )
    mail = (
        sen[sen["mode"] == "Absentee by Mail Votes"]
        .groupby(["county", "precinct"])["votes"]
        .sum()
    )

    mp24 = pd.read_csv(geo_2024_ids_csv, dtype=str).dropna(subset=["county", "precinct"])
    mp24["county"] = mp24["county"].str.upper().str.strip()
    mp24["precinct"] = mp24["precinct"].str.upper().str.strip()
    mp24["precinctName"] = mp24["precinctName"].fillna("").str.strip()

    out_rows = []
    exact_cnt = 0
    count_matched = 0
    low_conf = []

    for county, grp in all_er_cp.groupby("county"):
        er_list = sorted(grp["precinct"].tolist())
        ab_cty = ab26_stats[ab26_stats["county"] == county].copy()

        # Build map_2024 lookup for this county
        m24_cty = mp24[mp24["county"] == county]
        map24_name_to_id = dict(zip(m24_cty["precinctName"].str.upper(), m24_cty["precinct"]))
        map24_norm_to_id = dict(zip(m24_cty["precinctName"].apply(normalize_name), m24_cty["precinct"]))

        if len(ab_cty) == 0:
            continue

        # Single-precinct county shortcut (e.g. GLASCOCK, BACON, BLECKLEY)
        if len(er_list) == 1 and len(ab_cty) == 1:
            p26 = ab_cty.iloc[0]["p26"]
            out_rows.append((county, p26, p26, er_list[0], 100.0))
            exact_cnt += 1
            continue

        # Filter out tiny duplicate-name rows in ab26 if there are more ab rows than ER rows:
        # keep all rows with ab_tot >= 1, and let the cost matrix naturally prefer matching totals!
        ab_list = ab_cty.sort_values("ab_tot", ascending=False).reset_index(drop=True)
        n_er = len(er_list)
        n_ab = len(ab_list)

        # Build cost matrix (lower is better)
        cost = np.zeros((n_er, n_ab), dtype=np.float64)
        sim_mat = np.zeros((n_er, n_ab), dtype=np.float64)
        rel_err_mat = np.zeros((n_er, n_ab), dtype=np.float64)

        for i, er_p in enumerate(er_list):
            e_adv = float(adv.get((county, er_p), 0.0))
            e_mail = float(mail.get((county, er_p), 0.0))
            e_tot = e_adv + e_mail

            for j in range(n_ab):
                p26 = str(ab_list.at[j, "p26"])
                a_adv = float(ab_list.at[j, "ab_adv"])
                a_mail = float(ab_list.at[j, "ab_mail"])
                a_tot = float(ab_list.at[j, "ab_tot"])

                sim = name_similarity(er_p, p26, map24_name_to_id, map24_norm_to_id)
                sim_mat[i, j] = sim

                # Relative error in advance, mail, and total ballots
                # Only use vote-count fingerprinting when ER actually reports Advance/Mail votes (>= 10)
                if e_tot >= 10:
                    err_tot = abs(e_tot - a_tot) / max(e_tot, a_tot, 10.0)
                    err_adv = abs(e_adv - a_adv) / max(e_adv, a_adv, 10.0)
                    err_mail = abs(e_mail - a_mail) / max(e_mail, a_mail, 10.0)
                    cnt_err = 0.60 * err_tot + 0.30 * err_adv + 0.10 * err_mail
                    rel_err_mat[i, j] = err_tot
                    cost[i, j] = 2.5 * cnt_err + 1.0 * (1.0 - sim)
                else:
                    # Precinct reported early/mail votes under 'Unknown' or Election Day only:
                    # rely on name/ID similarity and prefer primary high-count p26 codes over tiny duplicate rows
                    tiny_pen = 0.25 if (n_ab > n_er and a_tot < 30) else 0.0
                    rel_err_mat[i, j] = 0.0
                    cost[i, j] = 2.0 * (1.0 - sim) + tiny_pen

        if n_er <= n_ab:
            pairs = hungarian(cost)
            assigned = dict(pairs)
        else:
            # Rare case where ER has more precincts than absentee (e.g., 0-absentee precincts)
            pairs = hungarian(cost)
            assigned = dict(pairs)
            for i in range(n_er):
                if i not in assigned:
                    assigned[i] = int(np.argmin(cost[i]))

        for i, er_p in enumerate(er_list):
            j = assigned[i]
            p26 = str(ab_list.at[j, "p26"])
            sim = sim_mat[i, j]
            err = rel_err_mat[i, j]
            if sim >= 0.92 and err <= 0.10:
                score = 100.0
                exact_cnt += 1
            elif err <= 0.05:
                score = round(98.0 - 40.0 * err, 2)
                count_matched += 1
            elif sim >= 0.92:
                score = 95.0
                exact_cnt += 1
            else:
                score = round(max(0.0, 100.0 * (1.0 - 0.5 * err) * (0.5 + 0.5 * sim)), 2)
                if score < 85:
                    low_conf.append((county, er_p, p26, round(sim, 2), round(err, 3), int(adv.get((county, er_p), 0) + mail.get((county, er_p), 0)), int(ab_list.at[j, "ab_tot"])))
            out_rows.append((county, p26, p26, er_p, score))

    with open(out_csv, "w") as f:
        f.write("county,precinct,mapPrecinctName,electionResultsPrecinctName,score\n")
        for county, p26, label, er_p, score in out_rows:
            s_lbl = str(label).replace('"', '""')
            s_er = str(er_p).replace('"', '""')
            f.write(f'{county},{p26},"{s_lbl}","{s_er}",{score:.2f}\n')

    print(
        f"Mapped 2026 ER -> p26: total={len(out_rows)} | "
        f"name+count_exact={exact_cnt}, count_fingerprint={count_matched}, low_conf(<85)={len(low_conf)} -> {out_csv}"
    )
    if low_conf:
        print("Sample low-confidence matches (county, ER, p26, sim, err, er_tot, ab_tot):")
        for item in low_conf[:15]:
            print(" ", item)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build empirical 2026->2024 voter-ID crosswalk and 2026 ER->p26 mapping."
    )
    parser.add_argument("--absentee2026Dir", default="data/absentee/2026_general/data")
    parser.add_argument("--absentee2024Dir", default="data/absentee/2024/data")
    parser.add_argument("--map2024AbsenteeIds", default="data/absenteeSummary/2024_general/2024_general_map_2024_ids.csv")
    parser.add_argument("--map2026FallbackIds", default="data/absenteeSummary/2026_general/2026_general_map_2024_ids.csv")
    parser.add_argument("--geo2024Ids", default="data/geojson/precincts/2024_simple/GA_precincts_id_to_name.csv")
    parser.add_argument("--er2026Csv", default="data/electionResults/2026/2026_general.csv")
    parser.add_argument("--crosswalkOut", default="data/geojson/precincts/crosswalks/crosswalk_2026_to_2024.csv")
    parser.add_argument("--erMapOut", default="data/electionResults/2026/2026_general_map_2026_ids.csv")
    parser.add_argument("--minWeight", type=float, default=0.03)
    args = parser.parse_args()

    con = duckdb.connect()
    cw_df, ab26_stats = build_voter_crosswalk(
        con=con,
        absentee_2026_dir=args.absentee2026Dir,
        absentee_2024_dir=args.absentee2024Dir,
        map_2024_absentee_ids=args.map2024AbsenteeIds,
        map_2026_fallback_ids=args.map2026FallbackIds,
        geo_2024_ids_csv=args.geo2024Ids,
        out_path=args.crosswalkOut,
        min_weight=args.minWeight,
    )

    n_src = cw_df[["county", "source_precinct"]].drop_duplicates().shape[0]
    n_tgt = cw_df[["county", "target_precinct"]].drop_duplicates().shape[0]
    n_emp = cw_df[cw_df["method"] == "voter_id"][["county", "source_precinct"]].drop_duplicates().shape[0]
    tot_voters = int(cw_df["voter_overlap"].sum())
    print(
        f"2026 -> 2024 voter crosswalk: {n_src} source p26 -> {n_tgt} unique map_2024 precincts "
        f"({len(cw_df)} rows, {n_emp} voter_id / {n_src - n_emp} name_fallback, {tot_voters:,} repeat voters) -> {args.crosswalkOut}"
    )

    map_er26_to_p26(
        er26_csv=args.er2026Csv,
        ab26_stats=ab26_stats,
        geo_2024_ids_csv=args.geo2024Ids,
        manual_2026_csv=None,
        out_csv=args.erMapOut,
    )


if __name__ == "__main__":
    main()
