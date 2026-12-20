#!/usr/bin/env python3
"""
voterHistory_build_overrides.py

Builds auditable, deterministic override tables for Tier 2 (Census TIGER/Line +
ZIP crosswalk) and Tier 3 (within-city frequency-weighted fuzzy clustering) by
analyzing dataVoters.parquet against backend/data/reference/ga_tiger_*.parquet.

Outputs written to backend/data/voterHistory_overrides/:
  - zip_city_fallback.csv  (county, zip5 -> canonical_city for blank/ZIP-in-city rows)
  - city_overrides.csv     (county, city_t1 -> canonical_city)
  - street_overrides.csv   (county, city, street_t1 -> canonical_street)
  - cleanup_report.md      (human-readable summary & sample fixes for review)

Optional user overrides:
  Place custom pins or blocklists in backend/data/voterHistory_overrides/manual_overrides.json:
  {
    "city_overrides": {"Seminole|D0nalsonville": "Donalsonville"},
    "street_overrides": {"Fulton|Atlanta|Some Bad St": "Some Good St"},
    "blocked_street_overrides": ["Fulton|Atlanta|Keep Me As Is"]
  }
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import time
from collections import Counter, defaultdict
from pathlib import Path

import duckdb
from rapidfuzz.distance import Indel, Levenshtein

from gavote.common.config import get_project_root
from gavote.voter_history.normalize import (
    extract_zip5,
    normalize_city_deterministic,
    normalize_county,
    normalize_street_deterministic,
    parse_street_parts,
)

HAS_DIGIT_RE = re.compile(r"\d")
LETTERED_STREET_RE = re.compile(
    r"^(?:(?:ave|avenue|st|street|rd|road|dr|drive|ln|lane|ct|court|pl|place)\s+[a-z]|[a-z]\s+(?:ave|avenue|st|street|rd|road|dr|drive|ln|lane|ct|court|pl|place)|[a-z])$",
    re.IGNORECASE,
)
CITY_DIR_PREFIX_RE = re.compile(r"^(?:north|south|east|west)\s+", re.IGNORECASE)
HIGHWAY_CORE_RE = re.compile(
    r"^(?:hwy|highway|ga|us|sr|cr|state|county|interstate|i-\d|route|rte|old\s+hwy)\b",
    re.IGNORECASE,
)


def leet_normalize(s: str) -> str:
    return s.lower().replace("0", "o").replace("1", "l")


def load_manual_overrides(path: Path) -> dict:
    if not path.is_file():
        return {"city_overrides": {}, "street_overrides": {}, "blocked_street_overrides": []}
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    return {
        "city_overrides": data.get("city_overrides", {}),
        "street_overrides": data.get("street_overrides", {}),
        "blocked_street_overrides": data.get("blocked_street_overrides", []),
    }


def load_tiger_references(ref_dir: Path):
    con = duckdb.connect()
    places_rows = con.execute(
        f"SELECT place_name FROM read_parquet('{ref_dir / 'ga_tiger_places.parquet'}')"
    ).fetchall()
    tiger_places: set[str] = set()
    tiger_places_low: dict[str, str] = {}
    for (pname,) in places_rows:
        norm_p = normalize_city_deterministic(pname)
        if norm_p:
            tiger_places.add(norm_p)
            tiger_places_low[norm_p.lower()] = norm_p

    roads_rows = con.execute(
        f"SELECT county, fullname, zip5 FROM read_parquet('{ref_dir / 'ga_tiger_roads.parquet'}')"
    ).fetchall()

    # Exact normalized sets and structured indexes for fast matching
    tiger_exact_by_county: dict[str, set[str]] = defaultdict(set)
    # (county, zip5) -> (pre, suffix, post) -> {core_low: canonical_street}
    tiger_by_cz_parts: dict[tuple[str, str], dict[tuple[str, str, str], dict[str, str]]] = defaultdict(
        lambda: defaultdict(dict)
    )
    # (county, zip5) -> (pre, core_low) -> set of canonical streets with non-empty suffix
    # (ignores post_dir when checking uniqueness so "Dresden" isn't snapped to "Dresden Pl"
    # when "Dresden Dr NE" also exists in the same ZIP!)
    tiger_by_cz_nosuf: dict[tuple[str, str], dict[tuple[str, str], set[str]]] = defaultdict(
        lambda: defaultdict(set)
    )
    # county -> (pre, suffix, post) -> {core_low: canonical_street}
    tiger_by_c_parts: dict[str, dict[tuple[str, str, str], dict[str, str]]] = defaultdict(
        lambda: defaultdict(dict)
    )

    for county, fullname, zip5 in roads_rows:
        norm_st = normalize_street_deterministic(fullname)
        if not norm_st:
            continue
        tiger_exact_by_county[county].add(norm_st.lower())
        pre, core, suf, post = parse_street_parts(norm_st)
        core_low = core.lower()
        if not core_low:
            continue
        tiger_by_c_parts[county][(pre, suf, post)][core_low] = norm_st
        if zip5:
            tiger_by_cz_parts[(county, zip5)][(pre, suf, post)][core_low] = norm_st
            if suf:
                tiger_by_cz_nosuf[(county, zip5)][(pre, core_low)].add(norm_st)

    return (
        tiger_places,
        tiger_places_low,
        tiger_exact_by_county,
        tiger_by_cz_parts,
        tiger_by_cz_nosuf,
        tiger_by_c_parts,
    )


def find_unique_best_match(
    query_low: str,
    candidates: dict[str, tuple[str, int]],
    *,
    min_len: int = 5,
    max_dist_short: int = 1,
    max_dist_long: int = 2,
    long_min_len: int = 9,
    min_ratio_short: float = 0.0,
    min_ratio_long: float = 0.88,
    require_same_first_char: bool = False,
    min_count_ratio: float = 0.0,
    query_count: int = 1,
) -> tuple[str, int, float] | None:
    """
    Find a strictly unique closest Levenshtein match in `candidates` ({cand_low: (display, weight)}).
    Returns (canonical_display, dist, ratio) or None if ambiguous or below threshold.
    """
    q_len = len(query_low)
    if q_len < min_len:
        return None
    max_dist = max_dist_long if q_len >= long_min_len else max_dist_short
    q_leet = leet_normalize(query_low)

    best_dist = max_dist + 1
    best_matches: list[tuple[str, int, float, int]] = []

    for cand_low, (display, weight) in candidates.items():
        if cand_low == query_low:
            continue
        if abs(len(cand_low) - q_len) > max_dist:
            continue
        if require_same_first_char and cand_low[0] != query_low[0]:
            continue
        if min_count_ratio > 0 and weight < query_count * min_count_ratio:
            continue

        # Fast-path digit-to-letter typos like D0nalsonville -> Donalsonville
        if q_leet == cand_low:
            dist = 1
            ratio = 0.99
        else:
            dist = Levenshtein.distance(query_low, cand_low)
            if dist > max_dist:
                continue
            ratio = Indel.normalized_similarity(query_low, cand_low)
            if dist == 1 and ratio < min_ratio_short:
                continue
            if dist == 2 and ratio < min_ratio_long:
                continue

        if dist < best_dist:
            best_dist = dist
            best_matches = [(display, dist, ratio, weight)]
        elif dist == best_dist:
            best_matches.append((display, dist, ratio, weight))

    if len(best_matches) == 1:
        display, dist, ratio, _ = best_matches[0]
        return (display, dist, ratio)
    return None


def main(argv: list[str] | None = None) -> None:
    backend_dir = get_project_root()
    parser = argparse.ArgumentParser(
        description="Generate auditable Tier 2 (TIGER/Line) + Tier 3 (fuzzy) override tables."
    )
    parser.add_argument(
        "--voters-parquet",
        type=Path,
        default=backend_dir / "data" / "votehistory" / "dataVoters.parquet",
    )
    parser.add_argument(
        "--ref-dir",
        type=Path,
        default=backend_dir / "data" / "reference",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=backend_dir / "data" / "voterHistory_overrides",
    )
    args = parser.parse_args(argv)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()

    print("Loading Census TIGER/Line references...")
    (
        tiger_places,
        tiger_places_low,
        tiger_exact_by_county,
        tiger_by_cz_parts,
        tiger_by_cz_nosuf,
        tiger_by_c_parts,
    ) = load_tiger_references(args.ref_dir)
    print(
        f"  Loaded {len(tiger_places)} TIGER places and "
        f"{sum(len(v) for v in tiger_exact_by_county.values()):,} county-roads in {time.time() - t0:.1f}s."
    )

    manual = load_manual_overrides(args.out_dir / "manual_overrides.json")
    blocked_streets = set(manual["blocked_street_overrides"])

    print("Aggregating distinct (county, zip, city, street) tuples from dataVoters.parquet...")
    con = duckdb.connect()
    raw_rows = con.execute(
        f"""
        SELECT countyCurrent, zip, city, streetName, count(*) AS cnt
        FROM read_parquet('{args.voters_parquet}/*/*.parquet')
        GROUP BY 1, 2, 3, 4
        """
    ).fetchall()
    print(f"  Loaded {len(raw_rows):,} raw address tuples ({sum(r[4] for r in raw_rows):,} voter rows).")

    # --- Pass 1: Tier 1 deterministic normalization ---
    # Track city stats & (county, zip5) -> Counter(city_t1)
    cz_city_counts: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    z_city_counts: dict[str, Counter[str]] = defaultdict(Counter)
    county_city_counts: dict[tuple[str, str], int] = defaultdict(int)
    county_city_zips: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)

    t1_records: list[tuple[str, str, str | None, str | None, int]] = []
    null_or_zip_city_voters = 0

    for raw_county, raw_zip, raw_city, raw_street, cnt in raw_rows:
        county = normalize_county(raw_county)
        if not county:
            continue
        zip5 = extract_zip5(raw_zip)
        city_t1 = normalize_city_deterministic(raw_city)
        street_t1 = normalize_street_deterministic(raw_street)
        t1_records.append((county, zip5, city_t1, street_t1, cnt))

        if city_t1:
            county_city_counts[(county, city_t1)] += cnt
            if zip5:
                cz_city_counts[(county, zip5)][city_t1] += cnt
                z_city_counts[zip5][city_t1] += cnt
                county_city_zips[(county, city_t1)][zip5] += cnt
        else:
            null_or_zip_city_voters += cnt

    # Build ZIP -> canonical city fallback table
    zip_city_fallback: list[tuple[str, str, str, int]] = []
    cz_dominant_city: dict[tuple[str, str], tuple[str, int]] = {}
    for (county, zip5), counter in sorted(cz_city_counts.items()):
        dom_city, dom_cnt = counter.most_common(1)[0]
        cz_dominant_city[(county, zip5)] = (dom_city, dom_cnt)
        zip_city_fallback.append((county, zip5, dom_city, dom_cnt))

    z_dominant_city: dict[str, tuple[str, int]] = {
        z: counter.most_common(1)[0] for z, counter in z_city_counts.items()
    }

    # --- Pass 2A: Tier 2 City Canonicalization ---
    # Index high-confidence cities per county (>= 50 voters OR in TIGER Places with >= 5 voters)
    county_anchor_cities: dict[str, dict[str, tuple[str, int]]] = defaultdict(dict)
    for (county, city_t1), cnt in county_city_counts.items():
        if cnt >= 50 or (city_t1.lower() in tiger_places_low and cnt >= 5):
            county_anchor_cities[county][city_t1.lower()] = (city_t1, cnt)

    city_overrides: dict[tuple[str, str], tuple[str, int, str]] = {}
    for (county, city_t1), cnt in sorted(county_city_counts.items(), key=lambda kv: kv[1]):
        manual_key = f"{county}|{city_t1}"
        if manual_key in manual["city_overrides"]:
            city_overrides[(county, city_t1)] = (manual["city_overrides"][manual_key], cnt, "manual")
            continue

        # Never override high-count cities or exact Census TIGER places (unless tiny typo)
        if cnt >= 50 or city_t1.lower() in tiger_places_low:
            continue

        # Check majority ZIP's dominant city first, then county anchor cities
        top_zips = county_city_zips[(county, city_t1)].most_common(1)
        matched: tuple[str, int, float] | None = None
        reason = ""

        if top_zips:
            primary_zip = top_zips[0][0]
            if (county, primary_zip) in cz_dominant_city:
                dom_city, dom_cnt = cz_dominant_city[(county, primary_zip)]
                if dom_city != city_t1 and dom_cnt >= max(25, cnt * 10):
                    matched = find_unique_best_match(
                        city_t1.lower(),
                        {dom_city.lower(): (dom_city, dom_cnt)},
                        max_dist_short=1,
                        max_dist_long=2,
                        long_min_len=7,
                        min_ratio_long=0.84,
                    )
                    if matched:
                        reason = "zip_city_typo"

        if not matched:
            matched = find_unique_best_match(
                city_t1.lower(),
                county_anchor_cities[county],
                max_dist_short=1,
                max_dist_long=2,
                long_min_len=7,
                min_ratio_long=0.85,
                min_count_ratio=10.0,
                query_count=cnt,
            )
            if matched:
                reason = "county_city_typo"

        if matched:
            # Never collapse a directional city ("East Dublin") into a non-directional city ("Dublin")
            if bool(CITY_DIR_PREFIX_RE.match(city_t1)) != bool(CITY_DIR_PREFIX_RE.match(matched[0])):
                continue
            city_overrides[(county, city_t1)] = (matched[0], cnt, reason)

    print(
        f"  Tier 2 Cities: {len(zip_city_fallback):,} (county, zip5) fallbacks "
        f"(recovers {null_or_zip_city_voters:,} blank/ZIP-in-city rows); "
        f"{len(city_overrides):,} city typo overrides ({sum(v[1] for v in city_overrides.values()):,} voters)."
    )

    # --- Re-aggregate streets after city canonicalization ---
    ccs_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    ccs_zips: dict[tuple[str, str, str], Counter[str]] = defaultdict(Counter)

    for county, zip5, city_t1, street_t1, cnt in t1_records:
        if not street_t1:
            continue
        if city_t1 is None:
            if (county, zip5) in cz_dominant_city:
                city_clean = cz_dominant_city[(county, zip5)][0]
            elif zip5 in z_dominant_city:
                city_clean = z_dominant_city[zip5][0]
            else:
                continue
        else:
            city_clean = city_overrides.get((county, city_t1), (city_t1, 0, ""))[0]

        ccs_counts[(county, city_clean, street_t1)] += cnt
        if zip5:
            ccs_zips[(county, city_clean, street_t1)][zip5] += cnt

    print(f"  Distinct Tier-1 (county, city, street) keys: {len(ccs_counts):,}")

    # --- Pass 2B: Tier 2 TIGER/Line Street Canonicalization ---
    street_overrides: dict[tuple[str, str, str], tuple[str, int, str]] = {}
    reason_counts: Counter[str] = Counter()
    reason_voters: Counter[str] = Counter()

    for (county, city, street_t1), cnt in ccs_counts.items():
        mkey = f"{county}|{city}|{street_t1}"
        if mkey in blocked_streets:
            continue
        if mkey in manual["street_overrides"]:
            target = manual["street_overrides"][mkey]
            street_overrides[(county, city, street_t1)] = (target, cnt, "manual")
            reason_counts["manual"] += 1
            reason_voters["manual"] += cnt
            continue

        # Already an exact TIGER/Line road in this county -> clean!
        if street_t1.lower() in tiger_exact_by_county[county]:
            continue

        pre, core, suf, post = parse_street_parts(street_t1)
        core_low = core.lower()
        if not core_low:
            continue

        top_zips = ccs_zips[(county, city, street_t1)].most_common(2)
        primary_zip = top_zips[0][0] if top_zips else ""
        primary_zip_share = (top_zips[0][1] / cnt) if (top_zips and cnt > 0) else 0.0

        # Rule T2-MissingSuffix: street has no suffix (e.g. "Roswell"), not a highway,
        # and TIGER has a UNIQUE road in that (county, primary_zip) with the exact same
        # (pre_dir, core) (across ALL post_dirs!) plus a suffix — AND the target road
        # actually has voters in this (county, city) (so real suffix-less streets like
        # "Broadway" in Columbus are preserved).
        if (
            suf == ""
            and len(core_low) >= 4
            and not HIGHWAY_CORE_RE.match(core_low)
            and not LETTERED_STREET_RE.match(street_t1)
            and primary_zip
            and primary_zip_share >= 0.85
        ):
            nosuf_matches = tiger_by_cz_nosuf[(county, primary_zip)].get((pre, core_low), set())
            if len(nosuf_matches) == 1:
                canon = next(iter(nosuf_matches))
                canon_cnt = ccs_counts.get((county, city, canon), 0)
                if (
                    canon.lower() != street_t1.lower()
                    and canon_cnt >= max(5, cnt)
                ):
                    street_overrides[(county, city, street_t1)] = (canon, cnt, "tiger_missing_suffix")
                    reason_counts["tiger_missing_suffix"] += 1
                    reason_voters["tiger_missing_suffix"] += cnt
                    continue

        # Rule T2-TigerTypo: low-frequency street spelling typo snapped to a TIGER/Line road
        # that ALSO has strong support in our voter roll (prevents snapping real streets to
        # occasional typos inside Census TIGER itself, like Tattnall -> Tatnall).
        if (
            cnt <= 25
            and len(core_low) >= 6
            and not HAS_DIGIT_RE.search(core_low)
            and not LETTERED_STREET_RE.match(street_t1)
        ):
            bucket_map = (
                tiger_by_cz_parts[(county, primary_zip)].get((pre, suf, post), {})
                if primary_zip
                else tiger_by_c_parts[county].get((pre, suf, post), {})
            )
            # Only consider TIGER roads that ALSO have meaningful voter support in this (county, city)
            cand_dict: dict[str, tuple[str, int]] = {}
            for k, v in bucket_map.items():
                if HAS_DIGIT_RE.search(k):
                    continue
                target_cnt = ccs_counts.get((county, city, v), 0)
                if target_cnt >= max(10, cnt * 4):
                    cand_dict[k] = (v, target_cnt)

            matched = find_unique_best_match(
                core_low,
                cand_dict,
                min_len=6,
                max_dist_short=1,
                max_dist_long=2,
                long_min_len=9,
                min_ratio_short=0.85,
                min_ratio_long=0.89,
                require_same_first_char=True,
            )
            if matched:
                canon = matched[0]
                if canon.lower() != street_t1.lower():
                    street_overrides[(county, city, street_t1)] = (canon, cnt, "tiger_typo")
                    reason_counts["tiger_typo"] += 1
                    reason_voters["tiger_typo"] += cnt
                    continue

    # --- Pass 2C: Within-City & Within-ZIP Unique Suffixed-Sibling Completion ---
    # Catches private/subdivision roads absent from TIGER ADDRFEAT (e.g. Abbey -> Abbey Rd,
    # Adam -> Adam Cir, Applecrisp -> Applecrisp Rd) and multi-ZIP major arteries
    # (e.g. Woodstock -> Woodstock Rd, Ralph McGill -> Ralph McGill Blvd NE).
    suffixed_by_cc: dict[tuple[str, str, str, str], list[tuple[str, int, str]]] = defaultdict(list)
    suffixed_by_ccz: dict[tuple[str, str, str, str, str], list[tuple[str, int, str]]] = defaultdict(list)

    for (county, city, street_t1), cnt in ccs_counts.items():
        canon = street_overrides.get((county, city, street_t1), (street_t1, 0, ""))[0]
        pre, core, suf, post = parse_street_parts(canon)
        if not core or not suf:
            continue
        core_low = core.lower()
        suffixed_by_cc[(county, city, pre, core_low)].append((canon, cnt, post))
        for z5, zcnt in ccs_zips[(county, city, street_t1)].items():
            if zcnt >= 1:
                suffixed_by_ccz[(county, city, z5, pre, core_low)].append((canon, zcnt, post))

    # Collapse duplicates if multiple raw variants mapped to the same canon
    def dedup_sibs(entries: list[tuple[str, int, str]]) -> list[tuple[str, int, str]]:
        totals: dict[str, tuple[int, str]] = {}
        for st, c, post in entries:
            prev_c, _ = totals.get(st, (0, post))
            totals[st] = (prev_c + c, post)
        return [(st, c, post) for st, (c, post) in totals.items()]

    suffixed_by_cc = {k: dedup_sibs(v) for k, v in suffixed_by_cc.items()}
    suffixed_by_ccz = {k: dedup_sibs(v) for k, v in suffixed_by_ccz.items()}

    for (county, city, street_t1), cnt in ccs_counts.items():
        mkey = f"{county}|{city}|{street_t1}"
        if mkey in blocked_streets or (county, city, street_t1) in street_overrides:
            continue
        pre, core, suf, post = parse_street_parts(street_t1)
        core_low = core.lower()
        if (
            suf != ""
            or len(core_low) < 4
            or HIGHWAY_CORE_RE.match(core_low)
            or LETTERED_STREET_RE.match(street_t1)
        ):
            continue

        # 1) Unique suffixed sibling in the same (county, city)
        sibs = suffixed_by_cc.get((county, city, pre, core_low), [])
        if post:
            sibs = [s for s in sibs if s[2] == post]
        if len(sibs) == 1:
            canon, canon_cnt, _ = sibs[0]
            if canon.lower() != street_t1.lower() and canon_cnt >= max(2, cnt):
                street_overrides[(county, city, street_t1)] = (canon, cnt, "city_missing_suffix")
                reason_counts["city_missing_suffix"] += 1
                reason_voters["city_missing_suffix"] += cnt
                continue

        # 2) If multiple suffixed siblings exist city-wide, check if unique within the primary ZIP
        top_zips = ccs_zips[(county, city, street_t1)].most_common(1)
        if top_zips:
            primary_zip, pcnt = top_zips[0]
            if cnt > 0 and (pcnt / cnt) >= 0.90:
                zsibs = suffixed_by_ccz.get((county, city, primary_zip, pre, core_low), [])
                if post:
                    zsibs = [s for s in zsibs if s[2] == post]
                if len(zsibs) == 1:
                    canon, canon_cnt, _ = zsibs[0]
                    if canon.lower() != street_t1.lower() and canon_cnt >= max(5, cnt):
                        street_overrides[(county, city, street_t1)] = (canon, cnt, "zip_missing_suffix")
                        reason_counts["zip_missing_suffix"] += 1
                        reason_voters["zip_missing_suffix"] += cnt
                        continue

    # --- Pass 3: Tier 3 Within-City Frequency-Weighted Fuzzy Clustering ---
    # Recompute counts after Tier 2 overrides so anchors reflect merged counts
    post_t2_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    for (county, city, street_t1), cnt in ccs_counts.items():
        canon = street_overrides.get((county, city, street_t1), (street_t1, 0, ""))[0]
        post_t2_counts[(county, city, canon)] += cnt

    # Build anchors per (county, city, pre, suf, post)
    # Anchor = voter_count >= 15 OR exact TIGER road in county
    anchors_by_cc_parts: dict[tuple[str, str, str, str, str], dict[str, tuple[str, int]]] = defaultdict(dict)
    rare_candidates: list[tuple[str, str, str, int]] = []

    for (county, city, street), cnt in post_t2_counts.items():
        in_tiger = street.lower() in tiger_exact_by_county[county]
        pre, core, suf, post = parse_street_parts(street)
        core_low = core.lower()
        if not core_low or HAS_DIGIT_RE.search(core_low) or LETTERED_STREET_RE.match(street):
            continue
        if cnt >= 20 or (in_tiger and cnt >= 10):
            anchors_by_cc_parts[(county, city, pre, suf, post)][core_low] = (street, cnt)
        elif cnt <= 5 and len(core_low) >= (8 if suf == "" else 7):
            rare_candidates.append((county, city, street, cnt))

    t3_map: dict[tuple[str, str, str], tuple[str, int, str]] = {}
    for county, city, street, cnt in rare_candidates:
        mkey = f"{county}|{city}|{street}"
        if mkey in blocked_streets or (county, city, street) in street_overrides:
            continue
        pre, core, suf, post = parse_street_parts(street)
        core_low = core.lower()
        anchor_bucket = anchors_by_cc_parts.get((county, city, pre, suf, post), {})
        if not anchor_bucket:
            continue
        matched = find_unique_best_match(
            core_low,
            anchor_bucket,
            min_len=7,
            max_dist_short=1,
            max_dist_long=2,
            long_min_len=10,
            min_ratio_short=0.88,
            min_ratio_long=0.92,
            require_same_first_char=True,
            min_count_ratio=10.0,
            query_count=cnt,
        )
        if matched and matched[0].lower() != street.lower():
            t3_map[(county, city, street)] = (matched[0], cnt, "fuzzy_cluster")
            reason_counts["fuzzy_cluster"] += 1
            reason_voters["fuzzy_cluster"] += cnt

    # Merge Tier 3 into street_overrides and resolve any multi-hop chains (e.g. T2-typo -> T2C-suffix -> T3)
    for k, v in t3_map.items():
        if k not in street_overrides:
            street_overrides[k] = v

    for k in list(street_overrides.keys()):
        county, city, orig_st = k
        target, cnt, reason = street_overrides[k]
        seen = {orig_st}
        while (county, city, target) in street_overrides and target not in seen:
            seen.add(target)
            next_target, _, next_reason = street_overrides[(county, city, target)]
            target = next_target
            if next_reason not in reason:
                reason = f"{reason}+{next_reason}"
        street_overrides[k] = (target, cnt, reason)

    # --- Write CSV override tables ---
    zip_csv = args.out_dir / "zip_city_fallback.csv"
    with open(zip_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["county", "zip5", "canonical_city", "voter_count"])
        for row in zip_city_fallback:
            w.writerow(row)

    city_csv = args.out_dir / "city_overrides.csv"
    with open(city_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["county", "city_t1", "canonical_city", "voter_count", "reason"])
        for (county, city_t1), (canon, cnt, reason) in sorted(
            city_overrides.items(), key=lambda kv: (-kv[1][1], kv[0])
        ):
            w.writerow([county, city_t1, canon, cnt, reason])

    street_csv = args.out_dir / "street_overrides.csv"
    with open(street_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["county", "city", "street_t1", "canonical_street", "voter_count", "reason"])
        for (county, city, street_t1), (canon, cnt, reason) in sorted(
            street_overrides.items(), key=lambda kv: (-kv[1][1], kv[0])
        ):
            w.writerow([county, city, street_t1, canon, cnt, reason])

    # Compute final post-all-tiers distinct counts for the report
    final_cities: set[tuple[str, str]] = set()
    final_streets: set[tuple[str, str, str]] = set()
    for county, city, street_t1 in ccs_counts:
        final_cities.add((county, city))
        canon_st = street_overrides.get((county, city, street_t1), (street_t1, 0, ""))[0]
        final_streets.add((county, city, canon_st))

    # --- Write human-readable audit report ---
    report_path = args.out_dir / "cleanup_report.md"
    lines: list[str] = [
        "# Voter History Data Cleanup Report",
        "",
        "## Summary Metrics",
        f"- **County-City pairs:** `{len(county_city_counts):,}` (Tier 1) -> `{len(final_cities):,}` (after Tier 2 city overrides)",
        f"- **County-City-Street keys:** `{len(ccs_counts):,}` (Tier 1) -> `{len(final_streets):,}` (after Tier 2 TIGER + Tier 3 fuzzy)",
        f"- **Blank / ZIP-in-city rows recovered via ZIP crosswalk:** `{null_or_zip_city_voters:,}` voters",
        f"- **City typo overrides:** `{len(city_overrides):,}` rules (`{sum(v[1] for v in city_overrides.values()):,}` voters)",
        f"- **Street overrides total:** `{len(street_overrides):,}` rules (`{sum(v[1] for v in street_overrides.values()):,}` voters)",
    ]
    for rname in (
        "tiger_missing_suffix",
        "city_missing_suffix",
        "zip_missing_suffix",
        "tiger_typo",
        "fuzzy_cluster",
        "manual",
    ):
        if reason_counts[rname]:
            lines.append(
                f"  - `{rname}`: `{reason_counts[rname]:,}` rules (`{reason_voters[rname]:,}` voters)"
            )

    lines += ["", "## Top City Overrides", "| County | Before (Tier 1) | After | Voters | Reason |", "|---|---|---|---|---|"]
    for (county, city_t1), (canon, cnt, reason) in sorted(
        city_overrides.items(), key=lambda kv: -kv[1][1]
    )[:30]:
        lines.append(f"| {county} | {city_t1} | {canon} | {cnt:,} | `{reason}` |")

    for section_title, filter_reason in [
        ("Top TIGER Missing-Suffix Fixes", "tiger_missing_suffix"),
        ("Top Within-City Missing-Suffix Fixes", "city_missing_suffix"),
        ("Top Within-ZIP Missing-Suffix Fixes", "zip_missing_suffix"),
        ("Top TIGER Typo Fixes", "tiger_typo"),
        ("Top Tier 3 Fuzzy Cluster Fixes", "fuzzy_cluster"),
    ]:
        lines += [
            "",
            f"## {section_title}",
            "| County | City | Before (Tier 1) | After | Voters |",
            "|---|---|---|---|---|",
        ]
        subset = [
            (k, v) for k, v in street_overrides.items() if v[2].startswith(filter_reason)
        ]
        for (county, city, st), (canon, cnt, _) in sorted(subset, key=lambda kv: -kv[1][1])[:25]:
            lines.append(f"| {county} | {city} | {st} | {canon} | {cnt:,} |")

    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    elapsed = time.time() - t0
    print(
        f"\nCompleted in {elapsed:.1f}s!\n"
        f"  Distinct streets: {len(ccs_counts):,} (Tier 1) -> {len(final_streets):,} (Tier 2+3)\n"
        f"  Wrote:\n"
        f"    {zip_csv}\n"
        f"    {city_csv}\n"
        f"    {street_csv}\n"
        f"    {report_path}"
    )


if __name__ == "__main__":
    main()
