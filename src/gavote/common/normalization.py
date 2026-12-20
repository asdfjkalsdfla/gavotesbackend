"""Shared county and precinct normalization & matching logic."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass

import pandas as pd
from thefuzz import process

# Match frontendHistory/src/content/counties/*.json IDs exactly.
COUNTY_CANONICAL_MAP: dict[str, str] = {
    "dekalb": "Dekalb",
    "mcduffie": "Mcduffie",
    "mcintosh": "Mcintosh",
    "ben hill": "Ben Hill",
    "benhill": "Ben Hill",
    "jeff davis": "Jeff Davis",
    "jeffdavis": "Jeff Davis",
}

PRECINCT_ABBREV_MAP: dict[str, str] = {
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


def normalize_county_display(raw_name: str | None) -> str:
    """Return canonical Title-Case county name matching frontendHistory county IDs."""
    if not raw_name:
        return ""
    cleaned = re.sub(r"\s+", " ", str(raw_name).strip())
    if not cleaned:
        return ""
    key = cleaned.lower()
    if key in COUNTY_CANONICAL_MAP:
        return COUNTY_CANONICAL_MAP[key]
    return cleaned.title()


def normalize_county_upper(raw_name: str | None) -> str:
    """Return canonical UPPERCASE county name for election results & absentee files."""
    if not raw_name:
        return ""
    cleaned = re.sub(r"\s+", " ", str(raw_name).strip()).upper()
    if cleaned.startswith("BENHILL"):
        return "BEN HILL"
    if cleaned.startswith("JEFFDAVIS"):
        return "JEFF DAVIS"
    return cleaned


def normalize_precinct_name(name: str) -> str:
    """Normalize a precinct name for fuzzy/exact matching against shapefile labels."""
    s = str(name).upper().strip()
    # Remove parenthetical municipal suffixes like "(DEC)" or "(STC)"
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"[^A-Z0-9\s]", " ", s)
    tokens = [PRECINCT_ABBREV_MAP.get(tok, tok) for tok in s.split()]
    return " ".join(tokens)


@dataclass(frozen=True)
class CountyPrecinctIndex:
    id_to_name: dict[str, str]
    id_nozero_to_id: dict[str, str | None]
    upper_name_to_id: dict[str, str]
    norm_name_to_id: dict[str, str]
    norm_labels: list[str]


@dataclass(frozen=True)
class PrecinctMatch:
    precinct_id: str
    map_label: str
    score: float


def build_county_precinct_index(df_county: pd.DataFrame) -> CountyPrecinctIndex:
    """Build lookup tables for a single county's shapefile precincts."""
    id_to_name = dict(zip(df_county["precinct"], df_county["precinctName"], strict=True))
    id_nozero_to_id: dict[str, str | None] = {}
    for pid in df_county["precinct"]:
        nz = pid.lstrip("0") or "0"
        if nz not in id_nozero_to_id:
            id_nozero_to_id[nz] = pid
        else:
            id_nozero_to_id[nz] = None  # ambiguous across multiple IDs

    upper_name_to_id = dict(
        zip(df_county["precinctName"].str.upper(), df_county["precinct"], strict=True)
    )
    norm_name_to_id = dict(zip(df_county["normLabel"], df_county["precinct"], strict=True))
    return CountyPrecinctIndex(
        id_to_name=id_to_name,
        id_nozero_to_id=id_nozero_to_id,
        upper_name_to_id=upper_name_to_id,
        norm_name_to_id=norm_name_to_id,
        norm_labels=list(norm_name_to_id.keys()),
    )


def load_map_precinct_index(map_csv_path: str) -> dict[str, CountyPrecinctIndex]:
    """Load GA_precincts_id_to_name.csv and index precincts by UPPERCASE county."""
    if not os.path.isfile(map_csv_path):
        raise FileNotFoundError(f"Map precinct CSV not found: {map_csv_path}")

    mp = pd.read_csv(map_csv_path, dtype=str).dropna(subset=["county", "precinct"])
    mp["county"] = mp["county"].apply(normalize_county_upper)
    mp["precinct"] = mp["precinct"].str.upper().str.strip()
    mp["precinctName"] = mp["precinctName"].fillna("").str.strip()
    mp["normLabel"] = mp["precinctName"].apply(normalize_precinct_name)

    return {
        county: build_county_precinct_index(grp)
        for county, grp in mp.groupby("county")
    }


def match_precinct(
    raw_precinct: str,
    index: CountyPrecinctIndex,
    *,
    manual_override_id: str | None = None,
    match_leading_token_nozero: bool = False,
    fuzzy_match_id_fallback: bool = False,
    unmatched_id: str = "??",
) -> PrecinctMatch:
    """Match a raw precinct code or label to a shapefile precinct ID within a county."""
    p_stripped = str(raw_precinct).strip()
    p_upper = p_stripped.upper()
    p_norm = normalize_precinct_name(p_stripped)
    first_space_tok = p_upper.split(" ")[0].strip() if p_upper else ""
    first_tok = first_space_tok.split("-")[0].strip() if first_space_tok else ""

    # 1. Manual override (only if target precinct ID exists in this shapefile)
    if manual_override_id:
        candidate_id = str(manual_override_id).upper().strip()
        if candidate_id in index.id_to_name:
            return PrecinctMatch(candidate_id, index.id_to_name[candidate_id], 100.0)
        cand_nz = candidate_id.lstrip("0") or "0"
        resolved = index.id_nozero_to_id.get(cand_nz)
        if resolved is not None:
            return PrecinctMatch(resolved, index.id_to_name[resolved], 100.0)

    # 2. Single-precinct county
    if len(index.id_to_name) == 1:
        pid = next(iter(index.id_to_name))
        return PrecinctMatch(pid, index.id_to_name[pid], 100.0)

    # 3. Exact match on precinct ID
    if p_upper in index.id_to_name:
        return PrecinctMatch(p_upper, index.id_to_name[p_upper], 100.0)

    # 4. Exact match on precinct ID ignoring leading zeros (unambiguous)
    p_nz = p_upper.lstrip("0") or "0"
    resolved_nz = index.id_nozero_to_id.get(p_nz)
    if resolved_nz is not None:
        return PrecinctMatch(resolved_nz, index.id_to_name[resolved_nz], 100.0)

    # 5. Exact match on precinctName (raw or normalized)
    if p_upper in index.upper_name_to_id:
        pid = index.upper_name_to_id[p_upper]
        return PrecinctMatch(pid, index.id_to_name[pid], 100.0)
    if p_norm in index.norm_name_to_id:
        pid = index.norm_name_to_id[p_norm]
        return PrecinctMatch(pid, index.id_to_name[pid], 99.0)

    # 6. Leading-token precinct ID match (e.g., "1-01 ...", "307 EAST KINGSLAND", "051 - MT YONAH")
    for cand in (first_space_tok, f"{first_space_tok}C", first_tok, f"{first_tok}C"):
        if not cand:
            continue
        if cand in index.id_to_name:
            return PrecinctMatch(cand, index.id_to_name[cand], 98.0)
        if match_leading_token_nozero:
            cand_nz = cand.lstrip("0") or "0"
            resolved = index.id_nozero_to_id.get(cand_nz)
            if resolved is not None:
                return PrecinctMatch(resolved, index.id_to_name[resolved], 97.0)

    # 7. Fuzzy match on normalized precinctName (and optionally precinct ID)
    best_name = process.extractOne(p_norm, index.norm_labels)
    best_id = (
        process.extractOne(p_upper, list(index.id_to_name.keys()))
        if fuzzy_match_id_fallback
        else None
    )

    if best_name and (not best_id or best_name[1] >= best_id[1]):
        pid = index.norm_name_to_id[best_name[0]]
        return PrecinctMatch(pid, index.id_to_name[pid], float(best_name[1]))
    if best_id:
        pid = best_id[0]
        return PrecinctMatch(pid, index.id_to_name[pid], float(best_id[1]))

    return PrecinctMatch(unmatched_id, "??", 0.0)
