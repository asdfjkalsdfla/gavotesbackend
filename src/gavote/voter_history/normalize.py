"""
Deterministic Tier 1 address/county/city/street normalization and component
parsing shared by:
  - gavote.voter_history.build_overrides (Tier 2 TIGER/Line + Tier 3 fuzzy clustering)
  - gavote.voter_history.process (production Spark pipeline)

Design principles:
  - Pure Python, zero external APIs, 100% deterministic.
  - Preserves exact frontendHistory county IDs (159 GA counties, fixing Benhill -> Ben Hill
    and Jeffdavis -> Jeff Davis without breaking Dekalb/Mcduffie/Mcintosh URLs).
  - USPS Publication 28 street standardization + repeated-suffix collapsing
    (e.g. "Peachtree Rd Rd Rd Ne" -> "Peachtree Rd NE", "Piedmont Avenue Ave Ne" -> "Piedmont Ave NE").
  - URL-safe output (no '/', '#', or stray dots/double spaces in street/city names).
"""

from __future__ import annotations

import re

from gavote.common.config import load_normalization_tables
from gavote.common.normalization import COUNTY_CANONICAL_MAP, normalize_county_display


def _invert_aliases(groups: dict[str, list[str]]) -> dict[str, str]:
    return {alias: canonical for canonical, aliases in groups.items() for alias in aliases}


_TABLES = load_normalization_tables()

SUFFIX_MAP: dict[str, str] = _invert_aliases(_TABLES["street_suffix_aliases"])
DIRECTIONAL_MAP: dict[str, str] = _invert_aliases(_TABLES["directional_aliases"])
CITY_PREFIX_MAP: dict[str, str] = _invert_aliases(_TABLES["city_prefix_aliases"])
UPPERCASE_TOKENS: set[str] = set(_TABLES["uppercase_tokens"])
NON_MC_WORDS: set[str] = set(_TABLES["non_mc_words"])

ORDINAL_RE = re.compile(r"^(\d+)(st|nd|rd|th)$", re.IGNORECASE)
ZIP_ONLY_RE = re.compile(r"^\d{5}(?:[\s-]\d{4})?$")
ZIP5_RE = re.compile(r"\b(\d{5})\b")

_CITY_PREFIX_ALT = "|".join(
    sorted((re.escape(k) for k in CITY_PREFIX_MAP), key=len, reverse=True)
)
CITY_PREFIX_RE = re.compile(rf"^({_CITY_PREFIX_ALT})\.?\s+", re.IGNORECASE)

UNIT_AFTER_SUFFIX_RE = re.compile(
    r"\b(rd|road|dr|drive|st|street|ave|avenue|ln|lane|ct|court|blvd|boulevard|way|pl|place|cir|circle|trl|trail|pkwy|parkway|ter|terrace)\s+#\s*[a-z0-9-]+\s*$",
    re.IGNORECASE,
)


def extract_zip5(raw_zip: str | None) -> str:
    if not raw_zip:
        return ""
    m = ZIP5_RE.search(str(raw_zip).strip())
    return m.group(1) if m else ""


def normalize_county(raw_county: str | None) -> str | None:
    return normalize_county_display(raw_county) or None


def _format_single_word(word: str, *, allow_mc: bool = True) -> str:
    if not word:
        return ""
    low = word.lower()

    # Keep ordinals like 1st, 2nd, 3rd, 17th lowercase on suffix
    ord_m = ORDINAL_RE.match(low)
    if ord_m:
        return f"{ord_m.group(1)}{ord_m.group(2).lower()}"

    if low in UPPERCASE_TOKENS:
        return low.upper()

    # O'Brien, O'Neal, D'Angelo
    if len(low) >= 3 and low[1] == "'" and low[0] in ("o", "d"):
        return f"{low[0].upper()}'{low[2].upper()}{low[3:]}"

    # McDonough, McRae, McGinnis, McFarland, etc.
    if allow_mc and len(low) >= 4 and low.startswith("mc") and low not in NON_MC_WORDS:
        return f"Mc{low[2].upper()}{low[3:]}"

    return word[0].upper() + low[1:]


def smart_title_token(token: str, *, allow_mc: bool = True) -> str:
    if "-" in token:
        return "-".join(_format_single_word(part, allow_mc=allow_mc) for part in token.split("-"))
    return _format_single_word(token, allow_mc=allow_mc)


def normalize_city_deterministic(raw_city: str | None) -> str | None:
    """Tier 1 deterministic city normalization. Returns None if blank or numeric ZIP."""
    if raw_city is None:
        return None
    s = str(raw_city).strip()
    if not s:
        return None

    s = s.replace('"', "").replace("`", "")
    s = re.sub(r"\s+", " ", s).strip(" ,.;")
    if not s or ZIP_ONLY_RE.fullmatch(s):
        return None

    # Expand common leading city abbreviations (St. Marys -> Saint Marys, E Dublin -> East Dublin, etc.)
    s = CITY_PREFIX_RE.sub(lambda m: f"{CITY_PREFIX_MAP[m.group(1).lower()]} ", s, count=1)

    s = s.replace(".", "")
    s = re.sub(r"\s+", " ", s).strip()
    if not s:
        return None

    return " ".join(smart_title_token(tok) for tok in s.split(" "))


def normalize_street_deterministic(raw_street: str | None) -> str | None:
    """Tier 1 deterministic USPS Pub 28 street normalization."""
    if raw_street is None:
        return None
    s = str(raw_street).strip()
    if not s:
        return None

    s = s.replace('"', "").replace("`", "").replace(",", " ").replace(";", " ")
    # Replace '/' with '-' so URLs like /streets/{county}_{city}_{street} never break
    s = re.sub(r"\s*/\s*", "-", s)

    # Strip apartment/unit after street suffix (e.g., "Montgomery St #2"),
    # except for numbered routes like "Forest Service Rd #1044".
    if "#" in s:
        low_s = s.lower()
        if "forest service" not in low_s and "state rd" not in low_s and "county rd" not in low_s:
            s = UNIT_AFTER_SUFFIX_RE.sub(r"\1", s)
        s = s.replace("#", " ")

    s = s.replace(".", "")
    s = re.sub(r"\s+", " ", s).strip(" -")
    if not s:
        return None

    tokens = s.split(" ")
    low_tokens = [t.lower() for t in tokens]

    # Leading highway / prefix expansions
    if len(tokens) >= 2 and low_tokens[0] in ("highway", "hiway"):
        tokens[0], low_tokens[0] = "Hwy", "hwy"
    if len(tokens) >= 3 and low_tokens[0] in ("ga", "us", "state") and low_tokens[1] in ("highway", "hiway"):
        tokens[1], low_tokens[1] = "Hwy", "hwy"
    if len(tokens) >= 2 and low_tokens[0] == "st":
        tokens[0], low_tokens[0] = "Saint", "saint"
    if len(tokens) >= 2 and low_tokens[0] == "mt":
        tokens[0], low_tokens[0] = "Mount", "mount"

    # Leading full directional ("North Peachtree Rd" -> "N Peachtree Rd") ONLY when >= 3 tokens
    # and the second token is NOT a street suffix (so "North Ave NE" stays "North Ave NE").
    if (
        len(tokens) >= 3
        and low_tokens[0] in ("north", "south", "east", "west")
        and low_tokens[1] not in SUFFIX_MAP
    ):
        tokens[0] = DIRECTIONAL_MAP[low_tokens[0]]
        low_tokens[0] = tokens[0].lower()

    # Collapse [..., SUFFIX, QUADRANT, SAME_SUFFIX] (e.g., "Peachtree Road Ne Rd")
    if (
        len(tokens) >= 4
        and low_tokens[-1] in SUFFIX_MAP
        and low_tokens[-2] in DIRECTIONAL_MAP
        and low_tokens[-3] in SUFFIX_MAP
        and SUFFIX_MAP[low_tokens[-1]] == SUFFIX_MAP[low_tokens[-3]]
    ):
        tokens.pop()
        low_tokens.pop()

    # Pull off trailing directional if present (only if len >= 2)
    trailing_dir: str | None = None
    if len(tokens) >= 2 and low_tokens[-1] in DIRECTIONAL_MAP:
        trailing_dir = DIRECTIONAL_MAP[low_tokens[-1]]
        tokens.pop()
        low_tokens.pop()

    # Canonicalize trailing street suffix and collapse consecutive duplicates
    if len(tokens) >= 2 and low_tokens[-1] in SUFFIX_MAP:
        canon_suffix = SUFFIX_MAP[low_tokens[-1]]
        tokens[-1], low_tokens[-1] = canon_suffix, canon_suffix.lower()
        while (
            len(tokens) >= 3
            and low_tokens[-2] in SUFFIX_MAP
            and SUFFIX_MAP[low_tokens[-2]] == canon_suffix
        ):
            tokens.pop(-2)
            low_tokens.pop(-2)

    if trailing_dir is not None:
        tokens.append(trailing_dir)

    return " ".join(smart_title_token(t) for t in tokens)


def parse_street_parts(normalized_street: str | None) -> tuple[str, str, str, str]:
    """
    Split a Tier-1-normalized street name into (pre_dir, core, suffix, post_dir).
    Used by Tier 2 (TIGER/Line) and Tier 3 (fuzzy clustering) to enforce strict
    guardrails so distinct streets like 'Peachtree St NE' and 'Peachtree Rd NE'
    are NEVER merged together.
    """
    if not normalized_street:
        return ("", "", "", "")

    tokens = normalized_street.split(" ")
    pre_dir = ""
    post_dir = ""
    suffix = ""

    if len(tokens) >= 2 and tokens[-1].lower() in DIRECTIONAL_MAP:
        post_dir = DIRECTIONAL_MAP[tokens[-1].lower()]
        tokens = tokens[:-1]

    if len(tokens) >= 2 and tokens[-1].lower() in SUFFIX_MAP:
        suffix = SUFFIX_MAP[tokens[-1].lower()]
        tokens = tokens[:-1]

    if len(tokens) >= 2 and tokens[0].lower() in ("n", "s", "e", "w", "ne", "nw", "se", "sw"):
        pre_dir = tokens[0].upper()
        tokens = tokens[1:]

    return (pre_dir, " ".join(tokens), suffix, post_dir)


def normalize_person_name(raw_name: str | None) -> str | None:
    """Gentle display-name casing cleanup (fixes McDonald, O'Brien, II/III) without altering spelling."""
    if raw_name is None:
        return None
    s = re.sub(r"\s+", " ", str(raw_name).strip())
    if not s:
        return None
    return " ".join(smart_title_token(tok) for tok in s.split(" "))


__all__ = [
    "CITY_PREFIX_MAP",
    "COUNTY_CANONICAL_MAP",
    "DIRECTIONAL_MAP",
    "NON_MC_WORDS",
    "SUFFIX_MAP",
    "UPPERCASE_TOKENS",
    "extract_zip5",
    "normalize_city_deterministic",
    "normalize_county",
    "normalize_person_name",
    "normalize_street_deterministic",
    "parse_street_parts",
    "smart_title_token",
]
