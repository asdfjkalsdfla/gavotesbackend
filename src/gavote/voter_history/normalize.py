"""
voterHistory_normalize.py

Deterministic Tier 1 address/county/city/street normalization and component
parsing shared by:
  - voterHistory_build_overrides.py (Tier 2 TIGER/Line + Tier 3 fuzzy clustering)
  - voterHistoryProcess.py (production Spark pipeline)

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

from gavote.common.normalization import COUNTY_CANONICAL_MAP

# USPS Publication 28 street suffix standardization (lowercase -> standard display form).
SUFFIX_MAP: dict[str, str] = {
    "aly": "Aly",
    "alley": "Aly",
    "anx": "Anx",
    "annex": "Anx",
    "arc": "Arc",
    "arcade": "Arc",
    "av": "Ave",
    "ave": "Ave",
    "aven": "Ave",
    "avenue": "Ave",
    "blf": "Blf",
    "bluff": "Blf",
    "blfs": "Blfs",
    "bluffs": "Blfs",
    "blvd": "Blvd",
    "boul": "Blvd",
    "boulevard": "Blvd",
    "bnd": "Bnd",
    "bend": "Bnd",
    "br": "Br",
    "branch": "Br",
    "brg": "Brg",
    "bridge": "Brg",
    "brk": "Brk",
    "brook": "Brk",
    "byp": "Byp",
    "bypass": "Byp",
    "chase": "Chase",
    "cir": "Cir",
    "circ": "Cir",
    "circl": "Cir",
    "circle": "Cir",
    "cr": "Cir",
    "clf": "Clf",
    "cliff": "Clf",
    "clfs": "Clfs",
    "cliffs": "Clfs",
    "cmn": "Cmn",
    "common": "Cmn",
    "cmns": "Cmns",
    "commons": "Cmns",
    "cor": "Cor",
    "corner": "Cor",
    "creek": "Creek",
    "crk": "Creek",
    "ck": "Creek",
    "cres": "Cres",
    "crescent": "Cres",
    "crst": "Crst",
    "crest": "Crst",
    "ct": "Ct",
    "crt": "Ct",
    "court": "Ct",
    "cts": "Cts",
    "courts": "Cts",
    "cv": "Cv",
    "cove": "Cv",
    "ctr": "Ctr",
    "center": "Ctr",
    "dr": "Dr",
    "drv": "Dr",
    "drive": "Dr",
    "est": "Est",
    "estate": "Est",
    "ests": "Ests",
    "estates": "Ests",
    "expy": "Expy",
    "expwy": "Expy",
    "expressway": "Expy",
    "ext": "Ext",
    "extension": "Ext",
    "fls": "Fls",
    "falls": "Fls",
    "frd": "Frd",
    "ford": "Frd",
    "frst": "Frst",
    "forest": "Frst",
    "frk": "Frk",
    "fork": "Frk",
    "fwy": "Fwy",
    "freeway": "Fwy",
    "gdn": "Gdn",
    "garden": "Gdn",
    "gdns": "Gdns",
    "gardens": "Gdns",
    "gln": "Gln",
    "glen": "Gln",
    "grn": "Grn",
    "green": "Grn",
    "grv": "Grv",
    "grove": "Grv",
    "gtwy": "Gtwy",
    "gateway": "Gtwy",
    "hbr": "Hbr",
    "harbor": "Hbr",
    "hl": "Hl",
    "hill": "Hl",
    "hls": "Hls",
    "hills": "Hls",
    "holw": "Holw",
    "hollow": "Holw",
    "hts": "Hts",
    "heights": "Hts",
    "hvn": "Hvn",
    "haven": "Hvn",
    "hwy": "Hwy",
    "hiway": "Hwy",
    "highway": "Hwy",
    "jct": "Jct",
    "junction": "Jct",
    "knl": "Knl",
    "knoll": "Knl",
    "knls": "Knls",
    "knolls": "Knls",
    "lk": "Lk",
    "lake": "Lk",
    "lks": "Lks",
    "lakes": "Lks",
    "ln": "Ln",
    "lane": "Ln",
    "lndg": "Lndg",
    "landing": "Lndg",
    "loop": "Loop",
    "mall": "Mall",
    "mdw": "Mdw",
    "meadow": "Mdw",
    "mdws": "Mdws",
    "meadows": "Mdws",
    "mnr": "Mnr",
    "manor": "Mnr",
    "mt": "Mt",
    "mtn": "Mtn",
    "mountain": "Mtn",
    "orch": "Orch",
    "orchard": "Orch",
    "oval": "Oval",
    "overlook": "Ovrlk",
    "ovrlk": "Ovrlk",
    "ovlk": "Ovrlk",
    "ovl": "Ovrlk",
    "park": "Park",
    "pass": "Pass",
    "path": "Path",
    "pike": "Pike",
    "pkwy": "Pkwy",
    "parkway": "Pkwy",
    "pky": "Pkwy",
    "pl": "Pl",
    "place": "Pl",
    "plz": "Plz",
    "plaza": "Plz",
    "pne": "Pne",
    "pine": "Pne",
    "pnes": "Pnes",
    "pines": "Pnes",
    "pt": "Pt",
    "point": "Pt",
    "pts": "Pts",
    "points": "Pts",
    "rd": "Rd",
    "road": "Rd",
    "rdg": "Rdg",
    "ridge": "Rdg",
    "rdgs": "Rdgs",
    "ridges": "Rdgs",
    "rds": "Rds",
    "roads": "Rds",
    "riv": "Riv",
    "river": "Riv",
    "row": "Row",
    "rte": "Rte",
    "route": "Rte",
    "run": "Run",
    "shl": "Shl",
    "shoal": "Shl",
    "shls": "Shls",
    "shoals": "Shls",
    "shr": "Shr",
    "shore": "Shr",
    "shrs": "Shrs",
    "shores": "Shrs",
    "spg": "Spg",
    "spring": "Spg",
    "spgs": "Spgs",
    "springs": "Spgs",
    "spur": "Spur",
    "sq": "Sq",
    "square": "Sq",
    "st": "St",
    "str": "St",
    "street": "St",
    "sta": "Sta",
    "station": "Sta",
    "ter": "Ter",
    "terr": "Ter",
    "terrace": "Ter",
    "tr": "Trl",
    "trl": "Trl",
    "trail": "Trl",
    "trce": "Trce",
    "trace": "Trce",
    "trfy": "Trfy",
    "tpke": "Tpke",
    "turnpike": "Tpke",
    "vis": "Vis",
    "vista": "Vis",
    "vlg": "Vlg",
    "village": "Vlg",
    "vly": "Vly",
    "valley": "Vly",
    "vw": "Vw",
    "view": "Vw",
    "walk": "Walk",
    "way": "Way",
    "wy": "Way",
    "wl": "Wl",
    "wls": "Wls",
    "woods": "Woods",
    "xing": "Xing",
    "crossing": "Xing",
    "xrd": "Xrd",
    "crossroad": "Xrd",
}

# Only collapse/canonicalize these unambiguous street suffixes (avoid collapsing words
# like "Park", "Hill", "Lake", "Pine", "Spring", "River", "Forest" that often appear inside names).
STRICT_SUFFIX_KEYS: set[str] = {
    "aly", "alley",
    "ave", "av", "aven", "avenue",
    "blvd", "boul", "boulevard",
    "bnd", "bend",
    "byp", "bypass",
    "chase",
    "cir", "circ", "circl", "circle",
    "ct", "crt", "court",
    "cv", "cove",
    "dr", "drv", "drive",
    "expy", "expwy", "expressway",
    "ext", "extension",
    "fwy", "freeway",
    "gtwy", "gateway",
    "holw", "hollow",
    "hts", "heights",
    "hwy", "hiway", "highway",
    "knl", "knoll",
    "ln", "lane",
    "lndg", "landing",
    "loop",
    "ovl", "ovlk", "ovrlk", "overlook",
    "pass",
    "path",
    "pike",
    "pkwy", "parkway", "pky",
    "pl", "place",
    "plz", "plaza",
    "pt", "point",
    "rd", "road",
    "rdg", "ridge",
    "row",
    "rte", "route",
    "run",
    "sq", "square",
    "st", "str", "street",
    "ter", "terr", "terrace",
    "tpke", "turnpike",
    "trce", "trace",
    "tr", "trl", "trail",
    "walk",
    "way", "wy",
    "xing", "crossing",
}

DIRECTIONAL_MAP: dict[str, str] = {
    "n": "N",
    "north": "N",
    "s": "S",
    "south": "S",
    "e": "E",
    "east": "E",
    "w": "W",
    "west": "W",
    "ne": "NE",
    "northeast": "NE",
    "nw": "NW",
    "northwest": "NW",
    "se": "SE",
    "southeast": "SE",
    "sw": "SW",
    "southwest": "SW",
}

UPPERCASE_TOKENS: set[str] = {
    "ne", "nw", "se", "sw", "n", "s", "e", "w",
    "ga", "us", "sr", "cr", "mlk", "jfk", "fdr", "po",
    "ii", "iii", "iv", "vi", "vii", "viii", "ix",
    "afb",
}

ORDINAL_RE = re.compile(r"^(\d+)(st|nd|rd|th)$", re.IGNORECASE)
ZIP_ONLY_RE = re.compile(r"^\d{5}(?:[\s-]\d{4})?$")
ZIP5_RE = re.compile(r"\b(\d{5})\b")
NON_MC_WORDS = {
    "mch", "mach", "machine", "machinery", "mack", "mackerel", "macon",
}

# Road keywords where a following `#123` is a route number, not an apartment unit.
NUMBERED_ROAD_PRECEDING = {"hwy", "highway", "sr", "us", "ga", "rte", "route", "rd", "road"}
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
    if raw_county is None:
        return None
    cleaned = re.sub(r"\s+", " ", str(raw_county).strip())
    if not cleaned:
        return None
    key = cleaned.lower()
    if key in COUNTY_CANONICAL_MAP:
        return COUNTY_CANONICAL_MAP[key]
    return cleaned.title()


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

    # Remove quotes and stray periods; collapse whitespace
    s = s.replace('"', "").replace("`", "")
    s = re.sub(r"\s+", " ", s).strip(" ,.;")
    if not s or ZIP_ONLY_RE.fullmatch(s):
        return None

    # Expand common leading city abbreviations so St. Marys / St Marys -> Saint Marys,
    # E Dublin -> East Dublin, W Point -> West Point, etc.
    s = re.sub(r"^(?:st\.?|saint)\s+", "Saint ", s, flags=re.IGNORECASE)
    s = re.sub(r"^(?:mt\.?|mount)\s+", "Mount ", s, flags=re.IGNORECASE)
    s = re.sub(r"^(?:ft\.?|fort)\s+", "Fort ", s, flags=re.IGNORECASE)
    s = re.sub(r"^e\.?\s+", "East ", s, flags=re.IGNORECASE)
    s = re.sub(r"^w\.?\s+", "West ", s, flags=re.IGNORECASE)
    s = re.sub(r"^n\.?\s+", "North ", s, flags=re.IGNORECASE)
    s = re.sub(r"^s\.?\s+", "South ", s, flags=re.IGNORECASE)

    # Remove remaining dots inside city names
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

    # Strip quotes, backticks, stray commas/semicolons
    s = s.replace('"', "").replace("`", "").replace(",", " ").replace(";", " ")
    # Replace '/' with '-' so URLs like /streets/{county}_{city}_{street} never break
    s = re.sub(r"\s*/\s*", "-", s)

    # Handle '#' cleanly: strip apartment/unit after street suffix (e.g., "Montgomery St #2"),
    # except for numbered routes like "Forest Service Rd #1044" or "Highway #520".
    if "#" in s:
        low_s = s.lower()
        if "forest service" not in low_s and "state rd" not in low_s and "county rd" not in low_s:
            s = UNIT_AFTER_SUFFIX_RE.sub(r"\1", s)
        s = s.replace("#", " ")

    # Remove periods (St. -> St, Dr. -> Dr, M.L.K. -> Mlk -> MLK)
    s = s.replace(".", "")
    s = re.sub(r"\s+", " ", s).strip(" -")
    if not s:
        return None

    tokens = s.split(" ")

    # Normalize leading highway/route prefixes:
    # "State Route 20" / "State Hwy 20" -> "GA Hwy 20" left as "State Rte 20" or standardized?
    # Keep "GA Hwy", "US Hwy", and normalize leading "Highway" -> "Hwy" (matching TIGER/USPS).
    low_tokens = [t.lower() for t in tokens]

    # Leading "Highway" -> "Hwy" when followed by a number/name
    if len(tokens) >= 2 and low_tokens[0] in ("highway", "hiway"):
        tokens[0] = "Hwy"
        low_tokens[0] = "hwy"
    # "Ga Highway 12" -> "GA Hwy 12", "Us Highway 41" -> "US Hwy 41"
    if len(tokens) >= 3 and low_tokens[0] in ("ga", "us", "state") and low_tokens[1] in ("highway", "hiway"):
        tokens[1] = "Hwy"
        low_tokens[1] = "hwy"

    # Leading "St" -> "Saint" (only when leading and followed by a name, e.g. "St Clair Dr")
    if len(tokens) >= 2 and low_tokens[0] == "st":
        tokens[0] = "Saint"
        low_tokens[0] = "saint"

    # Leading "Mt" -> "Mount" (matches GA majority: Mount 14k vs Mt 2k)
    if len(tokens) >= 2 and low_tokens[0] == "mt":
        tokens[0] = "Mount"
        low_tokens[0] = "mount"

    # Leading full directional ("North Peachtree Rd" -> "N Peachtree Rd") ONLY when >= 3 tokens
    # and the second token is NOT a street suffix (so "North Ave NE" stays "North Ave NE").
    if (
        len(tokens) >= 3
        and low_tokens[0] in ("north", "south", "east", "west")
        and low_tokens[1] not in STRICT_SUFFIX_KEYS
    ):
        tokens[0] = DIRECTIONAL_MAP[low_tokens[0]]
        low_tokens[0] = tokens[0].lower()

    # Handle trailing directional (e.g., NE, NW, SE, SW, N, S, E, W) and repeated suffixes.
    # First check pattern: [..., SUFFIX, QUADRANT, SAME_SUFFIX] (e.g., "Peachtree Road Ne Rd")
    if (
        len(tokens) >= 4
        and low_tokens[-1] in STRICT_SUFFIX_KEYS
        and low_tokens[-2] in DIRECTIONAL_MAP
        and low_tokens[-3] in STRICT_SUFFIX_KEYS
        and SUFFIX_MAP[low_tokens[-1]] == SUFFIX_MAP[low_tokens[-3]]
    ):
        tokens.pop()
        low_tokens.pop()

    # Pull off trailing directional if present (only if len >= 2 and not sole word)
    trailing_dir: str | None = None
    if len(tokens) >= 2 and low_tokens[-1] in DIRECTIONAL_MAP:
        # Don't strip if it's e.g. "Hwy 19 N" — wait, keeping "N" as trailing_dir and reattaching it preserves "Hwy 19 N"!
        trailing_dir = DIRECTIONAL_MAP[low_tokens[-1]]
        tokens.pop()
        low_tokens.pop()

    # Canonicalize trailing street suffix(es) and collapse consecutive duplicates
    # e.g. ["Peachtree", "Road", "Road", "Rd"] -> ["Peachtree", "Rd"]
    if len(tokens) >= 2 and low_tokens[-1] in STRICT_SUFFIX_KEYS:
        canon_suffix = SUFFIX_MAP[low_tokens[-1]]
        tokens[-1] = canon_suffix
        low_tokens[-1] = canon_suffix.lower()
        while (
            len(tokens) >= 3
            and low_tokens[-2] in STRICT_SUFFIX_KEYS
            and SUFFIX_MAP[low_tokens[-2]] == canon_suffix
        ):
            tokens.pop(-2)
            low_tokens.pop(-2)

    # Re-attach trailing directional
    if trailing_dir is not None:
        tokens.append(trailing_dir)

    # Smart title-case every token
    formatted = [smart_title_token(t) for t in tokens]

    # Fix special multi-word casing: "Mlk" -> "MLK", "Us" -> "US", "Ga" -> "GA" (already in UPPERCASE_TOKENS)
    return " ".join(formatted)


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

    # Post-directional
    if len(tokens) >= 2 and tokens[-1].lower() in DIRECTIONAL_MAP:
        post_dir = DIRECTIONAL_MAP[tokens[-1].lower()]
        tokens = tokens[:-1]

    # Suffix
    if len(tokens) >= 2 and tokens[-1].lower() in STRICT_SUFFIX_KEYS:
        suffix = SUFFIX_MAP[tokens[-1].lower()]
        tokens = tokens[:-1]

    # Pre-directional (only if at least 1 core token remains)
    if len(tokens) >= 2 and tokens[0].lower() in ("n", "s", "e", "w", "ne", "nw", "se", "sw"):
        pre_dir = tokens[0].upper()
        tokens = tokens[1:]

    core = " ".join(tokens)
    return (pre_dir, core, suffix, post_dir)


def normalize_person_name(raw_name: str | None) -> str | None:
    """Gentle display-name casing cleanup (fixes McDonald, O'Brien, II/III) without altering spelling."""
    if raw_name is None:
        return None
    s = re.sub(r"\s+", " ", str(raw_name).strip())
    if not s:
        return None
    return " ".join(smart_title_token(tok) for tok in s.split(" "))
