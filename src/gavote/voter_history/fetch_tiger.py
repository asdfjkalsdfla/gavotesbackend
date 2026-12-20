#!/usr/bin/env python3
"""
voterHistory_fetch_tiger.py

Downloads Georgia (state FIPS 13) Census TIGER/Line reference datasets directly
into compact local Parquet files under backend/data/reference/:

  1. ga_counties.parquet     — All 159 GA counties (FIPS -> canonical frontendHistory name)
  2. ga_tiger_places.parquet — All GA Census Places (incorporated cities + CDPs)
  3. ga_tiger_roads.parquet  — All named road segments + ZIP codes across all 159 GA counties
                               from TIGER/Line ADDRFEAT (parses only .dbf in memory)

Usage:
  uv run python voterHistory_fetch_tiger.py
  uv run python voterHistory_fetch_tiger.py --year 2026 --workers 12
"""

import argparse
import io
import re
import struct
import time
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import duckdb
import pandas as pd

from gavote.common.config import get_project_root
from gavote.common.normalization import (
    normalize_county_display as canonical_county_name,
)

STATE_FIPS = "13"  # Georgia
TIGER_BASE = "https://www2.census.gov/geo/tiger"
USER_AGENT = "GAVotesVoterHistoryCleanup/1.0 (local-reference-fetch)"


def fetch_bytes(url: str, retries: int = 5, timeout: int = 60, expect_zip: bool = True) -> bytes:
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = resp.read()
            if expect_zip and (len(data) < 4 or data[:2] != b"PK"):
                raise ValueError(f"Non-zip response ({len(data)} bytes) from {url}")
            return data
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            last_err = exc
            if attempt < retries:
                time.sleep(2.0 * attempt)
    raise RuntimeError(f"Failed to fetch {url} after {retries} attempts: {last_err}")


def read_dbf_from_zip(zip_bytes: bytes, columns: set[str]) -> list[dict[str, str]]:
    """Parse selected columns from the .dbf file inside a TIGER/Line shapefile zip."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        dbf_names = [n for n in zf.namelist() if n.lower().endswith(".dbf")]
        if not dbf_names:
            raise ValueError("No .dbf file found inside zip archive")
        data = zf.read(dbf_names[0])

    # dBase III/IV header: 32 bytes
    _, _, _, _, num_records, header_len, record_len = struct.unpack("<BBBBIHH20x", data[:32])

    # Parse 32-byte field descriptors starting at byte 32 until 0x0D terminator
    fields: list[tuple[str, int, int]] = []
    offset = 32
    field_pos = 1  # byte 0 of each record is deletion flag
    while offset < header_len and data[offset] != 0x0D:
        raw_name = data[offset : offset + 11]
        name = raw_name.split(b"\x00", 1)[0].decode("ascii", errors="ignore").strip()
        field_len = data[offset + 16]
        if name in columns:
            fields.append((name, field_pos, field_pos + field_len))
        field_pos += field_len
        offset += 32

    rows: list[dict[str, str]] = []
    pos = header_len
    for _ in range(num_records):
        rec = data[pos : pos + record_len]
        pos += record_len
        if not rec or rec[0:1] == b"*":  # deleted record
            continue
        row = {
            name: rec[start:end].decode("latin-1", errors="replace").strip()
            for name, start, end in fields
        }
        rows.append(row)
    return rows


def resolve_tiger_url(subpath_template: str, preferred_year: int) -> tuple[int, str]:
    """Try preferred_year then previous years until a 200 URL is found."""
    for year in (preferred_year, preferred_year - 1, preferred_year - 2):
        url = f"{TIGER_BASE}/TIGER{year}/{subpath_template.format(year=year)}"
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                if resp.status == 200:
                    return year, url
        except urllib.error.URLError:
            continue
    raise RuntimeError(f"Could not resolve TIGER URL for {subpath_template} near {preferred_year}")


def fetch_counties(preferred_year: int) -> pd.DataFrame:
    year, url = resolve_tiger_url("COUNTY/tl_{year}_us_county.zip", preferred_year)
    print(f"Downloading GA counties from TIGER{year}: {url}")
    raw = fetch_bytes(url)
    rows = read_dbf_from_zip(raw, {"STATEFP", "COUNTYFP", "GEOID", "NAME"})
    ga_rows = []
    for r in rows:
        if r.get("STATEFP") != STATE_FIPS:
            continue
        ga_rows.append(
            {
                "county_fips": r["GEOID"],
                "tiger_name": r["NAME"],
                "county": canonical_county_name(r["NAME"]),
            }
        )
    df = pd.DataFrame(ga_rows).sort_values("county_fips").reset_index(drop=True)
    if len(df) != 159:
        raise RuntimeError(f"Expected 159 Georgia counties, got {len(df)}")
    print(f"  Loaded {len(df)} Georgia counties.")
    return df


def fetch_places(preferred_year: int) -> pd.DataFrame:
    year, url = resolve_tiger_url(f"PLACE/tl_{{year}}_{STATE_FIPS}_place.zip", preferred_year)
    print(f"Downloading GA Census places from TIGER{year}: {url}")
    raw = fetch_bytes(url)
    rows = read_dbf_from_zip(raw, {"NAME", "NAMELSAD", "LSAD", "PLACEFP"})
    df = pd.DataFrame(rows).rename(
        columns={"NAME": "place_name", "NAMELSAD": "namelsad", "LSAD": "lsad", "PLACEFP": "place_fips"}
    )
    df = df.drop_duplicates().sort_values("place_name").reset_index(drop=True)
    print(f"  Loaded {len(df)} Georgia Census places (cities + CDPs).")
    return df


def fetch_county_roads(year: int, county_fips: str, county_name: str) -> list[tuple[str, str, str, str]]:
    raw: bytes | None = None
    for try_year in (year, year - 1):
        url = f"{TIGER_BASE}/TIGER{try_year}/ADDRFEAT/tl_{try_year}_{county_fips}_addrfeat.zip"
        try:
            raw = fetch_bytes(url, retries=3)
            break
        except RuntimeError:
            if try_year == year - 1:
                raise
            print(f"  Falling back to TIGER{try_year - 1} for {county_name} ({county_fips})...")
    assert raw is not None
    rows = read_dbf_from_zip(raw, {"FULLNAME", "ZIPL", "ZIPR"})

    seen: set[tuple[str, str, str, str]] = set()
    for r in rows:
        fullname = re.sub(r"\s+", " ", r.get("FULLNAME", "").strip())
        if not fullname:
            continue
        zips = {z for z in (r.get("ZIPL", "").strip(), r.get("ZIPR", "").strip()) if re.fullmatch(r"\d{5}", z)}
        if zips:
            for z in zips:
                seen.add((county_fips, county_name, fullname, z))
        else:
            seen.add((county_fips, county_name, fullname, ""))
    return list(seen)


def fetch_all_roads(preferred_year: int, counties_df: pd.DataFrame, workers: int) -> pd.DataFrame:
    sample_fips = counties_df.iloc[0]["county_fips"]
    year, _ = resolve_tiger_url(
        f"ADDRFEAT/tl_{{year}}_{sample_fips}_addrfeat.zip", preferred_year
    )
    print(
        f"Downloading TIGER{year} ADDRFEAT roads for all {len(counties_df)} GA counties "
        f"({workers} parallel workers)..."
    )

    all_records: list[tuple[str, str, str, str]] = []
    start = time.time()
    completed = 0

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(fetch_county_roads, year, row["county_fips"], row["county"]): row["county"]
            for _, row in counties_df.iterrows()
        }
        for fut in as_completed(futures):
            county_name = futures[fut]
            recs = fut.result()
            all_records.extend(recs)
            completed += 1
            if completed % 25 == 0 or completed == len(counties_df):
                print(
                    f"  [{completed:3d}/{len(counties_df)}] {county_name} "
                    f"({len(all_records):,} road-zip rows so far, {time.time() - start:.1f}s)"
                )

    df = pd.DataFrame(all_records, columns=["county_fips", "county", "fullname", "zip5"])
    df = df.drop_duplicates().sort_values(["county", "fullname", "zip5"]).reset_index(drop=True)
    print(
        f"  Extracted {len(df):,} unique (county, fullname, zip5) road entries "
        f"({df[['county', 'fullname']].drop_duplicates().shape[0]:,} unique county-roads)."
    )
    return df


def main(argv: list[str] | None = None) -> None:
    backend_dir = get_project_root()
    default_out = backend_dir / "data" / "reference"

    parser = argparse.ArgumentParser(description="Fetch Georgia Census TIGER/Line road & place reference data.")
    parser.add_argument("--year", type=int, default=2026, help="Preferred TIGER/Line year (default: 2026)")
    parser.add_argument("--workers", type=int, default=6, help="Parallel download threads (default: 6)")
    parser.add_argument("--out-dir", type=Path, default=default_out, help=f"Output directory (default: {default_out})")
    args = parser.parse_args(argv)

    args.out_dir.mkdir(parents=True, exist_ok=True)

    counties_df = fetch_counties(args.year)
    places_df = fetch_places(args.year)
    roads_df = fetch_all_roads(args.year, counties_df, args.workers)

    con = duckdb.connect()
    con.register("counties_df", counties_df)
    con.register("places_df", places_df)
    con.register("roads_df", roads_df)
    counties_path = args.out_dir / "ga_counties.parquet"
    places_path = args.out_dir / "ga_tiger_places.parquet"
    roads_path = args.out_dir / "ga_tiger_roads.parquet"

    con.execute(f"COPY (SELECT * FROM counties_df) TO '{counties_path}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute(f"COPY (SELECT * FROM places_df) TO '{places_path}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute(f"COPY (SELECT * FROM roads_df) TO '{roads_path}' (FORMAT PARQUET, COMPRESSION ZSTD)")

    print(
        f"\nSaved TIGER/Line reference files:\n"
        f"  {counties_path} ({counties_path.stat().st_size / 1024:.1f} KB)\n"
        f"  {places_path} ({places_path.stat().st_size / 1024:.1f} KB)\n"
        f"  {roads_path} ({roads_path.stat().st_size / (1024 * 1024):.2f} MB)"
    )


if __name__ == "__main__":
    main()
