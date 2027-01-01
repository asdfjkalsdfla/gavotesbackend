#!/usr/bin/env python3
"""Stage summarized election/absentee assets and deploy to S3/CloudFront via boto3."""

from __future__ import annotations

import argparse
import hashlib
import json
import mimetypes
import shutil
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config

from gavote.common.config import (
    DeployConfig,
    get_latest_election,
    get_project_root,
    list_frontend_elections,
)

SUMMARY_LEVELS: tuple[tuple[str, str], ...] = (
    ("statewide", "state"),
    ("county", "county"),
    ("county_precinct", "precinct"),
)

DEFAULT_CACHE_CONTROL = "max-age=3600"
DEFAULT_MAX_WORKERS = 24


def split_precinct_json_by_county(
    src_file: Path,
    out_dir: Path,
    filename_stem: str,
    *,
    dry_run: bool = False,
) -> list[Path]:
    """Split a statewide precinct JSON array into per-county files under out_dir."""
    raw = json.loads(src_file.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        return []

    by_county: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in raw:
        if not isinstance(row, dict):
            continue
        county = str(row.get("county") or "").strip()
        if not county or county == "FAKECOUNTY":
            continue
        by_county[county].append(row)

    if not dry_run:
        out_dir.mkdir(parents=True, exist_ok=True)

    written: list[Path] = []
    updated_count = 0
    for county in sorted(by_county):
        dest_file = out_dir / f"{filename_stem}-{county}.json"
        if not dry_run:
            payload = json.dumps(by_county[county], separators=(",", ":")).encode("utf-8")
            if not dest_file.is_file() or dest_file.read_bytes() != payload:
                dest_file.write_bytes(payload)
                updated_count += 1
        written.append(dest_file)

    if dry_run:
        print(f"[dry-run] split {src_file} -> {len(written)} county file(s) in {out_dir}")
    else:
        print(
            f"Split {src_file.name} -> {len(written)} county file(s) in {out_dir} "
            f"({updated_count} updated)"
        )
    return written


def _make_s3_client(region_name: str, max_workers: int = DEFAULT_MAX_WORKERS) -> Any:
    return boto3.client(
        "s3",
        region_name=region_name,
        config=Config(max_pool_connections=max(10, max_workers)),
    )


def _list_s3_objects(s3_client: Any, bucket: str, prefix: str) -> dict[str, dict[str, Any]]:
    """Return a mapping of S3 key -> object summary dict under the given prefix."""
    objects: dict[str, dict[str, Any]] = {}
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            objects[key] = obj
    return objects


def _local_file_md5(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _local_file_unchanged(path: Path, dst_obj: dict[str, Any] | None) -> bool:
    if dst_obj is None:
        return False
    stat = path.stat()
    dst_size = dst_obj.get("Size")
    if dst_size is None or stat.st_size != dst_size:
        return False
    dst_etag = (dst_obj.get("ETag") or "").strip('"')
    if dst_etag and "-" not in dst_etag:
        return _local_file_md5(path) == dst_etag
    dst_mtime = dst_obj.get("LastModified")
    if dst_mtime is not None:
        local_mtime = datetime.fromtimestamp(stat.st_mtime, tz=UTC)
        return local_mtime <= dst_mtime
    return False


def _s3_object_unchanged(src_obj: dict[str, Any], dst_obj: dict[str, Any] | None) -> bool:
    if dst_obj is None:
        return False
    src_size = src_obj.get("Size")
    dst_size = dst_obj.get("Size")
    if src_size is None or dst_size is None or src_size != dst_size:
        return False
    src_etag = (src_obj.get("ETag") or "").strip('"')
    dst_etag = (dst_obj.get("ETag") or "").strip('"')
    if src_etag and dst_etag:
        if src_etag == dst_etag:
            return True
        # Multipart uploads have "<md5>-<parts>" ETags, which differ from single-part copy_object ETags.
        if "-" in src_etag or "-" in dst_etag:
            src_mtime = src_obj.get("LastModified")
            dst_mtime = dst_obj.get("LastModified")
            if src_mtime is not None and dst_mtime is not None and src_mtime <= dst_mtime:
                return True
        return False
    src_mtime = src_obj.get("LastModified")
    dst_mtime = dst_obj.get("LastModified")
    return src_mtime is not None and dst_mtime is not None and src_mtime <= dst_mtime


def _guess_content_type(path: str | Path) -> str:
    guessed, _ = mimetypes.guess_type(str(path))
    if guessed:
        return guessed
    suffix = Path(path).suffix.lower()
    if suffix == ".json":
        return "application/json"
    if suffix == ".csv":
        return "text/csv"
    return "application/octet-stream"


def _invalidate_cloudfront(
    cf_client: Any,
    distribution_id: str,
    paths: list[str],
    *,
    dry_run: bool,
) -> None:
    if dry_run:
        print(f"[dry-run] CloudFront invalidate {distribution_id}: {paths}")
        return
    cf_client.create_invalidation(
        DistributionId=distribution_id,
        InvalidationBatch={
            "Paths": {"Quantity": len(paths), "Items": paths},
            "CallerReference": f"gavote-{int(time.time() * 1000)}",
        },
    )
    print(f"Created CloudFront invalidation for {distribution_id}: {paths}")


def stage_elections(
    election_ids: list[str],
    *,
    data_dir: Path,
    include_shapefiles: bool = False,
    include_demographics: bool = False,
    dry_run: bool = False,
) -> list[Path]:
    """Copy summary JSON exports into data/frontend/ and generate per-county precinct slices."""
    frontend_dir = data_dir / "frontend"
    absentee_out = frontend_dir / "absentee"
    results_out = frontend_dir / "electionResults"
    demographics_out = frontend_dir / "demographics"
    shapefiles_out = frontend_dir / "shapeFiles"

    if not dry_run:
        for d in (absentee_out, results_out, demographics_out, shapefiles_out):
            d.mkdir(parents=True, exist_ok=True)

    staged: list[Path] = []
    for election in election_ids:
        for level, suffix in SUMMARY_LEVELS:
            sources = [
                (
                    data_dir / "absenteeSummary" / election / f"{level}.json",
                    absentee_out / f"absenteeSummary-{election}-{suffix}.json",
                ),
                (
                    data_dir / "electionResultsSummary" / election / f"{level}.json",
                    results_out / f"electionResultsSummary-{election}-{suffix}.json",
                ),
            ]
            for src_path, dest_file in sources:
                if src_path.is_file():
                    src_file = src_path
                elif src_path.is_dir():
                    parts = sorted(src_path.glob("part*.txt"))
                    if not parts:
                        continue
                    src_file = parts[0]
                else:
                    continue
                if dry_run:
                    print(f"[dry-run] cp {src_file} -> {dest_file}")
                else:
                    shutil.copy2(src_file, dest_file)
                    print(f"{src_file} -> {dest_file}")
                staged.append(dest_file)

                if suffix == "precinct":
                    staged.extend(
                        split_precinct_json_by_county(
                            src_file,
                            dest_file.parent / "byCounty",
                            dest_file.stem,
                            dry_run=dry_run,
                        )
                    )

    if include_demographics:
        for demo_file in sorted(demographics_out.glob("demographics-precinct-*.json")):
            if not demo_file.is_file():
                continue
            staged.extend(
                split_precinct_json_by_county(
                    demo_file,
                    demographics_out / "byCounty",
                    demo_file.stem,
                    dry_run=dry_run,
                )
            )

    if include_shapefiles:
        src_geo = data_dir / "geojson" / "precincts" / "2024_simple"
        patterns = (
            "GA_precincts_simple_2024.json",
            "GA_precincts_2024_*_simple.json",
            "GA_precincts_id_to_name.csv",
        )
        for pattern in patterns:
            for src_file in sorted(src_geo.glob(pattern)):
                dest_file = shapefiles_out / src_file.name
                if dry_run:
                    print(f"[dry-run] cp {src_file} -> {dest_file}")
                else:
                    shutil.copy2(src_file, dest_file)
                    print(f"{src_file} -> {dest_file}")
                staged.append(dest_file)

    return staged


def upload_staged(
    staged_files: list[Path],
    *,
    data_dir: Path,
    deploy_cfg: DeployConfig,
    sync_all: bool,
    dry_run: bool,
    force: bool = False,
    max_workers: int = DEFAULT_MAX_WORKERS,
    s3_client: Any = None,
    cf_client: Any = None,
) -> int:
    """Upload changed staged files to the staging S3 bucket and invalidate CloudFront."""
    latest_bucket = deploy_cfg.require("s3_latest_bucket", "GAVOTE_S3_LATEST_BUCKET")
    cf_dist_id = deploy_cfg.require("cf_latest_dist_id", "GAVOTE_CF_LATEST_DIST_ID")
    frontend_dir = data_dir / "frontend"

    if sync_all and frontend_dir.is_dir():
        candidate_files = sorted(p for p in frontend_dir.rglob("*") if p.is_file() and p.name != ".DS_Store")
    else:
        candidate_files = staged_files

    if not dry_run:
        s3_client = s3_client or _make_s3_client(deploy_cfg.aws_region, max_workers)
        cf_client = cf_client or boto3.client("cloudfront", region_name=deploy_cfg.aws_region)

    existing_objects: dict[str, dict[str, Any]] = {}
    if not force and candidate_files and s3_client is not None:
        existing_objects = _list_s3_objects(s3_client, latest_bucket, "static/")

    to_upload: list[tuple[Path, str]] = []
    skipped = 0
    for path in candidate_files:
        rel = path.relative_to(frontend_dir).as_posix()
        key = f"static/{rel}"
        if not force and _local_file_unchanged(path, existing_objects.get(key)):
            skipped += 1
            continue
        to_upload.append((path, key))

    if dry_run:
        for path, key in to_upload:
            print(f"[dry-run] s3 upload {path} -> s3://{latest_bucket}/{key}")
    elif to_upload:
        def _upload_one(path: Path, key: str) -> str:
            extra_args = {
                "CacheControl": DEFAULT_CACHE_CONTROL,
                "ContentType": _guess_content_type(path),
            }
            s3_client.upload_file(str(path), latest_bucket, key, ExtraArgs=extra_args)
            return key

        with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(to_upload)))) as executor:
            futures = [executor.submit(_upload_one, path, key) for path, key in to_upload]
            for future in futures:
                uploaded_key = future.result()
                print(f"Uploaded s3://{latest_bucket}/{uploaded_key}")

    if to_upload:
        if not dry_run:
            print(
                f"Uploaded {len(to_upload)} file(s) to s3://{latest_bucket}/static/ ({skipped} unchanged)"
            )
        _invalidate_cloudfront(cf_client, cf_dist_id, ["/static/*"], dry_run=dry_run)
    else:
        print(f"No changes to upload to s3://{latest_bucket}/static/ ({skipped} unchanged)")

    return len(to_upload)


def promote_to_prod(
    *,
    deploy_cfg: DeployConfig,
    dry_run: bool,
    force: bool = False,
    max_workers: int = DEFAULT_MAX_WORKERS,
    s3_client: Any = None,
    cf_client: Any = None,
) -> int:
    """Sync changed objects under static/ from staging S3 to production S3 and invalidate CloudFront."""
    latest_bucket = deploy_cfg.require("s3_latest_bucket", "GAVOTE_S3_LATEST_BUCKET")
    prod_bucket = deploy_cfg.require("s3_prod_bucket", "GAVOTE_S3_PROD_BUCKET")
    prod_cf_id = deploy_cfg.require("cf_prod_dist_id", "GAVOTE_CF_PROD_DIST_ID")

    if dry_run and s3_client is None:
        print(f"[dry-run] s3 sync s3://{latest_bucket}/static/ -> s3://{prod_bucket}/static/")
        _invalidate_cloudfront(cf_client, prod_cf_id, ["/*"], dry_run=True)
        return 0

    s3_client = s3_client or _make_s3_client(deploy_cfg.aws_region, max_workers)
    cf_client = cf_client or boto3.client("cloudfront", region_name=deploy_cfg.aws_region)

    src_objects = _list_s3_objects(s3_client, latest_bucket, "static/")
    dst_objects = {} if force else _list_s3_objects(s3_client, prod_bucket, "static/")

    to_copy: list[str] = []
    skipped = 0
    for key in sorted(src_objects):
        if not force and _s3_object_unchanged(src_objects[key], dst_objects.get(key)):
            skipped += 1
            continue
        to_copy.append(key)

    if dry_run:
        for key in to_copy:
            print(f"[dry-run] s3 copy s3://{latest_bucket}/{key} -> s3://{prod_bucket}/{key}")
    elif to_copy:
        def _copy_one(key: str) -> str:
            s3_client.copy_object(
                Bucket=prod_bucket,
                Key=key,
                CopySource={"Bucket": latest_bucket, "Key": key},
                MetadataDirective="REPLACE",
                CacheControl=DEFAULT_CACHE_CONTROL,
                ContentType=_guess_content_type(key),
            )
            return key

        with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(to_copy)))) as executor:
            futures = [executor.submit(_copy_one, key) for key in to_copy]
            for future in futures:
                future.result()

    if to_copy:
        print(
            f"Promoted {len(to_copy)} object(s) from s3://{latest_bucket}/static/ "
            f"to s3://{prod_bucket}/static/ ({skipped} unchanged)"
        )
        _invalidate_cloudfront(cf_client, prod_cf_id, ["/*"], dry_run=dry_run)
    else:
        print(
            f"No changes to promote from s3://{latest_bucket}/static/ "
            f"to s3://{prod_bucket}/static/ ({skipped} unchanged)"
        )

    return len(to_copy)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gavote deploy",
        description="Stage frontend summary JSONs and deploy to S3/CloudFront via boto3.",
    )
    subparsers = parser.add_subparsers(dest="action", required=True)

    p_stage = subparsers.add_parser(
        "stage",
        help="Copy summary exports to data/frontend/ and optionally upload to staging S3",
    )
    p_stage.add_argument(
        "election_ids",
        nargs="*",
        help="Election ID(s) to stage (defaults to latest election unless --all is passed)",
    )
    p_stage.add_argument(
        "--all",
        action="store_true",
        help="Stage all frontend-published elections and 2024 simplified shapefiles",
    )
    p_stage.add_argument(
        "--include-shapefiles",
        action="store_true",
        help="Also copy 2024 simplified precinct shapefiles to data/frontend/shapeFiles/",
    )
    p_stage.add_argument(
        "--include-demographics",
        action="store_true",
        help="Also split precinct demographic JSONs into data/frontend/demographics/byCounty/",
    )
    p_stage.add_argument(
        "--upload",
        action="store_true",
        help="Upload staged files to GAVOTE_S3_LATEST_BUCKET and invalidate staging CloudFront",
    )
    p_stage.add_argument("--force", action="store_true", help="Upload all target files even if unchanged in S3")
    p_stage.add_argument("--dry-run", action="store_true", help="Print actions without modifying files or AWS")
    p_stage.add_argument("--config", default=None, help="Optional path to elections.json")

    p_promote = subparsers.add_parser(
        "promote",
        help="Sync changed objects from staging S3 to production S3 and invalidate production CloudFront",
    )
    p_promote.add_argument(
        "--force",
        action="store_true",
        help="Copy all objects even if unchanged in production S3",
    )
    p_promote.add_argument("--dry-run", action="store_true", help="Print AWS actions without executing them")

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    deploy_cfg = DeployConfig.from_env()

    if args.action == "stage":
        data_dir = get_project_root() / "data"
        if args.all:
            elections = list_frontend_elections(args.config)
        elif args.election_ids:
            elections = args.election_ids
        else:
            latest = get_latest_election(args.config)
            if latest is None:
                parser.error("No elections found in config/elections.json.")
            elections = [latest.name]

        staged = stage_elections(
            elections,
            data_dir=data_dir,
            include_shapefiles=args.all or args.include_shapefiles,
            include_demographics=args.all or args.include_demographics,
            dry_run=args.dry_run,
        )
        if args.upload:
            try:
                upload_staged(
                    staged,
                    data_dir=data_dir,
                    deploy_cfg=deploy_cfg,
                    sync_all=args.all,
                    dry_run=args.dry_run,
                    force=args.force,
                )
            except ValueError as exc:
                parser.error(str(exc))

    elif args.action == "promote":
        try:
            promote_to_prod(deploy_cfg=deploy_cfg, dry_run=args.dry_run, force=args.force)
        except ValueError as exc:
            parser.error(str(exc))


if __name__ == "__main__":
    main()
