#!/usr/bin/env python3
"""Stage summarized election/absentee assets and deploy to S3/CloudFront via boto3."""

from __future__ import annotations

import argparse
import mimetypes
import shutil
import time
from pathlib import Path
from typing import Any

import boto3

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
    dry_run: bool = False,
) -> list[Path]:
    """Copy summary JSON exports into data/frontend/ (supports direct .json and legacy part*.txt dirs)."""
    frontend_dir = data_dir / "frontend"
    absentee_out = frontend_dir / "absentee"
    results_out = frontend_dir / "electionResults"
    shapefiles_out = frontend_dir / "shapeFiles"

    if not dry_run:
        for d in (absentee_out, results_out, frontend_dir / "demographics", shapefiles_out):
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
    s3_client: Any = None,
    cf_client: Any = None,
) -> int:
    """Upload staged files to the staging S3 bucket and invalidate CloudFront."""
    latest_bucket = deploy_cfg.require("s3_latest_bucket", "GAVOTE_S3_LATEST_BUCKET")
    cf_dist_id = deploy_cfg.require("cf_latest_dist_id", "GAVOTE_CF_LATEST_DIST_ID")
    frontend_dir = data_dir / "frontend"

    if sync_all and frontend_dir.is_dir():
        files_to_upload = sorted(p for p in frontend_dir.rglob("*") if p.is_file() and p.name != ".DS_Store")
    else:
        files_to_upload = staged_files

    if not dry_run:
        s3_client = s3_client or boto3.client("s3", region_name=deploy_cfg.aws_region)
        cf_client = cf_client or boto3.client("cloudfront", region_name=deploy_cfg.aws_region)

    for path in files_to_upload:
        rel = path.relative_to(frontend_dir).as_posix()
        key = f"static/{rel}"
        extra_args = {
            "CacheControl": DEFAULT_CACHE_CONTROL,
            "ContentType": _guess_content_type(path),
        }
        if dry_run:
            print(f"[dry-run] s3 upload {path} -> s3://{latest_bucket}/{key}")
        else:
            s3_client.upload_file(str(path), latest_bucket, key, ExtraArgs=extra_args)
            print(f"Uploaded s3://{latest_bucket}/{key}")

    _invalidate_cloudfront(cf_client, cf_dist_id, ["/static/*"], dry_run=dry_run)
    return len(files_to_upload)


def promote_to_prod(
    *,
    deploy_cfg: DeployConfig,
    dry_run: bool,
    s3_client: Any = None,
    cf_client: Any = None,
) -> int:
    """Copy all objects under static/ from staging S3 bucket to production S3 and invalidate CloudFront."""
    latest_bucket = deploy_cfg.require("s3_latest_bucket", "GAVOTE_S3_LATEST_BUCKET")
    prod_bucket = deploy_cfg.require("s3_prod_bucket", "GAVOTE_S3_PROD_BUCKET")
    prod_cf_id = deploy_cfg.require("cf_prod_dist_id", "GAVOTE_CF_PROD_DIST_ID")

    if dry_run and s3_client is None:
        print(f"[dry-run] s3 copy s3://{latest_bucket}/static/* -> s3://{prod_bucket}/static/*")
        _invalidate_cloudfront(cf_client, prod_cf_id, ["/*"], dry_run=True)
        return 0

    s3_client = s3_client or boto3.client("s3", region_name=deploy_cfg.aws_region)
    cf_client = cf_client or boto3.client("cloudfront", region_name=deploy_cfg.aws_region)

    copied = 0
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=latest_bucket, Prefix="static/"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            if dry_run:
                print(f"[dry-run] s3 copy s3://{latest_bucket}/{key} -> s3://{prod_bucket}/{key}")
            else:
                s3_client.copy_object(
                    Bucket=prod_bucket,
                    Key=key,
                    CopySource={"Bucket": latest_bucket, "Key": key},
                    MetadataDirective="REPLACE",
                    CacheControl=DEFAULT_CACHE_CONTROL,
                    ContentType=_guess_content_type(key),
                )
            copied += 1

    print(f"Promoted {copied} object(s) from s3://{latest_bucket}/static/ to s3://{prod_bucket}/static/")
    _invalidate_cloudfront(cf_client, prod_cf_id, ["/*"], dry_run=dry_run)
    return copied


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
        "--upload",
        action="store_true",
        help="Upload staged files to GAVOTE_S3_LATEST_BUCKET and invalidate staging CloudFront",
    )
    p_stage.add_argument("--dry-run", action="store_true", help="Print actions without modifying files or AWS")
    p_stage.add_argument("--config", default=None, help="Optional path to elections.json")

    p_promote = subparsers.add_parser(
        "promote",
        help="Copy staging S3 bucket to production S3 bucket and invalidate production CloudFront",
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
                )
            except ValueError as exc:
                parser.error(str(exc))

    elif args.action == "promote":
        try:
            promote_to_prod(deploy_cfg=deploy_cfg, dry_run=args.dry_run)
        except ValueError as exc:
            parser.error(str(exc))


if __name__ == "__main__":
    main()
