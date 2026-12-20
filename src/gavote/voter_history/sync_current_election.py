#!/usr/bin/env python3
"""
syncCurrentElection.py

Incremental synchronization tool for Georgia Secretary of State absentee/early voting data.
Extracts accepted ballots ("Ballot Status" == 'A') and syncs them to DynamoDB
(gaVoter_current_election_2026) to provide fast daily overlays in frontendHistory.

Handles:
- Cumulative daily file diffing (identifies only new/retroactive votes)
- Missed runs / backfilled clerk entries
- Rare ballot cancellations / revocations
- Automatic DynamoDB table creation with on-demand (pay-per-request) billing
- Chunked batch writes via boto3.batch_writer()
"""

import argparse
import glob
import os
import sys
import time

import boto3
import duckdb

from gavote.common.config import DeployConfig, get_latest_election, get_project_root

DEFAULT_ELECTION = "2026_general"
DEFAULT_DATE = "2026-11-03"


def get_active_election_info(backend_dir: str):
    """Load the most recent election name and date from config/elections.json."""
    elections_file = os.path.join(backend_dir, "config", "elections.json")
    if not os.path.exists(elections_file):
        elections_file = os.path.join(backend_dir, "elections.json")
    if os.path.exists(elections_file):
        try:
            latest = get_latest_election(elections_file)
            if latest is not None:
                return latest.name, latest.date
        except Exception as err:
            print(f"Warning: could not parse {elections_file} ({err}). Using defaults.")
    return DEFAULT_ELECTION, DEFAULT_DATE


def ensure_dynamo_table(dynamo_client, table_name: str):
    """Ensure the DynamoDB table exists with PAY_PER_REQUEST billing."""
    try:
        dynamo_client.describe_table(TableName=table_name)
    except dynamo_client.exceptions.ResourceNotFoundException:
        print(f"Creating DynamoDB table '{table_name}' with PAY_PER_REQUEST billing...")
        dynamo_client.create_table(
            TableName=table_name,
            KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "N"}],
            BillingMode="PAY_PER_REQUEST",
        )
        waiter = dynamo_client.get_waiter("table_exists")
        waiter.wait(TableName=table_name)
        print(f"Table '{table_name}' created successfully.")


def run_sync(
    election: str,
    election_date: str,
    table_name: str,
    region: str,
    force_all: bool = False,
    dry_run: bool = False,
    backend_dir: str = ".",
):
    start_time = time.time()
    csv_pattern = os.path.join(backend_dir, "data", "absentee", election, "data", "*.csv")
    csv_files = glob.glob(csv_pattern)
    if not csv_files:
        print(f"Error: No absentee CSV files found matching {csv_pattern}")
        sys.exit(1)

    print(f"Found {len(csv_files)} county CSV files for '{election}'.")
    sync_state_dir = os.path.join(backend_dir, "data", "absentee", election)
    os.makedirs(sync_state_dir, exist_ok=True)
    synced_parquet = os.path.join(sync_state_dir, "synced_voter_ids.parquet")

    # Connect DuckDB
    con = duckdb.connect()

    print("Extracting accepted ballots with DuckDB...")
    # Read all CSVs, handle quoted text, filter accepted ballots for lean metadata
    con.execute(f"""
        CREATE TEMP TABLE today_accepted AS
        SELECT 
            CAST("Voter Registration #" AS BIGINT) as id,
            "Ballot Return Date" as returnDate,
            "Ballot Style" as ballotStyle
        FROM read_csv('{csv_pattern}', all_varchar=True, quote='"', header=True)
        WHERE "Ballot Status" = 'A'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY CAST("Voter Registration #" AS BIGINT) ORDER BY "Ballot Return Date" DESC) = 1;
    """)

    total_today = con.execute("SELECT count(*) FROM today_accepted").fetchone()[0]
    print(f"Total accepted ballots in today's cumulative file: {total_today:,}")

    # Determine delta
    if not force_all and os.path.exists(synced_parquet):
        con.execute(f"CREATE TEMP TABLE previously_synced AS SELECT id FROM read_parquet('{synced_parquet}')")
        prev_count = con.execute("SELECT count(*) FROM previously_synced").fetchone()[0]
        print(f"Previously synced voter count: {prev_count:,}")

        # New records to write
        new_records_df = con.execute("""
            SELECT t.* FROM today_accepted t
            LEFT JOIN previously_synced p ON t.id = p.id
            WHERE p.id IS NULL
        """).fetchdf()

        # Revoked records (rare edge case: ballot cancelled/rejected/spoiled)
        revoked_ids_df = con.execute("""
            SELECT p.id FROM previously_synced p
            LEFT JOIN today_accepted t ON p.id = t.id
            WHERE t.id IS NULL
        """).fetchdf()
    else:
        if force_all:
            print("Force-all flag set: Re-syncing all accepted records.")
        else:
            print("No previous sync state found: Initial sync.")
        new_records_df = con.execute("SELECT * FROM today_accepted").fetchdf()
        revoked_ids_df = con.execute("SELECT CAST(1 AS BIGINT) as id WHERE 1=0").fetchdf()

    to_write_count = len(new_records_df)
    to_delete_count = len(revoked_ids_df)

    print(f"Delta: {to_write_count:,} new/retroactive votes to write, {to_delete_count:,} cancellations to remove.")

    if dry_run:
        print("[Dry Run] Skipping DynamoDB write and state save.")
        print(f"Completed dry run in {time.time() - start_time:.2f}s.")
        return

    # DynamoDB Setup
    dynamodb = boto3.resource("dynamodb", region_name=region)
    dynamo_client = boto3.client("dynamodb", region_name=region)
    ensure_dynamo_table(dynamo_client, table_name)
    table = dynamodb.Table(table_name)

    updated_ids = []

    # Write new records using batch_writer (Option B: Lean Metadata)
    if to_write_count > 0:
        print(f"Writing {to_write_count:,} records to DynamoDB '{table_name}'...")
        records = new_records_df.to_dict(orient="records")
        with table.batch_writer() as batch:
            for idx, r in enumerate(records):
                item = {
                    "id": int(r["id"]),
                    "absentee": r["ballotStyle"] == "ABSENTEE BY MAIL",
                    "returnDate": r["returnDate"] or "",
                }
                batch.put_item(Item=item)
                updated_ids.append(str(r["id"]))
                if (idx + 1) % 25000 == 0:
                    print(f"  Written {idx + 1:,} of {to_write_count:,}...")

        print(f"Finished writing {to_write_count:,} records.")

    # Delete revoked records if any
    if to_delete_count > 0:
        print(f"Deleting {to_delete_count:,} cancelled records from DynamoDB...")
        revoked_ids = revoked_ids_df["id"].tolist()
        with table.batch_writer() as batch:
            for v_id in revoked_ids:
                batch.delete_item(Key={"id": int(v_id)})
                updated_ids.append(str(v_id))
        print("Finished removing cancelled records.")

    # Save new sync state for tomorrow
    print(f"Updating sync state to {synced_parquet}...")
    con.execute(f"COPY (SELECT id FROM today_accepted) TO '{synced_parquet}' (FORMAT PARQUET)")

    # Save list of updated voter IDs (useful for Cloudflare cache purging)
    updated_ids_file = os.path.join(sync_state_dir, "updated_voter_ids.txt")
    with open(updated_ids_file, "w") as f:
        f.write("\n".join(updated_ids))
    print(f"Saved {len(updated_ids):,} updated voter IDs to {updated_ids_file}.")

    elapsed = time.time() - start_time
    print(f"Sync complete in {elapsed:.2f}s! ({to_write_count:,} added, {to_delete_count:,} removed)")


def main(argv: list[str] | None = None):
    deploy_cfg = DeployConfig.from_env()
    backend_dir = str(get_project_root())
    default_election, default_date = get_active_election_info(backend_dir)

    parser = argparse.ArgumentParser(description="Sync daily accepted absentee ballots to DynamoDB overlay table.")
    parser.add_argument("--election", default=default_election, help="Election name (default: auto-detected or 2026_general)")
    parser.add_argument("--election-date", default=default_date, help="Election date (default: auto-detected or 2026-11-03)")
    parser.add_argument("--table", default=deploy_cfg.current_election_table, help="DynamoDB table name (defaults to GAVOTE_CURRENT_ELECTION_TABLE from .env)")
    parser.add_argument("--region", default=deploy_cfg.aws_region, help=f"AWS region (default: {deploy_cfg.aws_region})")
    parser.add_argument("--force-all", action="store_true", help="Force sync of all accepted records, ignoring previous state")
    parser.add_argument("--dry-run", action="store_true", help="Preview counts without writing to DynamoDB")

    args = parser.parse_args(argv)
    if not args.table:
        parser.error(
            "Missing DynamoDB table: pass --table or set GAVOTE_CURRENT_ELECTION_TABLE in .env (see .env.example)."
        )

    run_sync(
        election=args.election,
        election_date=args.election_date,
        table_name=args.table,
        region=args.region,
        force_all=args.force_all,
        dry_run=args.dry_run,
        backend_dir=backend_dir,
    )


if __name__ == "__main__":
    main()
