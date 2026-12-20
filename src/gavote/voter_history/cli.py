#!/usr/bin/env python3
"""Grouped CLI for voter history pipelines (`gavote voter-history <subcommand>`)."""

from __future__ import annotations

import importlib
import sys

SUBCOMMANDS: dict[str, tuple[str, str]] = {
    "process": (
        "Run PySpark voter history stages (profiles, clean, counties, history, elections, summarize, search)",
        "gavote.voter_history.process:main",
    ),
    "overrides": (
        "Build Tier 2/3 voter address normalization overrides",
        "gavote.voter_history.build_overrides:main",
    ),
    "fetch-tiger": (
        "Fetch Georgia Census TIGER/Line reference Parquet files",
        "gavote.voter_history.fetch_tiger:main",
    ),
    "deploy-dynamo": (
        "Deploy voter history snapshots to DynamoDB",
        "gavote.voter_history.deploy_dynamo:main",
    ),
    "sync-current": (
        "Sync current election accepted absentee ballots to DynamoDB",
        "gavote.voter_history.sync_current_election:main",
    ),
}


def main(argv: list[str] | None = None) -> None:
    args_list = list(sys.argv[1:] if argv is None else argv)

    if not args_list or args_list[0] in ("-h", "--help"):
        print("usage: gavote voter-history <subcommand> [args...]\n\nsubcommands:")
        for cmd, (desc, _) in SUBCOMMANDS.items():
            print(f"  {cmd:18s} {desc}")
        return

    cmd, rest = args_list[0], args_list[1:]
    entry = SUBCOMMANDS.get(cmd)
    if entry is None:
        print(
            f"Unknown voter-history subcommand: {cmd!r}. Run 'gavote voter-history --help'.",
            file=sys.stderr,
        )
        sys.exit(2)

    module_name, func_name = entry[1].split(":", 1)
    func = getattr(importlib.import_module(module_name), func_name)
    func(rest)


if __name__ == "__main__":
    main()
