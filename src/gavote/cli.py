#!/usr/bin/env python3
"""Unified CLI entrypoint for GA Votes backend pipelines."""

from __future__ import annotations

import argparse
import importlib
import sys

from gavote.common.config import get_latest_election, list_frontend_elections, load_elections


def _cmd_list_elections(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="gavote list-elections",
        description="Print election names from config/elections.json.",
    )
    parser.add_argument(
        "--filter",
        choices=["all", "frontend", "latest"],
        default="all",
        help="Filter elections (default: all)",
    )
    parser.add_argument("--config", default=None, help="Optional path to elections.json")
    args = parser.parse_args(argv)

    if args.filter == "frontend":
        names = list_frontend_elections(args.config)
    elif args.filter == "latest":
        latest = get_latest_election(args.config)
        names = [latest.name] if latest else []
    else:
        names = [e.name for e in load_elections(args.config)]

    for name in names:
        print(name)


COMMANDS: dict[str, tuple[str, str | None]] = {
    "download": (
        "Download raw absentee ballots or election results (absentee|results)",
        "gavote.elections.download:main",
    ),
    "map": (
        "Map election results or absentee precincts to shapefile IDs (results|absentee)",
        "gavote.elections.map_precincts:main",
    ),
    "summarize": (
        "Summarize local election results and absentee ballots (DuckDB)",
        "gavote.elections.pipeline:main",
    ),
    "deploy": (
        "Stage frontend summary JSONs and deploy to S3/CloudFront (stage|promote)",
        "gavote.deploy:main",
    ),
    "crosswalk": (
        "Build population-weighted spatial precinct crosswalks",
        "gavote.geo.crosswalk:main",
    ),
    "crosswalk-2026": (
        "Build empirical 2026 -> 2024 voter crosswalk and mapping",
        "gavote.geo.crosswalk_2026:main",
    ),
    "demographics": (
        "Build Census ACS 5-year precinct/county/state demographic JSONs",
        "gavote.geo.demographics:main",
    ),
    "voter-history": (
        "Voter history pipelines (process|overrides|fetch-tiger|deploy-dynamo|sync-current)",
        "gavote.voter_history.cli:main",
    ),
    "list-elections": (
        "List election names from config/elections.json",
        None,
    ),
}


def main(argv: list[str] | None = None) -> None:
    args_list = list(sys.argv[1:] if argv is None else argv)

    if not args_list or args_list[0] in ("-h", "--help"):
        print("usage: gavote <command> [args...]\n\ncommands:")
        for cmd, (desc, _) in COMMANDS.items():
            print(f"  {cmd:18s} {desc}")
        return

    cmd, rest = args_list[0], args_list[1:]
    entry = COMMANDS.get(cmd)
    if entry is None:
        print(f"Unknown command: {cmd!r}. Run 'gavote --help' for available commands.", file=sys.stderr)
        sys.exit(2)

    target = entry[1]
    if target is None:
        _cmd_list_elections(rest)
        return

    module_name, func_name = target.split(":", 1)
    func = getattr(importlib.import_module(module_name), func_name)
    func(rest)


if __name__ == "__main__":
    main()
