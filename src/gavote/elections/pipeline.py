#!/usr/bin/env python3
"""Local PySpark summarization pipeline for election results and absentee ballots."""

from __future__ import annotations

import argparse

from gavote.common.config import ElectionConfig, load_elections
from gavote.common.spark import create_spark_session
from gavote.elections.absentee import AbsenteeBallots
from gavote.elections.results import ElectionResults


def resolve_target_elections(
    all_elections: list[ElectionConfig],
    *,
    election_ids: list[str],
    run_all: bool,
) -> list[ElectionConfig]:
    by_name = {e.name: e for e in all_elections}
    if run_all:
        return [e for e in all_elections if e.publish_to_frontend]

    if not election_ids:
        raise ValueError(
            "Specify one or more election IDs (e.g., 'gavote summarize 2026_general') or pass --all."
        )

    unknown = [name for name in election_ids if name not in by_name]
    if unknown:
        valid = ", ".join(by_name.keys())
        raise ValueError(f"Unknown election ID(s): {', '.join(unknown)}. Valid IDs: {valid}")

    seen: set[str] = set()
    selected: list[ElectionConfig] = []
    for name in election_ids:
        if name not in seen:
            selected.append(by_name[name])
            seen.add(name)
    return selected


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gavote summarize",
        description="Summarize local Georgia election results and absentee ballots (PySpark).",
    )
    parser.add_argument(
        "election_ids",
        nargs="*",
        help="Election ID(s) to summarize (e.g., 2026_general 2024_general)",
    )
    parser.add_argument(
        "--elections",
        nargs="+",
        default=[],
        help="Additional election ID(s) to summarize (alias for positional election_ids)",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Summarize all frontend-published elections in config/elections.json",
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--absentee-only",
        action="store_true",
        help="Only run absentee ballot summarization (skip election results)",
    )
    mode_group.add_argument(
        "--results-only",
        "--skip-absentee",
        dest="results_only",
        action="store_true",
        help="Only run election results summarization (skip absentee ballots)",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Optional path to elections.json (defaults to config/elections.json)",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    requested = [*args.election_ids, *args.elections]
    try:
        targets = resolve_target_elections(
            load_elections(args.config),
            election_ids=requested,
            run_all=args.all,
        )
    except ValueError as exc:
        parser.error(str(exc))

    spark = create_spark_session(app_name="GAVotesVisual", master="local")
    gb_levels = [["county", "precinct"], ["county"], []]

    for election in targets:
        if not args.results_only:
            if election.absentee_files:
                print(f"Summarizing absentee ballots: {election.name}")
                id_overrides = election.absentee_files_id_map or False
                absentee = AbsenteeBallots(
                    spark,
                    election.name,
                    election.date,
                    election.absentee_files,
                    idOverridesFile=id_overrides,
                    crosswalkFile=election.absentee_crosswalk_file,
                )
                absentee.summarizeData(gb_levels)
                absentee.exportSummaries()
            elif args.absentee_only:
                parser.error(f"Election '{election.name}' has no absenteeFiles configured.")

        if not args.absentee_only:
            if election.results_download_file and election.results_precinct_name_to_map_file:
                print(f"Summarizing election results: {election.name}")
                results = ElectionResults(
                    spark,
                    election.name,
                    election.date,
                    election.results_download_file,
                    election.results_precinct_name_to_map_file,
                    crosswalkFile=election.results_crosswalk_file,
                )
                results.summarizeData(gb_levels)
                results.exportSummaries()
            elif args.results_only:
                parser.error(
                    f"Election '{election.name}' has no resultsDownloadFile/resultsPrecinctNameToMapFile configured."
                )


if __name__ == "__main__":
    main()
