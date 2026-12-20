#!/usr/bin/env python3
"""Download raw absentee ballot files or election results (no PySpark dependency)."""

from __future__ import annotations

import argparse
import subprocess
from pathlib import Path

from gavote.common.config import ElectionConfig, get_election, get_project_root


def infer_results_source(election: ElectionConfig, *, in_file: str | None = None) -> str:
    """Infer the appropriate pullElectionResults.js adapter when --source is omitted."""
    if in_file:
        return "sos-export"
    if election.results_clarity_id:
        if election.results_clarity_id.isdigit():
            return "clarity"
        return "sos-api"
    raise ValueError(
        f"Cannot infer results source for '{election.name}': pass --source (and -i/--in-file for sos-export)."
    )


def build_absentee_download_cmd(
    election: ElectionConfig,
    *,
    project_root: Path | None = None,
) -> list[str]:
    if not election.absentee_url:
        raise ValueError(
            f"Election '{election.name}' has no absenteeUrl configured in config/elections.json."
        )
    root = project_root or get_project_root()
    script = str(root / "scripts" / "node" / "downloadAbsentee.mjs")
    cmd = ["node", script, election.name]
    if election.absentee_file_dir:
        cmd.append(election.absentee_file_dir)
    return cmd


def build_results_download_cmd(
    election: ElectionConfig,
    *,
    source: str | None = None,
    in_file: str | None = None,
    races: list[str] | None = None,
    all_races: bool = False,
    state: str | None = None,
    out_file: str | None = None,
    project_root: Path | None = None,
) -> list[str]:
    effective_source = source or infer_results_source(election, in_file=in_file)
    effective_out = out_file or election.results_download_file
    if not effective_out:
        raise ValueError(
            f"Election '{election.name}' has no resultsDownloadFile configured; pass -o/--out-file."
        )

    root = project_root or get_project_root()
    script = str(root / "scripts" / "node" / "pullElectionResults.js")
    cmd = ["node", script, "--source", effective_source, "-o", effective_out]

    if effective_source == "sos-export":
        if in_file:
            cmd.extend(["-i", in_file])
        if all_races:
            cmd.append("--allRaces")
    else:
        if not election.results_clarity_id:
            raise ValueError(
                f"Election '{election.name}' has no resultsClarityID configured for --source {effective_source}."
            )
        cmd.extend(["-e", election.results_clarity_id])

    if state:
        cmd.extend(["-s", state])
    if races:
        cmd.extend(["-r", *races])

    return cmd


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gavote download",
        description="Download raw Georgia absentee ballot files or election results.",
    )
    subparsers = parser.add_subparsers(dest="target", required=True)

    p_abs = subparsers.add_parser(
        "absentee",
        help="Download and extract absentee ballot CSVs via GA SOS portal",
    )
    p_abs.add_argument(
        "election_ids",
        nargs="+",
        help="Election ID(s) from config/elections.json (e.g., 2026_general)",
    )
    p_abs.add_argument(
        "--config",
        default=None,
        help="Optional path to elections.json (defaults to config/elections.json)",
    )

    p_res = subparsers.add_parser(
        "results",
        help="Pull or convert election results into standardized CSV format",
    )
    p_res.add_argument(
        "election_ids",
        nargs="+",
        help="Election ID(s) from config/elections.json (e.g., 2024_general)",
    )
    p_res.add_argument(
        "--source",
        choices=["sos-export", "sos-api", "clarity"],
        default=None,
        help="Source adapter (auto-inferred from election metadata / --in-file if omitted)",
    )
    p_res.add_argument(
        "-i",
        "--in-file",
        dest="in_file",
        default=None,
        help="Local GA SOS export JSON file (for --source sos-export)",
    )
    p_res.add_argument(
        "-r",
        "--races",
        nargs="+",
        default=None,
        help="Race name(s) to pull (e.g., 'President' 'US Senate')",
    )
    p_res.add_argument(
        "--all-races",
        action="store_true",
        help="Include all contests (for --source sos-export)",
    )
    p_res.add_argument("-s", "--state", default=None, help="Override state code/name")
    p_res.add_argument("-o", "--out-file", dest="out_file", default=None, help="Override output CSV path")
    p_res.add_argument(
        "--config",
        default=None,
        help="Optional path to elections.json (defaults to config/elections.json)",
    )

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.target == "absentee":
        for election_id in args.election_ids:
            try:
                election = get_election(election_id, args.config)
                cmd = build_absentee_download_cmd(election)
            except (KeyError, ValueError) as exc:
                parser.error(str(exc))
            subprocess.run(cmd, check=True)
    elif args.target == "results":
        if args.out_file and len(args.election_ids) > 1:
            parser.error("--out-file can only be used with a single election ID.")
        for election_id in args.election_ids:
            try:
                election = get_election(election_id, args.config)
                cmd = build_results_download_cmd(
                    election,
                    source=args.source,
                    in_file=args.in_file,
                    races=args.races,
                    all_races=args.all_races,
                    state=args.state,
                    out_file=args.out_file,
                )
            except (KeyError, ValueError) as exc:
                parser.error(str(exc))
            subprocess.run(cmd, check=True)


if __name__ == "__main__":
    main()
