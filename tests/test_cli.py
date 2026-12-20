"""Unit tests for the unified CLI and Spark helper functions."""

from __future__ import annotations

import io
import unittest
from contextlib import redirect_stdout

from gavote.cli import main as cli_main
from gavote.common.config import load_elections
from gavote.common.spark import format_level_name
from gavote.elections.pipeline import resolve_target_elections


class TestCliAndHelpers(unittest.TestCase):
    def test_format_level_name(self) -> None:
        self.assertEqual(format_level_name([]), "statewide")
        self.assertEqual(format_level_name(["county"]), "county")
        self.assertEqual(format_level_name(["county", "precinct"]), "county_precinct")

    def test_cli_list_elections_frontend(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            cli_main(["list-elections", "--filter", "frontend"])
        lines = [line for line in buf.getvalue().splitlines() if line]
        self.assertIn("2026_general", lines)
        self.assertIn("2016_general", lines)
        self.assertNotIn("2025_general", lines)

    def test_cli_list_elections_latest(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            cli_main(["list-elections", "--filter", "latest"])
        lines = [line for line in buf.getvalue().splitlines() if line]
        self.assertEqual(lines, ["2026_general"])

    def test_resolve_target_elections(self) -> None:
        all_elections = load_elections()
        selected = resolve_target_elections(
            all_elections, election_ids=["2026_general", "2024_general", "2026_general"], run_all=False
        )
        self.assertEqual([e.name for e in selected], ["2026_general", "2024_general"])

        all_pub = resolve_target_elections(all_elections, election_ids=[], run_all=True)
        self.assertTrue(all(e.publish_to_frontend for e in all_pub))
        self.assertIn("2026_general", [e.name for e in all_pub])

        with self.assertRaises(ValueError):
            resolve_target_elections(all_elections, election_ids=[], run_all=False)

        with self.assertRaises(ValueError):
            resolve_target_elections(all_elections, election_ids=["does_not_exist"], run_all=False)

    def test_cli_help(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            cli_main(["--help"])
        output = buf.getvalue()
        for expected in ("download", "map", "summarize", "deploy", "crosswalk-2026", "voter-history"):
            self.assertIn(expected, output)

    def test_cli_voter_history_help(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            cli_main(["voter-history", "--help"])
        output = buf.getvalue()
        for expected in ("process", "overrides", "fetch-tiger", "deploy-dynamo", "sync-current"):
            self.assertIn(expected, output)


if __name__ == "__main__":
    unittest.main()
