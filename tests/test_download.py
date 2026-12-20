"""Unit tests for the grouped `gavote download` CLI commands."""

from __future__ import annotations

import unittest
from pathlib import Path

from gavote.common.config import get_election
from gavote.elections.download import (
    build_absentee_download_cmd,
    build_results_download_cmd,
    infer_results_source,
)


class TestDownloadCommands(unittest.TestCase):
    def test_infer_results_source(self) -> None:
        e2022 = get_election("2022_general")
        e2024 = get_election("2024_general")
        e2026 = get_election("2026_general")

        self.assertEqual(infer_results_source(e2022), "clarity")
        self.assertEqual(infer_results_source(e2024), "sos-api")
        self.assertEqual(infer_results_source(e2026, in_file="export.json"), "sos-export")
        with self.assertRaises(ValueError):
            infer_results_source(e2026)

    def test_build_absentee_download_cmd(self) -> None:
        root = Path("/repo")
        e2026 = get_election("2026_general")
        cmd = build_absentee_download_cmd(e2026, project_root=root)
        self.assertEqual(
            cmd,
            [
                "node",
                "/repo/scripts/node/downloadAbsentee.mjs",
                "2026_general",
                "./data/absentee/2026_general/",
            ],
        )

        # Elections without absenteeUrl fail fast
        e2024 = get_election("2024_general")
        with self.assertRaises(ValueError):
            build_absentee_download_cmd(e2024, project_root=root)

    def test_build_results_download_cmd_variants(self) -> None:
        root = Path("/repo")

        # 2024 SOS API (auto-inferred)
        cmd_2024 = build_results_download_cmd(
            get_election("2024_general"),
            races=["President"],
            project_root=root,
        )
        self.assertEqual(
            cmd_2024,
            [
                "node",
                "/repo/scripts/node/pullElectionResults.js",
                "--source",
                "sos-api",
                "-o",
                "./data/electionResults/2024/2024_general.csv",
                "-e",
                "2024NovGen",
                "-r",
                "President",
            ],
        )

        # 2022 Clarity (auto-inferred)
        cmd_2022 = build_results_download_cmd(
            get_election("2022_general"),
            project_root=root,
        )
        self.assertEqual(
            cmd_2022,
            [
                "node",
                "/repo/scripts/node/pullElectionResults.js",
                "--source",
                "clarity",
                "-o",
                "./data/electionResults/2022/2022_general.csv",
                "-e",
                "115465",
            ],
        )

        # 2026 SOS JSON export
        cmd_2026 = build_results_download_cmd(
            get_election("2026_general"),
            in_file="data/electionResults/export-2026.json",
            all_races=True,
            project_root=root,
        )
        self.assertEqual(
            cmd_2026,
            [
                "node",
                "/repo/scripts/node/pullElectionResults.js",
                "--source",
                "sos-export",
                "-o",
                "./data/electionResults/2026/2026_general.csv",
                "-i",
                "data/electionResults/export-2026.json",
                "--allRaces",
            ],
        )


if __name__ == "__main__":
    unittest.main()
