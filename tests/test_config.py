"""Unit tests for config/elections.json loading and validation."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from gavote.common.config import (
    DeployConfig,
    ElectionConfig,
    get_election,
    get_latest_election,
    list_frontend_elections,
    load_dotenv,
    load_elections,
)


class TestElectionsConfig(unittest.TestCase):
    def test_load_repo_elections_json(self) -> None:
        elections = load_elections()
        self.assertGreaterEqual(len(elections), 10)
        names = [e.name for e in elections]
        self.assertEqual(len(names), len(set(names)))
        self.assertIn("2026_general", names)
        self.assertIn("2024_general", names)

    def test_no_stale_2024_placeholders_in_2025_or_2026_primaries(self) -> None:
        for name in ("2026_primary_runoff", "2026_primary", "2025_general"):
            cfg = get_election(name)
            self.assertIsNone(cfg.results_download_file)
            self.assertIsNone(cfg.results_precinct_name_to_map_file)
            self.assertIsNone(cfg.absentee_files_id_map)

    def test_list_frontend_elections_chronological(self) -> None:
        frontend = list_frontend_elections()
        self.assertEqual(
            frontend,
            [
                "2016_general",
                "2018_general",
                "2020_general",
                "2021_senate_runoff",
                "2022_general",
                "2022_runoff",
                "2024_general",
                "2026_general",
            ],
        )

    def test_latest_election_helper(self) -> None:
        latest = get_latest_election()
        self.assertIsNotNone(latest)
        self.assertEqual(latest.name, "2026_general")
        # Confirm per-step run toggle flags are gone
        self.assertFalse(hasattr(latest, "absentee_download"))
        self.assertFalse(hasattr(latest, "absentee_summarize"))
        self.assertFalse(hasattr(latest, "results_download"))
        self.assertFalse(hasattr(latest, "results_summarize"))

    def test_validation_rejects_bad_date_and_duplicate_names(self) -> None:
        with self.assertRaises(ValueError):
            ElectionConfig.from_dict({"name": "bad", "label": "Bad", "date": "11/03/2026"})

        with tempfile.TemporaryDirectory() as tmpdir:
            dup_file = Path(tmpdir) / "elections.json"
            dup_file.write_text(
                json.dumps(
                    [
                        {"name": "2026_test", "label": "Test 1", "date": "2026-11-03"},
                        {"name": "2026_test", "label": "Test 2", "date": "2026-11-03"},
                    ]
                ),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                load_elections(dup_file)

    def test_deploy_config_requires_env_and_loads_dotenv(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            cfg = DeployConfig.from_env(use_dotenv=False)
            self.assertEqual(cfg.aws_region, "us-east-1")
            self.assertIsNone(cfg.s3_latest_bucket)
            self.assertIsNone(cfg.s3_prod_bucket)
            self.assertIsNone(cfg.s3_data_bucket)
            self.assertIsNone(cfg.cf_latest_dist_id)
            with self.assertRaises(ValueError):
                cfg.require("s3_data_bucket", "GAVOTE_S3_DATA_BUCKET")

        with tempfile.TemporaryDirectory() as tmpdir:
            env_file = Path(tmpdir) / ".env"
            env_file.write_text(
                '# comment\n'
                'GAVOTE_S3_DATA_BUCKET="test-bucket"\n'
                "export GAVOTE_CF_LATEST_DIST_ID='TESTDIST'\n",
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"GAVOTE_S3_DATA_BUCKET": "from-shell"}, clear=True):
                load_dotenv(env_file)
                cfg = DeployConfig.from_env(env_file=env_file)
                # Shell env wins over .env
                self.assertEqual(cfg.s3_data_bucket, "from-shell")
                self.assertEqual(cfg.cf_latest_dist_id, "TESTDIST")
                self.assertEqual(cfg.require("cf_latest_dist_id", "GAVOTE_CF_LATEST_DIST_ID"), "TESTDIST")

    def test_find_manual_overrides_in_config(self) -> None:
        from gavote.elections.map_precincts import find_manual_overrides_file

        path_2024 = find_manual_overrides_file("2024_general", "2024", "2024")
        self.assertIsNotNone(path_2024)
        self.assertTrue(path_2024.endswith("config/precinct_overrides/2024_general_map_2024_ids_manual.csv"))

        path_2022 = find_manual_overrides_file("2022_general", "2022", "2022")
        self.assertIsNotNone(path_2022)
        self.assertTrue(path_2022.endswith("config/precinct_overrides/2022_general_map_2022_ids_manual.csv"))

        self.assertIsNone(find_manual_overrides_file("1999_fake", "1999", "2024"))


if __name__ == "__main__":
    unittest.main()
