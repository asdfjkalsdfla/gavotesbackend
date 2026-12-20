"""Unit tests for `gavote deploy` staging and AWS upload helpers."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest import mock

from gavote.common.config import DeployConfig
from gavote.deploy import promote_to_prod, stage_elections, upload_staged


class TestDeploy(unittest.TestCase):
    def test_stage_elections_copies_summaries_and_shapefiles(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            abs_dir = data_dir / "absenteeSummary" / "2026_general" / "statewide.json"
            res_dir = data_dir / "electionResultsSummary" / "2026_general" / "county.json"
            geo_dir = data_dir / "geojson" / "precincts" / "2024_simple"
            for d in (abs_dir, res_dir, geo_dir):
                d.mkdir(parents=True)

            (abs_dir / "part-00000.txt").write_text('[{"state": 1}]', encoding="utf-8")
            (res_dir / "part-00000.txt").write_text('[{"county": "FULTON"}]', encoding="utf-8")
            # Direct JSON file format produced by DuckDB summarizers
            direct_file = data_dir / "electionResultsSummary" / "2026_general" / "statewide.json"
            direct_file.write_text('[{"races": []}]', encoding="utf-8")
            (geo_dir / "GA_precincts_simple_2024.json").write_text("{}", encoding="utf-8")
            (geo_dir / "GA_precincts_id_to_name.csv").write_text("county,precinct\n", encoding="utf-8")

            staged = stage_elections(
                ["2026_general"],
                data_dir=data_dir,
                include_shapefiles=True,
                dry_run=False,
            )
            self.assertEqual(len(staged), 5)
            self.assertEqual(
                (
                    data_dir
                    / "frontend"
                    / "electionResults"
                    / "electionResultsSummary-2026_general-state.json"
                ).read_text(encoding="utf-8"),
                '[{"races": []}]',
            )
            self.assertEqual(
                (data_dir / "frontend" / "absentee" / "absenteeSummary-2026_general-state.json").read_text(
                    encoding="utf-8"
                ),
                '[{"state": 1}]',
            )
            self.assertEqual(
                (
                    data_dir
                    / "frontend"
                    / "electionResults"
                    / "electionResultsSummary-2026_general-county.json"
                ).read_text(encoding="utf-8"),
                '[{"county": "FULTON"}]',
            )
            self.assertTrue((data_dir / "frontend" / "shapeFiles" / "GA_precincts_simple_2024.json").is_file())

    def test_upload_and_promote_fail_fast_without_env(self) -> None:
        empty_cfg = DeployConfig()
        with self.assertRaises(ValueError):
            upload_staged([], data_dir=Path("/tmp"), deploy_cfg=empty_cfg, sync_all=True, dry_run=True)
        with self.assertRaises(ValueError):
            promote_to_prod(deploy_cfg=empty_cfg, dry_run=True)

    def test_upload_and_promote_commands_with_config(self) -> None:
        cfg = DeployConfig(
            s3_latest_bucket="staging-bkt",
            s3_prod_bucket="prod-bkt",
            cf_latest_dist_id="CFSTAGE",
            cf_prod_dist_id="CFPROD",
        )
        with mock.patch("gavote.deploy.subprocess.run") as mock_run:
            upload_staged(
                [Path("/data/frontend/absentee/absenteeSummary-2026_general-state.json")],
                data_dir=Path("/data"),
                deploy_cfg=cfg,
                sync_all=False,
                dry_run=False,
            )
            self.assertEqual(mock_run.call_count, 2)
            self.assertEqual(
                mock_run.call_args_list[0].args[0],
                [
                    "aws",
                    "s3",
                    "cp",
                    "/data/frontend/absentee/absenteeSummary-2026_general-state.json",
                    "s3://staging-bkt/static/absentee/absenteeSummary-2026_general-state.json",
                    "--cache-control",
                    "max-age=3600",
                ],
            )

        with mock.patch("gavote.deploy.subprocess.run") as mock_run:
            promote_to_prod(deploy_cfg=cfg, dry_run=False)
            self.assertEqual(mock_run.call_count, 2)
            self.assertIn("s3://prod-bkt/static", mock_run.call_args_list[0].args[0])


if __name__ == "__main__":
    unittest.main()
