"""Unit tests for `gavote deploy` staging and AWS upload helpers."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

from gavote.common.config import DeployConfig
from gavote.deploy import promote_to_prod, split_precinct_json_by_county, stage_elections, upload_staged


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

    def test_stage_elections_splits_precinct_and_demographics_by_county(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            res_dir = data_dir / "electionResultsSummary" / "2026_general"
            abs_dir = data_dir / "absenteeSummary" / "2026_general"
            demo_dir = data_dir / "frontend" / "demographics"
            for d in (res_dir, abs_dir, demo_dir):
                d.mkdir(parents=True)

            (res_dir / "county_precinct.json").write_text(
                json.dumps(
                    [
                        {"county": "FULTON", "precinct": "01A", "races": []},
                        {"county": "FULTON", "precinct": "01B", "races": []},
                        {"county": "BEN HILL", "precinct": "EAST", "races": []},
                        {"county": "FAKECOUNTY", "precinct": "X", "races": []},
                    ]
                ),
                encoding="utf-8",
            )
            (abs_dir / "county_precinct.json").write_text(
                json.dumps(
                    [
                        {"county": "FULTON", "precinct": "01A", "votesByDay": []},
                        {"county": "BEN HILL", "precinct": "EAST", "votesByDay": []},
                    ]
                ),
                encoding="utf-8",
            )
            (demo_dir / "demographics-precinct-2024.json").write_text(
                json.dumps(
                    [
                        {"id": "FULTON##01A", "county": "FULTON", "precinct": "01A", "pop": 1000},
                        {"id": "BEN HILL##EAST", "county": "BEN HILL", "precinct": "EAST", "pop": 500},
                    ]
                ),
                encoding="utf-8",
            )

            staged = stage_elections(
                ["2026_general"],
                data_dir=data_dir,
                include_demographics=True,
                dry_run=False,
            )

            # 2 statewide precinct files + 2 results county slices + 2 absentee county slices + 2 demo county slices
            self.assertEqual(len(staged), 8)

            fulton_res = (
                data_dir
                / "frontend"
                / "electionResults"
                / "byCounty"
                / "electionResultsSummary-2026_general-precinct-FULTON.json"
            )
            ben_hill_res = (
                data_dir
                / "frontend"
                / "electionResults"
                / "byCounty"
                / "electionResultsSummary-2026_general-precinct-BEN HILL.json"
            )
            fake_res = (
                data_dir
                / "frontend"
                / "electionResults"
                / "byCounty"
                / "electionResultsSummary-2026_general-precinct-FAKECOUNTY.json"
            )
            self.assertEqual(len(json.loads(fulton_res.read_text(encoding="utf-8"))), 2)
            self.assertEqual(len(json.loads(ben_hill_res.read_text(encoding="utf-8"))), 1)
            self.assertFalse(fake_res.exists())

            fulton_demo = (
                data_dir / "frontend" / "demographics" / "byCounty" / "demographics-precinct-2024-FULTON.json"
            )
            self.assertEqual(json.loads(fulton_demo.read_text(encoding="utf-8"))[0]["pop"], 1000)

            # Idempotent re-split preserves files cleanly
            again = split_precinct_json_by_county(
                res_dir / "county_precinct.json",
                data_dir / "frontend" / "electionResults" / "byCounty",
                "electionResultsSummary-2026_general-precinct",
            )
            self.assertEqual(len(again), 2)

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
        s3 = mock.MagicMock()
        cf = mock.MagicMock()

        count = upload_staged(
            [Path("/data/frontend/absentee/absenteeSummary-2026_general-state.json")],
            data_dir=Path("/data"),
            deploy_cfg=cfg,
            sync_all=False,
            dry_run=False,
            s3_client=s3,
            cf_client=cf,
        )
        self.assertEqual(count, 1)
        s3.upload_file.assert_called_once_with(
            "/data/frontend/absentee/absenteeSummary-2026_general-state.json",
            "staging-bkt",
            "static/absentee/absenteeSummary-2026_general-state.json",
            ExtraArgs={"CacheControl": "max-age=3600", "ContentType": "application/json"},
        )
        cf.create_invalidation.assert_called_once()
        self.assertEqual(cf.create_invalidation.call_args.kwargs["DistributionId"], "CFSTAGE")

        s3_prom = mock.MagicMock()
        cf_prom = mock.MagicMock()
        paginator = mock.MagicMock()
        paginator.paginate.side_effect = [
            [{"Contents": [{"Key": "static/absentee/a.json"}, {"Key": "static/shapeFiles/b.csv"}]}],
            [{"Contents": []}],
        ]
        s3_prom.get_paginator.return_value = paginator

        copied = promote_to_prod(deploy_cfg=cfg, dry_run=False, s3_client=s3_prom, cf_client=cf_prom)
        self.assertEqual(copied, 2)
        self.assertEqual(s3_prom.copy_object.call_count, 2)
        copied_keys = {call.kwargs["Key"] for call in s3_prom.copy_object.call_args_list}
        self.assertEqual(copied_keys, {"static/absentee/a.json", "static/shapeFiles/b.csv"})
        for call in s3_prom.copy_object.call_args_list:
            self.assertEqual(call.kwargs["Bucket"], "prod-bkt")
            self.assertEqual(
                call.kwargs["CopySource"],
                {"Bucket": "staging-bkt", "Key": call.kwargs["Key"]},
            )
        cf_prom.create_invalidation.assert_called_once()
        self.assertEqual(cf_prom.create_invalidation.call_args.kwargs["DistributionId"], "CFPROD")

    def test_promote_skips_unchanged_and_copies_only_diffs(self) -> None:
        cfg = DeployConfig(
            s3_latest_bucket="staging-bkt",
            s3_prod_bucket="prod-bkt",
            cf_latest_dist_id="CFSTAGE",
            cf_prod_dist_id="CFPROD",
        )
        t_old = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
        t_new = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)

        src_items = [
            {"Key": "static/unchanged.json", "Size": 100, "ETag": '"aaa"', "LastModified": t_new},
            {"Key": "static/changed_etag.json", "Size": 100, "ETag": '"bbb"', "LastModified": t_old},
            {"Key": "static/changed_size.json", "Size": 200, "ETag": '"ccc"', "LastModified": t_old},
            {"Key": "static/new.json", "Size": 50, "ETag": '"ddd"', "LastModified": t_new},
            {"Key": "static/mp_unchanged.json", "Size": 9000000, "ETag": '"eee-2"', "LastModified": t_old},
            {"Key": "static/mp_newer.json", "Size": 9000000, "ETag": '"fff-2"', "LastModified": t_new},
        ]
        dst_items = [
            {"Key": "static/unchanged.json", "Size": 100, "ETag": '"aaa"', "LastModified": t_old},
            {"Key": "static/changed_etag.json", "Size": 100, "ETag": '"old"', "LastModified": t_new},
            {"Key": "static/changed_size.json", "Size": 150, "ETag": '"ccc"', "LastModified": t_new},
            {"Key": "static/mp_unchanged.json", "Size": 9000000, "ETag": '"singlepart"', "LastModified": t_new},
            {"Key": "static/mp_newer.json", "Size": 9000000, "ETag": '"singlepart"', "LastModified": t_old},
        ]

        s3 = mock.MagicMock()
        cf = mock.MagicMock()
        paginator = mock.MagicMock()
        paginator.paginate.side_effect = [[{"Contents": src_items}], [{"Contents": dst_items}]]
        s3.get_paginator.return_value = paginator

        copied = promote_to_prod(deploy_cfg=cfg, dry_run=False, s3_client=s3, cf_client=cf)
        self.assertEqual(copied, 4)
        copied_keys = {call.kwargs["Key"] for call in s3.copy_object.call_args_list}
        self.assertEqual(
            copied_keys,
            {
                "static/changed_etag.json",
                "static/changed_size.json",
                "static/new.json",
                "static/mp_newer.json",
            },
        )
        cf.create_invalidation.assert_called_once()

    def test_promote_skips_invalidation_when_no_changes_and_supports_force(self) -> None:
        cfg = DeployConfig(
            s3_latest_bucket="staging-bkt",
            s3_prod_bucket="prod-bkt",
            cf_latest_dist_id="CFSTAGE",
            cf_prod_dist_id="CFPROD",
        )
        t_same = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
        items = [{"Key": "static/same.json", "Size": 42, "ETag": '"abc"', "LastModified": t_same}]

        s3 = mock.MagicMock()
        cf = mock.MagicMock()
        paginator = mock.MagicMock()
        paginator.paginate.side_effect = [[{"Contents": items}], [{"Contents": items}]]
        s3.get_paginator.return_value = paginator

        copied = promote_to_prod(deploy_cfg=cfg, dry_run=False, s3_client=s3, cf_client=cf)
        self.assertEqual(copied, 0)
        s3.copy_object.assert_not_called()
        cf.create_invalidation.assert_not_called()

        # With force=True, copies even when unchanged
        paginator.paginate.side_effect = [[{"Contents": items}]]
        copied_forced = promote_to_prod(
            deploy_cfg=cfg, dry_run=False, force=True, s3_client=s3, cf_client=cf
        )
        self.assertEqual(copied_forced, 1)
        s3.copy_object.assert_called_once()
        cf.create_invalidation.assert_called_once()

    def test_upload_staged_skips_unchanged_local_files(self) -> None:
        cfg = DeployConfig(
            s3_latest_bucket="staging-bkt",
            s3_prod_bucket="prod-bkt",
            cf_latest_dist_id="CFSTAGE",
            cf_prod_dist_id="CFPROD",
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            out_dir = data_dir / "frontend" / "absentee"
            out_dir.mkdir(parents=True)

            unchanged = out_dir / "unchanged.json"
            unchanged.write_bytes(b'{"a":1}')
            unchanged_md5 = hashlib.md5(b'{"a":1}').hexdigest()

            changed = out_dir / "changed.json"
            changed.write_bytes(b'{"a":2}')

            mp_unchanged = out_dir / "mp_unchanged.json"
            mp_unchanged.write_bytes(b"0123456789")
            old_ts = datetime(2026, 12, 19, 12, 0, tzinfo=UTC).timestamp()
            os.utime(mp_unchanged, (old_ts, old_ts))

            s3 = mock.MagicMock()
            cf = mock.MagicMock()
            paginator = mock.MagicMock()
            paginator.paginate.return_value = [
                {
                    "Contents": [
                        {
                            "Key": "static/absentee/unchanged.json",
                            "Size": len(b'{"a":1}'),
                            "ETag": f'"{unchanged_md5}"',
                            "LastModified": datetime(2026, 12, 18, 12, 0, tzinfo=UTC),
                        },
                        {
                            "Key": "static/absentee/changed.json",
                            "Size": len(b'{"a":2}'),
                            "ETag": '"differenthash"',
                            "LastModified": datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
                        },
                        {
                            "Key": "static/absentee/mp_unchanged.json",
                            "Size": 10,
                            "ETag": '"multipart-2"',
                            "LastModified": datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
                        },
                    ]
                }
            ]
            s3.get_paginator.return_value = paginator

            uploaded = upload_staged(
                [],
                data_dir=data_dir,
                deploy_cfg=cfg,
                sync_all=True,
                dry_run=False,
                s3_client=s3,
                cf_client=cf,
            )
            self.assertEqual(uploaded, 1)
            s3.upload_file.assert_called_once_with(
                str(changed),
                "staging-bkt",
                "static/absentee/changed.json",
                ExtraArgs={"CacheControl": "max-age=3600", "ContentType": "application/json"},
            )
            cf.create_invalidation.assert_called_once()

            # When nothing changed, skips CloudFront invalidation
            s3.reset_mock()
            cf.reset_mock()
            changed_md5 = hashlib.md5(b'{"a":2}').hexdigest()
            paginator.paginate.return_value = [
                {
                    "Contents": [
                        {
                            "Key": "static/absentee/unchanged.json",
                            "Size": len(b'{"a":1}'),
                            "ETag": f'"{unchanged_md5}"',
                            "LastModified": datetime(2026, 12, 18, 12, 0, tzinfo=UTC),
                        },
                        {
                            "Key": "static/absentee/changed.json",
                            "Size": len(b'{"a":2}'),
                            "ETag": f'"{changed_md5}"',
                            "LastModified": datetime(2026, 12, 18, 12, 0, tzinfo=UTC),
                        },
                        {
                            "Key": "static/absentee/mp_unchanged.json",
                            "Size": 10,
                            "ETag": '"multipart-2"',
                            "LastModified": datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
                        },
                    ]
                }
            ]
            uploaded_none = upload_staged(
                [],
                data_dir=data_dir,
                deploy_cfg=cfg,
                sync_all=True,
                dry_run=False,
                s3_client=s3,
                cf_client=cf,
            )
            self.assertEqual(uploaded_none, 0)
            s3.upload_file.assert_not_called()
            cf.create_invalidation.assert_not_called()


if __name__ == "__main__":
    unittest.main()
