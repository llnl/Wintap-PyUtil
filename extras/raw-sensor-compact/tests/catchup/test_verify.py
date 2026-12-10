"""Local-only final census tests with fake S3; no real SDK or AWS calls."""

import copy
import datetime as dt
import pathlib
import unittest
from unittest import mock

from raw_sensor_compact.catchup import verify as v

from . import helpers as old

c = old.c


class VerifyTests(unittest.TestCase):
    def setUp(self):
        self.cfg = old.config()
        self.cfg["end_exclusive_utc"] = c.PARENT_APPROVED_V7_CUTOFF
        self.s3 = old.FakeS3()
        self.task = {
            "date": "20261209",
            "hour": 4,
            "source_root": self.cfg["raw_root"],
            "destination_root": self.cfg["destination_root"],
            "cutoff_exclusive_utc": c.PARENT_APPROVED_V7_CUTOFF,
            "source_files": 2,
            "source_bytes": 20,
            "source_digest": "synthetic",
            "families": {
                f: {"files": 1, "bytes": 10, "digest": "synthetic", "objects": []}
                for f in ("raw_process", "raw_thread")
            },
        }
        self.catalog = {
            "families": sorted(self.task["families"]),
            "contract_id": "synthetic",
            "contract_digest": "synthetic",
        }
        self.outputs = {}
        records = []
        for family in self.catalog["families"]:
            key = c.task_output_prefix(self.task, family) + "synthetic.parquet"
            self.s3.seed(key, size=10)
            self.outputs[family] = [
                {
                    "key": key,
                    "size": 10,
                    "etag": '"e"',
                    "last_modified": "2026-12-06T12:00:00Z",
                }
            ]
            records.append(
                {
                    "family": family,
                    "dayPK": "20261209",
                    "hourPK": "04",
                    "status": "merged",
                    "stage": "complete",
                    "credential_source": "profile:default",
                    "contract_id": "synthetic",
                    "contract_digest": "synthetic",
                    "source_files": 1,
                    "source_bytes": 10,
                    "output_files": 1,
                    "output_bytes": 10,
                    "source_rows": 3,
                    "output_rows": 3,
                }
            )
        self.receipt = c.write_receipt(
            self.s3,
            self.cfg,
            self.catalog,
            self.task,
            records,
            self.outputs,
            "synthetic",
        )
        self.manifest = {
            "tasks": [self.task],
            "catalog": self.catalog,
            "manifest_digest": "synthetic",
            "inventory_digest": "synthetic",
            "cutoff_exclusive_utc": c.PARENT_APPROVED_V7_CUTOFF,
            "source_inventory_reuse": {
                "origin_attempt": c.V7_ATTEMPT,
                "origin_manifest_digest": c.REVIEWED_V7_MANIFEST_DIGEST,
                "origin_cutoff_exclusive_utc": c.PARENT_APPROVED_V7_CUTOFF,
            },
        }
        self.s3.objects[f"{c.attempt_state_prefix(self.cfg)}/inventory.json"] = (
            self.manifest
        )
        self.s3.puts.clear()
        self.s3.list_calls = []

    def census(self):
        with (
            mock.patch.object(c, "load_manifest", return_value=self.manifest),
            mock.patch.object(
                v,
                "BASELINE_TOTALS",
                dict(zip(v.FIELDS, (2, 20, 2, 20, 6, 6), strict=True)),
            ),
        ):
            report = v.verify(self.cfg, pathlib.Path("unused"), self.s3)
        # One synthetic task cannot meet production's exact 322 count. Tests
        # inspect all other evidence separately; production has no trust bypass.
        return report

    def test_fresh_snapshot_no_raw_or_writes(self):
        report = self.census()
        self.assertEqual(report["verified_tasks"], 1)
        self.assertEqual(report["totals"]["source_rows"], 6)
        self.assertEqual(
            report["errors"],
            [
                {
                    "error": "inherited 322-task census differs from exact verified v7 totals"
                }
            ],
        )
        self.assertFalse(self.s3.puts)
        self.assertTrue(self.s3.list_calls)
        self.assertTrue(
            all(
                x["Prefix"].startswith(self.cfg["destination_root"] + "/")
                for x in self.s3.list_calls
            )
        )

    def test_family_mismatch_cannot_cancel_aggregate(self):
        receipt = copy.deepcopy(self.receipt)
        receipt["results"]["raw_process"]["output_rows"] = 4
        receipt["results"]["raw_thread"]["output_rows"] = 2
        self.s3.objects[c.receipt_key(self.cfg, self.task)] = receipt
        report = self.census()
        self.assertEqual(report["verified_tasks"], 0)
        self.assertIn(
            "per-family reported row counts differ", report["tasks"][0]["error"]
        )

    def test_missing_invalid_rows_and_empty_rules(self):
        for value in (None, -1, True, 1.0, "3"):
            with self.assertRaises(ValueError):
                v.family_rows(
                    {"status": "merged", "source_rows": value, "output_rows": 3},
                    {"files": 1},
                    [{}],
                )
        self.assertEqual(v.family_rows({"status": "empty"}, {"files": 0}, []), [0, 0])
        with self.assertRaisesRegex(ValueError, "historical/legacy"):
            v.family_rows({"status": "merged"}, {"files": 1}, [{}])
        with self.assertRaises(ValueError):
            v.family_rows(
                {"status": "empty", "source_rows": 1, "output_rows": 1},
                {"files": 0},
                [],
            )

    def test_unknown_extra_hours_missing_and_changed_outputs_fail(self):
        for key in (
            self.cfg["destination_root"] + "/unknown/a.parquet",
            c.task_output_prefix({**self.task, "hour": 5}, "raw_process")
            + "extra.parquet",
        ):
            self.s3.seed(key)
            report = self.census()
            self.assertIn("Existing compacted output", report["errors"][0]["error"])
            self.assertIn("destination_diagnostics", report)
            self.assertIn("Do not delete", report["next_action"])
            del self.s3.objects[key]
        key = self.outputs["raw_process"][0]["key"]
        self.s3.objects[key]["Size"] = 9
        self.assertEqual(self.census()["verified_tasks"], 0)
        del self.s3.objects[key]
        self.assertEqual(self.census()["verified_tasks"], 0)

    def test_remote_contents_match_not_only_digest(self):
        key = f"{c.attempt_state_prefix(self.cfg)}/inventory.json"
        self.s3.objects[key] = {**self.manifest, "extra": "mutated"}
        self.assertIn("manifest contents differ", self.census()["errors"][0]["error"])

    def test_complete_322_task_census_success_and_baseline_totals_rejection(self):
        self.s3.objects.clear()
        tasks = []
        for index in range(322):
            hour = dt.datetime(2026, 11, 25) + dt.timedelta(hours=index)
            task = {**self.task, "date": hour.strftime("%Y%m%d"), "hour": hour.hour}
            outputs = {}
            records = []
            for family in self.catalog["families"]:
                key = c.task_output_prefix(task, family) + "synthetic.parquet"
                self.s3.seed(key, size=10)
                outputs[family] = [
                    {
                        "key": key,
                        "size": 10,
                        "etag": '"e"',
                        "last_modified": "2026-12-06T12:00:00Z",
                    }
                ]
                record = copy.deepcopy(self.receipt["results"][family])
                record.update(dayPK=task["date"], hourPK=f"{task['hour']:02d}")
                records.append(record)
            c.write_receipt(
                self.s3, self.cfg, self.catalog, task, records, outputs, "synthetic"
            )
            tasks.append(task)
        self.manifest["tasks"] = tasks
        self.s3.objects[f"{c.attempt_state_prefix(self.cfg)}/inventory.json"] = (
            self.manifest
        )
        self.s3.puts.clear()
        totals = dict(zip(v.FIELDS, (644, 6440, 644, 6440, 1932, 1932), strict=True))
        with (
            mock.patch.object(c, "load_manifest", return_value=self.manifest),
            mock.patch.object(v, "BASELINE_TOTALS", totals),
        ):
            report = v.verify(self.cfg, pathlib.Path("unused"), self.s3)
        self.assertTrue(report["verified"], report["errors"])
        with mock.patch.object(c, "load_manifest", return_value=self.manifest):
            report = v.verify(self.cfg, pathlib.Path("unused"), self.s3)
        self.assertFalse(report["verified"])
        self.assertIn("exact verified v7 totals", report["errors"][-1]["error"])
        self.assertFalse(self.s3.puts)
