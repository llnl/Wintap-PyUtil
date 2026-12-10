"""Successive human rounds against fake S3; only the synthetic bootstrap is trusted."""

import copy
import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from raw_sensor_compact.catchup import regular as r
from raw_sensor_compact.catchup import verify

from . import helpers as old


def previous_catalog(previous):
    return {
        k: v
        for k, v in json.loads((previous / "inventory.json").read_text())[
            "catalog"
        ].items()
        if k not in {"baseline_receipts", "baseline_receipt_origins"}
    }


c = old.c


class RegularTests(unittest.TestCase):
    setUp = old.CatchupTests.setUp

    def fixture(self, root):
        cfg = old.config()
        cfg.update(attempt_id=r.BOOTSTRAP_ATTEMPT, end_exclusive_utc=r.BOOTSTRAP_CUTOFF)
        s3 = old.FakeS3()
        s3.list_calls = []
        s3.seed(
            old.source_key("20261209", hour=14),
            size=10,
            modified=dt.datetime(2026, 12, 9, 14, tzinfo=c.UTC),
        )
        doc = c.inventory(cfg, s3, start_exclusive_utc="2026-12-09T14:00:00Z")
        doc["catalog"]["baseline_receipts"] = {}
        for task in doc["tasks"]:
            task["output_families"] = doc["catalog"]["families"]
        doc.update(
            config_fingerprint=c.inventory_fingerprint(cfg),
            inventory_digest="synthetic-bootstrap-source",
            inherited_qualification=old.v6_fixture()["inherited_qualification"],
            effective_end_override=cfg["end_exclusive_utc"],
        )
        doc["manifest_digest"] = c.digest(doc)
        c.write_json(root / "inventory.json", doc)
        c.write_json(root / "config.json", cfg)
        s3.objects[f"{c.attempt_state_prefix(cfg)}/inventory.json"] = copy.deepcopy(doc)
        self.complete(cfg, doc, s3)
        return cfg, doc, s3

    def complete(self, cfg, doc, s3):
        for task in doc["tasks"]:
            if c.get_optional(s3, cfg["bucket"], c.receipt_key(cfg, task)):
                continue
            outputs = {f: [] for f in doc["catalog"]["families"]}
            records = []
            for family, source in task["families"].items():
                key = c.task_output_prefix(task, family) + "synthetic.parquet"
                s3.seed(key, size=10)
                outputs[family] = [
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
                        "dayPK": task["date"],
                        "hourPK": f"{task['hour']:02d}",
                        "status": "merged",
                        "stage": "complete",
                        "credential_source": "profile:default",
                        "contract_id": doc["catalog"]["contract_id"],
                        "contract_digest": doc["catalog"]["contract_digest"],
                        "source_files": source["files"],
                        "source_bytes": source["bytes"],
                        "output_files": 1,
                        "output_bytes": 10,
                        "source_rows": 3,
                        "output_rows": 3,
                    }
                )
            c.write_receipt(
                s3, cfg, doc["catalog"], task, records, outputs, "synthetic"
            )

    def trust(self, doc):
        return mock.patch.multiple(
            r,
            BOOTSTRAP_MANIFEST=doc["manifest_digest"],
            BOOTSTRAP_INVENTORY=doc["inventory_digest"],
            BOOTSTRAP_CONFIG=doc["config_fingerprint"],
        )

    def round(self, cfg, previous, root, s3, number):
        new = {
            **cfg,
            "expected_commit": str(number) * 40,
            "attempt_id": f"regular-synthetic-round{number}",
            "end_exclusive_utc": f"2026-12-09T{15 + number:02d}:00:00Z",
        }
        s3.seed(
            old.source_key("20261209", hour=14 + number),
            size=10,
            modified=dt.datetime(2026, 12, 9, 14 + number, tzinfo=c.UTC),
        )
        s3.list_calls.clear()
        contract = {**previous_catalog(previous), "commit": new["expected_commit"]}
        with mock.patch.object(c, "compactor_contract", return_value=contract):
            doc = c.inventory_command(
                new,
                s3,
                root,
                reuse_from=previous / "inventory.json",
                qualified_continuation=True,
            )
        raw = [x for x in s3.list_calls if x["Prefix"].startswith(cfg["raw_root"])]
        self.assertTrue(raw)
        self.assertFalse(
            any(
                f"hourPK={h:02d}/" in x["Prefix"]
                for x in raw
                for h in range(14 + number)
            )
        )
        self.complete(new, doc, s3)
        report = verify.verify(new, root, s3)
        self.assertTrue(report["verified"], report["errors"])
        self.assertEqual(report["task_count"], number + 1)
        c.write_json(root / "final-verification.json", report, exclusive=True)
        c.write_json(root / "config.json", new, exclusive=True)
        return new, doc

    def test_two_complete_rounds_no_future_trust_changes(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg, original, s3 = self.fixture(root / "bootstrap")
            with self.trust(original):
                one, first = self.round(cfg, root / "bootstrap", root / "one", s3, 1)
                two, second = self.round(one, root / "one", root / "two", s3, 2)
                self.assertEqual(r.sources(second)[:2], r.sources(first))
                self.assertEqual(
                    second["regular_baseline"]["census"]["totals"]["source_rows"], 6
                )
                r.validate_chain(second, two, s3)

    def test_status_pending_is_only_untouched_new_interval_without_writes(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg, original, s3 = self.fixture(root / "bootstrap")
            with self.trust(original):
                one, first = self.round(cfg, root / "bootstrap", root / "one", s3, 1)
                task = first["tasks"][-1]
                tid = r.task_id(task)
                key = c.receipt_key(one, task)
                receipt = c.get_optional(s3, one["bucket"], key)
                s3.objects.pop(key)
                output_keys = [
                    o["key"] for group in receipt["outputs"].values() for o in group
                ]
                saved = {k: s3.objects.pop(k) for k in output_keys}
                s3.puts.clear()
                s3.list_calls.clear()
                report = verify.verify(one, root / "one", s3, allow_pending=True)
                self.assertFalse(report["verified"])
                self.assertTrue(report["ready_to_run"], report["errors"])
                self.assertEqual([t["task_id"] for t in report["pending_tasks"]], [tid])
                self.assertFalse(s3.puts)
                self.assertFalse(
                    any(x["Prefix"].startswith(cfg["raw_root"]) for x in s3.list_calls)
                )
                s3.objects.update(saved)
                report = verify.verify(one, root / "one", s3, allow_pending=True)
                self.assertFalse(report.get("ready_to_run", False))
                self.assertTrue(report["errors"])

    def test_partial_output_missing_receipt_and_interrupted_stop_before_raw(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg, doc, s3 = self.fixture(root / "bootstrap")
            receipt_key = c.receipt_key(cfg, doc["tasks"][0])
            saved = s3.objects.pop(receipt_key)
            with self.trust(doc):
                for mode in ("missing", "changed", "unfinished"):
                    if mode != "missing":
                        s3.objects[receipt_key] = saved
                    if mode == "changed":
                        key = (
                            c.task_output_prefix(doc["tasks"][0], "raw_process")
                            + "synthetic.parquet"
                        )
                        s3.objects[key]["Size"] = 9
                    if mode == "unfinished":
                        s3.objects[key]["Size"] = 10
                        marker_key = f"{c.attempt_state_prefix(cfg)}/runs/catchup/batches/batch-0001/started.json"
                        s3.objects[marker_key] = {
                            "Key": marker_key,
                            "run_id": "unfinished",
                            "selected": ["20261209T14"],
                        }
                    s3.list_calls.clear()
                    with self.assertRaises(ValueError):
                        c.migrate_frozen_inventory(
                            {
                                **cfg,
                                "attempt_id": "regular-stop-test",
                                "end_exclusive_utc": "2026-12-09T16:00:00Z",
                            },
                            root / "bootstrap/inventory.json",
                            s3,
                            c.bounded_destination_lister(s3, cfg),
                        )
                    self.assertFalse(
                        any(
                            x["Prefix"].startswith(cfg["raw_root"])
                            for x in s3.list_calls
                        )
                    )

    def test_remote_forgery_receipt_provenance_and_saved_report_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg, doc, s3 = self.fixture(root / "bootstrap")
            with self.assertRaisesRegex(ValueError, "exact accepted bootstrap"):
                r.validate_chain(doc, cfg, s3)
            with self.trust(doc):
                one, first = self.round(cfg, root / "bootstrap", root / "one", s3, 1)
                bad = copy.deepcopy(first)
                bad["catalog"]["baseline_receipts"]["20261209T14"] = "forged"
                bad["manifest_digest"] = c.digest(
                    {k: v for k, v in bad.items() if k != "manifest_digest"}
                )
                key = f"{c.attempt_state_prefix(one)}/inventory.json"
                with self.assertRaisesRegex(ValueError, "contents differ"):
                    r.validate_chain(bad, one, s3)
                s3.objects[key] = bad
                with self.assertRaisesRegex(ValueError, "census/receipt binding"):
                    r.validate_chain(bad, one, s3)
                s3.objects[key] = first
                for mutation in ("source", "totals", "source_digest"):
                    bad = copy.deepcopy(first)
                    if mutation == "source":
                        bad["tasks"][0]["families"]["raw_process"]["objects"][0][
                            "size"
                        ] += 1
                    elif mutation == "totals":
                        bad["regular_baseline"]["census"]["totals"]["source_rows"] += 1
                    else:
                        bad["regular_baseline"]["source_identity_digest"] = "forged"
                    bad["manifest_digest"] = c.digest(
                        {k: v for k, v in bad.items() if k != "manifest_digest"}
                    )
                    s3.objects[key] = bad
                    with self.assertRaises(ValueError):
                        r.validate_chain(bad, one, s3)
                s3.objects[key] = first
                report_path = root / "one/final-verification.json"
                saved = json.loads(report_path.read_text())
                saved["verified"] = False
                report_path.write_text(json.dumps(saved))
                with self.assertRaisesRegex(ValueError, "saved final report"):
                    r.verified_baseline(one, root / "one/inventory.json", s3)

    def test_bound_receipt_cannot_admit_arbitrary_origin_or_profile(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg, doc, s3 = self.fixture(root / "bootstrap")
            with self.trust(doc):
                one, first = self.round(cfg, root / "bootstrap", root / "one", s3, 1)
                task = first["tasks"][0]
                key = c.receipt_key(cfg, task)
                receipt = c.get_optional(s3, cfg["bucket"], key)
                for field, value in (
                    ("attempt_id", "arbitrary-origin"),
                    ("implementation_commit", c.V6_RECEIPT_COMMIT),
                    ("settings", c.PRIOR_SETTINGS),
                    ("io_settings", {}),
                ):
                    bad = copy.deepcopy(receipt)
                    bad[field] = value
                    self.assertFalse(
                        c.verify_receipt(
                            s3,
                            one,
                            first["catalog"],
                            task,
                            receipt["outputs"],
                            False,
                            bad,
                        )[0]
                    )
                    forged = copy.deepcopy(first)
                    forged["catalog"]["baseline_receipts"][r.task_id(task)] = c.digest(
                        bad
                    )
                    row = forged["regular_baseline"]["census"]["tasks"][0]
                    row["receipt_digest"] = c.digest(bad)
                    forged["manifest_digest"] = c.digest(
                        {k: v for k, v in forged.items() if k != "manifest_digest"}
                    )
                    s3.objects[key] = bad
                    s3.objects[f"{c.attempt_state_prefix(one)}/inventory.json"] = forged
                    with self.assertRaises(ValueError):
                        r.validate_chain(forged, one, s3)
                s3.objects[key] = receipt
