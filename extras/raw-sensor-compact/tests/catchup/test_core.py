"""Local-only focused tests; fake S3 and child processes, never AWS."""

import datetime as dt
import json
import pathlib
import tempfile
import time
from unittest import mock

from raw_sensor_compact.catchup import core as c

from .helpers import CatchupTests as FixtureTests
from .helpers import FakeS3, config, source_key


class CoreRegressionTests(FixtureTests):
    def test_receipt_refuses_output_change_and_missing_output(self):
        cfg = config()
        s3 = FakeS3()
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_digest": "src",
            "families": {
                "raw_process": {"files": 1, "bytes": 10, "digest": "f", "objects": []}
            },
        }
        catalog = {
            "families": ["raw_process"],
            "contract_id": "contract",
            "contract_digest": "digest",
        }
        rec = {
            "family": "raw_process",
            "dayPK": "20261205",
            "hourPK": "10",
            "status": "merged",
            "stage": "complete",
            "credential_source": "profile:default",
            "contract_id": "contract",
            "contract_digest": "digest",
            "source_files": 1,
            "source_bytes": 10,
            "output_files": 1,
            "output_bytes": 10,
        }
        outputs = {
            "raw_process": [
                {"key": "out.parquet", "size": 10, "etag": "e", "last_modified": "time"}
            ]
        }
        with (
            mock.patch.object(c, "source_recheck_before", return_value=True),
            mock.patch.object(c, "assert_no_destination_siblings", return_value=True),
            mock.patch.object(c, "bounded_output_inventory", return_value=outputs),
        ):
            receipt = c.write_receipt(s3, cfg, catalog, task, [rec], outputs, "run")
        self.assertEqual(receipt["attempt_id"], cfg["attempt_id"])
        self.assertEqual(receipt["implementation_commit"], cfg["expected_commit"])
        self.assertEqual(
            receipt["settings"],
            {
                "threads": c.THREADS,
                "memory": c.MEMORY,
                "spill": c.SPILL,
                "target_size_bytes": c.TARGET,
                "profile": "default",
            },
        )
        self.assertTrue(c.verify_receipt(s3, cfg, catalog, task, outputs)[0])
        self.assertFalse(
            c.verify_receipt(s3, cfg, catalog, task, {"raw_process": []})[0]
        )
        self.assertEqual(receipt["source_identity"]["raw_process"]["digest"], "f")

    def test_historical_receipt_requires_exact_prior_profile_and_pin(self):
        cfg = config()
        s3 = FakeS3()
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_digest": "src",
            "families": {
                "raw_process": {"files": 1, "bytes": 10, "digest": "f", "objects": []}
            },
        }
        catalog = {
            "families": ["raw_process"],
            "contract_id": "contract",
            "contract_digest": "digest",
        }
        rec = {
            "family": "raw_process",
            "dayPK": "20261205",
            "hourPK": "10",
            "status": "merged",
            "stage": "complete",
            "credential_source": "profile:default",
            "contract_id": "contract",
            "contract_digest": "digest",
            "source_files": 1,
            "source_bytes": 10,
            "output_files": 1,
            "output_bytes": 10,
        }
        outputs = {
            "raw_process": [
                {"key": "out.parquet", "size": 10, "etag": "e", "last_modified": "time"}
            ]
        }
        with (
            mock.patch.object(c, "source_recheck_before", return_value=True),
            mock.patch.object(c, "assert_no_destination_siblings", return_value=True),
            mock.patch.object(c, "bounded_output_inventory", return_value=outputs),
        ):
            receipt = c.write_receipt(s3, cfg, catalog, task, [rec], outputs, "run")
        receipt["implementation_commit"] = c.PRIOR_PINNED_COMMIT
        receipt["attempt_id"] = "catchup-20261125-v2"
        receipt["settings"] = dict(c.PRIOR_SETTINGS)
        receipt["io_settings"] = dict(c.PRIOR_IO_SETTINGS)
        c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), receipt)
        self.assertTrue(
            c.verify_receipt(s3, cfg, catalog, task, outputs, check_siblings=False)[0]
        )
        receipt["settings"]["threads"] = 8
        c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), receipt)
        self.assertFalse(
            c.verify_receipt(s3, cfg, catalog, task, outputs, check_siblings=False)[0]
        )

    def test_v4_and_v5_origins_keep_v6_profile_pin_compatibility(self):
        cfg = config()
        s3 = FakeS3()
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_digest": "src",
            "families": {
                "raw_process": {"files": 1, "bytes": 10, "digest": "f", "objects": []}
            },
        }
        catalog = {
            "families": ["raw_process"],
            "contract_id": "contract",
            "contract_digest": "digest",
        }
        rec = {
            "family": "raw_process",
            "dayPK": "20261205",
            "hourPK": "10",
            "status": "merged",
            "stage": "complete",
            "credential_source": "profile:default",
            "contract_id": "contract",
            "contract_digest": "digest",
            "source_files": 1,
            "source_bytes": 10,
            "output_files": 1,
            "output_bytes": 10,
        }
        outputs = {
            "raw_process": [
                {"key": "out.parquet", "size": 10, "etag": "e", "last_modified": "time"}
            ]
        }
        with (
            mock.patch.object(c, "source_recheck_before", return_value=True),
            mock.patch.object(c, "assert_no_destination_siblings", return_value=True),
            mock.patch.object(c, "bounded_output_inventory", return_value=outputs),
        ):
            base = c.write_receipt(s3, cfg, catalog, task, [rec], outputs, "prior-run")
        for origin in ("catchup-20261125-v4", "catchup-20261125-recovery-v5"):
            receipt = json.loads(json.dumps(base))
            receipt["attempt_id"] = origin
            receipt["implementation_commit"] = c.PRIOR_PINNED_COMMIT
            receipt["settings"] = dict(c.PRIOR_SETTINGS)
            receipt["io_settings"] = dict(c.PRIOR_IO_SETTINGS)
            c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), receipt)
            self.assertTrue(
                c.verify_receipt(s3, cfg, catalog, task, outputs, check_siblings=False)[
                    0
                ],
                origin,
            )
            changed = json.loads(json.dumps(receipt))
            changed["settings"]["profile"] = "unreviewed-profile"
            c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), changed)
            self.assertFalse(
                c.verify_receipt(s3, cfg, catalog, task, outputs, check_siblings=False)[
                    0
                ],
                origin,
            )
            changed = json.loads(json.dumps(receipt))
            changed["implementation_commit"] = "0" * 40
            c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), changed)
            self.assertFalse(
                c.verify_receipt(s3, cfg, catalog, task, outputs, check_siblings=False)[
                    0
                ],
                origin,
            )

    def test_v6_receipt_profile_is_accepted_but_mutation_is_rejected(self):
        cfg = config()
        s3 = FakeS3()
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_digest": "src",
            "families": {
                "raw_process": {"files": 1, "bytes": 10, "digest": "f", "objects": []}
            },
        }
        catalog = {
            "families": ["raw_process"],
            "contract_id": "contract",
            "contract_digest": "digest",
        }
        rec = {
            "family": "raw_process",
            "dayPK": "20261205",
            "hourPK": "10",
            "status": "merged",
            "stage": "complete",
            "credential_source": "profile:default",
            "contract_id": "contract",
            "contract_digest": "digest",
            "source_files": 1,
            "source_bytes": 10,
            "output_files": 1,
            "output_bytes": 10,
        }
        outputs = {
            "raw_process": [
                {"key": "out.parquet", "size": 10, "etag": "e", "last_modified": "time"}
            ]
        }
        with (
            mock.patch.object(c, "source_recheck_before", return_value=True),
            mock.patch.object(c, "assert_no_destination_siblings", return_value=True),
            mock.patch.object(c, "bounded_output_inventory", return_value=outputs),
        ):
            receipt = c.write_receipt(s3, cfg, catalog, task, [rec], outputs, "v6-run")
        receipt["implementation_commit"] = c.V6_RECEIPT_COMMIT
        receipt["settings"] = {
            "threads": 2,
            "memory": "2GB",
            "spill": "2GB",
            "target_size_bytes": c.TARGET,
            "profile": "default",
        }
        receipt["attempt_id"] = "catchup-20261125-v6-20261208"
        c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), receipt)
        self.assertTrue(
            c.verify_receipt(s3, cfg, catalog, task, outputs, check_siblings=False)[0]
        )
        receipt["settings"]["memory"] = "4GB"
        c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), receipt)
        self.assertFalse(
            c.verify_receipt(s3, cfg, catalog, task, outputs, check_siblings=False)[0]
        )

    def test_new_attempt_receipt_acceptance_uses_candidate_identity(self):
        cfg = config()
        s3 = FakeS3()
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_digest": "src",
            "families": {
                "raw_process": {"files": 1, "bytes": 10, "digest": "f", "objects": []}
            },
        }
        catalog = {
            "families": ["raw_process"],
            "contract_id": "contract",
            "contract_digest": "digest",
        }
        rec = {
            "family": "raw_process",
            "dayPK": "20261205",
            "hourPK": "10",
            "status": "merged",
            "stage": "complete",
            "credential_source": "profile:default",
            "contract_id": "contract",
            "contract_digest": "digest",
            "source_files": 1,
            "source_bytes": 10,
            "output_files": 1,
            "output_bytes": 10,
        }
        outputs = {
            "raw_process": [
                {"key": "out.parquet", "size": 10, "etag": "e", "last_modified": "time"}
            ]
        }
        with (
            mock.patch.object(c, "source_recheck_before", return_value=True),
            mock.patch.object(c, "assert_no_destination_siblings", return_value=True),
            mock.patch.object(c, "bounded_output_inventory", return_value=outputs),
        ):
            receipt = c.write_receipt(
                s3, cfg, catalog, task, [rec], outputs, "candidate-run"
            )
        c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), receipt)
        self.assertTrue(
            c.verify_receipt(s3, cfg, catalog, task, outputs, check_siblings=False)[0]
        )
        receipt["implementation_commit"] = "0" * 40
        c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), receipt)
        self.assertFalse(
            c.verify_receipt(s3, cfg, catalog, task, outputs, check_siblings=False)[0]
        )

    def test_legacy_receipts_only_accept_exact_allowlisted_identity(self):
        cfg = config()
        s3 = FakeS3()
        task = {
            "date": "20261203",
            "hour": 0,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_digest": "src",
            "families": {
                "raw_process": {"files": 1, "bytes": 10, "digest": "f", "objects": []}
            },
        }
        catalog = {
            "families": ["raw_process"],
            "contract_id": "contract",
            "contract_digest": "digest",
        }
        value = {
            "schema": "catchup-success-v1",
            "attempt_id": "catchup-20261125-v1",
            "task_id": "20261203T00",
            "settings": dict(c.PRIOR_SETTINGS),
            "contract_id": "contract",
            "contract_digest": "digest",
            "source_digest": "src",
            "source_identity": {
                "raw_process": {"digest": "f", "files": 1, "bytes": 10, "objects": []}
            },
            "outputs": {
                "raw_process": [
                    {
                        "key": "out.parquet",
                        "size": 10,
                        "etag": "e",
                        "last_modified": "time",
                    }
                ]
            },
            "results": {
                "raw_process": {
                    "family": "raw_process",
                    "dayPK": "20261203",
                    "hourPK": "00",
                    "status": "merged",
                    "stage": "complete",
                    "credential_source": "profile:default",
                    "contract_id": "contract",
                    "contract_digest": "digest",
                    "source_files": 1,
                    "source_bytes": 10,
                    "output_files": 1,
                    "output_bytes": 10,
                }
            },
        }
        value["outputs_digest"] = c.digest(value["outputs"])
        # Exercise the narrow exception with this fixture's exact canonical body
        # identity; production config retains only the three reviewed hashes.
        with mock.patch.dict(
            c.LEGACY_RECEIPT_HASHES,
            {("20261203T00", "catchup-20261125-v1"): c.digest(value)},
        ):
            c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), value)
            self.assertTrue(
                c.verify_receipt(
                    s3, cfg, catalog, task, value["outputs"], check_siblings=False
                )[0]
            )
            value["settings"]["threads"] = 8
            c.put_json(s3, cfg, cfg["bucket"], c.receipt_key(cfg, task), value)
            self.assertFalse(
                c.verify_receipt(
                    s3, cfg, catalog, task, value["outputs"], check_siblings=False
                )[0]
            )

    def test_run_max_hours_limits_fresh_selection_and_exposes_deferred_hours(self):
        cfg = config()
        tasks = []
        for hour in range(5):
            tasks.append(
                {
                    "date": "20261205",
                    "hour": hour,
                    "source_root": cfg["raw_root"],
                    "destination_root": cfg["destination_root"],
                    "source_files": 1,
                    "source_bytes": 10,
                    "families": {
                        "raw_process": {"files": 1, "bytes": 10, "objects": []}
                    },
                    "state": "pending",
                }
            )
        manifest = {
            "tasks": tasks,
            "catchup_tasks": [f"20261205T{h:02d}" for h in range(5)],
            "tuning_tasks": [],
            "catalog": {"families": ["raw_process"]},
            "inventory_digest": "inventory",
            "tuning_eligibility": {"eight_worker_comparison_valid": False},
        }
        fake = FakeS3()
        for i in range(3):
            key = f"{c.attempt_state_prefix(cfg)}/runs/catchup/batches/batch-{i + 1:04d}/started.json"
            started = {
                "schema": "catchup-stage-start-v1",
                "attempt_id": cfg["attempt_id"],
                "batch_number": i + 1,
                "run_id": f"old-{i}",
                "selected": [f"20261204T{i:02d}"],
            }
            fake.objects[key] = {"Key": key, "Body": json.dumps(started)}
            fake.objects.setdefault("body_cache", {})[key] = started
            complete = {
                "state": "completed",
                "run_id": f"old-{i}",
                "completed": started["selected"],
            }
            comp_key = key.rsplit("/", 1)[0] + "/complete.json"
            fake.objects[comp_key] = {"Key": comp_key, "Body": json.dumps(complete)}
            fake.objects["body_cache"][comp_key] = complete
        pid = 3000
        started_count = 0

        class Proc:
            def __init__(self, *args, **kwargs):
                nonlocal pid, started_count
                pid += 1
                started_count += 1
                self.pid = pid
                self.done = False
                self.code = None
                command = args[0]
                report = pathlib.Path(command[command.index("--report-jsonl") + 1])
                hour = int(command[command.index("--start") + 1][11:13])
                report.write_text(
                    json.dumps(
                        {
                            "family": "raw_process",
                            "dayPK": "20261205",
                            "hourPK": f"{hour:02d}",
                            "status": "merged",
                            "stage": "complete",
                            "credential_source": "profile:default",
                            "contract_id": "c",
                            "contract_digest": "d",
                            "source_files": 1,
                            "source_bytes": 10,
                            "source_rows": 2,
                            "output_rows": 2,
                            "output_files": 1,
                            "output_bytes": 10,
                        }
                    )
                    + "\n"
                )

            def poll(self):
                if not self.done:
                    self.done = True
                    self.code = 0
                return self.code

        class Sampler:
            def __init__(self, *args):
                pass

            def start(self):
                pass

            def close(self):
                return []

        def outputs(*args):
            return {"raw_process": []}

        def get_state(client, bucket, key):
            return client.objects.get("body_cache", {}).get(key)

        def list_state(client, **kw):
            prefix = kw["Prefix"]
            return (
                [
                    {"Key": key}
                    for key in client.objects.get("body_cache", {})
                    if key.startswith(prefix)
                ],
                [],
            )

        def get_dispatch(client, bucket, key):
            return (
                get_state(client, bucket, key)
                if "/runs/catchup/batches/" in key
                else None
            )

        with (
            tempfile.TemporaryDirectory() as td,
            mock.patch.object(c, "attempt_window", return_value=({}, 3600)),
            mock.patch.object(c, "get_optional", side_effect=get_dispatch),
            mock.patch.object(c, "put_json"),
            mock.patch.object(
                c.BoundedLister,
                "list",
                side_effect=lambda bucket, prefix, delimiter=None: list_state(
                    fake, Bucket=bucket, Prefix=prefix
                ),
            ),
            mock.patch.object(c, "progress_update"),
            mock.patch.object(c, "verify_receipt", return_value=(False, "no receipt")),
            mock.patch.object(c, "bounded_output_inventory", side_effect=outputs),
            mock.patch.object(c, "source_recheck", return_value=True),
            mock.patch.object(c, "source_recheck_before", return_value=True),
            mock.patch.object(c, "verify_task_log_path", return_value=True),
            mock.patch.object(c, "runtime_env", return_value={}),
            mock.patch.object(
                c, "write_receipt", return_value={"outputs_digest": "digest"}
            ),
            mock.patch.object(c, "ResourceSampler", Sampler),
            mock.patch.object(c.subprocess, "Popen", Proc),
        ):
            cfg["spill_directory"] = str(pathlib.Path(td) / "spill")
            (pathlib.Path(td) / "progress").mkdir()
            first = c.run_tasks(
                cfg, fake, None, manifest, pathlib.Path(td), "catchup", 4, 1
            )
        self.assertEqual(started_count, 1)
        self.assertEqual(first["dispatched"], 1)
        self.assertIn("20261205T04", first["remaining"])
        self.assertFalse(first["failed"])

    def test_unreceipted_destination_output_blocks_batch_before_dispatch(self):
        cfg = config()
        task = {
            "date": "20261205",
            "hour": 0,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_files": 1,
            "source_bytes": 10,
            "families": {"raw_process": {"files": 1, "bytes": 10, "objects": []}},
            "state": "pending",
        }
        manifest = {
            "tasks": [task],
            "catchup_tasks": ["20261205T00"],
            "tuning_tasks": [],
            "catalog": {"families": ["raw_process"]},
            "inventory_digest": "inventory",
            "tuning_eligibility": {"eight_worker_comparison_valid": False},
        }
        output = {
            "raw_process": [
                {
                    "key": "existing.parquet",
                    "size": 10,
                    "etag": "e",
                    "last_modified": "t",
                }
            ]
        }
        with (
            mock.patch.object(c, "bounded_output_inventory", return_value=output),
            mock.patch.object(
                c, "verify_receipt", return_value=(False, "receipt mismatch")
            ),
            mock.patch.object(c, "attempt_window") as deadline,
        ):
            result = c.run_tasks(
                cfg, FakeS3(), None, manifest, pathlib.Path("/unused"), "catchup", 4, 1
            )
        self.assertEqual(result["dispatched"], 0)
        self.assertFalse(result["batch_complete"])
        self.assertEqual(
            result["failed"],
            [
                {
                    "task": "20261205T00",
                    "error": "existing destination output without matching receipt: receipt mismatch",
                }
            ],
        )
        deadline.assert_not_called()

    def test_interrupted_batch_resumes_after_receipt_reconciliation_without_duplicate(
        self,
    ):
        cfg = config()
        s3 = FakeS3()
        task = {
            "date": "20261205",
            "hour": 0,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_files": 1,
            "source_bytes": 10,
            "source_digest": "src",
            "families": {
                "raw_process": {"files": 1, "bytes": 10, "digest": "f", "objects": []}
            },
            "state": "pending",
        }
        manifest = {
            "tasks": [task],
            "catchup_tasks": ["20261205T00"],
            "tuning_tasks": [],
            "catalog": {
                "families": ["raw_process"],
                "contract_id": "c",
                "contract_digest": "d",
            },
            "inventory_digest": "inventory",
            "tuning_eligibility": {"eight_worker_comparison_valid": False},
        }
        batch_prefix = f"{c.attempt_state_prefix(cfg)}/runs/catchup/batches/batch-0001"
        started = {
            "schema": "catchup-stage-start-v1",
            "attempt_id": cfg["attempt_id"],
            "batch_number": 1,
            "run_id": "interrupted",
            "selected": ["20261205T00"],
            "max_hours": 1,
        }
        s3.objects[f"{batch_prefix}/started.json"] = {
            "Key": f"{batch_prefix}/started.json",
            "Body": json.dumps(started),
        }
        output = {
            "raw_process": [
                {"key": "out.parquet", "size": 10, "etag": "e", "last_modified": "time"}
            ]
        }
        receipt = {
            "schema": "catchup-success-v1",
            "attempt_id": "catchup-20261125-v2",
            "task_id": "20261205T00",
            "source_digest": "src",
            "contract_digest": "d",
            "contract_id": "c",
            "source_identity": {
                "raw_process": {"digest": "f", "files": 1, "bytes": 10, "objects": []}
            },
            "settings": dict(c.PRIOR_SETTINGS),
            "implementation_commit": c.PRIOR_PINNED_COMMIT,
            "io_settings": dict(c.PRIOR_IO_SETTINGS),
            "outputs": {"raw_process": output["raw_process"]},
            "results": {
                "raw_process": {
                    "family": "raw_process",
                    "dayPK": "20261205",
                    "hourPK": "00",
                    "status": "merged",
                    "stage": "complete",
                    "credential_source": "profile:default",
                    "contract_id": "c",
                    "contract_digest": "d",
                    "source_files": 1,
                    "source_bytes": 10,
                    "output_files": 1,
                    "output_bytes": 10,
                }
            },
        }
        receipt["outputs_digest"] = c.digest(receipt["outputs"])
        rkey = c.receipt_key(cfg, task)
        s3.objects[rkey] = {"Key": rkey, "Body": json.dumps(receipt)}
        with (
            mock.patch.object(c, "bounded_output_inventory", return_value=output),
            mock.patch.object(c, "attempt_window") as window,
            mock.patch.object(
                c.BoundedLister,
                "list",
                return_value=([{"Key": f"{batch_prefix}/started.json"}], []),
            ),
        ):
            result = c.run_tasks(
                cfg,
                s3,
                None,
                manifest,
                pathlib.Path(tempfile.mkdtemp()),
                "catchup",
                4,
                1,
            )
        self.assertEqual(result["completed"], ["20261205T00"])
        self.assertEqual(result["dispatched"], 0)
        window.assert_not_called()

    def test_run_dispatch_deadline_is_clamped_to_parent_wall_clock(self):
        cfg = config()
        task = {
            "date": "20261205",
            "hour": 0,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_files": 1,
            "source_bytes": 10,
            "source_digest": "src",
            "families": {
                "raw_process": {"files": 1, "bytes": 10, "digest": "f", "objects": []}
            },
            "state": "pending",
        }
        manifest = {
            "tasks": [task],
            "catchup_tasks": ["20261205T00"],
            "tuning_tasks": [],
            "catalog": {"families": ["raw_process"]},
            "inventory_digest": "inventory",
            "tuning_eligibility": {"eight_worker_comparison_valid": False},
        }

        class Proc:
            pid = 998877
            command_seen = None

            def __init__(self, *args, **kwargs):
                command = args[0]
                self.command = command
                self.code = 0
                Proc.command_seen = command
                report = pathlib.Path(command[command.index("--report-jsonl") + 1])
                report.write_text(
                    json.dumps(
                        {
                            "family": "raw_process",
                            "dayPK": "20261205",
                            "hourPK": "00",
                            "status": "merged",
                            "stage": "complete",
                            "credential_source": "profile:default",
                            "contract_id": "c",
                            "contract_digest": "d",
                            "source_files": 1,
                            "source_bytes": 10,
                            "source_rows": 1,
                            "output_rows": 1,
                            "output_files": 1,
                            "output_bytes": 10,
                        }
                    )
                    + "\n"
                )

            def poll(self):
                return self.code

        class Sampler:
            def __init__(self, *args):
                pass

            def start(self):
                pass

            def close(self):
                return []

        with (
            tempfile.TemporaryDirectory() as td,
            mock.patch.object(c, "attempt_window", return_value=({}, 5)),
            mock.patch.object(c, "progress_update"),
            mock.patch.object(c, "get_optional", return_value=None),
            mock.patch.object(
                c,
                "bounded_output_inventory",
                side_effect=[{"raw_process": []}, {"raw_process": []}],
            ),
            mock.patch.object(c, "source_recheck", return_value=True),
            mock.patch.object(c, "verify_task_log_path", return_value=True),
            mock.patch.object(c, "runtime_env", return_value={}),
            mock.patch.object(c, "source_recheck_before", return_value=True),
            mock.patch.object(c, "write_receipt", return_value={"outputs_digest": "d"}),
            mock.patch.object(c, "ResourceSampler", Sampler),
            mock.patch.object(c.subprocess, "Popen", Proc),
        ):
            cfg["spill_directory"] = str(pathlib.Path(td) / "spill")
            (pathlib.Path(td) / "progress").mkdir()
            result = c.run_tasks(
                cfg, FakeS3(), None, manifest, pathlib.Path(td), "catchup", 4, 1
            )
        self.assertEqual(result["dispatched"], 1, result)
        command = Proc.command_seen
        self.assertLessEqual(int(command[command.index("--max-task-seconds") + 1]), 5)
        self.assertGreaterEqual(
            int(command[command.index("--max-task-seconds") + 1]), 3
        )

    def test_sequential_batches_get_distinct_deadlines_and_never_redispatch_receipted_hour(
        self,
    ):
        cfg = config()
        s3 = FakeS3()
        tasks = []
        for hour in range(3):
            tasks.append(
                {
                    "date": "20261205",
                    "hour": hour,
                    "source_root": cfg["raw_root"],
                    "destination_root": cfg["destination_root"],
                    "source_files": 1,
                    "source_bytes": 10,
                    "source_digest": f"src{hour}",
                    "families": {
                        "raw_process": {
                            "files": 1,
                            "bytes": 10,
                            "digest": f"f{hour}",
                            "objects": [],
                        }
                    },
                    "state": "pending",
                }
            )
        manifest = {
            "tasks": tasks,
            "catchup_tasks": [f"20261205T{h:02d}" for h in range(3)],
            "tuning_tasks": [],
            "catalog": {
                "families": ["raw_process"],
                "contract_id": "c",
                "contract_digest": "d",
            },
            "inventory_digest": "inventory",
            "tuning_eligibility": {"eight_worker_comparison_valid": False},
        }
        certified = set()
        window_names = []
        pid = 4000

        class Proc:
            def __init__(self, *args, **kwargs):
                nonlocal pid
                pid += 1
                self.pid = pid
                self.done = False
                self.code = None
                command = args[0]
                report = pathlib.Path(command[command.index("--report-jsonl") + 1])
                task_hour = int(command[command.index("--start") + 1][11:13])
                report.write_text(
                    json.dumps(
                        {
                            "family": "raw_process",
                            "dayPK": "20261205",
                            "hourPK": f"{task_hour:02d}",
                            "status": "merged",
                            "stage": "complete",
                            "credential_source": "profile:default",
                            "contract_id": "c",
                            "contract_digest": "d",
                            "source_files": 1,
                            "source_bytes": 10,
                            "source_rows": 2,
                            "output_rows": 2,
                            "output_files": 1,
                            "output_bytes": 10,
                        }
                    )
                    + "\n"
                )

            def poll(self):
                if not self.done:
                    self.done = True
                    self.code = 0
                return self.code

        class Sampler:
            def __init__(self, *args):
                pass

            def start(self):
                pass

            def close(self):
                return []

        def outputs(client, config, task):
            task_id = f"{task['date']}T{task['hour']:02d}"
            return (
                {
                    "raw_process": [
                        {
                            "key": f"{task_id}.parquet",
                            "size": 10,
                            "etag": "e",
                            "last_modified": "t",
                        }
                    ]
                }
                if task_id in certified
                else {"raw_process": []}
            )

        def receipt(client, config, catalog, task, current, check_siblings=False):
            task_id = f"{task['date']}T{task['hour']:02d}"
            return (
                task_id in certified,
                "verified" if task_id in certified else "no receipt",
            )

        def write(client, config, catalog, task, records, current, run_id):
            certified.add(f"{task['date']}T{task['hour']:02d}")
            return {"outputs_digest": "digest"}

        def persist_json(client, config, bucket, key, value, conditional=False):
            client.objects[key] = {"Key": key, "Body": json.dumps(value)}

        def deadline(client, config, name, duration):
            window_names.append(name)
            return ({"name": name}, duration)

        with (
            tempfile.TemporaryDirectory() as td,
            mock.patch.object(c, "attempt_window", side_effect=deadline),
            mock.patch.object(c, "progress_update"),
            mock.patch.object(c, "put_json", side_effect=persist_json),
            mock.patch.object(c, "verify_receipt", side_effect=receipt),
            mock.patch.object(c, "bounded_output_inventory", side_effect=outputs),
            mock.patch.object(c, "source_recheck", return_value=True),
            mock.patch.object(c, "source_recheck_before", return_value=True),
            mock.patch.object(c, "verify_task_log_path", return_value=True),
            mock.patch.object(c, "runtime_env", return_value={}),
            mock.patch.object(c, "write_receipt", side_effect=write),
            mock.patch.object(c, "ResourceSampler", Sampler),
            mock.patch.object(c.subprocess, "Popen", Proc),
        ):
            cfg["spill_directory"] = str(pathlib.Path(td) / "spill")
            (pathlib.Path(td) / "progress").mkdir()
            first = c.run_tasks(
                cfg, s3, None, manifest, pathlib.Path(td), "catchup", 4, 1
            )
            second = c.run_tasks(
                cfg, s3, None, manifest, pathlib.Path(td), "catchup", 4, 1
            )
        self.assertEqual(first["dispatched"], 1)
        self.assertEqual(second["dispatched"], 1)
        self.assertEqual(first["completed"], ["20261205T00"])
        self.assertEqual(second["completed"], ["20261205T00", "20261205T01"])
        self.assertEqual(window_names, ["catchup-batch-0001", "catchup-batch-0002"])
        self.assertEqual(certified, {"20261205T00", "20261205T01"})

    def test_source_recheck_fails_on_mutation(self):
        cfg = config()
        s3 = FakeS3()
        key = source_key()
        s3.seed(key)
        obj = {
            "key": key,
            "size": 11,
            "etag": "different",
            "last_modified": "2026-12-06T12:00:00Z",
        }
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "source_digest": "bad",
            "families": {"raw_process": {"objects": [obj]}},
        }
        with self.assertRaises(RuntimeError):
            c.source_recheck_before(s3, cfg, task, ["raw_process"])

    def test_quiet_cutoff_and_recent_mutation_block_whole_hour(self):
        cfg = config()
        s3 = FakeS3()
        s3.seed(
            source_key(), modified=dt.datetime(2026, 12, 6, 18, tzinfo=dt.timezone.utc)
        )
        doc = c.inventory(
            cfg, s3, now=dt.datetime(2026, 12, 6, 20, tzinfo=dt.timezone.utc)
        )
        self.assertEqual(doc["cutoff_exclusive_utc"], "2026-12-06T20:00:00Z")
        self.assertTrue(doc["tasks"])
        self.assertEqual(doc["blocked"], {})

    def test_inventory_bounds_abort_without_partial_manifest(self):
        class Many(FakeS3):
            def list_objects_v2(self, **kw):
                return {
                    "Contents": [
                        {
                            "Key": "x",
                            "Size": 1,
                            "ETag": "e",
                            "LastModified": dt.datetime.now(dt.timezone.utc),
                        }
                    ],
                    "IsTruncated": True,
                    "NextContinuationToken": "next",
                }

        cfg = config()
        cfg["limits"]["inventory_pages"] = 1
        with self.assertRaises(RuntimeError):
            c.inventory(
                cfg,
                Many(),
                now=dt.datetime(2026, 12, 6, 20, tzinfo=dt.timezone.utc),
                end_override="2026-12-06T17:00:00Z",
            )

    def test_command_is_one_hour_canonical_profile_and_bounded(self):
        cfg = config()
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_files": 764,
            "source_bytes": 7_270_000,
            "families": {"raw_process": {"files": 764, "bytes": 7_270_000}},
        }
        args = c.make_command(cfg, task, pathlib.Path("/var/tmp/report.jsonl"))
        parsed = c.verify_compactor_args(args, cfg, task)
        self.assertEqual(
            (parsed.profile, parsed.threads, parsed.memory_limit, parsed.temp_limit),
            ("default", 2, "2GB", "2GB"),
        )
        self.assertEqual(parsed.max_selected_hours, 1)
        self.assertEqual(parsed.target_size_bytes, 128 * 1024**2)
        self.assertIn("acme/acme5/20261125/compacted", parsed.destination_root)
        pages = int(args[args.index("--max-list-pages") + 1])
        self.assertEqual(pages, min(1000, max(16, 8 * ((764 + 999) // 1000) + 16)))

    def test_receipt_requires_successful_profile_reports_and_immutable_put(self):
        cfg = config()
        s3 = FakeS3()
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "destination_root": cfg["destination_root"],
            "source_digest": "src",
            "families": {
                "raw_process": {"files": 1, "bytes": 10, "digest": "f", "objects": []}
            },
        }
        catalog = {
            "families": ["raw_process"],
            "contract_id": "contract",
            "contract_digest": "digest",
        }
        rec = {
            "family": "raw_process",
            "dayPK": "20261205",
            "hourPK": "10",
            "status": "merged",
            "stage": "complete",
            "credential_source": "profile:default",
            "contract_id": "contract",
            "contract_digest": "digest",
            "source_files": 1,
            "source_bytes": 10,
            "output_files": 1,
            "output_bytes": 10,
        }
        with (
            mock.patch.object(c, "source_recheck_before", return_value=True),
            mock.patch.object(c, "assert_no_destination_siblings", return_value=True),
            mock.patch.object(
                c,
                "bounded_output_inventory",
                return_value={
                    "raw_process": [
                        {
                            "key": "out.parquet",
                            "size": 10,
                            "etag": "e",
                            "last_modified": "time",
                        }
                    ]
                },
            ),
        ):
            with self.assertRaises(RuntimeError):
                c.write_receipt(
                    s3,
                    cfg,
                    catalog,
                    task,
                    [dict(rec, credential_source="default-chain")],
                    {
                        "raw_process": [
                            {
                                "key": "out.parquet",
                                "size": 10,
                                "etag": "e",
                                "last_modified": "time",
                            }
                        ]
                    },
                    "run",
                )
            receipt = c.write_receipt(
                s3,
                cfg,
                catalog,
                task,
                [rec],
                {
                    "raw_process": [
                        {
                            "key": "out.parquet",
                            "size": 10,
                            "etag": "e",
                            "last_modified": "time",
                        }
                    ]
                },
                "run",
            )
        self.assertEqual(receipt["source_identity"]["raw_process"]["objects"], [])
        self.assertEqual(s3.puts[-1]["IfNoneMatch"], "*")
        self.assertTrue(
            c.verify_receipt(
                s3,
                cfg,
                catalog,
                task,
                {
                    "raw_process": [
                        {
                            "key": "out.parquet",
                            "size": 10,
                            "etag": "e",
                            "last_modified": "time",
                        }
                    ]
                },
            )[0]
        )
        task["source_digest"] = "changed"
        self.assertFalse(c.verify_receipt(s3, cfg, catalog, task)[0])

    def test_source_postcheck_rejects_new_non_parquet_object(self):
        cfg = config()
        s3 = FakeS3()
        key = source_key(name="new.txt")
        s3.seed(key)
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "source_digest": "x",
            "families": {"raw_process": {"objects": []}},
        }
        with self.assertRaisesRegex(RuntimeError, "non-Parquet object"):
            c.source_recheck(s3, cfg, task, ["raw_process"])

    def test_source_postcheck_validates_recursive_tcp_udp_objects(self):
        cfg = config()
        s3 = FakeS3()
        good = source_key(
            family="raw_process_conn_incr", name="protoPK=tcp/year=2026/a.parquet"
        )
        bad = source_key(family="raw_process_conn_incr", name="protoPK=icmp/a.parquet")
        s3.seed(good)
        task = {
            "date": "20261205",
            "hour": 10,
            "source_root": cfg["raw_root"],
            "source_digest": "x",
            "cutoff_exclusive_utc": "2026-12-06T17:00:00Z",
            "families": {"raw_process_conn_incr": {"objects": []}},
        }
        with self.assertRaises(RuntimeError):
            c.source_recheck(s3, cfg, task, ["raw_process_conn_incr"])
        s3.objects.pop(good)
        s3.seed(bad)
        with self.assertRaisesRegex(RuntimeError, "unsupported source route"):
            c.source_recheck(s3, cfg, task, ["raw_process_conn_incr"])

    def test_workdir_must_be_outside_repository_and_spill(self):
        cfg = config()
        with self.assertRaises(ValueError):
            c.verify_workdir(pathlib.Path(cfg["repo"]) / "scratch", cfg)
        with self.assertRaises(ValueError):
            c.verify_workdir(pathlib.Path(cfg["spill_directory"]) / "scratch", cfg)
        self.assertEqual(
            c.verify_workdir("/var/tmp/catchup-run", cfg),
            pathlib.Path("/var/tmp/catchup-run").resolve(),
        )

    def test_global_destination_audit_finds_orphan_and_invalid_routes(self):
        cfg = config()
        s3 = FakeS3()
        s3.seed(
            f"{cfg['destination_root']}/raw_process/dayPK=20261204/hourPK=02/orphan.parquet"
        )
        s3.seed(
            f"{cfg['destination_root']}/raw_process/dayPK=not-a-date/hourPK=02/bad.parquet"
        )
        lister = c.BoundedLister(s3, 100, 1000, time.monotonic() + 60)
        result = c.audit_destination_routes(s3, cfg, ["raw_process"], [], lister)
        self.assertEqual(result["orphan_hours"][0]["date"], "20261204")
        self.assertEqual(result["invalid_routes"][0]["route"], "dayPK=not-a-date")
