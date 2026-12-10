"""Bounded immutable-manifest chain, rooted in the accepted completed manual round."""

import datetime as dt
import json
import time
from pathlib import Path

from . import core as c

BOOTSTRAP_ATTEMPT = "manual-20261209T150921Z-round1"
BOOTSTRAP_MANIFEST = "f43a36b41a014f3e281275a3655ee7fe0ed78bc2a3a8c12b63645e319e063667"
BOOTSTRAP_INVENTORY = "69fc807e670cbaac5a5a760813cf6bc6236b460b72c6843e1ceea6dabbcab7ea"
BOOTSTRAP_CONFIG = "16007106ed4e02dac35a0a2ac7d5581eacbcdc2d9888acf745184591603e406b"
BOOTSTRAP_CUTOFF = "2026-12-09T15:00:00Z"
SOURCE_FIELDS = (
    "date",
    "hour",
    "source_root",
    "destination_root",
    "families",
    "source_files",
    "source_bytes",
    "cutoff_exclusive_utc",
    "source_digest",
)
MAX_CHAIN = 64


class BaselineVerificationError(ValueError):
    """Carry read-only failure evidence back to the new round's work directory."""

    def __init__(self, report):
        self.report = report
        reason = report["errors"][0]["error"]
        super().__init__("Previous attempt could not be verified. " + reason)


def task_id(task):
    return f"{task['date']}T{task['hour']:02d}"


def sources(doc):
    return [{key: task[key] for key in SOURCE_FIELDS} for task in doc["tasks"]]


def remote_manifest(cfg, client, attempt):
    if not isinstance(attempt, str) or not c.re.fullmatch(
        r"[A-Za-z0-9._-]{3,100}", attempt
    ):
        raise ValueError("invalid baseline attempt")
    return c.get_optional(
        client,
        cfg["bucket"],
        f"{cfg['state_prefix']}/attempts/{attempt}/inventory.json",
    )


def validate_sources(doc, cfg):
    from raw_sensor_compact.contracts import CONTRACT_DIGEST, CONTRACT_ID, FAMILIES

    catalog = doc.get("catalog", {})
    if (
        doc.get("schema") != "catchup-inventory-v1"
        or catalog.get("contract_id") != CONTRACT_ID
        or catalog.get("contract_digest") != CONTRACT_DIGEST
        or catalog.get("families") != sorted(FAMILIES)
        or catalog.get("branch") != c.PINNED_BRANCH
        or not isinstance(catalog.get("commit"), str)
        or not c.re.fullmatch(r"[0-9a-f]{40}", catalog["commit"])
        or doc.get("blocked")
        or doc.get("unknown_routes")
        or doc.get("output_conflicts")
    ):
        raise ValueError(
            "baseline schema/pin or blocked source/output inventory differs"
        )
    for key in ("bucket", "raw_root", "destination_root", "first_date"):
        if doc.get(key) != cfg[key]:
            raise ValueError(f"baseline {key} differs")
    cutoff = c.hour_value(doc["cutoff_exclusive_utc"])
    ids = [task_id(t) for t in doc["tasks"]]
    if not ids or ids != sorted(set(ids)):
        raise ValueError(
            "baseline task identities must be nonempty, unique and ordered"
        )
    families = doc["catalog"]["families"]
    for task in doc["tasks"]:
        start = dt.datetime.strptime(task_id(task), "%Y%m%dT%H").replace(tzinfo=c.UTC)
        source_cutoff = c.hour_value(task["cutoff_exclusive_utc"])
        if (
            type(task["hour"]) is not int
            or start.date() < c.date_value(cfg["first_date"])
            or start + dt.timedelta(hours=1) > source_cutoff
            or source_cutoff > cutoff
            or task["source_root"] != cfg["raw_root"]
            or task["destination_root"] != cfg["destination_root"]
            or not task["families"]
            or not set(task["families"]) <= set(families)
            or task.get("output_families") != families
        ):
            raise ValueError("baseline source task scope differs")
        for family, identity in task["families"].items():
            objects = identity["objects"]
            keys = [o["key"] for o in objects]
            prefix = f"{cfg['raw_root']}/{family}/dayPK={task['date']}/hourPK={task['hour']:02d}/"
            if keys != sorted(set(keys)):
                raise ValueError("baseline source objects duplicate or unordered")
            for obj in objects:
                rel = obj["key"][len(prefix) :] if obj["key"].startswith(prefix) else ""
                parts = rel.split("/")
                network = family == "raw_process_conn_incr"
                if (
                    not rel.lower().endswith(".parquet")
                    or any(p in {"", ".", ".."} for p in parts)
                    or (
                        network
                        and (
                            len(parts) < 2
                            or parts[0] not in {"protoPK=tcp", "protoPK=udp"}
                        )
                    )
                    or (not network and len(parts) != 1)
                    or type(obj["size"]) is not int
                    or obj["size"] < 0
                    or not obj.get("etag")
                    or not obj.get("last_modified")
                ):
                    raise ValueError("baseline source object route/identity differs")
                modified = dt.datetime.fromisoformat(
                    obj["last_modified"].replace("Z", "+00:00")
                )
                if (
                    modified.tzinfo is None
                    or modified.utcoffset() != dt.timedelta(0)
                    or modified > source_cutoff
                ):
                    raise ValueError(
                        "baseline source object modification exceeds frozen cutoff"
                    )
            if (
                identity["files"] != len(objects)
                or identity["bytes"] != sum(o["size"] for o in objects)
                or identity["digest"] != c.digest(objects)
            ):
                raise ValueError("baseline source object accounting differs")
        if (
            task["source_digest"]
            != c.digest({f: v["digest"] for f, v in sorted(task["families"].items())})
            or task["source_files"]
            != sum(v["files"] for v in task["families"].values())
            or task["source_bytes"]
            != sum(v["bytes"] for v in task["families"].values())
        ):
            raise ValueError("baseline source task accounting differs")


def validate_chain(doc, cfg, client):
    """Authenticate every link against persisted content, not caller-supplied hashes."""
    current = doc
    seen = set()
    receipt_cache = {}
    for _ in range(MAX_CHAIN):
        attempt = current["attempt_id"]
        if attempt in seen:
            raise ValueError("baseline chain cycle")
        seen.add(attempt)
        if (
            current.get("manifest_digest")
            != c.digest({k: v for k, v in current.items() if k != "manifest_digest"})
            or remote_manifest(cfg, client, attempt) != current
        ):
            raise ValueError("baseline local/remote immutable manifest contents differ")
        validate_sources(current, cfg)
        if attempt == BOOTSTRAP_ATTEMPT:
            if (
                current["manifest_digest"] != BOOTSTRAP_MANIFEST
                or current["inventory_digest"] != BOOTSTRAP_INVENTORY
                or current["config_fingerprint"] != BOOTSTRAP_CONFIG
                or current["cutoff_exclusive_utc"] != BOOTSTRAP_CUTOFF
            ):
                raise ValueError("baseline is not the exact accepted bootstrap")
            return
        baseline = current.get("regular_baseline", {})
        parent = remote_manifest(cfg, client, baseline.get("attempt_id"))
        if (
            not parent
            or baseline.get("manifest_digest") != parent["manifest_digest"]
            or baseline.get("inventory_digest") != parent["inventory_digest"]
            or baseline.get("cutoff_exclusive_utc") != parent["cutoff_exclusive_utc"]
            or baseline.get("source_identity_digest") != c.digest(sources(parent))
            or baseline.get("task_ids") != [task_id(t) for t in parent["tasks"]]
        ):
            raise ValueError("baseline parent manifest/source binding differs")
        prior_sources = sources(parent)
        if sources(current)[: len(prior_sources)] != prior_sources:
            raise ValueError("inherited source identities were not preserved exactly")
        if c.hour_value(current["cutoff_exclusive_utc"]) <= c.hour_value(
            parent["cutoff_exclusive_utc"]
        ):
            raise ValueError("regular baseline cutoff did not advance")
        for task in current["tasks"][len(prior_sources) :]:
            start = dt.datetime.strptime(task_id(task), "%Y%m%dT%H").replace(
                tzinfo=c.UTC
            )
            if (
                start < c.hour_value(parent["cutoff_exclusive_utc"])
                or task["cutoff_exclusive_utc"] != current["cutoff_exclusive_utc"]
            ):
                raise ValueError("appended source task lies outside new interval")
        # Appended tasks gain dispatch status after the source digest is frozen.
        # Reconstruct exactly the inventory-only task used by migrate_frozen_inventory.
        appended = [
            {k: t[k] for k in SOURCE_FIELDS}
            for t in current["tasks"][len(prior_sources) :]
        ]
        expected = (
            c.digest(
                {
                    "origin_inventory_digest": parent["inventory_digest"],
                    "appended_source_tasks": appended,
                }
            )
            if appended
            else parent["inventory_digest"]
        )
        if current["inventory_digest"] != expected:
            raise ValueError("regular source inventory digest differs")
        bindings = current["catalog"].get("baseline_receipts", {})
        census = baseline.get("census", {})
        if (
            not census.get("verified")
            or census.get("manifest_digest") != parent["manifest_digest"]
            or census.get("inventory_digest") != parent["inventory_digest"]
            or census.get("attempt_id") != parent["attempt_id"]
            or census.get("cutoff_exclusive_utc") != parent["cutoff_exclusive_utc"]
            or census.get("source_identity_digest")
            != baseline["source_identity_digest"]
            or census.get("errors")
            or census.get("verified_tasks") != len(prior_sources)
            or [r.get("task_id") for r in census.get("tasks", [])]
            != baseline["task_ids"]
            or bindings
            != {
                r["task_id"]: r["receipt_digest"]
                for r in census["tasks"]
                if r.get("verified")
            }
        ):
            raise ValueError("verified baseline census/receipt binding differs")
        from . import verify

        totals = {f: 0 for f in verify.FIELDS}
        parent_cfg = {
            **cfg,
            "attempt_id": parent["attempt_id"],
            "expected_commit": parent["catalog"]["commit"],
        }
        origins = current["catalog"].get("baseline_receipt_origins")
        if origins is not None and set(origins) != set(baseline["task_ids"]):
            raise ValueError("baseline receipt origin task scope differs")
        for task, row in zip(parent["tasks"], census["tasks"], strict=True):
            key = c.receipt_key(cfg, task)
            if key not in receipt_cache:
                receipt_cache[key] = c.get_optional(client, cfg["bucket"], key)
            receipt = receipt_cache[key]
            if not receipt or row["receipt_digest"] != c.digest(receipt):
                raise ValueError("baseline receipt changed from verified census")
            if origins is not None and origins[task_id(task)] != {
                "attempt_id": receipt["attempt_id"],
                "implementation_commit": receipt.get("implementation_commit"),
            }:
                raise ValueError("baseline receipt origin metadata differs")
            ok, reason = c.verify_receipt(
                client,
                parent_cfg,
                parent["catalog"],
                task,
                receipt.get("outputs"),
                check_siblings=False,
                receipt=receipt,
            )
            if not ok:
                raise ValueError(
                    f"baseline receipt has no authenticated parent provenance: {reason}"
                )
            outputs = receipt["outputs"]
            counts = {
                "source_files": task["source_files"],
                "source_bytes": task["source_bytes"],
                "output_files": sum(len(v) for v in outputs.values()),
                "output_bytes": sum(o["size"] for v in outputs.values() for o in v),
                "source_rows": 0,
                "output_rows": 0,
            }
            for family, record in receipt["results"].items():
                sr, out = verify.family_rows(
                    record, task["families"][family], outputs.get(family, [])
                )
                counts["source_rows"] += sr
                counts["output_rows"] += out
            if any(row.get(f) != counts[f] for f in verify.FIELDS):
                raise ValueError(
                    "baseline census task counts differ from authenticated receipt"
                )
            for f in verify.FIELDS:
                totals[f] += counts[f]
        if census.get("totals") != totals:
            raise ValueError(
                "baseline census totals differ from authenticated receipts"
            )
        current = parent
    raise ValueError(
        "baseline exceeds bounded 64-manifest chain; preserve state for review"
    )


def assert_finished(cfg, client):
    prefix = f"{c.attempt_state_prefix(cfg)}/runs/catchup/batches/"
    lister = c.BoundedLister(
        client,
        cfg["limits"]["inventory_pages"],
        cfg["limits"]["inventory_objects"],
        time.monotonic() + cfg["limits"]["inventory_seconds"],
    )
    objects, _ = lister.list(cfg["bucket"], prefix)
    for obj in objects:
        key = obj["Key"]
        if key.endswith("/started.json"):
            started = c.get_optional(client, cfg["bucket"], key)
            complete = c.get_optional(
                client, cfg["bucket"], key[: -len("started.json")] + "complete.json"
            )
            if (
                not complete
                or complete.get("state") != "completed"
                or complete.get("run_id") != started.get("run_id")
                or complete.get("completed") != started.get("selected")
            ):
                raise ValueError(
                    "preceding attempt has an unfinished/interrupted batch; finish and verify it first"
                )


def verified_baseline(cfg, path, client):
    work = Path(path).parent
    doc = json.loads(Path(path).read_text())
    validate_chain(doc, cfg, client)
    prior_cfg = {
        **cfg,
        "attempt_id": doc["attempt_id"],
        "expected_commit": doc["catalog"]["commit"],
        "end_exclusive_utc": doc["cutoff_exclusive_utc"],
    }
    assert_finished(prior_cfg, client)
    from . import verify

    report = verify.verify(prior_cfg, work, client, manifest=doc, baseline_check=False)
    if not report["verified"]:
        raise BaselineVerificationError(report)
    if doc["attempt_id"] != BOOTSTRAP_ATTEMPT:
        saved_path = work / "final-verification.json"
        if not saved_path.is_file():
            raise ValueError(
                "preceding regular round has no saved final-verification.json; verify it first"
            )
        saved = json.loads(saved_path.read_text())
        for key in (
            "schema",
            "verified",
            "attempt_id",
            "manifest_digest",
            "inventory_digest",
            "cutoff_exclusive_utc",
            "source_identity_digest",
            "task_count",
            "verified_tasks",
            "totals",
            "tasks",
            "errors",
        ):
            if saved.get(key) != report.get(key):
                raise ValueError(
                    f"preceding saved final report binding/current census differs: {key}"
                )
    return doc, report
