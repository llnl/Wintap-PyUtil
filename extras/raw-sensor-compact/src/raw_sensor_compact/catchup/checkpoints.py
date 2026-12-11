"""S3-authoritative manual rounds: immediate checkpoints and non-expiring claims."""

import argparse
import datetime as dt
import json
import os
import signal
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from . import core as c
from . import verify

BUCKET = "axon-aegis-telemetry-dev-200227355506"
LEGACY_STATE = "__temporary__/raw-sensor-catchup/state/acme5-20261125"
DATASET = "acme/acme5/20261125"
STATE = DATASET + "/compaction-state"
TEMP = DATASET + "/compaction-tmp"
ROOT = STATE + "/checkpoints-v1"
LATEST = ROOT + "/latest-complete.json"
ACTIVE = ROOT + "/active.json"
OPERATION = ROOT + "/operation.json"
LOCAL = Path.home() / ".local/state/raw-sensor-catchup"
SCOPE = {
    "bucket": BUCKET,
    "raw_root": "acme/acme5/20261125/raw_sensor",
    "destination_root": "acme/acme5/20261125/compacted",
    "state_prefix": STATE,
    "first_date": "2026-11-25",
}
LEGACY_SCOPE = {**SCOPE, "state_prefix": LEGACY_STATE}


class StateClient:
    """Relocated legacy documents retain original bytes/digests and logical paths."""

    def __init__(self, client):
        self.client = client

    def __getattr__(self, name):
        method = getattr(self.client, name)

        def call(**kwargs):
            if kwargs.get("Bucket") == BUCKET:
                for field in ("Key", "Prefix"):
                    value = kwargs.get(field, "")
                    if value.startswith(LEGACY_STATE + "/"):
                        kwargs[field] = STATE + value[len(LEGACY_STATE):]
            return method(**kwargs)

        return call


def relocate_state(client, *, deleted_after=None, deleted_before=None):
    """Copy canonical state bytes only; never resurrect claims or modify sources."""
    if bool(deleted_after) != bool(deleted_before):
        raise ValueError("Supply both deletion-window bounds or neither")
    start = c.hourless_datetime(deleted_after) if deleted_after else None
    end = c.hourless_datetime(deleted_before) if deleted_before else None
    if start and (start.utcoffset() != dt.timedelta(0) or end.utcoffset() != dt.timedelta(0) or start >= end):
        raise ValueError("Deletion window must be an increasing explicit UTC interval")
    legacy_root = LEGACY_STATE + "/checkpoints-v1"
    excluded = {legacy_root + "/active.json", legacy_root + "/operation.json"}
    for key in (*excluded, ACTIVE, OPERATION):
        if read(client, key)[0] is not None:
            raise RuntimeError("Active/command claim exists; stop workers and explicitly release before relocation")
    versions = {}
    for page in client.get_paginator("list_object_versions").paginate(Bucket=BUCKET, Prefix=LEGACY_STATE + "/"):
        for field in ("Versions", "DeleteMarkers"):
            for entry in page.get(field, []):
                versions.setdefault(entry["Key"], []).append({**entry, "deleted": field == "DeleteMarkers"})
    selected = {}
    for key, entries in versions.items():
        if key in excluded:
            continue
        current = next((entry for entry in entries if entry["IsLatest"]), None)
        if not current:
            raise RuntimeError("Version listing omitted latest identity")
        if current["deleted"]:
            if not start or not start <= current["LastModified"] < end:
                continue
            candidates = [entry for entry in entries if not entry["deleted"] and entry["LastModified"] <= current["LastModified"]]
            if not candidates:
                raise RuntimeError(f"Deleted state has no retained version: {key}")
            current = max(candidates, key=lambda entry: entry["LastModified"])
        selected[key] = current
    legacy_latest = legacy_root + "/latest-complete.json"
    if legacy_latest not in selected:
        raise RuntimeError("No recoverable legacy pointer; specify the confirmed deletion window")
    bodies = {}

    def body(key):
        if key not in selected:
            raise RuntimeError(f"Referenced state missing/outside recovery window: {key}")
        if key not in bodies:
            bodies[key] = client.get_object(Bucket=BUCKET, Key=key, VersionId=selected[key]["VersionId"])["Body"].read()
        return bodies[key]

    pointer = json.loads(body(legacy_latest))
    checkpoint_key = pointer.get("checkpoint_key", "")
    if not checkpoint_key.startswith(legacy_root + "/rounds/") or not checkpoint_key.endswith("/complete.json"):
        raise ValueError("Legacy pointer outside relocation scope")
    doc = json.loads(body(checkpoint_key))
    check_checkpoint(doc)
    if doc["scope"] != LEGACY_SCOPE or pointer != pointer_for(doc):
        raise ValueError("Legacy pointer/checkpoint binding differs")
    round_root = legacy_root + "/rounds/" + doc["attempt_id"]
    cfg = json.loads(body(round_root + "/config.json"))
    report = json.loads(body(round_root + "/final-verification.json"))
    if c.digest(cfg) != doc["config_digest"] or c.digest(report) != doc["verification_digest"]:
        raise ValueError("Legacy config/verification digest differs")
    check_scope(cfg)
    body(LEGACY_STATE + "/attempts/" + doc["attempt_id"] + "/inventory.json")
    copied = unchanged = 0
    # Pointer goes last. Partial relocation is restartable; conflicting bytes stop.
    for key in sorted(selected, key=lambda key: (key == legacy_latest, key)):
        destination = STATE + key[len(LEGACY_STATE):]
        data = body(key)
        try:
            old = client.get_object(Bucket=BUCKET, Key=destination)["Body"].read()
        except Exception as exc:
            if getattr(exc, "response", {}).get("Error", {}).get("Code") not in {"NoSuchKey", "404"}:
                raise
            old = None
        if old is not None:
            if old != data:
                raise RuntimeError(f"Preserve conflicting durable state: {destination}")
            unchanged += 1
        else:
            client.put_object(Bucket=BUCKET, Key=destination, Body=data,
                              ContentType="application/json", IfNoneMatch="*")
            copied += 1
    latest(StateClient(client))
    return {"copied": copied, "unchanged": unchanged, "cutoff": doc["cutoff_exclusive_utc"]}


def read(client, key):
    try:
        response = client.get_object(Bucket=BUCKET, Key=key)
    except Exception as exc:
        if getattr(exc, "response", {}).get("Error", {}).get("Code") in {"NoSuchKey", "404"}:
            return None, None
        raise
    return json.loads(response["Body"].read()), response["ETag"]


def write(client, key, doc, *, etag=None, immutable=False):
    body = (json.dumps(doc, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if immutable:
        old, _ = read(client, key)
        if old is not None:
            if old != doc:
                raise RuntimeError(f"Preserve conflicting immutable S3 state: {key}")
            return
    condition = {"IfMatch": etag} if etag else {"IfNoneMatch": "*"}
    client.put_object(Bucket=BUCKET, Key=key, Body=body,
                      ContentType="application/json", **condition)


def record_summary(client, attempt, command, text):
    write(client, round_key(attempt, f"summaries/{command}-{c.uuid.uuid4().hex}.json"),
          {"command": command, "summary": text}, immutable=True)


def delete(client, key, etag):
    if not etag:
        raise RuntimeError("Conditional deletion requires an observed ownership ETag")
    client.delete_object(Bucket=BUCKET, Key=key, IfMatch=etag)


def identity():
    """Opaque local owner identity; no hostnames/accounts are uploaded."""
    LOCAL.mkdir(parents=True, exist_ok=True)
    path = LOCAL / "owner-token"
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return path.read_text().strip()
    with os.fdopen(fd, "w") as stream:
        stream.write(c.uuid.uuid4().hex)
    return path.read_text().strip()


def portable(cfg):
    return {k: v for k, v in cfg.items() if k not in {"repo", "spill_directory"}}


def check_scope(cfg):
    if {k: cfg.get(k) for k in SCOPE} not in (SCOPE, LEGACY_SCOPE):
        raise ValueError("Config differs from the approved checkpoint dataset/state scope")


def hydrate(doc, repo):
    check_scope(doc)
    cfg = {**doc, "repo": str(repo), "spill_directory": str(LOCAL / "spill")}
    path = LOCAL / "config-validation.json"
    c.write_json(path, cfg)
    return c.load_config(path)


def signed(doc):
    return {**doc, "checkpoint_digest": c.digest(doc)}


def check_checkpoint(doc):
    from raw_sensor_compact.contracts import CONTRACT_DIGEST, CONTRACT_ID

    if (not isinstance(doc, dict) or doc.get("schema") != "catchup-checkpoint-v1"
            or doc.get("checkpoint_digest") != c.digest({k: v for k, v in doc.items() if k != "checkpoint_digest"})
            or doc.get("scope") not in (SCOPE, LEGACY_SCOPE) or doc.get("state") != "verified"
            or doc.get("contract_id") != CONTRACT_ID or doc.get("contract_digest") != CONTRACT_DIGEST):
        raise RuntimeError("Checkpoint identity/scope/contract is invalid; stop for review")
    c.hour_value(doc["cutoff_exclusive_utc"])
    if (type(doc.get("round_hours")) is not int or doc["round_hours"] < 0
            or type(doc.get("cumulative_hours")) is not int
            or doc["cumulative_hours"] < doc["round_hours"]):
        raise ValueError("Invalid checkpoint hour counts")
    if not c.re.fullmatch(r"[A-Za-z0-9._-]{3,100}", doc["attempt_id"]):
        raise ValueError("Invalid checkpoint attempt")
    for totals in (doc["round_totals"], doc["cumulative_totals"]):
        if set(totals) != set(verify.FIELDS) or any(type(v) is not int or v < 0 for v in totals.values()):
            raise ValueError("Invalid checkpoint counts")
        if totals["source_rows"] != totals["output_rows"]:
            raise ValueError("Checkpoint reported rows differ")
    return doc


def latest(client):
    pointer, etag = read(client, LATEST)
    if pointer is None:
        raise RuntimeError("No durable checkpoint anchor. For existing/deleted temporary-prefix state use relocate-state --workers-stopped (explicit deletion window for recovery). Use migrate only for an unanchored legacy workdir.")
    key = pointer.get("checkpoint_key", "")
    if not any(key.startswith(root + "/rounds/") for root in (ROOT, LEGACY_STATE + "/checkpoints-v1")) or not key.endswith("/complete.json"):
        raise ValueError("Invalid latest checkpoint path")
    doc, _ = read(client, key)
    check_checkpoint(doc)
    if pointer != pointer_for(doc):
        raise ValueError("Latest pointer does not match its checkpoint")
    return doc, etag


def pointer_for(doc):
    key = doc["scope"]["state_prefix"] + f"/checkpoints-v1/rounds/{doc['attempt_id']}/complete.json"
    return {"schema": "catchup-latest-v1", "checkpoint_key": key,
            "checkpoint_digest": doc["checkpoint_digest"], "attempt_id": doc["attempt_id"],
            "cutoff_exclusive_utc": doc["cutoff_exclusive_utc"]}


def round_key(attempt, suffix):
    if not c.re.fullmatch(r"[A-Za-z0-9._-]{3,100}", attempt):
        raise ValueError("Invalid round identifier")
    return f"{ROOT}/rounds/{attempt}/{suffix}"


def owned(client):
    active, etag = read(client, ACTIVE)
    if not active:
        raise RuntimeError("No active round. Next: prepare --latest-complete")
    if active.get("owner") != identity():
        raise RuntimeError(f"Another host owns round {active.get('attempt_id')}. Do not dispatch. Resume only after confirming its workers stopped.")
    return active, etag


def acquire(client, attempt, predecessor):
    active = {"schema": "catchup-active-v1", "attempt_id": attempt, "owner": identity(),
              "predecessor": predecessor, "created_utc": dt.datetime.now(c.UTC).isoformat()}
    try:
        write(client, ACTIVE, active)
    except Exception as exc:
        other, _ = read(client, ACTIVE)
        if other:
            raise RuntimeError(f"Another round is active: {other.get('attempt_id')}. Finish it or explicitly resume; no automatic takeover.") from exc
        raise
    return active


def guard(client, command):
    active, _ = owned(client)
    operation = {"attempt_id": active["attempt_id"], "owner": identity(),
                 "command": command, "token": c.uuid.uuid4().hex}
    try:
        write(client, OPERATION, operation)
    except Exception as exc:
        raise RuntimeError("Another command is running or was interrupted. Do not dispatch; use resume --workers-stopped only after confirming workers stopped.") from exc
    # Close takeover races before doing work.
    if owned(client)[0] != active:
        raise RuntimeError("Round ownership changed during command admission")
    return operation


def unguard(client, operation):
    current, etag = read(client, OPERATION)
    if current != operation:
        raise RuntimeError("Command ownership changed; preserve claim and stop")
    delete(client, OPERATION, etag)


def cache(client, active, repo):
    config, _ = read(client, round_key(active["attempt_id"], "config.json"))
    if not config:
        raise RuntimeError("Round preparation interrupted before config publication. Explicit release is required; no output may have been dispatched.")
    cfg = hydrate(config, repo)
    if cfg["attempt_id"] != active["attempt_id"]:
        raise ValueError("Active round config identity differs")
    c.compactor_contract(cfg)
    work = LOCAL / "rounds" / cfg["attempt_id"]
    c.verify_workdir(work, cfg)
    c.write_json(work / "config.json", cfg)
    for suffix in ("inventory.json", "final-verification.json"):
        key = (f"{STATE}/attempts/{cfg['attempt_id']}/inventory.json"
               if suffix == "inventory.json" else round_key(cfg["attempt_id"], suffix))
        doc, _ = read(client, key)
        if doc is not None:
            c.write_json(work / suffix, doc)
    return cfg, work


def validate_manifest(cfg, client, manifest):
    baseline = manifest["checkpoint_baseline"]
    if not any(baseline["checkpoint_key"].startswith(root + "/rounds/") for root in (ROOT, LEGACY_STATE + "/checkpoints-v1")):
        raise ValueError("Checkpoint reference outside canonical namespace")
    doc, _ = read(client, baseline["checkpoint_key"])
    check_checkpoint(doc)
    if baseline != pointer_for(doc):
        raise ValueError("Frozen immediate predecessor checkpoint differs")
    if manifest["cutoff_exclusive_utc"] != cfg["end_exclusive_utc"]:
        raise ValueError("Checkpoint round cutoff differs")
    if manifest["catalog"] != c.compactor_contract(cfg):
        raise ValueError("Checkpoint manifest source contract differs")
    start, end = c.hour_value(doc["cutoff_exclusive_utc"]), c.hour_value(cfg["end_exclusive_utc"])
    ids = []
    for task in manifest["tasks"]:
        tid = f"{task['date']}T{task['hour']:02d}"
        stamp = dt.datetime.strptime(tid, "%Y%m%dT%H").replace(tzinfo=c.UTC)
        if not start <= stamp < end or task["cutoff_exclusive_utc"] != cfg["end_exclusive_utc"]:
            raise ValueError("Task outside new checkpoint interval")
        expected_deadline = (stamp + dt.timedelta(hours=1, seconds=cfg.get("boundary_tolerance_seconds", 0))).isoformat().replace("+00:00", "Z")
        if cfg.get("boundary_tolerance_seconds") and task.get("source_admission_deadline_utc") != expected_deadline:
            raise ValueError("Frozen source admission deadline differs from approved tolerance")
        if not cfg.get("boundary_tolerance_seconds") and task.get("source_admission_deadline_utc"):
            raise ValueError("Source admission deadline requires frozen tolerance configuration")
        ids.append(tid)
    if ids != sorted(set(ids)):
        raise ValueError("Duplicate/unordered checkpoint tasks")


def inventory(cfg, client, work, predecessor):
    saved, _ = read(client, f"{STATE}/attempts/{cfg['attempt_id']}/inventory.json")
    if saved:
        return c.load_manifest(cfg, work, client)
    doc = c.inventory(cfg, client, start_exclusive_utc=predecessor["cutoff_exclusive_utc"])
    doc.update(config_fingerprint=c.inventory_fingerprint(cfg),
               effective_end_override=cfg["end_exclusive_utc"],
               checkpoint_baseline=pointer_for(predecessor))
    investigate_arrivals(cfg, client, doc)
    for task in doc["tasks"]:
        task["output_families"] = doc["catalog"]["families"]
    lister = c.bounded_destination_lister(client, cfg)
    audit = c.audit_destination_routes(client, cfg, doc["catalog"]["families"], doc["tasks"], lister,
                                      interval=(predecessor["cutoff_exclusive_utc"], cfg["end_exclusive_utc"]))
    c.inspect_destinations(client, cfg, doc["catalog"], doc, lister, audit["outputs"], {})
    doc["unknown_destination_routes"] = {k: v for k, v in audit.items() if k != "outputs"}
    if any(audit[k] for k in ("unpartitioned_objects", "unknown_families", "invalid_routes", "orphan_hours")):
        c.write_json(work / "inventory-blocked.json", doc)
        write(client, round_key(cfg["attempt_id"], f"diagnostics/inventory-{c.uuid.uuid4().hex}.json"), doc, immutable=True)
        raise RuntimeError("New interval contains unexpected existing output. Preserve it; inspect receipts before processing.")
    conflicts = [t for t in doc["tasks"] if t["state"].startswith("blocked")]
    if conflicts or doc.get("blocked") or doc.get("unknown_routes"):
        c.write_json(work / "inventory-blocked.json", doc)
        write(client, round_key(cfg["attempt_id"], f"diagnostics/inventory-{c.uuid.uuid4().hex}.json"), doc, immutable=True)
        reasons = [f"{tid}: {reason}" for tid, reason in sorted(doc.get("blocked", {}).items())[:3]]
        reasons += [f"{t['date']}T{t['hour']:02d}: {t['state_reason']}" for t in conflicts[:3]]
        details = "\n".join(arrival_summary(doc))
        raise RuntimeError("New interval blocked: " + "; ".join(reasons or ["unknown source routes"]) +
                           ("\n" + details if details else "") + "\nPreserve output; see S3 round diagnostics.")
    for task in doc["tasks"]:
        task.pop("_inventory_outputs", None)
    doc["catchup_tasks"] = [f"{t['date']}T{t['hour']:02d}" for t in doc["tasks"]]
    doc["inventory_digest"] = c.digest([{k: v for k, v in t.items() if k not in {"state", "state_reason"}} for t in doc["tasks"]])
    doc["manifest_digest"] = c.digest(doc)
    write(client, f"{STATE}/attempts/{cfg['attempt_id']}/inventory.json", doc, immutable=True)
    c.write_json(work / "inventory.json", doc)
    return doc


def filetime(value):
    try:
        return dt.datetime(1601, 1, 1, tzinfo=c.UTC) + dt.timedelta(microseconds=int(value) // 10)
    except (ValueError, TypeError, OverflowError):
        return None


def investigate_arrivals(cfg, client, doc):
    """Only exceptional arrivals trigger bounded read-only HEAD/version probes."""
    arrivals = doc.get("boundary_arrivals", [])
    ordered = sorted(arrivals, key=lambda r: (r["accepted"], -r["delay_seconds"], r["key"]))
    findings = []
    for row in ordered[:5]:
        finding = {**row, "interpretation": "timing alone does not establish sensor failure"}
        try:
            head = client.head_object(Bucket=cfg["bucket"], Key=row["key"])
            metadata = {k.lower(): v for k, v in head.get("Metadata", {}).items()}
            attempted = filetime(metadata.get("timestamp"))
            generated = filetime(row["key"].rsplit("+", 1)[-1].removesuffix(".parquet"))
            finding["upload_timestamp_utc"] = attempted.isoformat() if attempted else None
            finding["filename_timestamp_utc"] = generated.isoformat() if generated else None
            modified = c.hourless_datetime(row["last_modified"])
            if attempted:
                finding["seconds_after_upload_timestamp"] = (modified - attempted).total_seconds()
                if attempted <= c.hourless_datetime(row["hour_end"]) < modified:
                    finding["interpretation"] = "upload metadata predates boundary; consistent with a PUT crossing the hour boundary (not proof)"
                elif attempted > c.hourless_datetime(row["hour_end"]):
                    finding["interpretation"] = "upload timestamp is after partition close; inspect retry/binding or clock behavior"
            if head.get("LastModified") and head["LastModified"].isoformat() != modified.isoformat():
                finding["interpretation"] = "object changed between listing and HEAD; source identity recheck must stop if changed"
            try:
                versions = client.list_object_versions(Bucket=cfg["bucket"], Prefix=row["key"], MaxKeys=10)
                exact = [v for v in versions.get("Versions", []) if v["Key"] == row["key"]]
                finding["observed_versions"] = len(exact)
                finding["version_listing_truncated"] = versions.get("IsTruncated", False)
                finding["delete_markers"] = sum(v["Key"] == row["key"] for v in versions.get("DeleteMarkers", []))
            except Exception as exc:
                finding["version_lookup_error"] = c.safe_text(exc)
        except Exception as exc:
            finding["metadata_lookup_error"] = c.safe_text(exc)
        findings.append(finding)
    doc["arrival_investigation"] = {"total": len(arrivals), "accepted": sum(r["accepted"] for r in arrivals),
                                  "investigated": findings, "probe_limit": 5}


def arrival_summary(doc):
    investigation = doc.get("arrival_investigation", {})
    if not investigation.get("total"):
        return []
    lines = [f"Boundary uploads: {investigation['total']} objects; {investigation['accepted']} within 5s; up to 5 investigated."]
    for row in investigation["investigated"][:3]:
        probe_notes = []
        if row.get("metadata_lookup_error"):
            probe_notes.append("metadata lookup failed")
        if row.get("version_lookup_error"):
            probe_notes.append("version lookup failed")
        if row.get("version_listing_truncated"):
            probe_notes.append("version listing truncated")
        lines.append(f"{row['task_id']} {row['family']}: +{row['delay_seconds']:g}s, "
                     f"{'accepted' if row['accepted'] else 'BLOCKED'}; S3={row['last_modified']}; "
                     f"upload={row.get('upload_timestamp_utc') or 'unavailable'}; "
                     f"versions={row.get('observed_versions', 'unavailable')}; {row['interpretation']}" +
                     ("; " + "; ".join(probe_notes) if probe_notes else ""))
    return lines


def checkpoint(cfg, report, predecessor, *, migration=False):
    from raw_sensor_compact.contracts import CONTRACT_DIGEST, CONTRACT_ID

    totals = report["totals"]
    return signed({"schema": "catchup-checkpoint-v1", "scope": SCOPE, "state": "verified",
        "attempt_id": cfg["attempt_id"], "cutoff_exclusive_utc": cfg["end_exclusive_utc"],
        "start_exclusive_utc": predecessor["cutoff_exclusive_utc"] if predecessor else None,
        "predecessor": pointer_for(predecessor) if predecessor else None,
        "contract_id": CONTRACT_ID, "contract_digest": CONTRACT_DIGEST,
        "implementation_commit": cfg["expected_commit"], "migration_anchor": migration,
        "config_digest": c.digest(portable(cfg)),
        "round_totals": totals, "cumulative_totals": {
            f: totals[f] + (predecessor["cumulative_totals"][f] if predecessor else 0) for f in verify.FIELDS},
        "round_hours": report["task_count"],
        "cumulative_hours": report["task_count"] + (predecessor["cumulative_hours"] if predecessor else 0),
        "manifest_digest": report["manifest_digest"], "verification_digest": c.digest(report)})


def publish(client, cfg, report, predecessor, expected_etag, *, migration=False):
    if not report["verified"] or report["errors"]:
        raise RuntimeError("Cannot publish an unverified round")
    if (report["attempt_id"] != cfg["attempt_id"]
            or report["cutoff_exclusive_utc"] != cfg["end_exclusive_utc"]
            or report["verified_tasks"] != report["task_count"]):
        raise ValueError("Verification report does not certify the configured round")
    doc = checkpoint(cfg, report, predecessor, migration=migration)
    check_checkpoint(doc)
    write(client, round_key(cfg["attempt_id"], "final-verification.json"), report, immutable=True)
    write(client, round_key(cfg["attempt_id"], "complete.json"), doc, immutable=True)
    record_summary(client, cfg["attempt_id"], "complete",
                   f"GO complete: cutoff={doc['cutoff_exclusive_utc']} new_hours={doc['round_hours']} cumulative_hours={doc['cumulative_hours']}")
    pointer, _ = read(client, LATEST)
    if pointer != pointer_for(doc):
        if predecessor is not None and pointer != pointer_for(predecessor):
            raise RuntimeError("Latest checkpoint changed; do not regress history")
        write(client, LATEST, pointer_for(doc), etag=expected_etag)
    latest(client)  # Confirm readback before releasing the claim.
    return doc


def summary(doc, command):
    pending = [t for t in doc["tasks"] if t.get("state") == "pending"]
    return (f"GO {command}: round={doc['attempt_id']} interval=[{doc['checkpoint_baseline']['cutoff_exclusive_utc']},{doc['cutoff_exclusive_utc']})\n"
            f"new_hours={len(doc['tasks'])} pending={len(pending)} pending_files={sum(t['source_files'] for t in pending)}; historical output not rescanned\n"
            "Next: run; separate manual gate. S3 holds canonical state." +
            ("\n" + "\n".join(arrival_summary(doc)) if arrival_summary(doc) else ""))


def round_cutoff(previous, explicit=None, *, now=None):
    """Half-open new interval ends at the current UTC hour boundary by default."""
    now = now or dt.datetime.now(c.UTC)
    boundary = now.astimezone(c.UTC).replace(minute=0, second=0, microsecond=0)
    cutoff = explicit or boundary.strftime("%Y-%m-%dT%H:00:00Z")
    if c.hour_value(cutoff) > boundary:
        raise ValueError("Cutoff must not include the current open UTC hour")
    if c.hour_value(cutoff) <= c.hour_value(previous):
        raise ValueError(f"Already caught up through {previous}; no newly closed UTC hours")
    return cutoff


def progress(client, *, hours=24, now=None):
    """Advisory bounded receipt view: no raw/output LIST, locks, or state writes."""
    if not 1 <= hours <= 96:
        raise ValueError("Receipt window must be between 1 and 96 hours")
    now = now or dt.datetime.now(c.UTC)
    end = now.astimezone(c.UTC).replace(minute=0, second=0, microsecond=0)
    checkpoint_doc, _ = latest(client)
    cutoff = c.hour_value(checkpoint_doc["cutoff_exclusive_utc"])
    active, _ = read(client, ACTIVE)
    operation, _ = read(client, OPERATION)
    manifest = None
    config = None
    if active:
        attempt = active["attempt_id"]
        config, _ = read(client, round_key(attempt, "config.json"))
        manifest, _ = read(client, f"{STATE}/attempts/{attempt}/inventory.json")

    def receipt_hour(stamp):
        tid = stamp.strftime("%Y%m%dT%H")
        try:
            receipt, _ = read(client, c.receipt_key({"state_prefix": STATE},
                                                  {"date": stamp.strftime("%Y%m%d"), "hour": stamp.hour}))
            if receipt is None:
                state = "missing"
            elif (receipt.get("schema") != "catchup-success-v1" or receipt.get("task_id") != tid
                  or receipt.get("contract_digest") != checkpoint_doc["contract_digest"]
                  or not receipt.get("results")
                  or any(r.get("stage") != "complete" or r.get("status") not in {"merged", "empty"}
                         for r in receipt["results"].values())
                  or receipt.get("outputs_digest") != c.digest(receipt.get("outputs"))):
                state = "invalid"
            else:
                state = "recorded"
            return {"hour": stamp.isoformat().replace("+00:00", "Z"), "task_id": tid,
                    "state": state, "checkpointed": stamp + dt.timedelta(hours=1) <= cutoff,
                    "attempt_id": receipt.get("attempt_id") if receipt else None}
        except Exception as exc:
            return {"hour": stamp.isoformat().replace("+00:00", "Z"), "task_id": tid,
                    "state": "lookup_error", "checkpointed": stamp + dt.timedelta(hours=1) <= cutoff,
                    "error": c.safe_text(exc)}

    stamps = [end - dt.timedelta(hours=n) for n in range(hours, 0, -1)]
    with ThreadPoolExecutor(max_workers=8) as pool:
        rows = list(pool.map(receipt_hour, stamps))
    active_rows = []
    outside = False
    if manifest:
        ids = {f"{t['date']}T{t['hour']:02d}" for t in manifest["tasks"]}
        active_rows = [r for r in rows if r["task_id"] in ids]
        outside = len(active_rows) != len(ids)
    if operation:
        step = f"command {operation.get('command', 'unknown')} is active or interrupted"
        next_action = "Wait if it is running. If interrupted, confirm workers stopped before resume --workers-stopped."
    elif active and not manifest:
        step = "preparation incomplete or blocked; no frozen inventory"
        next_action = "inventory (same pinned source); if blocked, review its reason before any run."
    elif active and outside:
        step = "round prepared; receipt window does not cover every task"
        next_action = "progress --hours 96, or status for a full active-round output check."
    elif active and any(r["state"] in {"invalid", "lookup_error"} for r in active_rows):
        step = "active round needs review"
        next_action = "status; do not dispatch based on this receipt-only view."
    elif active and all(r["state"] == "recorded" for r in active_rows):
        step = "all active-round receipts recorded; checkpoint publication pending"
        next_action = "verify (checks output and publishes completion)."
    elif active:
        step = "round prepared; some receipts not yet recorded"
        next_action = "status; if ready-to-run, run. Missing receipts alone do not prove output is absent."
    elif cutoff < end:
        step = "no active round; newly closed hours available"
        next_action = "prepare"
    else:
        step = "caught up; no active round"
        next_action = "Nothing now. Use prepare after another UTC hour closes."
    result = {"schema": "catchup-progress-v1", "checkpoint_cutoff": checkpoint_doc["cutoff_exclusive_utc"],
              "verified_hours": checkpoint_doc["cumulative_hours"], "active_attempt": active.get("attempt_id") if active else None,
              "active_cutoff": config.get("end_exclusive_utc") if config else None,
              "step": step, "next_action": next_action, "hours": rows,
              "assurance": "Advisory receipt metadata only; no output/source validation or completion publication"}
    lines = [f"WHERE: {step}",
             f"Verified through {result['checkpoint_cutoff']} (exclusive); {result['verified_hours']} hours.",
             f"Active round: {result['active_attempt'] or 'none'}" +
             (f"; target={result['active_cutoff']}" if result["active_cutoff"] else ""),
             "UTC hour    012345678901234567890123"]
    days = {}
    for row in rows:
        stamp = c.hour_value(row["hour"])
        bar = days.setdefault(stamp.strftime("%Y-%m-%d"), [" "] * 24)
        bar[stamp.hour] = {"recorded": "#" if row["checkpointed"] else "R",
                           "missing": ".", "invalid": "!", "lookup_error": "?"}[row["state"]]
    lines += [f"{day}  {''.join(bar)}" for day, bar in sorted(days.items())]
    lines += ["# receipt + checkpoint; R receipt, not checkpointed; . missing; ! invalid; ? lookup failed",
              f"Receipt window: recorded={sum(r['state'] == 'recorded' for r in rows)}/{len(rows)} "
              f"missing={sum(r['state'] == 'missing' for r in rows)} "
              f"issues={sum(r['state'] in {'invalid', 'lookup_error'} for r in rows)}",
              f"NEXT: {next_action}", "Receipt-only advisory; use status/verify for output checks."]
    return result, "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true")
    commands = parser.add_subparsers(dest="command", required=True)
    prep = commands.add_parser("prepare", help="discover latest checkpoint, claim round and inventory new hours")
    cut = prep.add_mutually_exclusive_group()
    cut.add_argument("--latest-complete", action="store_true")
    cut.add_argument("--cutoff")
    run = commands.add_parser("run", help="one manual batch, up to 24 new hours")
    run.add_argument("--max-hours", type=int, default=24)
    commands.add_parser("inventory", help="inspect/retry preparation of the active interval")
    commands.add_parser("status", help="read-only active-round output census")
    commands.add_parser("verify", help="verify new hours, publish checkpoint, release claim")
    migrate = commands.add_parser("migrate", help="one-time verified legacy anchor; only after old run finishes")
    migrate.add_argument("--from-workdir", type=Path, required=True)
    migrate.add_argument("--workers-stopped", action="store_true", required=True)
    for name in ("resume", "release"):
        recover = commands.add_parser(name, help="explicit recovery; never automatic expiry")
        recover.add_argument("--workers-stopped", action="store_true", required=True)
    relocate = commands.add_parser("relocate-state", help="explicit one-time durable relocation/recovery; no telemetry changes")
    relocate.add_argument("--workers-stopped", action="store_true", required=True)
    relocate.add_argument("--deleted-after", help="inclusive UTC deletion-window start")
    relocate.add_argument("--deleted-before", help="exclusive UTC deletion-window end")
    commands.add_parser("history", help="latest completed checkpoint; no historical scan")
    quick = commands.add_parser("progress", help="fast whereabouts and hourly receipt bar; no raw/output scans")
    quick.add_argument("--hours", type=int, default=24, help="recent closed UTC hours, 1-96 (default 24)")
    audit = commands.add_parser("audit", help="explicit historical checkpoint/receipt/output audit; never admission for a new round")
    audit.add_argument("--max-rounds", type=int, default=64)
    args = parser.parse_args(argv)
    operation = None
    client = None
    try:
        from .cli import checkout

        if args.command == "progress":
            c.prepare_process_env({"region": "us-east-1"})
            _, client, _ = c.s3_client({"region": "us-east-1"})
            client = StateClient(client)
            result, text = progress(client, hours=args.hours)
            print(json.dumps(result, indent=2) if args.json else text)
            return 0
        repo, contract = checkout()
        c.prepare_process_env({"region": "us-east-1"})
        _, client, _ = c.s3_client({"region": "us-east-1"})
        if args.command == "relocate-state":
            result = relocate_state(client, deleted_after=args.deleted_after, deleted_before=args.deleted_before)
            print(f"GO relocate-state: copied={result['copied']} unchanged={result['unchanged']} cutoff={result['cutoff']}; durable state={STATE}. Next: progress, then prepare. No claims or telemetry restored.")
            return 0
        client = StateClient(client)
        if args.command == "status" and read(client, ACTIVE)[0] is None:
            doc, _ = latest(client)
            print(f"GO status: no active round; latest verified cutoff={doc['cutoff_exclusive_utc']}. Next: prepare --latest-complete.")
            return 0
        if args.command == "history":
            doc, _ = latest(client)
            print(json.dumps(doc, indent=2) if args.json else
                  f"GO history: latest={doc['attempt_id']} cutoff={doc['cutoff_exclusive_utc']} verified_hours={doc['cumulative_hours']}")
            return 0
        if args.command == "audit":
            if args.max_rounds < 1:
                raise ValueError("max-rounds must be positive")
            doc, _ = latest(client)
            seen = set()
            for _ in range(args.max_rounds):
                check_checkpoint(doc)
                if doc["attempt_id"] in seen:
                    raise ValueError("Historical checkpoint cycle")
                seen.add(doc["attempt_id"])
                config, _ = read(client, round_key(doc["attempt_id"], "config.json"))
                if c.digest(config) != doc["config_digest"]:
                    raise ValueError("Historical config digest differs")
                cfg = hydrate(config, repo)
                manifest, _ = read(client, f"{STATE}/attempts/{doc['attempt_id']}/inventory.json")
                report = verify.verify(
                    cfg, LOCAL, client, manifest=manifest, baseline_check=False,
                    destination_interval=(cfg["first_date"] + "T00:00:00Z", cfg["end_exclusive_utc"])
                    if doc["migration_anchor"] else None,
                )
                if not report["verified"]:
                    raise RuntimeError(f"Historical audit failed at {doc['attempt_id']}: {report['errors'][0]['error']}")
                if not doc["predecessor"]:
                    print(f"GO audit: {len(seen)} checkpoints and their output/receipts checked; no state changed.")
                    return 0
                binding = doc["predecessor"]
                doc, _ = read(client, binding["checkpoint_key"])
                check_checkpoint(doc)
                if pointer_for(doc) != binding:
                    raise ValueError("Historical predecessor binding differs")
            raise RuntimeError("Historical audit reached max-rounds; increase the explicit bound to audit further")
        if args.command in {"resume", "release"}:
            active, etag = read(client, ACTIVE)
            if not active:
                op, op_etag = read(client, OPERATION)
                if args.command == "release" and op:
                    delete(client, OPERATION, op_etag)
                    print("GO release: removed interrupted command guard; no active round or output deleted.")
                    return 0
                raise RuntimeError("No active claim to recover")
            # Human must have stopped ALL old launcher/worker processes first.
            op, op_etag = read(client, OPERATION)
            recovery = {"command": args.command, "token": c.uuid.uuid4().hex}
            # Fence new command admission while changing/removing the active claim.
            write(client, OPERATION, recovery, etag=op_etag)
            if args.command == "release":
                delete(client, ACTIVE, etag)
                print("GO release: claim removed; output/evidence retained. Next prepare will not overwrite partial output.")
            else:
                write(client, ACTIVE, {**active, "owner": identity()}, etag=etag)
                print(f"GO resume: adopted {active['attempt_id']}; next: status (or inventory if preparation was interrupted).")
            unguard(client, recovery)
            return 0
        if args.command == "migrate":
            pointer, _ = read(client, LATEST)
            if pointer:
                raise RuntimeError("Migration already anchored. Use prepare --latest-complete")
            work = args.from_workdir.expanduser().resolve()
            cfg = c.load_config(work / "config.json")
            check_scope(cfg)
            report = json.loads((work / "final-verification.json").read_text())
            if not report.get("verified") or report.get("errors"):
                raise RuntimeError("Old round is not finally verified. Finish old verify before migration")
            acquire(client, cfg["attempt_id"], None)
            operation = guard(client, "migrate")
            fresh = verify.verify(cfg, work, client)
            for field in ("attempt_id", "manifest_digest", "inventory_digest", "cutoff_exclusive_utc", "tasks", "totals", "verified"):
                if fresh.get(field) != report.get(field):
                    raise RuntimeError(f"Migration saved/fresh evidence differs: {field}; finish the old round first")
            write(client, round_key(cfg["attempt_id"], "config.json"), portable(cfg), immutable=True)
            doc = publish(client, cfg, report, None, None, migration=True)
        else:
            if args.command == "prepare":
                predecessor, previous_etag = latest(client)
                now = dt.datetime.now(c.UTC)
                cutoff = round_cutoff(predecessor["cutoff_exclusive_utc"], args.cutoff, now=now)
                previous_config, _ = read(client, round_key(predecessor["attempt_id"], "config.json"))
                if not previous_config:
                    raise RuntimeError("Previous checkpoint config is missing; stop for review")
                if c.digest(previous_config) != predecessor["config_digest"]:
                    raise ValueError("Previous config differs from checkpoint")
                attempt = f"cp-{now:%Y%m%dT%H%M%SZ}-{c.uuid.uuid4().hex[:8]}"
                config = {**previous_config, "attempt_id": attempt, "end_exclusive_utc": cutoff,
                          "state_prefix": STATE,
                          "boundary_tolerance_seconds": 5,
                          "expected_commit": contract["commit"], "expected_branch": contract["branch"],
                          "results_prefix": f"{TEMP}/results/{attempt}"}
                cfg = hydrate(config, repo)
                acquire(client, attempt, {"pointer": pointer_for(predecessor), "etag": previous_etag})
                operation = guard(client, "prepare")
                # Check latest didn't change between discovery and claim acquisition.
                if latest(client)[0] != predecessor:
                    raise RuntimeError("Latest checkpoint changed during preparation; stop and release this unstarted round")
                write(client, round_key(attempt, "config.json"), portable(cfg), immutable=True)
            else:
                operation = guard(client, args.command)
            active, _ = owned(client)
            cfg, work = cache(client, active, repo)
            binding = active["predecessor"]
            predecessor, _ = read(client, binding["pointer"]["checkpoint_key"])
            check_checkpoint(predecessor)
            if pointer_for(predecessor) != binding["pointer"]:
                raise ValueError("Active predecessor checkpoint binding differs")
            if args.command in {"prepare", "inventory"}:
                doc = inventory(cfg, client, work, predecessor)
                record_summary(client, cfg["attempt_id"], args.command, summary(doc, args.command))
                print(json.dumps(doc, indent=2) if args.json else summary(doc, args.command))
                return 0
            manifest = c.load_manifest(cfg, work, client)
            if args.command == "run":
                c.STOP_REQUESTED.clear()
                for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
                    signal.signal(sig, c.signal_handler)
                result = c.run_tasks(cfg, client, None, manifest, work, "catchup", 4, args.max_hours)
                write(client, round_key(cfg["attempt_id"], f"summaries/{c.uuid.uuid4().hex}.json"), result, immutable=True)
                label = "NO GO" if result["failed"] else "INCOMPLETE" if result["remaining"] else "GO"
                print(json.dumps(result, indent=2) if args.json else
                      f"{label} run: completed={len(result['completed'])} remaining={len(result['remaining'])} failed={len(result['failed'])}\nNext: status; verify when all new hours are complete.")
                return 0 if label == "GO" else 2
            saved, _ = read(client, round_key(cfg["attempt_id"], "final-verification.json"))
            report = saved if saved and args.command == "verify" else verify.verify(cfg, work, client, allow_pending=args.command == "status")
            if saved and args.command == "verify":
                if (saved.get("manifest_digest") != manifest["manifest_digest"]
                        or saved.get("inventory_digest") != manifest["inventory_digest"]
                        or saved.get("task_count") != len(manifest["tasks"])):
                    raise ValueError("Saved verification is not bound to the active inventory")
            if not report["verified"]:
                pending = report.get("pending_tasks", [])
                label = "GO" if args.command == "status" and report.get("ready_to_run") else "NO GO"
                write(client, round_key(cfg["attempt_id"], f"diagnostics/{c.uuid.uuid4().hex}.json"), report, immutable=True)
                reason = c.safe_text(report["errors"][0]["error"]) if report["errors"] else "none"
                print(f"{label} {args.command}: verified={report.get('verified_tasks', 0)} pending={len(pending)} pending_files={sum(t['source_files'] for t in pending)} errors={len(report['errors'])}\nfirst_error={reason}\nNext: {'run' if label == 'GO' else 'stop; inspect S3 round diagnostics; no deletion authorized'}")
                return 0 if label == "GO" else 2
            if args.command == "status":
                print(f"GO status: new_hours={report['task_count']} complete. Next: verify to publish checkpoint.")
                return 0
            doc = publish(client, cfg, report, predecessor, binding["etag"])
        active, etag = owned(client)
        delete(client, ACTIVE, etag)
        unguard(client, operation)
        operation = None
        print(f"GO {args.command}: checkpoint published cutoff={doc['cutoff_exclusive_utc']} cumulative_hours={doc['cumulative_hours']}; claim released.")
        return 0
    except Exception as exc:
        print(f"NO GO {args.command}: {c.safe_text(exc)}\nAny existing active claim is retained; no automatic takeover or deletion.", file=sys.stderr)
        return 2
    finally:
        if operation is not None:
            # Normal command return/error releases dispatch guard, not round claim.
            # Process termination/crash leaves the guard for explicit recovery.
            try:
                unguard(client, operation)
            except Exception:
                pass
