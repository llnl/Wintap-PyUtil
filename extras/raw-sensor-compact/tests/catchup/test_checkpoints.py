import copy
import datetime as dt
import hashlib
import io
import json
from unittest import mock

import pytest

from raw_sensor_compact.catchup import checkpoints as p
from raw_sensor_compact.catchup import core as c
from raw_sensor_compact.catchup import verify

from .helpers import FakeS3, config, source_key


@pytest.mark.parametrize("minute", [0, 1, 4, 5, 59])
def test_default_cutoff_is_current_hour_boundary_without_quiet_buffer(minute):
    now = dt.datetime(2026, 12, 10, 17, minute, tzinfo=c.UTC)
    assert p.round_cutoff("2026-12-10T15:00:00Z", now=now) == "2026-12-10T17:00:00Z"


def test_cutoff_rollover_and_empty_or_open_interval():
    now = dt.datetime(2026, 12, 11, 0, 1, tzinfo=c.UTC)
    assert p.round_cutoff("2026-12-10T23:00:00Z", now=now) == "2026-12-11T00:00:00Z"
    with pytest.raises(ValueError, match="Already caught up"):
        p.round_cutoff("2026-12-11T00:00:00Z", now=now)
    with pytest.raises(ValueError, match="current open"):
        p.round_cutoff("2026-12-10T23:00:00Z", "2026-12-11T01:00:00Z", now=now)


class ConditionalS3(FakeS3):
    def __init__(self):
        super().__init__()
        self.list_calls = []
        self.gets = []

    def get_object(self, **kw):
        self.gets.append(kw["Key"])
        response = super().get_object(**kw)
        body = response["Body"].read()
        return {"Body": io.BytesIO(body), "ETag": '"' + hashlib.sha256(body).hexdigest() + '"'}

    def put_object(self, **kw):
        if kw.get("IfMatch"):
            assert self.get_object(Bucket=kw["Bucket"], Key=kw["Key"])["ETag"] == kw["IfMatch"], "precondition failed"
        return super().put_object(**kw)

    def delete_object(self, **kw):
        assert self.get_object(Bucket=kw["Bucket"], Key=kw["Key"])["ETag"] == kw["IfMatch"], "precondition failed"
        del self.objects[kw["Key"]]


def contract():
    from raw_sensor_compact.contracts import CONTRACT_DIGEST, CONTRACT_ID, FAMILIES

    return {"commit": "a" * 40, "branch": c.PINNED_BRANCH, "contract_id": CONTRACT_ID,
            "contract_digest": CONTRACT_DIGEST, "families": sorted(FAMILIES)}


def report(cfg, hours=1):
    return {"verified": True, "errors": [], "attempt_id": cfg["attempt_id"],
            "cutoff_exclusive_utc": cfg["end_exclusive_utc"], "verified_tasks": hours,
            "task_count": hours, "manifest_digest": "synthetic", "inventory_digest": "synthetic",
            "totals": dict(zip(verify.FIELDS, (2, 20, 1, 10, 3, 3), strict=True))}


def anchor(s3):
    cfg = config()
    cfg.update(bucket=p.BUCKET, state_prefix=p.STATE, attempt_id="cp-anchor", expected_commit="a" * 40, end_exclusive_utc="2026-12-09T15:00:00Z")
    doc = p.publish(s3, cfg, report(cfg, 332), None, None, migration=True)
    p.write(s3, p.round_key(cfg["attempt_id"], "config.json"), p.portable(cfg), immutable=True)
    return cfg, doc


def test_pointer_is_constant_size_and_checks_scope_digest():
    s3 = ConditionalS3()
    cfg, doc = anchor(s3)
    s3.gets.clear()
    assert p.latest(s3)[0] == doc
    assert s3.gets == [p.LATEST, p.round_key(cfg["attempt_id"], "complete.json")]
    bad = copy.deepcopy(doc)
    bad["cumulative_totals"]["source_rows"] += 1
    with pytest.raises(RuntimeError, match="identity"):
        p.check_checkpoint(bad)
    bad = p.signed({k: v for k, v in doc.items() if k != "checkpoint_digest"} | {"scope": {}})
    with pytest.raises(RuntimeError, match="scope"):
        p.check_checkpoint(bad)


def test_two_hosts_and_two_commands_fail_before_dispatch():
    s3 = ConditionalS3()
    with mock.patch.object(p, "identity", return_value="owner-a"):
        p.acquire(s3, "cp-round", None)
        op = p.guard(s3, "run")
        with pytest.raises(RuntimeError, match="Another command"):
            p.guard(s3, "run")
        with mock.patch.object(p, "identity", return_value="owner-b"):
            with pytest.raises(RuntimeError, match="Another host"):
                p.guard(s3, "run")
            with pytest.raises(RuntimeError, match="Another round"):
                p.acquire(s3, "cp-other", None)
        p.unguard(s3, op)
        assert p.owned(s3)[0]["attempt_id"] == "cp-round"


def test_conditional_updates_do_not_regress_and_publication_retry_is_idempotent():
    s3 = ConditionalS3()
    cfg, previous = anchor(s3)
    _, etag = p.latest(s3)
    cfg = {**cfg, "attempt_id": "cp-one", "end_exclusive_utc": "2026-12-09T16:00:00Z"}
    result = report(cfg)
    doc = p.publish(s3, cfg, result, previous, etag)
    assert p.publish(s3, cfg, result, previous, etag) == doc
    assert doc["cumulative_hours"] == 333
    with pytest.raises(RuntimeError, match="Latest checkpoint changed"):
        p.publish(s3, {**cfg, "attempt_id": "cp-stale"},
                  {**result, "attempt_id": "cp-stale"}, previous, etag)
    with pytest.raises(RuntimeError, match="conflicting immutable"):
        p.write(s3, p.round_key(cfg["attempt_id"], "complete.json"), {}, immutable=True)


def complete(s3, cfg, doc):
    for task in doc["tasks"]:
        outputs = {f: [] for f in doc["catalog"]["families"]}
        records = []
        for family, source in task["families"].items():
            key = c.task_output_prefix(task, family) + "synthetic.parquet"
            s3.seed(key, size=10)
            item = s3.objects[key]
            outputs[family] = [{"key": key, "size": 10, "etag": item["ETag"],
                "last_modified": item["LastModified"].isoformat().replace("+00:00", "Z")}]
            records.append({"family": family, "dayPK": task["date"], "hourPK": f"{task['hour']:02d}",
                "status": "merged", "stage": "complete", "credential_source": "profile:default",
                "contract_id": doc["catalog"]["contract_id"], "contract_digest": doc["catalog"]["contract_digest"],
                "source_files": source["files"], "source_bytes": source["bytes"],
                "output_files": 1, "output_bytes": 10, "source_rows": 3, "output_rows": 3})
        c.write_receipt(s3, cfg, doc["catalog"], task, records, outputs, "synthetic")


def test_two_rounds_only_new_source_output_and_no_chain_walk(tmp_path):
    s3 = ConditionalS3()
    cfg, previous = anchor(s3)
    # Many old destination paths: must not visit their hour prefixes.
    for day in range(1, 9):
        s3.seed(f"{cfg['destination_root']}/raw_process/dayPK=202612{day:02d}/hourPK=00/old.parquet")
    with mock.patch.object(c, "compactor_contract", return_value=contract()):
        for hour in (15, 16):
            _, etag = p.latest(s3)
            cfg = {**cfg, "attempt_id": f"cp-round-{hour}", "end_exclusive_utc": f"2026-12-09T{hour+1:02d}:00:00Z"}
            s3.seed(source_key("20261209", hour=hour), size=10,
                    modified=dt.datetime(2026, 12, 9, hour, tzinfo=c.UTC))
            s3.list_calls.clear()
            work = tmp_path / str(hour)
            doc = p.inventory(cfg, s3, work, previous)
            assert len(doc["tasks"]) == 1
            complete(s3, cfg, doc)
            census = verify.verify(cfg, work, s3)
            assert census["verified"], census["errors"]
            previous = p.publish(s3, cfg, census, previous, etag)
            listed = [x["Prefix"] for x in s3.list_calls]
            assert not any("dayPK=20261201" in x for x in listed)
            assert not any(f"hourPK={h:02d}/" in x for x in listed for h in range(hour))
            assert not any("checkpoints-v1/rounds/cp-anchor" in x for x in listed)
    assert previous["cumulative_hours"] == 334


def test_new_interval_partial_output_is_blocked_and_retained(tmp_path):
    s3 = ConditionalS3()
    cfg, previous = anchor(s3)
    cfg.update(attempt_id="cp-partial", end_exclusive_utc="2026-12-09T16:00:00Z")
    s3.seed(source_key("20261209", hour=15), size=10,
            modified=dt.datetime(2026, 12, 9, 15, tzinfo=c.UTC))
    key = f"{cfg['destination_root']}/raw_process/dayPK=20261209/hourPK=15/partial.parquet"
    s3.seed(key)
    with mock.patch.object(c, "compactor_contract", return_value=contract()):
        with pytest.raises(RuntimeError, match="blocked"):
            p.inventory(cfg, s3, tmp_path, previous)
    assert key in s3.objects
    assert (tmp_path / "inventory-blocked.json").exists()


def test_cache_rebuild_is_portable_and_does_not_need_previous_local_directory(tmp_path):
    s3 = ConditionalS3()
    cfg, previous = anchor(s3)
    cfg.update(attempt_id="cp-cache", end_exclusive_utc="2026-12-09T16:00:00Z")
    cfg["repo"] = "/synthetic/old-machine"
    p.write(s3, p.round_key(cfg["attempt_id"], "config.json"), p.portable(cfg), immutable=True)
    active = {"attempt_id": cfg["attempt_id"]}
    with mock.patch.object(p, "LOCAL", tmp_path), mock.patch.object(c, "compactor_contract", return_value=contract()):
        rebuilt, work = p.cache(s3, active, config()["repo"])
    assert c.inventory_fingerprint(rebuilt) == c.inventory_fingerprint(cfg)
    assert work.is_dir()
    assert rebuilt["repo"] != cfg["repo"]


def test_recovery_requires_explicit_stopped_workers_flag():
    with pytest.raises(SystemExit):
        p.main(["resume"])
    with pytest.raises(SystemExit):
        p.main(["release"])


def test_publication_crash_before_latest_is_resumable():
    s3 = ConditionalS3()
    cfg, previous = anchor(s3)
    _, etag = p.latest(s3)
    cfg.update(attempt_id="cp-crash", end_exclusive_utc="2026-12-09T16:00:00Z")
    original = s3.put_object

    def fail_pointer(**kwargs):
        if kwargs["Key"] == p.LATEST:
            raise OSError("simulated publication interruption")
        return original(**kwargs)

    with mock.patch.object(s3, "put_object", side_effect=fail_pointer):
        with pytest.raises(OSError):
            p.publish(s3, cfg, report(cfg), previous, etag)
    assert p.latest(s3)[0] == previous
    assert p.read(s3, p.round_key(cfg["attempt_id"], "complete.json"))[0]
    finished = p.publish(s3, cfg, report(cfg), previous, etag)
    assert p.latest(s3)[0] == finished


def test_explicit_resume_adopts_round_and_clears_crashed_guard(tmp_path, capsys):
    s3 = ConditionalS3()
    with mock.patch.object(p, "identity", return_value="old-owner"):
        p.acquire(s3, "cp-interrupted", None)
        p.guard(s3, "run")
    with (
        mock.patch("raw_sensor_compact.catchup.cli.checkout", return_value=(tmp_path, contract())),
        mock.patch.object(c, "prepare_process_env"),
        mock.patch.object(c, "s3_client", return_value=(None, s3, None)),
        mock.patch.object(p, "identity", return_value="new-owner"),
    ):
        assert p.main(["resume", "--workers-stopped"]) == 0
        assert p.owned(s3)[0]["owner"] == "new-owner"
    assert p.read(s3, p.OPERATION)[0] is None
    assert "adopted" in capsys.readouterr().out


def test_default_cli_complete_round_no_work_or_previous(tmp_path, capsys):
    s3 = ConditionalS3()
    cfg, previous = anchor(s3)
    s3.seed(source_key("20261209", hour=15), size=10,
            modified=dt.datetime(2026, 12, 9, 15, tzinfo=c.UTC))
    with (
        mock.patch("raw_sensor_compact.catchup.cli.checkout", return_value=(config()["repo"], contract())),
        mock.patch.object(c, "compactor_contract", return_value=contract()),
        mock.patch.object(c, "prepare_process_env"),
        mock.patch.object(c, "s3_client", return_value=(None, s3, None)),
        mock.patch.object(p, "LOCAL", tmp_path),
        mock.patch.object(p, "identity", return_value="synthetic-owner"),
    ):
        assert p.main(["prepare", "--cutoff", "2026-12-09T16:00:00Z"]) == 0
        assert p.main(["prepare", "--cutoff", "2026-12-09T16:00:00Z"]) == 2
        assert p.main(["status"]) == 0
        active, _ = p.owned(s3)
        config_doc, _ = p.read(s3, p.round_key(active["attempt_id"], "config.json"))
        cfg = p.hydrate(config_doc, config()["repo"])
        manifest, _ = p.read(s3, f"{p.STATE}/attempts/{active['attempt_id']}/inventory.json")
        complete(s3, cfg, manifest)
        assert p.main(["status"]) == 0
        assert p.main(["verify"]) == 0
        assert p.read(s3, p.ACTIVE)[0] is None
        assert p.read(s3, p.OPERATION)[0] is None
        assert p.latest(s3)[0]["cumulative_hours"] == 333
        assert p.main(["status"]) == 0
    assert "checkpoint published" in capsys.readouterr().out


def test_progress_is_read_only_bounded_and_shows_where_next():
    s3 = ConditionalS3()
    cfg, _ = anchor(s3)
    puts = len(s3.puts)
    s3.gets.clear()
    result, text = p.progress(s3, hours=3, now=dt.datetime(2026, 12, 9, 17, tzinfo=c.UTC))
    assert result["next_action"] == "prepare"
    assert len(result["hours"]) == 3
    assert len(s3.gets) == 7  # pointer/checkpoint/active/operation + 3 receipts
    assert not s3.list_calls
    assert len(s3.puts) == puts
    assert "UTC hour" in text and "NEXT: prepare" in text
    assert "14:00" not in text  # scaled day bar, not a long per-hour listing


def test_progress_identifies_preparation_and_command_recovery():
    s3 = ConditionalS3()
    anchor(s3)
    with mock.patch.object(p, "identity", return_value="synthetic-owner"):
        p.acquire(s3, "cp-blocked", None)
        result, _ = p.progress(s3, hours=1)
        assert "preparation incomplete" in result["step"]
        assert "inventory" in result["next_action"]
        op = p.guard(s3, "run")
        result, _ = p.progress(s3, hours=1)
        assert "active or interrupted" in result["step"]
        assert "Wait" in result["next_action"]
        p.unguard(s3, op)


def test_progress_receipts_not_checkpointed_recommend_verify(tmp_path):
    s3 = ConditionalS3()
    cfg, previous = anchor(s3)
    cfg.update(attempt_id="cp-progress", end_exclusive_utc="2026-12-09T16:00:00Z")
    s3.seed(source_key("20261209", hour=15), size=10,
            modified=dt.datetime(2026, 12, 9, 15, tzinfo=c.UTC))
    with mock.patch.object(c, "compactor_contract", return_value=contract()):
        doc = p.inventory(cfg, s3, tmp_path, previous)
    complete(s3, cfg, doc)
    p.write(s3, p.round_key(cfg["attempt_id"], "config.json"), p.portable(cfg), immutable=True)
    with mock.patch.object(p, "identity", return_value="synthetic-owner"):
        p.acquire(s3, cfg["attempt_id"], None)
    result, text = p.progress(s3, hours=1, now=dt.datetime(2026, 12, 9, 16, tzinfo=c.UTC))
    assert result["hours"][0]["state"] == "recorded"
    assert not result["hours"][0]["checkpointed"]
    assert result["next_action"].startswith("verify")
    assert "R" in text


@pytest.mark.parametrize("delay,accepted", [(0, True), (1, True), (5, True), (6, False), (3600, False)])
def test_frozen_boundary_tolerance_and_automatic_investigation(tmp_path, delay, accepted):
    s3 = ConditionalS3()
    cfg, previous = anchor(s3)
    cfg.update(attempt_id="cp-tolerance", end_exclusive_utc="2026-12-09T16:00:00Z",
               boundary_tolerance_seconds=5)
    key = source_key("20261209", hour=15)
    s3.seed(key, size=10, modified=dt.datetime(2026, 12, 9, 16, tzinfo=c.UTC) + dt.timedelta(seconds=delay))
    # Upload request metadata immediately before the boundary.
    attempted = dt.datetime(2026, 12, 9, 15, 59, 59, tzinfo=c.UTC)
    ticks = int((attempted - dt.datetime(1601, 1, 1, tzinfo=c.UTC)).total_seconds() * 10_000_000)
    with (
        mock.patch.object(c, "compactor_contract", return_value=contract()),
        mock.patch.object(s3, "head_object", create=True,
                          return_value={"Metadata": {"timestamp": str(ticks)}}) as head,
        mock.patch.object(s3, "list_object_versions", create=True,
                          return_value={"Versions": [{"Key": key}], "IsTruncated": False}) as versions,
    ):
        if not accepted:
            with pytest.raises(RuntimeError, match="BLOCKED"):
                p.inventory(cfg, s3, tmp_path, previous)
            doc = json.loads((tmp_path / "inventory-blocked.json").read_text())
        else:
            doc = p.inventory(cfg, s3, tmp_path, previous)
            assert doc["tasks"][0]["source_admission_deadline_utc"] == "2026-12-09T16:00:05Z"
            # Rechecks use the same frozen tolerance, not the old round cutoff.
            c.source_recheck_before(s3, cfg, doc["tasks"][0], doc["catalog"]["families"])
            c.source_recheck(s3, cfg, doc["tasks"][0], doc["catalog"]["families"])
            complete(s3, cfg, doc)
            assert verify.verify(cfg, tmp_path, s3)["verified"]
            s3.objects[key]["ETag"] = '"changed"'
            with pytest.raises(RuntimeError, match="identity changed"):
                c.source_recheck_before(s3, cfg, doc["tasks"][0], doc["catalog"]["families"])
        if delay:
            assert head.call_count == versions.call_count == 1
            finding = doc["arrival_investigation"]["investigated"][0]
            assert finding["accepted"] == accepted
            assert "PUT crossing" in finding["interpretation"]
            assert "computername" not in str(finding).lower()
        else:
            assert not head.called and not versions.called


def test_boundary_investigation_is_bounded_and_failures_are_not_permission_to_write():
    s3 = ConditionalS3()
    cfg, _ = anchor(s3)
    doc = {"boundary_arrivals": [{"task_id": "20261209T15", "family": "raw_process",
        "key": f"synthetic-{n}.parquet", "last_modified": "2026-12-09T16:00:06Z",
        "hour_end": "2026-12-09T16:00:00Z", "delay_seconds": 6, "accepted": False}
        for n in range(12)]}
    with mock.patch.object(s3, "head_object", create=True, side_effect=OSError("denied")) as head:
        p.investigate_arrivals(cfg, s3, doc)
    assert head.call_count == 5
    assert doc["arrival_investigation"]["total"] == 12
    assert doc["arrival_investigation"]["accepted"] == 0


def test_active_config_without_tolerance_is_not_silently_upgraded(tmp_path):
    s3 = ConditionalS3()
    cfg, previous = anchor(s3)
    cfg.update(attempt_id="cp-old-frozen", end_exclusive_utc="2026-12-09T16:00:00Z")
    s3.seed(source_key("20261209", hour=15), size=10,
            modified=dt.datetime(2026, 12, 9, 16, 0, 1, tzinfo=c.UTC))
    with mock.patch.object(c, "compactor_contract", return_value=contract()):
        with pytest.raises(RuntimeError, match="frozen exclusive cutoff"):
            p.inventory(cfg, s3, tmp_path, previous)


def relocation_fixture(s3, *, deleted=True):
    cfg = config()
    cfg.update(bucket=p.BUCKET, state_prefix=p.LEGACY_STATE, attempt_id="cp-old-anchor",
               expected_commit="a" * 40, end_exclusive_utc="2026-12-09T15:00:00Z")
    saved_report = report(cfg, 332)
    doc = p.checkpoint(cfg, saved_report, None, migration=True)
    doc = p.signed({k: v for k, v in doc.items() if k != "checkpoint_digest"} | {"scope": p.LEGACY_SCOPE})
    root = p.LEGACY_STATE + "/checkpoints-v1"
    documents = {
        root + "/latest-complete.json": p.pointer_for(doc),
        root + f"/rounds/{cfg['attempt_id']}/complete.json": doc,
        root + f"/rounds/{cfg['attempt_id']}/config.json": p.portable(cfg),
        root + f"/rounds/{cfg['attempt_id']}/final-verification.json": saved_report,
        p.LEGACY_STATE + f"/attempts/{cfg['attempt_id']}/inventory.json": {"synthetic": True},
        p.LEGACY_STATE + "/receipts/20261209/hour-14.json": {"synthetic": True},
    }
    bodies = {key: json.dumps(value).encode() for key, value in documents.items()}
    stamp = dt.datetime(2026, 12, 11, 15, 0, 21, tzinfo=c.UTC)
    versions = [{"Key": key, "VersionId": "version", "IsLatest": not deleted,
                 "LastModified": stamp - dt.timedelta(hours=1)} for key in bodies]
    markers = [{"Key": key, "VersionId": "delete", "IsLatest": True, "LastModified": stamp}
               for key in bodies] if deleted else []
    # A previously released claim must never be resurrected, even in the window.
    markers.append({"Key": root + "/active.json", "VersionId": "delete", "IsLatest": True, "LastModified": stamp})
    versions.append({"Key": root + "/active.json", "VersionId": "old", "IsLatest": False, "LastModified": stamp})
    original_get = s3.get_object

    def get(**kwargs):
        if "VersionId" in kwargs:
            return {"Body": io.BytesIO(bodies[kwargs["Key"]])}
        return original_get(**kwargs)

    paginator = mock.Mock()
    paginator.paginate.return_value = [{"Versions": versions, "DeleteMarkers": markers}]
    return bodies, doc, get, paginator


@pytest.mark.parametrize("deleted", [False, True])
def test_relocate_state_exact_bytes_no_claims_pointer_last_and_restart(deleted):
    s3 = ConditionalS3()
    bodies, doc, get, paginator = relocation_fixture(s3, deleted=deleted)
    window = {"deleted_after": "2026-12-11T15:00:00Z", "deleted_before": "2026-12-11T15:01:00Z"} if deleted else {}
    with mock.patch.object(s3, "get_object", side_effect=get), mock.patch.object(s3, "get_paginator", create=True, return_value=paginator):
        result = p.relocate_state(s3, **window)
        assert result["copied"] == len(bodies)
        assert s3.puts[-1]["Key"] == p.LATEST
        assert p.latest(p.StateClient(s3))[0] == doc
        for key, body in bodies.items():
            destination = p.STATE + key[len(p.LEGACY_STATE):]
            assert s3.get_object(Bucket=p.BUCKET, Key=destination)["Body"].read() == body
        result = p.relocate_state(s3, **window)
        assert result["copied"] == 0 and result["unchanged"] == len(bodies)
    assert p.ACTIVE not in s3.objects and p.OPERATION not in s3.objects
    assert all(item["Key"].startswith(p.STATE + "/") for item in s3.puts)


def test_relocation_requires_window_for_deletions_and_preserves_conflicts():
    s3 = ConditionalS3()
    _, _, get, paginator = relocation_fixture(s3)
    with mock.patch.object(s3, "get_object", side_effect=get), mock.patch.object(s3, "get_paginator", create=True, return_value=paginator):
        with pytest.raises(RuntimeError, match="recoverable legacy pointer"):
            p.relocate_state(s3)
        p.write(s3, p.LATEST, {"unrelated": "preserve"})
        with pytest.raises(RuntimeError, match="conflicting durable"):
            p.relocate_state(s3, deleted_after="2026-12-11T15:00:00Z", deleted_before="2026-12-11T15:01:00Z")
        assert p.read(s3, p.LATEST)[0] == {"unrelated": "preserve"}


def test_legacy_logical_state_access_is_redirected_only_for_canonical_bucket():
    s3 = mock.Mock()
    client = p.StateClient(s3)
    client.get_object(Bucket=p.BUCKET, Key=p.LEGACY_STATE + "/receipts/example.json")
    s3.get_object.assert_called_once_with(Bucket=p.BUCKET, Key=p.STATE + "/receipts/example.json")
    client.get_object(Bucket=p.BUCKET, Key=p.SCOPE["destination_root"] + "/example.parquet")
    assert s3.get_object.call_args.kwargs["Key"].startswith(p.SCOPE["destination_root"])


def test_relocation_blocks_active_claim_before_version_scan():
    s3 = ConditionalS3()
    p.write(s3, p.ACTIVE, {"attempt_id": "cp-running"})
    with pytest.raises(RuntimeError, match="claim exists"):
        p.relocate_state(s3)


def test_relocation_rejects_corrupt_checkpoint_before_writing():
    s3 = ConditionalS3()
    bodies, doc, get, paginator = relocation_fixture(s3)
    key = p.pointer_for(doc)["checkpoint_key"]
    damaged = json.loads(bodies[key])
    damaged["cumulative_hours"] += 1
    bodies[key] = json.dumps(damaged).encode()
    with mock.patch.object(s3, "get_object", side_effect=get), mock.patch.object(s3, "get_paginator", create=True, return_value=paginator):
        with pytest.raises(RuntimeError, match="invalid"):
            p.relocate_state(s3, deleted_after="2026-12-11T15:00:00Z", deleted_before="2026-12-11T15:01:00Z")
    assert not s3.puts


def test_new_round_after_relocated_checkpoint_only_uses_durable_state(tmp_path):
    s3 = ConditionalS3()
    _, previous, get, paginator = relocation_fixture(s3)
    with mock.patch.object(s3, "get_object", side_effect=get), mock.patch.object(s3, "get_paginator", create=True, return_value=paginator):
        p.relocate_state(s3, deleted_after="2026-12-11T15:00:00Z", deleted_before="2026-12-11T15:01:00Z")
    client = p.StateClient(s3)
    _, etag = p.latest(client)
    cfg = config()
    cfg.update(bucket=p.BUCKET, state_prefix=p.STATE, results_prefix=p.TEMP + "/results/cp-new",
               attempt_id="cp-new", expected_commit="a" * 40, end_exclusive_utc="2026-12-09T16:00:00Z")
    s3.seed(source_key("20261209", hour=15), modified=dt.datetime(2026, 12, 9, 15, tzinfo=c.UTC))
    with mock.patch.object(c, "compactor_contract", return_value=contract()):
        manifest = p.inventory(cfg, client, tmp_path, previous)
        complete(s3, cfg, manifest)
        verified = verify.verify(cfg, tmp_path, client)
        assert verified["verified"], verified["errors"]
        current = p.publish(client, cfg, verified, previous, etag)
    assert current["cumulative_hours"] == previous["cumulative_hours"] + 1
    assert current["predecessor"] == p.pointer_for(previous)
    assert p.latest(client)[0] == current
    assert all(not entry["Key"].startswith("__temporary__/") for entry in s3.puts)
