import hashlib
from datetime import datetime, timedelta

import pytest

from raw_sensor_compact.config import CompactionError
from raw_sensor_compact.contracts import FAMILIES
from raw_sensor_compact.manifests import (
    build_manifest,
    canonical_json,
    publish_local_manifest,
    resolve_manifest_prefix,
    source_inventory_digest,
    validate_manifest,
)


def hour(value="2026-01-01T00:00:00+00:00"):
    return datetime.fromisoformat(value)


def outcomes(at=None):
    at = at or hour()
    return [
        {
            "family": name,
            "dayPK": at.strftime("%Y%m%d"),
            "hourPK": at.strftime("%H"),
            "status": "empty",
        }
        for name in FAMILIES
    ]


def make_manifest(at=None):
    at = at or hour()
    return build_manifest(
        at,
        "test-run",
        outcomes(at),
        source_inventory_digest="a" * 64,
    )


def test_manifest_requires_explicit_terminal_family_outcomes_and_digest():
    at = hour()
    body = make_manifest(at)
    assert len(body["families"]) == 26
    assert validate_manifest(body, at) is body

    with pytest.raises(CompactionError, match="missing"):
        build_manifest(
            at,
            "test-run",
            outcomes(at)[:-1],
            source_inventory_digest="a" * 64,
        )

    body["families"].pop(next(iter(body["families"])))
    with pytest.raises(CompactionError, match="digest"):
        validate_manifest(body, at)


def test_manifest_rejects_unknown_fields_and_malformed_counts():
    at = hour()
    body = make_manifest(at)
    body["unexpected"] = True
    with pytest.raises(CompactionError, match="malformed"):
        validate_manifest(body, at)

    body = make_manifest(at)
    body["families"]["raw_process"]["source_files"] = -1
    body["manifest_digest"] = "0" * 64
    body["manifest_digest"] = hashlib.sha256(
        canonical_json({**body, "manifest_digest": "0" * 64})
    ).hexdigest()
    with pytest.raises(CompactionError, match="nonnegative"):
        validate_manifest(body, at)


@pytest.mark.parametrize(
    "key",
    [
        "../raw_process/dayPK=20260101/hourPK=00/a.parquet",
        "raw_process/dayPK=20260101/hourPK=01/a.parquet",
        "raw_process/dayPK=20260101/hourPK=00/a.csv",
    ],
)
def test_manifest_rejects_unsafe_or_wrong_hour_shards(key):
    at = hour()
    selected = outcomes(at)
    selected[0].update(
        {
            "status": "merged",
            "output_inventory": [key],
        }
    )
    with pytest.raises(CompactionError):
        build_manifest(
            at,
            "test-run",
            selected,
            source_inventory_digest="a" * 64,
        )


def test_manifest_publication_is_immutable_and_idempotent(tmp_path):
    at = hour()
    body = make_manifest(at)
    destination = publish_local_manifest(tmp_path, body, at)
    assert publish_local_manifest(tmp_path, body, at) == destination
    assert destination.is_file()

    # Recompute through the supported canonical builder rather than altering a digest.
    replacement = build_manifest(
        at,
        "different-run",
        outcomes(at),
        source_inventory_digest="b" * 64,
    )
    with pytest.raises(CompactionError, match="conflicting"):
        publish_local_manifest(tmp_path, replacement, at)


def test_manifest_prefix_clamps_only_tail_and_rejects_interior_gap():
    start = hour()
    first = make_manifest(start)
    end = start + timedelta(hours=2)
    assert resolve_manifest_prefix(start, end, {start: first}) == (start, True)
    with pytest.raises(CompactionError, match="Interior manifest gap"):
        resolve_manifest_prefix(
            start,
            end,
            {start: first, end: make_manifest(end)},
        )
    with pytest.raises(CompactionError, match="requested start"):
        resolve_manifest_prefix(start, end, {})


def test_local_source_inventory_digest_detects_add_change_and_remove(tmp_path):
    at = hour()
    first = source_inventory_digest(tmp_path, at)
    source = tmp_path / "raw_process/dayPK=20260101/hourPK=00/raw.parquet"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"first")
    added = source_inventory_digest(tmp_path, at)
    assert added != first
    source.write_bytes(b"other")
    changed = source_inventory_digest(tmp_path, at)
    assert changed != added
    source.unlink()
    assert source_inventory_digest(tmp_path, at) == first


def test_historical_assessment_validates_shards_but_never_publishes(tmp_path):
    import duckdb

    from raw_sensor_compact.cli import _backfill_local_manifest
    from raw_sensor_compact.contracts import CONTRACT_DIGEST, CONTRACT_ID

    at = hour()
    source = tmp_path / "raw"
    source.mkdir()
    destination = tmp_path / "compacted"
    shard = destination / "raw_process/dayPK=20260101/hourPK=00/data.parquet"
    shard.parent.mkdir(parents=True)
    fields = FAMILIES["raw_process"].columns
    projection = ", ".join(
        f'CAST(NULL AS {field.type}) AS "{field.name}"' for field in fields
    )
    with duckdb.connect() as conn:
        conn.execute(
            f"COPY (SELECT {projection} WHERE false) TO ? (FORMAT PARQUET, KV_METADATA "
            "{'contract_id': '"
            + CONTRACT_ID
            + "', 'contract_digest': '"
            + CONTRACT_DIGEST
            + "'})",
            [str(shard)],
        )
        before = shard.read_bytes()
        report = _backfill_local_manifest(conn, source, destination, at)
    assert report["status"] == "blocked_source_absence_is_not_evidence"
    assert report["schema_and_contract_validated_shards"] == 1
    assert shard.read_bytes() == before
    assert not (destination / "_manifests").exists()

    source_shard = source / "raw_process/dayPK=20260101/hourPK=00/source.parquet"
    source_shard.parent.mkdir(parents=True)
    source_shard.write_bytes(b"current source remains")
    with duckdb.connect() as conn:
        report = _backfill_local_manifest(conn, source, destination, at)
    assert report["status"] == "blocked_no_durable_evidence"
