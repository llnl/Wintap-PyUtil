"""Canonical per-hour all-family manifest contract and local publication."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timedelta
from pathlib import Path, PurePosixPath
from typing import Iterable

from .config import CompactionError
from .contracts import CONTRACT_DIGEST, CONTRACT_ID, FAMILIES

MANIFEST_VERSION = 1
MAX_MANIFEST_BYTES = 4 * 1024 * 1024
MAX_SHARDS_PER_HOUR = 100_000


def canonical_json(value: dict) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def manifest_key(hour: datetime) -> str:
    return f"_manifests/dayPK={hour:%Y%m%d}/hourPK={hour:%H}.json"


def build_manifest(
    hour: datetime,
    run_id: str,
    outcomes: Iterable[dict],
    *,
    source_inventory_digest: str,
) -> dict:
    """Reconcile one complete invocation's 26 family outcomes."""
    if (
        hour.tzinfo is None
        or hour.utcoffset() is None
        or hour.utcoffset().total_seconds() != 0
    ):
        raise CompactionError("Manifest hour must be timezone-aware UTC")
    if hour.minute or hour.second or hour.microsecond:
        raise CompactionError("Manifest hour must be aligned to a UTC hour")
    if not isinstance(run_id, str) or not run_id or len(run_id) > 128:
        raise CompactionError("Manifest run identity is invalid")
    if not _is_lower_sha256(source_inventory_digest):
        raise CompactionError("Manifest source inventory identity is invalid")
    by_family = {}
    for outcome in outcomes:
        family = outcome.get("family")
        if family not in FAMILIES or family in by_family:
            raise CompactionError(
                "Manifest outcomes contain an unknown or duplicate family"
            )
        if outcome.get("dayPK") != hour.strftime("%Y%m%d") or outcome.get(
            "hourPK"
        ) != hour.strftime("%H"):
            raise CompactionError("Manifest outcome belongs to a different hour")
        if outcome.get("status") not in {"merged", "empty"}:
            raise CompactionError(
                "Only merged or explicit empty outcomes can be finalized"
            )
        if (
            outcome.get("contract_id", CONTRACT_ID) != CONTRACT_ID
            or outcome.get("contract_digest", CONTRACT_DIGEST) != CONTRACT_DIGEST
        ):
            raise CompactionError("Manifest outcome contract identity differs")
        raw_files = outcome.get("output_inventory", outcome.get("files", [])) or []
        if not isinstance(raw_files, (list, tuple)):
            raise CompactionError("Manifest output inventory is malformed")
        if outcome["status"] == "empty" and raw_files:
            raise CompactionError("Empty family outcome cannot contain output shards")
        files = []
        for item in raw_files:
            if isinstance(item, str):
                path = Path(item)
                if path.is_absolute():
                    raise CompactionError("Manifest shard paths must be relative")
                key = path.as_posix()
                record = {"key": key}
            elif isinstance(item, dict):
                record = dict(item)
                if set(record) != {"key"}:
                    raise CompactionError("Manifest shard record is malformed")
                key = record.get("key")
            else:
                raise CompactionError("Manifest output inventory is malformed")
            _validate_shard_key(key, family, hour)
            if any(entry["key"] == key for entry in files):
                raise CompactionError(
                    "Manifest output inventory contains duplicate shards"
                )
            files.append(record)
        files.sort(key=lambda entry: entry["key"])
        if outcome["status"] == "merged" and not files:
            raise CompactionError("Merged family outcome has no output shards")
        by_family[family] = {
            "status": outcome["status"],
            "files": files,
            "source_files": _nonnegative_int(outcome.get("source_files", 0)),
            "source_bytes": _nonnegative_int(outcome.get("source_bytes", 0)),
            "source_rows": _nonnegative_int(outcome.get("source_rows", 0)),
            "output_rows": _nonnegative_int(outcome.get("output_rows", 0)),
        }
    if set(by_family) != set(FAMILIES):
        missing = sorted(set(FAMILIES) - set(by_family))
        raise CompactionError(
            f"Manifest requires explicit outcomes for all families; missing {missing}"
        )
    shard_count = sum(len(item["files"]) for item in by_family.values())
    if shard_count > MAX_SHARDS_PER_HOUR:
        raise CompactionError("Manifest shard count exceeds configured limit")
    body = {
        "manifest_version": MANIFEST_VERSION,
        "dayPK": hour.strftime("%Y%m%d"),
        "hourPK": hour.strftime("%H"),
        "contract_id": CONTRACT_ID,
        "contract_digest": CONTRACT_DIGEST,
        "run_id": run_id,
        "source_inventory_digest": source_inventory_digest,
        "families": {name: by_family[name] for name in sorted(by_family)},
    }
    body["manifest_digest"] = hashlib.sha256(
        canonical_json({**body, "manifest_digest": "0" * 64})
    ).hexdigest()
    if len(canonical_json(body)) > MAX_MANIFEST_BYTES:
        raise CompactionError("Manifest exceeds configured size limit")
    return body


def validate_manifest(body: dict, hour: datetime) -> dict:
    expected_fields = {
        "manifest_version",
        "dayPK",
        "hourPK",
        "contract_id",
        "contract_digest",
        "run_id",
        "source_inventory_digest",
        "families",
        "manifest_digest",
    }
    if (
        not isinstance(body, dict)
        or set(body) != expected_fields
        or type(body.get("manifest_version")) is not int
        or body.get("manifest_version") != MANIFEST_VERSION
    ):
        raise CompactionError("Unsupported or malformed compaction manifest")
    digest = body.get("manifest_digest")
    normalized = {**body, "manifest_digest": "0" * 64}
    if (
        not isinstance(digest, str)
        or hashlib.sha256(canonical_json(normalized)).hexdigest() != digest
    ):
        raise CompactionError("Compaction manifest digest mismatch")
    expected_hour = (hour.strftime("%Y%m%d"), hour.strftime("%H"))
    if (body.get("dayPK"), body.get("hourPK")) != expected_hour:
        raise CompactionError("Compaction manifest hour identity mismatch")
    if (
        body.get("contract_id") != CONTRACT_ID
        or body.get("contract_digest") != CONTRACT_DIGEST
    ):
        raise CompactionError("Compaction manifest contract identity mismatch")
    if (
        not isinstance(body.get("run_id"), str)
        or not body["run_id"]
        or not isinstance(body.get("source_inventory_digest"), str)
        or not _is_lower_sha256(body["source_inventory_digest"])
    ):
        raise CompactionError("Compaction manifest source/run identity is invalid")
    families = body.get("families")
    if not isinstance(families, dict) or set(families) != set(FAMILIES):
        raise CompactionError(
            "Compaction manifest does not cover the fixed family catalog"
        )
    if len(canonical_json(body)) > MAX_MANIFEST_BYTES:
        raise CompactionError("Manifest exceeds configured size limit")
    for family, record in families.items():
        if (
            not isinstance(record, dict)
            or set(record)
            != {
                "status",
                "files",
                "source_files",
                "source_bytes",
                "source_rows",
                "output_rows",
            }
            or record.get("status") not in {"merged", "empty"}
        ):
            raise CompactionError("Manifest contains a non-terminal family outcome")
        files = record.get("files")
        if not isinstance(files, list):
            raise CompactionError("Manifest family shard inventory is malformed")
        for field in ("source_files", "source_bytes", "source_rows", "output_rows"):
            _nonnegative_int(record.get(field))
        if (record["status"] == "empty") != (len(files) == 0):
            raise CompactionError(
                "Manifest empty/populated status conflicts with shard inventory"
            )
        for item in files:
            if not isinstance(item, dict) or set(item) != {"key"}:
                raise CompactionError("Manifest shard record is malformed")
            _validate_shard_key(item["key"], family, hour)
    all_keys = [
        item["key"] for record in body["families"].values() for item in record["files"]
    ]
    if len(all_keys) != len(set(all_keys)):
        raise CompactionError("Manifest contains duplicate shard keys across families")
    return body


def _validate_shard_key(key, family: str, hour: datetime):
    if (
        not isinstance(key, str)
        or len(key) > 2048
        or "\\" in key
        or "%" in key
        or "?" in key
        or "#" in key
        or "*" in key
        or "[" in key
        or "]" in key
    ):
        raise CompactionError("Manifest contains an unsafe shard key")
    path = PurePosixPath(key)
    parts = key.split("/")
    if path.is_absolute() or any(part in {"", ".", ".."} for part in parts):
        raise CompactionError("Manifest contains an unsafe shard key")
    if parts[:3] != [
        family,
        f"dayPK={hour:%Y%m%d}",
        f"hourPK={hour:%H}",
    ] or not key.lower().endswith(".parquet"):
        raise CompactionError("Manifest shard key is outside its family/hour")


def _is_sha256(value) -> bool:
    if not isinstance(value, str) or len(value) != 64:
        return False
    try:
        int(value, 16)
    except ValueError:
        return False
    return True


def _is_lower_sha256(value) -> bool:
    return _is_sha256(value) and value == value.lower()


def _nonnegative_int(value) -> int:
    if type(value) is not int or value < 0:
        raise CompactionError("Manifest summary counts must be nonnegative integers")
    return value


def publish_local_manifest(
    root: str | Path, body: dict, hour: datetime, *, client=None
) -> Path | str:
    """Publish one immutable local manifest using same-directory atomic rename."""
    validate_manifest(body, hour)
    root_text = str(root).rstrip("/")
    if root_text.startswith("s3://"):
        return _publish_s3_manifest(root_text, body, hour, client=client)
    destination = Path(root_text) / manifest_key(hour)
    destination.parent.mkdir(parents=True, exist_ok=True)
    payload = canonical_json(body)
    if destination.exists():
        existing = json.loads(destination.read_text(encoding="utf-8"))
        validate_manifest(existing, hour)
        if existing["manifest_digest"] == body["manifest_digest"]:
            return destination
        raise CompactionError("A conflicting immutable manifest already exists")
    fd, temporary = tempfile.mkstemp(prefix=".manifest-", dir=destination.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, destination)
        except FileExistsError:
            existing = json.loads(destination.read_text(encoding="utf-8"))
            validate_manifest(existing, hour)
            if existing["manifest_digest"] != body["manifest_digest"]:
                raise CompactionError(
                    "A conflicting immutable manifest already exists"
                ) from None
        return destination
    finally:
        os.unlink(temporary)


def _publish_s3_manifest(root: str, body: dict, hour: datetime, *, client=None):
    """Publish with create-only conditional PUT; immutable key is the authority."""
    from .s3_compaction import s3_location

    bucket, prefix = s3_location(root)
    key = "/".join(part for part in (prefix, manifest_key(hour)) if part)
    if client is None:
        raise CompactionError("S3 manifest publication requires the active S3 client")
    payload = canonical_json(body)
    try:
        client.put_object(
            Bucket=bucket,
            Key=key,
            Body=payload,
            ContentType="application/json",
            IfNoneMatch="*",
        )
    except Exception as exc:
        response = getattr(exc, "response", {}) or {}
        code = str((response.get("Error") or {}).get("Code", ""))
        if code in {"PreconditionFailed", "ConditionalRequestConflict", "412", "409"}:
            existing = client.get_object(Bucket=bucket, Key=key)["Body"].read()
            parsed = json.loads(existing)
            validate_manifest(parsed, hour)
            if parsed["manifest_digest"] == body["manifest_digest"]:
                return f"s3://{bucket}/{key}"
            raise CompactionError(
                "A conflicting immutable manifest already exists"
            ) from None
        raise CompactionError("Unable to publish S3 hour manifest") from None
    return f"s3://{bucket}/{key}"


def resolve_manifest_prefix(
    start: datetime, end: datetime, manifests: dict[datetime, dict]
):
    """Return (effective_end, truncated) for inclusive UTC hour bounds."""
    if end < start:
        raise CompactionError("Requested manifest end precedes start")
    hour = start
    last = None
    missing = None
    while hour <= end:
        if hour not in manifests:
            missing = hour
            break
        validate_manifest(manifests[hour], hour)
        last = hour
        hour += timedelta(hours=1)
    if missing is None:
        return end, False
    if last is None:
        raise CompactionError(
            f"No manifest for requested start hour {missing:%Y%m%d/%H}"
        )
    later = []
    for candidate, body in manifests.items():
        if candidate <= missing or candidate > end:
            continue
        validate_manifest(body, candidate)
        later.append(candidate)
    if later:
        raise CompactionError(f"Interior manifest gap at {missing:%Y%m%d/%H}")
    return last, True


def source_inventory_digest(
    root: str | Path,
    hour: datetime,
    *,
    client=None,
    max_files: int = MAX_SHARDS_PER_HOUR,
    max_pages: int = 4096,
) -> str:
    """Fingerprint every fixed-family source object for one UTC hour."""
    from .s3_compaction import s3_location

    if str(root).startswith("s3://"):
        if client is None:
            raise CompactionError("S3 source fingerprint requires the active S3 client")
        bucket, prefix = s3_location(str(root).rstrip("/"))
        entries = []
        pages = 0
        for family in sorted(FAMILIES):
            base = (
                "/".join(
                    part
                    for part in (
                        prefix,
                        family,
                        f"dayPK={hour:%Y%m%d}",
                        f"hourPK={hour:%H}",
                    )
                    if part
                )
                + "/"
            )
            token = None
            while True:
                pages += 1
                if pages > max_pages:
                    raise CompactionError(
                        "Source fingerprint exceeds listing-page limit"
                    )
                request = {"Bucket": bucket, "Prefix": base, "MaxKeys": 1000}
                if token:
                    request["ContinuationToken"] = token
                try:
                    response = client.list_objects_v2(**request)
                except Exception:
                    raise CompactionError(
                        "Unable to fingerprint S3 source inventory"
                    ) from None
                for item in response.get("Contents", []):
                    if (
                        not isinstance(item.get("Key"), str)
                        or not item["Key"].startswith(base)
                        or not item["Key"].lower().endswith(".parquet")
                        or type(item.get("Size")) is not int
                        or not isinstance(item.get("ETag"), str)
                        or not item.get("ETag")
                    ):
                        raise CompactionError(
                            "S3 source fingerprint has incomplete object identity"
                        )
                    entries.append(
                        [
                            item.get("Key"),
                            item.get("Size"),
                            item.get("ETag"),
                            item.get("LastModified").isoformat()
                            if item.get("LastModified")
                            else None,
                        ]
                    )
                    if len(entries) > max_files:
                        raise CompactionError(
                            "Source inventory exceeds fingerprint limit"
                        )
                if not response.get("IsTruncated"):
                    break
                token = response.get("NextContinuationToken")
                if not token:
                    raise CompactionError(
                        "S3 source listing omitted continuation token"
                    )
    else:
        base = Path(root)
        entries = []
        for family in sorted(FAMILIES):
            selected = base / family / f"dayPK={hour:%Y%m%d}" / f"hourPK={hour:%H}"
            if not selected.exists():
                continue
            try:
                for path in sorted(selected.rglob("*")):
                    if path.is_symlink():
                        raise CompactionError(
                            "Symlinked source inventory is unsupported"
                        )
                    if path.is_file():
                        stat = path.stat(follow_symlinks=False)
                        entries.append(
                            [
                                path.relative_to(base).as_posix(),
                                stat.st_size,
                                stat.st_mtime_ns,
                                stat.st_ctime_ns,
                                stat.st_ino,
                            ]
                        )
                        if len(entries) > max_files:
                            raise CompactionError(
                                "Source inventory exceeds fingerprint limit"
                            )
            except OSError:
                raise CompactionError(
                    "Unable to fingerprint local source inventory"
                ) from None
    entries.sort(key=lambda item: item[0])
    return hashlib.sha256(
        canonical_json({"hour": hour.isoformat(), "entries": entries})
    ).hexdigest()
