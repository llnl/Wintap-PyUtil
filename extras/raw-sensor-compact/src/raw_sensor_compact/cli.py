"""Fixed-contract local or direct-S3 family/hour compactor."""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import timedelta
from pathlib import Path

import duckdb

from .config import CompactionError, separate_roots, utc_hour
from .contracts import FAMILIES
from .local_compaction import _footer_columns, compact_local_hour
from .manifests import (
    build_manifest,
    publish_local_manifest,
    source_inventory_digest,
)
from .s3_compaction import (
    TaskLimits,
    append_jsonl,
    compact_s3_hour,
    s3_location,
    s3_roots_separate,
    s3_session,
)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument(
        "--source-root",
        required=True,
        help="local raw_sensor or s3://bucket/raw_sensor root",
    )
    result.add_argument(
        "--destination-root",
        required=True,
        help="separate local or s3://bucket/compacted root",
    )
    result.add_argument(
        "--start", required=True, help="inclusive UTC hour, YYYY-MM-DDTHH:00:00Z"
    )
    result.add_argument(
        "--end", required=True, help="exclusive UTC hour, YYYY-MM-DDTHH:00:00Z"
    )
    result.add_argument(
        "--families",
        nargs="+",
        choices=sorted(FAMILIES),
        required=True,
        help="one or more fixed-contract event families",
    )
    result.add_argument("--target-size-bytes", type=int, default=128 * 1024 * 1024)
    result.add_argument("--report-jsonl", help="append sanitized per-task results")
    result.add_argument("--profile", help="AWS shared-config profile; no STS call")
    result.add_argument("--region")
    result.add_argument("--max-source-files", type=int)
    result.add_argument("--max-output-files", type=int)
    result.add_argument("--max-input-bytes", type=int)
    result.add_argument("--max-output-bytes", type=int)
    result.add_argument(
        "--max-list-pages",
        type=int,
        default=None,
        help="per-task boto3 LIST page cap (not DuckDB httpfs listing calls)",
    )
    result.add_argument(
        "--max-task-requests",
        type=int,
        default=None,
        help="per-task boto3 S3 operation cap; excludes DuckDB httpfs requests/retries",
    )
    result.add_argument(
        "--max-task-seconds",
        type=int,
        default=None,
        help=(
            "per-task deadline; interruption may not cancel an in-flight HTTP "
            "request immediately"
        ),
    )
    result.add_argument(
        "--threads",
        type=int,
        default=None,
        help="bounded DuckDB worker count; also controls S3 HTTP async capacity",
    )
    result.add_argument(
        "--metadata-concurrency",
        type=int,
        default=8,
        help="maximum independent DuckDB metadata cursors per S3 task (hard cap 32)",
    )
    result.add_argument("--memory-limit")
    result.add_argument("--temp-directory")
    result.add_argument("--temp-limit")
    result.add_argument("--worker-id", help="operator-assigned S3 worker label")
    result.add_argument("--max-selected-hours", type=int, default=100000)
    result.add_argument(
        "--finalize-manifests",
        action="store_true",
        help="publish one all-family manifest per hour after this invocation succeeds",
    )
    result.add_argument(
        "--run-id", help="operator-assigned opaque run identity for manifests"
    )
    result.add_argument(
        "--backfill-manifests",
        action="store_true",
        help="read-only assess legacy hours; reports evidence gaps and never publishes",
    )
    return result


def _backfill_local_manifest(conn, source, destination, hour):
    """Assess historical shards without treating absence as evidence."""
    from .contracts import CONTRACT_DIGEST, CONTRACT_ID

    destination_digest = source_inventory_digest(destination, hour)
    source_base = Path(source)
    has_raw_files = False
    for family in FAMILIES:
        source_hour = (
            source_base / family / f"dayPK={hour:%Y%m%d}" / f"hourPK={hour:%H}"
        )
        if source_hour.exists() and any(source_hour.rglob("*")):
            has_raw_files = True
            break
    total_files = 0
    families_with_shards = 0
    for family in sorted(FAMILIES):
        hour_dir = (
            Path(destination) / family / f"dayPK={hour:%Y%m%d}" / f"hourPK={hour:%H}"
        )
        files = []
        if hour_dir.is_dir():
            for path in sorted(hour_dir.rglob("*")):
                if path.is_symlink():
                    raise CompactionError(
                        f"Historical output contains a symlink for {family}"
                    )
                if path.is_file():
                    if path.suffix.lower() != ".parquet":
                        raise CompactionError(
                            f"Historical output contains a non-Parquet file: {family}"
                        )
                    files.append(path)
        if files:
            families_with_shards += 1
            expected = [
                (column.name, column.type) for column in FAMILIES[family].columns
            ]
            for path in files:
                if path.is_symlink() or _footer_columns(conn, path) != expected:
                    raise CompactionError(
                        f"Historical output schema differs from contract for {family}"
                    )
                metadata = {
                    key.decode(): value.decode()
                    for key, value in conn.execute(
                        "select key, value from parquet_kv_metadata(?)", [str(path)]
                    ).fetchall()
                }
                if (
                    metadata.get("contract_id") != CONTRACT_ID
                    or metadata.get("contract_digest") != CONTRACT_DIGEST
                ):
                    raise CompactionError(
                        f"Historical output footer contract differs for {family}"
                    )
            total_files += len(files)
    if source_inventory_digest(destination, hour) != destination_digest:
        raise CompactionError("Historical backfill must not mutate compacted shards")
    return {
        "hour": hour.isoformat(),
        "status": "blocked_no_durable_evidence"
        if has_raw_files
        else "blocked_source_absence_is_not_evidence",
        "schema_and_contract_validated_shards": total_files,
        "families_with_shards": families_with_shards,
        "families_without_shards": len(FAMILIES) - families_with_shards,
        "reason": (
            "raw source files remain but original task receipts are unavailable"
            if has_raw_files
            else (
                "current source absence cannot prove historical family outcomes "
                "or source identity"
            )
        ),
    }


def _backfill_s3_inventory(client, bucket, root_prefix, hour):
    from .s3_compaction import _prefix

    outcomes = []
    all_keys = []
    pages = 0
    for family in sorted(FAMILIES):
        prefix = (
            "/".join(
                part
                for part in (root_prefix, _prefix(family, hour).rstrip("/"))
                if part
            )
            + "/"
        )
        token = None
        family_keys = []
        while True:
            pages += 1
            if pages > 4096:
                raise CompactionError(
                    "Historical S3 listing exceeds bounded page count"
                )
            request = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
            if token:
                request["ContinuationToken"] = token
            try:
                response = client.list_objects_v2(**request)
            except Exception:
                raise CompactionError(
                    "Unable to validate historical S3 inventory"
                ) from None
            for item in response.get("Contents", []):
                key = item.get("Key")
                if (
                    not isinstance(key, str)
                    or not key.startswith(prefix)
                    or not key.lower().endswith(".parquet")
                ):
                    raise CompactionError(
                        "Historical S3 inventory contains an unsafe object"
                    )
                family_keys.append(key)
                if len(all_keys) + len(family_keys) > 100_000:
                    raise CompactionError(
                        "Historical S3 inventory exceeds object limit"
                    )
            if not response.get("IsTruncated"):
                break
            token = response.get("NextContinuationToken")
            if not token:
                raise CompactionError(
                    "Historical S3 listing omitted continuation token"
                )
        all_keys.extend(family_keys)
        outcomes.append(
            {
                "family": family,
                "status": "merged" if family_keys else "empty",
                "keys": family_keys,
            }
        )
    return outcomes, all_keys


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        if duckdb.__version__ != "2.0.0":
            raise CompactionError("This tool requires duckdb==2.0.0")
        s3_mode = args.source_root.startswith(
            "s3://"
        ) or args.destination_root.startswith("s3://")
        if args.threads is None:
            args.threads = 4 if s3_mode else 2
        if s3_mode:
            if args.backfill_manifests:
                if args.finalize_manifests:
                    raise CompactionError("S3 historical backfill is read-only")
            if not args.source_root.startswith(
                "s3://"
            ) or not args.destination_root.startswith("s3://"):
                raise CompactionError("S3 source and destination must both use S3 URIs")
            s3_roots_separate(
                args.source_root.rstrip("/"), args.destination_root.rstrip("/")
            )
            source, destination = (
                args.source_root.rstrip("/"),
                args.destination_root.rstrip("/"),
            )
        else:
            source, destination = separate_roots(
                args.source_root, args.destination_root
            )
        start, end = utc_hour(args.start), utc_hour(args.end)
        if end <= start:
            raise CompactionError("End must be after start")
        if (
            start.minute
            or start.second
            or start.microsecond
            or end.minute
            or end.second
            or end.microsecond
        ):
            raise CompactionError("Task range must align to UTC hours")
        if args.max_selected_hours <= 0:
            raise CompactionError("Maximum selected-hour count must be positive")
        if int((end - start).total_seconds() // 3600) > args.max_selected_hours:
            raise CompactionError("Selected hour-range count exceeds configured limit")
        if args.backfill_manifests and args.finalize_manifests:
            raise CompactionError(
                "Historical backfill is read-only and cannot be combined with "
                "normal compaction finalization"
            )
        if (args.finalize_manifests or args.backfill_manifests) and set(
            args.families
        ) != set(FAMILIES):
            raise CompactionError(
                "Manifest publication requires all fixed-contract families"
            )
        if args.finalize_manifests and not args.run_id:
            raise CompactionError("Manifest publication requires --run-id")
        if args.target_size_bytes <= 0:
            raise CompactionError("Target size must be positive")
        if not s3_mode and not source.is_dir() and not args.backfill_manifests:
            raise CompactionError(
                "Local source root does not exist or is not a directory"
            )
        positive = (args.threads, args.target_size_bytes, args.metadata_concurrency)
        if any(type(value) is not int or value <= 0 for value in positive):
            raise CompactionError("Threads and target size must be positive")
        if s3_mode and (not args.report_jsonl or not args.worker_id):
            raise CompactionError(
                "S3 requires --report-jsonl and operator-assigned --worker-id"
            )
        report_path = (
            Path(args.report_jsonl).expanduser() if args.report_jsonl else None
        )
        if report_path:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            if not s3_mode:
                try:
                    report_path.resolve(strict=False).relative_to(source.resolve())
                except (ValueError, OSError):
                    pass
                else:
                    raise CompactionError(
                        "JSONL report path must be outside the local source"
                    )
                try:
                    report_path.resolve(strict=False).relative_to(destination.resolve())
                except (ValueError, OSError):
                    pass
                else:
                    raise CompactionError(
                        "JSONL report path must be outside the local destination"
                    )
        if s3_mode:
            for name, default in (
                ("max_source_files", 1000),
                ("max_output_files", 256),
                ("max_input_bytes", 268435456),
                ("max_output_bytes", 536870912),
                ("max_list_pages", 32),
                ("max_task_requests", 4096),
                ("max_task_seconds", 900),
                ("memory_limit", "2GB"),
                ("temp_limit", "8GB"),
            ):
                if getattr(args, name) is None:
                    setattr(args, name, default)
            if args.max_task_seconds < 3:
                raise CompactionError("S3 task deadline must be at least 3 seconds")
            if args.max_task_requests < 12 or args.max_list_pages < 6:
                raise CompactionError(
                    "S3 task request/page limits are below the minimum fixed workflow"
                )
            s3_limits = (
                args.max_source_files,
                args.max_output_files,
                args.max_input_bytes,
                args.max_output_bytes,
                args.max_list_pages,
                args.max_task_requests,
                args.max_task_seconds,
            )
            if any(type(value) is not int or value <= 0 for value in s3_limits):
                raise CompactionError("All S3 task limits must be positive integers")
        else:
            if any(
                getattr(args, name) is not None
                for name in (
                    "max_source_files",
                    "max_output_files",
                    "max_input_bytes",
                    "max_output_bytes",
                    "max_list_pages",
                    "max_task_requests",
                    "max_task_seconds",
                    "memory_limit",
                    "temp_directory",
                    "temp_limit",
                )
            ):
                raise CompactionError(
                    "S3 resource options cannot be used in local mode; omit them"
                )
        tasks_completed = 0
        try:
            if s3_mode:
                session, client = s3_session(profile=args.profile, region=args.region)
                hour = start
                while hour < end:
                    hour_outcomes = []
                    if args.backfill_manifests:
                        out_bucket, out_prefix = s3_location(destination)
                        src_bucket, src_prefix = s3_location(source)
                        planned, output_keys = _backfill_s3_inventory(
                            client, out_bucket, out_prefix, hour
                        )
                        _, source_keys = _backfill_s3_inventory(
                            client, src_bucket, src_prefix, hour
                        )
                        print(
                            json.dumps(
                                {
                                    "hour": hour.isoformat(),
                                    "status": "blocked_no_durable_evidence"
                                    if source_keys
                                    else "blocked_source_absence_is_not_evidence",
                                    "output_objects_seen_not_schema_validated": len(
                                        output_keys
                                    ),
                                    "source_objects_present": len(source_keys),
                                    "families_with_output": sum(
                                        item["status"] == "merged" for item in planned
                                    ),
                                    "reason": (
                                        "S3 backfill needs receipts and inventory; "
                                        "listings alone are insufficient."
                                    ),
                                },
                                sort_keys=True,
                            )
                        )
                        hour += timedelta(hours=1)
                        continue
                    source_digest = (
                        source_inventory_digest(source, hour, client=client)
                        if args.finalize_manifests
                        else None
                    )
                    for family in sorted(set(args.families)):
                        task_started = time.monotonic()
                        stage = "inventory"
                        limits = TaskLimits(
                            max_files=args.max_source_files,
                            max_input_bytes=args.max_input_bytes,
                            max_output_bytes=args.max_output_bytes,
                            max_task_seconds=args.max_task_seconds,
                            max_list_pages=args.max_list_pages,
                            max_task_requests=args.max_task_requests,
                            max_output_files=args.max_output_files,
                            max_output_objects=args.max_output_files,
                        )
                        try:
                            result = compact_s3_hour(
                                client,
                                session,
                                source,
                                destination,
                                family,
                                hour,
                                limits,
                                args.target_size_bytes,
                                threads=args.threads,
                                metadata_concurrency=args.metadata_concurrency,
                                memory_limit=args.memory_limit,
                                temp_directory=args.temp_directory,
                                temp_limit=args.temp_limit,
                                profile=args.profile,
                                region=args.region,
                            )
                            if (
                                args.finalize_manifests
                                and result.get("status") == "skipped_existing"
                            ):
                                raise CompactionError(
                                    "Cannot finalize from skipped-existing output"
                                )
                            stage = "complete"
                        except Exception as exc:
                            _append_failure(
                                report_path,
                                exc,
                                family=family,
                                hour=hour,
                                stage=getattr(exc, "stage", stage),
                                started=task_started,
                                worker_id=args.worker_id,
                                credential_source=(
                                    f"profile:{args.profile}"
                                    if args.profile
                                    else "default-chain"
                                ),
                            )
                            raise
                        result["credential_source"] = (
                            f"profile:{args.profile}"
                            if args.profile
                            else "default-chain"
                        )
                        result["worker_id"] = args.worker_id
                        result["stage"] = stage
                        result["elapsed_seconds"] = round(
                            time.monotonic() - task_started, 3
                        )
                        if result.get("output_inventory"):
                            result["output_inventory"] = [
                                {"key": item} if isinstance(item, str) else item
                                for item in result["output_inventory"]
                            ]
                        if report_path:
                            append_jsonl(str(report_path), result)
                        tasks_completed += 1
                        hour_outcomes.append(result)
                    if args.finalize_manifests:
                        if (
                            source_inventory_digest(source, hour, client=client)
                            != source_digest
                        ):
                            raise CompactionError(
                                "Source inventory changed while the hour was compacted"
                            )
                        body = build_manifest(
                            hour,
                            args.run_id,
                            hour_outcomes,
                            source_inventory_digest=source_digest,
                        )
                        publish_local_manifest(destination, body, hour, client=client)
                    hour_outcomes = []
                    hour += timedelta(hours=1)
            else:
                with duckdb.connect(
                    ":memory:", config={"threads": args.threads}
                ) as conn:
                    hour = start
                    while hour < end:
                        if args.backfill_manifests:
                            body = _backfill_local_manifest(
                                conn, source, destination, hour
                            )
                            print(json.dumps(body, sort_keys=True))
                            hour += timedelta(hours=1)
                            continue
                        hour_outcomes = []
                        source_digest = (
                            source_inventory_digest(source, hour)
                            if args.finalize_manifests
                            else None
                        )
                        for family in sorted(set(args.families)):
                            task_started = time.monotonic()
                            try:
                                result = compact_local_hour(
                                    conn,
                                    source,
                                    destination,
                                    family,
                                    hour,
                                    target_size_bytes=args.target_size_bytes,
                                )
                                if (
                                    args.finalize_manifests
                                    and result.get("status") == "skipped_existing"
                                ):
                                    raise CompactionError(
                                        "Cannot finalize from skipped-existing output"
                                    )
                            except Exception as exc:
                                _append_failure(
                                    report_path,
                                    exc,
                                    family=family,
                                    hour=hour,
                                    stage=getattr(
                                        exc,
                                        "stage",
                                        "local_copy_or_readback"
                                        if "manual cleanup" in str(exc).lower()
                                        else "local_planning_or_validation",
                                    ),
                                    started=task_started,
                                    worker_id=args.worker_id,
                                    credential_source=None,
                                )
                                raise
                            if result.get("files"):
                                result["output_inventory"] = [
                                    str(
                                        Path(path)
                                        .resolve()
                                        .relative_to(destination.resolve())
                                    )
                                    for path in result["files"]
                                ]
                            if report_path:
                                result.update(
                                    {
                                        "stage": "complete",
                                        "elapsed_seconds": round(
                                            time.monotonic() - task_started, 3
                                        ),
                                        "worker_id": args.worker_id,
                                    }
                                )
                                append_jsonl(str(report_path), result)
                            tasks_completed += 1
                            hour_outcomes.append(result)
                        if args.finalize_manifests:
                            if source_inventory_digest(source, hour) != source_digest:
                                raise CompactionError(
                                    "Source inventory changed while processing hour"
                                )
                            body = build_manifest(
                                hour,
                                args.run_id,
                                hour_outcomes,
                                source_inventory_digest=source_digest,
                            )
                            publish_local_manifest(destination, body, hour)
                        hour += timedelta(hours=1)
        except Exception:
            raise
        print(json.dumps({"tasks_completed": tasks_completed}, sort_keys=True))
        return 0
    except Exception as exc:
        print(f"raw-sensor-compact: {exc}", file=sys.stderr)
        return 2


def _append_failure(
    report_path, exc, *, family, hour, stage, started, worker_id, credential_source
):
    if not report_path:
        return
    context = getattr(exc, "rc03_context", {})
    message = str(exc).lower()
    if "denied by configured credentials" in message or "accessdenied" in message:
        error_type = "S3PermissionDenied"
    elif "credential" in message or "access key" in message:
        error_type = "AwsCredentialResolutionError"
    elif "httpfs" in message:
        error_type = "DuckDBHttpfsUnavailable"
    else:
        error_type = type(exc).__name__
    append_jsonl(
        str(report_path),
        {
            "status": "task_failed",
            "error_type": error_type,
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "worker_id": worker_id,
            "credential_source": credential_source,
            "s3_access_denied": error_type == "S3PermissionDenied",
            "manual_cleanup_required": bool(
                context.get("manual_cleanup_required", False)
            ),
            "family": family,
            "dayPK": hour.strftime("%Y%m%d"),
            "hourPK": hour.strftime("%H"),
            "stage": stage,
            "copy_attempted": bool(context.get("copy_attempted", False)),
            **context,
        },
    )


if __name__ == "__main__":
    raise SystemExit(main())
