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
from .local_compaction import compact_local_hour
from .s3_compaction import (
    TaskLimits,
    append_jsonl,
    compact_s3_hour,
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
    return result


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
        if args.target_size_bytes <= 0:
            raise CompactionError("Target size must be positive")
        if not s3_mode and not source.is_dir():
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
                        if report_path:
                            append_jsonl(str(report_path), result)
                        tasks_completed += 1
                    hour += timedelta(hours=1)
            else:
                with duckdb.connect(
                    ":memory:", config={"threads": args.threads}
                ) as conn:
                    hour = start
                    while hour < end:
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
