#!/usr/bin/env python3
"""Bounded, receipt-backed S3-only raw-sensor compaction catch-up runner."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
UTC = dt.timezone.utc
V7_PINNED_COMMIT = "8e8bcfaf0e413288cf268ae9cd2b272c9829f2e0"
PINNED_COMMIT = V7_PINNED_COMMIT
PRIOR_PINNED_COMMIT = "f82b8ce7871e0affc9803574d80f850dae157466"
V6_RECEIPT_COMMIT = "22631c56db4d692cbe87691e655ab1420112b563"
REVIEWED_V6_MANIFEST_DIGEST = (
    "64ab2b524d64385c620d28e59ca9695045a3a6f5ad40a7d897acb9938bb02f1a"
)
REVIEWED_V6_CONFIG_FINGERPRINT = (
    "25f82907494d4c1c7e270735154a4944acdcfdda9f36c79bae77b07556aef2bb"
)
REVIEWED_V6_INVENTORY_DIGEST = (
    "165319dafafe3e6fb52413c5fc560b2b896605076d0ed5d3b1490145ea91c776"
)
PARENT_APPROVED_V7_CUTOFF = "2026-12-09T05:00:00Z"
V7_ATTEMPT = "catchup-20261125-v7-retry-20261209"
REVIEWED_V7_MANIFEST_DIGEST = (
    "dfe8fb3d89b4deffc2fc4182ba447486940bd425a2d2edf1c4f7e258a0b2ea19"
)
REVIEWED_V7_INVENTORY_DIGEST = (
    "8611d1c27c8bca006489a2741d0821e995ff5999f873d275d043a143a6d79350"
)
REVIEWED_V7_CONFIG_FINGERPRINT = (
    "46050f0bdd0a5491e9ae5f06242dd2000b5c148195a0e6c6703e6cb204b6dde5"
)
PRIOR_IO_SETTINGS = {
    "metadata_concurrency": 8,
    "async_threads": 16,
    "read_ahead_depth": -1,
}
LEGACY_RECEIPT_HASHES = {
    (
        "20261203T00",
        "catchup-20261125-v1",
    ): "eba287048a3e25259e3b352fb851c052142d2db9288425f2146be43cf91acbb9",
    (
        "20261203T01",
        "catchup-20261125-v1",
    ): "d3ad96e27ad5bb0a5a1d16d825af71d00580235d8b3748cae5b021c1bd708d48",
    (
        "20261203T04",
        "catchup-20261125-v1",
    ): "165e58856000e3f2983d9fa960059243cf3036b04c0941cb969bac527931ad7b",
}
VERIFIED_PRIOR_QUALIFICATION = {
    ("tune4", "catchup-20261125-v2"): {
        "run_id": "catchup-20261125-v2-tune4-b394ecd202",
        "canonical_sha256": "f937bca7b5dda90ed3f7e1c01cc4f19e7c0f7c3576f2cdecab00d25558462e8e",
    },
    ("tune8", "catchup-20261125-v2"): {
        "run_id": "catchup-20261125-v2-tune8-68727f4d51",
        "canonical_sha256": "689ee53a771e948ee409d85c495524faba47a3bd886b8ddcc2540e35ca1ee075",
    },
}
PINNED_BRANCH = "feature/raw-sensor-compaction-revisited"
TASK_TIMEOUT = 3600
GRACE = 15
REPORT_ARTIFACT_MAX_BYTES = 64 * 1024**2
REPORT_UPLOAD_MAX_BYTES = 256 * 1024**2
MEMORY = "2GB"
SPILL = "2GB"
THREADS = 2
PRIOR_SETTINGS = {
    "threads": 4,
    "memory": "4GB",
    "spill": "4GB",
    "target_size_bytes": 128 * 1024**2,
    "profile": "default",
}
METADATA_CONCURRENCY = 8
TARGET = 128 * 1024**2
ACTIVE: set[subprocess.Popen] = set()
LOCK = threading.Lock()
STOP_REQUESTED = threading.Event()


def digest(value) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def redact_secrets(value) -> str:
    text = str(value)
    for pattern, replacement in (
        (r"(?i)(AKIA|ASIA)[A-Z0-9]{12,}", "[REDACTED_ACCESS_KEY]"),
        (
            r"(?i)(aws_access_key_id|aws_secret_access_key|aws_session_token|secret_access_key|session_token|token|password)(\s*[=:]\s*)[^\s,;]+",
            r"\1\2[REDACTED]",
        ),
        (r"(?i)(KEY_ID|SECRET|SESSION_TOKEN)\s+'[^']*'", r"\1 '[REDACTED]'"),
        (
            r"(?i)(X-Amz-(?:Credential|Signature|Security-Token)=)[^&\s]+",
            r"\1[REDACTED]",
        ),
        (r"(?i)(AWSAccessKeyId=)[^&\s]+", r"\1[REDACTED]"),
        (
            r"(?i)(Authorization:\s*(?:Bearer|AWS4-HMAC-SHA256)\s+)[^\s,;]+",
            r"\1[REDACTED]",
        ),
        (r"(?i)(\bBearer\s+)[A-Za-z0-9._~+/-]+=*", r"\1[REDACTED]"),
        (r"arn:aws(?:-us-gov|-cn)?:iam::\d{12}:[^\s'\"]+", "[REDACTED_IAM_ARN]"),
        (r"\b\d{12}\b", "[REDACTED_ACCOUNT_ID]"),
    ):
        text = re.sub(pattern, replacement, text)
    return text


def safe_text(value) -> str:
    return redact_secrets(value)[:2000]


def s3_error_summary(exc):
    """Keep actionable, bounded S3 API diagnostics without persisting raw errors."""
    response = getattr(exc, "response", {}) or {}
    error = response.get("Error", {}) if isinstance(response, dict) else {}
    metadata = (
        response.get("ResponseMetadata", {}) if isinstance(response, dict) else {}
    )
    operation = getattr(exc, "operation_name", None)
    fields = [type(exc).__name__]
    if operation:
        fields.append(f"operation={operation}")
    if error.get("Code"):
        fields.append(f"code={error['Code']}")
    if metadata.get("HTTPStatusCode") is not None:
        fields.append(f"http_status={metadata['HTTPStatusCode']}")
    if error.get("Message"):
        message = str(error["Message"])
        message = re.sub(r"(?i)s3://[^\s,'\"]+", "[S3_URI]", message)
        message = re.sub(
            r"(?i)\b(bucket|key|host|endpoint|resource)(\s*[=:]\s*)[^\s,;]+",
            r"\1\2[REDACTED]",
            message,
        )
        message = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "[ADDRESS]", message)
        message = safe_text(message)[:240]
        fields.append(f"message={message}")
    return safe_text(" ".join(fields))


def verify_report_path(path, cfg, run_id, task):
    target = Path(path).resolve()
    root = Path(cfg["repo"]).resolve()
    spill = Path(cfg["spill_directory"]).resolve()
    if (
        root == target
        or root in target.parents
        or spill == target
        or spill in target.parents
    ):
        raise ValueError("report output may not overlap repository or spill storage")
    if (
        f"{run_id}-{task['date']}-h{task['hour']:02d}.jsonl" != target.name
        or target.suffix != ".jsonl"
    ):
        raise ValueError("report output must use the unique run/task JSONL path")
    return target


def verify_task_log_path(path, cfg, run_id, task):
    target = Path(path).resolve()
    root = Path(cfg["repo"]).resolve()
    spill = Path(cfg["spill_directory"]).resolve()
    if (
        root == target
        or root in target.parents
        or spill == target
        or spill in target.parents
    ):
        raise ValueError("task log may not overlap repository or spill storage")
    if target.name != f"{run_id}-{task['date']}-h{task['hour']:02d}.log":
        raise ValueError("task log must use the unique run/task path")
    return target


def sanitize_log(path):
    text = Path(path).read_text(encoding="utf-8", errors="replace")
    safe = "\n".join(redact_secrets(line) for line in text.splitlines())
    Path(path).write_text(safe + "\n", encoding="utf-8")


def verify_workdir(path, cfg):
    target = Path(path).resolve()
    repo = Path(cfg["repo"]).resolve()
    spill = Path(cfg["spill_directory"]).resolve()
    for protected in (repo, spill):
        if (
            target == protected
            or target in protected.parents
            or protected in target.parents
        ):
            raise ValueError(
                "work directory must be disjoint from the repository and spill storage"
            )
    return target


def write_json(path: Path, value, *, exclusive=False):
    path.parent.mkdir(parents=True, exist_ok=True)
    mode = "x" if exclusive else "w"
    with path.open(mode, encoding="utf-8") as stream:
        json.dump(value, stream, sort_keys=True, separators=(",", ":"))
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def append_jsonl(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def load_config(path: Path) -> dict:
    cfg = json.loads(path.read_text())
    required = {
        "bucket",
        "region",
        "raw_root",
        "destination_root",
        "first_date",
        "end_exclusive_utc",
        "repo",
        "spill_directory",
        "expected_commit",
        "expected_branch",
        "profile",
        "attempt_id",
        "state_prefix",
        "results_prefix",
        "quiet_buffer_hours",
        "limits",
    }
    optional = {"boundary_tolerance_seconds"} if cfg.get("attempt_id", "").startswith("cp-") else set()
    if set(cfg) - optional != required:
        raise ValueError("config has missing or unknown fields")
    if "boundary_tolerance_seconds" in cfg and (
        type(cfg["boundary_tolerance_seconds"]) is not int
        or cfg["boundary_tolerance_seconds"] not in {0, 5}
    ):
        raise ValueError("boundary tolerance must be 0 or the approved 5 seconds")
    if any(
        not isinstance(cfg[key], str)
        for key in (
            "bucket",
            "region",
            "raw_root",
            "destination_root",
            "first_date",
            "repo",
            "spill_directory",
            "expected_commit",
            "expected_branch",
            "profile",
            "attempt_id",
            "state_prefix",
            "results_prefix",
        )
    ):
        raise ValueError("all non-null configuration fields must be strings")
    if cfg["bucket"].startswith("FILL_") or not re.fullmatch(
        r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", cfg["bucket"]
    ):
        raise ValueError("parent must set a valid bucket name")
    if cfg["profile"] != "default" or cfg["region"] != "us-east-1":
        raise ValueError("catch-up requires AWS profile default and region us-east-1")
    if cfg["expected_branch"] != PINNED_BRANCH or not re.fullmatch(
        r"[0-9a-f]{40}", cfg["expected_commit"]
    ):
        raise ValueError(
            "expected source pin must be a full git HEAD on the approved branch"
        )
    validate_continuation_identity(cfg)
    if (
        cfg["raw_root"] != "acme/acme5/20261125/raw_sensor"
        or cfg["destination_root"] != "acme/acme5/20261125/compacted"
    ):
        raise ValueError(
            "roots must be the explicitly approved canonical raw/compacted pair"
        )
    for k in ("raw_root", "destination_root", "state_prefix", "results_prefix"):
        v = cfg[k]
        if (
            not isinstance(v, str)
            or not v
            or v.startswith("/")
            or any(x in {"", ".", ".."} for x in v.split("/"))
        ):
            raise ValueError(f"invalid {k} S3 prefix")
    if (
        cfg["state_prefix"] == cfg["results_prefix"]
        or cfg["state_prefix"].startswith(cfg["results_prefix"] + "/")
        or cfg["results_prefix"].startswith(cfg["state_prefix"] + "/")
    ):
        raise ValueError("state and results prefixes must be disjoint")
    operational_roots = (
        "acme/acme5/20261125/raw_sensor",
        "acme/acme5/20261125/compacted",
    )
    for prefix in (cfg["state_prefix"], cfg["results_prefix"]):
        if any(
            prefix == root
            or prefix.startswith(root + "/")
            or root.startswith(prefix + "/")
            for root in operational_roots
        ):
            raise ValueError(
                "state/results prefixes must be disjoint from canonical raw/compacted roots"
            )
    if not re.fullmatch(r"[A-Za-z0-9._-]{3,100}", cfg["attempt_id"]):
        raise ValueError("attempt_id must be a unique simple identifier")
    first = date_value(cfg["first_date"])
    if first != dt.date(2026, 11, 25):
        raise ValueError("first_date must be 2026-11-25")
    if cfg["end_exclusive_utc"] is not None:
        if not isinstance(cfg["end_exclusive_utc"], str):
            raise ValueError("end_exclusive_utc must be null or a UTC-hour string")
        cutoff = hour_value(cfg["end_exclusive_utc"])
        if cutoff.date() < first:
            raise ValueError("cutoff precedes first_date")
        if cutoff > dt.datetime.now(UTC).replace(minute=0, second=0, microsecond=0):
            raise ValueError("fixed cutoff may not be in the future")
    if type(cfg["quiet_buffer_hours"]) is not int or cfg["quiet_buffer_hours"] != 0:
        raise ValueError(
            "catch-up continuation uses an explicit fixed cutoff and requires quiet_buffer_hours=0"
        )
    limits = cfg["limits"]
    if not isinstance(limits, dict):
        raise ValueError("limits must be an object")
    expected_limits = {
        "inventory_objects",
        "inventory_pages",
        "inventory_seconds",
        "tuning_hours_per_cohort",
        "tuning_total_seconds",
        "catchup_total_seconds",
        "max_files_per_hour",
        "max_bytes_per_hour",
        "max_output_bytes_per_hour",
        "max_output_files_per_hour",
        "max_requests_per_hour",
    }
    if set(limits) != expected_limits or any(
        type(x) is not int or x <= 0 for x in limits.values()
    ):
        raise ValueError(
            "limits must contain the exact positive integer bounds in the template"
        )
    if (
        limits["inventory_objects"] > 2_000_000
        or limits["inventory_pages"] > 10_000
        or limits["inventory_seconds"] > 900
    ):
        raise ValueError(
            "inventory bounds may not exceed 2M objects, 10K pages, or 900 seconds"
        )
    if (
        limits["tuning_hours_per_cohort"] != 8
        or limits["tuning_total_seconds"] != 10800
        or limits["catchup_total_seconds"] > 3600
    ):
        raise ValueError(
            "tuning/catch-up limits must remain 8 hours/cohort, 90 minutes per tuning stage, and at most one catch-up hour per batch"
        )
    ceilings = {
        "max_files_per_hour": 40_000,
        "max_bytes_per_hour": 40 * 1024**3,
        "max_output_bytes_per_hour": 160 * 1024**3,
        "max_output_files_per_hour": 8192,
        "max_requests_per_hour": 320_512,
    }
    if any(limits[name] > maximum for name, maximum in ceilings.items()):
        raise ValueError(
            "per-hour admission and compactor request limits may not exceed the approved hard ceilings"
        )
    repo = Path(cfg["repo"])
    if (
        not repo.is_absolute()
        or not (
            repo / "extras/raw-sensor-compact/src/raw_sensor_compact/contracts.py"
        ).is_file()
        or not (
            repo / "extras/raw-sensor-compact/src/raw_sensor_compact/cli.py"
        ).is_file()
    ):
        raise ValueError("repo must point to the pinned PyUtil checkout")
    spill = Path(cfg["spill_directory"])
    if (
        not spill.is_absolute()
        or spill == repo
        or repo in spill.parents
        or spill in repo.parents
    ):
        raise ValueError("spill_directory must be absolute and outside the repository")
    return cfg


def date_value(value: str) -> dt.date:
    return dt.date.fromisoformat(value)


def hour_value(value: str) -> dt.datetime:
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if (
        parsed.tzinfo is None
        or parsed.utcoffset() != dt.timedelta(0)
        or parsed.minute
        or parsed.second
        or parsed.microsecond
    ):
        raise ValueError("cutoff must be an explicit whole UTC hour")
    return parsed.astimezone(UTC)


def validate_continuation_identity(cfg):
    attempt = cfg.get("attempt_id")
    if (
        not isinstance(attempt, str)
        or attempt.startswith("FILL_")
        or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{2,99}", attempt)
        or re.search(r"(?:^|[-._])(?:legacy|v[1-7])(?:$|[-._])", attempt, re.I)
    ):
        raise ValueError(
            "attempt_id must be a new unique simple identifier, not legacy or v1-v7"
        )
    value = cfg.get("end_exclusive_utc")
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:00:00Z", value
    ):
        raise ValueError("cutoff must be an explicit frozen whole UTC hour ending in Z")
    cutoff = hour_value(value)
    if cutoff < hour_value(PARENT_APPROVED_V7_CUTOFF):
        raise ValueError("cutoff may not precede the reviewed v7 cutoff")
    if cutoff > dt.datetime.now(UTC).replace(minute=0, second=0, microsecond=0):
        raise ValueError("fixed cutoff may not be in the future")


def runtime_env(cfg: dict) -> dict:
    env = os.environ.copy()
    for key in list(env):
        if (
            key.startswith("AWS_")
            or key.startswith("DUCKDB_AWS_")
            or key == "BOTO_CONFIG"
        ):
            env.pop(key, None)
    env.update(
        {
            "AWS_CONFIG_FILE": str(HERE / "aws-config"),
            "AWS_REGION": cfg["region"],
            "AWS_DEFAULT_REGION": cfg["region"],
            "PYTHONPATH": str(Path(cfg["repo"]) / "extras/raw-sensor-compact/src"),
        }
    )
    return env


def prepare_process_env(cfg):
    for key in list(os.environ):
        if (
            key.startswith("AWS_")
            or key.startswith("DUCKDB_AWS_")
            or key == "BOTO_CONFIG"
        ):
            os.environ.pop(key, None)
    os.environ.update(
        {
            "AWS_CONFIG_FILE": str(HERE / "aws-config"),
            "AWS_REGION": cfg["region"],
            "AWS_DEFAULT_REGION": cfg["region"],
        }
    )


def s3_client(cfg):
    import boto3
    from botocore.config import Config

    session = boto3.Session(profile_name="default", region_name=cfg["region"])
    credentials = session.get_credentials()
    if credentials is None or credentials.method != "shared-credentials-file":
        raise RuntimeError(
            "default profile must resolve static shared-credentials-file credentials"
        )
    client = session.client(
        "s3",
        config=Config(
            connect_timeout=5,
            read_timeout=30,
            retries={"total_max_attempts": 3, "mode": "standard"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    return session, client, credentials.method


def compactor_contract(cfg):
    root = Path(cfg["repo"]).resolve()
    info = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    ).stdout.strip()
    branch = subprocess.run(
        ["git", "-C", str(root), "branch", "--show-current"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    ).stdout.strip()
    status = subprocess.run(
        ["git", "-C", str(root), "status", "--porcelain", "--untracked-files=no"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    ).stdout
    if info != cfg["expected_commit"] or branch != cfg["expected_branch"] or status:
        raise RuntimeError(
            "repository must match exact configured commit/branch with clean tracked tree"
        )
    src = root / "extras/raw-sensor-compact/src"
    if not Path(__file__).resolve().is_relative_to(src.resolve()):
        raise RuntimeError(
            "catch-up must run from the configured source checkout, not another installed package"
        )
    from raw_sensor_compact.contracts import CONTRACT_DIGEST, CONTRACT_ID, FAMILIES

    return {
        "commit": info,
        "branch": branch,
        "contract_id": CONTRACT_ID,
        "contract_digest": CONTRACT_DIGEST,
        "families": sorted(FAMILIES),
    }


class BoundedLister:
    def __init__(self, client, page_limit, object_limit, deadline):
        self.client = client
        self.page_limit = page_limit
        self.object_limit = object_limit
        self.deadline = deadline
        self.pages = 0
        self.objects = 0
        self.prefixes = 0

    def list(self, bucket, prefix, delimiter=None):
        token = None
        contents = []
        prefixes = []
        while True:
            if time.monotonic() > self.deadline:
                raise TimeoutError(
                    "inventory wall-clock bound reached; no run manifest written"
                )
            if self.pages >= self.page_limit:
                raise RuntimeError(
                    "inventory page bound reached; no partial plan is runnable"
                )
            args = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
            if delimiter:
                args["Delimiter"] = delimiter
            if token:
                args["ContinuationToken"] = token
            page = self.client.list_objects_v2(**args)
            self.pages += 1
            contents.extend(page.get("Contents", []))
            prefixes.extend(x["Prefix"] for x in page.get("CommonPrefixes", []))
            self.objects += len(page.get("Contents", []))
            self.prefixes += len(page.get("CommonPrefixes", []))
            if self.objects + self.prefixes > self.object_limit:
                raise RuntimeError(
                    "inventory object/prefix bound reached; no partial plan is runnable"
                )
            if not page.get("IsTruncated"):
                break
            token = page.get("NextContinuationToken")
            if not token:
                raise RuntimeError("truncated S3 listing omitted continuation token")
        return contents, prefixes


def inventory(
    cfg, client, *, now=None, end_override=None, lister=None, start_exclusive_utc=None
):
    if end_override is not None and cfg.get("end_exclusive_utc") is not None:
        raise ValueError(
            "an explicit cutoff belongs either in config or on inventory --end, not both"
        )
    if end_override is not None:
        hour_value(end_override)
    catalog = compactor_contract(cfg)
    from raw_sensor_compact.contracts import FAMILIES

    now = now or dt.datetime.now(UTC)
    fixed_cutoff = end_override or cfg["end_exclusive_utc"]
    cutoff = (
        hour_value(fixed_cutoff)
        if fixed_cutoff
        else (now - dt.timedelta(hours=cfg["quiet_buffer_hours"])).replace(
            minute=0, second=0, microsecond=0
        )
    )
    if cutoff > now.replace(minute=0, second=0, microsecond=0):
        raise ValueError("inventory cutoff may not be in the future")
    first = date_value(cfg["first_date"])
    end_date = cutoff.date()
    start_cutoff = hour_value(start_exclusive_utc) if start_exclusive_utc else None
    if start_cutoff and start_cutoff >= cutoff:
        raise ValueError(
            "incremental inventory cutoff must extend beyond the saved cutoff"
        )
    if lister is None:
        deadline = time.monotonic() + cfg["limits"]["inventory_seconds"]
        lister = BoundedLister(
            client,
            cfg["limits"]["inventory_pages"],
            cfg["limits"]["inventory_objects"],
            deadline,
        )
    families = set(FAMILIES)
    task_map = {}
    unknown = []
    recent = []
    boundary_arrivals = []
    blocked_hours = {}
    raw_root = cfg["raw_root"].rstrip("/")
    destination = cfg["destination_root"].rstrip("/")
    if start_cutoff:
        # The frozen inventory established the catalogue. Refresh only shallow
        # family route names here (no raw objects), then probe appended UTC days.
        root_objects, family_prefixes = lister.list(
            cfg["bucket"], raw_root + "/", delimiter="/"
        )
        if root_objects:
            unknown.append(
                {
                    "route": "<objects-at-raw-root>",
                    "reason": "unpartitioned objects under canonical raw root; not dispatched",
                    "count": len(root_objects),
                }
            )
        names = {p.rstrip("/").rsplit("/", 1)[-1] for p in family_prefixes}
    else:
        root_objects, family_prefixes = lister.list(
            cfg["bucket"], raw_root + "/", delimiter="/"
        )
        if root_objects:
            unknown.append(
                {
                    "route": "<objects-at-raw-root>",
                    "reason": "unpartitioned objects under canonical raw root; not dispatched",
                    "count": len(root_objects),
                }
            )
        names = {p.rstrip("/").rsplit("/", 1)[-1] for p in family_prefixes}
    for name in sorted(names - families):
        unknown.append(
            {
                "route": name,
                "reason": "unknown family route under canonical raw root; not dispatched",
            }
        )
    discovered = []
    for family in sorted(names & families):
        if start_cutoff:
            start_day = start_cutoff.date()
            day_prefixes = [
                f"{raw_root}/{family}/dayPK={day:%Y%m%d}/"
                for day in (
                    start_day + dt.timedelta(days=n)
                    for n in range((end_date - start_day).days + 1)
                )
            ]
        else:
            family_objects, day_prefixes = lister.list(
                cfg["bucket"], f"{raw_root}/{family}/", delimiter="/"
            )
            if family_objects:
                unknown.append(
                    {
                        "family": family,
                        "route": "<objects-without-dayPK>",
                        "reason": "unpartitioned family objects; not dispatched",
                        "count": len(family_objects),
                    }
                )
        for day_prefix in day_prefixes:
            marker = day_prefix.rstrip("/").rsplit("/", 1)[-1]
            match = re.fullmatch(r"dayPK=(\d{8})", marker)
            if not match:
                unknown.append(
                    {
                        "family": family,
                        "route": marker,
                        "reason": "unknown route under family",
                    }
                )
                continue
            try:
                day_date = dt.datetime.strptime(match.group(1), "%Y%m%d").date()
                if day_date.strftime("%Y%m%d") != match.group(1):
                    raise ValueError("noncanonical dayPK")
            except ValueError:
                unknown.append(
                    {"family": family, "route": marker, "reason": "invalid event date"}
                )
                continue
            if (
                day_date < first
                or day_date > end_date
                or (start_cutoff and day_date < start_cutoff.date())
            ):
                continue
            day_objects, hour_prefixes = lister.list(
                cfg["bucket"], day_prefix, delimiter="/"
            )
            if day_objects:
                unknown.append(
                    {
                        "family": family,
                        "route": marker + "/<objects-without-hourPK>",
                        "reason": "unpartitioned objects under event day",
                    }
                )
                continue
            discovered.append((family, day_date, day_prefix, hour_prefixes))
    daily = {}
    for family, date, _day_prefix, hour_prefixes in discovered:
        day = date.strftime("%Y%m%d")
        for hour_prefix in hour_prefixes:
            hour_marker = hour_prefix.rstrip("/").rsplit("/", 1)[-1]
            if not re.fullmatch(r"hourPK=(?:0[0-9]|1[0-9]|2[0-3])", hour_marker):
                unknown.append(
                    {
                        "date": day,
                        "family": family,
                        "route": hour_marker,
                        "reason": "unexpected route under event day",
                    }
                )
                continue
            hour = int(hour_marker[7:])
            hour_end = dt.datetime.combine(date, dt.time(hour), UTC) + dt.timedelta(
                hours=1
            )
            if hour_end > cutoff or (start_cutoff and hour_end <= start_cutoff):
                continue
            files, nested = lister.list(cfg["bucket"], hour_prefix, delimiter="/")
            task_id = f"{day}T{hour:02d}"
            for route in nested:
                rel = route[len(hour_prefix) :].rstrip("/")
                if family == "raw_process_conn_incr" and rel in {
                    "protoPK=tcp",
                    "protoPK=udp",
                }:
                    nested_files, nested_prefixes = lister.list(cfg["bucket"], route)
                    if nested_prefixes:
                        unknown.append(
                            {
                                "date": day,
                                "family": family,
                                "hour": hour,
                                "route": rel,
                                "reason": "recursive network prefixes exceed the supported single protocol directory",
                            }
                        )
                        blocked_hours[task_id] = (
                            "recursive network prefixes exceed supported layout"
                        )
                    if any(
                        not x.get("Key", "").startswith(route)
                        or not x.get("Key", "").lower().endswith(".parquet")
                        or any(
                            part in {"", ".", ".."}
                            for part in x["Key"][len(route) :].split("/")
                        )
                        for x in nested_files
                    ):
                        unknown.append(
                            {
                                "date": day,
                                "family": family,
                                "hour": hour,
                                "route": rel,
                                "reason": "invalid network nested object route",
                            }
                        )
                        blocked_hours[task_id] = "invalid network nested object route"
                    files.extend(nested_files)
                    if not nested_files:
                        unknown.append(
                            {
                                "date": day,
                                "family": family,
                                "hour": hour,
                                "route": rel,
                                "reason": "network protocol prefix has no input objects",
                            }
                        )
                        blocked_hours[task_id] = "empty network protocol route"
                else:
                    unknown.append(
                        {
                            "date": day,
                            "family": family,
                            "hour": hour,
                            "route": rel,
                            "reason": "unsupported nested source layout",
                        }
                    )
                    blocked_hours[task_id] = "unsupported nested source layout"
            if any(not x.get("Key", "").lower().endswith(".parquet") for x in files):
                unknown.append(
                    {
                        "date": day,
                        "family": family,
                        "hour": hour,
                        "reason": "non-Parquet object under source hour; hour blocked",
                    }
                )
                blocked_hours[task_id] = "non-Parquet source object"
            files = [x for x in files if x.get("Key", "").lower().endswith(".parquet")]
            valid = []
            for item in files:
                key = item.get("Key", "")
                size = item.get("Size")
                etag = item.get("ETag")
                lm = item.get("LastModified")
                if (
                    not key.startswith(hour_prefix)
                    or type(size) is not int
                    or size < 0
                    or not etag
                    or lm is None
                ):
                    raise RuntimeError(
                        f"incomplete source identity in inventory for {day}/{family}/{hour:02d}"
                    )
                rel = key[len(hour_prefix) :]
                parts = rel.split("/")
                if family == "raw_process_conn_incr":
                    if (
                        len(parts) < 2
                        or parts[0] not in {"protoPK=tcp", "protoPK=udp"}
                        or any(x in {"", ".", ".."} for x in parts)
                    ):
                        unknown.append(
                            {
                                "date": day,
                                "family": family,
                                "hour": hour,
                                "route": rel,
                                "reason": "invalid network nested layout",
                            }
                        )
                        blocked_hours[task_id] = "invalid network nested layout"
                        continue
                elif len(parts) != 1 or any(x in {"", ".", ".."} for x in parts):
                    unknown.append(
                        {
                            "date": day,
                            "family": family,
                            "hour": hour,
                            "route": rel,
                            "reason": "unsupported nested source layout",
                        }
                    )
                    blocked_hours[task_id] = "unsupported nested source layout"
                    continue
                lm = lm.astimezone(UTC) if lm.tzinfo else lm.replace(tzinfo=UTC)
                valid.append(
                    {
                        "key": key,
                        "size": size,
                        "etag": etag,
                        "last_modified": lm.isoformat().replace("+00:00", "Z"),
                    }
                )
            if not valid:
                continue
            valid.sort(key=lambda x: x["key"])
            task = task_map.setdefault(
                task_id,
                {
                    "date": day,
                    "hour": hour,
                    "source_root": raw_root,
                    "destination_root": destination,
                    "families": {},
                },
            )
            task["families"][family] = {
                "objects": valid,
                "files": len(valid),
                "bytes": sum(x["size"] for x in valid),
                "digest": digest(valid),
            }
            daily.setdefault(
                day, {"files": 0, "bytes": 0, "hours": set(), "families": {}}
            )
            family_day = daily[day]["families"].setdefault(
                family, {"files": 0, "bytes": 0}
            )
            family_day["files"] += len(valid)
            family_day["bytes"] += sum(x["size"] for x in valid)
            daily[day]["files"] += len(valid)
            daily[day]["bytes"] += sum(x["size"] for x in valid)
            daily[day]["hours"].add(hour)
            tolerance = cfg.get("boundary_tolerance_seconds", 0)
            admission = hour_end + dt.timedelta(seconds=tolerance) if tolerance else cutoff
            for obj in valid:
                modified = dt.datetime.fromisoformat(obj["last_modified"].replace("Z", "+00:00"))
                if tolerance and modified > hour_end:
                    boundary_arrivals.append({"task_id": task_id, "family": family,
                        "key": obj["key"], "size": obj["size"], "last_modified": obj["last_modified"],
                        "hour_end": hour_end.isoformat().replace("+00:00", "Z"),
                        "delay_seconds": (modified - hour_end).total_seconds(),
                        "accepted": modified <= admission})
            if any(dt.datetime.fromisoformat(x["last_modified"].replace("Z", "+00:00")) > admission for x in valid):
                recent.append(task_id)
    limits = cfg["limits"]
    eligible = []
    blocked = {}
    for task_id, task in sorted(task_map.items()):
        if task_id in blocked_hours:
            blocked[task_id] = blocked_hours[task_id]
            continue
        if task_id in recent:
            blocked[task_id] = (
                "source LastModified exceeds partition close + 5-second tolerance"
                if cfg.get("boundary_tolerance_seconds") else
                "source LastModified is newer than frozen exclusive cutoff"
            )
            continue
        n = sum(v["files"] for v in task["families"].values())
        b = sum(v["bytes"] for v in task["families"].values())
        if n > limits["max_files_per_hour"] or b > limits["max_bytes_per_hour"]:
            blocked[task_id] = "hour exceeds configured admission object/byte cap"
            continue
        task["source_files"] = n
        task["source_bytes"] = b
        task["cutoff_exclusive_utc"] = cutoff.isoformat().replace("+00:00", "Z")
        if cfg.get("boundary_tolerance_seconds"):
            end = dt.datetime.strptime(task_id, "%Y%m%dT%H").replace(tzinfo=UTC) + dt.timedelta(hours=1)
            task["source_admission_deadline_utc"] = (end + dt.timedelta(seconds=cfg["boundary_tolerance_seconds"])).isoformat().replace("+00:00", "Z")
        task["source_digest"] = digest(
            {f: v["digest"] for f, v in sorted(task["families"].items())}
        )
        eligible.append(task)
    blocked.update(blocked_hours)
    return {
        "schema": "catchup-inventory-v1",
        "boundary_arrivals": boundary_arrivals,
        "attempt_id": cfg["attempt_id"],
        "bucket": cfg["bucket"],
        "raw_root": raw_root,
        "destination_root": destination,
        "first_date": first.isoformat(),
        "cutoff_exclusive_utc": cutoff.isoformat().replace("+00:00", "Z"),
        "cutoff_source": "explicit fixed UTC cutoff"
        if fixed_cutoff
        else "floor(UTC now); quiet buffer disabled for v6",
        "quiet_buffer_hours": cfg["quiet_buffer_hours"],
        "catalog": catalog,
        "listing_pages": lister.pages,
        "listed_objects": lister.objects,
        "tasks": eligible,
        "observed_source_families": [
            {"date": task["date"], "hour": task["hour"], "family": family}
            for task in sorted(
                task_map.values(), key=lambda item: (item["date"], item["hour"])
            )
            for family in sorted(task["families"])
        ],
        "blocked": blocked,
        "unknown_routes": unknown,
        "daily_growth": {
            d: {
                "files": v["files"],
                "bytes": v["bytes"],
                "observed_hours": len(v["hours"]),
                "families": v["families"],
            }
            for d, v in sorted(daily.items())
        },
        "inventory_digest": digest(eligible),
        "created_utc": now.isoformat().replace("+00:00", "Z"),
    }


def add_eta(manifest, markers):
    catchup_scope = set(manifest.get("catchup_tasks", []))
    remaining = [
        t
        for t in manifest["tasks"]
        if t.get("state") == "pending"
        and f"{t['date']}T{t['hour']:02d}" in catchup_scope
    ]
    total_files = sum(t["source_files"] for t in remaining)
    total_bytes = sum(t["source_bytes"] for t in remaining)
    family_mix = {}
    for task in remaining:
        for family, values in task.get("families", {}).items():
            row = family_mix.setdefault(family, {"files": 0, "bytes": 0})
            row["files"] += values["files"]
            row["bytes"] += values["bytes"]
    estimates = estimated_catchup(manifest, list(markers.values()))
    manifest["catchup_eta"] = {
        **estimates,
        "remaining_hours": len(remaining),
        "remaining_source_files": total_files,
        "remaining_input_bytes": total_bytes,
        "remaining_family_mix": family_mix,
    }


def task_output_prefix(task, family):
    return f"{task['destination_root']}/{family}/dayPK={task['date']}/hourPK={task['hour']:02d}/"


def output_inventory(client, cfg, task, lister=None, snapshot=None):
    outputs = {}
    total_objects = 0
    total_bytes = 0
    total_pages = 0
    output_families = set(task["families"]) | set(
        task.get("output_families", task["families"])
    )
    snapshot_hour = (
        (snapshot or {}).get(f"{task['date']}T{task['hour']:02d}", {})
        if snapshot is not None
        else None
    )
    if snapshot is not None and snapshot_hour is None:
        snapshot_hour = {}
    for family in sorted(output_families):
        prefix = task_output_prefix(task, family)
        token = None
        items = []
        pages = 0
        while True:
            if snapshot_hour is not None:
                page_contents = snapshot_hour.get(family, [])
                nested = []
                page = {
                    "Contents": [
                        {
                            "Key": row["key"],
                            "Size": row["size"],
                            "ETag": row["etag"],
                            "LastModified": dt.datetime.fromisoformat(
                                row["last_modified"].replace("Z", "+00:00")
                            ),
                        }
                        for row in page_contents
                    ],
                    "IsTruncated": False,
                }
            elif lister is not None:
                page_contents, nested = lister.list(
                    cfg["bucket"], prefix, delimiter="/"
                )
                if nested:
                    raise RuntimeError(
                        "nested destination output route is outside the receipt contract"
                    )
                page = {"Contents": page_contents, "IsTruncated": False}
            else:
                args = {"Bucket": cfg["bucket"], "Prefix": prefix, "MaxKeys": 1000}
                if token:
                    args["ContinuationToken"] = token
                page = client.list_objects_v2(**args)
            pages += 1
            total_pages += 1
            page_budget = (
                (cfg["limits"]["max_output_files_per_hour"] + 999) // 1000
            ) * len(output_families) + 2
            if total_pages > page_budget:
                raise RuntimeError(
                    "destination output listing exceeds the configured hour-wide page budget"
                )
            for item in page.get("Contents", []):
                key = item.get("Key", "")
                size = item.get("Size")
                if (
                    not key.startswith(prefix)
                    or not key.lower().endswith(".parquet")
                    or type(size) is not int
                    or size < 0
                ):
                    raise RuntimeError(
                        f"unexpected/non-Parquet object beneath destination hour {task['date']}/{task['hour']:02d}/{family}"
                    )
                if len(key[len(prefix) :].split("/")) != 1:
                    raise RuntimeError(
                        "nested destination output layout is not a valid completed hour shard"
                    )
                lm = item.get("LastModified")
                if not item.get("ETag") or lm is None:
                    raise RuntimeError(
                        "destination listing omitted immutable object identity"
                    )
                if lm.tzinfo is None:
                    lm = lm.replace(tzinfo=UTC)
                items.append(
                    {
                        "key": key,
                        "size": size,
                        "etag": item.get("ETag"),
                        "last_modified": lm.astimezone(UTC)
                        .isoformat()
                        .replace("+00:00", "Z"),
                    }
                )
                total_objects += 1
                total_bytes += size
                if total_objects > cfg["limits"]["max_output_files_per_hour"]:
                    raise RuntimeError(
                        "destination output object count exceeds configured per-hour bound"
                    )
                if total_bytes > cfg["limits"]["max_output_bytes_per_hour"]:
                    raise RuntimeError(
                        "destination output bytes exceed configured per-hour bound"
                    )
                if total_bytes > max(
                    256 * 1024**2, task.get("source_bytes", 0) * 4 + 128 * 1024**2
                ):
                    raise RuntimeError(
                        "destination output exceeds task-specific expansion admission bound"
                    )
            if not page.get("IsTruncated"):
                break
            token = page.get("NextContinuationToken")
            if not token:
                raise RuntimeError(
                    "truncated destination output listing omitted continuation token"
                )
        items.sort(key=lambda x: x["key"])
        outputs[family] = items
    return outputs


def bounded_output_inventory(client, cfg, task, snapshot=None):
    deadline = time.monotonic() + cfg["limits"]["inventory_seconds"]
    lister = BoundedLister(
        client,
        cfg["limits"]["inventory_pages"],
        cfg["limits"]["inventory_objects"],
        deadline,
    )
    return output_inventory(client, cfg, task, lister, snapshot)


def bounded_hour_output_inventory(client, cfg, task):
    deadline = time.monotonic() + cfg["limits"]["inventory_seconds"]
    lister = BoundedLister(
        client,
        cfg["limits"]["inventory_pages"],
        cfg["limits"]["inventory_objects"],
        deadline,
    )
    return output_inventory(client, cfg, task, lister)


def unexpected_destination_families(
    client, cfg, task, catalog_families, cache=None, lister=None
):
    present = []
    deadline = time.monotonic() + cfg["limits"]["inventory_seconds"]
    bounded = (
        BoundedLister(
            client,
            cfg["limits"]["inventory_pages"],
            cfg["limits"]["inventory_objects"],
            deadline,
        )
        if lister is None
        else lister
    )
    for family in sorted(set(catalog_families) - set(task["families"])):
        cache_key = (task["date"], family)
        if cache is not None and cache_key in cache:
            hours = cache[cache_key]
        else:
            prefix = f"{task['destination_root']}/{family}/"
            objects, day_prefixes = bounded.list(cfg["bucket"], prefix, delimiter="/")
            hours = {"<unpartitioned>": {"<unpartitioned>"}} if objects else {}
            for day_prefix in day_prefixes:
                day = day_prefix.rstrip("/").rsplit("/", 1)[-1]
                day_objects, hour_prefixes = bounded.list(
                    cfg["bucket"], day_prefix, delimiter="/"
                )
                hours[day] = {p.rstrip("/").rsplit("/", 1)[-1] for p in hour_prefixes}
                if day_objects:
                    hours[day].add("<unpartitioned>")
            if cache is not None:
                cache[cache_key] = hours
        if (
            "<unpartitioned>" in hours
            or f"hourPK={task['hour']:02d}" in hours.get(task["date"], set())
            or "<unpartitioned>" in hours.get(task["date"], set())
        ):
            present.append(family)
    return present


def assert_no_destination_siblings(client, cfg, task, catalog_families):
    lister = BoundedLister(
        client,
        cfg["limits"]["inventory_pages"],
        cfg["limits"]["inventory_objects"],
        time.monotonic() + cfg["limits"]["inventory_seconds"],
    )
    for family in sorted(set(catalog_families) - set(task["families"])):
        prefix = f"{task['destination_root']}/{family}/dayPK={task['date']}/hourPK={task['hour']:02d}/"
        objects, nested = lister.list(cfg["bucket"], prefix, delimiter="/")
        if objects or nested:
            raise RuntimeError(
                f"destination output exists for absent source family {family}"
            )


def receipt_key(cfg, task):
    return f"{cfg['state_prefix'].rstrip('/')}/receipts/{task['date']}/hour-{task['hour']:02d}.json"


def attempt_state_prefix(cfg):
    return f"{cfg['state_prefix'].rstrip('/')}/attempts/{cfg['attempt_id']}"


def get_optional(client, bucket, key):
    try:
        response = client.get_object(Bucket=bucket, Key=key)
    except Exception as exc:
        response = getattr(exc, "response", {}) or {}
        code = (response.get("Error", {}) or {}).get("Code")
        status = (response.get("ResponseMetadata", {}) or {}).get("HTTPStatusCode")
        if code in {"NoSuchKey", "404", "NotFound"} or status == 404:
            return None
        raise
    body = response["Body"]
    try:
        return json.loads(body.read())
    finally:
        body.close()


def verify_receipt(
    client, cfg, catalog, task, outputs=None, check_siblings=True, receipt=None
):
    value = (
        receipt
        if receipt is not None
        else get_optional(client, cfg["bucket"], receipt_key(cfg, task))
    )
    if value is None:
        return False, "no success receipt"
    origin_attempt = value.get("attempt_id")
    if (
        value.get("schema") != "catchup-success-v1"
        or not isinstance(origin_attempt, str)
        or not re.fullmatch(r"[A-Za-z0-9._-]{3,100}", origin_attempt)
        or value.get("task_id") != f"{task['date']}T{task['hour']:02d}"
    ):
        return False, "receipt schema/origin attempt/task differs"
    if (
        value.get("source_digest") != task.get("source_digest")
        or value.get("contract_digest") != catalog["contract_digest"]
        or value.get("contract_id") != catalog["contract_id"]
    ):
        return False, "source digest or schema contract changed"
    expected_source = {
        f: {
            "digest": task["families"][f]["digest"],
            "files": task["families"][f]["files"],
            "bytes": task["families"][f]["bytes"],
            "objects": task["families"][f]["objects"],
        }
        for f in sorted(task["families"])
    }
    if value.get("source_identity") != expected_source:
        return False, "receipt source object identity differs"
    settings = value.get("settings")
    current_settings = {
        "threads": THREADS,
        "memory": MEMORY,
        "spill": SPILL,
        "target_size_bytes": TARGET,
        "profile": "default",
    }
    origin_commit = value.get("implementation_commit")
    current_io = {
        "metadata_concurrency": METADATA_CONCURRENCY,
        "async_threads": 16,
        "read_ahead_depth": -1,
    }
    io_settings = value.get("io_settings")
    prior_profile_origin = (
        settings == PRIOR_SETTINGS
        and io_settings == PRIOR_IO_SETTINGS
        and origin_commit == PRIOR_PINNED_COMMIT
    )
    v6_settings = {
        "threads": 2,
        "memory": "2GB",
        "spill": "2GB",
        "target_size_bytes": TARGET,
        "profile": "default",
    }
    v6_origin = (
        origin_attempt == "catchup-20261125-v6-20261208"
        and settings == v6_settings
        and io_settings == current_io
        and origin_commit == V6_RECEIPT_COMMIT
    )
    v7_origin = (
        origin_attempt == V7_ATTEMPT
        and settings == current_settings
        and io_settings == current_io
        and origin_commit == V7_PINNED_COMMIT
    )
    current_origin = (
        origin_attempt == cfg.get("attempt_id")
        and settings == current_settings
        and io_settings == current_io
        and origin_commit == cfg["expected_commit"]
    )
    bound_metadata = catalog.get("baseline_receipt_origins", {}).get(
        f"{task['date']}T{task['hour']:02d}"
    )
    bound_origin = (
        catalog.get("baseline_receipts", {}).get(f"{task['date']}T{task['hour']:02d}")
        == digest(value)
        and settings == current_settings
        and io_settings == current_io
        and (
            bound_metadata
            == {"attempt_id": origin_attempt, "implementation_commit": origin_commit}
            if bound_metadata is not None
            else origin_commit == V7_PINNED_COMMIT
        )
    )
    if origin_attempt == "catchup-20261125-v6-20261208" and not v6_origin:
        return (
            False,
            "v6 receipt attempt is not backed by the exact reviewed v6 profile and pin",
        )
    if origin_attempt == V7_ATTEMPT and not v7_origin:
        return (
            False,
            "v7 receipt attempt is not backed by the exact reviewed v7 profile and pin",
        )
    if origin_attempt == cfg.get("attempt_id") and not current_origin:
        return (
            False,
            "current attempt receipt does not match this candidate's profile and source pin",
        )
    task_id = f"{task['date']}T{task['hour']:02d}"
    legacy_origin = (
        origin_attempt == "catchup-20261125-v1"
        and task_id in {"20261203T00", "20261203T01", "20261203T04"}
        and "implementation_commit" not in value
        and "io_settings" not in value
        and settings == PRIOR_SETTINGS
        and LEGACY_RECEIPT_HASHES.get((task_id, origin_attempt)) == digest(value)
    )
    if not (
        prior_profile_origin
        or v6_origin
        or v7_origin
        or current_origin
        or bound_origin
        or legacy_origin
    ):
        return (
            False,
            "receipt does not match a verified prior profile/config/pin, reviewed v6 identity, current candidate, or exact legacy allowlist",
        )
    if value.get("outputs_digest") != digest(value.get("outputs")):
        return False, "receipt output digest is internally inconsistent"
    if (
        not isinstance(value.get("results"), dict)
        or set(value["results"]) != set(task["families"])
        or not isinstance(value.get("outputs"), dict)
        or set(value["outputs"]) != set(catalog["families"])
    ):
        return False, "per-family completion evidence differs from current input scope"
    for family, record in value["results"].items():
        if (
            record.get("family") != family
            or record.get("stage") != "complete"
            or record.get("credential_source") != "profile:default"
            or record.get("status") not in {"merged", "empty"}
            or record.get("contract_id") != catalog["contract_id"]
            or record.get("contract_digest") != catalog["contract_digest"]
            or record.get("dayPK") != task["date"]
            or str(record.get("hourPK")) != f"{task['hour']:02d}"
        ):
            return False, "per-family receipt evidence is invalid"
        source = task["families"][family]
        if record.get("status") == "empty":
            if source["files"] != 0:
                return False, "receipt reports empty for a non-empty inventoried family"
            if value.get("outputs", {}).get(family):
                return False, "empty family has receipt-backed destination shards"
            if record.get("output_files", 0) != 0 or record.get("output_bytes", 0) != 0:
                return False, "empty family report claims destination output"
        elif (
            record.get("source_files") != source["files"]
            or record.get("source_bytes") != source["bytes"]
        ):
            return (
                False,
                "receipt family report does not match the frozen source inventory",
            )
        if record.get("status") == "merged":
            family_outputs = value.get("outputs", {}).get(family, [])
            if record.get("output_files") != len(family_outputs) or record.get(
                "output_bytes"
            ) != sum(item.get("size", -1) for item in family_outputs):
                return (
                    False,
                    "receipt family report does not match its output inventory",
                )
    receipt_task = {**task, "output_families": catalog["families"]}
    current = (
        outputs
        if outputs is not None
        else bounded_output_inventory(client, cfg, receipt_task)
    )
    full_current = {family: current.get(family, []) for family in catalog["families"]}
    if (
        value.get("outputs_digest") != digest(full_current)
        or value.get("outputs") != full_current
    ):
        return False, "destination output differs from receipt"
    if check_siblings:
        try:
            assert_no_destination_siblings(client, cfg, task, catalog["families"])
        except Exception:
            return (
                False,
                "destination output exists for a family absent from source scope",
            )
    return True, "verified receipt and unchanged outputs"


def tuning_cohorts(tasks, hours_per_cohort=8):
    """Select recent/heavy hours and balance two deterministic disjoint cohorts."""
    if not tasks:
        return []
    latest = max(t["date"] for t in tasks)
    latest_date = dt.datetime.strptime(latest, "%Y%m%d").date()
    recent_floor = (latest_date - dt.timedelta(days=6)).strftime("%Y%m%d")
    recent = [t for t in tasks if t["date"] >= recent_floor] or list(tasks)
    max_files = max(1, max(t["source_files"] for t in recent))
    max_bytes = max(1, max(t["source_bytes"] for t in recent))
    recent.sort(
        key=lambda t: (
            -(t["source_files"] / max_files + t["source_bytes"] / max_bytes),
            -int(t["date"] + f"{t['hour']:02d}"),
        )
    )
    selected = recent[: 2 * hours_per_cohort]
    max_files = max(1, max(t["source_files"] for t in selected))
    max_bytes = max(1, max(t["source_bytes"] for t in selected))
    cohorts = [
        {"tasks": [], "files": 0, "bytes": 0},
        {"tasks": [], "files": 0, "bytes": 0},
    ]
    if len(selected) < 2 * hours_per_cohort:
        for task in selected[:hours_per_cohort]:
            cohorts[0]["tasks"].append(f"{task['date']}T{task['hour']:02d}")
            cohorts[0]["files"] += task["source_files"]
            cohorts[0]["bytes"] += task["source_bytes"]
        cohorts[0]["tasks"].sort(
            key=lambda value: (value.split("T")[0], int(value.split("T")[1]))
        )
        return cohorts
    ordered = sorted(
        selected,
        key=lambda t: (
            -(t["source_files"] / max_files + t["source_bytes"] / max_bytes),
            t["date"],
            t["hour"],
        ),
    )
    for task in ordered:
        available = [c for c in cohorts if len(c["tasks"]) < hours_per_cohort]
        cohort = min(
            available,
            key=lambda c: (
                c["files"] / max_files + c["bytes"] / max_bytes,
                len(c["tasks"]),
                c["tasks"],
            ),
        )
        cohort["tasks"].append(f"{task['date']}T{task['hour']:02d}")
        cohort["files"] += task["source_files"]
        cohort["bytes"] += task["source_bytes"]
    for cohort in cohorts:
        cohort["tasks"].sort(
            key=lambda value: (value.split("T")[0], int(value.split("T")[1]))
        )
    return cohorts


def inspect_destinations(
    client,
    cfg,
    catalog,
    manifest,
    lister=None,
    output_snapshot=None,
    receipt_cache=None,
):
    for task in manifest["tasks"]:
        task["output_families"] = catalog["families"]
        outputs = output_inventory(client, cfg, task, lister, output_snapshot)
        task["_inventory_outputs"] = outputs
        present = [fam for fam, files in outputs.items() if files]
        unexpected = [
            family
            for family in outputs
            if outputs[family] and family not in task["families"]
        ]
        if unexpected:
            task["state"] = "blocked_existing_output"
            task["state_reason"] = (
                "destination output exists for families absent from source inventory: "
                + ",".join(sorted(unexpected))
            )
        elif present:
            ok, reason = verify_receipt(
                client,
                cfg,
                catalog,
                task,
                outputs,
                check_siblings=output_snapshot is None,
            )
            task["state"] = "complete" if ok else "blocked_existing_output"
            task["state_reason"] = reason
        else:
            if manifest.get("source_inventory_reuse"):
                task["state"] = "pending"
                task["state_reason"] = (
                    "destination output absent; prior receipt not applicable"
                )
                continue
            key = (task["date"], task["hour"])
            prior_receipt = (
                (receipt_cache or {}).get(key) if receipt_cache is not None else None
            )
            if receipt_cache is not None and key not in receipt_cache:
                prior_receipt = get_optional(
                    client, cfg["bucket"], receipt_key(cfg, task)
                )
                receipt_cache[key] = prior_receipt
            elif receipt_cache is None:
                prior_receipt = get_optional(
                    client, cfg["bucket"], receipt_key(cfg, task)
                )
            if prior_receipt is not None:
                task["state"] = "blocked_receipt_without_output"
                task["state_reason"] = (
                    "existing success receipt but destination output is absent"
                )
            else:
                task["state"] = "pending"
                task["state_reason"] = "no destination output"
    return manifest


def audit_destination_routes(client, cfg, catalog_families, source_tasks, lister, *, interval=None):
    """Build one bounded snapshot of existing output routes and shard identities."""
    root = cfg["destination_root"].rstrip("/") + "/"
    root_objects, family_prefixes = lister.list(cfg["bucket"], root, delimiter="/")
    result = {
        "unpartitioned_objects": len(root_objects),
        "unpartitioned_examples": [o["Key"] for o in root_objects[:5]],
        "unknown_families": [],
        "invalid_routes": [],
        "orphan_hours": [],
        "outputs": {},
        "destination_route_count": 0,
    }
    result["destination_route_count"] += len(root_objects) + len(family_prefixes)
    known = set(catalog_families)
    source = {
        (t["date"], t["hour"], family) for t in source_tasks for family in t["families"]
    }
    for family_prefix in family_prefixes:
        family = family_prefix.rstrip("/").rsplit("/", 1)[-1]
        if family not in known:
            result["unknown_families"].append(family)
            continue
        if interval:
            start, end = map(hour_value, interval)
            day_objects = []
            day_prefixes = [
                f"{family_prefix}dayPK={start.date() + dt.timedelta(days=n):%Y%m%d}/"
                for n in range((end.date() - start.date()).days + 1)
            ]
        else:
            day_objects, day_prefixes = lister.list(
                cfg["bucket"], family_prefix, delimiter="/"
            )
        result["destination_route_count"] += len(day_objects) + len(day_prefixes)
        if day_objects:
            result["invalid_routes"].append(
                {"family": family, "route": "<objects-without-dayPK>"}
            )
        for day_prefix in day_prefixes:
            day_marker = day_prefix.rstrip("/").rsplit("/", 1)[-1]
            match = re.fullmatch(r"dayPK=(\d{8})", day_marker)
            if not match:
                result["invalid_routes"].append({"family": family, "route": day_marker})
                continue
            try:
                parsed_day = dt.datetime.strptime(match.group(1), "%Y%m%d")
                if parsed_day.strftime("%Y%m%d") != match.group(1):
                    raise ValueError("noncanonical dayPK")
                day = parsed_day.strftime("%Y%m%d")
            except ValueError:
                result["invalid_routes"].append({"family": family, "route": day_marker})
                continue
            day_objects, hour_prefixes = lister.list(
                cfg["bucket"], day_prefix, delimiter="/"
            )
            result["destination_route_count"] += len(day_objects) + len(hour_prefixes)
            if day_objects:
                result["invalid_routes"].append(
                    {"family": family, "date": day, "route": "<objects-without-hourPK>"}
                )
            for hour_prefix in hour_prefixes:
                hour_marker = hour_prefix.rstrip("/").rsplit("/", 1)[-1]
                if not re.fullmatch(r"hourPK=(?:0[0-9]|1[0-9]|2[0-3])", hour_marker):
                    result["invalid_routes"].append(
                        {"family": family, "date": day, "route": hour_marker}
                    )
                    continue
                hour = int(hour_marker[7:])
                if interval:
                    timestamp = dt.datetime.strptime(f"{day}T{hour:02d}", "%Y%m%dT%H").replace(tzinfo=UTC)
                    if not start <= timestamp < end:
                        continue
                objects, nested = lister.list(cfg["bucket"], hour_prefix, delimiter="/")
                result["destination_route_count"] += len(objects) + len(nested)
                if (
                    result["destination_route_count"]
                    > cfg["limits"]["inventory_objects"]
                ):
                    raise RuntimeError(
                        "destination route snapshot exceeds configured inventory object bound"
                    )
                if nested:
                    result["invalid_routes"].append(
                        {
                            "family": family,
                            "date": day,
                            "hour": hour,
                            "route": "<nested-destination-hour>",
                        }
                    )
                rows = []
                for item in objects:
                    key = item.get("Key", "")
                    size = item.get("Size")
                    lm = item.get("LastModified")
                    if (
                        not key.startswith(hour_prefix)
                        or not key.lower().endswith(".parquet")
                        or type(size) is not int
                        or size < 0
                        or not item.get("ETag")
                        or lm is None
                        or len(key[len(hour_prefix) :].split("/")) != 1
                    ):
                        result["invalid_routes"].append(
                            {
                                "family": family,
                                "date": day,
                                "hour": hour,
                                "route": "<invalid-destination-object>",
                            }
                        )
                        continue
                    if lm.tzinfo is None:
                        lm = lm.replace(tzinfo=UTC)
                    rows.append(
                        {
                            "key": key,
                            "size": size,
                            "etag": item["ETag"],
                            "last_modified": lm.astimezone(UTC)
                            .isoformat()
                            .replace("+00:00", "Z"),
                        }
                    )
                rows.sort(key=lambda row: row["key"])
                if rows:
                    result["outputs"].setdefault(f"{day}T{hour:02d}", {})[family] = rows
                if (objects or nested) and (day, hour, family) not in source:
                    result["orphan_hours"].append(
                        {
                            "family": family,
                            "date": day,
                            "hour": hour,
                            "objects": len(objects),
                            "nested_prefixes": len(nested),
                            "reason": "destination hour has no matching inventoried source family/receipt",
                        }
                    )
    result["unknown_families"] = sorted(set(result["unknown_families"]))
    result["invalid_routes"].sort(
        key=lambda row: (
            row.get("family", ""),
            row.get("date", ""),
            row.get("route", ""),
        )
    )
    result["orphan_hours"].sort(
        key=lambda row: (row["date"], row["hour"], row["family"])
    )
    return result


def bounded_destination_lister(client, cfg):
    return BoundedLister(
        client,
        cfg["limits"]["inventory_pages"],
        cfg["limits"]["inventory_objects"],
        time.monotonic() + cfg["limits"]["inventory_seconds"],
    )


def day_growth_summary(manifest):
    daily = manifest.get("daily_growth", {})
    total_files = sum(v["files"] for v in daily.values())
    total_bytes = sum(v["bytes"] for v in daily.values())
    family_totals = {}
    for day in daily.values():
        for family, values in day.get("families", {}).items():
            aggregate = family_totals.setdefault(family, {"files": 0, "bytes": 0})
            aggregate["files"] += values["files"]
            aggregate["bytes"] += values["bytes"]
    days = len(daily)
    return {
        "days_with_sources": days,
        "total_source_files": total_files,
        "total_source_bytes": total_bytes,
        "mean_files_per_observed_day": round(total_files / days, 1) if days else 0,
        "mean_bytes_per_observed_day": round(total_bytes / days, 1) if days else 0,
        "family_totals": family_totals,
        "note": "Descriptive daily totals, not an elapsed-time ETA; growth and family mix vary by day.",
    }


def estimated_catchup(manifest, cohort_markers):
    """Aggregate normalized measured throughput; expose family-mix uncertainty."""
    selected = {}
    for marker in cohort_markers:
        summary = marker.get("resource_summary", {})
        seconds = summary.get("wall_seconds", 0)
        files = summary.get("completed_source_files", 0)
        size = summary.get("completed_input_bytes", 0)
        if (
            marker.get("state") == "completed"
            and seconds > 0
            and files > 0
            and summary.get("completed_hours", 0) >= 8
            and summary.get("completed_hours") == len(marker.get("completed", []))
        ):
            selected[marker.get("stage")] = (
                files / seconds,
                size / seconds if size > 0 else None,
            )
    remaining = [
        t
        for t in manifest["tasks"]
        if t.get("state") == "pending"
        and f"{t['date']}T{t['hour']:02d}" in manifest.get("catchup_tasks", [])
    ]
    total_files = sum(t["source_files"] for t in remaining)
    total_bytes = sum(t["source_bytes"] for t in remaining)
    family_mix = {}
    for task in remaining:
        for family, values in task.get("families", {}).items():
            row = family_mix.setdefault(family, {"files": 0, "bytes": 0})
            row["files"] += values["files"]
            row["bytes"] += values["bytes"]
    out = {
        "remaining_hours": len(remaining),
        "remaining_source_files": total_files,
        "remaining_input_bytes": total_bytes,
        "remaining_family_mix": family_mix,
        "basis": "measured cohort total throughput normalized by source files and bytes; estimates are separate indicators, not a guarantee",
    }
    estimates = []
    for stage, (files_s, bytes_s) in selected.items():
        ftime = total_files / files_s
        btime = total_bytes / bytes_s if bytes_s else None
        estimates.append(
            {
                "cohort": stage,
                "files_per_second": round(files_s, 3),
                "bytes_per_second": round(bytes_s, 1) if bytes_s else None,
                "file_normalized_seconds": round(ftime, 1),
                "byte_normalized_seconds": round(btime, 1)
                if btime is not None
                else None,
                "uncertainty": "cohort family mix and hour sizes may differ from remaining backlog",
            }
        )
    out["cohorts"] = estimates
    out["estimates"] = [
        {
            "cohort": x["cohort"],
            "files_normalized_seconds": x["file_normalized_seconds"],
            "bytes_normalized_seconds": x["byte_normalized_seconds"],
            "uncertainty": x["uncertainty"],
        }
        for x in estimates
    ]
    return out


def inventory_fingerprint(cfg):
    # Bind operational inventory state to the accepted source pin, attempt,
    # scope, cutoff, and limits.
    if cfg["attempt_id"].startswith("cp-"):
        # Checkpoint configs are portable; machine-local scratch is not identity.
        cfg = {k: v for k, v in cfg.items() if k not in {"repo", "spill_directory"}}
    return digest(cfg)


def config_fingerprint(cfg):
    return inventory_fingerprint(cfg)


def _validate_v6_inventory_manifest(doc):
    saved = doc.get("manifest_digest")
    if not saved or saved != digest(
        {k: v for k, v in doc.items() if k != "manifest_digest"}
    ):
        raise RuntimeError("saved inventory manifest digest differs")
    if saved != REVIEWED_V6_MANIFEST_DIGEST:
        raise RuntimeError("saved inventory is not the exact reviewed v6 manifest")
    if doc.get("schema") != "catchup-inventory-v1":
        raise RuntimeError("unsupported saved inventory schema")
    tasks = doc.get("tasks")
    if not isinstance(tasks, list) or len(tasks) != 314:
        raise RuntimeError(
            "frozen continuation inventory must contain exactly 314 tasks"
        )
    task_ids = [f"{t.get('date')}T{t.get('hour'):02d}" for t in tasks]
    if task_ids != sorted(set(task_ids)):
        raise RuntimeError(
            "frozen continuation inventory task IDs are not unique and ordered"
        )
    if doc.get("cutoff_exclusive_utc") != "2026-12-08T21:00:00Z":
        raise RuntimeError("frozen continuation inventory cutoff differs")
    if doc.get("attempt_id") != "catchup-20261125-v6-20261208":
        raise RuntimeError("frozen continuation inventory attempt identity differs")
    if doc.get("config_fingerprint") != REVIEWED_V6_CONFIG_FINGERPRINT:
        raise RuntimeError("frozen continuation inventory config fingerprint differs")
    # The reviewed operational v6 manifest was enriched after source inventory
    # creation and carries its independently reviewed source-inventory digest.
    if doc.get("inventory_digest") != REVIEWED_V6_INVENTORY_DIGEST:
        raise RuntimeError("frozen continuation source inventory digest differs")
    for task in tasks:
        for field in (
            "date",
            "hour",
            "source_root",
            "destination_root",
            "families",
            "source_files",
            "source_bytes",
            "cutoff_exclusive_utc",
            "source_digest",
        ):
            if field not in task:
                raise RuntimeError(f"frozen source task is missing {field}")
        if task["cutoff_exclusive_utc"] not in {
            "2026-12-07T00:00:00Z",
            "2026-12-08T21:00:00Z",
        }:
            raise RuntimeError(
                "frozen source task cutoff is outside the reviewed v2/v6 boundary"
            )
        if (
            task["source_root"] != doc["raw_root"]
            or task["destination_root"] != doc["destination_root"]
        ):
            raise RuntimeError("frozen source task roots differ from manifest scope")
        if task["source_digest"] != digest(
            {f: v["digest"] for f, v in sorted(task["families"].items())}
        ):
            raise RuntimeError("frozen source task digest is internally inconsistent")
        if task.get("output_families") != doc["catalog"].get("families"):
            raise RuntimeError(
                "frozen task output family scope differs from reviewed catalog"
            )
        for family, identity in task["families"].items():
            objects = identity.get("objects")
            if (
                not isinstance(objects, list)
                or identity.get("files") != len(objects)
                or identity.get("bytes") != sum(o.get("size", -1) for o in objects)
                or identity.get("digest") != digest(objects)
            ):
                raise RuntimeError(
                    f"frozen source family identity is inconsistent: {family}"
                )
    if (
        sum(t["cutoff_exclusive_utc"] == "2026-12-07T00:00:00Z" for t in tasks) != 269
        or sum(t["cutoff_exclusive_utc"] == "2026-12-08T21:00:00Z" for t in tasks) != 45
    ):
        raise RuntimeError(
            "frozen source task cutoff partition differs from reviewed 269+45 inventory"
        )
    reuse = doc.get("source_inventory_reuse", {})
    if (
        reuse.get("origin_attempt") != "catchup-20261125-v2"
        or reuse.get("origin_cutoff_exclusive_utc") != "2026-12-07T00:00:00Z"
        or reuse.get("origin_manifest_digest")
        != "8dc09b094ae503c29fe47d340284a791f0f614dba448f3fd0efd26afde74810f"
    ):
        raise RuntimeError(
            "frozen continuation inventory does not identify the reviewed v2 source inventory"
        )
    qualification = doc.get("inherited_qualification", {})
    if set(qualification) != {"tune4", "tune8"}:
        raise RuntimeError(
            "frozen continuation inventory lacks inherited v2 tuning qualification"
        )
    for stage in ("tune4", "tune8"):
        trusted = VERIFIED_PRIOR_QUALIFICATION[(stage, "catchup-20261125-v2")]
        marker = qualification[stage]
        if (
            marker.get("attempt_id") != "catchup-20261125-v2"
            or marker.get("run_id") != trusted["run_id"]
            or digest(marker) != trusted["canonical_sha256"]
        ):
            raise RuntimeError(
                f"frozen {stage} qualification differs from reviewed v2 evidence"
            )
    return doc


def validate_inherited_qualification(doc):
    qualification = doc.get("inherited_qualification", {})
    if set(qualification) != {"tune4", "tune8"}:
        raise RuntimeError("continuation lacks inherited v2 tuning qualification")
    for stage in ("tune4", "tune8"):
        trusted = VERIFIED_PRIOR_QUALIFICATION[(stage, "catchup-20261125-v2")]
        marker = qualification[stage]
        if (
            marker.get("attempt_id") != "catchup-20261125-v2"
            or marker.get("run_id") != trusted["run_id"]
            or digest(marker) != trusted["canonical_sha256"]
        ):
            raise RuntimeError(
                f"inherited {stage} qualification differs from reviewed v2 evidence"
            )


def _validate_inventory_manifest(doc):
    # Compatibility is restricted to the two exact reviewed baselines. No
    # caller-supplied hashes, arbitrary chains, or synthetic production trust.
    if doc.get("attempt_id") != V7_ATTEMPT:
        return _validate_v6_inventory_manifest(doc)
    saved = doc.get("manifest_digest")
    if saved != digest({k: v for k, v in doc.items() if k != "manifest_digest"}):
        raise RuntimeError("saved inventory manifest digest differs")
    if saved != REVIEWED_V7_MANIFEST_DIGEST:
        raise RuntimeError("saved inventory is not the exact reviewed v7 manifest")
    if (
        doc.get("schema") != "catchup-inventory-v1"
        or doc.get("cutoff_exclusive_utc") != PARENT_APPROVED_V7_CUTOFF
        or doc.get("config_fingerprint") != REVIEWED_V7_CONFIG_FINGERPRINT
        or doc.get("inventory_digest") != REVIEWED_V7_INVENTORY_DIGEST
        or doc.get("catalog", {}).get("commit") != V7_PINNED_COMMIT
    ):
        raise RuntimeError(
            "reviewed v7 scope, fingerprint, source digest or pin differs"
        )
    tasks = doc.get("tasks", [])
    if len(tasks) != 322:
        raise RuntimeError("reviewed v7 inventory must contain exactly 322 tasks")
    ids = [f"{t['date']}T{t['hour']:02d}" for t in tasks]
    if ids != sorted(set(ids)):
        raise RuntimeError("reviewed v7 task IDs must be ordered and unique")
    reuse = doc.get("source_inventory_reuse", {})
    if (
        reuse.get("origin_attempt") != "catchup-20261125-v6-20261208"
        or reuse.get("origin_manifest_digest") != REVIEWED_V6_MANIFEST_DIGEST
        or reuse.get("origin_cutoff_exclusive_utc") != "2026-12-08T21:00:00Z"
    ):
        raise RuntimeError("reviewed v7 inherited v6 origin differs")
    expected_counts = {
        "2026-12-07T00:00:00Z": 269,
        "2026-12-08T21:00:00Z": 45,
        PARENT_APPROVED_V7_CUTOFF: 8,
    }
    if any(
        sum(t["cutoff_exclusive_utc"] == cutoff for t in tasks) != count
        for cutoff, count in expected_counts.items()
    ):
        raise RuntimeError("reviewed v7 source cutoff partition differs")
    for task in tasks:
        if (
            task["source_root"] != doc["raw_root"]
            or task["destination_root"] != doc["destination_root"]
            or task.get("output_families") != doc["catalog"]["families"]
            or task["source_digest"]
            != digest({f: v["digest"] for f, v in sorted(task["families"].items())})
        ):
            raise RuntimeError("reviewed v7 task identity differs")
        for identity in task["families"].values():
            objects = identity["objects"]
            if (
                identity["files"] != len(objects)
                or identity["bytes"] != sum(o["size"] for o in objects)
                or identity["digest"] != digest(objects)
            ):
                raise RuntimeError("reviewed v7 source object identity differs")
        if task["source_files"] != sum(
            v["files"] for v in task["families"].values()
        ) or task["source_bytes"] != sum(v["bytes"] for v in task["families"].values()):
            raise RuntimeError("reviewed v7 task source accounting differs")
    validate_inherited_qualification(doc)
    return doc


def migrate_frozen_inventory(cfg, path, client=None, lister=None):
    """Reuse an exact reviewed baseline; list only its bounded new interval."""
    doc = json.loads(Path(path).read_text())
    baseline_report = None
    if doc.get("attempt_id") not in {V7_ATTEMPT, "catchup-20261125-v6-20261208"}:
        if client is None:
            raise RuntimeError(
                "unreviewed attempt identity; regular continuation requires current baseline verification"
            )
        from . import regular

        doc, baseline_report = regular.verified_baseline(cfg, path, client)
        if cfg["attempt_id"] == doc["attempt_id"]:
            raise ValueError("new round requires a new attempt")
    else:
        _validate_inventory_manifest(doc)
    reviewed_cutoff = doc["cutoff_exclusive_utc"]
    requested_cutoff = cfg.get("end_exclusive_utc")
    if requested_cutoff is None:
        raise RuntimeError("continuation requires a frozen configured UTC-hour cutoff")
    new_cutoff = hour_value(requested_cutoff)
    old_cutoff = hour_value(reviewed_cutoff)
    if doc.get("bucket") != cfg["bucket"]:
        raise RuntimeError("frozen inventory bucket differs")
    if new_cutoff < old_cutoff:
        raise RuntimeError(
            "configured cutoff may not precede the immutable reviewed baseline cutoff"
        )
    if new_cutoff > dt.datetime.now(UTC).replace(minute=0, second=0, microsecond=0):
        raise RuntimeError(
            "configured cutoff is later than the latest complete UTC hour"
        )
    for field in ("bucket", "raw_root", "destination_root", "first_date"):
        expected = cfg[field]
        if doc.get(field) != expected:
            raise RuntimeError(f"frozen inventory {field} differs")
    catalog = compactor_contract(cfg)
    for field in ("contract_id", "contract_digest", "families"):
        if doc["catalog"].get(field) != catalog[field]:
            raise RuntimeError("saved schema contract differs")
    saved_digest = doc["manifest_digest"]
    origin_attempt = doc["attempt_id"]
    source_count = len(doc["tasks"])
    if baseline_report is not None:
        from . import regular

        baseline = {
            "attempt_id": origin_attempt,
            "manifest_digest": saved_digest,
            "inventory_digest": doc["inventory_digest"],
            "cutoff_exclusive_utc": reviewed_cutoff,
            "source_identity_digest": regular.c.digest(regular.sources(doc)),
            "task_ids": [regular.task_id(t) for t in doc["tasks"]],
            "census": baseline_report,
        }
        catalog = {
            **catalog,
            "baseline_receipts": {
                r["task_id"]: r["receipt_digest"] for r in baseline_report["tasks"]
            },
        }
        catalog["baseline_receipt_origins"] = {}
        for task in doc["tasks"]:
            receipt = get_optional(client, cfg["bucket"], receipt_key(cfg, task))
            tid = regular.task_id(task)
            if receipt is None or digest(receipt) != catalog["baseline_receipts"][tid]:
                raise ValueError("baseline receipt changed after verified census")
            catalog["baseline_receipt_origins"][tid] = {
                "attempt_id": receipt["attempt_id"],
                "implementation_commit": receipt.get("implementation_commit"),
            }
        if new_cutoff <= old_cutoff:
            raise ValueError("regular continuation cutoff must advance")
    appended = []
    incremental_blocked = {}
    incremental_unknown = []
    incremental_observed = []
    incremental_pages = 0
    incremental_objects = 0
    if new_cutoff > old_cutoff:
        if client is None or lister is None:
            raise RuntimeError(
                "cutoff extension requires an injected bounded source lister"
            )
        pages_before = lister.pages
        objects_before = lister.objects
        extension = inventory(
            cfg, client, lister=lister, start_exclusive_utc=reviewed_cutoff
        )
        if extension["cutoff_exclusive_utc"] != requested_cutoff:
            raise RuntimeError(
                "incremental inventory did not use the requested frozen cutoff"
            )
        if extension.get("unknown_routes"):
            raise RuntimeError(
                "incremental interval contains unknown or unsupported source routes; preserve inventory and stop for review"
            )
        if extension.get("blocked"):
            raise RuntimeError(
                "incremental interval contains blocked source hours; preserve inventory and stop for review"
            )
        prior_ids = {f"{task['date']}T{task['hour']:02d}" for task in doc["tasks"]}
        for task in extension["tasks"]:
            task_id = f"{task['date']}T{task['hour']:02d}"
            if task_id in prior_ids:
                raise RuntimeError(
                    f"incremental inventory overlapped immutable baseline task {task_id}"
                )
            task["output_families"] = catalog["families"]
            appended.append(task)
        incremental_blocked = extension.get("blocked", {})
        incremental_unknown = extension.get("unknown_routes", [])
        incremental_observed = extension.get("observed_source_families", [])
        incremental_pages = lister.pages - pages_before
        incremental_objects = lister.objects - objects_before
        doc["tasks"].extend(appended)
        doc["tasks"].sort(key=lambda task: (task["date"], task["hour"]))
        doc["observed_source_families"] = [
            *doc.get("observed_source_families", []),
            *incremental_observed,
        ]
        doc["blocked"] = {**doc.get("blocked", {}), **incremental_blocked}
        doc["unknown_routes"] = [*doc.get("unknown_routes", []), *incremental_unknown]
        daily = doc.setdefault("daily_growth", {})
        for day, values in extension.get("daily_growth", {}).items():
            prior = daily.get(day)
            if prior is None:
                daily[day] = values
                continue
            merged = {
                "files": prior["files"] + values["files"],
                "bytes": prior["bytes"] + values["bytes"],
                "observed_hours": prior["observed_hours"] + values["observed_hours"],
                "families": dict(prior.get("families", {})),
            }
            for family, counts in values.get("families", {}).items():
                old = merged["families"].get(family, {"files": 0, "bytes": 0})
                merged["families"][family] = {
                    "files": old["files"] + counts["files"],
                    "bytes": old["bytes"] + counts["bytes"],
                }
            daily[day] = merged
        doc["cutoff_exclusive_utc"] = requested_cutoff
        doc["cutoff_source"] = (
            "explicit frozen UTC cutoff; source extension bounded from reviewed baseline cutoff"
        )
    # Preserve every reviewed source fact byte-for-byte, including prior
    # destination status as evidence. Refreshed continuation decisions are recorded at
    # task level by inspect_destinations using the new attempt receipt identity.
    doc["source_inventory_reuse"] = {
        "origin_attempt": origin_attempt,
        "origin_manifest_digest": saved_digest,
        "origin_cutoff_exclusive_utc": reviewed_cutoff,
        "policy": "exact reviewed baseline facts immutable; only new interval listed; destination/receipt state refreshed",
    }
    doc["catalog"] = catalog
    if baseline_report is not None:
        doc["regular_baseline"] = baseline
    doc["attempt_id"] = cfg["attempt_id"]
    doc["created_utc"] = dt.datetime.now(UTC).isoformat().replace("+00:00", "Z")
    doc["config_fingerprint"] = inventory_fingerprint(cfg)
    if appended:
        appended_source = [
            {k: v for k, v in task.items() if k != "output_families"}
            for task in appended
        ]
        doc["inventory_digest"] = digest(
            {
                "origin_inventory_digest": doc["inventory_digest"],
                "appended_source_tasks": appended_source,
            }
        )
    doc["effective_end_override"] = cfg["end_exclusive_utc"]
    doc["source_inventory_migration"] = {
        "from_attempt": origin_attempt,
        "from_manifest_digest": saved_digest,
        "source_task_count": source_count,
        "appended_task_count": len(appended),
        "task_count": len(doc["tasks"]),
        "origin_cutoff_exclusive_utc": reviewed_cutoff,
        "cutoff_exclusive_utc": doc["cutoff_exclusive_utc"],
        "full_raw_relisting": False,
        "incremental_source_listing": new_cutoff > old_cutoff,
        "incremental_start_exclusive_utc": reviewed_cutoff
        if new_cutoff > old_cutoff
        else None,
        "incremental_end_exclusive_utc": requested_cutoff
        if new_cutoff > old_cutoff
        else None,
        "incremental_listing_pages": incremental_pages,
        "incremental_listed_objects": incremental_objects,
        "destination_and_receipts": "refreshed by inventory_command",
    }
    doc.pop("manifest_digest", None)
    return doc


def _combined_daily_growth(tasks):
    daily = {}
    for task in tasks:
        day = task["date"]
        row = daily.setdefault(
            day, {"files": 0, "bytes": 0, "hours": set(), "families": {}}
        )
        row["hours"].add(task["hour"])
        for family, values in task["families"].items():
            fam = row["families"].setdefault(family, {"files": 0, "bytes": 0})
            fam["files"] += values["files"]
            fam["bytes"] += values["bytes"]
            row["files"] += values["files"]
            row["bytes"] += values["bytes"]
    return {
        day: {
            "files": row["files"],
            "bytes": row["bytes"],
            "observed_hours": len(row["hours"]),
            "families": row["families"],
        }
        for day, row in sorted(daily.items())
    }


def inventory_command(
    cfg,
    client,
    localdir,
    end_override=None,
    reuse_from=None,
    qualified_continuation=False,
):
    plan_path = localdir / "inventory.json"
    if plan_path.exists():
        raise RuntimeError(
            "local inventory already exists; preserve it and choose a new attempt_id/run directory"
        )
    key = (
        f"{cfg['state_prefix'].rstrip('/')}/attempts/{cfg['attempt_id']}/inventory.json"
    )
    if get_optional(client, cfg["bucket"], key) is not None:
        raise RuntimeError("attempt inventory already exists in S3; change attempt_id")
    inventory_lister = bounded_destination_lister(client, cfg)
    if reuse_from and end_override:
        raise ValueError(
            "continuation cutoff is frozen in config; do not specify --end"
        )
    doc = (
        migrate_frozen_inventory(cfg, reuse_from, client, inventory_lister)
        if reuse_from
        else inventory(cfg, client, end_override=end_override, lister=inventory_lister)
    )
    doc["config_fingerprint"] = inventory_fingerprint(cfg)
    doc["effective_end_override"] = (
        cfg.get("end_exclusive_utc")
        if reuse_from
        else end_override or cfg.get("end_exclusive_utc")
    )
    dest_lister = inventory_lister
    source_routes = [
        {"date": row["date"], "hour": row["hour"], "families": {row["family"]: {}}}
        for row in doc.get("observed_source_families", [])
    ]
    doc["unknown_destination_routes"] = audit_destination_routes(
        client, cfg, doc["catalog"]["families"], source_routes, dest_lister
    )
    receipt_cache = {}
    doc = inspect_destinations(
        client,
        cfg,
        doc["catalog"],
        doc,
        dest_lister,
        doc["unknown_destination_routes"]["outputs"],
        receipt_cache,
    )
    for family in doc["catalog"]["families"]:
        snapshot = {
            day_hour: rows.get(family, [])
            for day_hour, rows in doc["unknown_destination_routes"]["outputs"].items()
        }
        # Existing output for an absent source family is unsafe even if it is
        # present in a sibling date/hour rather than this task's exact route.
        for task in doc["tasks"]:
            if family not in task["families"] and snapshot.get(
                f"{task['date']}T{task['hour']:02d}"
            ):
                task["state"] = "blocked_existing_output"
                task["state_reason"] = (
                    f"destination output exists for absent source family {family}"
                )
    if (
        doc["unknown_destination_routes"]["unpartitioned_objects"]
        or doc["unknown_destination_routes"]["unknown_families"]
        or doc["unknown_destination_routes"]["invalid_routes"]
        or doc["unknown_destination_routes"]["orphan_hours"]
    ):
        for task in doc["tasks"]:
            task["state"] = "blocked_unknown_destination_route"
            task["state_reason"] = (
                "unpartitioned objects or unknown family route beneath canonical destination root"
            )
    for task in doc["tasks"]:
        task.pop("_inventory_outputs", None)
    doc["destination_routes_listed"] = doc["unknown_destination_routes"][
        "destination_route_count"
    ]
    doc["unknown_destination_routes"].pop("outputs", None)
    doc["output_conflicts"] = [
        {"task": f"{task['date']}T{task['hour']:02d}", "reason": task["state_reason"]}
        for task in doc["tasks"]
        if task["state"].startswith("blocked")
    ]
    # Include both source and destination scans in the single shared inventory budget.
    doc["listing_pages"] = inventory_lister.pages
    doc["listed_objects"] = inventory_lister.objects
    is_migration = bool(doc.get("source_inventory_reuse"))
    pending = [t for t in doc["tasks"] if t["state"] == "pending"]
    if is_migration:
        # Never trust a prior-attempt completion/blocked status for execution in
        # this attempt; keep the frozen task rows intact and use the refreshed
        # destination snapshot to derive the new attempt's runnable list.
        runnable = [
            task for task in doc["tasks"] if task["state"] != "blocked_existing_output"
        ]
    else:
        runnable = pending
    batches = (
        []
        if qualified_continuation or is_migration
        else tuning_cohorts(pending, cfg["limits"]["tuning_hours_per_cohort"])
    )
    doc["batches"] = batches
    eight_valid = (
        len(batches) > 1
        and len(batches[0]["tasks"]) >= 8
        and len(batches[1]["tasks"]) >= 8
    )
    four_valid = bool(batches and len(batches[0]["tasks"]) >= 8)
    reserved_tune_ids = set()
    if four_valid:
        reserved_tune_ids.update(batches[0]["tasks"])
    if eight_valid:
        reserved_tune_ids.update(batches[1]["tasks"])
    doc["tuning_tasks"] = [] if is_migration else sorted(reserved_tune_ids)
    doc["catchup_tasks"] = [
        f"{t['date']}T{t['hour']:02d}"
        for t in sorted(runnable, key=lambda t: (t["date"], t["hour"]))
        if f"{t['date']}T{t['hour']:02d}" not in reserved_tune_ids
    ]
    doc["tuning_eligibility"] = {
        "hours_per_cohort": [len(b["tasks"]) for b in batches],
        "eight_worker_comparison_valid": eight_valid,
        "four_worker_cohort_valid": four_valid,
        "reason": "each comparison cohort needs eight distinct whole-hour tasks; otherwise unqualified hours remain in catch-up",
    }
    if is_migration:
        doc["batches"] = []
        doc["tuning_tasks"] = []
        doc["catchup_tasks"] = [
            f"{t['date']}T{t['hour']:02d}"
            for t in sorted(runnable, key=lambda t: (t["date"], t["hour"]))
        ]
        doc["tuning_eligibility"] = {
            "hours_per_cohort": [],
            "eight_worker_comparison_valid": False,
            "four_worker_cohort_valid": False,
            "reason": "no new tuning cohort; prior qualification is retained as historical evidence",
        }
    task_map = {f"{t['date']}T{t['hour']:02d}": t for t in pending}
    doc["tuning_cohort_summary"] = [
        {
            "workers": 4 if i == 0 else 8,
            "hours": len(batch["tasks"]),
            "eligible": four_valid if i == 0 else eight_valid,
            "files": batch["files"],
            "bytes": batch["bytes"],
            "families": {
                family: {
                    "files": sum(
                        task_map[tid]["families"].get(family, {}).get("files", 0)
                        for tid in batch["tasks"]
                    ),
                    "bytes": sum(
                        task_map[tid]["families"].get(family, {}).get("bytes", 0)
                        for tid in batch["tasks"]
                    ),
                }
                for family in sorted(
                    {f for tid in batch["tasks"] for f in task_map[tid]["families"]}
                )
            },
        }
        for i, batch in enumerate(batches)
    ]
    doc["blocked_count"] = len(doc["blocked"]) + sum(
        t["state"].startswith("blocked") for t in doc["tasks"]
    )
    doc["daily_growth_summary"] = day_growth_summary(doc)
    doc["tuning_stage_deadline_seconds"] = cfg["limits"]["tuning_total_seconds"] // 2
    doc.pop("manifest_digest", None)
    doc["manifest_digest"] = digest(doc)
    write_json(plan_path, doc, exclusive=True)
    put_json(client, cfg, cfg["bucket"], key, doc, conditional=True)
    return doc


def put_json(client, cfg, bucket, key, value, conditional=False):
    body = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
    args = {
        "Bucket": bucket,
        "Key": key,
        "Body": body,
        "ContentLength": len(body),
        "ContentType": "application/json",
    }
    if conditional:
        args["IfNoneMatch"] = "*"
    try:
        client.put_object(**args)
    except Exception as exc:
        raise RuntimeError(
            f"S3 PutObject failed for {Path(key).name}: {s3_error_summary(exc)}"
        ) from exc


def attempt_window(client, cfg, name, duration_seconds):
    """Create/read a persisted per-batch deadline (launcher I/O is not bounded here)."""
    key = f"{attempt_state_prefix(cfg)}/windows/{name}.json"
    value = get_optional(client, cfg["bucket"], key)
    if value is None:
        now = dt.datetime.now(UTC)
        candidate = {
            "schema": "catchup-window-v1",
            "attempt_id": cfg["attempt_id"],
            "name": name,
            "started_utc": now.isoformat().replace("+00:00", "Z"),
            "deadline_utc": (now + dt.timedelta(seconds=duration_seconds))
            .isoformat()
            .replace("+00:00", "Z"),
            "duration_seconds": duration_seconds,
        }
        try:
            put_json(client, cfg, cfg["bucket"], key, candidate, conditional=True)
            value = candidate
        except Exception as exc:
            response = getattr(exc, "response", {}) or {}
            error = (response.get("Error", {}) or {}).get("Code")
            status = (response.get("ResponseMetadata", {}) or {}).get("HTTPStatusCode")
            if (
                error not in {"PreconditionFailed", "412", "ConditionalRequestConflict"}
                and status != 412
            ):
                raise
            value = get_optional(client, cfg["bucket"], key)
            if value is None:
                raise
    if (
        value.get("schema") != "catchup-window-v1"
        or value.get("attempt_id") != cfg["attempt_id"]
        or value.get("duration_seconds") != duration_seconds
    ):
        raise RuntimeError(f"{name} wall-clock window state is inconsistent")
    if value.get("name") != name:
        raise RuntimeError(f"{name} window state name is inconsistent")
    started = hourless_datetime(value["started_utc"])
    deadline = hourless_datetime(value["deadline_utc"])
    if abs(
        (deadline - started).total_seconds() - duration_seconds
    ) > 1 or started > dt.datetime.now(UTC) + dt.timedelta(minutes=5):
        raise RuntimeError(
            f"{name} persisted deadline does not match its bounded duration"
        )
    if (dt.datetime.now(UTC) - started).total_seconds() >= duration_seconds:
        raise RuntimeError(f"{name} wall-clock window has expired")
    remaining = (deadline - dt.datetime.now(UTC)).total_seconds()
    return value, max(0, remaining)


def hourless_datetime(value):
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.astimezone(UTC)


def load_manifest(cfg, localdir, client):
    path = localdir / "inventory.json"
    if not path.is_file():
        raise RuntimeError("run inventory first; no plan found")
    manifest = json.loads(path.read_text())
    expected_fingerprint = inventory_fingerprint(cfg)
    if (
        manifest.get("attempt_id") != cfg["attempt_id"]
        or manifest.get("config_fingerprint") != expected_fingerprint
    ):
        raise RuntimeError(
            "config/attempt differs from frozen inventory; create a new attempt"
        )
    requested_override = manifest.get("effective_end_override")
    if requested_override and hour_value(requested_override).isoformat().replace(
        "+00:00", "Z"
    ) != manifest.get("cutoff_exclusive_utc"):
        raise RuntimeError("frozen effective cutoff differs from inventory cutoff")
    key = (
        f"{cfg['state_prefix'].rstrip('/')}/attempts/{cfg['attempt_id']}/inventory.json"
    )
    remote = get_optional(client, cfg["bucket"], key)
    if remote != manifest or manifest.get("manifest_digest") != digest(
        {k: v for k, v in manifest.items() if k != "manifest_digest"}
    ):
        raise RuntimeError("frozen inventory is absent or does not match S3 state")
    actual = expected_fingerprint
    if manifest.get("config_fingerprint") != actual:
        raise RuntimeError(
            "configuration differs from the frozen inventory fingerprint"
        )
    if manifest.get("source_inventory_reuse"):
        validate_inherited_qualification(manifest)
    if manifest.get("regular_baseline"):
        from . import regular

        regular.validate_chain(manifest, cfg, client)
    if manifest.get("checkpoint_baseline"):
        from . import checkpoints

        checkpoints.validate_manifest(cfg, client, manifest)
    for name in ("tune4", "tune8"):
        run_key = f"{attempt_state_prefix(cfg)}/runs/{name}/started.json"
        if get_optional(client, cfg["bucket"], run_key) is not None:
            started = get_optional(client, cfg["bucket"], run_key) or {}
            marker_key = (
                f"{attempt_state_prefix(cfg)}/runs/tuning/{name}-complete.json"
                if name.startswith("tune")
                else f"{attempt_state_prefix(cfg)}/runs/{started.get('run_id', '')}/complete.json"
            )
            marker = (
                get_optional(client, cfg["bucket"], marker_key) if marker_key else None
            )
            if marker is None or marker.get("state") != "completed":
                raise RuntimeError(
                    f"{name} was previously attempted but not completed; preserve state and use a new attempt"
                )
            if marker.get("run_id") != started.get("run_id"):
                raise RuntimeError(
                    f"{name} completion marker does not match the started run"
                )
            if len(marker.get("completed", [])) != len(
                started.get("selected", [])
            ) or not started.get("selected"):
                raise RuntimeError(
                    f"{name} completion marker does not certify the full started selection"
                )
    prefix = f"{attempt_state_prefix(cfg)}/runs/catchup/batches/"
    lister = BoundedLister(
        client,
        cfg["limits"]["inventory_pages"],
        cfg["limits"]["inventory_objects"],
        time.monotonic() + cfg["limits"]["inventory_seconds"],
    )
    objects, _ = lister.list(cfg["bucket"], prefix)
    started_keys = [
        item["Key"]
        for item in objects
        if re.search(r"/batch-\d{4}/started\.json$", item.get("Key", ""))
    ]
    for key in started_keys:
        started = get_optional(client, cfg["bucket"], key)
        match = re.search(r"/batch-(\d{4})/started\.json$", key)
        number = int(match.group(1))
        marker = get_optional(
            client, cfg["bucket"], f"{prefix}batch-{number:04d}/complete.json"
        )
        if (
            not isinstance(started, dict)
            or started.get("schema") != "catchup-stage-start-v1"
            or started.get("attempt_id") != cfg["attempt_id"]
            or started.get("batch_number") != number
            or not isinstance(started.get("selected"), list)
            or not started.get("selected")
            or len(set(started["selected"])) != len(started["selected"])
        ):
            raise RuntimeError(
                f"catch-up batch {number:04d} start marker is malformed; inspect state before continuation"
            )
        if marker is not None and (
            not isinstance(marker, dict)
            or marker.get("state") != "completed"
            or marker.get("run_id") != started.get("run_id")
            or marker.get("completed") != started.get("selected")
        ):
            raise RuntimeError(
                f"catch-up batch {number:04d} completion marker conflicts with its start record"
            )
        # Without a complete marker, a later invocation must reconcile every
        # selected hour against immutable receipts and current destination state.
    return manifest


def source_recheck(client, cfg, task, catalog_families=None):
    post_lister = BoundedLister(
        client,
        cfg["limits"]["inventory_pages"],
        cfg["limits"]["inventory_objects"],
        time.monotonic() + cfg["limits"]["inventory_seconds"],
    )
    actual = []
    for family, group in sorted(task["families"].items()):
        prefix = f"{task['source_root']}/{family}/dayPK={task['date']}/hourPK={task['hour']:02d}/"
        page_items, nested = post_lister.list(cfg["bucket"], prefix, delimiter="/")
        got = []
        for route in nested:
            rel = route[len(prefix) :].rstrip("/")
            if family == "raw_process_conn_incr" and rel in {
                "protoPK=tcp",
                "protoPK=udp",
            }:
                extra, extra_prefixes = post_lister.list(cfg["bucket"], route)
                if extra_prefixes:
                    raise RuntimeError(
                        "recursive network source prefix appeared during source postcheck"
                    )
                if any(
                    not x.get("Key", "").startswith(route)
                    or not x.get("Key", "").lower().endswith(".parquet")
                    or any(
                        part in {"", ".", ".."}
                        for part in x["Key"][len(route) :].split("/")
                    )
                    for x in extra
                ):
                    raise RuntimeError(
                        "invalid nested network object appeared during source postcheck"
                    )
                if not extra:
                    raise RuntimeError(
                        "network protocol prefix appeared without any input objects"
                    )
                page_items.extend(extra)
            else:
                raise RuntimeError(
                    f"unsupported source route appeared during source postcheck: {rel}"
                )
        if family == "raw_process_conn_incr" and any(
            not item.get("Key", "").lower().endswith(".parquet") for item in page_items
        ):
            raise RuntimeError(
                "non-Parquet object appeared in network hour during source postcheck"
            )
        for item in page_items:
            if not item.get("Key", "").lower().endswith(".parquet"):
                raise RuntimeError(
                    "non-Parquet object appeared in source hour during compaction"
                )
            if (
                not item.get("Key", "").startswith(prefix)
                or type(item.get("Size")) is not int
                or item["Size"] < 0
                or not item.get("ETag")
            ):
                raise RuntimeError("source postcheck omitted stable object identity")
            lm = item.get("LastModified")
            lm = (
                lm.astimezone(UTC)
                if lm and lm.tzinfo
                else lm.replace(tzinfo=UTC)
                if lm
                else None
            )
            if lm is None:
                raise RuntimeError("source postcheck omitted LastModified")
            got.append(
                {
                    "key": item["Key"],
                    "size": item.get("Size"),
                    "etag": item.get("ETag"),
                    "last_modified": lm.isoformat().replace("+00:00", "Z"),
                }
            )
            if lm > hourless_datetime(task.get("source_admission_deadline_utc", task["cutoff_exclusive_utc"])):
                raise RuntimeError(
                    "source LastModified moved beyond the frozen quiet cutoff"
                )
        got.sort(key=lambda x: x["key"])

        def identity(row):
            lm = dt.datetime.fromisoformat(row["last_modified"].replace("Z", "+00:00"))
            return (
                row["key"],
                row["size"],
                row["etag"],
                lm.astimezone(UTC).isoformat(),
            )

        if [identity(x) for x in got] != [identity(x) for x in group["objects"]]:
            raise RuntimeError(
                f"source identity changed for {task['date']}/{task['hour']:02d}/{family}"
            )
        actual.append((family, digest(got)))
    if digest(dict(actual)) != task["source_digest"]:
        raise RuntimeError("source task digest changed")
    # No newly appearing catalog family may be silently omitted by the frozen task.
    if catalog_families is None:
        from raw_sensor_compact.contracts import FAMILIES

        catalog_families = FAMILIES
    root_objects, root_prefixes = post_lister.list(
        cfg["bucket"], task["source_root"].rstrip("/") + "/", delimiter="/"
    )
    if root_objects:
        raise RuntimeError(
            "canonical source root has unpartitioned objects after inventory"
        )
    discovered = {p.rstrip("/").rsplit("/", 1)[-1] for p in root_prefixes}
    if discovered - set(catalog_families):
        raise RuntimeError(
            "unknown family route appeared beneath canonical source root after inventory"
        )
    for family in sorted(set(catalog_families) - set(task["families"])):
        prefix = f"{task['source_root']}/{family}/dayPK={task['date']}/hourPK={task['hour']:02d}/"
        objects, prefixes = post_lister.list(cfg["bucket"], prefix, delimiter="/")
        if objects or prefixes:
            raise RuntimeError(
                f"source family {family} appeared after inventory; task scope changed"
            )
    return True


def source_recheck_before(client, cfg, task, catalog_families=None):
    """Bounded pre-dispatch recheck with a shared object/page/time ceiling."""
    deadline = time.monotonic() + cfg["limits"]["inventory_seconds"]
    lister = BoundedLister(
        client,
        cfg["limits"]["inventory_pages"],
        cfg["limits"]["inventory_objects"],
        deadline,
    )
    current = {}
    for family in sorted(task["families"]):
        prefix = f"{task['source_root']}/{family}/dayPK={task['date']}/hourPK={task['hour']:02d}/"
        files, nested = lister.list(cfg["bucket"], prefix, delimiter="/")
        for route in nested:
            rel = route[len(prefix) :].rstrip("/")
            if family == "raw_process_conn_incr" and rel in {
                "protoPK=tcp",
                "protoPK=udp",
            }:
                extra, extra_prefixes = lister.list(cfg["bucket"], route)
                if extra_prefixes:
                    raise RuntimeError(
                        "recursive network source prefix appeared before dispatch"
                    )
                if any(
                    not x.get("Key", "").startswith(route)
                    or not x.get("Key", "").lower().endswith(".parquet")
                    or any(
                        part in {"", ".", ".."}
                        for part in x["Key"][len(route) :].split("/")
                    )
                    for x in extra
                ):
                    raise RuntimeError(
                        "invalid nested network source route before dispatch"
                    )
                if not extra:
                    raise RuntimeError(
                        "network protocol prefix appeared without any input objects before dispatch"
                    )
                files.extend(extra)
            else:
                raise RuntimeError(
                    f"unsupported source route appeared before dispatch: {rel}"
                )
        if any(not x.get("Key", "").lower().endswith(".parquet") for x in files):
            raise RuntimeError("non-Parquet object appeared before dispatch")
        rows = []
        for item in files:
            if (
                not item.get("Key", "").startswith(prefix)
                or type(item.get("Size")) is not int
                or item["Size"] < 0
                or not item.get("ETag")
            ):
                raise RuntimeError(
                    "pre-dispatch source inventory has an invalid object identity"
                )
            lm = item.get("LastModified")
            lm = (
                lm.astimezone(UTC)
                if lm and lm.tzinfo
                else lm.replace(tzinfo=UTC)
                if lm
                else None
            )
            if lm is None:
                raise RuntimeError("pre-dispatch source listing omitted LastModified")
            rows.append(
                {
                    "key": item["Key"],
                    "size": item.get("Size"),
                    "etag": item.get("ETag"),
                    "last_modified": lm.isoformat().replace("+00:00", "Z"),
                }
            )
        rows.sort(key=lambda x: x["key"])
        current[family] = rows
    for family, rows in current.items():
        if rows != task["families"][family]["objects"]:
            raise RuntimeError(
                f"source identity changed before dispatch for {task['date']}/{task['hour']:02d}/{family}"
            )
        for row in rows:
            lm = dt.datetime.fromisoformat(row["last_modified"].replace("Z", "+00:00"))
            if type(row["size"]) is not int or row["size"] < 0 or not row["etag"]:
                raise RuntimeError("pre-dispatch source identity is incomplete")
            if lm > hourless_datetime(task.get("source_admission_deadline_utc", task["cutoff_exclusive_utc"])):
                raise RuntimeError(
                    "source LastModified moved beyond the frozen quiet cutoff"
                )
    if (
        digest({f: digest(v) for f, v in sorted(current.items())})
        != task["source_digest"]
    ):
        raise RuntimeError("frozen source task digest changed before dispatch")
    if catalog_families is None:
        from raw_sensor_compact.contracts import FAMILIES

        catalog_families = FAMILIES
    dest_objects, dest_prefixes = lister.list(
        cfg["bucket"], task["destination_root"].rstrip("/") + "/", delimiter="/"
    )
    dest_families = {p.rstrip("/").rsplit("/", 1)[-1] for p in dest_prefixes}
    if dest_objects or dest_families - set(catalog_families):
        raise RuntimeError(
            "unpartitioned or unknown route appeared under destination root"
        )
    roots, root_prefixes = lister.list(
        cfg["bucket"], task["source_root"].rstrip("/") + "/", delimiter="/"
    )
    if roots or {p.rstrip("/").rsplit("/", 1)[-1] for p in root_prefixes} - set(
        catalog_families
    ):
        raise RuntimeError("unknown or unpartitioned route appeared before dispatch")
    for family in sorted(set(catalog_families) - set(task["families"])):
        prefix = f"{task['source_root']}/{family}/dayPK={task['date']}/hourPK={task['hour']:02d}/"
        objects, prefixes = lister.list(cfg["bucket"], prefix, delimiter="/")
        if objects or prefixes:
            raise RuntimeError(
                f"source family {family} appeared before dispatch; frozen task scope changed"
            )
    return True


def terminate_group(proc):
    if proc.poll() is not None:
        return proc.returncode
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return proc.wait()
    try:
        proc.wait(timeout=GRACE)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            return proc.wait(timeout=1)
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(
                "process group survived SIGKILL; refusing to continue with untracked worker"
            ) from exc
    return proc.returncode


def terminate_groups(procs):
    """Signal all process groups together and enforce one shared grace period."""
    active = [p for p in procs if p.poll() is None]
    for proc in active:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + GRACE
    for proc in active:
        remaining = max(0, deadline - time.monotonic())
        try:
            proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            pass
    for proc in active:
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    errors = []
    for proc in active:
        try:
            proc.wait(timeout=1)
        except subprocess.TimeoutExpired:
            errors.append(proc.pid)
    if errors:
        raise RuntimeError(
            f"process groups survived SIGKILL; refusing to continue with untracked workers: {errors}"
        )


def signal_handler(signum, _frame):
    STOP_REQUESTED.set()
    with LOCK:
        procs = list(ACTIVE)
    try:
        terminate_groups(procs)
    except Exception:
        pass


class ResourceSampler:
    def __init__(self, path, spill):
        self.path = path
        self.spill = Path(spill)
        self.stop = threading.Event()
        self.thread = None
        self.prev = None
        self.rows = []

    def counters(self):
        sampled = time.monotonic()
        values = {
            "utc": dt.datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "monotonic_seconds": sampled,
            "active_compactor_rss_bytes": 0,
        }
        try:
            stat = Path("/proc/stat").read_text().splitlines()[0].split()
            nums = list(map(int, stat[1:9]))
            values["cpu_ticks"] = sum(nums)
            values["cpu_idle_ticks"] = nums[3] + nums[4]
            values["cpu_iowait_ticks"] = nums[4]
        except Exception:
            pass
        try:
            for line in Path("/proc/meminfo").read_text().splitlines():
                if line.startswith("MemAvailable:"):
                    values["mem_available_bytes"] = int(line.split()[1]) * 1024
                    break
        except Exception:
            pass
        try:
            net = Path("/proc/net/dev").read_text().splitlines()[2:]
            rx = tx = 0
            for line in net:
                name, rest = line.split(":", 1)
                if name.strip() == "lo":
                    continue
                fields = list(map(int, rest.split()))
                rx += fields[0]
                tx += fields[8]
            values.update(net_rx_bytes=rx, net_tx_bytes=tx)
        except Exception:
            pass
        try:
            rss = 0
            with LOCK:
                procs = list(ACTIVE)
            for proc in procs:
                try:
                    children = subprocess.run(
                        ["pgrep", "-P", str(proc.pid)],
                        capture_output=True,
                        text=True,
                        timeout=1,
                    ).stdout.split()
                    for pid in [str(proc.pid), *children]:
                        status = Path(f"/proc/{pid}/status").read_text()
                        match = re.search(r"^VmRSS:\s+(\d+) kB", status, re.M)
                        if match:
                            rss += int(match.group(1)) * 1024
                except Exception:
                    pass
            values["active_compactor_rss_bytes"] = rss
        except Exception:
            pass
        try:
            usage = os.statvfs(self.spill)
            values["spill_free_bytes"] = usage.f_bavail * usage.f_frsize
        except Exception:
            pass
        if self.prev:
            elapsed = max(0.001, sampled - self.prev["monotonic_seconds"])
            if "cpu_ticks" in values and "cpu_ticks" in self.prev:
                dticks = values["cpu_ticks"] - self.prev["cpu_ticks"]
                idle = values["cpu_idle_ticks"] - self.prev["cpu_idle_ticks"]
                if dticks > 0:
                    values["host_cpu_busy_fraction"] = max(
                        0.0, min(1.0, (dticks - idle) / dticks)
                    )
                    values["host_cpu_iowait_fraction"] = max(
                        0.0,
                        min(
                            1.0,
                            (values["cpu_iowait_ticks"] - self.prev["cpu_iowait_ticks"])
                            / dticks,
                        ),
                    )
            values["sample_interval_seconds"] = elapsed
            for key in ("net_rx_bytes", "net_tx_bytes"):
                if key in self.prev:
                    values[key.replace("_bytes", "_bytes_per_second")] = (
                        max(0, values[key] - self.prev[key]) / elapsed
                    )
        self.prev = values.copy()
        return values

    def run(self):
        while not self.stop.wait(5):
            row = self.counters()
            self.rows.append(row)
            append_jsonl(self.path, row)

    def start(self):
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def close(self):
        self.stop.set()
        if self.thread:
            self.thread.join(timeout=7)
        return self.rows


def make_command(cfg, task, report):
    begin = f"{task['date'][:4]}-{task['date'][4:6]}-{task['date'][6:8]}T{task['hour']:02d}:00:00Z"
    end = (
        (
            dt.datetime.fromisoformat(begin.replace("Z", "+00:00"))
            + dt.timedelta(hours=1)
        )
        .isoformat()
        .replace("+00:00", "Z")
    )
    files = task["source_files"]
    nfamilies = len(task["families"])
    max_input = max(
        task["source_bytes"] + max(64 * 1024**2, task["source_bytes"] // 10),
        task["source_bytes"] + 1,
    )
    max_input = min(max_input, cfg["limits"]["max_bytes_per_hour"])
    max_output = min(
        cfg["limits"]["max_output_bytes_per_hour"],
        max(task["source_bytes"] * 4 + 128 * 1024**2, 256 * 1024**2),
    )
    max_requests = min(
        cfg["limits"]["max_requests_per_hour"], 12 * files + 256 * nfamilies
    )
    max_files = min(cfg["limits"]["max_files_per_hour"], files)
    max_outfiles = min(
        cfg["limits"]["max_output_files_per_hour"], max(64, files * 2 + 16)
    )
    max_list_pages = min(1000, max(16, 8 * ((files + 999) // 1000) + 16))
    src = f"s3://{cfg['bucket']}/{task['source_root']}"
    dst = f"s3://{cfg['bucket']}/{task['destination_root']}"
    spill = (
        Path(cfg["spill_directory"])
        / cfg["attempt_id"]
        / task["date"]
        / f"hour-{task['hour']:02d}"
    )
    return [
        sys.executable,
        "-m",
        "raw_sensor_compact.cli",
        "--source-root",
        src,
        "--destination-root",
        dst,
        "--start",
        begin,
        "--end",
        end,
        "--families",
        *sorted(task["families"]),
        "--target-size-bytes",
        str(TARGET),
        "--profile",
        "default",
        "--region",
        cfg["region"],
        "--max-source-files",
        str(max_files),
        "--max-output-files",
        str(max_outfiles),
        "--max-input-bytes",
        str(max_input),
        "--max-output-bytes",
        str(max_output),
        "--max-list-pages",
        str(max_list_pages),
        "--max-task-requests",
        str(max_requests),
        "--max-task-seconds",
        str(min(TASK_TIMEOUT, max(3, task.get("task_deadline_seconds", TASK_TIMEOUT)))),
        "--threads",
        str(THREADS),
        "--memory-limit",
        MEMORY,
        "--temp-directory",
        str(spill),
        "--temp-limit",
        SPILL,
        "--metadata-concurrency",
        str(METADATA_CONCURRENCY),
        "--worker-id",
        f"catchup-{task['date']}-h{task['hour']:02d}",
        "--max-selected-hours",
        "1",
        "--report-jsonl",
        str(report),
    ]


def verify_compactor_args(cmd, cfg, task):
    """Fail closed if the constructed command does not own exactly this canonical hour."""
    # Use the script's known argparse contract without importing the package's
    # optional AWS/DuckDB dependencies in local inventory/test environments.
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--source-root", required=True)
    parser.add_argument("--destination-root", required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--families", nargs="+", required=True)
    parser.add_argument("--profile")
    parser.add_argument("--max-selected-hours", type=int, default=100000)
    parser.add_argument("--target-size-bytes", type=int)
    parser.add_argument("--threads", type=int)
    parser.add_argument("--memory-limit")
    parser.add_argument("--metadata-concurrency", type=int)
    parser.add_argument("--temp-limit")
    parser.add_argument("--temp-directory")
    parser.add_argument("--max-task-seconds", type=int)
    for name in (
        "max-source-files",
        "max-output-files",
        "max-input-bytes",
        "max-output-bytes",
        "max-list-pages",
        "max-task-requests",
        "region",
        "worker-id",
        "report-jsonl",
    ):
        parser.add_argument("--" + name)
    args = parser.parse_args(cmd[3:])
    if (
        Path(args.temp_directory).resolve()
        != (
            Path(cfg["spill_directory"])
            / cfg["attempt_id"]
            / task["date"]
            / f"hour-{task['hour']:02d}"
        ).resolve()
    ):
        raise ValueError(
            "compactor spill directory differs from unique outside-repository task path"
        )
    if (
        args.profile != "default"
        or args.max_selected_hours != 1
        or args.threads != THREADS
        or args.metadata_concurrency != METADATA_CONCURRENCY
        or args.memory_limit != MEMORY
        or args.temp_limit != SPILL
        or args.target_size_bytes != TARGET
        or not 3 <= args.max_task_seconds <= TASK_TIMEOUT
    ):
        raise ValueError(
            "compactor profile, hour range, shard, concurrency, memory, spill, or deadline settings differ from approved contract"
        )
    expected_source = f"s3://{cfg['bucket']}/{task['source_root']}"
    expected_destination = f"s3://{cfg['bucket']}/{task['destination_root']}"
    if (
        args.source_root != expected_source
        or args.destination_root != expected_destination
    ):
        raise ValueError("compactor roots differ from the canonical config")
    if len(args.families) != len(set(args.families)) or set(args.families) != set(
        task["families"]
    ):
        raise ValueError("compactor family scope differs from frozen source inventory")
    expected_start = f"{task['date'][:4]}-{task['date'][4:6]}-{task['date'][6:8]}T{task['hour']:02d}:00:00Z"
    expected_end = (
        (hour_value(expected_start) + dt.timedelta(hours=1))
        .isoformat()
        .replace("+00:00", "Z")
    )
    if args.start != expected_start or args.end != expected_end:
        raise ValueError("compactor range must be exactly one UTC hour")
    files = task["source_files"]
    families = len(task["families"])
    expected_limits = {
        "max-source-files": min(cfg["limits"]["max_files_per_hour"], files),
        "max-output-files": min(
            cfg["limits"]["max_output_files_per_hour"], max(64, files * 2 + 16)
        ),
        "max-input-bytes": min(
            cfg["limits"]["max_bytes_per_hour"],
            max(
                task["source_bytes"] + max(64 * 1024**2, task["source_bytes"] // 10),
                task["source_bytes"] + 1,
            ),
        ),
        "max-output-bytes": min(
            cfg["limits"]["max_output_bytes_per_hour"],
            max(task["source_bytes"] * 4 + 128 * 1024**2, 256 * 1024**2),
        ),
        "max-list-pages": min(1000, max(16, 8 * ((files + 999) // 1000) + 16)),
        "max-task-requests": min(
            cfg["limits"]["max_requests_per_hour"], 12 * files + 256 * families
        ),
    }
    for option, expected in expected_limits.items():
        if int(getattr(args, option.replace("-", "_"))) != expected:
            raise ValueError(
                f"compactor {option} differs from inventory-derived request budget"
            )
    if (
        args.region != cfg["region"]
        or args.worker_id != f"catchup-{task['date']}-h{task['hour']:02d}"
    ):
        raise ValueError("compactor region or worker ID differs from canonical task")
    return args


def upload_reports(client, cfg, localdir, run_id, include_logs=True):
    prefix = f"{cfg['results_prefix'].rstrip('/')}/{run_id}"
    report_dir = localdir / "progress"
    objects = []
    total_bytes = 0
    for path in sorted(report_dir.glob("*")):
        if (
            path.is_file()
            and path.name.startswith(run_id)
            and (include_logs or path.suffix != ".log")
        ):
            if path.suffix == ".log":
                sanitize_log(path)
            # Snapshot mutable JSONL/resource artifacts once. The sampler and
            # event writer may append during an upload; ContentLength and Body
            # must always refer to the same immutable bytes.
            observed_size = path.stat().st_size
            if (
                observed_size > REPORT_ARTIFACT_MAX_BYTES
                or total_bytes + observed_size > REPORT_UPLOAD_MAX_BYTES
            ):
                raise RuntimeError(
                    f"report artifacts exceed upload bounds at: {path.name}"
                )
            remaining_capacity = REPORT_UPLOAD_MAX_BYTES - total_bytes
            read_limit = min(REPORT_ARTIFACT_MAX_BYTES, remaining_capacity) + 1
            with path.open("rb") as stream:
                payload = stream.read(read_limit)
            size = len(payload)
            if (
                size > REPORT_ARTIFACT_MAX_BYTES
                or total_bytes + size > REPORT_UPLOAD_MAX_BYTES
            ):
                raise RuntimeError(
                    f"report artifacts exceed upload bounds at: {path.name}"
                )
            if path.suffix == ".jsonl":
                if payload and not payload.endswith(b"\n"):
                    payload = (
                        payload.rsplit(b"\n", 1)[0] + b"\n" if b"\n" in payload else b""
                    )
                    size = len(payload)
                for line_number, line in enumerate(payload.splitlines(), 1):
                    if len(line) > 1024 * 1024:
                        raise RuntimeError(
                            f"report line exceeds 1 MiB at {path.name}:{line_number}"
                        )
                    try:
                        row = json.loads(line)
                    except json.JSONDecodeError as exc:
                        raise RuntimeError(
                            f"report JSONL snapshot is malformed at {path.name}:{line_number}"
                        ) from exc
                    if not isinstance(row, dict):
                        raise RuntimeError(
                            f"report JSONL row is not an object at {path.name}:{line_number}"
                        )
            key = f"{prefix}/{path.name}"
            kind = "text/plain" if path.suffix == ".log" else "application/json"
            try:
                client.put_object(
                    Bucket=cfg["bucket"],
                    Key=key,
                    Body=payload,
                    ContentLength=size,
                    ContentType=kind,
                )
            except Exception as exc:
                raise RuntimeError(
                    f"progress PutObject failed for {path.name} ({size} snapshot bytes): {s3_error_summary(exc)}"
                ) from exc
            total_bytes += size
            objects.append({"key": key, "bytes": size})
    return objects


def progress_update(
    client, cfg, localdir, manifest, run_id, state, events, force=False
):
    status = {
        "schema": "catchup-progress-v1",
        "attempt_id": cfg["attempt_id"],
        "run_id": run_id,
        "inventory_digest": manifest["inventory_digest"],
        "updated_utc": dt.datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "state": state,
        "completed": sorted(events["completed"]),
        "failed": events["failed"],
        "remaining": sorted(events["remaining"]),
        "resource_summary": events.get("resource_summary", {}),
    }
    path = localdir / "progress" / f"{run_id}-status.json"
    write_json(path, status)
    if force or time.monotonic() - events.get("last_upload", 0) >= 60:
        objects = upload_reports(client, cfg, localdir, run_id, include_logs=force)
        status["uploaded_reports"] = objects
        put_json(
            client,
            cfg,
            cfg["bucket"],
            f"{attempt_state_prefix(cfg)}/runs/{run_id}/status.json",
            status,
        )
        events["last_upload"] = time.monotonic()


def write_receipt(client, cfg, catalog, task, records, outputs, run_id):
    # Reuse the single bounded post-driver snapshot rather than issuing another
    # all-family destination LIST pass before the conditional receipt write.
    current_outputs = {
        family: list(outputs.get(family, [])) for family in catalog["families"]
    }
    for family in catalog["families"]:
        current_outputs.setdefault(family, [])
    if current_outputs != outputs:
        raise RuntimeError("destination output identity changed before receipt commit")
    by_family = {}
    for family, items in current_outputs.items():
        if items and family not in task["families"]:
            raise RuntimeError(
                "destination output exists for a family absent from the task input"
            )
    for record in records:
        family = record.get("family")
        if family not in task["families"] or family in by_family:
            raise RuntimeError(
                "compactor task report family/status is unexpected or duplicated"
            )
        if (
            record.get("status") not in {"merged", "empty"}
            or record.get("stage") != "complete"
            or record.get("credential_source") != "profile:default"
        ):
            raise RuntimeError(
                "compactor report does not certify a completed default-profile task"
            )
        if (
            record.get("contract_id") != catalog["contract_id"]
            or record.get("contract_digest") != catalog["contract_digest"]
        ):
            raise RuntimeError(
                "compactor report schema contract does not match pinned catalog"
            )
        if (
            record.get("dayPK") != task["date"]
            or str(record.get("hourPK")) != f"{task['hour']:02d}"
        ):
            raise RuntimeError(
                "compactor report event partition differs from frozen task"
            )
        by_family[family] = record
    if set(by_family) != set(task["families"]):
        raise RuntimeError("compactor report omitted a source family")
    if any(r.get("status") == "task_failed" for r in records):
        raise RuntimeError("compactor report contains a failed family")
    if len(records) != len(task["families"]):
        raise RuntimeError("compactor report contains extra or missing family records")
    for family, record in by_family.items():
        if record.get("output_files") is None or record.get("output_bytes") is None:
            if record["status"] != "empty":
                raise RuntimeError("compactor report omitted output accounting")
        if record["status"] == "empty":
            if task["families"][family]["files"] != 0:
                raise RuntimeError(
                    "compactor unexpectedly reported an inventoried source family as empty"
                )
            if record.get("output_files", 0) != 0 or record.get("output_bytes", 0) != 0:
                raise RuntimeError("empty family report claims destination output")
            if outputs.get(family):
                raise RuntimeError("empty family unexpectedly has destination shards")
            continue
        if (
            record.get("source_files") != task["families"][family]["files"]
            or record.get("source_bytes") != task["families"][family]["bytes"]
        ):
            raise RuntimeError(
                "compactor report not a complete merge of the frozen family inventory"
            )
        if not outputs.get(family):
            raise RuntimeError(
                "compactor reported success but destination has no Parquet shards"
            )
        if record.get("output_files") != len(outputs[family]) or record.get(
            "output_bytes"
        ) != sum(x["size"] for x in outputs[family]):
            raise RuntimeError(
                "compactor report output identity differs from destination listing"
            )
    receipt = {
        "schema": "catchup-success-v1",
        "attempt_id": cfg["attempt_id"],
        "run_id": run_id,
        "implementation_commit": cfg["expected_commit"],
        "io_settings": {
            "metadata_concurrency": METADATA_CONCURRENCY,
            "async_threads": 16,
            "read_ahead_depth": -1,
        },
        "task_id": f"{task['date']}T{task['hour']:02d}",
        "source_digest": task["source_digest"],
        "contract_id": catalog["contract_id"],
        "contract_digest": catalog["contract_digest"],
        "settings": {
            "threads": THREADS,
            "memory": MEMORY,
            "spill": SPILL,
            "target_size_bytes": TARGET,
            "profile": "default",
        },
        "outputs": {
            family: current_outputs.get(family, []) for family in catalog["families"]
        },
        "outputs_digest": digest(
            {family: current_outputs.get(family, []) for family in catalog["families"]}
        ),
        "results": by_family,
        "source_identity": {
            family: {
                "digest": task["families"][family]["digest"],
                "files": task["families"][family]["files"],
                "bytes": task["families"][family]["bytes"],
                "objects": task["families"][family]["objects"],
            }
            for family in sorted(task["families"])
        },
        "completed_utc": dt.datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    }
    put_json(
        client, cfg, cfg["bucket"], receipt_key(cfg, task), receipt, conditional=True
    )
    return receipt


def run_tasks(cfg, client, session, manifest, localdir, stage, workers, max_hours=4):
    if workers != 4:
        raise ValueError("catch-up is capped at four workers")
    if stage != "catchup":
        raise ValueError("continuation runs catch-up only; no new tuning stages")
    if type(max_hours) is not int or max_hours < 1:
        raise ValueError("max_hours must be a positive integer")
    if manifest.get("source_inventory_reuse"):
        validate_inherited_qualification(manifest)
    if manifest.get("unknown_routes"):
        raise RuntimeError(
            "inventory contains unknown or unsupported source routes; human review and a fresh bounded inventory are required before dispatch"
        )
    all_tasks = {f"{t['date']}T{t['hour']:02d}": t for t in manifest["tasks"]}
    selected = sorted(
        manifest["catchup_tasks"],
        key=lambda value: (value.split("T")[0], int(value.split("T")[1])),
    )
    if (
        manifest.get("unknown_destination_routes", {}).get("unpartitioned_objects")
        or manifest.get("unknown_destination_routes", {}).get("unknown_families")
        or manifest.get("unknown_destination_routes", {}).get("invalid_routes")
        or manifest.get("unknown_destination_routes", {}).get("orphan_hours")
    ):
        raise RuntimeError(
            "inventory found unknown routes at destination root; human review and fresh inventory required"
        )
    if not selected:
        return {
            "stage": stage,
            "workers": workers,
            "dispatched": 0,
            "completed": [],
            "failed": [],
            "remaining": [],
            "batch_complete": True,
        }
    completed = set()
    remaining = set(selected)
    failed = []
    pending = []
    for task_id in selected:
        if (
            f"{task_id.split('T', 1)[0]}T{int(task_id.split('T', 1)[1]):02d}" != task_id
            or task_id not in all_tasks
        ):
            raise RuntimeError(
                "selected task identifier is malformed or absent from frozen inventory"
            )
    for task_id in selected:
        task = all_tasks[task_id]
        if task.get("state") == "blocked_existing_output" or task.get(
            "state", ""
        ).startswith("blocked"):
            failed.append(
                {
                    "task": task_id,
                    "error": "inventory marked task blocked; preserve existing output",
                }
            )
            continue
        outputs = bounded_output_inventory(
            client, cfg, {**task, "output_families": manifest["catalog"]["families"]}
        )
        ok, reason = verify_receipt(
            client, cfg, manifest["catalog"], task, outputs, check_siblings=False
        )
        if ok:
            completed.add(task_id)
            remaining.discard(task_id)
            continue
        if any(outputs.values()):
            failed.append(
                {
                    "task": task_id,
                    "error": f"existing destination output without matching receipt: {reason}",
                }
            )
            continue
        pending.append(task)
    # Only fresh eligible hours count toward --max-hours. Receipt-backed
    # completions are skipped, and invalid existing output fails closed.
    if failed:
        return {
            "stage": stage,
            "workers": workers,
            "dispatched": 0,
            "completed": sorted(completed),
            "failed": failed,
            "remaining": sorted(remaining),
            "batch_complete": False,
        }
    deferred = pending[max_hours:]
    skipped_completed = sorted(completed)
    pending = pending[:max_hours]
    selected = [f"{task['date']}T{task['hour']:02d}" for task in pending]
    remaining = set(selected)
    if not selected:
        return {
            "stage": stage,
            "workers": workers,
            "dispatched": 0,
            "completed": sorted(completed),
            "failed": [],
            "remaining": [],
            "skipped_completed": skipped_completed,
            "batch_complete": True,
        }
    batch_root = f"{attempt_state_prefix(cfg)}/runs/catchup/batches/"
    batch_lister = BoundedLister(
        client,
        cfg["limits"]["inventory_pages"],
        cfg["limits"]["inventory_objects"],
        time.monotonic() + cfg["limits"]["inventory_seconds"],
    )
    batch_objects, _ = batch_lister.list(cfg["bucket"], batch_root)
    existing = []
    started_markers = {}
    for item in batch_objects:
        match = re.search(r"/batch-(\d{4})/started\.json$", item.get("Key", ""))
        if match:
            number = int(match.group(1))
            existing.append(number)
            started_markers[number] = item["Key"]
    for number, key in sorted(started_markers.items()):
        started = get_optional(client, cfg["bucket"], key)
        completed_marker = get_optional(
            client, cfg["bucket"], f"{batch_root}batch-{number:04d}/complete.json"
        )
        if (
            not isinstance(started, dict)
            or started.get("schema") != "catchup-stage-start-v1"
            or started.get("attempt_id") != cfg["attempt_id"]
            or started.get("batch_number") != number
            or not isinstance(started.get("selected"), list)
            or not started.get("selected")
            or len(set(started["selected"])) != len(started["selected"])
        ):
            raise RuntimeError(
                f"catch-up batch {number:04d} start marker is malformed; inspect state before continuation"
            )
        if completed_marker is not None and (
            not isinstance(completed_marker, dict)
            or completed_marker.get("state") != "completed"
            or completed_marker.get("run_id") != started.get("run_id")
            or completed_marker.get("completed") != started.get("selected")
        ):
            raise RuntimeError(
                f"catch-up batch {number:04d} completion marker conflicts with its start record"
            )
    batch_number = max(existing, default=0) + 1
    run_id = (
        f"{cfg['attempt_id']}-{stage}-batch-{batch_number:04d}-{uuid.uuid4().hex[:8]}"
    )
    progress = localdir / "progress"
    progress.mkdir(exist_ok=True)
    event_path = progress / f"{run_id}.jsonl"
    metrics_path = progress / f"{run_id}-resources.jsonl"
    events = {
        "completed": completed,
        "failed": failed,
        "remaining": remaining,
        "last_upload": 0,
    }
    if stage == "catchup" and not manifest.get("source_inventory_reuse"):
        eligibility = manifest.get("tuning_eligibility", {})
        required_stages = (
            ("tune4",) if eligibility.get("four_worker_cohort_valid") else ()
        )
        if eligibility.get("eight_worker_comparison_valid"):
            required_stages += ("tune8",)
        for required_stage in required_stages:
            key = f"{attempt_state_prefix(cfg)}/runs/tuning/{required_stage}-complete.json"
            marker = get_optional(client, cfg["bucket"], key)
            if marker is None or marker.get("state") != "completed":
                if required_stage == "tune8" and not manifest.get(
                    "tuning_eligibility", {}
                ).get("eight_worker_comparison_valid"):
                    continue
                raise RuntimeError(f"{required_stage} must complete before catchup")
            if (
                len(marker.get("completed", [])) != 8
                or marker.get("resource_summary", {}).get("completed_hours") != 8
            ):
                raise RuntimeError(
                    f"{required_stage} completion receipt does not certify a full 8-hour cohort"
                )
    window_name = f"catchup-batch-{batch_number:04d}"
    window, window_remaining = attempt_window(
        client, cfg, window_name, cfg["limits"]["catchup_total_seconds"]
    )
    if window_remaining <= 0:
        raise RuntimeError(f"{stage} wall-clock window expired; no further dispatch")
    if pending and window_remaining < 3:
        raise RuntimeError(
            f"{stage} has less than the driver's minimum task deadline remaining"
        )
    window_deadline = time.monotonic() + window_remaining
    stage_key = f"{batch_root}batch-{batch_number:04d}/started.json"
    put_json(
        client,
        cfg,
        cfg["bucket"],
        stage_key,
        {
            "schema": "catchup-stage-start-v1",
            "attempt_id": cfg["attempt_id"],
            "stage": stage,
            "batch_number": batch_number,
            "max_hours": max_hours,
            "run_id": run_id,
            "selected": selected,
            "started_utc": dt.datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        },
        conditional=True,
    )
    abort = False
    try:
        progress_update(
            client, cfg, localdir, manifest, run_id, "starting", events, True
        )
    except Exception as exc:
        failed.append(
            {
                "task": "progress_upload_before_dispatch",
                "error": safe_text(type(exc).__name__ + ": " + str(exc)),
            }
        )
        abort = True
    catalog = manifest["catalog"]
    env = runtime_env(cfg)
    sampler = ResourceSampler(metrics_path, cfg["spill_directory"])
    sampler.start()
    running = {}
    dispatched = 0
    last_update = time.monotonic()
    start = time.monotonic()
    measured_completed = set()
    try:
        while pending or running:
            if STOP_REQUESTED.is_set():
                abort = True
            if (localdir / "STOP_AFTER_ACTIVE").exists() and not abort:
                abort = True
                append_jsonl(
                    event_path,
                    {
                        "event": "drain_requested",
                        "note": "stop marker found; active hours finish within existing deadlines; no new dispatch",
                    },
                )
            if time.monotonic() >= window_deadline and not abort:
                abort = True
                failed.append(
                    {
                        "task": "run_window",
                        "error": "stage wall-clock window expired; active groups terminated",
                    }
                )
                for entry in list(running.values()):
                    entry["forced_failure"] = "stage wall-clock window expired"
                try:
                    terminate_groups([entry["proc"] for entry in running.values()])
                except Exception as exc:
                    failed.append(
                        {
                            "task": "run_window",
                            "error": safe_text(type(exc).__name__ + ": " + str(exc)),
                        }
                    )
                    for entry in running.values():
                        entry["forced_failure"] = "process-group termination failed"
            while (
                pending
                and not abort
                and len(running) < workers
                and time.monotonic() + 3 < window_deadline
            ):
                task = pending.pop(0)
                task_id = f"{task['date']}T{task['hour']:02d}"
                try:
                    source_recheck_before(client, cfg, task, catalog["families"])
                    outputs = bounded_output_inventory(
                        client, cfg, {**task, "output_families": catalog["families"]}
                    )
                    if any(outputs.values()):
                        raise RuntimeError(
                            "destination appeared after inventory; refusing overwrite"
                        )
                    report = verify_report_path(
                        localdir
                        / "progress"
                        / f"{run_id}-{task['date']}-h{task['hour']:02d}.jsonl",
                        cfg,
                        run_id,
                        task,
                    )
                    spilldir = (
                        Path(cfg["spill_directory"])
                        / cfg["attempt_id"]
                        / task["date"]
                        / f"hour-{task['hour']:02d}"
                    )
                    spilldir.mkdir(parents=True, exist_ok=False)
                    task["task_deadline_seconds"] = min(
                        TASK_TIMEOUT, int(window_deadline - time.monotonic())
                    )
                    if task["task_deadline_seconds"] < 3:
                        raise RuntimeError(
                            "less than the driver's minimum deadline remains in the run window"
                        )
                    cmd = make_command(cfg, task, report)
                    verify_compactor_args(cmd, cfg, task)
                    log_path = (
                        localdir
                        / "progress"
                        / f"{run_id}-{task['date']}-h{task['hour']:02d}.log"
                    )
                    verify_task_log_path(log_path, cfg, run_id, task)
                    log_stream = log_path.open("xb")
                    try:
                        proc = subprocess.Popen(
                            cmd,
                            cwd=cfg["repo"],
                            stdout=log_stream,
                            stderr=subprocess.STDOUT,
                            env=env,
                            start_new_session=True,
                            close_fds=True,
                        )
                    except Exception:
                        log_stream.close()
                        raise
                    log_stream.close()
                    with LOCK:
                        ACTIVE.add(proc)
                    running[proc.pid] = {
                        "proc": proc,
                        "task": task,
                        "task_id": task_id,
                        "started": time.monotonic(),
                        "report": report,
                        "log": log_path,
                        "timeout": task["task_deadline_seconds"],
                    }
                    dispatched += 1
                    append_jsonl(
                        event_path,
                        {
                            "event": "started",
                            "task": task_id,
                            "workers": workers,
                            "command_profile": "default",
                            "utc": dt.datetime.now(UTC).isoformat(),
                        },
                    )
                except Exception as exc:
                    failed.append(
                        {
                            "task": task_id,
                            "error": safe_text(type(exc).__name__ + ": " + str(exc)),
                        }
                    )
                    abort = True
                    break
            if (
                pending
                and not running
                and not abort
                and time.monotonic() + 3 >= window_deadline
            ):
                abort = True
                failed.append(
                    {
                        "task": "run_window",
                        "error": "insufficient remaining window for the minimum task deadline; remaining work preserved",
                    }
                )
            for pid, entry in list(running.items()):
                proc = entry["proc"]
                timed_out = (
                    time.monotonic() - entry["started"] > entry["timeout"]
                    or STOP_REQUESTED.is_set()
                    or bool(entry.get("forced_failure"))
                    or time.monotonic() >= window_deadline
                )
                if timed_out:
                    # A deadline or external stop is a task failure even if the
                    # child has not exited yet. Stop filling other worker slots.
                    abort = True
                    if proc.poll() is None:
                        try:
                            code = terminate_group(proc)
                        except Exception as exc:
                            code = proc.poll()
                            entry["forced_failure"] = safe_text(
                                type(exc).__name__ + ": " + str(exc)
                            )
                    else:
                        code = proc.poll()
                    failure = (
                        entry.get("forced_failure")
                        or "task/run wall-clock or signal deadline reached; task cannot be certified"
                    )
                else:
                    code = proc.poll()
                    failure = None
                if code is None:
                    continue
                running.pop(pid)
                with LOCK:
                    ACTIVE.discard(proc)
                try:
                    sanitize_log(entry["log"])
                except Exception as exc:
                    failure = safe_text(type(exc).__name__ + ": " + str(exc))
                    failed.append(
                        {
                            "task": entry["task_id"],
                            "error": "driver log sanitization failed: " + failure,
                        }
                    )
                    abort = True
                task = entry["task"]
                task_id = entry["task_id"]
                try:
                    if any(
                        item.get("task") == task_id
                        and item.get("error", "").startswith(
                            "driver log sanitization failed"
                        )
                        for item in failed
                    ):
                        raise RuntimeError(
                            "driver log could not be sanitized; task completion will not be certified"
                        )
                    if failure:
                        raise RuntimeError(failure)
                    # Revalidate source identities immediately before receipt commit;
                    # no destination LIST pass is repeated here.
                    source_recheck(client, cfg, task, catalog["families"])
                    if code != 0:
                        raise RuntimeError(f"compactor exit code {code}")
                    if not entry["report"].is_file():
                        raise RuntimeError("compactor JSONL report missing")
                    if entry["report"].stat().st_size > 32 * 1024**2:
                        raise RuntimeError(
                            "compactor JSONL report exceeds 32 MiB bound"
                        )
                    records = []
                    for line in entry["report"].read_text().splitlines():
                        if not line.strip():
                            continue
                        record = json.loads(line)
                        if not isinstance(record, dict):
                            raise RuntimeError(
                                "compactor report contains a non-object JSON record"
                            )
                        records.append(record)
                    outputs = bounded_output_inventory(
                        client, cfg, {**task, "output_families": catalog["families"]}
                    )
                    for family in catalog["families"]:
                        outputs.setdefault(family, [])
                    receipt = write_receipt(
                        client, cfg, catalog, task, records, outputs, run_id
                    )
                    task["source_rows"] = sum(
                        (r.get("source_rows") or 0) for r in records
                    )
                    task["output_rows"] = sum(
                        (r.get("output_rows") or 0) for r in records
                    )
                    for field in (
                        "boto_s3_operations",
                        "duckdb_http_requests",
                        "boto_footer_bytes",
                    ):
                        values = [r.get(field) for r in records]
                        task[field] = (
                            sum(values)
                            if all(type(value) is int for value in values)
                            else None
                        )
                    task["footer_bytes"] = task.pop("boto_footer_bytes")
                    task["output_files"] = sum(
                        (r.get("output_files") or 0) for r in records
                    )
                    task["output_bytes"] = sum(
                        (r.get("output_bytes") or 0) for r in records
                    )
                    task["source_keys"] = sum(
                        (r.get("source_files") or 0) for r in records
                    )
                    task["output_keys"] = task["output_files"]
                    completed.add(task_id)
                    remaining.discard(task_id)
                    measured_completed.add(task_id)
                    append_jsonl(
                        event_path,
                        {
                            "event": "completed_receipt_written",
                            "task": task_id,
                            "source_files": task["source_files"],
                            "source_bytes": task["source_bytes"],
                            "source_rows": task["source_rows"],
                            "output_rows": task["output_rows"],
                            "output_files": task["output_files"],
                            "output_bytes": task["output_bytes"],
                            "boto_s3_operations": task["boto_s3_operations"],
                            "duckdb_http_requests": task["duckdb_http_requests"],
                            "footer_bytes": task["footer_bytes"],
                            "outputs_digest": receipt["outputs_digest"],
                            "elapsed_seconds": round(
                                time.monotonic() - entry["started"], 2
                            ),
                        },
                    )
                except Exception as exc:
                    failure = safe_text(type(exc).__name__ + ": " + str(exc))
                    if not any(
                        item.get("task") == task_id and item.get("error") == failure
                        for item in failed
                    ):
                        failed.append({"task": task_id, "error": failure})
                    append_jsonl(
                        event_path,
                        {
                            "event": "failed_or_uncertified",
                            "task": task_id,
                            "error": failure,
                        },
                    )
                    abort = True
            events["completed"] = completed
            events["failed"] = failed
            events["remaining"] = remaining
            if time.monotonic() - last_update >= 60:
                try:
                    progress_update(
                        client,
                        cfg,
                        localdir,
                        manifest,
                        run_id,
                        "running" if not abort else "draining_after_failure",
                        events,
                    )
                except Exception as exc:
                    failed.append(
                        {
                            "task": "progress_upload",
                            "error": safe_text(type(exc).__name__ + ": " + str(exc)),
                        }
                    )
                    abort = True
                    # Retain in-flight completion evidence; stop new dispatches
                    # and let these bounded tasks drain. Overall timeout/signal
                    # handling still forcibly terminates process groups.
                last_update = time.monotonic()
            if abort:
                # No new dispatches. Let in-flight successful compactions finish and certify.
                pass
            if running:
                time.sleep(0.25)
            elif abort:
                break
    finally:
        for entry in list(running.values()):
            try:
                terminate_groups([entry["proc"]])
            except Exception as exc:
                failed.append(
                    {
                        "task": entry["task_id"],
                        "error": safe_text(type(exc).__name__ + ": " + str(exc)),
                    }
                )
            with LOCK:
                ACTIVE.discard(entry["proc"])
        resource_rows = sampler.close()
    # Publish all task logs, JSONL and resource samples. Upload failure is a run failure.
    events.update(
        completed=completed,
        failed=failed,
        remaining=remaining,
        resource_summary=summarize_metrics(
            resource_rows, measured_completed, all_tasks, start
        ),
    )
    try:
        progress_update(
            client,
            cfg,
            localdir,
            manifest,
            run_id,
            "failed" if failed or remaining else "completed",
            events,
            True,
        )
        if not failed and not remaining:
            marker = {
                "schema": "catchup-cohort-complete-v1",
                "attempt_id": cfg["attempt_id"],
                "stage": stage,
                "batch_number": batch_number,
                "workers": workers,
                "state": "completed",
                "run_id": run_id,
                "completed": sorted(selected),
                "resource_summary": events.get("resource_summary", {}),
                "completed_utc": dt.datetime.now(UTC)
                .isoformat()
                .replace("+00:00", "Z"),
            }
            marker_key = f"{batch_root}batch-{batch_number:04d}/complete.json"
            put_json(client, cfg, cfg["bucket"], marker_key, marker, conditional=True)
            if stage == "tune8":
                tune4 = get_optional(
                    client,
                    cfg["bucket"],
                    f"{attempt_state_prefix(cfg)}/runs/tuning/tune4-complete.json",
                )
                eta_manifest = {
                    **manifest,
                    "tasks": [{**t, "state": "pending"} for t in manifest["tasks"]],
                }
                eta_manifest["catchup_tasks"] = list(manifest.get("catchup_tasks", []))
                add_eta(eta_manifest, {"tune4": tune4 or {}, "tune8": marker})
                eta = {
                    "schema": "catchup-eta-v1",
                    "attempt_id": cfg["attempt_id"],
                    "inventory_digest": manifest["inventory_digest"],
                    **eta_manifest["catchup_eta"],
                }
                write_json(progress / f"{run_id}-catchup-eta.json", eta)
                key = f"{cfg['results_prefix'].rstrip('/')}/{run_id}/{run_id}-catchup-eta.json"
                client.put_object(
                    Bucket=cfg["bucket"],
                    Key=key,
                    Body=(json.dumps(eta, sort_keys=True) + "\n").encode(),
                    ContentType="application/json",
                )
            if stage == "catchup":
                rows = []
                for t in manifest["tasks"]:
                    if f"{t['date']}T{t['hour']:02d}" in manifest["catchup_tasks"]:
                        task_id = f"{t['date']}T{t['hour']:02d}"
                        if task_id in completed:
                            rows.append({**t, "state": "complete"})
                        else:
                            rows.append({**t, "state": "pending"})
                remaining_manifest = {
                    **manifest,
                    "tasks": rows,
                    "catchup_tasks": [
                        f"{t['date']}T{t['hour']:02d}"
                        for t in rows
                        if t["state"] == "pending"
                    ],
                }
                tune4 = get_optional(
                    client,
                    cfg["bucket"],
                    f"{attempt_state_prefix(cfg)}/runs/tuning/tune4-complete.json",
                )
                tune8 = get_optional(
                    client,
                    cfg["bucket"],
                    f"{attempt_state_prefix(cfg)}/runs/tuning/tune8-complete.json",
                )
                add_eta(
                    remaining_manifest, {"tune4": tune4 or {}, "tune8": tune8 or {}}
                )
                eta = {
                    "schema": "catchup-eta-v1",
                    "attempt_id": cfg["attempt_id"],
                    "inventory_digest": manifest["inventory_digest"],
                    **remaining_manifest["catchup_eta"],
                }
                write_json(progress / f"{run_id}-catchup-eta.json", eta)
                key = f"{cfg['results_prefix'].rstrip('/')}/{run_id}/{run_id}-catchup-eta.json"
                client.put_object(
                    Bucket=cfg["bucket"],
                    Key=key,
                    Body=(json.dumps(eta, sort_keys=True) + "\n").encode(),
                    ContentType="application/json",
                )
    except Exception as exc:
        failed.append(
            {
                "task": "progress_upload",
                "error": safe_text(type(exc).__name__ + ": " + str(exc)),
            }
        )
        events.update(failed=failed)
        try:
            p = progress / "local-final-status.json"
            write_json(
                p,
                {
                    "attempt_id": cfg["attempt_id"],
                    "run_id": run_id,
                    "state": "failed_progress_upload",
                    "error": failed[-1],
                    "completed": sorted(completed),
                    "remaining": sorted(remaining),
                },
            )
        except Exception:
            pass
    if failed or remaining:
        try:
            progress_update(
                client, cfg, localdir, manifest, run_id, "failed", events, True
            )
        except Exception as exc:
            failed.append(
                {
                    "task": "final_failure_status",
                    "error": safe_text(type(exc).__name__ + ": " + str(exc)),
                }
            )
    deferred_ids = [f"{task['date']}T{task['hour']:02d}" for task in deferred]
    return {
        "run_id": run_id,
        "stage": stage,
        "workers": workers,
        "max_hours": max_hours,
        "dispatched": dispatched,
        "skipped_completed": skipped_completed,
        "completed": sorted(completed),
        "failed": failed,
        "remaining": sorted(set(remaining) | set(deferred_ids)),
        "batch_complete": not failed and not remaining,
        "resource_summary": events.get("resource_summary", {}),
    }


def summarize_metrics(rows, completed, tasks, start):
    elapsed = max(0.001, time.monotonic() - start)
    files = sum(tasks[k]["source_files"] for k in completed)
    size = sum(tasks[k]["source_bytes"] for k in completed)
    source_rows = sum(tasks[k].get("source_rows", 0) for k in completed)
    output_rows = sum(tasks[k].get("output_rows", 0) for k in completed)

    def measured_sum(key):
        values = [tasks[k].get(key) for k in completed]
        return (
            sum(values)
            if values and all(type(value) is int for value in values)
            else None
        )

    s3_ops = measured_sum("boto_s3_operations")
    http_requests = measured_sum("duckdb_http_requests")
    output_files = sum(tasks[k].get("output_files", 0) for k in completed)
    output_bytes = sum(tasks[k].get("output_bytes", 0) for k in completed)
    footer_bytes = measured_sum("footer_bytes")
    cpu = [
        x["host_cpu_busy_fraction"]
        for x in rows
        if x.get("host_cpu_busy_fraction") is not None
    ]
    rss = [
        x["active_compactor_rss_bytes"]
        for x in rows
        if x.get("active_compactor_rss_bytes") is not None
    ]
    mem = [
        x["mem_available_bytes"]
        for x in rows
        if x.get("mem_available_bytes") is not None
    ]
    spill = [
        x["spill_free_bytes"] for x in rows if x.get("spill_free_bytes") is not None
    ]
    return {
        "completed_hours": len(completed),
        "completed_source_files": files,
        "completed_input_bytes": size,
        "completed_source_rows": source_rows,
        "completed_output_rows": output_rows,
        "completed_source_keys": sum(tasks[k].get("source_keys", 0) for k in completed),
        "completed_output_files": output_files,
        "completed_output_bytes": output_bytes,
        "completed_footer_bytes": footer_bytes,
        "completed_boto_s3_operations": s3_ops,
        "completed_duckdb_http_requests": http_requests,
        "wall_seconds": round(elapsed, 2),
        "files_per_second": round(files / elapsed, 3),
        "input_bytes_per_second": round(size / elapsed, 1),
        "source_rows_per_second": round(source_rows / elapsed, 1),
        "output_rows_per_second": round(output_rows / elapsed, 1),
        "host_cpu_busy_fraction_mean": round(sum(cpu) / len(cpu), 3) if cpu else None,
        "active_compactor_rss_bytes_max": max(rss, default=None),
        "mem_available_bytes_min": min(mem, default=None),
        "spill_free_bytes_min": min(spill, default=None),
        "host_cpu_iowait_fraction_mean": round(
            sum(
                x["host_cpu_iowait_fraction"]
                for x in rows
                if x.get("host_cpu_iowait_fraction") is not None
            )
            / max(1, sum(x.get("host_cpu_iowait_fraction") is not None for x in rows)),
            3,
        )
        if rows
        else None,
        "limitations": "CPU/network counters are host-wide; RSS includes observed compactor parents/direct children; disk throughput is omitted to avoid counting both devices and partitions; S3 SDK counters exclude DuckDB httpfs operations/retries. Missing driver metrics are null, not zero.",
    }


def status_command(cfg, localdir):
    path = localdir / "inventory.json"
    if not path.exists():
        return {"inventory": "missing", "progress_files": []}
    manifest = json.loads(path.read_text())
    files = []
    for p in (
        sorted((localdir / "progress").glob("*"))
        if (localdir / "progress").exists()
        else []
    ):
        if p.is_file():
            files.append({"name": p.name, "bytes": p.stat().st_size})
    state = {
        "inventory_digest": manifest["inventory_digest"],
        "cutoff_exclusive_utc": manifest["cutoff_exclusive_utc"],
        "task_count": len(manifest["tasks"]),
        "pending_at_inventory": sum(t["state"] == "pending" for t in manifest["tasks"]),
        "blocked": manifest["blocked_count"],
        "unknown_routes": len(manifest["unknown_routes"]),
        "unknown_destination_routes": manifest.get("unknown_destination_routes", {}),
        "daily_growth": manifest.get("daily_growth", {}),
        "tuning_cohort_summary": manifest.get("tuning_cohort_summary", []),
        "tuning_eligibility": manifest.get("tuning_eligibility", {}),
        "files": files,
    }
    for name in ("tune4", "tune8", "catchup"):
        run_files = (
            sorted((localdir / "progress").glob(f"*-{name}-*.jsonl"))
            if (localdir / "progress").exists()
            else []
        )
        events = []
        for item in run_files:
            for line in item.read_text().splitlines():
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        state.setdefault("run_events", {})[name] = [
            {
                k: e[k]
                for k in (
                    "event",
                    "task",
                    "source_files",
                    "source_bytes",
                    "source_rows",
                    "output_rows",
                    "elapsed_seconds",
                    "error",
                )
                if k in e
            }
            for e in events
        ]
    eta_files = (
        sorted((localdir / "progress").glob("*-catchup-eta.json"))
        if (localdir / "progress").exists()
        else []
    )
    if eta_files:
        try:
            state["catchup_eta"] = json.loads(eta_files[-1].read_text())
        except (json.JSONDecodeError, OSError):
            state["catchup_eta"] = {"error": "local ETA JSON is unreadable"}
    return state


def inventory_stdout_summary(cfg, result, localdir):
    return {
        "attempt_id": cfg["attempt_id"],
        "cutoff_exclusive_utc": result["cutoff_exclusive_utc"],
        "tasks": len(result["tasks"]),
        "batches": len(result["batches"]),
        "tuning_tasks": len(result["tuning_tasks"]),
        "catchup_tasks": len(result["catchup_tasks"]),
        "blocked": result["blocked_count"],
        "unknown_routes": len(result["unknown_routes"]),
        "daily_growth_summary": result["daily_growth_summary"],
        "tuning_cohort_summary": result["tuning_cohort_summary"],
        "tuning_eligibility": result["tuning_eligibility"],
        "inventory_digest": result["inventory_digest"],
        "listing_pages": result["listing_pages"],
        "listed_objects": result["listed_objects"],
        "destination_routes_listed": result["destination_routes_listed"],
        "manifest": str(localdir / "inventory.json"),
        "manifest_s3_uri": f"s3://{cfg['bucket']}/{cfg['state_prefix'].rstrip('/')}/attempts/{cfg['attempt_id']}/inventory.json",
    }
