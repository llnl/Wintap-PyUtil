"""Bounded direct-S3 transport and fixed-contract hourly writer."""

from __future__ import annotations

import json
import re
import threading
import time
from datetime import datetime
from urllib.parse import urlsplit

import boto3
import duckdb
from botocore.config import Config

from .config import CompactionError
from .contracts import CONTRACT_DIGEST, CONTRACT_ID, FAMILIES, projection_sql
from .local_compaction import (
    _footer_columns,
    _grouped_projection_query,
    _output_optional_fields,
    _output_validation_counts_for_path,
    _validation_sql,
    _variant_counts,
)


class TaskLimits:
    def __init__(
        self,
        *,
        max_files,
        max_input_bytes,
        max_output_bytes,
        max_footer_bytes,
        max_task_seconds,
        max_list_pages,
        max_task_requests=128,
        max_output_files=None,
        max_output_objects=None,
    ):
        self.max_files = max_files
        self.max_input_bytes = max_input_bytes
        self.max_output_bytes = max_output_bytes
        self.max_footer_bytes = max_footer_bytes
        self.max_task_seconds = max_task_seconds
        self.max_list_pages = max_list_pages
        self.max_task_requests = max_task_requests
        self.max_output_files = (
            max_files if max_output_files is None else max_output_files
        )
        self.max_output_objects = (
            max_files if max_output_objects is None else max_output_objects
        )
        values = (
            self.max_files,
            self.max_input_bytes,
            self.max_output_bytes,
            self.max_footer_bytes,
            self.max_task_seconds,
            self.max_list_pages,
            self.max_task_requests,
            self.max_output_files,
            self.max_output_objects,
        )
        if any(type(value) is not int or value <= 0 for value in values):
            raise CompactionError("S3 task limits must be positive integers")
        self.started = time.monotonic()
        self.requests = self.pages = self.footer_bytes = 0
        self.copy_attempted = False
        self.stage = "inventory"

    def check(self):
        if time.monotonic() - self.started >= self.max_task_seconds:
            raise CompactionError("Per-hour task wall-clock budget exceeded")

    def request(self, *, page=False):
        self.check()
        self.requests += 1
        self.pages += int(page)
        if self.requests > self.max_task_requests:
            raise CompactionError("S3 task request-count budget exceeded")
        if self.pages > self.max_list_pages:
            raise CompactionError("S3 listing-page budget exceeded")


def s3_location(uri: str):
    parsed = urlsplit(uri)
    if (
        parsed.scheme != "s3"
        or not parsed.netloc
        or parsed.query
        or parsed.fragment
        or parsed.port is not None
        or parsed.username
        or parsed.password
        or "\\" in parsed.path
        or "%" in parsed.path
        or any(p in {".", ".."} for p in parsed.path.split("/"))
        or re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", parsed.netloc) is None
    ):
        raise CompactionError("S3 roots must be explicit s3://bucket/prefix URIs")
    return parsed.netloc, parsed.path.strip("/")


def s3_roots_separate(source, destination):
    sb, sp = s3_location(source)
    db, dp = s3_location(destination)
    overlap = (
        sp == dp
        or not sp
        or not dp
        or sp.startswith(dp + "/")
        or dp.startswith(sp + "/")
    )
    if sb == db and overlap:
        raise CompactionError("S3 source and destination prefixes must be separate")
    if not dp or not sp:
        raise CompactionError("S3 source and destination require scoped prefixes")


def s3_session(*, profile=None, region=None):
    session = boto3.Session(profile_name=profile, region_name=region)
    client = session.client(
        "s3",
        config=Config(
            connect_timeout=3,
            read_timeout=3,
            retries={"total_max_attempts": 1, "mode": "standard"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    return session, client


def _auth_error(exc):
    text = str(exc).lower()
    if _access_denied(exc):
        return False
    return any(
        mark in text
        for mark in (
            "credential_chain",
            "credential chain",
            "unable to get credentials",
            "no credentials",
            "failed to retrieve credentials",
            "missing credentials",
        )
    )


def _access_denied(exc):
    text = str(exc).lower()
    return any(
        marker in text
        for marker in ("accessdenied", "access denied", "403", "forbidden")
    )


def _bad_request(exc):
    response = getattr(exc, "response", {}) or {}
    error = response.get("Error", {}) if isinstance(response, dict) else {}
    code = str(error.get("Code", "")).lower()
    text = str(exc).lower()
    return code in {"invalidrequest", "badrequest", "400"} or any(
        marker in text
        for marker in (
            "invalidargument",
            "invalid request",
            "unexpected content-md5",
            "checksum",
            "400 bad request",
        )
    )


def _sdk_failure(exc, operation):
    response = getattr(exc, "response", {}) or {}
    error = response.get("Error", {}) if isinstance(response, dict) else {}
    code = str(error.get("Code", "")).lower()
    text = str(exc).lower()
    if code in {"accessdenied", "403", "forbidden", "allaccessdisabled"} or any(
        marker in text for marker in ("accessdenied", "403 forbidden", "forbidden")
    ):
        return CompactionError(f"S3 {operation} denied by configured credentials")
    if _bad_request(exc):
        return CompactionError(
            f"S3 {operation} rejected the request or endpoint API parameters"
        )
    return CompactionError(f"S3 {operation} failed; check endpoint and retry")


def _secret(conn, session, *, profile, region, resolved=False):
    try:
        clauses = ["TYPE S3"]
        if resolved:
            credentials = session.get_credentials()
            if credentials is None:
                raise RuntimeError("session has no resolved credentials")
            frozen = credentials.get_frozen_credentials()
            clauses.extend(
                [
                    "PROVIDER config",
                    "KEY_ID '" + frozen.access_key.replace("'", "''") + "'",
                    "SECRET '" + frozen.secret_key.replace("'", "''") + "'",
                ]
            )
            if frozen.token:
                clauses.append(
                    "SESSION_TOKEN '" + frozen.token.replace("'", "''") + "'"
                )
        else:
            clauses.append("PROVIDER credential_chain")
            if profile:
                clauses.extend(
                    ["CHAIN config", "PROFILE '" + profile.replace("'", "''") + "'"]
                )
        if region:
            clauses.append("REGION '" + region.replace("'", "''") + "'")
        conn.execute("CREATE OR REPLACE SECRET rc03_s3 (" + ", ".join(clauses) + ")")
    except Exception as exc:
        error = CompactionError("Unable to configure in-memory S3 credentials")
        error.auth_fallback_allowed = _auth_error(exc)
        error.permission_denied = _access_denied(exc)
        raise error from None


def _read_probe(conn, session, uri, *, profile, region, resolved=False):
    try:
        conn.execute("SELECT * FROM read_parquet(?) LIMIT 0", [uri]).fetchall()
    except Exception as exc:
        if not _auth_error(exc):
            if _access_denied(exc):
                raise CompactionError(
                    "DuckDB S3 read was denied by configured credentials; "
                    "no STS or credential fallback was attempted"
                ) from None
            raise CompactionError(
                "DuckDB S3 read failed; no STS or credential fallback was attempted"
            ) from None
        if not resolved:
            try:
                _secret(conn, session, profile=profile, region=region, resolved=True)
            except CompactionError:
                error = CompactionError(
                    "DuckDB credential chain failed and resolved credentials "
                    "could not be configured"
                )
                error.credential_resolution_failure = True
                raise error from None
            resolved = True
        try:
            conn.execute("SELECT * FROM read_parquet(?) LIMIT 0", [uri]).fetchall()
        except Exception:
            raise CompactionError(
                "DuckDB S3 authentication failed using configured and resolved "
                "credentials"
            ) from None
    return resolved


def _configure_secret(conn, session, *, profile, region):
    try:
        _secret(conn, session, profile=profile, region=region)
        return False
    except CompactionError as exc:
        if not getattr(exc, "auth_fallback_allowed", False):
            raise
        _secret(conn, session, profile=profile, region=region, resolved=True)
        return True


class _QueryDeadline:
    def __init__(self, conn, seconds):
        self.conn = conn
        self.seconds = max(0.001, seconds)
        self.expired = threading.Event()
        self.timer = threading.Timer(self.seconds, self._interrupt)

    def _interrupt(self):
        self.expired.set()
        try:
            self.conn.interrupt()
        except Exception:
            pass

    def __enter__(self):
        self.timer.start()
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.timer.cancel()
        if self.expired.is_set():
            raise CompactionError("DuckDB query exceeded per-task time budget") from exc


class _DeadlineResult:
    def __init__(self, result, limits):
        self._result = result
        self._limits = limits

    def _fetch(self, method, *args, **kwargs):
        self._limits.check()
        deadline = self._limits.max_task_seconds - (
            time.monotonic() - self._limits.started
        )
        with _QueryDeadline(self._connection, deadline):
            result = method(*args, **kwargs)
        self._limits.check()
        return result

    @property
    def _connection(self):
        return self._limits.connection

    def fetchall(self):
        return self._fetch(self._result.fetchall)

    def fetchone(self):
        return self._fetch(self._result.fetchone)

    def fetchmany(self, size=1):
        return self._fetch(self._result.fetchmany, size)

    def fetchdf(self, *args, **kwargs):
        return self._fetch(self._result.fetchdf, *args, **kwargs)

    def fetch_arrow_table(self, *args, **kwargs):
        return self._fetch(self._result.fetch_arrow_table, *args, **kwargs)


class _DeadlineConnection:
    """Apply the remaining per-task deadline to every DuckDB statement."""

    def __init__(self, connection, limits):
        self._connection = connection
        self._limits = limits

    def execute(self, *args, **kwargs):
        self._limits.check()
        deadline = self._limits.max_task_seconds - (
            time.monotonic() - self._limits.started
        )
        with _QueryDeadline(self._connection, deadline):
            result = self._connection.execute(*args, **kwargs)
        self._limits.check()
        self._limits.connection = self._connection
        return _DeadlineResult(result, self._limits)


def _sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def _prefix(family, hour):
    return f"{family}/dayPK={hour:%Y%m%d}/hourPK={hour:%H}/"


def _list(
    client, bucket, prefix, limits, *, max_files, max_bytes, network_source=False
):
    if type(max_files) is not int or max_files <= 0:
        raise CompactionError("S3 object-count budget must be positive")
    if type(max_bytes) is not int or max_bytes <= 0:
        raise CompactionError("S3 aggregate byte budget must be positive")
    token, objects, total = None, [], 0
    while True:
        limits.request(page=True)
        request = {
            "Bucket": bucket,
            "Prefix": prefix,
            "MaxKeys": min(1000, max(1, max_files + 1 - len(objects))),
        }
        if token:
            request["ContinuationToken"] = token
        try:
            response = client.list_objects_v2(**request)
        except Exception as exc:
            raise _sdk_failure(exc, "LIST") from None
        prefix_items = response.get("Contents", [])
        for item in prefix_items:
            if (
                not isinstance(item, dict)
                or not isinstance(item.get("Key"), str)
                or type(item.get("Size")) is not int
                or item["Size"] < 0
                or not item.get("ETag")
                or item.get("LastModified") is None
            ):
                raise CompactionError(
                    "S3 inventory contains incomplete object identity"
                )
            if not item["Key"].startswith(prefix):
                raise CompactionError("S3 LIST returned a key outside requested prefix")
            relative = item["Key"][len(prefix) :]
            if network_source:
                pieces = relative.split("/")
                if (
                    len(pieces) < 2
                    or pieces[0] not in {"protoPK=tcp", "protoPK=udp"}
                    or any(not part for part in pieces)
                    or not pieces[-1].lower().endswith(".parquet")
                ):
                    raise CompactionError(
                        "Network S3 source must be protoPK=tcp|udp/**/<file>.parquet"
                    )
            elif item["Key"].endswith("/") or "/" in relative:
                raise CompactionError("S3 hourly prefix contains nested/marker objects")
            total += item["Size"]
            objects.append(item)
            if len(objects) > max_files:
                raise CompactionError("S3 object-count budget exceeded")
            if total > max_bytes:
                raise CompactionError("S3 aggregate byte budget exceeded")
        if len(objects) > max_files:
            raise CompactionError("S3 object-count budget exceeded")
        if total > max_bytes:
            raise CompactionError("S3 aggregate byte budget exceeded")
        if not response.get("IsTruncated"):
            return objects, total
        token = response.get("NextContinuationToken")
        if not token:
            raise CompactionError("S3 LIST omitted continuation token")


def _identity(items):
    if any(not isinstance(item.get("LastModified"), datetime) for item in items):
        raise CompactionError("S3 inventory contains an invalid modification time")
    if any(not item.get("ETag") for item in items):
        raise CompactionError("S3 inventory contains an empty ETag")
    if any(
        not isinstance(item.get("LastModified"), datetime)
        or item["LastModified"].utcoffset() is None
        or item["LastModified"].utcoffset().total_seconds() != 0
        for item in items
    ):
        raise CompactionError("S3 inventory modification times must be UTC")
    identities = tuple(
        sorted(
            (
                i["Key"],
                int(i["Size"]),
                str(i.get("ETag", "")),
                i["LastModified"].isoformat(),
            )
            for i in items
        )
    )
    if len({item[0] for item in identities}) != len(identities):
        raise CompactionError("S3 inventory contains duplicate object keys")
    return identities


def _footer_budget(client, bucket, item, limits):
    if type(limits.max_footer_bytes) is not int or limits.max_footer_bytes <= 0:
        raise CompactionError("Parquet footer byte budget must be positive")
    size = int(item["Size"])
    if size < 8:
        raise CompactionError("Source Parquet object is too small")
    limits.request()
    try:
        tail = client.get_object(
            Bucket=bucket,
            Key=item["Key"],
            IfMatch=item["ETag"],
            Range=f"bytes={size - 8}-{size - 1}",
        )
        trailer = tail["Body"].read(8)
    except Exception as exc:
        raise _sdk_failure(exc, "GET") from None
    limits.footer_bytes += len(trailer)
    if len(trailer) != 8 or tail.get("ContentLength", 8) != 8 or trailer[4:] != b"PAR1":
        raise CompactionError("Source object has an invalid Parquet trailer")
    footer_size = int.from_bytes(trailer[:4], "little")
    if footer_size <= 0 or footer_size + 8 > size:
        raise CompactionError("Source Parquet footer length is invalid")
    if limits.footer_bytes + footer_size > limits.max_footer_bytes:
        raise CompactionError("Parquet footer byte budget exceeded")
    limits.request()
    try:
        footer = client.get_object(
            Bucket=bucket,
            Key=item["Key"],
            IfMatch=item["ETag"],
            Range=f"bytes={size - footer_size - 8}-{size - 9}",
        )
        body = footer["Body"].read(footer_size)
    except Exception as exc:
        raise _sdk_failure(exc, "GET") from None
    limits.footer_bytes += len(body)
    if (
        len(body) != footer_size
        or footer.get("ContentLength", footer_size) != footer_size
        or limits.footer_bytes > limits.max_footer_bytes
    ):
        raise CompactionError("Parquet footer transfer exceeded its byte budget")


def _check_source_head(client, bucket, item, limits):
    limits.request()
    try:
        head = client.head_object(Bucket=bucket, Key=item["Key"], IfMatch=item["ETag"])
    except Exception as exc:
        if (
            getattr(exc, "response", {})
            .get("ResponseMetadata", {})
            .get("HTTPStatusCode")
            == 412
        ):
            raise CompactionError("S3 source changed after inventory") from None
        raise _sdk_failure(exc, "HEAD") from None
    modified = head.get("LastModified")
    if (
        type(head.get("ContentLength")) is not int
        or head["ContentLength"] != item["Size"]
        or head.get("ETag") != item["ETag"]
        or modified != item["LastModified"]
    ):
        raise CompactionError("S3 source changed after inventory")


def _objects_at(client, bucket, prefix, limits, *, output=False, network_source=False):
    object_limit = limits.max_output_objects if output else limits.max_files
    items, size = _list(
        client,
        bucket,
        prefix,
        limits,
        max_files=object_limit,
        max_bytes=limits.max_output_bytes if output else limits.max_input_bytes,
        network_source=network_source and not output,
    )
    if any(not i["Key"].lower().endswith(".parquet") for i in items):
        raise CompactionError(
            "Hourly S3 prefix contains unsupported non-Parquet objects"
        )
    return items, size


def _assert_inventory(expected, actual):
    expected_identity = _identity(expected)
    actual_identity = _identity(actual)
    if expected_identity != actual_identity:
        raise CompactionError("S3 object inventory changed during task")


def _inventory_snapshot(items):
    return {row[0]: row[1:] for row in _identity(items)}


def _assert_inventory_snapshot(expected, actual):
    if expected != _inventory_snapshot(actual):
        raise CompactionError("S3 object inventory changed during task")


def _check_output_budget(items, size, limits):
    if (
        not items
        or len(items) > limits.max_output_files
        or len(items) > limits.max_output_objects
        or size > limits.max_output_bytes
    ):
        raise CompactionError(
            "S3 output exceeds configured file/byte budget or is missing"
        )
    return items, size


def _existing_output(client, bucket, prefix, limits):
    limits.request(page=True)
    try:
        response = client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    except Exception as exc:
        raise _sdk_failure(exc, "LIST") from None
    items = response.get("Contents", [])
    if not isinstance(items, list):
        raise CompactionError("S3 destination LIST returned an invalid inventory")
    if any(
        not isinstance(item, dict)
        or not isinstance(item.get("Key"), str)
        or not item["Key"].startswith(prefix)
        for item in items
    ):
        raise CompactionError("S3 destination LIST returned a key outside its prefix")
    return bool(items)


def _output_parts(returned_files, bucket):
    if not isinstance(returned_files, (list, tuple)):
        raise CompactionError("DuckDB COPY returned an invalid output inventory")
    parts = []
    for value in returned_files:
        if not isinstance(value, str):
            raise CompactionError("DuckDB COPY returned an invalid output inventory")
        normalized = value.replace("\\", "/")
        if "?" in normalized or "#" in normalized or "%" in normalized:
            raise CompactionError("DuckDB COPY returned an invalid output URI")
        prefix = f"s3://{bucket}/"
        if normalized.startswith(prefix):
            key = normalized[len(prefix) :]
        elif normalized.startswith("s3://"):
            raise CompactionError("DuckDB COPY returned an output outside its bucket")
        else:
            key = normalized.lstrip("/")
            if key.startswith(f"{bucket}/"):
                raise CompactionError("DuckDB COPY returned an ambiguous bucket path")
        if not key or not key.lower().endswith(".parquet"):
            raise CompactionError("DuckDB COPY returned a non-Parquet output path")
        parts.append(key)
    return parts


def _safe_output_path(key, prefix):
    if (
        not isinstance(key, str)
        or not key.startswith(prefix)
        or ".." in key.split("/")
        or "\\" in key
        or "?" in key
        or "#" in key
        or "%" in key
    ):
        raise CompactionError("DuckDB COPY returned a path outside the selected hour")
    return key


def append_jsonl(path, record):
    allowed = {
        "status",
        "stage",
        "error_type",
        "elapsed_seconds",
        "worker_id",
        "credential_source",
        "s3_access_denied",
        "manual_cleanup_required",
        "copy_attempted",
        "family",
        "dayPK",
        "hourPK",
        "source_files",
        "source_bytes",
        "source_rows",
        "output_files",
        "output_bytes",
        "output_rows",
        "contract_id",
        "contract_digest",
        "variant_counts",
        "boto_footer_bytes",
        "boto_s3_operations",
        "duckdb_http_requests",
        "source_object_bytes",
        "output_stored_bytes",
    }
    record = {key: value for key, value in record.items() if key in allowed}
    with open(path, "a", encoding="utf-8") as stream:
        stream.write(json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n")


def _compact_s3_hour(
    client,
    session,
    source_root,
    destination_root,
    family,
    hour,
    limits,
    target_size_bytes,
    *,
    threads=2,
    memory_limit="2GB",
    temp_directory=None,
    temp_limit="8GB",
    profile=None,
    region=None,
):
    if family not in FAMILIES:
        raise CompactionError("Unsupported event family")
    if (
        not isinstance(memory_limit, str)
        or not memory_limit
        or "\x00" in memory_limit
        or not isinstance(temp_limit, str)
        or not temp_limit
        or "\x00" in temp_limit
        or (temp_directory is not None and not isinstance(temp_directory, str))
        or (temp_directory is not None and "\x00" in temp_directory)
    ):
        raise CompactionError("DuckDB memory and temp limits must be non-empty strings")
    if type(limits) is not TaskLimits:
        raise CompactionError("S3 task limits must use TaskLimits")
    if type(target_size_bytes) is not int or target_size_bytes <= 0:
        raise CompactionError("Target size must be a positive integer")
    if type(threads) is not int or threads <= 0:
        raise CompactionError("Thread count must be a positive integer")
    if limits.max_footer_bytes < 8:
        raise CompactionError("Parquet footer budget must allow at least one trailer")
    if (
        hour.tzinfo is None
        or hour.utcoffset() is None
        or hour.utcoffset().total_seconds() != 0
        or hour.minute
        or hour.second
        or hour.microsecond
    ):
        raise CompactionError("Hour must be a UTC hour boundary")
    s3_roots_separate(source_root, destination_root)
    sb, sp = s3_location(source_root)
    db, dp = s3_location(destination_root)
    source_prefix = "/".join(x for x in (sp, _prefix(family, hour)) if x)
    output_prefix = "/".join(x for x in (dp, _prefix(family, hour)) if x)
    if not output_prefix.endswith("/") or not source_prefix.endswith("/"):
        raise CompactionError("S3 hour prefixes must end with a path separator")
    if _existing_output(client, db, output_prefix, limits):
        return {
            "status": "skipped_existing",
            "family": family,
            "dayPK": hour.strftime("%Y%m%d"),
            "hourPK": hour.strftime("%H"),
        }
    if sb == db and (
        source_prefix == output_prefix
        or source_prefix.startswith(output_prefix)
        or output_prefix.startswith(source_prefix)
    ):
        raise CompactionError("S3 source and destination hour prefixes overlap")
    network_family = family == "raw_process_conn_incr"
    source_items, source_bytes = _objects_at(
        client, sb, source_prefix, limits, network_source=network_family
    )
    if not source_items:
        return {
            "status": "empty",
            "family": family,
            "dayPK": hour.strftime("%Y%m%d"),
            "hourPK": hour.strftime("%H"),
        }
    source_snapshot = _inventory_snapshot(source_items)
    limits.stage = "httpfs_setup"
    if len(source_items) > limits.max_files or source_bytes > limits.max_input_bytes:
        raise CompactionError("S3 source inventory exceeds task bounds")
    grouped = {}
    source_uris = []
    with duckdb.connect(":memory:", config={"threads": threads}) as raw_conn:
        conn = _DeadlineConnection(raw_conn, limits)
        try:
            conn.execute("LOAD httpfs")
        except Exception:
            try:
                conn.execute("INSTALL httpfs")
                conn.execute("LOAD httpfs")
            except Exception:
                raise CompactionError(
                    "DuckDB httpfs extension is unavailable"
                ) from None
        resolved_secret = _configure_secret(
            conn, session, profile=profile, region=region
        )
        conn.execute(f"SET http_timeout = {max(1, min(4, limits.max_task_seconds))}")
        conn.execute("SET http_retries = 0")
        conn.execute("SET s3_list_concurrency = 4")
        conn.execute("SET http_client_pool_capacity = 8")
        conn.execute(f"SET memory_limit = {_sql_string(memory_limit)}")
        if temp_directory:
            conn.execute(f"SET temp_directory = {_sql_string(temp_directory)}")
        conn.execute(f"SET max_temp_directory_size = {_sql_string(temp_limit)}")
        limits.stage = "source_schema_and_projection"
        for item in source_items:
            limits.check()
            if not item.get("ETag") or item.get("LastModified") is None:
                raise CompactionError("Source inventory lacks stable object identity")
            _footer_budget(client, sb, item, limits)
            uri = f"s3://{sb}/{item['Key']}"
            if not uri.endswith(".parquet"):
                raise CompactionError("Source inventory contains a non-Parquet object")
            source_uris.append(uri)
            try:
                resolved_secret = _read_probe(
                    conn,
                    session,
                    uri,
                    profile=profile,
                    region=region,
                    resolved=resolved_secret,
                )
            except CompactionError:
                raise
            except Exception:
                raise CompactionError("DuckDB S3 source schema probe failed") from None
            _check_source_head(client, sb, item, limits)
            columns = _footer_columns(conn, uri)
            proto = None
            rel = item["Key"][len(source_prefix) :].lstrip("/")
            if family == "raw_process_conn_incr":
                first = rel.split("/", 1)[0]
                if first not in {"protoPK=tcp", "protoPK=udp"}:
                    raise CompactionError(
                        "Network source lacks canonical protocol prefix"
                    )
                proto = first.split("=", 1)[1]
            elif "protoPK=" in rel:
                raise CompactionError(
                    "Unexpected protocol prefix for non-network family"
                )
            projection_sql(
                family,
                columns,
                day=hour.strftime("%Y%m%d"),
                hour=hour.strftime("%H"),
                protocol=proto,
            )
            for partition_name, expected in (
                ("dayPK", hour.strftime("%Y%m%d")),
                ("hourPK", hour.strftime("%H")),
                ("protoPK", proto),
            ):
                names = {name for name, _ in columns}
                if partition_name in names:
                    if dict(columns)[partition_name] != "VARCHAR":
                        raise CompactionError(
                            "Physical partition fields must be VARCHAR"
                        )
                    values = conn.execute(
                        f'SELECT DISTINCT CAST("{partition_name}" AS VARCHAR) '
                        "FROM read_parquet(?, hive_partitioning=false)",
                        [uri],
                    ).fetchall()
                    if any(
                        value[0] is None or value[0] != expected for value in values
                    ):
                        raise CompactionError(
                            "Physical partition field conflicts with source path"
                        )
            if proto and "Protocol" in {name for name, _ in columns}:
                values = conn.execute(
                    'SELECT DISTINCT "Protocol" FROM read_parquet(?, '
                    "hive_partitioning=false) "
                    'WHERE "Protocol" IS NOT NULL',
                    [uri],
                ).fetchall()
                if any(str(value[0]).casefold() != proto for value in values):
                    raise CompactionError(
                        "Protocol payload conflicts with source partition"
                    )
            grouped.setdefault((proto, tuple(columns)), []).append(uri)
        query, params = _grouped_projection_query(
            family, grouped, day=hour.strftime("%Y%m%d"), hour=hour.strftime("%H")
        )
        contract_columns = [c.name for c in FAMILIES[family].columns]
        validation_sql = _validation_sql(contract_columns)
        source_counts = conn.execute(
            f"SELECT {validation_sql} FROM ({query})", params
        ).fetchone()
        current, _ = _objects_at(
            client, sb, source_prefix, limits, network_source=network_family
        )
        _assert_inventory_snapshot(source_snapshot, current)
        limits.check()
        exists = _existing_output(client, db, output_prefix, limits)
        if exists:
            return {
                "status": "skipped_existing",
                "family": family,
                "dayPK": hour.strftime("%Y%m%d"),
                "hourPK": hour.strftime("%H"),
            }
        limits.check()
        output_uri = f"s3://{db}/{output_prefix}"
        output_literal = "'" + output_uri.replace("'", "''") + "'"
        copy_sql = (
            f"COPY ({query}) TO {output_literal} "
            "(FORMAT PARQUET, COMPRESSION ZSTD, "
            f"FILE_SIZE_BYTES {int(target_size_bytes)}, RETURN_FILES, "
            f"KV_METADATA {{'contract_id':'{CONTRACT_ID}',"
            f"'contract_digest':'{CONTRACT_DIGEST}'}})"
        )
        limits.copy_attempted = True
        limits.stage = "copy"
        try:
            copy_result = conn.execute(copy_sql, params).fetchall()
        except Exception:
            error = CompactionError(
                "S3 COPY failed; partial output may remain and requires manual "
                "inspection"
            )
            error.rc03_context = {
                "manual_cleanup_required": True,
                "copy_attempted": True,
                "family": family,
                "dayPK": hour.strftime("%Y%m%d"),
                "hourPK": hour.strftime("%H"),
            }
            raise error from None
        out_items, out_bytes = _objects_at(
            client, db, output_prefix, limits, output=True
        )
        _check_output_budget(out_items, out_bytes, limits)
        if not copy_result or len(copy_result[0]) < 2:
            error = CompactionError("DuckDB COPY omitted output inventory")
            error.rc03_context = {
                "manual_cleanup_required": True,
                "copy_attempted": True,
            }
            raise error
        returned_files = copy_result[0][1]
        returned_keys = {
            _safe_output_path(key, output_prefix)
            for key in _output_parts(returned_files, db)
        }
        listed_keys = {item["Key"] for item in out_items}
        returned_parts = _output_parts(returned_files, db)
        if (
            not returned_keys
            or len(returned_parts) != len(returned_keys)
            or len(listed_keys) != len(out_items)
            or returned_keys != listed_keys
        ):
            error = CompactionError(
                "S3 COPY return inventory differs from destination LIST"
            )
            error.rc03_context = {
                "manual_cleanup_required": True,
                "copy_attempted": True,
            }
            raise error
        if any(not item.get("ETag") for item in out_items):
            error = CompactionError("S3 output inventory lacks ETags")
            error.rc03_context = {
                "manual_cleanup_required": True,
                "copy_attempted": True,
            }
            raise error
        output_uris = [f"s3://{db}/{item['Key']}" for item in out_items]
        limits.stage = "output_validation"
        metadata_sql = (
            "SELECT count(*) FROM read_parquet(?, hive_partitioning=false, "
            "union_by_name=false)"
        )
        out_count = sum(
            conn.execute(metadata_sql, [[uri]]).fetchone()[0] for uri in output_uris
        )
        out_counts = None
        for uri in output_uris:
            limits.check()
            counts = _output_validation_counts_for_path(conn, validation_sql, uri)
            out_counts = (
                tuple(counts)
                if out_counts is None
                else tuple(
                    (a or 0) + (b or 0) for a, b in zip(out_counts, counts, strict=True)
                )
            )
            actual = _footer_columns(conn, uri)
            if actual != [(c.name, c.type) for c in FAMILIES[family].columns]:
                raise CompactionError("S3 output schema differs from family contract")
            if not _output_optional_fields(conn, uri, contract_columns):
                raise CompactionError("S3 output fields are not physically OPTIONAL")
            kv = conn.execute(
                "SELECT key, value FROM parquet_kv_metadata(?)", [uri]
            ).fetchall()
            metadata = {key.decode(): value.decode() for key, value in kv}
            if (
                metadata.get("contract_id") != CONTRACT_ID
                or metadata.get("contract_digest") != CONTRACT_DIGEST
            ):
                raise CompactionError("S3 output contract footer identity differs")
        if (
            tuple(source_counts) != tuple(out_counts or ())
            or out_count != source_counts[0]
        ):
            raise CompactionError("S3 source/output row and payload aggregates differ")
        variants = _variant_counts(conn, query, params, output_uris, contract_columns)
        final_output, final_output_bytes = _objects_at(
            client, db, output_prefix, limits, output=True
        )
        _check_output_budget(final_output, final_output_bytes, limits)
        if final_output_bytes != out_bytes:
            raise CompactionError("S3 output inventory changed during readback")
        _assert_inventory(out_items, final_output)
        limits.stage = "source_final_inventory"
    current, _ = _objects_at(
        client, sb, source_prefix, limits, network_source=network_family
    )
    _assert_inventory_snapshot(source_snapshot, current)
    return {
        "status": "merged",
        "family": family,
        "dayPK": hour.strftime("%Y%m%d"),
        "hourPK": hour.strftime("%H"),
        "source_files": len(source_items),
        "source_bytes": source_bytes,
        "source_object_bytes": source_bytes,
        "source_rows": source_counts[0],
        "output_files": len(out_items),
        "output_bytes": out_bytes,
        "output_stored_bytes": out_bytes,
        "output_rows": out_count,
        "contract_id": CONTRACT_ID,
        "contract_digest": CONTRACT_DIGEST,
        "variant_counts": variants,
        "boto_footer_bytes": limits.footer_bytes,
        "boto_s3_operations": limits.requests,
    }


def compact_s3_hour(*args, **kwargs):
    try:
        limits = args[6] if len(args) > 6 else kwargs["limits"]
    except (IndexError, KeyError) as exc:
        raise TypeError("compact_s3_hour requires TaskLimits") from exc
    if limits.max_task_requests <= 0:
        raise CompactionError("S3 request-count budget must be positive")
    try:
        return _compact_s3_hour(*args, **kwargs)
    except Exception as exc:
        hour = args[5] if len(args) > 5 else kwargs.get("hour")
        family = args[4] if len(args) > 4 else kwargs.get("family")
        if isinstance(hour, datetime) and family:
            context = getattr(exc, "rc03_context", {})
            context.setdefault("family", family)
            context.setdefault("dayPK", hour.strftime("%Y%m%d"))
            context.setdefault("hourPK", hour.strftime("%H"))
            context.setdefault("stage", limits.stage)
            if limits.copy_attempted:
                context["manual_cleanup_required"] = True
                context["copy_attempted"] = True
            exc.rc03_context = context
        if limits.copy_attempted:
            context = getattr(exc, "rc03_context", {})
        elif not isinstance(exc, CompactionError):
            stage_messages = {
                "httpfs_setup": "DuckDB httpfs or S3 authentication setup failed",
                "source_schema_and_projection": (
                    "DuckDB S3 source schema/projection read failed"
                ),
                "copy": "S3 COPY failed; partial output may remain",
                "output_validation": (
                    "S3 output readback/validation failed; inspect derived output"
                ),
                "source_final_inventory": "Final S3 source inventory recheck failed",
            }
            wrapped = CompactionError(
                stage_messages.get(limits.stage, "Direct S3 task failed before COPY")
            )
            wrapped.rc03_context = getattr(exc, "rc03_context", {})
            if limits.copy_attempted:
                wrapped.rc03_context["manual_cleanup_required"] = True
                wrapped.rc03_context["copy_attempted"] = True
            raise wrapped from None
        if isinstance(exc, CompactionError):
            raise
        if limits.copy_attempted:
            error = CompactionError(
                "Direct S3 task failed after COPY was attempted; partial output "
                "requires manual inspection"
            )
            error.rc03_context = context
            raise error from None
        if isinstance(exc, duckdb.Error):
            raise CompactionError(
                "DuckDB S3 task failed before COPY; no STS or credential fallback "
                "was attempted"
            ) from None
        raise CompactionError(
            "Direct S3 task failed before COPY; inspect sanitized task context"
        ) from None
