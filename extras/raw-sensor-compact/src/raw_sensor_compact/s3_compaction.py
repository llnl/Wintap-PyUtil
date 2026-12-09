"""Bounded direct-S3 transport and fixed-contract hourly writer."""

from __future__ import annotations

import ipaddress
import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from urllib.parse import urlsplit

import boto3
import duckdb
from botocore.config import Config

from .config import CompactionError
from .contracts import CONTRACT_DIGEST, CONTRACT_ID, FAMILIES, projection_sql
from .local_compaction import (
    _grouped_projection_query,
)


class TaskLimits:
    def __init__(
        self,
        *,
        max_files,
        max_input_bytes,
        max_output_bytes,
        max_task_seconds,
        max_list_pages,
        max_task_requests=128,
        max_output_files=None,
        max_output_objects=None,
    ):
        self.max_files = max_files
        self.max_input_bytes = max_input_bytes
        self.max_output_bytes = max_output_bytes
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
            self.max_task_seconds,
            self.max_list_pages,
            self.max_task_requests,
            self.max_output_files,
            self.max_output_objects,
        )
        if any(type(value) is not int or value <= 0 for value in values):
            raise CompactionError("S3 task limits must be positive integers")
        self.started = time.monotonic()
        self.requests = self.pages = 0
        self.copy_attempted = False
        self.stage = "inventory"
        self.phase_timings = {}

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
            connect_timeout=5,
            read_timeout=30,
            retries={"total_max_attempts": 3, "mode": "standard"},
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


def _sanitized_engine_diagnostic(exc):
    """Keep useful engine text while removing credentials, paths, and file names."""
    raw = str(exc)
    scrubbed = re.sub(
        r"(?i)\b(?:x-amz-(?:credential|signature|security-token)|"
        r"(?:aws[_-])?(?:access[_ -]?key(?:[_ -]?id)?|secret[_ -]?key|"
        r"session[_ -]?token|security[_ -]?token|password|passwd|authorization|"
        r"credential(?:s)?|api[_ -]?key|token|hostname|host|bucket|object[_ -]?key))"
        r"\b\s*[:=]\s*(?:\"[^\"]*\"|'[^']*'|(?:Bearer|Basic)\s+\S+|[^\s,;]+)",
        "[CREDENTIAL]",
        raw,
    )
    scrubbed = re.sub(
        r"(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._~+/=-]+",
        "[CREDENTIAL]",
        scrubbed,
    )
    scrubbed = re.sub(r"(?i)\b(?:AKIA|ASIA)[A-Z0-9]{12,}\b", "[CREDENTIAL]", scrubbed)
    scrubbed = re.sub(r"[A-Za-z][A-Za-z0-9+.-]*://[^\s'\"]+", "[URI]", scrubbed)
    scrubbed = re.sub(r"(?i)(?:[A-Z]:\\|/)[^\s'\",;)]*", "[PATH]", scrubbed)
    scrubbed = re.sub(r"[^\s'\"]+\.parquet\b", "[PARQUET_FILE]", scrubbed)
    scrubbed = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "[ADDRESS]", scrubbed)
    scrubbed = re.sub(
        r"(?<![0-9A-Fa-f:])(?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4}(?![0-9A-Fa-f:])",
        lambda match: _redact_ipv6(match.group()),
        scrubbed,
    )
    scrubbed = re.sub(r"\b[0-9a-fA-F]{32,}\b", "[VALUE]", scrubbed)
    scrubbed = re.sub(
        r"(?<![A-Za-z0-9])[A-Za-z0-9+/_=-]{40,}(?![A-Za-z0-9])", "[VALUE]", scrubbed
    )
    scrubbed = re.sub(r"['\"][^'\"]{1,256}['\"]", "[VALUE]", scrubbed)
    scrubbed = " ".join(scrubbed.split())[:240].strip(" \t\r\n:;,-")
    return {
        "engine_error_type": re.sub(r"[^A-Za-z0-9_.-]", "_", type(exc).__name__)[:80],
        "engine_error_reason": scrubbed or "[details redacted]",
    }


def _redact_ipv6(value):
    try:
        ipaddress.IPv6Address(value)
    except ipaddress.AddressValueError:
        return value
    return "[ADDRESS]"


def _copy_failure(exc, *, family, hour):
    context = {
        "manual_cleanup_required": True,
        "copy_attempted": True,
        "family": family,
        "dayPK": hour.strftime("%Y%m%d"),
        "hourPK": hour.strftime("%H"),
        **_sanitized_engine_diagnostic(exc),
    }
    error = CompactionError(
        "S3 COPY failed; partial output may remain and requires manual inspection"
    )
    error.rc03_context = context
    return error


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
    def __init__(self, result, limits, connection):
        self._result = result
        self._limits = limits
        self._connection = connection

    def _fetch(self, method, *args, **kwargs):
        self._limits.check()
        deadline = self._limits.max_task_seconds - (
            time.monotonic() - self._limits.started
        )
        with _QueryDeadline(self._connection, deadline):
            result = method(*args, **kwargs)
        self._limits.check()
        return result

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
        return _DeadlineResult(result, self._limits, self._connection)

    def cursor(self):
        return _DeadlineConnection(self._connection.cursor(), self._limits)

    def close(self):
        self._connection.close()

    def interrupt(self):
        self._connection.interrupt()


def _sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def _configure_http_retries(conn, limits):
    """Configure DuckDB's per-request retry policy within the task deadline."""
    remaining_seconds = limits.max_task_seconds - (time.monotonic() - limits.started)
    http_timeout = min(30, int(remaining_seconds))
    if http_timeout < 1:
        raise CompactionError(
            "Insufficient remaining task budget to configure S3 HTTP timeout"
        )
    conn.execute(f"SET http_timeout = {http_timeout}")
    conn.execute("SET http_retries = 2")
    conn.execute("SET http_retry_wait_ms = 100")
    conn.execute("SET http_retry_backoff = 2.0")


def _match_file_metadata(by_file, uris, index):
    uri = uris[index]
    return by_file.get(uri, [])


def _metadata_lanes(conn, uris, concurrency, query):
    """Run bounded independent-cursor metadata queries over disjoint URI chunks."""
    if not uris:
        return []
    if type(concurrency) is not int or concurrency <= 0:
        raise CompactionError("Metadata concurrency must be a positive integer")
    lanes = min(concurrency, 32, len(uris))
    base, remainder = divmod(len(uris), lanes)
    chunks, offset = [], 0
    for index in range(lanes):
        size = base + (index < remainder)
        chunks.append(uris[offset : offset + size])
        offset += size

    active, active_lock = set(), threading.Lock()
    cancelled = threading.Event()

    def inspect(chunk):
        cursor = conn.cursor()
        with active_lock:
            active.add(cursor)
        try:
            if cancelled.is_set():
                raise CompactionError("Metadata lane cancelled after peer failure")
            return query(cursor, chunk)
        finally:
            with active_lock:
                active.discard(cursor)
            close = getattr(cursor, "close", None)
            if close:
                close()

    results = []
    with ThreadPoolExecutor(
        max_workers=lanes, thread_name_prefix="s3-metadata"
    ) as pool:
        futures = [pool.submit(inspect, chunk) for chunk in chunks]
        try:
            for future in as_completed(futures):
                results.extend(future.result())
        except Exception:
            cancelled.set()
            for future in futures:
                future.cancel()
            with active_lock:
                running = tuple(active)
            for cursor in running:
                interrupt = getattr(cursor, "interrupt", None)
                if interrupt:
                    try:
                        interrupt()
                    except Exception:
                        pass
            raise
    return results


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


def _s3_footer_columns(conn, uris, concurrency=8):
    """Read schemas in bounded independent-cursor metadata lanes."""
    if not uris:
        return {}
    try:
        rows = _metadata_lanes(
            conn,
            uris,
            concurrency,
            lambda cursor, chunk: cursor.execute(
                "SELECT * FROM parquet_schema(?)", [chunk]
            ).fetchall(),
        )
    except Exception as exc:
        error = CompactionError("DuckDB could not inspect S3 Parquet schemas")
        error.auth_fallback_allowed = _auth_error(exc)
        raise error from None
    by_file = {}
    for row in rows:
        by_file.setdefault(row[0], []).append(row)
    result = {}
    aliases = {
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
        "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
    }
    for index, uri in enumerate(uris):
        fields = _match_file_metadata(by_file, uris, index)
        if not fields:
            raise CompactionError("Unable to inspect Parquet footer")
        try:
            root_count = fields[0][5]
        except (IndexError, TypeError):
            raise CompactionError("Malformed Parquet footer field listing") from None
        if (
            type(root_count) is not int
            or root_count < 0
            or len(fields) != root_count + 1
            or fields[0][5] != root_count
        ):
            raise CompactionError("Malformed Parquet footer field listing")
        names = []
        columns = []
        for row in fields[1 : root_count + 1]:
            name, physical, children = row[1], row[2], row[5]
            logical, dtype = row[10] or "", row[11]
            nested = any(
                marker in str(logical).upper() for marker in ("STRUCT(", "MAP(", "[]")
            )
            if (
                not isinstance(name, str)
                or (children is not None and children != 0)
                or nested
                or not isinstance(dtype, str)
            ):
                raise CompactionError(
                    "Nested or invalid Parquet input fields are unsupported"
                )
            dtype = aliases.get(dtype.upper(), dtype.upper())
            _validate_physical_annotation(physical, logical, row[6], dtype)
            names.append(name)
            columns.append((name, dtype))
        if len({name.casefold() for name in names}) != len(names):
            raise CompactionError("Duplicate or case-colliding input columns")
        result[uri] = columns
    if len(result) != len(uris):
        raise CompactionError("DuckDB returned duplicate S3 Parquet schema identities")
    return result


def _validate_physical_annotation(physical, logical, converted, dtype):
    physical_types = {
        "BOOLEAN": "BOOLEAN",
        "INTEGER": "INT32",
        "UINTEGER": "INT32",
        "BIGINT": "INT64",
        "FLOAT": "FLOAT",
        "VARCHAR": "BYTE_ARRAY",
        "TIMESTAMP": "INT64",
        "TIMESTAMPTZ": "INT64",
    }
    if dtype not in physical_types or physical != physical_types[dtype]:
        raise CompactionError("Unsupported Parquet physical type annotation")
    converted_annotations = {
        "BOOLEAN": {None},
        "INTEGER": {None, "INT_32"},
        "UINTEGER": {"UINT_32"},
        "BIGINT": {None, "INT_64"},
        "FLOAT": {None},
        "VARCHAR": {"UTF8", "STRING"},
        "TIMESTAMP": {"TIMESTAMP_MICROS"},
        "TIMESTAMPTZ": {"TIMESTAMP_MICROS"},
    }
    if converted not in converted_annotations[dtype]:
        raise CompactionError("Unsupported Parquet converted type annotation")
    if dtype in {"TIMESTAMP", "TIMESTAMPTZ"}:
        expected_adjustment = (
            "isAdjustedToUTC=0" if dtype == "TIMESTAMP" else "isAdjustedToUTC=1"
        )
        if expected_adjustment not in str(logical or ""):
            raise CompactionError("Unsupported timestamp logical type annotation")


def _output_footer_checks(conn, uris, family, concurrency=8):
    """Check output physical schemas, nullability, and contract metadata in lanes."""
    try:
        rows = _metadata_lanes(
            conn,
            uris,
            concurrency,
            lambda cursor, chunk: cursor.execute(
                "SELECT * FROM parquet_schema(?)", [chunk]
            ).fetchall(),
        )
    except Exception:
        raise CompactionError("Unable to inspect S3 output Parquet schemas") from None
    expected = [(column.name, column.type) for column in FAMILIES[family].columns]
    by_file = {}
    for row in rows:
        by_file.setdefault(row[0], []).append(row)
    for index, _uri in enumerate(uris):
        fields = _match_file_metadata(by_file, uris, index)
        if not fields:
            raise CompactionError("Unable to inspect S3 output Parquet footer")
        try:
            root_count = fields[0][5]
        except (IndexError, TypeError):
            raise CompactionError("Malformed S3 output footer field listing") from None
        if (
            type(root_count) is not int
            or root_count != len(expected)
            or len(fields) != root_count + 1
            or fields[0][5] != root_count
        ):
            raise CompactionError("S3 output footer field count differs from contract")
        aliases = {
            "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
            "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
        }
        actual = [
            (row[1], aliases.get((row[11] or "").upper(), (row[11] or "").upper()))
            for row in fields[1:]
        ]
        if actual != expected:
            raise CompactionError("S3 output schema differs from family contract")
        for row, (_, dtype) in zip(fields[1:], expected, strict=True):
            _validate_physical_annotation(row[2], row[10] or "", row[6], dtype)
        repetition = {row[1]: row[4] for row in fields[1:]}
        if set(repetition) != {name for name, _ in expected} or any(
            repetition[name] != "OPTIONAL" for name, _ in expected
        ):
            raise CompactionError("S3 output fields are not physically OPTIONAL")
    try:
        metadata_rows = _metadata_lanes(
            conn,
            uris,
            concurrency,
            lambda cursor, chunk: cursor.execute(
                "SELECT * FROM parquet_kv_metadata(?)", [chunk]
            ).fetchall(),
        )
    except Exception:
        raise CompactionError("Unable to inspect S3 output contract metadata") from None
    metadata = {}
    for row in metadata_rows:
        if (
            len(row) >= 3
            and isinstance(row[1], (bytes, bytearray))
            and isinstance(row[2], (bytes, bytearray))
        ):
            file_name, key, value = row[:3]
        else:
            raise CompactionError("Malformed S3 output contract metadata")
        metadata.setdefault(file_name, {})[key.decode()] = value.decode()
    for index, _uri in enumerate(uris):
        values = _match_file_metadata(metadata, uris, index)
        if not values or (
            values.get("contract_id") != CONTRACT_ID
            or values.get("contract_digest") != CONTRACT_DIGEST
        ):
            raise CompactionError("S3 output contract footer identity differs")


def _parquet_row_count(conn, uris, concurrency=8):
    """Sum row-group counts from Parquet metadata without reading payload pages."""
    if not uris:
        return 0
    counts = _metadata_lanes(
        conn,
        uris,
        concurrency,
        lambda cursor, chunk: [
            cursor.execute(
                "SELECT sum(row_group_num_rows) FROM ("
                "SELECT file_name, row_group_id, "
                "max(row_group_num_rows) AS row_group_num_rows "
                "FROM parquet_metadata(?) GROUP BY file_name, row_group_id)",
                [chunk],
            ).fetchone()[0]
        ],
    )
    return sum(count or 0 for count in counts)


def _source_row_count_and_partition_check(
    conn, family, groups, *, day, hour, network_family, concurrency=8
):
    """Count from footers and validate only physical partition/protocol columns."""
    branches, parameters = [], []
    source_rows = _parquet_row_count(
        conn, [uri for files in groups.values() for uri in files], concurrency
    )
    for (protocol, columns), files in sorted(
        groups.items(), key=lambda item: (item[0][0] or "", item[0][1])
    ):
        names = {name for name, _ in columns}
        invalid_terms = []
        for name, expected in (("dayPK", day), ("hourPK", hour)):
            if name in names:
                invalid_terms.append(
                    f"CASE WHEN {name} IS NULL OR "
                    f"{name} <> {_sql_string(expected)} THEN 1 ELSE 0 END"
                )
        if "protoPK" in names:
            if not network_family:
                raise CompactionError("Unexpected physical protocol field")
            invalid_terms.append(
                "CASE WHEN protoPK IS NULL OR "
                f"protoPK <> {_sql_string(protocol)} THEN 1 ELSE 0 END"
            )
        if network_family and "Protocol" in names:
            invalid_terms.append(
                "CASE WHEN Protocol IS NOT NULL AND "
                f"lower(Protocol) <> {_sql_string(protocol)} THEN 1 ELSE 0 END"
            )
        if not invalid_terms:
            continue
        projection = ", ".join(
            f'"{name}"'
            for name in ("dayPK", "hourPK", "protoPK", "Protocol")
            if name in names
        )
        branches.append(
            "SELECT coalesce(sum(" + " + ".join(invalid_terms) + "), 0) "
            f"FROM (SELECT {projection} "
            "FROM read_parquet(?, hive_partitioning=false))"
        )
        parameters.append(files)
    if branches:
        query = " UNION ALL ".join(f"({branch})" for branch in branches)
        rows = conn.execute(query, parameters).fetchall()
        if any(row[0] for row in rows):
            raise CompactionError(
                "Source partition or protocol values conflict with path"
            )
    return source_rows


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
        "engine_error_type",
        "engine_error_reason",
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
        "phase_timings_seconds",
        "validation_assurance",
        "payload_value_checks",
        "variant_counts_assurance",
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
    metadata_concurrency=8,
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
    if type(metadata_concurrency) is not int or metadata_concurrency <= 0:
        raise CompactionError("Metadata concurrency must be a positive integer")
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
    phase_started = time.monotonic()
    if _existing_output(client, db, output_prefix, limits):
        return {
            "status": "skipped_existing",
            "family": family,
            "dayPK": hour.strftime("%Y%m%d"),
            "hourPK": hour.strftime("%H"),
            "phase_timings_seconds": {
                "inventory": round(time.monotonic() - phase_started, 3)
            },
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
    inventory_seconds = time.monotonic() - phase_started
    if not source_items:
        return {
            "status": "empty",
            "family": family,
            "dayPK": hour.strftime("%Y%m%d"),
            "hourPK": hour.strftime("%H"),
            "source_files": 0,
            "source_bytes": 0,
            "source_rows": 0,
            "output_files": 0,
            "output_bytes": 0,
            "output_rows": 0,
            "contract_id": CONTRACT_ID,
            "contract_digest": CONTRACT_DIGEST,
            "variant_counts": [],
            "variant_counts_assurance": "not_performed; empty source",
            "payload_value_checks": "not_performed; empty source",
            "boto_footer_bytes": 0,
            "boto_s3_operations": limits.requests,
            "source_object_bytes": 0,
            "output_stored_bytes": 0,
            "phase_timings_seconds": {"inventory": round(inventory_seconds, 3)},
            "validation_assurance": "empty_source; no payload validation required",
        }
    source_snapshot = _inventory_snapshot(source_items)
    limits.stage = "httpfs_setup"
    if len(source_items) > limits.max_files or source_bytes > limits.max_input_bytes:
        raise CompactionError("S3 source inventory exceeds task bounds")
    grouped = {}
    source_uris = []
    phase_timings = limits.phase_timings
    phase_timings["inventory"] = round(inventory_seconds, 3)
    setup_started = time.monotonic()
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
        # Retries apply to individual HTTP requests, never to the enclosing COPY.
        _configure_http_retries(conn, limits)
        # Keep DuckDB's shared HTTP pool useful for independent metadata lanes.
        # read_ahead_depth remains at DuckDB's memory-aware default (-1).
        conn.execute(f"SET async_threads = {min(max(16, threads * 4), 32)}")
        conn.execute(f"SET s3_list_concurrency = {min(max(4, threads), 16)}")
        conn.execute(f"SET memory_limit = {_sql_string(memory_limit)}")
        if temp_directory:
            conn.execute(f"SET temp_directory = {_sql_string(temp_directory)}")
        conn.execute(f"SET max_temp_directory_size = {_sql_string(temp_limit)}")
        phase_timings["httpfs_setup"] = round(time.monotonic() - setup_started, 3)
        limits.stage = "source_schema_and_projection"
        schema_started = time.monotonic()
        phase_timings["source_schema"] = 0.0
        schema_fallback = False
        for item in source_items:
            limits.check()
            if not item.get("ETag") or item.get("LastModified") is None:
                raise CompactionError("Source inventory lacks stable object identity")
            uri = f"s3://{sb}/{item['Key']}"
            if not uri.lower().endswith(".parquet"):
                raise CompactionError("Source inventory contains a non-Parquet object")
            source_uris.append(uri)
        try:
            schemas = _s3_footer_columns(conn, source_uris, metadata_concurrency)
        except CompactionError as exc:
            if not getattr(exc, "auth_fallback_allowed", False) or resolved_secret:
                raise
            _secret(conn, session, profile=profile, region=region, resolved=True)
            resolved_secret = True
            schema_fallback = True
            schemas = _s3_footer_columns(conn, source_uris, metadata_concurrency)
        except Exception:
            raise CompactionError("DuckDB S3 source schema inspection failed") from None
        for item, uri in zip(source_items, source_uris, strict=True):
            columns = schemas[uri]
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
            grouped.setdefault((proto, tuple(columns)), []).append(uri)
        if schema_fallback:
            phase_timings["credential_fallback_used"] = True
        phase_timings["source_schema"] = round(time.monotonic() - schema_started, 3)
        query, params = _grouped_projection_query(
            family, grouped, day=hour.strftime("%Y%m%d"), hour=hour.strftime("%H")
        )
        scan_started = time.monotonic()
        source_rows = _source_row_count_and_partition_check(
            conn,
            family,
            grouped,
            day=hour.strftime("%Y%m%d"),
            hour=hour.strftime("%H"),
            network_family=network_family,
            concurrency=metadata_concurrency,
        )
        phase_timings["source_validation"] = round(time.monotonic() - scan_started, 3)
        inventory_recheck_started = time.monotonic()
        current, _ = _objects_at(
            client, sb, source_prefix, limits, network_source=network_family
        )
        _assert_inventory_snapshot(source_snapshot, current)
        phase_timings["source_inventory_recheck"] = round(
            time.monotonic() - inventory_recheck_started, 3
        )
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
        copy_started = time.monotonic()
        try:
            copy_result = conn.execute(copy_sql, params).fetchall()
        except Exception as exc:
            error = _copy_failure(exc, family=family, hour=hour)
            raise error from None
        phase_timings["copy"] = round(time.monotonic() - copy_started, 3)
        output_inventory_started = time.monotonic()
        out_items, out_bytes = _objects_at(
            client, db, output_prefix, limits, output=True
        )
        phase_timings["output_inventory"] = round(
            time.monotonic() - output_inventory_started, 3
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
        output_validation_started = time.monotonic()
        out_count = _parquet_row_count(conn, output_uris, metadata_concurrency)
        _output_footer_checks(conn, output_uris, family, metadata_concurrency)
        if out_count != source_rows:
            raise CompactionError("S3 source/output row counts differ")
        phase_timings["output_validation"] = round(
            time.monotonic() - output_validation_started, 3
        )
        limits.stage = "complete"
    return {
        "status": "merged",
        "family": family,
        "dayPK": hour.strftime("%Y%m%d"),
        "hourPK": hour.strftime("%H"),
        "source_files": len(source_items),
        "source_bytes": source_bytes,
        "source_object_bytes": source_bytes,
        "source_rows": source_rows,
        "output_files": len(out_items),
        "output_bytes": out_bytes,
        "output_stored_bytes": out_bytes,
        "output_rows": out_count,
        "output_inventory": [
            {"key": item["Key"][len((dp + "/") if dp else "") :]} for item in out_items
        ],
        "contract_id": CONTRACT_ID,
        "contract_digest": CONTRACT_DIGEST,
        "variant_counts": [],
        "validation_assurance": (
            "schema, row-group counts, and source partitions checked"
        ),
        "payload_value_checks": "not_performed",
        "variant_counts_assurance": "not_performed",
        "phase_timings_seconds": phase_timings,
        "boto_footer_bytes": 0,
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
            if limits.stage == "copy" and not isinstance(exc, CompactionError):
                context.update(_sanitized_engine_diagnostic(exc))
            context.setdefault("family", family)
            context.setdefault("dayPK", hour.strftime("%Y%m%d"))
            context.setdefault("hourPK", hour.strftime("%H"))
            context.setdefault("stage", limits.stage)
            context["phase_timings_seconds"] = dict(limits.phase_timings)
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
                "complete": "S3 task completed",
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
