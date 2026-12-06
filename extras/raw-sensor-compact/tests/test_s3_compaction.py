from datetime import datetime, timezone

import pytest

from raw_sensor_compact.config import CompactionError
from raw_sensor_compact.s3_compaction import (
    TaskLimits,
    _auth_error,
    _footer_budget,
    _identity,
    compact_s3_hour,
    s3_roots_separate,
)

HOUR = datetime(2026, 1, 1, tzinfo=timezone.utc)


def limits(**updates):
    values = dict(
        max_files=20,
        max_input_bytes=1024 * 1024,
        max_output_bytes=2 * 1024 * 1024,
        max_footer_bytes=64 * 1024,
        max_task_seconds=60,
        max_list_pages=20,
        max_task_requests=100,
        max_output_files=10,
        max_output_objects=10,
    )
    values.update(updates)
    return TaskLimits(**values)


def test_s3_roots_separate_and_auth_classifier_is_narrow():
    with pytest.raises(CompactionError, match="separate"):
        s3_roots_separate("s3://bucket/raw", "s3://bucket/raw/compacted")
    s3_roots_separate("s3://bucket/raw", "s3://bucket/compacted")
    assert _auth_error(RuntimeError("credential_chain unable to get credentials"))
    assert not _auth_error(RuntimeError("AccessDenied 403"))
    assert not _auth_error(RuntimeError("credential_chain failed: AccessDenied 403"))
    with pytest.raises(CompactionError, match="separate"):
        s3_roots_separate("s3://bucket", "s3://bucket/output")
    with pytest.raises(CompactionError, match="explicit"):
        s3_roots_separate("s3://BUCKET/raw", "s3://bucket/output")


def test_sdk_failures_distinguish_permissions_from_api_rejection():
    from raw_sensor_compact.s3_compaction import _bad_request, _sdk_failure

    class Error(Exception):
        def __init__(self, code):
            self.response = {"Error": {"Code": code}}

    assert "denied" in str(_sdk_failure(Error("AccessDenied"), "COPY"))
    assert "endpoint API" in str(_sdk_failure(Error("InvalidRequest"), "COPY"))
    assert _bad_request(RuntimeError("Bad Request: invalid checksum"))


def test_existing_output_prefix_response_is_validated():
    from raw_sensor_compact.s3_compaction import _existing_output

    class Client:
        def __init__(self, key):
            self.key = key

        def list_objects_v2(self, **kwargs):
            return {"Contents": [{"Key": self.key}]}

    assert _existing_output(
        Client("out/hour/file.parquet"), "bucket", "out/hour/", limits()
    )
    with pytest.raises(CompactionError, match="outside its prefix"):
        _existing_output(
            Client("out/hour-evil/file.parquet"), "bucket", "out/hour/", limits()
        )


def test_task_limits_do_not_coerce_zero_output_caps():
    with pytest.raises(CompactionError, match="positive integers"):
        limits(max_output_files=0)


def test_task_limit_pages_and_requests_are_per_hour():
    from raw_sensor_compact.s3_compaction import _list

    class Client:
        def list_objects_v2(self, **kwargs):
            return {"Contents": [], "IsTruncated": False}

    per_hour = limits(max_list_pages=6, max_task_requests=12)
    for _ in range(6):
        _list(Client(), "bucket", "raw/hour/", per_hour, max_files=10, max_bytes=100)
    assert per_hour.pages == 6
    assert per_hour.requests == 6
    with pytest.raises(CompactionError, match="listing-page"):
        _list(Client(), "bucket", "raw/hour/", per_hour, max_files=10, max_bytes=100)


def test_network_inventory_permits_only_tcp_udp_leaf_files():
    from raw_sensor_compact.s3_compaction import _list

    class Client:
        def __init__(self, key):
            self.key = key

        def list_objects_v2(self, **kwargs):
            return {
                "Contents": [
                    {
                        "Key": self.key,
                        "Size": 10,
                        "ETag": '"id"',
                        "LastModified": HOUR,
                    }
                ]
            }

    items, _ = _list(
        Client("raw/hour/protoPK=tcp/file.parquet"),
        "bucket",
        "raw/hour/",
        limits(),
        max_files=10,
        max_bytes=100,
        network_source=True,
    )
    assert items[0]["Key"].endswith("protoPK=tcp/file.parquet")
    for invalid in (
        "raw/hour/protoPK=tcp/nested/file.txt",
        "raw/hour/protoPK=udp/marker/",
    ):
        with pytest.raises(CompactionError, match="Network S3 source"):
            _list(
                Client(invalid),
                "bucket",
                "raw/hour/",
                limits(),
                max_files=10,
                max_bytes=100,
                network_source=True,
            )


def test_s3_network_tcp_udp_inventory_projection_copy_readback_route(
    monkeypatch, tmp_path, parquet
):
    import glob
    import os

    import duckdb

    from raw_sensor_compact import s3_compaction

    real_connect = duckdb.connect
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    source_hour = source_root / "raw_process_conn_incr" / "dayPK=20260101" / "hourPK=00"
    tcp_path = parquet(
        source_hour / "protoPK=tcp" / "tcp.parquet",
        "SELECT 'TCP'::VARCHAR AS Protocol",
    )
    udp_path = parquet(
        source_hour / "protoPK=udp" / "udp.parquet",
        "SELECT 'UDP'::VARCHAR AS Protocol",
    )
    output_dir = (
        destination_root / "raw_process_conn_incr" / "dayPK=20260101" / "hourPK=00"
    )
    source_items = []
    for protocol, path in (("tcp", tcp_path), ("udp", udp_path)):
        source_items.append(
            {
                "Key": (
                    "raw/raw_process_conn_incr/dayPK=20260101/hourPK=00/"
                    f"protoPK={protocol}/{protocol}.parquet"
                ),
                "Size": os.path.getsize(path),
                "ETag": f'"{protocol}"',
                "LastModified": HOUR,
            }
        )

    class Client:
        def list_objects_v2(self, *, Prefix, **kwargs):
            if Prefix == "raw/raw_process_conn_incr/dayPK=20260101/hourPK=00/":
                return {"Contents": source_items, "IsTruncated": False}
            if Prefix == "out/raw_process_conn_incr/dayPK=20260101/hourPK=00/":
                if kwargs.get("MaxKeys") == 1:
                    return {"Contents": [], "IsTruncated": False}
                items = []
                for path in glob.glob(str(output_dir / "*.parquet")):
                    name = os.path.basename(path)
                    items.append(
                        {
                            "Key": Prefix + name,
                            "Size": os.path.getsize(path),
                            "ETag": f'"{name}"',
                            "LastModified": HOUR,
                        }
                    )
                return {"Contents": items, "IsTruncated": False}
            return {"Contents": [], "IsTruncated": False}

        def head_object(self, *, Key, **kwargs):
            item = next(item for item in source_items if item["Key"] == Key)
            return {
                "ContentLength": item["Size"],
                "ETag": item["ETag"],
                "LastModified": item["LastModified"],
            }

    class Result:
        def __init__(self, result, local_output_prefix):
            self.result = result
            self.local_output_prefix = local_output_prefix

        def fetchall(self):
            rows = self.result.fetchall()
            if rows and len(rows[0]) > 1 and isinstance(rows[0][1], list):
                mapped = []
                for path in rows[0][1]:
                    name = os.path.basename(path)
                    mapped.append(
                        f"s3://bucket/out/raw_process_conn_incr/dayPK=20260101/hourPK=00/{name}"
                    )
                rows[0] = (rows[0][0], mapped, *rows[0][2:])
            return rows

        def fetchone(self):
            return self.result.fetchone()

    class Connection:
        def __init__(self):
            self.connection = real_connect(":memory:")

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.connection.close()

        def execute(self, sql, parameters=None):
            if sql in {"INSTALL httpfs", "LOAD httpfs"}:
                return Result(self.connection.execute("SELECT 1"), str(output_dir))
            if sql.startswith("CREATE OR REPLACE SECRET"):
                return Result(self.connection.execute("SELECT 1"), str(output_dir))

            def translate(value):
                if isinstance(value, str) and value.startswith("s3://bucket/raw/"):
                    suffix = value.removeprefix("s3://bucket/raw/")
                    return str(source_root / suffix)
                if isinstance(value, str) and value.startswith("s3://bucket/out/"):
                    suffix = value.removeprefix(
                        "s3://bucket/out/raw_process_conn_incr/dayPK=20260101/hourPK=00/"
                    )
                    return str(output_dir / suffix)
                if isinstance(value, list):
                    return [translate(part) for part in value]
                return value

            if "COPY (" in sql:
                output_dir.mkdir(parents=True, exist_ok=True)
                sql = sql.replace(
                    "s3://bucket/out/raw_process_conn_incr/dayPK=20260101/hourPK=00/",
                    str(output_dir).replace("'", "''") + "/",
                )

            parameters = translate(parameters)
            result = self.connection.execute(sql, parameters or [])
            return Result(result, str(output_dir))

    monkeypatch.setattr(duckdb, "connect", lambda *args, **kwargs: Connection())
    monkeypatch.setattr(s3_compaction, "_DeadlineConnection", lambda conn, limits: conn)
    monkeypatch.setattr(s3_compaction, "_footer_budget", lambda *args: None)
    monkeypatch.setattr(s3_compaction, "_read_probe", lambda *args, **kwargs: False)

    result = s3_compaction._compact_s3_hour(
        Client(),
        None,
        "s3://bucket/raw",
        "s3://bucket/out",
        "raw_process_conn_incr",
        HOUR,
        limits(max_files=4, max_output_files=4, max_output_objects=4),
        1024,
    )
    assert result["status"] == "merged"
    assert result["source_files"] == 2
    assert result["source_rows"] == 2
    assert result["output_rows"] == 2
    assert {tuple(row["values"]) for row in result["variant_counts"]} == {
        ("TCP", "tcp"),
        ("UDP", "udp"),
    }


def test_authentication_fallback_covers_secret_setup_once(monkeypatch):
    from raw_sensor_compact import s3_compaction

    calls = []

    class Connection:
        def execute(self, sql, *args):
            calls.append(sql)
            if "credential_chain" in sql:
                raise RuntimeError("credential_chain failed to construct")
            return self

        def fetchall(self):
            return []

    class Session:
        def get_credentials(self):
            class Credentials:
                def get_frozen_credentials(self):
                    class Frozen:
                        access_key = "secret"
                        secret_key = "secret"
                        token = "token"

                    return Frozen()

            return Credentials()

    resolved = s3_compaction._configure_secret(
        Connection(), Session(), profile=None, region=None
    )
    assert resolved
    assert len(calls) == 2
    assert "SESSION_TOKEN" in calls[1]

    class BrokenConnection:
        def execute(self, sql, *args):
            raise RuntimeError("credential_chain missing credentials")

    with pytest.raises(CompactionError) as captured:
        s3_compaction._configure_secret(
            BrokenConnection(), Session(), profile=None, region=None
        )
    assert "secret" not in str(captured.value)


def test_probe_reuses_resolved_secret_after_initial_fallback(monkeypatch):
    from raw_sensor_compact import s3_compaction

    probe_calls = []

    def probe(conn, session, uri, *, profile, region, resolved):
        probe_calls.append(uri)
        return resolved

    monkeypatch.setattr(s3_compaction, "_read_probe", probe)
    assert s3_compaction._read_probe(
        object(), None, "s3://bucket/a", profile=None, region=None, resolved=True
    )
    assert len(probe_calls) == 1

    def denied(*args, **kwargs):
        raise CompactionError("S3 access denied by configured credentials")

    monkeypatch.setattr(s3_compaction, "_read_probe", denied)
    with pytest.raises(CompactionError, match="denied"):
        s3_compaction._read_probe(
            object(), None, "s3://bucket/a", profile=None, region=None, resolved=True
        )


def test_probe_falls_back_once_when_chain_secret_setup_fails(monkeypatch):
    from raw_sensor_compact import s3_compaction

    class Connection:
        def __init__(self):
            self.resolved = False

        def execute(self, sql, parameters=None):
            if sql.startswith("CREATE OR REPLACE SECRET"):
                if "PROVIDER credential_chain" in sql:
                    raise RuntimeError("credential_chain failed")
                self.resolved = True
                return self
            if "read_parquet" in sql:
                if not self.resolved:
                    raise RuntimeError("credential_chain unable to get credentials")
                return self
            return self

        def fetchall(self):
            return []

    class Session:
        def get_credentials(self):
            class Credentials:
                def get_frozen_credentials(self):
                    class Frozen:
                        access_key = "key"
                        secret_key = "secret"
                        token = "token"

                    return Frozen()

            return Credentials()

    conn = Connection()
    resolved = s3_compaction._configure_secret(
        conn, Session(), profile=None, region=None
    )
    assert resolved
    assert s3_compaction._read_probe(
        conn,
        Session(),
        "s3://bucket/source.parquet",
        profile=None,
        region=None,
        resolved=resolved,
    )


def test_empty_validation_aggregates_are_zero_and_preserve_null_semantics(conn):
    from raw_sensor_compact.local_compaction import _validation_sql

    sql = _validation_sql(["value", "dayPK"])
    counts = conn.execute(
        f"SELECT {sql} FROM (SELECT NULL::INTEGER AS value, "
        "'20260101'::VARCHAR AS dayPK WHERE false)"
    ).fetchone()
    assert counts == (0, 0, 0, 0)
    assert (
        "coalesce(sum(hash(coalesce(cast(\"value\" AS VARCHAR), '__NULL__'))), 0)"
        in sql
    )


def test_mixed_empty_and_populated_parquet_shards_aggregate_without_nulls(
    conn, parquet, tmp_path
):
    from raw_sensor_compact.local_compaction import (
        _output_validation_counts,
        _validation_sql,
    )

    empty = parquet(
        tmp_path / "empty.parquet",
        "SELECT NULL::INTEGER AS value, '20260101'::VARCHAR AS dayPK WHERE false",
    )
    populated = parquet(
        tmp_path / "populated.parquet",
        "SELECT NULL::INTEGER AS value, '20260101'::VARCHAR AS dayPK",
    )
    counts = _output_validation_counts(
        conn, _validation_sql(["value", "dayPK"]), [empty, populated]
    )
    assert counts[0:3] == (1, 0, 1)
    assert all(value is not None for value in counts)


def test_source_head_requires_conditional_identity_match():
    from raw_sensor_compact.s3_compaction import _check_source_head

    item = {
        "Key": "raw/a.parquet",
        "Size": 10,
        "ETag": '"same"',
        "LastModified": HOUR,
    }

    class Client:
        def head_object(self, **kwargs):
            assert kwargs["IfMatch"] == item["ETag"]
            return {
                "ContentLength": 10,
                "ETag": item["ETag"],
                "LastModified": item["LastModified"],
            }

    _check_source_head(Client(), "bucket", item, limits())

    class ChangedClient:
        def head_object(self, **kwargs):
            assert kwargs["IfMatch"] == item["ETag"]
            return {
                "ContentLength": 10,
                "ETag": item["ETag"],
                "LastModified": datetime(2026, 1, 2, tzinfo=timezone.utc),
            }

    with pytest.raises(CompactionError, match="changed"):
        _check_source_head(ChangedClient(), "bucket", item, limits())


def test_post_copy_failure_marks_manual_inspection(monkeypatch):
    from raw_sensor_compact import s3_compaction

    task_limits = limits()

    def fail_after_copy(*args, **kwargs):
        task_limits.copy_attempted = True
        raise RuntimeError("injected post-COPY readback failure")

    monkeypatch.setattr(s3_compaction, "_compact_s3_hour", fail_after_copy)
    with pytest.raises(CompactionError, match="partial output") as captured:
        compact_s3_hour(
            object(),
            None,
            "s3://bucket/raw",
            "s3://bucket/out",
            "raw_process",
            HOUR,
            task_limits,
            1024,
        )
    assert captured.value.rc03_context == {
        "manual_cleanup_required": True,
        "copy_attempted": True,
        "family": "raw_process",
        "dayPK": "20260101",
        "hourPK": "00",
        "stage": "inventory",
    }


def test_post_copy_inventory_error_is_not_hidden(monkeypatch):
    from raw_sensor_compact import s3_compaction

    task_limits = limits()

    def fail_inventory(*args, **kwargs):
        task_limits.copy_attempted = True
        raise CompactionError("S3 LIST rejected the output inventory")

    monkeypatch.setattr(s3_compaction, "_compact_s3_hour", fail_inventory)
    with pytest.raises(
        CompactionError, match="rejected the output inventory"
    ) as captured:
        compact_s3_hour(
            object(),
            None,
            "s3://bucket/raw",
            "s3://bucket/out",
            "raw_process",
            HOUR,
            task_limits,
            1024,
        )
    assert captured.value.rc03_context["manual_cleanup_required"] is True
    assert captured.value.rc03_context["copy_attempted"] is True


def test_report_writer_keeps_only_sanitized_fields(tmp_path):
    import json

    from raw_sensor_compact.s3_compaction import append_jsonl

    report = tmp_path / "report.jsonl"
    append_jsonl(
        str(report),
        {
            "status": "task_failed",
            "worker_id": "worker-a",
            "error_type": "S3PermissionDenied",
            "access_key": "never-write-this",
            "message": "private details",
        },
    )
    record = json.loads(report.read_text())
    assert record == {
        "status": "task_failed",
        "worker_id": "worker-a",
        "error_type": "S3PermissionDenied",
    }


def test_inventory_identity_uses_key_size_etag_and_modified():
    from datetime import datetime

    item = {
        "Key": "a.parquet",
        "Size": 20,
        "ETag": '"etag"',
        "LastModified": datetime(2026, 1, 1, tzinfo=timezone.utc),
    }
    assert _identity([item]) == _identity([dict(item, Size=20)])
    assert _identity([item]) != _identity([dict(item, ETag='"changed"')])


def test_existing_destination_skips_without_source_listing():
    class Client:
        def __init__(self):
            self.calls = []

        def list_objects_v2(self, **kwargs):
            self.calls.append(kwargs)
            return {"Contents": [{"Key": kwargs["Prefix"] + "data_0.parquet"}]}

    client = Client()
    result = compact_s3_hour(
        client,
        None,
        "s3://bucket/raw",
        "s3://bucket/compacted",
        "raw_process",
        HOUR,
        limits(),
        1024,
    )
    assert result["status"] == "skipped_existing"
    assert len(client.calls) == 1
    assert client.calls[0]["Bucket"] == "bucket"


def test_empty_source_does_not_connect_or_write():
    class Client:
        def list_objects_v2(self, **kwargs):
            return {"Contents": []}

    result = compact_s3_hour(
        Client(),
        None,
        "s3://bucket/raw",
        "s3://bucket/compacted",
        "raw_process",
        HOUR,
        limits(),
        1024,
    )
    assert result["status"] == "empty"


def test_s3_hour_rejects_invalid_task_bounds():
    class Client:
        def list_objects_v2(self, **kwargs):
            return {"Contents": []}

    with pytest.raises(CompactionError, match="Target size"):
        compact_s3_hour(
            Client(),
            None,
            "s3://bucket/raw",
            "s3://bucket/compact",
            "raw_process",
            HOUR,
            limits(),
            0,
        )


def test_footer_budget_rejects_before_requesting_oversized_footer():
    class Body:
        def read(self, amount):
            assert amount == 8
            return (1000).to_bytes(4, "little") + b"PAR1"

    class Client:
        def get_object(self, **kwargs):
            assert kwargs["IfMatch"] == '"etag"'
            assert kwargs["Range"] == "bytes=10000-10007"
            return {"Body": Body(), "ContentLength": 8}

    item = {"Key": "large.parquet", "Size": 10008, "ETag": '"etag"'}
    with pytest.raises(CompactionError, match="footer byte budget"):
        _footer_budget(Client(), "bucket", item, limits(max_footer_bytes=100))

    class EmptyClient:
        def list_objects_v2(self, **kwargs):
            return {"Contents": []}

    with pytest.raises(CompactionError, match="positive integers"):
        limits(max_task_requests=0)


def test_list_inventory_rejects_missing_identity_and_enforces_input_bounds():
    class Client:
        def list_objects_v2(self, **kwargs):
            return {
                "Contents": [
                    {
                        "Key": "raw/a.parquet",
                        "Size": 10,
                        "ETag": '"a"',
                        "LastModified": HOUR,
                    }
                ]
            }

    from raw_sensor_compact.s3_compaction import _objects_at

    with pytest.raises(CompactionError, match="aggregate byte"):
        _objects_at(Client(), "bucket", "raw/", limits(max_input_bytes=5))

    class IncompleteClient:
        def list_objects_v2(self, **kwargs):
            return {"Contents": [{"Key": "raw/a.parquet", "Size": 10}]}

    with pytest.raises(CompactionError, match="incomplete object identity"):
        _objects_at(IncompleteClient(), "bucket", "raw/", limits())

    class OutsidePrefixClient:
        def list_objects_v2(self, **kwargs):
            return {
                "Contents": [
                    {
                        "Key": "raw-evil/a.parquet",
                        "Size": 10,
                        "ETag": '"a"',
                        "LastModified": HOUR,
                    }
                ]
            }

    with pytest.raises(CompactionError, match="outside requested prefix"):
        _objects_at(OutsidePrefixClient(), "bucket", "raw/", limits())


def test_copy_return_inventory_normalizes_sdk_file_paths():
    from raw_sensor_compact.s3_compaction import _output_parts, _safe_output_path

    assert _output_parts(["s3://bucket/out/a.parquet", "/out/b.parquet"], "bucket") == [
        "out/a.parquet",
        "out/b.parquet",
    ]
    with pytest.raises(CompactionError, match="outside its bucket"):
        _output_parts(["s3://other/out/a.parquet"], "bucket")
    assert _safe_output_path("out/hour/a.parquet", "out/hour/") == "out/hour/a.parquet"
    with pytest.raises(CompactionError, match="outside the selected hour"):
        _safe_output_path("out/hour-evil/a.parquet", "out/hour/")


def test_post_copy_output_limits_are_hard_file_and_byte_caps():
    from raw_sensor_compact.s3_compaction import _check_output_budget

    items = [{"Key": "out/a.parquet"}]
    assert _check_output_budget(items, 100, limits())[0] == items
    with pytest.raises(CompactionError, match="file/byte budget"):
        _check_output_budget(items * 11, 100, limits())
    with pytest.raises(CompactionError, match="file/byte budget"):
        _check_output_budget(items, 3 * 1024 * 1024, limits())


def test_inventory_recheck_detects_mutation_during_schema_walk():
    from raw_sensor_compact.s3_compaction import _identity

    original = {
        "Key": "raw/a.parquet",
        "Size": 10,
        "ETag": '"a"',
        "LastModified": HOUR,
    }
    changed = dict(original, ETag='"b"')
    assert _identity([original]) != _identity([changed])


def test_cli_routes_s3_without_sts_preflight(monkeypatch, tmp_path):
    from raw_sensor_compact import cli

    seen = {}

    class Session:
        def client(self, *args, **kwargs):
            return object()

    monkeypatch.setattr(cli, "s3_session", lambda **kwargs: (Session(), object()))

    def fake_compact(*args, **kwargs):
        seen["task"] = args[0:6]
        return {
            "status": "empty",
            "family": args[4],
            "dayPK": args[5].strftime("%Y%m%d"),
            "hourPK": args[5].strftime("%H"),
        }

    monkeypatch.setattr(cli, "compact_s3_hour", fake_compact)
    result = cli.main(
        [
            "--source-root",
            "s3://bucket/raw",
            "--destination-root",
            "s3://bucket/out",
            "--start",
            "2026-01-01T00:00:00Z",
            "--end",
            "2026-01-01T01:00:00Z",
            "--families",
            "raw_process",
            "--worker-id",
            "test-worker",
            "--report-jsonl",
            str(tmp_path / "report.jsonl"),
        ]
    )
    assert result == 0
    assert len(seen["task"]) == 6
    import json

    record = json.loads((tmp_path / "report.jsonl").read_text())
    assert record["status"] == "empty"
    assert record["family"] == "raw_process"
    assert record["stage"] == "complete"


def test_task_deadline_cannot_wrap_duckdb_copy_in_same_thread():
    import time

    from raw_sensor_compact.s3_compaction import _QueryDeadline

    class Connection:
        def interrupt(self):
            self.interrupted = True

    connection = Connection()
    with pytest.raises(CompactionError, match="time budget"):
        with _QueryDeadline(connection, 0.001):
            time.sleep(0.01)
    assert connection.interrupted


def test_timed_out_copy_is_interrupted_without_continuing_file_writes(conn, tmp_path):
    import time

    from raw_sensor_compact.s3_compaction import _QueryDeadline

    output = tmp_path / "interrupted.parquet"
    escaped = str(output).replace("'", "''")
    with pytest.raises(CompactionError, match="time budget"):
        with _QueryDeadline(conn, 0.01):
            conn.execute(
                "COPY (SELECT i, repeat('x', 1024) AS payload "
                "FROM range(100000000) t(i)) "
                f"TO '{escaped}' (FORMAT PARQUET)"
            )

    assert not output.exists()
    assert conn.execute("SELECT 1").fetchone() == (1,)
    time.sleep(0.05)
    assert not output.exists()


def test_cli_local_success_and_failure_reports_are_per_task(monkeypatch, tmp_path):
    import json

    from raw_sensor_compact import cli

    source = tmp_path / "raw"
    destination = tmp_path / "out"
    source.mkdir()
    report = tmp_path / "local.jsonl"
    monkeypatch.setattr(
        cli,
        "compact_local_hour",
        lambda *args, **kwargs: {
            "status": "empty",
            "family": args[3],
            "dayPK": "20260101",
            "hourPK": "00",
        },
    )
    args = [
        "--source-root",
        str(source),
        "--destination-root",
        str(destination),
        "--start",
        "2026-01-01T00:00:00Z",
        "--end",
        "2026-01-01T01:00:00Z",
        "--families",
        "raw_process",
        "--report-jsonl",
        str(report),
    ]
    assert cli.main(args) == 0
    record = json.loads(report.read_text())
    assert record["status"] == "empty"
    assert record["family"] == "raw_process"
    assert record["stage"] == "complete"

    report.unlink()

    def fail(*args, **kwargs):
        raise CompactionError("local task failed")

    monkeypatch.setattr(cli, "compact_local_hour", fail)
    assert cli.main(args) == 2
    failure = json.loads(report.read_text())
    assert failure["status"] == "task_failed"
    assert failure["family"] == "raw_process"
    assert failure["stage"] == "local_planning_or_validation"
    assert failure["error_type"] == "CompactionError"


def test_cli_reports_denial_before_credential_word(monkeypatch, tmp_path):
    import json

    from raw_sensor_compact import cli

    report = tmp_path / "denied.jsonl"
    monkeypatch.setattr(cli, "s3_session", lambda **kwargs: (object(), object()))

    def fail(*args, **kwargs):
        raise CompactionError("S3 read denied by configured credentials")

    monkeypatch.setattr(cli, "compact_s3_hour", fail)
    result = cli.main(
        [
            "--source-root",
            "s3://bucket/raw",
            "--destination-root",
            "s3://bucket/out",
            "--start",
            "2026-01-01T00:00:00Z",
            "--end",
            "2026-01-01T01:00:00Z",
            "--families",
            "raw_process",
            "--worker-id",
            "w",
            "--report-jsonl",
            str(report),
        ]
    )
    assert result == 2
    record = json.loads(report.read_text())
    assert record["error_type"] == "S3PermissionDenied"
    assert record["family"] == "raw_process"
    assert record["stage"] == "inventory"


def test_local_cli_rejects_s3_limits_instead_of_ignoring(monkeypatch, tmp_path):
    from raw_sensor_compact import cli

    source = tmp_path / "raw"
    source.mkdir()
    result = cli.main(
        [
            "--source-root",
            str(source),
            "--destination-root",
            str(tmp_path / "out"),
            "--start",
            "2026-01-01T00:00:00Z",
            "--end",
            "2026-01-01T01:00:00Z",
            "--families",
            "raw_process",
            "--max-source-files",
            "2",
        ]
    )
    assert result == 2
