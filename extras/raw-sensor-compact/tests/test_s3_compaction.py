import threading
from datetime import datetime, timezone

import pytest

from raw_sensor_compact.config import CompactionError
from raw_sensor_compact.s3_compaction import (
    TaskLimits,
    _auth_error,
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


def test_s3_client_uses_bounded_standard_retries_and_socket_timeouts(monkeypatch):
    from raw_sensor_compact import s3_compaction

    class Session:
        def client(self, service, *, config):
            assert service == "s3"
            self.config = config
            return object()

    session = Session()
    monkeypatch.setattr(s3_compaction.boto3, "Session", lambda **kwargs: session)
    returned_session, client = s3_compaction.s3_session(
        profile="default", region="us-east-1"
    )
    assert returned_session is session
    assert client is not None
    assert session.config.connect_timeout == 5
    assert session.config.read_timeout == 30
    assert session.config.retries["mode"] == "standard"
    assert session.config.retries["total_max_attempts"] == 3


def test_duckdb_2_http_retry_settings_are_supported_and_bounded(monkeypatch):
    import duckdb

    from raw_sensor_compact import s3_compaction

    task_limits = limits(max_task_seconds=60)
    statements = []

    class Connection:
        def execute(self, statement):
            statements.append(statement)

    monkeypatch.setattr(
        s3_compaction.time,
        "monotonic",
        lambda: task_limits.started + 12.5,
    )
    s3_compaction._configure_http_retries(Connection(), task_limits)
    assert statements == [
        "SET http_timeout = 30",
        "SET http_retries = 2",
        "SET http_retry_wait_ms = 100",
        "SET http_retry_backoff = 2.0",
    ]
    assert int(statements[0].rsplit(" ", 1)[1]) <= 47

    with duckdb.connect() as connection:
        for statement in statements:
            connection.execute(statement)
        actual = dict(
            connection.execute(
                "SELECT name, value FROM duckdb_settings() "
                "WHERE name IN ('http_timeout', 'http_retries', "
                "'http_retry_wait_ms', 'http_retry_backoff')"
            ).fetchall()
        )
    assert actual == {
        "http_timeout": "30",
        "http_retries": "2",
        "http_retry_wait_ms": "100",
        "http_retry_backoff": "2.0",
    }

    monkeypatch.setattr(
        s3_compaction.time,
        "monotonic",
        lambda: task_limits.started + 58.2,
    )
    statements.clear()
    s3_compaction._configure_http_retries(Connection(), task_limits)
    assert statements[0] == "SET http_timeout = 1"
    monkeypatch.setattr(
        s3_compaction.time,
        "monotonic",
        lambda: task_limits.started + 59.2,
    )
    with pytest.raises(CompactionError, match="remaining task budget"):
        s3_compaction._configure_http_retries(Connection(), task_limits)


def test_s3_source_inventory_digest_is_deterministic_and_sensitive():
    from raw_sensor_compact.manifests import source_inventory_digest

    class Client:
        def __init__(self):
            self.items = []

        def list_objects_v2(self, **kwargs):
            return {
                "Contents": [
                    item
                    for item in self.items
                    if item["Key"].startswith(kwargs["Prefix"])
                ],
                "IsTruncated": False,
            }

    client = Client()
    at = HOUR
    empty = source_inventory_digest("s3://bucket/raw", at, client=client)
    client.items = [
        {
            "Key": "raw/raw_process/dayPK=20260101/hourPK=00/source.parquet",
            "Size": 5,
            "ETag": '"one"',
            "LastModified": HOUR,
        }
    ]
    first = source_inventory_digest("s3://bucket/raw", at, client=client)
    assert first != empty
    assert source_inventory_digest("s3://bucket/raw", at, client=client) == first
    client.items[0]["ETag"] = '"two"'
    assert source_inventory_digest("s3://bucket/raw", at, client=client) != first


def test_manifest_s3_publication_is_create_only_and_idempotent():
    import json

    from raw_sensor_compact.contracts import FAMILIES
    from raw_sensor_compact.manifests import build_manifest, publish_local_manifest

    outcomes = [
        {
            "family": family,
            "dayPK": "20260101",
            "hourPK": "00",
            "status": "empty",
        }
        for family in FAMILIES
    ]
    body = build_manifest(
        HOUR,
        "s3-test",
        outcomes,
        source_inventory_digest="a" * 64,
    )

    class Conflict(Exception):
        response = {"Error": {"Code": "PreconditionFailed"}}

    class Client:
        def __init__(self):
            self.value = None

        def put_object(self, **kwargs):
            if self.value is not None:
                raise Conflict()
            self.value = kwargs["Body"]

        def get_object(self, **kwargs):
            return {"Body": type("Body", (), {"read": lambda _self: self.value})()}

    client = Client()
    path = publish_local_manifest("s3://bucket/compact", body, HOUR, client=client)
    assert path.endswith("_manifests/dayPK=20260101/hourPK=00.json")
    assert (
        publish_local_manifest("s3://bucket/compact", body, HOUR, client=client) == path
    )
    assert json.loads(client.value)["manifest_digest"] == body["manifest_digest"]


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
            elif rows and isinstance(rows[0][0], str):
                mapped = []
                for row in rows:
                    filename = str(row[0])
                    if filename.startswith(str(source_root)):
                        suffix = os.path.relpath(filename, source_root).replace(
                            os.sep, "/"
                        )
                        logical = f"s3://bucket/raw/{suffix}"
                    elif filename.startswith(str(output_dir)):
                        suffix = os.path.relpath(filename, output_dir).replace(
                            os.sep, "/"
                        )
                        logical = (
                            "s3://bucket/out/raw_process_conn_incr/dayPK=20260101/"
                            f"hourPK=00/{suffix}"
                        )
                    else:
                        logical = filename
                    mapped.append((logical, *row[1:]))
                rows = mapped
            return rows

        def fetchone(self):
            return self.result.fetchone()

    class Connection:
        def __init__(self, connection=None):
            self.connection = connection or real_connect(":memory:")

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.connection.close()

        def cursor(self):
            return Connection(self.connection.cursor())

        def close(self):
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
    operations = []
    real_execute = Connection.execute

    def counted_execute(self, sql, parameters=None):
        operations.append(sql)
        return real_execute(self, sql, parameters)

    monkeypatch.setattr(Connection, "execute", counted_execute)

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
    assert result["variant_counts"] == []
    assert result["validation_assurance"].startswith("schema, row-group counts")
    assert result["payload_value_checks"] == "not_performed"
    assert result["variant_counts_assurance"] == "not_performed"
    assert result["boto_footer_bytes"] == 0
    assert "source_schema" in result["phase_timings_seconds"]
    assert "output_validation" in result["phase_timings_seconds"]
    assert (
        sum(sql.startswith("SELECT * FROM parquet_schema(?)") for sql in operations)
        == 3
    )
    assert sum("FROM parquet_metadata(?)" in sql for sql in operations) == 3
    assert not any(
        sql.startswith("SELECT count(*) FROM read_parquet") for sql in operations
    )
    assert not any("hash(" in sql for sql in operations)
    assert not any('GROUP BY "Protocol"' in sql for sql in operations)
    assert sum(sql.startswith("COPY (") for sql in operations) == 1
    copied = (
        real_connect(":memory:")
        .execute(
            "SELECT Protocol, protoPK, count(*) FROM read_parquet(?) "
            "GROUP BY Protocol, protoPK ORDER BY Protocol",
            [[str(path) for path in output_dir.glob("*.parquet")]],
        )
        .fetchall()
    )
    assert copied == [("TCP", "tcp", 1), ("UDP", "udp", 1)]
    oracle = real_connect(":memory:")
    source_uris = [str(tcp_path), str(udp_path)]
    source_multiset = (
        "SELECT Protocol, 'tcp'::VARCHAR AS protoPK FROM read_parquet(?) "
        "UNION ALL SELECT Protocol, 'udp'::VARCHAR AS protoPK FROM read_parquet(?)"
    )
    output_uris = [str(path) for path in output_dir.glob("*.parquet")]
    output_multiset = (
        "SELECT Protocol, protoPK FROM read_parquet(?, union_by_name=false)"
    )
    assert (
        oracle.execute(
            f"SELECT * FROM ({source_multiset}) EXCEPT ALL ({output_multiset})",
            [source_uris[0], source_uris[1], output_uris],
        ).fetchall()
        == []
    )
    assert (
        oracle.execute(
            f"SELECT * FROM ({output_multiset}) EXCEPT ALL ({source_multiset})",
            [output_uris, source_uris[0], source_uris[1]],
        ).fetchall()
        == []
    )


def test_source_column_validation_rejects_partition_and_protocol_corruption(
    conn, parquet, tmp_path
):
    from raw_sensor_compact.s3_compaction import _source_row_count_and_partition_check

    wrong_day = parquet(
        tmp_path / "wrong-day.parquet",
        "SELECT 'wrong'::VARCHAR AS dayPK, '00'::VARCHAR AS hourPK",
    )
    with pytest.raises(CompactionError, match="partition or protocol"):
        _source_row_count_and_partition_check(
            conn,
            "raw_process",
            {(None, (("dayPK", "VARCHAR"), ("hourPK", "VARCHAR"))): [str(wrong_day)]},
            day="20260101",
            hour="00",
            network_family=False,
        )

    wrong_protocol = parquet(
        tmp_path / "wrong-protocol.parquet",
        "SELECT 'UDP'::VARCHAR AS Protocol",
    )
    with pytest.raises(CompactionError, match="partition or protocol"):
        _source_row_count_and_partition_check(
            conn,
            "raw_process_conn_incr",
            {("tcp", (("Protocol", "VARCHAR"),)): [str(wrong_protocol)]},
            day="20260101",
            hour="00",
            network_family=True,
        )


def test_source_footer_rejects_nested_schema_nodes(conn, parquet, tmp_path):
    from raw_sensor_compact.s3_compaction import _s3_footer_columns

    path = parquet(
        tmp_path / "nested.parquet",
        "SELECT {'nested': 1} AS Payload",
    )
    with pytest.raises(CompactionError, match="footer field listing"):
        _s3_footer_columns(conn, [str(path)], concurrency=1)


def test_pyarrow_source_footer_accepts_generic_root_unannotated_signed_and_uint32(
    conn, tmp_path
):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    from raw_sensor_compact.s3_compaction import _s3_footer_columns

    path = tmp_path / "producer-style.parquet"
    table = pa.table(
        {
            "signed32": pa.array([1, None], type=pa.int32()),
            "signed64": pa.array([2, None], type=pa.int64()),
            "unsigned32": pa.array([3, None], type=pa.uint32()),
        }
    )
    pq.write_table(table, path, store_schema=False)

    footer = conn.execute("SELECT * FROM parquet_schema(?)", [str(path)]).fetchall()
    assert footer[0][1] == "schema"
    assert footer[1][6] is None and footer[1][2] == "INT32"
    assert footer[2][6] is None and footer[2][2] == "INT64"
    assert footer[3][6] == "UINT_32" and footer[3][2] == "INT32"
    assert _s3_footer_columns(conn, [str(path)], concurrency=1)[str(path)] == [
        ("signed32", "INTEGER"),
        ("signed64", "BIGINT"),
        ("unsigned32", "UINTEGER"),
    ]


def test_pyarrow_millisecond_timestamp_footer_remains_rejected(conn, tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    from raw_sensor_compact.s3_compaction import _s3_footer_columns

    path = tmp_path / "millisecond-timestamp.parquet"
    pq.write_table(
        pa.table({"event_time": pa.array([0], type=pa.timestamp("ms"))}),
        path,
        store_schema=False,
    )
    with pytest.raises(CompactionError, match="converted type annotation"):
        _s3_footer_columns(conn, [str(path)], concurrency=1)


def test_partition_validation_accepts_mixed_physical_and_virtual_columns(
    conn, parquet, tmp_path
):
    from raw_sensor_compact.s3_compaction import _source_row_count_and_partition_check

    physical = parquet(
        tmp_path / "physical.parquet",
        "SELECT '20260101'::VARCHAR dayPK, '00'::VARCHAR hourPK",
    )
    virtual = parquet(tmp_path / "virtual.parquet", "SELECT 7::INTEGER PID")
    rows = _source_row_count_and_partition_check(
        conn,
        "raw_process",
        {
            (None, (("dayPK", "VARCHAR"), ("hourPK", "VARCHAR"))): [str(physical)],
            (None, (("PID", "INTEGER"),)): [str(virtual)],
        },
        day="20260101",
        hour="00",
        network_family=False,
    )
    assert rows == 2


def test_network_partition_validation_accepts_mixed_physical_virtual_protocol(
    conn, parquet, tmp_path
):
    from raw_sensor_compact.s3_compaction import _source_row_count_and_partition_check

    physical = parquet(
        tmp_path / "tcp" / "same.parquet",
        "SELECT '20260101'::VARCHAR dayPK, '00'::VARCHAR hourPK, "
        "'tcp'::VARCHAR protoPK, 'TCP'::VARCHAR Protocol",
    )
    virtual = parquet(
        tmp_path / "udp" / "same.parquet", "SELECT 'UDP'::VARCHAR Protocol"
    )
    rows = _source_row_count_and_partition_check(
        conn,
        "raw_process_conn_incr",
        {
            (
                "tcp",
                (
                    ("dayPK", "VARCHAR"),
                    ("hourPK", "VARCHAR"),
                    ("protoPK", "VARCHAR"),
                    ("Protocol", "VARCHAR"),
                ),
            ): [str(physical)],
            ("udp", (("Protocol", "VARCHAR"),)): [str(virtual)],
        },
        day="20260101",
        hour="00",
        network_family=True,
    )
    assert rows == 2


def test_real_duckdb_metadata_lanes_keep_duplicate_basenames_distinct(
    conn, parquet, tmp_path
):
    from raw_sensor_compact.s3_compaction import (
        _match_file_metadata,
        _metadata_lanes,
        _s3_footer_columns,
    )

    first = parquet(tmp_path / "tcp" / "same.parquet", "SELECT 1::INTEGER AS PID")
    second = parquet(tmp_path / "udp" / "same.parquet", "SELECT 'x'::VARCHAR AS PID")
    paths = [str(first), str(second)]
    columns = _s3_footer_columns(conn, paths, concurrency=2)
    assert columns[paths[0]] == [("PID", "INTEGER")]
    assert columns[paths[1]] == [("PID", "VARCHAR")]

    by_file = {"/unrelated/tcp/same.parquet": [("wrong",)]}
    assert _match_file_metadata(by_file, paths, 0) == []

    observed = _metadata_lanes(
        conn,
        paths,
        2,
        lambda cursor, chunk: cursor.execute(
            "SELECT DISTINCT file_name FROM parquet_schema(?)", [chunk]
        ).fetchall(),
    )
    assert {row[0] for row in observed} == set(paths)


def test_output_footer_missing_file_identity_is_rejected(monkeypatch):
    from raw_sensor_compact import s3_compaction

    def missing_metadata(*args, **kwargs):
        return []

    monkeypatch.setattr(s3_compaction, "_metadata_lanes", missing_metadata)
    with pytest.raises(CompactionError, match="footer") as captured:
        s3_compaction._output_footer_checks(
            object(), ["s3://bucket/output/part.parquet"], "raw_process"
        )
    assert not isinstance(captured.value.__cause__, AttributeError)


def test_output_footer_contract_metadata_must_exist_for_every_exact_uri(monkeypatch):
    from raw_sensor_compact import s3_compaction

    uri = "s3://bucket/output/one.parquet"
    missing_uri = "s3://bucket/output/two.parquet"
    columns = s3_compaction.FAMILIES["raw_process"].columns
    physical = {
        "VARCHAR": ("BYTE_ARRAY", "UTF8"),
        "INTEGER": ("INT32", "INT_32"),
        "BIGINT": ("INT64", "INT_64"),
        "BOOLEAN": ("BOOLEAN", None),
        "UINTEGER": ("INT32", "UINT_32"),
        "FLOAT": ("FLOAT", None),
        "TIMESTAMP": ("INT64", "TIMESTAMP_MICROS"),
        "TIMESTAMPTZ": ("INT64", "TIMESTAMP_MICROS"),
    }
    schema = []
    for file_uri in (uri, missing_uri):
        schema.append((file_uri, "duckdb_schema", None, None, "REQUIRED", len(columns)))
        for index, column in enumerate(columns, start=1):
            phys, converted = physical[column.type]
            schema.append(
                (
                    file_uri,
                    column.name,
                    phys,
                    None,
                    "OPTIONAL",
                    None,
                    converted,
                    None,
                    None,
                    None,
                    "",
                    column.type,
                    index,
                )
            )

    calls = 0

    def metadata_lanes(_conn, _uris, _concurrency, query):
        nonlocal calls
        calls += 1
        if calls == 1:
            return schema
        if calls == 2:
            return [(uri, b"contract_id", b"wrong")]
        return []

    monkeypatch.setattr(s3_compaction, "_metadata_lanes", metadata_lanes)
    with pytest.raises(CompactionError, match="contract footer identity"):
        s3_compaction._output_footer_checks(object(), [uri, missing_uri], "raw_process")


def test_metadata_lanes_are_bounded_and_use_distinct_cursors(monkeypatch):
    from raw_sensor_compact import s3_compaction

    created = []
    submitted_limits = []
    real_executor = s3_compaction.ThreadPoolExecutor

    class Cursor:
        def __init__(self, identity):
            self.identity = identity

    class Connection:
        def cursor(self):
            cursor = Cursor(len(created))
            created.append(cursor)
            return cursor

    class Executor:
        def __init__(self, *, max_workers, **kwargs):
            submitted_limits.append(max_workers)
            self.executor = real_executor(max_workers=max_workers, **kwargs)

        def __enter__(self):
            self.executor.__enter__()
            return self

        def __exit__(self, *args):
            return self.executor.__exit__(*args)

        def submit(self, *args):
            return self.executor.submit(*args)

    monkeypatch.setattr(s3_compaction, "ThreadPoolExecutor", Executor)
    results = s3_compaction._metadata_lanes(
        Connection(),
        [f"s3://bucket/f{i}.parquet" for i in range(11)],
        3,
        lambda cursor, chunk: [(cursor.identity, len(chunk))],
    )
    assert submitted_limits == [3]
    assert len(created) == 3
    assert sum(count for _, count in results) == 11


def test_metadata_lane_failure_interrupts_active_peer():
    from raw_sensor_compact import s3_compaction

    started = threading.Event()
    interrupted = threading.Event()

    class Cursor:
        def close(self):
            pass

        def interrupt(self):
            interrupted.set()

    class Connection:
        def cursor(self):
            return Cursor()

    def run(cursor, chunk):
        if chunk == ["first"]:
            started.set()
            assert interrupted.wait(1)
            raise RuntimeError("interrupted")
        assert started.wait(1)
        raise RuntimeError("lane failure")

    with pytest.raises(RuntimeError, match="lane failure"):
        s3_compaction._metadata_lanes(Connection(), ["first", "second"], 2, run)
    assert interrupted.is_set()


def test_parquet_row_count_uses_row_group_metadata_only(conn, parquet, tmp_path):
    from raw_sensor_compact.s3_compaction import _parquet_row_count

    path = parquet(tmp_path / "rows.parquet", "SELECT i FROM range(7) t(i)")
    assert _parquet_row_count(conn, [str(path)]) == 7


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
        "phase_timings_seconds": {},
    }


def test_copy_failure_preserves_useful_sanitized_engine_diagnostic(
    monkeypatch, tmp_path
):
    from raw_sensor_compact import s3_compaction

    task_limits = limits()
    engine_failure = RuntimeError(
        "HTTP write failure for s3://private-bucket/private-name.parquet "
        "hostname=private-host bucket=private-bucket-name "
        'authorization="Bearer private multiword authorization secret" '
        "password='two words private password' "
        "peer=2001:db8:85a3::8a2e:370:7334 "
        "opaque=QWxhZGRpbjpvcGVuIHNlc2FtZV9zZWNyZXRfdmFsdWVfMDEyMzQ1Njc4OTA= "
        "HTTP status 503 "
        "access_key=AKIA1234567890ABCDEF "
        "secret_key=super-secret session_token=private-token "
        "failed to flush multipart payload"
    )

    def fail_copy(*args, **kwargs):
        task_limits.copy_attempted = True
        task_limits.stage = "copy"
        raise s3_compaction._copy_failure(
            engine_failure, family="raw_eventlogevent", hour=HOUR
        )

    monkeypatch.setattr(s3_compaction, "_compact_s3_hour", fail_copy)
    with pytest.raises(CompactionError, match="partial output") as captured:
        compact_s3_hour(
            object(),
            None,
            "s3://bucket/raw",
            "s3://bucket/out",
            "raw_eventlogevent",
            HOUR,
            task_limits,
            1024,
        )
    context = captured.value.rc03_context
    assert context["engine_error_type"] == "RuntimeError"
    assert "flush multipart payload" in context["engine_error_reason"]
    assert "HTTP write failure" in context["engine_error_reason"]
    assert "HTTP status 503" in context["engine_error_reason"]
    serialized = str(context)
    for secret in (
        "private-bucket",
        "private-name.parquet",
        "AKIA1234567890ABCDEF",
        "super-secret",
        "private-token",
        "private-host",
        "private-bucket-name",
        "private multiword authorization secret",
        "two words private password",
        "2001:db8:85a3::8a2e:370:7334",
        "QWxhZGRpbjpvcGVuIHNlc2FtZV9zZWNyZXRfdmFsdWVfMDEyMzQ1Njc4OTA=",
    ):
        assert secret not in serialized

    import json

    report = tmp_path / "copy-failure.jsonl"
    s3_compaction.append_jsonl(str(report), context)
    persisted = json.loads(report.read_text())
    assert persisted["engine_error_type"] == "RuntimeError"
    assert "flush multipart payload" in persisted["engine_error_reason"]
    assert "private-name" not in report.read_text()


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
            "engine_error_type": "RuntimeError",
            "engine_error_reason": "failed at [PATH] with secret [CREDENTIAL]",
        },
    )
    record = json.loads(report.read_text())
    assert record == {
        "status": "task_failed",
        "worker_id": "worker-a",
        "error_type": "S3PermissionDenied",
        "engine_error_type": "RuntimeError",
        "engine_error_reason": "failed at [PATH] with secret [CREDENTIAL]",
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
    assert result["source_rows"] == result["output_rows"] == 0
    assert result["source_files"] == result["output_files"] == 0
    assert result["contract_id"]
    assert "inventory" in result["phase_timings_seconds"]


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
            "validation_assurance": "empty_source; no payload validation required",
            "payload_value_checks": "not_performed",
            "variant_counts_assurance": "not_performed; empty source",
            "phase_timings_seconds": {"inventory": 0.0},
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
    assert record["validation_assurance"].startswith("empty_source")
    assert record["variant_counts_assurance"].startswith("not_performed")
    assert "phase_timings_seconds" in record
    assert "--max-footer-bytes" not in cli.parser().format_help()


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
