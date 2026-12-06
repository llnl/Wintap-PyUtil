import importlib.util
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from catalog_oracle_v1 import expected_schema

from raw_sensor_compact.config import CompactionError
from raw_sensor_compact.contracts import FAMILIES
from raw_sensor_compact.local_compaction import (
    _grouped_projection_query,
    compact_local_hour,
    compact_local_range,
)

# Tests use concise inline SQL fixtures to keep values/variants visible.
# ruff: noqa: E501

HOUR = datetime(2026, 1, 1, tzinfo=timezone.utc)
BENCHMARK_PATH = Path(__file__).parents[1] / "scripts" / "rc05_benchmark.py"
BENCHMARK_SPEC = importlib.util.spec_from_file_location(
    "rc05_benchmark", BENCHMARK_PATH
)
BENCHMARK = importlib.util.module_from_spec(BENCHMARK_SPEC)
assert BENCHMARK_SPEC.loader is not None
BENCHMARK_SPEC.loader.exec_module(BENCHMARK)


def _source(tmp_path, family, name, query, parquet):
    path = tmp_path / "raw" / family / "dayPK=20260101" / "hourPK=00" / name
    return parquet(path, query)


def _read(conn, paths, sql="*"):
    return conn.execute(
        f"SELECT {sql} FROM read_parquet(?, hive_partitioning=false)", [paths]
    ).fetchall()


def test_benchmark_reader_uses_all_compacted_shards(tmp_path, conn, parquet):
    family = FAMILIES["raw_process_file"]
    payload_columns = [
        column for column in family.columns if column.name not in {"dayPK", "hourPK"}
    ]

    def fixture_query(start, stop, *, compacted):
        expressions = []
        for column in family.columns if compacted else payload_columns:
            name = column.name
            if name == "ActivityType":
                expression = "'Read'::VARCHAR"
            elif name == "ProcessName":
                expression = "('proc-' || i::VARCHAR)::VARCHAR"
            elif name == "BytesRequested":
                expression = "(i % 2)::INTEGER"
            elif name == "EventCount":
                expression = "(1 + i % 3)::INTEGER"
            elif name == "PID":
                expression = "i::INTEGER"
            elif name == "dayPK":
                expression = "'20260101'::VARCHAR"
            elif name == "hourPK":
                expression = "'00'::VARCHAR"
            else:
                expression = f"CAST(NULL AS {column.type})"
            expressions.append(f'{expression} AS "{name}"')
        return "SELECT " + ", ".join(expressions) + f" FROM range({start}, {stop}) t(i)"

    source = _source(
        tmp_path,
        "raw_process_file",
        "source.parquet",
        fixture_query(0, 32, compacted=False),
        parquet,
    )
    first = parquet(
        tmp_path / "compact" / "one.parquet",
        fixture_query(0, 16, compacted=True),
    )
    second = parquet(
        tmp_path / "compact" / "two.parquet",
        fixture_query(16, 32, compacted=True),
    )
    shards = BENCHMARK._output_files(Path(first).parent)
    assert shards == [Path(first), Path(second)]
    assert (
        conn.execute(
            "SELECT count(*) FROM read_parquet(?, hive_partitioning=false, "
            "union_by_name=false)",
            [[str(path) for path in shards]],
        ).fetchone()[0]
        == 32
    )
    results = BENCHMARK._reader_queries(
        conn, Path(source), shards, repetitions=1, run_started=time.monotonic()
    )
    assert {result["mode"] for result in results} == {
        "raw_name_union",
        "compacted_name_union",
        "compacted_no_union",
    }
    with pytest.raises(
        RuntimeError, match="reader semantics differ in compacted_name_union"
    ):
        BENCHMARK._reader_queries(
            conn,
            Path(source),
            [shards[0]],
            repetitions=1,
            run_started=time.monotonic(),
        )
    # The full-decode fingerprint includes all rows and is validated across the
    # raw and compacted reader shapes before any timing is recorded.
    assert len(results) == 3


def test_sparse_projection_schema_duplicates_and_original_retention(
    tmp_path, conn, parquet
):
    original = _source(
        tmp_path,
        "raw_process",
        "a.parquet",
        "SELECT 2147483647::INTEGER AS PID FROM range(2)",
        parquet,
    )
    before = Path(original).read_bytes()
    result = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "raw_process", HOUR
    )
    assert result["status"] == "merged"
    assert result["schema"] == [
        {"name": column.name, "type": column.type}
        for column in FAMILIES["raw_process"].columns
    ]
    assert result["source_rows"] == result["output_rows"] == 2
    rows = _read(conn, result["files"], '"PID", "StartTime", "dayPK", "hourPK"')
    assert rows == [(2147483647, None, "20260101", "00")] * 2
    assert Path(original).read_bytes() == before


def test_signed_integer_widening_preserves_precision(tmp_path, conn, parquet):
    _source(
        tmp_path,
        "raw_process",
        "narrow.parquet",
        "SELECT 2147483647::INTEGER AS EventTime",
        parquet,
    )
    result = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "raw_process", HOUR
    )
    assert _read(conn, result["files"], '"EventTime"') == [(2147483647,)]
    schema = dict(_footer_columns_for_test(conn, result["files"][0]))
    assert schema["EventTime"] == "BIGINT"


def test_network_combined_protocol_schema_and_values(tmp_path, conn, parquet):
    _source(
        tmp_path,
        "raw_process_conn_incr",
        "protoPK=tcp/a.parquet",
        "SELECT 'TCP'::VARCHAR AS Protocol, 1::INTEGER AS PID, 2147483647::INTEGER AS InitialSeq",
        parquet,
    )
    _source(
        tmp_path,
        "raw_process_conn_incr",
        "protoPK=udp/b.parquet",
        "SELECT 'UDP'::VARCHAR AS Protocol, 2::INTEGER AS PID",
        parquet,
    )
    result = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "raw_process_conn_incr", HOUR
    )
    assert result["output_rows"] == 2
    assert len(result["files"]) == 1
    rows = sorted(
        _read(conn, result["files"], '"Protocol", "PID", "InitialSeq", "protoPK"')
    )
    assert rows == [("TCP", 1, 2147483647, "tcp"), ("UDP", 2, None, "udp")]
    assert result["variant_counts"] == [
        {"values": ["TCP", "tcp"], "count": 1},
        {"values": ["UDP", "udp"], "count": 1},
    ]


def test_full_payload_read_aggregate_and_variant_report(tmp_path, conn, parquet):
    root = tmp_path / "raw" / "raw_process" / "dayPK=20260101" / "hourPK=00"
    parquet(
        root / "start.parquet",
        "SELECT 'START'::VARCHAR ActivityType, 'verbatim one'::VARCHAR CommandLine, 1::INTEGER PID",
    )
    parquet(
        root / "stop.parquet",
        "SELECT 'STOP'::VARCHAR ActivityType, 'verbatim two'::VARCHAR CommandLine, 2::INTEGER PID",
    )

    class ObservedConnection:
        def __init__(self, connection):
            self.connection = connection
            self.statements = []

        def execute(self, sql, parameters=None):
            self.statements.append(sql)
            return self.connection.execute(sql, parameters or [])

    observed = ObservedConnection(conn)
    result = compact_local_hour(
        observed, tmp_path / "raw", tmp_path / "compact", "raw_process", HOUR
    )
    payload_validation = next(
        statement for statement in observed.statements if "__payload_" in statement
    )
    assert "sum(hash(coalesce(cast(" in payload_validation
    assert '"CommandLine"' in payload_validation
    assert 'count("CommandLine")' in payload_validation
    assert result["variant_counts"] == [
        {"values": ["START"], "count": 1},
        {"values": ["STOP"], "count": 1},
    ]
    assert Counter(_read(conn, result["files"], '"CommandLine"')) == {
        ("verbatim one",): 1,
        ("verbatim two",): 1,
    }
    plan = conn.execute(
        "EXPLAIN ANALYZE SELECT sum(hash(cast(CommandLine AS VARCHAR))) "
        "FROM read_parquet(?, hive_partitioning=false)",
        [[str(root / "start.parquet"), str(root / "stop.parquet")]],
    ).fetchall()
    rendered = "\n".join(str(value) for row in plan for value in row)
    assert "Ungrouped Aggregate" in rendered
    assert "Table Scan" in rendered
    assert "READ_PARQUET" in rendered.upper()


@pytest.mark.parametrize("failure", ["later-optional", "later-count"])
def test_every_output_shard_is_validated(tmp_path, conn, parquet, monkeypatch, failure):
    _source(
        tmp_path,
        "pidstat",
        "large.parquet",
        "SELECT i::INTEGER pid, repeat(md5(CAST(i AS VARCHAR)), 10)::VARCHAR command "
        "FROM range(1000000) t(i)",
        parquet,
    )
    import raw_sensor_compact.local_compaction as module

    if failure == "later-optional":
        original = module._output_optional_fields
        seen = []

        def fail_second(connection, path, columns):
            seen.append(path)
            return False if len(seen) == 2 else original(connection, path, columns)

        monkeypatch.setattr(module, "_output_optional_fields", fail_second)
        match = "physically OPTIONAL"
    else:
        original = module._output_validation_counts_for_path
        seen = []

        def mismatch_second(connection, sql, path):
            seen.append(path)
            counts = list(original(connection, sql, path))
            if len(seen) == 2:
                counts[0] += 1
            return tuple(counts)

        monkeypatch.setattr(
            module, "_output_validation_counts_for_path", mismatch_second
        )
        match = "row/non-NULL counts"

    with pytest.raises(CompactionError, match=match):
        compact_local_hour(
            conn,
            tmp_path / "raw",
            tmp_path / "compact",
            "pidstat",
            HOUR,
            target_size_bytes=10_000,
        )
    output_hour = tmp_path / "compact" / "pidstat" / "dayPK=20260101" / "hourPK=00"
    assert len(list(output_hour.glob("*.parquet"))) > 1


def test_timestamp_annotations_microseconds_round_trip(tmp_path, conn, parquet):
    smoke = _source(
        tmp_path,
        "raw_smoke_test",
        "a.parquet",
        "SELECT TIMESTAMPTZ '2000-01-01 00:00:00.123456+00' AS started_at_utc, "
        "TIMESTAMPTZ '2000-01-01 00:00:00.654321+00' AS completed_at_utc",
        parquet,
    )
    result = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "raw_smoke_test", HOUR
    )
    schema = {column["name"]: column["type"] for column in result["schema"]}
    assert schema["started_at_utc"] == "TIMESTAMPTZ"
    assert schema["completed_at_utc"] == "TIMESTAMPTZ"
    values = conn.execute(
        'SELECT epoch_us("started_at_utc"), epoch_us("completed_at_utc") FROM read_parquet(?, hive_partitioning=false)',
        [result["files"]],
    ).fetchone()
    assert values == (946684800123456, 946684800654321)
    assert Path(smoke).exists()


def test_t_timestamp_and_uinteger_maximum_round_trip(tmp_path, conn, parquet):
    _source(
        tmp_path,
        "raw_apicall",
        "api.parquet",
        "SELECT 4294967295::UINTEGER AS DesiredAccess",
        parquet,
    )
    api = compact_local_hour(
        conn,
        tmp_path / "raw",
        tmp_path / "compact",
        "raw_apicall",
        HOUR,
    )
    assert _read(conn, api["files"], '"DesiredAccess"') == [(4294967295,)]

    _source(
        tmp_path,
        "pidstat",
        "time.parquet",
        "SELECT TIMESTAMP '2000-01-01 00:00:00.123456' AS time",
        parquet,
    )
    timestamp = compact_local_hour(
        conn,
        tmp_path / "raw",
        tmp_path / "compact",
        "pidstat",
        HOUR,
    )
    type_row = conn.execute(
        "SELECT logical_type FROM parquet_schema(?) WHERE name='time'",
        [timestamp["files"][0]],
    ).fetchone()
    assert "isAdjustedToUTC=0" in type_row[0]
    assert "MICROS=MicroSeconds()" in type_row[0]
    assert conn.execute(
        "SELECT epoch_us(time) FROM read_parquet(?, hive_partitioning=false)",
        [timestamp["files"]],
    ).fetchone() == (946684800123456,)


def test_timestamp_timezone_and_precision_changes_are_rejected(tmp_path, conn, parquet):
    _source(
        tmp_path,
        "pidstat",
        "wrong-zone.parquet",
        "SELECT TIMESTAMPTZ '2000-01-01 00:00:00.123456+00' AS time",
        parquet,
    )
    with pytest.raises(CompactionError, match="Incompatible input type"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )
    assert not (tmp_path / "compact").exists()

    (
        tmp_path
        / "raw"
        / "pidstat"
        / "dayPK=20260101"
        / "hourPK=00"
        / "wrong-zone.parquet"
    ).unlink()
    _source(
        tmp_path,
        "pidstat",
        "wrong-precision.parquet",
        "SELECT TIMESTAMP_NS '2000-01-01 00:00:00.123456789' AS time",
        parquet,
    )
    with pytest.raises(CompactionError, match="Incompatible input type"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )
    assert not (tmp_path / "compact").exists()


def test_unknown_and_wrong_typed_null_fail_before_output(tmp_path, conn, parquet):
    _source(
        tmp_path,
        "raw_process",
        "a.parquet",
        "SELECT NULL::VARCHAR AS StartTime",
        parquet,
    )
    with pytest.raises(CompactionError, match="Incompatible input type"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "raw_process", HOUR
        )
    assert not (tmp_path / "compact").exists()


def test_mixed_known_variants_and_case_conflict(tmp_path, conn, parquet, monkeypatch):
    root = tmp_path / "raw" / "raw_process" / "dayPK=20260101" / "hourPK=00"
    parquet(root / "start.parquet", "SELECT 42::INTEGER AS PID")
    parquet(root / "stop.parquet", "SELECT 7::INTEGER AS ExitCode")
    result = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "raw_process", HOUR
    )
    assert set(_read(conn, result["files"], '"PID", "ExitCode"')) == {
        (42, None),
        (None, 7),
    }

    conflict_root = tmp_path / "conflict"
    case_path = (
        conflict_root / "raw_process" / "dayPK=20260101" / "hourPK=00" / "case.parquet"
    )
    case_path.parent.mkdir(parents=True)
    parquet(case_path, "SELECT 1::INTEGER AS PID")
    monkeypatch.setattr(
        "raw_sensor_compact.local_compaction._footer_columns",
        lambda _conn, _path: [("PID", "INTEGER"), ("pid", "INTEGER")],
    )
    with pytest.raises(CompactionError, match="case-colliding"):
        compact_local_hour(
            conn, conflict_root, tmp_path / "conflict-out", "raw_process", HOUR
        )
    assert not (tmp_path / "conflict-out").exists()


def test_unknown_column_fails_before_output(tmp_path, conn, parquet):
    _source(
        tmp_path,
        "raw_process",
        "unknown.parquet",
        "SELECT 1::INTEGER AS unexpected",
        parquet,
    )
    with pytest.raises(CompactionError, match="Unknown input column"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "raw_process", HOUR
        )
    assert not (tmp_path / "compact").exists()


def test_wrong_protocol_payload_conflict_and_manual_partial_skip(
    tmp_path, conn, parquet, monkeypatch
):
    _source(
        tmp_path,
        "raw_process_conn_incr",
        "protoPK=tcp/a.parquet",
        "SELECT 'UDP'::VARCHAR AS Protocol",
        parquet,
    )
    with pytest.raises(CompactionError, match="conflicts"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "raw_process_conn_incr", HOUR
        )
    assert not (tmp_path / "compact").exists()


def test_skip_existing_empty_hour_and_aligned_range(tmp_path, conn, parquet):
    assert (
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )["status"]
        == "empty"
    )
    _source(tmp_path, "pidstat", "a.parquet", "SELECT 1::INTEGER AS pid", parquet)
    result = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
    )
    destination = Path(result["files"][0])
    before = destination.read_bytes()
    (destination.parent / "partial.marker").write_text("partial")
    skipped = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
    )
    assert skipped["status"] == "skipped_existing"
    assert destination.read_bytes() == before
    range_result = compact_local_range(
        conn,
        tmp_path / "raw",
        tmp_path / "compact",
        ["pidstat"],
        HOUR,
        datetime(2026, 1, 1, 2, tzinfo=timezone.utc),
    )
    assert [item["status"] for item in range_result] == ["skipped_existing", "empty"]


def test_large_single_source_is_allowed_to_split(tmp_path, conn, parquet):
    _source(
        tmp_path,
        "pidstat",
        "large.parquet",
        "SELECT j::INTEGER AS pid, repeat(md5(CAST(j AS VARCHAR)), 10) AS command FROM range(1000000) t(j)",
        parquet,
    )
    result = compact_local_hour(
        conn,
        tmp_path / "raw",
        tmp_path / "compact",
        "pidstat",
        HOUR,
        target_size_bytes=10_000,
    )
    assert result["source_files"] == 1
    assert result["output_rows"] == 1_000_000
    assert len(result["files"]) > 1


def test_sparse_hours_scan_without_union_by_name(tmp_path, conn, parquet):
    first = _source(
        tmp_path, "raw_process", "start.parquet", "SELECT 1::INTEGER AS PID", parquet
    )
    second_hour = datetime(2026, 1, 1, 1, tzinfo=timezone.utc)
    second = (
        tmp_path
        / "raw"
        / "raw_process"
        / "dayPK=20260101"
        / "hourPK=01"
        / "stop.parquet"
    )
    parquet(second, "SELECT 0::INTEGER AS ExitCode")
    one = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "raw_process", HOUR
    )
    two = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "raw_process", second_hour
    )
    assert _read(conn, one["files"] + two["files"], '"PID", "ExitCode"') == [
        (1, None),
        (None, 0),
    ]
    assert Path(first).exists()
    assert Path(second).exists()


def _fixture_value(family, name, dtype):
    special = {
        ("raw_process", "CommandLine"): 'cmd.exe /c exact "quoted"',
        ("raw_powershell", "ScriptBlockText"): "$x = 'verbatim'; # keep",
        ("raw_genericmessage", "Payload"): '{"k": [1, true, null]}',
        ("raw_smoke_test", "manifest_json"): '{"script":"a\\nb","n":1}',
    }
    if (family, name) in special:
        return special[(family, name)]
    return {
        "VARCHAR": "literal-value",
        "INTEGER": "2147483647",
        "BIGINT": "9223372036854775807",
        "UINTEGER": "4294967295",
        "BOOLEAN": "TRUE",
        "FLOAT": "1.25",
        "TIMESTAMP": "TIMESTAMP '2000-01-01 00:00:00.123456'",
        "TIMESTAMPTZ": "TIMESTAMPTZ '2000-01-01 00:00:00.123456+00'",
    }[dtype]


def _sql_literal(value):
    return "'" + value.replace("'", "''") + "'"


def _expected_sql_row(oracle, values):
    expressions = []
    for (name, dtype, _nullable), value in zip(oracle, values, strict=True):
        output_type = "BIGINT" if dtype in {"TIMESTAMP", "TIMESTAMPTZ"} else dtype
        if value is None:
            expression = f"CAST(NULL AS {output_type})"
        elif dtype == "VARCHAR":
            expression = _sql_literal(value) + "::VARCHAR"
        elif dtype == "BOOLEAN":
            expression = "TRUE" if value else "FALSE"
        else:
            expression = str(value) + f"::{output_type}"
        expressions.append(f'{expression} AS "{name}"')
    return "SELECT " + ", ".join(expressions)


def _physical_schema(conn, path):
    rows = conn.execute("SELECT * FROM parquet_schema(?)", [str(path)]).fetchall()
    root_count = rows[0][5]
    return rows[1 : root_count + 1]


def test_every_catalog_family_populated_projection_against_independent_oracle(
    tmp_path, conn, parquet
):
    for family in sorted(FAMILIES):
        oracle = expected_schema(family)
        payload = [c for c in oracle if c[0] not in {"dayPK", "hourPK", "protoPK"}]
        # Exercise one field of every type on each route, plus exact text fields
        # whose producer payloads must never be parsed or normalized.
        chosen = {}
        for name, dtype, _nullable in payload:
            chosen.setdefault(dtype, name)
        for name, _dtype, _nullable in payload:
            if name in {"CommandLine", "ScriptBlockText", "Payload", "manifest_json"}:
                chosen["VARCHAR:" + name] = name
        expressions, supplied = [], {}
        for dtype_key, name in chosen.items():
            dtype = dtype_key.split(":", 1)[0] if ":" in dtype_key else dtype_key
            value = _fixture_value(family, name, dtype)
            literal = _sql_literal(value) if dtype == "VARCHAR" else value
            expressions.append(f'{literal}::{dtype} AS "{name}"')
            if dtype == "VARCHAR":
                supplied[name] = value
            elif dtype in {"TIMESTAMP", "TIMESTAMPTZ"}:
                supplied[name] = 946684800123456
            else:
                supplied[name] = conn.execute(f"SELECT {literal}::{dtype}").fetchone()[
                    0
                ]
        relative_name = (
            "protoPK=tcp/catalog.parquet"
            if family == "raw_process_conn_incr"
            else "catalog.parquet"
        )
        _source(
            tmp_path, family, relative_name, "SELECT " + ", ".join(expressions), parquet
        )
        nullable_name, nullable_type, _ = next(
            field for field in payload if field[0] not in supplied
        )
        explicit_null_path = (
            "protoPK=tcp/explicit-null.parquet"
            if family == "raw_process_conn_incr"
            else "explicit-null.parquet"
        )
        _source(
            tmp_path,
            family,
            explicit_null_path,
            f'SELECT CAST(NULL AS {nullable_type}) AS "{nullable_name}"',
            parquet,
        )
        result = compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", family, HOUR
        )
        assert result["status"] == "merged", family
        assert (
            tuple((c["name"], c["type"], True) for c in result["schema"]) == oracle
        ), family
        expected_row = tuple(
            supplied.get(
                name,
                "20260101"
                if name == "dayPK"
                else "00"
                if name == "hourPK"
                else "tcp"
                if name == "protoPK"
                else None,
            )
            for name, _dtype, _nullable in oracle
        )
        select_list = ", ".join(
            f'epoch_us("{name}") AS "{name}"'
            if dtype in {"TIMESTAMP", "TIMESTAMPTZ"}
            else f'"{name}"'
            for name, dtype, _nullable in oracle
        )
        null_row = tuple(
            "20260101"
            if name == "dayPK"
            else "00"
            if name == "hourPK"
            else "tcp"
            if name == "protoPK"
            else None
            for name, _dtype, _nullable in oracle
        )
        actual_rows = _read(conn, result["files"], select_list)
        assert Counter(actual_rows) == Counter([expected_row, null_row]), family
        actual_relation = (
            f"SELECT {select_list} FROM read_parquet(?, hive_partitioning=false)"
        )
        expected_relation = (
            "("
            + _expected_sql_row(oracle, expected_row)
            + ") UNION ALL ("
            + _expected_sql_row(oracle, null_row)
            + ")"
        )
        symmetric_difference = conn.execute(
            f"SELECT count(*) FROM (({actual_relation} EXCEPT ALL ({expected_relation})) "
            f"UNION ALL (({expected_relation}) EXCEPT ALL ({actual_relation})))",
            [result["files"], result["files"]],
        ).fetchone()[0]
        assert symmetric_difference == 0, family
        physical = _physical_schema(conn, result["files"][0])
        assert len(physical) == len(oracle), family
        assert all(row[4] == "OPTIONAL" for row in physical), family
        for field, row in zip(oracle, physical, strict=True):
            name, dtype, _ = field
            expected_physical = {
                "VARCHAR": ("BYTE_ARRAY", "UTF8"),
                "INTEGER": ("INT32", "INT_32"),
                "BIGINT": ("INT64", "INT_64"),
                "UINTEGER": ("INT32", "UINT_32"),
                "BOOLEAN": ("BOOLEAN", None),
                "FLOAT": ("FLOAT", None),
            }.get(dtype)
            if expected_physical is not None:
                assert (row[2], row[6]) == expected_physical, (family, name, row)
            elif dtype in {"TIMESTAMP", "TIMESTAMPTZ"}:
                logical = row[10] or ""
                adjust = (
                    "isAdjustedToUTC=1"
                    if dtype == "TIMESTAMPTZ"
                    else "isAdjustedToUTC=0"
                )
                assert row[2] == "INT64" and row[6] == "TIMESTAMP_MICROS", (
                    family,
                    name,
                )
                assert adjust in logical and "MICROS=MicroSeconds()" in logical, (
                    family,
                    name,
                    logical,
                )


@pytest.mark.parametrize("mutation", ["added", "removed", "modified"])
def test_source_inventory_change_during_planning_is_rejected(
    tmp_path, conn, parquet, monkeypatch, mutation
):
    original = Path(
        _source(tmp_path, "pidstat", "a.parquet", "SELECT 1::INTEGER AS pid", parquet)
    )
    source_hour = original.parent
    real_footer = __import__(
        "raw_sensor_compact.local_compaction", fromlist=["_footer_columns"]
    )._footer_columns
    mutated = False

    def mutate_after_footer(connection, path):
        nonlocal mutated
        result = real_footer(connection, path)
        if not mutated:
            mutated = True
            if mutation == "added":
                parquet(source_hour / "late.parquet", "SELECT 2::INTEGER AS pid")
            elif mutation == "removed":
                original.unlink()
            else:
                original.write_bytes(b"changed-size-and-identity")
        return result

    monkeypatch.setattr(
        "raw_sensor_compact.local_compaction._footer_columns", mutate_after_footer
    )
    with pytest.raises(CompactionError, match="inventory changed during planning"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )
    assert not (tmp_path / "compact").exists()


def test_new_arrival_after_prewrite_count_is_rejected_before_write(
    tmp_path, conn, parquet, monkeypatch
):
    source = Path(
        _source(tmp_path, "pidstat", "a.parquet", "SELECT 1::INTEGER AS pid", parquet)
    )
    source_hour = source.parent
    real_execute = conn.execute
    added = False
    real_grouped_query = __import__(
        "raw_sensor_compact.local_compaction", fromlist=["_grouped_projection_query"]
    )._grouped_projection_query

    def inject_after_planned_count(family, groups, *, day, hour):
        nonlocal added
        query, parameters = real_grouped_query(family, groups, day=day, hour=hour)
        real_execute(f"SELECT count(*) FROM ({query})", parameters)
        if not added:
            added = True
            parquet(source_hour / "late.parquet", "SELECT 2::INTEGER AS pid")
        return query, parameters

    monkeypatch.setattr(
        "raw_sensor_compact.local_compaction._grouped_projection_query",
        inject_after_planned_count,
    )
    with pytest.raises(CompactionError, match="inventory changed before writing"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )
    assert added
    assert not (tmp_path / "compact").exists()


@pytest.mark.parametrize("mutation", ["added", "removed", "modified"])
def test_source_inventory_change_after_write_fails_and_keeps_partial_output(
    tmp_path, conn, parquet, monkeypatch, mutation
):
    original = Path(
        _source(tmp_path, "pidstat", "a.parquet", "SELECT 1::INTEGER AS pid", parquet)
    )
    source_hour = original.parent
    real_footer = __import__(
        "raw_sensor_compact.local_compaction", fromlist=["_footer_columns"]
    )._footer_columns
    output_seen = False

    def mutate_during_output_readback(connection, path):
        nonlocal output_seen
        if Path(path).is_relative_to(tmp_path / "compact") and not output_seen:
            output_seen = True
            if mutation == "added":
                parquet(source_hour / "late.parquet", "SELECT 2::INTEGER AS pid")
            elif mutation == "removed":
                original.unlink()
            else:
                original.write_bytes(b"changed-size-and-identity")
        return real_footer(connection, path)

    monkeypatch.setattr(
        "raw_sensor_compact.local_compaction._footer_columns",
        mutate_during_output_readback,
    )
    with pytest.raises(CompactionError, match="inventory changed during compaction"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )
    assert output_seen
    assert list(
        (tmp_path / "compact" / "pidstat" / "dayPK=20260101" / "hourPK=00").glob(
            "*.parquet"
        )
    )


def test_grouped_query_branch_count_follows_signatures_not_file_count(
    tmp_path, conn, parquet
):
    root = tmp_path / "raw" / "raw_process" / "dayPK=20260101" / "hourPK=00"
    homogeneous = []
    for index in range(100):
        homogeneous.append(
            Path(parquet(root / f"same-{index:03}.parquet", "SELECT 1::INTEGER AS PID"))
        )
    distinct = Path(parquet(root / "other.parquet", "SELECT 2::INTEGER AS ExitCode"))
    groups = {
        (None, (("PID", "INTEGER"),)): homogeneous,
        (None, (("ExitCode", "INTEGER"),)): [distinct],
    }
    query, params = _grouped_projection_query(
        "raw_process", groups, day="20260101", hour="00"
    )
    assert query.count("FROM read_parquet(") == 2
    assert len(params) == 2
    assert len(params[0]) + len(params[1]) == 101
    assert "union_by_name" not in query
    result = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "raw_process", HOUR
    )
    assert result["status"] == "merged"
    assert result["source_files"] == 101
    assert result["source_schema_groups"] == 2
    assert result["output_rows"] == 101
    actual = Counter(_read(conn, result["files"], '"PID", "ExitCode"'))
    expected = Counter({(1, None): 100, (None, 2): 1})
    assert actual == expected


@pytest.mark.parametrize(
    ("family", "query"),
    [
        ("pidstat", "SELECT {'x': 1} AS nested"),
        ("pidstat", "SELECT [1, 2] AS nested"),
    ],
)
def test_nested_struct_and_list_inputs_fail_before_destination(
    tmp_path, conn, parquet, family, query
):
    _source(tmp_path, family, "nested.parquet", query, parquet)
    with pytest.raises(CompactionError, match="Nested Parquet input fields"):
        compact_local_hour(conn, tmp_path / "raw", tmp_path / "compact", family, HOUR)
    assert not (tmp_path / "compact").exists()


@pytest.mark.parametrize(
    ("name", "dtype"), [("dayPK", "INTEGER"), ("hourPK", "VARCHAR")]
)
def test_physical_partition_requires_varchar_and_canonical_text(
    tmp_path, conn, parquet, name, dtype
):
    value = "0" if name == "hourPK" else "20260101"
    _source(
        tmp_path,
        "pidstat",
        "partition.parquet",
        f"SELECT '{value}'::{dtype} AS \"{name}\", 1::INTEGER AS pid",
        parquet,
    )
    with pytest.raises(CompactionError, match="Physical partition"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )
    assert not (tmp_path / "compact").exists()


def test_physical_partition_noncanonical_zero_padded_hour_is_rejected(
    tmp_path, conn, parquet
):
    _source(
        tmp_path,
        "pidstat",
        "partition.parquet",
        "SELECT '0'::VARCHAR AS hourPK, 1::INTEGER AS pid",
        parquet,
    )
    with pytest.raises(CompactionError, match="canonical input path value"):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )
    assert not (tmp_path / "compact").exists()


def test_range_has_no_unrelated_31_day_cap_and_prevalidates_all_families(
    tmp_path, conn
):
    results = compact_local_range(
        conn,
        tmp_path / "raw",
        tmp_path / "compact",
        ["pidstat"],
        HOUR,
        HOUR + timedelta(days=32),
    )
    assert len(results) == 32 * 24
    with pytest.raises(CompactionError, match="Unsupported event family"):
        compact_local_range(
            conn,
            tmp_path / "raw",
            tmp_path / "bad-compact",
            ["pidstat", "not-a-family"],
            HOUR,
            HOUR + timedelta(hours=1),
        )
    assert not (tmp_path / "bad-compact").exists()


def _footer_columns_for_test(conn, path):
    rows = conn.execute(
        "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [path]
    ).fetchall()
    aliases = {
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
        "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
    }
    return [(name, aliases.get(dtype, dtype)) for name, dtype, *_ in rows]


def test_zero_row_known_input_emits_empty_typed_shard(tmp_path, conn, parquet):
    _source(
        tmp_path,
        "raw_process",
        "empty.parquet",
        "SELECT 1::INTEGER AS PID WHERE FALSE",
        parquet,
    )
    result = compact_local_hour(
        conn, tmp_path / "raw", tmp_path / "compact", "raw_process", HOUR
    )
    assert result["status"] == "merged"
    assert result["source_rows"] == result["output_rows"] == 0
    assert len(result["files"]) == 1
    assert _footer_columns_for_test(conn, result["files"][0]) == [
        (column.name, column.type) for column in FAMILIES["raw_process"].columns
    ]


def test_failed_validation_leaves_partial_output_for_manual_cleanup(
    tmp_path, conn, parquet, monkeypatch
):
    _source(tmp_path, "pidstat", "a.parquet", "SELECT 1::INTEGER AS pid", parquet)
    original = __import__(
        "raw_sensor_compact.local_compaction", fromlist=["_footer_columns"]
    )._footer_columns
    calls = 0

    def fail_output_footer(connection, path):
        nonlocal calls
        calls += 1
        if calls > 1:
            raise CompactionError("injected output readback failure")
        return original(connection, path)

    monkeypatch.setattr(
        "raw_sensor_compact.local_compaction._footer_columns", fail_output_footer
    )
    with pytest.raises(CompactionError):
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )
    output_hour = tmp_path / "compact" / "pidstat" / "dayPK=20260101" / "hourPK=00"
    assert list(output_hour.glob("*.parquet"))
    assert (
        compact_local_hour(
            conn, tmp_path / "raw", tmp_path / "compact", "pidstat", HOUR
        )["status"]
        == "skipped_existing"
    )
