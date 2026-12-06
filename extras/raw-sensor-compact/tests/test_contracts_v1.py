from catalog_oracle_v1 import PAYLOAD, expected_schema

from raw_sensor_compact.config import CompactionError
from raw_sensor_compact.contracts import (
    CONTRACT_DIGEST,
    FAMILIES,
    PARTITIONS,
    catalog_summary,
    projection_sql,
)


def test_catalog_has_all_26_routes_explicit_ordered_nullable_arrays():
    summary = catalog_summary()
    assert len(FAMILIES) == 26
    assert summary["contract_id"] == "raw-sensor-compaction-v1"
    assert summary["digest"] == CONTRACT_DIGEST
    assert len(CONTRACT_DIGEST) == 64
    for name, contract in FAMILIES.items():
        actual = tuple((c.name, c.type, c.nullable) for c in contract.columns)
        expected = expected_schema(name)
        assert actual == expected
        assert [name for name, _, _ in expected[-len(PARTITIONS[name]) :]] == list(
            PARTITIONS[name]
        )
        assert len({column[0].casefold() for column in expected}) == len(expected)


def test_exact_special_schema_exceptions():
    process = FAMILIES["raw_process"]
    network = FAMILIES["raw_process_conn_incr"]
    smoke = FAMILIES["raw_smoke_test"]
    pidstat = FAMILIES["pidstat"]

    def by_name(contract):
        return {column.name: column.type for column in contract.columns}

    assert by_name(process)["StartTime"] == "BIGINT"
    assert by_name(network)["protoPK"] == "VARCHAR"
    assert by_name(pidstat)["time"] == "TIMESTAMP"
    assert by_name(smoke)["started_at_utc"] == "TIMESTAMPTZ"
    assert by_name(FAMILIES["raw_process_registry"])["EventTime"] == "TIMESTAMP"
    assert by_name(FAMILIES["raw_apicall"])["DesiredAccess"] == "UINTEGER"


def test_projection_typed_null_and_strict_input_validation():
    sql = projection_sql(
        "raw_process",
        [("PID", "INTEGER"), ("ActivityType", "VARCHAR")],
        day="20260101",
        hour="00",
    )
    assert 'CAST(NULL AS BIGINT) AS "StartTime"' in sql
    assert '"dayPK"' in sql and '"hourPK"' in sql
    for columns in (
        [("PID", "VARCHAR")],  # wrong-typed NULL is rejected by footer type too
        [("PID", "INTEGER"), ("pid", "INTEGER")],
        [("Unknown", "VARCHAR")],
        [("PID", "UBIGINT")],
    ):
        try:
            projection_sql("raw_process", columns, day="20260101", hour="00")
        except CompactionError:
            pass
        else:
            raise AssertionError(f"Expected strict rejection for {columns!r}")


def test_network_projection_requires_protocol_partition():
    try:
        projection_sql("raw_process_conn_incr", [], day="20260101", hour="00")
    except CompactionError as error:
        assert "protocol" in str(error)
    else:
        raise AssertionError("Missing protocol partition was accepted")


def test_expanded_catalog_matches_independently_transcribed_family_counts():
    # Exact field/type/order/nullability comparison above is the oracle. Counts
    # are retained as a quick diagnostic, generated only from independent fixture.
    assert {name: len(expected_schema(name)) for name in PAYLOAD} == {
        name: len(FAMILIES[name].columns) for name in PAYLOAD
    }
