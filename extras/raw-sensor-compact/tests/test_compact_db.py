from pathlib import Path

import duckdb
import pytest

from raw_sensor_compact.compact_db import build_catalog, main, secret_sql


def parquet(root, hour, value):
    folder = root / "raw_process" / "dayPK=20261210" / f"hourPK={hour}"
    folder.mkdir(parents=True)
    with duckdb.connect() as con:
        con.execute(
            "COPY (SELECT ?::INTEGER AS PID, '20261210' AS dayPK, "
            "?::VARCHAR AS hourPK) TO ? (FORMAT PARQUET)",
            [value, hour, str(folder / "part.parquet")],
        )


def test_view_only_catalog_preserves_columns_and_sees_new_hours(tmp_path):
    root = tmp_path / "compacted"
    parquet(root, "01", 1)
    output = tmp_path / "catalog.duckdb"
    result = build_catalog(output, root, families=["raw_process", "pidstat"])
    assert result["created"] == ["raw_process"]
    assert result["skipped"] == ["pidstat"]
    with duckdb.connect(str(output), read_only=True) as con:
        assert con.execute("SELECT count(*) FROM duckdb_tables() WHERE NOT internal").fetchone() == (0,)
        assert con.execute("SELECT PID, dayPK, hourPK FROM raw_process").fetchone() == (1, "20261210", "01")
        assert con.execute("SELECT count(*) FROM duckdb_secrets()").fetchone() == (0,)
    parquet(root, "02", 2)
    with duckdb.connect() as con:
        con.execute("ATTACH ? AS raw (READ_ONLY)", [str(output)])
        con.execute("USE raw")
        assert con.execute("SELECT sum(PID) FROM raw_process").fetchone() == (3,)
        plan = con.execute("EXPLAIN SELECT * FROM raw_process WHERE dayPK = '20261210' AND hourPK = '01'").fetchone()[1]
        assert "File Filters" in plan
        assert "Scanning Files: 1/2" in plan
        types = dict((row[0], row[1]) for row in con.execute("DESCRIBE raw_process").fetchall())
        assert types["dayPK"] == types["hourPK"] == "VARCHAR"
    assert not Path(str(output) + ".wal").exists()


def test_no_overwrite_and_no_empty_catalog(tmp_path):
    output = tmp_path / "catalog.duckdb"
    output.write_bytes(b"original")
    with pytest.raises(ValueError, match="already exists"):
        build_catalog(output, tmp_path)
    assert output.read_bytes() == b"original"
    with pytest.raises(ValueError, match="No compacted"):
        build_catalog(tmp_path / "empty.duckdb", tmp_path)
    assert not (tmp_path / "empty.duckdb").exists()
    assert not list(tmp_path.glob(".compact-db-*"))


def test_cli_prints_manual_publish_and_reader_steps(tmp_path, capsys):
    root = tmp_path / "compacted"
    parquet(root, "01", 1)
    assert main(["--source-root", str(root), "--output", str(tmp_path / "catalog.duckdb")]) == 0
    text = capsys.readouterr().out
    assert "Publish manually" in text
    assert "CREATE OR REPLACE SECRET" in text
    assert "AS raw (READ_ONLY); USE raw;" in text


def test_secret_profile_is_explicit_and_quoted():
    assert "CHAIN 'instance'" in secret_sql("us-east-1")
    sql = secret_sql("us-east-1", "reader's-profile")
    assert "CHAIN 'config'" in sql
    assert "PROFILE 'reader''s-profile'" in sql
