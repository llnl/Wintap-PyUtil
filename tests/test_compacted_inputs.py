"""Real DBT local contract-mode integration using synthetic fixtures only."""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "extras/raw-sensor-compact/src"))
from raw_sensor_compact.contracts import FAMILIES


def write_hour_manifest(root: Path, day: str, hour: str):
    sys.path.insert(0, str(ROOT / "extras/raw-sensor-compact/src"))
    from raw_sensor_compact.config import CompactionError
    from raw_sensor_compact.contracts import FAMILIES
    from raw_sensor_compact.manifests import build_manifest, canonical_json

    outcomes = []
    for family in sorted(FAMILIES):
        result = {
            "family": family,
            "dayPK": day,
            "hourPK": hour,
            "status": "empty",
        }
        matches = sorted(
            (root / family / f"dayPK={day}" / f"hourPK={hour}").glob("*.parquet")
        )
        if matches:
            result.update(
                {
                    "status": "merged",
                    "output_inventory": [
                        path.relative_to(root).as_posix() for path in matches
                    ],
                }
            )
        outcomes.append(result)
    try:
        body = build_manifest(
            datetime.strptime(day + hour, "%Y%m%d%H").replace(tzinfo=UTC),
            "test-invocation",
            outcomes,
            source_inventory_digest="0" * 64,
        )
    except CompactionError:
        # A deliberately injected unknown-family shard makes a valid all-family
        # manifest impossible; leave the previous manifest untouched so DBT
        # proves it cannot discover the unlisted path.
        return None
    path = root / "_manifests" / f"dayPK={day}" / f"hourPK={hour}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical_json(body))
    return path


def env_for(tmp_path: Path, mode: str, input_root: Path) -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("WINTAP_", "AWS_", "DUCKDB_"))
    }
    env.update(
        WINTAP_DATA_ROOT=str(tmp_path / "out"),
        WINTAP_DBT_DATASET=str(tmp_path / "out"),
        WINTAP_DBT_DATABASE=str(tmp_path / "out" / f"{mode}.duckdb"),
        WINTAP_DBT_INPUT_MODE=mode,
        WINTAP_DBT_RAW_SENSOR_DATASET=str(tmp_path / "dataset"),
        WINTAP_DBT_COMPACTED_ROOT=str(input_root),
        WINTAP_DBT_COMPACTED_WINDOW_VALIDATED="true",
        WINTAP_DBT_START_DAY="20260101",
        WINTAP_DBT_END_DAY="20260101",
        WINTAP_DBT_START_HOUR="00",
        WINTAP_DBT_END_HOUR="02",
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
    )
    return env


def _write(path: Path, sql: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as conn:
        conn.execute(f"COPY ({sql}) TO ? (FORMAT PARQUET)", [str(path)])


def fixtures(root: Path) -> None:
    day, hour = "20260101", "00"
    process_root = root / "raw_process" / f"dayPK={day}" / f"hourPK={hour}"
    process_root.mkdir(parents=True, exist_ok=True)
    process_sql = """SELECT 'START'::VARCHAR ActivityType, 'agent'::VARCHAR AgentId,
      'host'::VARCHAR Hostname, 'hash-parent'::VARCHAR ParentPidHash,
      'hash-child'::VARCHAR PidHash, 'worker'::VARCHAR ProcessName,
      42::INTEGER PID, 134117856000000000::BIGINT EventTime,
      'cmd'::VARCHAR CommandLine, 'C:\\worker.exe'::VARCHAR ProcessPath,
      'user'::VARCHAR UserName, 0::INTEGER ParentPid,
      0::BIGINT CPUCycleCount, 0::INTEGER CPUUtilization, 0::BIGINT CommitCharge,
      0::BIGINT CommitPeak, 0::BIGINT ReadOperationCount, 0::BIGINT WriteOperationCount,
      0::BIGINT ReadTransferKiloBytes, 0::BIGINT WriteTransferKiloBytes,
      0::INTEGER HardFaultCount, 0::INTEGER TokenElevationType, 0::BIGINT ExitCode,
      'EXEC_SUCCESS'::VARCHAR ExecutionObservationKind,
      134117856000000000::BIGINT ObservationTimeFileTimeUtc,
      100::BIGINT ObservationTimeMonotonicNanoseconds, 1767225600::BIGINT ReceiveTime,
      'refresh'::VARCHAR ObservationRunId, 'key'::VARCHAR UniqueProcessKey,
      NULL::VARCHAR FileMd5, NULL::VARCHAR FileSha2, NULL::BIGINT StartTime,
      'windows'::VARCHAR ObservationClockDomain"""
    _write(process_root / "process.parquet", process_sql)
    _write(
        process_root / "process-stop.parquet",
        process_sql.replace("'START'::VARCHAR", "'STOP'::VARCHAR")
        .replace("'EXEC_SUCCESS'::VARCHAR", "NULL::VARCHAR")
        .replace("'refresh'::VARCHAR", "NULL::VARCHAR")
        .replace("'key'::VARCHAR", "NULL::VARCHAR"),
    )
    net_root = root / "raw_process_conn_incr" / f"dayPK={day}" / f"hourPK={hour}"
    network = """SELECT 'agent'::VARCHAR AgentId, 'host'::VARCHAR Hostname,
      'hash-child'::VARCHAR PidHash, 'worker'::VARCHAR ProcessName,
      'conn-{id}'::VARCHAR ConnId, '{proto}'::VARCHAR Protocol,
      '{activity}'::VARCHAR IpEvent, 134117856000000000::BIGINT FirstSeenMs,
      134117856001000000::BIGINT LastSeenMs, '127.0.0.1'::VARCHAR SourceIpAddressString,
      '127.0.0.2'::VARCHAR DestinationIpAddressString, 2130706433::BIGINT LocalIpAddr,
      2130706434::BIGINT RemoteIpAddr, ''::VARCHAR LocalIpPrivateGateway,
      ''::VARCHAR RemoteIpPrivateGateway, 1000::INTEGER LocalPort,
      2000::INTEGER RemotePort,
      2::INTEGER EventCount, 10::INTEGER PacketSize, 5::INTEGER MinPacketSize,
      5::INTEGER MaxPacketSize, 50::BIGINT PacketSizeSquared,
      42::INTEGER PID, 'SEND'::VARCHAR ActivityType"""
    for proto, activity in (("tcp", "TcpIpSend"), ("udp", "UdpIpSend")):
        _write(
            net_root / f"protoPK={proto}" / f"network-{proto}.parquet",
            network.format(proto=proto, activity=activity, id=proto),
        )
    file_root = root / "raw_process_file" / f"dayPK={day}" / f"hourPK={hour}"
    _write(
        file_root / "file.parquet",
        "SELECT 'agent'::VARCHAR AgentId, 'host'::VARCHAR Hostname, "
        "'hash-child'::VARCHAR PidHash, 'worker'::VARCHAR ProcessName, "
        "'/tmp/a'::VARCHAR File_Path, 'f'::VARCHAR File_Hash, "
        "'Read'::VARCHAR ActivityType, 10::INTEGER BytesRequested, "
        "2::INTEGER EventCount, 134117856000000000::BIGINT FirstSeen, "
        "134117856001000000::BIGINT LastSeen, 1767225600::BIGINT EventTime, "
        "42::INTEGER PID, 'Wintap'::VARCHAR MessageType",
    )
    pid_root = root / "pidstat" / f"dayPK={day}" / f"hourPK={hour}"
    _write(
        pid_root / "pid.parquet",
        """SELECT TIMESTAMP '2026-01-01 00:01:00' time,
          1000::INTEGER uid, 42::INTEGER pid, 0::INTEGER cpu_core,
          0::INTEGER iodelay_ticks, 100::BIGINT vsz_kb, 50::BIGINT rss_kb,
          42::BIGINT pid_ns_inode, 0.0::FLOAT usr_percent,
          0.0::FLOAT system_percent, 0.0::FLOAT guest_percent,
          0.0::FLOAT wait_percent, 1.0::FLOAT cpu_percent,
          0.0::FLOAT minflt_per_sec, 0.0::FLOAT majflt_per_sec,
          0.1::FLOAT mem_percent, 0.0::FLOAT kb_read_per_sec,
          0.0::FLOAT kb_write_per_sec, 0.0::FLOAT kb_cancelled_write_per_sec,
          0.0::FLOAT context_switch_per_sec,
          0.0::FLOAT nonvoluntary_context_switch_per_sec,
          'worker'::VARCHAR command, 'host'::VARCHAR hostname,
          ''::VARCHAR cgroup_path, ''::VARCHAR container_runtime,
          ''::VARCHAR container_id""",
    )
    host_root = root / "raw_host" / f"dayPK={day}" / f"hourPK={hour}"
    _write(
        host_root / "host.parquet",
        """SELECT 'Wintap'::VARCHAR MessageType, 'host'::VARCHAR Hostname,
          'Refresh'::VARCHAR ActivityType, 'agent'::VARCHAR AgentId,
          'x64'::VARCHAR Arch, 'domain'::VARCHAR Domain,
          'workstation'::VARCHAR DomainRole, 'Windows'::VARCHAR OS,
          'synthetic'::VARCHAR OSVersion, '1.0'::VARCHAR WintapVersion,
          '1.0'::VARCHAR ETLVersion, NULL::VARCHAR Collectors,
          NULL::VARCHAR RuntimeCapabilitiesJson, 0::INTEGER PID,
          4::INTEGER ProcessorCount, 1767225600::BIGINT EventTime,
          1767225600::BIGINT ReceiveTime, 2500::BIGINT ProcessorSpeed,
          1767225600::BIGINT LastBoot, false::BOOLEAN HasBattery""",
    )
    # Registry exists only in retained raw data; compacted mode must not fall
    # back to this same-window observation when that family is absent.
    _write(
        root
        / "raw_process_registry"
        / f"dayPK={day}"
        / f"hourPK={hour}"
        / "registry.parquet",
        """SELECT 'agent'::VARCHAR AgentId, 'READ'::VARCHAR ActivityType,
          'worker'::VARCHAR ProcessName, NULL::VARCHAR Reg_Data, 1::INTEGER EventCount,
          134117856000000000::BIGINT FirstSeenMs,
          134117856001000000::BIGINT LastSeenMs, 42::INTEGER PID,
          'hash-child'::VARCHAR PidHash, 'host'::VARCHAR HostHame,
          'Software\\Example'::VARCHAR Reg_Path, 'value'::VARCHAR Reg_Value,
          'registry-id'::VARCHAR Reg_Id_Hash, 'Wintap'::VARCHAR MessageType,
          TIMESTAMP '2026-01-01 00:00:00' EventTime""",
    )


def run_dbt(env: dict[str, str], tmp_path: Path, operation: str, *args: str):
    Path(env["WINTAP_DBT_DATABASE"]).parent.mkdir(parents=True, exist_ok=True)
    tmp_path.mkdir(parents=True, exist_ok=True)
    command = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        "--log-path",
        str(tmp_path / "logs"),
        operation,
        *args,
        "--project-dir",
        str(ROOT / "wintap_dbt"),
        "--profiles-dir",
        str(ROOT / "wintap_dbt"),
        "--target-path",
        str(tmp_path / "target"),
        "--no-partial-parse",
    ]
    return subprocess.run(
        command,
        check=False,
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=240,
    )


@pytest.mark.parametrize("mode", ["raw", "compacted"])
def test_local_dbt_selected_mode_builds_with_sparse_hours_and_tcp_udp(tmp_path, mode):
    raw_root = tmp_path / "dataset" / "raw_sensor"
    fixtures(raw_root)
    compacted_root = tmp_path / "dataset" / "compacted"
    compact = subprocess.run(
        [
            str(ROOT / "extras/raw-sensor-compact/.venv/bin/raw-sensor-compact"),
            "--source-root",
            str(raw_root),
            "--destination-root",
            str(compacted_root),
            "--start",
            "2026-01-01T00:00:00Z",
            "--end",
            "2026-01-01T01:00:00Z",
            "--families",
            "raw_process",
            "raw_process_conn_incr",
            "raw_process_file",
            "pidstat",
            "raw_host",
            *sorted(
                set(FAMILIES)
                - {
                    "raw_process",
                    "raw_process_conn_incr",
                    "raw_process_file",
                    "pidstat",
                    "raw_host",
                }
            ),
            "--finalize-manifests",
            "--run-id",
            "dbt-fixture-run",
        ],
        check=False,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert compact.returncode == 0, compact.stdout + compact.stderr
    write_hour_manifest(compacted_root, "20260101", "00")
    # A raw-only later-hour row is a sentinel: it must appear only in raw mode.
    _write(
        raw_root / "pidstat/dayPK=20260101/hourPK=02/pidstat-extra.parquet",
        """SELECT TIMESTAMP '2026-01-01 02:01:00' time, 1000::INTEGER uid,
          43::INTEGER pid, 1::INTEGER cpu_core, 0::INTEGER iodelay_ticks,
          100::BIGINT vsz_kb, 50::BIGINT rss_kb, 43::BIGINT pid_ns_inode,
          0.0::FLOAT usr_percent, 0.0::FLOAT system_percent, 0.0::FLOAT guest_percent,
          0.0::FLOAT wait_percent, 1.0::FLOAT cpu_percent, 0.0::FLOAT minflt_per_sec,
          0.0::FLOAT majflt_per_sec, 0.1::FLOAT mem_percent, 0.0::FLOAT kb_read_per_sec,
          0.0::FLOAT kb_write_per_sec, 0.0::FLOAT kb_cancelled_write_per_sec,
          0.0::FLOAT context_switch_per_sec,
          0.0::FLOAT nonvoluntary_context_switch_per_sec,
          'raw-only'::VARCHAR command, 'host'::VARCHAR hostname,
          ''::VARCHAR cgroup_path,
          ''::VARCHAR container_runtime, ''::VARCHAR container_id""",
    )
    env = env_for(tmp_path, mode, compacted_root)
    checked = subprocess.run(
        [sys.executable, "scripts/check_dbt_config.py"],
        check=False,
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    assert checked.returncode == 0, checked.stderr
    operation = run_dbt(
        env, tmp_path / "preflight", "run-operation", "validate_raw_sensor_source"
    )
    assert operation.returncode == 0, operation.stdout + operation.stderr
    build_dir = tmp_path / "build"
    if mode == "compacted":
        build_dir.mkdir(parents=True, exist_ok=True)
        # Exercise the default full build under both Make command-line assignment
        # and `-e` environment precedence attempts to select raw instead.
        env["WINTAP_DBT_INPUT_MODE"] = "raw"
        env["DBT_LOG_PATH"] = str(build_dir / "logs")
        env["DBT_TARGET_PATH"] = str(build_dir / "target")
        build = subprocess.run(
            [
                "make",
                "-e",
                "dbt-build-compacted",
                "WINTAP_DBT_INPUT_MODE=raw",
                "DBT_BUILD_ARGS=--vars",
            ],
            check=False,
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=240,
        )
    else:
        build = run_dbt(
            env,
            build_dir,
            "build",
            "--select",
            "+process_summary",
            "+pidstat_process_summary",
        )
    assert build.returncode == 0, build.stdout + build.stderr
    if mode == "compacted":
        assert "ERROR=0" in build.stdout
        sql_files = list((tmp_path / "build" / "target" / "compiled").rglob("*.sql"))
        assert sql_files
        scans = [path.read_text() for path in sql_files]
        selected_reads = [text for text in scans if "parquet_scan" in text.lower()]
        assert selected_reads
        assert all("union_by_name=false" in text.lower() for text in selected_reads)
        assert all("hive_partitioning=false" in text.lower() for text in selected_reads)
        assert all(str(raw_root) not in text for text in selected_reads)
    with duckdb.connect(env["WINTAP_DBT_DATABASE"], read_only=True) as conn:
        assert conn.execute("select count(*) from stg_raw_process").fetchone() == (2,)
        assert conn.execute(
            "select upper(ActivityType), count(*) from stg_raw_process "
            "group by 1 order by 1"
        ).fetchall() == [("START", 1), ("STOP", 1)]
        assert conn.execute(
            "select count(*) from stg_raw_process "
            "where upper(ActivityType) = 'STOP' and ExecutionObservationKind is null "
            "and StartTime is null"
        ).fetchone() == (1,)
        assert conn.execute("select count(*) from process").fetchone() == (1,)
        if mode == "compacted":
            assert conn.execute("select count(*) from process_path").fetchone() == (1,)
        assert conn.execute(
            "select num_process_start, num_process_stop, process_term is not null "
            "from process"
        ).fetchone() == (1, 1, True)
        assert conn.execute(
            "select count(*) from stg_raw_process_conn_incr"
        ).fetchone() == (2,)
        assert conn.execute(
            "select lower(protoPK), count(*) from stg_raw_process_conn_incr "
            "group by 1 order by 1"
        ).fetchall() == [("tcp", 1), ("udp", 1)]
        assert conn.execute(
            "select typeof(dayPK), typeof(hourPK) "
            "from stg_raw_process_conn_incr limit 1"
        ).fetchone() == (
            ("VARCHAR", "VARCHAR") if mode == "compacted" else ("BIGINT", "VARCHAR")
        )
        assert conn.execute("select count(*) from stg_raw_process_file").fetchone() == (
            1,
        )
        assert conn.execute("select count(*) from process_net_summary").fetchone() == (
            1,
        )
        assert conn.execute(
            "select num_raw_rows, net_total_events, net_total_size, "
            "tcp_send_size, udp_send_size from process_net_summary"
        ).fetchone() == (2, 4, 20, 10, 10)
        assert conn.execute("select count(*) from process_file_summary").fetchone() == (
            1,
        )
        assert conn.execute(
            "select Read_Bytes, Read_Events, num_raw_rows from process_file_summary"
        ).fetchone() == (10, 2, 1)
        assert conn.execute("select count(*) from process_summary").fetchone() == (1,)
        assert conn.execute(
            "select count(*) from process_registry_summary"
        ).fetchone() == (1,)
        assert conn.execute(
            "select count(*) from pidstat_process_summary"
        ).fetchone() == (2 if mode == "raw" else 1,)
        assert conn.execute("select count(*) from pidstat_metrics").fetchone() == (
            2 if mode == "raw" else 1,
        )
        if mode == "compacted":
            assert conn.execute("select count(*) from host").fetchone() == (1,)
            for empty_model in (
                "stg_raw_macip",
                "stg_raw_imageload",
                "stg_raw_selinuxavc",
                "stg_raw_selinuxinteraction",
                "stg_raw_selinuxtransition",
            ):
                assert conn.execute(
                    f"select count(*) from {empty_model}"
                ).fetchone() == (0,)
        pidstat_filename = conn.execute(
            "select filename from stg_pidstat_metrics limit 1"
        ).fetchone()[0]
        expected_input_root = compacted_root if mode == "compacted" else raw_root
        assert str(expected_input_root) in pidstat_filename
    if mode == "compacted":
        assert conn_raw_read_count(env, raw_root) == 2


def test_compacted_contract_mismatch_and_absent_window(tmp_path):
    raw_root = tmp_path / "raw"
    fixtures(raw_root)
    root = tmp_path / "compacted"
    result = subprocess.run(
        [
            str(ROOT / "extras/raw-sensor-compact/.venv/bin/raw-sensor-compact"),
            "--source-root",
            str(raw_root),
            "--destination-root",
            str(root),
            "--start",
            "2026-01-01T00:00:00Z",
            "--end",
            "2026-01-01T01:00:00Z",
            "--families",
            "raw_process",
            "raw_process_conn_incr",
            "raw_process_file",
            "pidstat",
            *sorted(
                set(FAMILIES)
                - {
                    "raw_process",
                    "raw_process_conn_incr",
                    "raw_process_file",
                    "pidstat",
                }
            ),
            "--finalize-manifests",
            "--run-id",
            "mismatch-fixture-run",
        ],
        check=False,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    env = env_for(tmp_path, "compacted", root)
    first = root / "raw_process/dayPK=20260101/hourPK=00/data_0.parquet"
    with duckdb.connect() as conn:
        conn.execute("COPY (SELECT 1 AS pid) TO ? (FORMAT PARQUET)", [str(first)])
    mismatch = run_dbt(
        env, tmp_path / "mismatch", "build", "--select", "stg_raw_process"
    )
    assert mismatch.returncode != 0
    mismatch_log = (tmp_path / "mismatch" / "logs" / "dbt.log").read_text()
    assert "does not match the fixed v1 contract metadata" in (
        mismatch.stdout + mismatch.stderr + mismatch_log
    )

    empty = env_for(tmp_path / "empty", "compacted", tmp_path / "empty" / "compacted")
    empty["WINTAP_DBT_START_HOUR"] = "01"
    empty["WINTAP_DBT_END_HOUR"] = "01"
    empty_root = Path(empty["WINTAP_DBT_COMPACTED_ROOT"])
    empty_root.mkdir(parents=True)
    write_hour_manifest(empty_root, "20260101", "01")
    # A corrupt object outside the selected hour must not be used for schema
    # inference or footer validation when the asserted selected window is empty.
    outside = (
        empty_root / "raw_process" / "dayPK=20260101" / "hourPK=00" / "bad.parquet"
    )
    outside.parent.mkdir(parents=True)
    outside.write_bytes(b"not parquet and intentionally outside selected window")
    operation = run_dbt(
        empty,
        tmp_path / "empty-preflight",
        "run-operation",
        "validate_raw_sensor_source",
    )
    assert operation.returncode == 0, operation.stdout + operation.stderr
    empty_build = run_dbt(
        empty,
        tmp_path / "empty-outside-corrupt-build",
        "build",
        "--select",
        "stg_raw_process",
    )
    assert empty_build.returncode == 0, empty_build.stdout + empty_build.stderr

    missing_assertion = empty | {"WINTAP_DBT_COMPACTED_WINDOW_VALIDATED": ""}
    blocked = run_dbt(
        missing_assertion,
        tmp_path / "empty-unasserted",
        "run-operation",
        "validate_raw_sensor_source",
    )
    assert blocked.returncode != 0
    assert "WINTAP_DBT_COMPACTED_WINDOW_VALIDATED" in (
        blocked.stdout
        + blocked.stderr
        + (tmp_path / "empty-unasserted" / "logs" / "dbt.log").read_text()
    )


def test_asserted_empty_compacted_window_builds_selected_models(tmp_path):
    raw_root = tmp_path / "dataset" / "raw_sensor"
    fixtures(raw_root)
    compacted_root = tmp_path / "dataset" / "compacted"
    compacted_root.mkdir(parents=True)
    write_hour_manifest(compacted_root, "20260101", "01")
    env = env_for(tmp_path, "compacted", compacted_root)
    env["WINTAP_DBT_START_HOUR"] = "01"
    env["WINTAP_DBT_END_HOUR"] = "01"
    blocked = env | {"WINTAP_DBT_COMPACTED_WINDOW_VALIDATED": "false"}
    preflight = run_dbt(
        blocked,
        tmp_path / "unasserted-empty-window",
        "run-operation",
        "validate_raw_sensor_source",
    )
    assert preflight.returncode != 0
    assert "WINTAP_DBT_COMPACTED_WINDOW_VALIDATED" in (
        preflight.stdout
        + preflight.stderr
        + (tmp_path / "unasserted-empty-window" / "logs" / "dbt.log").read_text()
    )
    build = run_dbt(
        env,
        tmp_path / "absent-hour-build",
        "build",
        "--select",
        "stg_raw_process",
        "process",
        "stg_raw_process_conn_incr",
        "process_conn_incr",
        "stg_raw_process_file",
        "process_file",
        "stg_pidstat_metrics",
        "pidstat_metrics",
    )
    assert build.returncode == 0, build.stdout + build.stderr
    with duckdb.connect(env["WINTAP_DBT_DATABASE"], read_only=True) as conn:
        for relation in (
            "stg_raw_process",
            "process",
            "stg_raw_process_conn_incr",
            "process_conn_incr",
            "stg_raw_process_file",
            "process_file",
            "stg_pidstat_metrics",
            "pidstat_metrics",
        ):
            assert conn.execute(f"select count(*) from {relation}").fetchone() == (0,)


def test_compacted_zero_row_shard_build_and_malformed_selected_rejection(tmp_path):
    import sys

    sys.path.insert(0, str(ROOT / "extras/raw-sensor-compact/src"))
    from raw_sensor_compact.contracts import CONTRACT_DIGEST, CONTRACT_ID, FAMILIES

    root = tmp_path / "compacted"
    env = env_for(tmp_path, "compacted", root)
    env["WINTAP_DBT_START_HOUR"] = "01"
    env["WINTAP_DBT_END_HOUR"] = "01"
    fields = FAMILIES["raw_process"].columns
    columns = ", ".join(
        f'CAST(NULL AS {field.type}) AS "{field.name}"' for field in fields
    )
    shard = root / "raw_process/dayPK=20260101/hourPK=01/empty.parquet"
    shard.parent.mkdir(parents=True)
    with duckdb.connect() as conn:
        conn.execute(
            f"COPY (SELECT {columns} WHERE false) TO ? (FORMAT PARQUET, KV_METADATA "
            "{'contract_id': '"
            + CONTRACT_ID
            + "', 'contract_digest': '"
            + CONTRACT_DIGEST
            + "'})",
            [str(shard)],
        )
    write_hour_manifest(root, "20260101", "01")
    build = run_dbt(
        env,
        tmp_path / "zero-row-build",
        "build",
        "--select",
        "stg_raw_process",
        "process",
    )
    assert build.returncode == 0, build.stdout + build.stderr
    with duckdb.connect(env["WINTAP_DBT_DATABASE"], read_only=True) as conn:
        assert conn.execute("select count(*) from stg_raw_process").fetchone() == (0,)
        assert conn.execute("select count(*) from process").fetchone() == (0,)

    mixed = shard.with_name("mixed-metadata.parquet")
    with duckdb.connect() as conn:
        conn.execute(
            "COPY (SELECT * FROM read_parquet(?)) TO ? (FORMAT PARQUET, KV_METADATA "
            "{'contract_id': 'raw_sensor_compaction_v1', "
            "'contract_digest': 'wrong-digest'})",
            [str(shard), str(mixed)],
        )
    write_hour_manifest(root, "20260101", "01")
    mismatch = run_dbt(
        env, tmp_path / "mixed-metadata-build", "build", "--select", "stg_raw_process"
    )
    assert mismatch.returncode != 0
    assert "does not match the fixed v1 contract metadata" in (
        mismatch.stdout
        + mismatch.stderr
        + (tmp_path / "mixed-metadata-build" / "logs" / "dbt.log").read_text()
    )
    mixed.unlink()

    wrong_schema = shard.with_name("wrong-schema.parquet")
    with duckdb.connect() as conn:
        conn.execute(
            "COPY (SELECT 1::INTEGER AS unexpected) TO ? (FORMAT PARQUET, KV_METADATA "
            "{'contract_id': '"
            + CONTRACT_ID
            + "', 'contract_digest': '"
            + CONTRACT_DIGEST
            + "'})",
            [str(wrong_schema)],
        )
    write_hour_manifest(root, "20260101", "01")
    schema_mismatch = run_dbt(
        env,
        tmp_path / "schema-mismatch-build",
        "build",
        "--select",
        "stg_raw_process",
    )
    assert schema_mismatch.returncode != 0
    assert "schema differs from fixed v1 catalog" in (
        schema_mismatch.stdout
        + schema_mismatch.stderr
        + (tmp_path / "schema-mismatch-build" / "logs" / "dbt.log").read_text()
    )
    wrong_schema.unlink()

    write_hour_manifest(root, "20260101", "01")

    shard.write_bytes(b"broken parquet in the selected compacted hour")
    malformed = run_dbt(
        env, tmp_path / "malformed-selected", "build", "--select", "stg_raw_process"
    )
    assert malformed.returncode != 0
    log = (tmp_path / "malformed-selected" / "logs" / "dbt.log").read_text()
    assert "parquet" in (malformed.stdout + malformed.stderr + log).lower()


def test_compacted_manifest_required_and_tail_resolution(tmp_path):
    root = tmp_path / "compacted"
    root.mkdir()
    write_hour_manifest(root, "20260101", "00")
    env = env_for(tmp_path, "compacted", root)
    env["WINTAP_DBT_END_HOUR"] = "01"
    operation = run_dbt(
        env,
        tmp_path / "manifest-preflight",
        "run-operation",
        "validate_raw_sensor_source",
    )
    assert operation.returncode == 0, operation.stdout + operation.stderr
    output = operation.stdout + operation.stderr
    assert "effective=20260101/00..20260101/00" in output
    assert "status=truncated_tail" in output

    truncated_build = run_dbt(
        env,
        tmp_path / "manifest-tail-build",
        "build",
        "--select",
        "stg_raw_process",
    )
    assert truncated_build.returncode == 0, (
        truncated_build.stdout + truncated_build.stderr
    )

    write_hour_manifest(root, "20260101", "02")
    env["WINTAP_DBT_END_HOUR"] = "02"
    interior = run_dbt(
        env,
        tmp_path / "manifest-interior-gap",
        "run-operation",
        "validate_raw_sensor_source",
    )
    assert interior.returncode != 0
    assert "Interior manifest gap at 20260101/01" in (interior.stdout + interior.stderr)


def conn_raw_read_count(env, raw_root: Path) -> int:
    # The compacted DBT build may not touch this root; retained raw input remains
    # present and readable, while input SQL is checked independently below.
    with duckdb.connect() as conn:
        return conn.execute(
            "SELECT count(*) FROM read_parquet(?, hive_partitioning=true)",
            [str(raw_root / "raw_process/**/*.parquet")],
        ).fetchone()[0]


@pytest.mark.parametrize(
    ("make_args", "mode_env"),
    [
        (["-n"], {"WINTAP_DBT_INPUT_MODE": "raw"}),
        (["-e", "-n"], {"WINTAP_DBT_INPUT_MODE": "raw"}),
        (["-n", "WINTAP_DBT_INPUT_MODE=raw"], {}),
        (["-e", "-n", "WINTAP_DBT_INPUT_MODE=raw"], {"WINTAP_DBT_INPUT_MODE": "raw"}),
    ],
)
def test_make_compacted_targets_override_all_make_input_assignments(
    tmp_path, make_args, mode_env
):
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("WINTAP_", "AWS_", "DUCKDB_"))
    }
    env.update(
        WINTAP_DATA_ROOT=str(tmp_path),
        WINTAP_DBT_START_DAY="20260101",
        WINTAP_DBT_END_DAY="20260101",
        WINTAP_DBT_COMPACTED_WINDOW_VALIDATED="true",
        **mode_env,
    )
    result = subprocess.run(
        ["make", *make_args, "dbt-build-compacted"],
        check=False,
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    commands = result.stdout + result.stderr
    assert "WINTAP_DBT_INPUT_MODE=compacted" in commands
    assert "dbt build --project-dir wintap_dbt --profiles-dir wintap_dbt" in commands
    assert "--vars" not in commands


def test_offline_config_rejects_invalid_mode_and_overlapping_roots(tmp_path):
    raw_root = tmp_path / "dataset" / "raw_sensor"
    fixtures(raw_root)
    compacted_root = tmp_path / "dataset" / "compacted"
    env = env_for(tmp_path, "raw", compacted_root)
    command = [sys.executable, "scripts/check_dbt_config.py"]

    invalid_mode = env | {"WINTAP_DBT_INPUT_MODE": "both"}
    result = subprocess.run(
        command, check=False, cwd=ROOT, env=invalid_mode, capture_output=True, text=True
    )
    assert result.returncode != 0
    assert "must be raw or compacted" in result.stderr

    unasserted = env | {
        "WINTAP_DBT_INPUT_MODE": "compacted",
        "WINTAP_DBT_COMPACTED_WINDOW_VALIDATED": "",
    }
    result = subprocess.run(
        command, check=False, cwd=ROOT, env=unasserted, capture_output=True, text=True
    )
    assert result.returncode != 0
    assert "COMPACTED_WINDOW_VALIDATED=true" in result.stderr

    for root in (raw_root, raw_root / "nested", raw_root.parent):
        overlapping = env | {
            "WINTAP_DBT_INPUT_MODE": "compacted",
            "WINTAP_DBT_COMPACTED_ROOT": str(root),
        }
        result = subprocess.run(
            command,
            check=False,
            cwd=ROOT,
            env=overlapping,
            capture_output=True,
            text=True,
        )
        assert result.returncode != 0
        assert "separate from the raw_sensor root" in result.stderr


def test_local_cli_rejects_invalid_range_without_output(tmp_path):
    source = tmp_path / "raw"
    source.mkdir()
    destination = tmp_path / "compact"
    result = subprocess.run(
        [
            str(ROOT / "extras/raw-sensor-compact/.venv/bin/raw-sensor-compact"),
            "--source-root",
            str(source),
            "--destination-root",
            str(destination),
            "--start",
            "2026-01-01T00:30:00Z",
            "--end",
            "2026-01-01T01:00:00Z",
            "--families",
            "raw_process",
        ],
        check=False,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert result.returncode == 2
    assert "Hours must use YYYY-MM-DDTHH:00:00Z" in result.stderr
    assert not destination.exists()


def test_generated_dbt_catalog_matches_writer_contract():
    result = subprocess.run(
        [
            "uv",
            "run",
            "--project",
            str(ROOT / "extras/raw-sensor-compact"),
            "--locked",
            "python",
            "scripts/generate_dbt_compaction_catalog.py",
            "--check",
        ],
        check=False,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr
