"""Bounded, reproducible local shard and reader benchmark for RC-05."""

from __future__ import annotations

import argparse
import csv
import json
import platform
import resource
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from raw_sensor_compact.contracts import FAMILIES
from raw_sensor_compact.local_compaction import compact_local_hour

HOUR = datetime(2026, 1, 1, tzinfo=timezone.utc)
TARGETS = (64, 128, 256)
DEFAULT_ROW_GROUP_ROWS = 122_880


def _bytes(path: Path) -> int:
    return sum(file.stat().st_size for file in path.rglob("*") if file.is_file())


def _check_compute_budget(started: float) -> None:
    if time.monotonic() - started >= 900:
        raise RuntimeError("benchmark exceeded 15-minute compute budget")


def _make_source(conn, source_root: Path, rows: int) -> Path:
    hour_path = source_root / "raw_process_file/dayPK=20260101/hourPK=00"
    hour_path.mkdir(parents=True)
    source_file = hour_path / "synthetic.parquet"
    escaped_source = str(source_file).replace("'", "''")
    conn.execute(
        "COPY ("
        "SELECT "
        "'Read'::VARCHAR AS ActivityType, "
        "'process-' || md5(i::VARCHAR) AS ProcessName, "
        "md5((i % 97)::VARCHAR) AS AgentId, "
        "md5(i::VARCHAR) AS PidHash, "
        "'bench-host'::VARCHAR AS Hostname, "
        "'/synthetic/' || repeat(md5(i::VARCHAR), 4) AS File_Path, "
        "md5((i * 17)::VARCHAR) AS File_Hash, "
        "'RawProcessFile'::VARCHAR AS MessageType, "
        "(1024 + i % 65536)::INTEGER AS BytesRequested, "
        "(1 + i % 19)::INTEGER AS EventCount, "
        "(i % 1000000)::INTEGER AS PID, "
        "(17672256000000000 + i)::BIGINT AS FirstSeen, "
        "(17672256000000000 + i + 100000)::BIGINT AS LastSeen, "
        "(17672256000000000 + i)::BIGINT AS EventTime "
        f"FROM range({rows}) AS r(i)"
        f") TO '{escaped_source}' "
        "(FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    return source_file


def _row_groups(conn, files: list[Path]) -> int:
    return sum(
        conn.execute(
            "SELECT count(DISTINCT row_group_id) FROM parquet_metadata(?)", [str(path)]
        ).fetchone()[0]
        for path in files
    )


def _output_files(output_hour: Path) -> list[Path]:
    """Return every shard for an hour in stable order."""
    return sorted(output_hour.glob("*.parquet"))


def _exact_compare(conn, source_file: Path, output_files: list[Path]) -> None:
    source = "read_parquet(?, hive_partitioning=true, union_by_name=true)"
    output = "read_parquet(?, hive_partitioning=false, union_by_name=false)"
    columns = ", ".join(
        '"' + column.name.replace('"', '""') + '"'
        for column in FAMILIES["raw_process_file"].columns
    )
    left = conn.execute(
        f"SELECT count(*) FROM (SELECT {columns} FROM {source} "
        f"EXCEPT ALL SELECT {columns} FROM {output})",
        [str(source_file), [str(path) for path in output_files]],
    ).fetchone()[0]
    right = conn.execute(
        f"SELECT count(*) FROM (SELECT {columns} FROM {output} "
        f"EXCEPT ALL SELECT {columns} FROM {source})",
        [[str(path) for path in output_files], str(source_file)],
    ).fetchone()[0]
    if left or right:
        raise RuntimeError(f"independent multiset gate failed: {left=}, {right=}")


def _reader_queries(
    conn,
    source_file: Path,
    compacted_files: list[Path],
    repetitions: int,
    run_started: float,
):
    columns = [column.name for column in FAMILIES["raw_process_file"].columns]
    payload = [name for name in columns if name not in {"dayPK", "hourPK", "protoPK"}]
    checksum = " || chr(31) || ".join(
        f"coalesce(cast(\"{name}\" AS VARCHAR), '<NULL>')" for name in payload
    )
    full_scan = f"SELECT count(*), bit_xor(hash({checksum})) FROM {{relation}}"
    research = (
        "SELECT ActivityType, substr(ProcessName, 1, 1), count(*), "
        "sum(BytesRequested), sum(EventCount), avg(PID) "
        "FROM {relation} GROUP BY 1, 2 ORDER BY 1, 2"
    )
    modes = {
        "raw_name_union": (
            "read_parquet(?, hive_partitioning=true, union_by_name=true)",
            str(source_file),
        ),
        "compacted_name_union": (
            "read_parquet(?, hive_partitioning=false, union_by_name=true)",
            [str(path) for path in compacted_files],
        ),
        "compacted_no_union": (
            "read_parquet(?, hive_partitioning=false, union_by_name=false)",
            [str(path) for path in compacted_files],
        ),
    }
    # Correctness is established for each reader shape before starting the timer.
    expected = None
    for mode, (relation, path) in modes.items():
        values = []
        for query in (full_scan, research):
            values.append(
                conn.execute(query.format(relation=relation), [path]).fetchall()
            )
            _check_compute_budget(run_started)
        if expected is None:
            expected = values
        elif values != expected:
            raise RuntimeError(f"reader semantics differ in {mode}")

    results = []
    for rep in range(1, repetitions + 1):
        for mode, (relation, path) in modes.items():
            scans = []
            aggregate_times = []
            for query, destination in (
                (full_scan, scans),
                (research, aggregate_times),
            ):
                started = time.perf_counter()
                conn.execute(query.format(relation=relation), [path]).fetchall()
                destination.append(round(time.perf_counter() - started, 6))
                if not destination[-1] >= 0:
                    raise RuntimeError("invalid measured elapsed time")
                _check_compute_budget(run_started)
            results.append(
                {
                    "kind": "reader",
                    "mode": mode,
                    "repetition": rep,
                    "full_decode_seconds": scans[0],
                    "research_aggregate_seconds": aggregate_times[0],
                }
            )
    return results


def run(output_root: Path, rows: int, repetitions: int) -> dict:
    if rows <= 0 or rows > 5_000_000 or repetitions <= 0 or repetitions > 3:
        raise ValueError("rows must be 1..5000000 and repetitions 1..3")
    run_started = time.monotonic()
    output_root.mkdir(parents=True, exist_ok=False)
    source_root = output_root / "raw"
    compact_root = output_root / "compacted"
    conn = duckdb.connect(":memory:", config={"threads": 2})
    conn.execute("SET memory_limit='2GB'")
    escaped_spill = str(output_root / "spill").replace("'", "''")
    conn.execute(f"SET temp_directory='{escaped_spill}'")
    conn.execute("SET max_temp_directory_size='2GB'")
    source_file = _make_source(conn, source_root, rows)
    _check_compute_budget(run_started)
    source_bytes = source_file.stat().st_size
    if source_bytes > 1024**3:
        raise RuntimeError("generated source exceeds 1 GiB bound")

    # DuckDB 2.0.0's no-option Parquet writer and explicit ROW_GROUP_SIZE 122880
    # were checked against the same fixture and produce identical row-group rows.
    rg_probe_default = output_root / "rg-default.parquet"
    rg_probe_explicit = output_root / "rg-explicit.parquet"
    for path, option in (
        (rg_probe_default, ""),
        (rg_probe_explicit, ", ROW_GROUP_SIZE 122880"),
    ):
        conn.execute(
            f"COPY (SELECT * FROM range(250000)) TO ? (FORMAT PARQUET{option})",
            [str(path)],
        )
    rg_default = conn.execute(
        "SELECT row_group_num_rows FROM parquet_metadata(?) ORDER BY row_group_id",
        [str(rg_probe_default)],
    ).fetchall()
    rg_explicit = conn.execute(
        "SELECT row_group_num_rows FROM parquet_metadata(?) ORDER BY row_group_id",
        [str(rg_probe_explicit)],
    ).fetchall()
    if rg_default != rg_explicit:
        raise RuntimeError("DuckDB default row-group size differs from explicit 122880")
    _check_compute_budget(run_started)

    # Run and validate one untimed correctness pilot for each shard target. The
    # separately timed repetitions begin only after the independent EXCEPT ALL gate.
    for target_mib in TARGETS:
        destination = compact_root / f"correctness-{target_mib}MiB"
        result = compact_local_hour(
            conn,
            source_root,
            destination,
            "raw_process_file",
            HOUR,
            target_size_bytes=target_mib * 1024**2,
        )
        output_hour = destination / "raw_process_file/dayPK=20260101/hourPK=00"
        pilot_files = _output_files(output_hour)
        if result.get("status") != "merged" or not pilot_files:
            raise RuntimeError(f"unexpected correctness-pilot result: {result}")
        _exact_compare(conn, source_file, pilot_files)
        _check_compute_budget(run_started)
        if _bytes(output_root) > 8 * 1024**3:
            raise RuntimeError("benchmark artifacts exceed 8 GiB bound")
    _check_compute_budget(run_started)

    shard_results = []
    reference_128: list[Path] | None = None
    for target_mib in TARGETS:
        for rep in range(1, repetitions + 1):
            _check_compute_budget(run_started)
            destination = compact_root / f"target-{target_mib}MiB-rep-{rep}"
            started = time.perf_counter()
            result = compact_local_hour(
                conn,
                source_root,
                destination,
                "raw_process_file",
                HOUR,
                target_size_bytes=target_mib * 1024**2,
            )
            elapsed = time.perf_counter() - started
            output_hour = destination / "raw_process_file/dayPK=20260101/hourPK=00"
            files = _output_files(output_hour)
            if result.get("status") != "merged" or not files:
                raise RuntimeError(f"unexpected compaction result: {result}")
            _check_compute_budget(run_started)
            described = conn.execute(
                "DESCRIBE SELECT * FROM read_parquet(?, "
                "hive_partitioning=false, union_by_name=false)",
                [[str(path) for path in files]],
            ).fetchall()
            expected_schema = [
                (c.name, c.type) for c in FAMILIES["raw_process_file"].columns
            ]
            if [(row[0], row[1].upper()) for row in described] != expected_schema:
                raise RuntimeError("benchmark output schema differs from contract")
            shard_results.append(
                {
                    "kind": "shard",
                    "target_mib": target_mib,
                    "row_group_rows": "default(122880)",
                    "repetition": rep,
                    "elapsed_including_validation_seconds": round(elapsed, 6),
                    "input_bytes": source_bytes,
                    "output_bytes": _bytes(output_hour),
                    "output_files": len(files),
                    "output_row_groups": _row_groups(conn, files),
                    "rows": result["output_rows"],
                    "source_rows": result["source_rows"],
                    "exact_multiset_gate": "passed in untimed correctness pilot",
                }
            )
            if target_mib == 128 and rep == 1:
                reference_128 = files
            if _bytes(output_root) > 8 * 1024**3:
                raise RuntimeError("benchmark artifacts exceed 8 GiB bound")

    if reference_128 is None:
        raise RuntimeError("missing 128 MiB compacted reader fixture")
    reader_results = _reader_queries(
        conn, source_file, reference_128, repetitions, run_started
    )
    elapsed_total = time.monotonic() - run_started
    _check_compute_budget(run_started)
    artifact_bytes = _bytes(output_root)
    if artifact_bytes > 8 * 1024**3:
        raise RuntimeError("benchmark artifacts exceed 8 GiB bound")
    rusage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_rss_bytes = int(rusage if platform.system() == "Darwin" else rusage * 1024)
    summaries = []
    for target in TARGETS:
        samples = [row for row in shard_results if row["target_mib"] == target]
        summaries.append(
            {
                "target_mib": target,
                "elapsed_median_seconds": statistics.median(
                    row["elapsed_including_validation_seconds"] for row in samples
                ),
                "elapsed_min_seconds": min(
                    row["elapsed_including_validation_seconds"] for row in samples
                ),
                "elapsed_max_seconds": max(
                    row["elapsed_including_validation_seconds"] for row in samples
                ),
                "output_bytes_median": statistics.median(
                    row["output_bytes"] for row in samples
                ),
                "file_count_median": statistics.median(
                    row["output_files"] for row in samples
                ),
                "row_group_count_median": statistics.median(
                    row["output_row_groups"] for row in samples
                ),
            }
        )
    reader_summaries = []
    for mode in ("raw_name_union", "compacted_name_union", "compacted_no_union"):
        samples = [row for row in reader_results if row["mode"] == mode]
        reader_summaries.append(
            {
                "mode": mode,
                **{
                    field + "_median_seconds": statistics.median(
                        row[field] for row in samples
                    )
                    for field in (
                        "full_decode_seconds",
                        "research_aggregate_seconds",
                    )
                },
            }
        )
    return {
        "engine": duckdb.__version__,
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "output_root": str(output_root),
        "rows": rows,
        "repetitions": repetitions,
        "threads": 2,
        "memory_limit": "2GB",
        "max_spill": "2GB",
        "source_bytes": source_bytes,
        "artifact_bytes": artifact_bytes,
        "total_compute_seconds": round(elapsed_total, 3),
        "peak_rss_bytes_process_cumulative": peak_rss_bytes,
        "default_row_group_rows": [row[0] for row in rg_default],
        "explicit_122880_row_group_rows": [row[0] for row in rg_explicit],
        "row_group_settings_equivalent": True,
        "cache_note": (
            "same process and repeated reads; OS/DuckDB cold cache not controlled"
        ),
        "shards": shard_results,
        "shard_summaries": summaries,
        "readers": reader_results,
        "reader_summaries": reader_summaries,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=700_000)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--json", type=Path)
    parser.add_argument("--csv", type=Path)
    args = parser.parse_args()
    result = run(args.output_root.expanduser().resolve(), args.rows, args.repetitions)
    encoded = json.dumps(result, indent=2, sort_keys=True)
    if args.json:
        args.json.write_text(encoded + "\n", encoding="utf-8")
    if args.csv:
        rows = result["shards"] + result["readers"]
        keys = sorted({key for row in rows for key in row})
        with args.csv.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=keys)
            writer.writeheader()
            writer.writerows(rows)
    print(encoded)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
