"""Local-only fixed-contract family/hour pipeline (RC-02 qualification path)."""

# Keep generated projection SQL readable in the testable algorithm.
# ruff: noqa: E501

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .config import CompactionError, separate_roots
from .contracts import (
    CONTRACT_DIGEST,
    CONTRACT_ID,
    FAMILIES,
    projection_sql,
    quote_identifier,
)


def _quote_path(path: Path) -> str:
    return str(path.resolve()).replace("'", "''")


def _footer_columns(conn, path: str | Path) -> list[tuple[str, str]]:
    fields = conn.execute("SELECT * FROM parquet_schema(?)", [str(path)]).fetchall()
    if not fields:
        raise CompactionError("Unable to inspect Parquet footer")
    # Flat fixed contracts intentionally reject nested input rather than trying
    # to flatten/reconcile Parquet LIST/MAP/STRUCT encodings.
    root_count = _integer_footer_value(fields[0], 5, "root field count")
    if root_count < 0 or len(fields) < root_count + 1:
        raise CompactionError("Malformed Parquet footer field listing")
    root_rows = {}
    names = []
    for row in fields[1 : root_count + 1]:
        name = row[1]
        children = row[5]
        logical_type = row[11] or ""
        nested_logical = any(
            marker in logical_type.upper() for marker in ("STRUCT(", "MAP(", "[]")
        )
        if (
            not isinstance(name, str)
            or (children is not None and children != 0)
            or nested_logical
        ):
            raise CompactionError("Nested Parquet input fields are unsupported")
        names.append(name)
        root_rows[name] = row
    if len({name.casefold() for name in names}) != len(names):
        raise CompactionError("Duplicate or case-colliding input columns")
    described = conn.execute(
        "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)", [str(path)]
    ).fetchall()
    aliases = {
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
        "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
    }
    result = [
        (row[0], aliases.get(row[1].upper(), row[1].upper())) for row in described
    ]
    # DuckDB's logical type alone cannot distinguish Parquet timestamp unit or
    # isAdjustedToUTC. Validate those physical annotations from the footer.
    parquet_fields = {
        name: (row[2], row[6], row[10], row[11]) for name, row in root_rows.items()
    }
    for name, dtype in result:
        if dtype in {"TIMESTAMP", "TIMESTAMPTZ"}:
            physical, converted, logical, _ = parquet_fields[name]
            expected_adjustment = (
                "isAdjustedToUTC=1" if dtype == "TIMESTAMPTZ" else "isAdjustedToUTC=0"
            )
            if (
                physical != "INT64"
                or converted != "TIMESTAMP_MICROS"
                or expected_adjustment not in (logical or "")
            ):
                raise CompactionError("Unsupported timestamp physical encoding")
        if dtype == "UINTEGER":
            physical, _, _, _ = parquet_fields[name]
            if physical != "INT32":
                raise CompactionError("Unsupported unsigned integer physical encoding")
    if [name for name, _ in result] != names:
        raise CompactionError("Parquet physical and logical field listings differ")
    return result


def _integer_footer_value(row, index: int, label: str) -> int:
    try:
        value = row[index]
    except (IndexError, TypeError) as exc:
        raise CompactionError(f"Malformed Parquet footer {label}") from exc
    if type(value) is not int:
        raise CompactionError(f"Malformed Parquet footer {label}")
    return value


def _source_groups(source_hour: Path, family: str) -> dict[str | None, list[Path]]:
    if not source_hour.is_dir():
        return {}
    result: dict[str | None, list[Path]] = {}
    try:
        paths = sorted(source_hour.rglob("*.parquet"))
        for path in paths:
            if path.is_symlink() or any(
                parent.is_symlink()
                for parent in path.parents
                if parent != source_hour.parent.parent
            ):
                raise CompactionError("Symlinked source paths are unsupported")
            relative = path.relative_to(source_hour)
            if family == "raw_process_conn_incr":
                if len(relative.parts) < 2 or relative.parts[0] not in {
                    "protoPK=tcp",
                    "protoPK=udp",
                }:
                    raise CompactionError(
                        "Network input must be under protoPK=tcp or protoPK=udp"
                    )
                protocol = relative.parts[0].split("=", 1)[1]
            else:
                if "protoPK=" in relative.as_posix():
                    raise CompactionError(
                        "Unexpected protocol partition for non-network family"
                    )
                protocol = None
            result.setdefault(protocol, []).append(path)
    except OSError as exc:
        raise CompactionError("Unable to enumerate source-hour inventory") from exc
    return result


def _source_identity(source_hour: Path, family: str):
    """Snapshot complete membership and stable local file identity."""
    groups = _source_groups(source_hour, family)
    identity = []
    for protocol, paths in sorted(groups.items(), key=lambda item: item[0] or ""):
        for path in paths:
            try:
                stat = path.stat(follow_symlinks=False)
            except OSError as exc:
                raise CompactionError(
                    "Source file disappeared during compaction"
                ) from exc
            identity.append(
                (
                    protocol,
                    path.relative_to(source_hour).as_posix(),
                    stat.st_size,
                    stat.st_mtime_ns,
                    stat.st_ctime_ns,
                    stat.st_ino,
                    stat.st_mode,
                )
            )
    return tuple(identity), groups


def _validate_partition_values(
    conn, path: Path, columns, *, day: str, hour: str, protocol: str | None
):
    names = {name for name, _ in columns}
    expected = {"dayPK": day, "hourPK": hour, "protoPK": protocol}
    for name, wanted in expected.items():
        if name not in names:
            continue
        if dict(columns)[name] != "VARCHAR":
            raise CompactionError("Physical partition fields must be VARCHAR")
        actuals = conn.execute(
            f'SELECT DISTINCT CAST("{name}" AS VARCHAR) FROM read_parquet(?, hive_partitioning=false)',
            [str(path)],
        ).fetchall()
        for (actual,) in actuals:
            if actual is None:
                raise CompactionError("Physical partition field is NULL")
            if actual != wanted:
                raise CompactionError(
                    "Physical partition field is not the canonical input path value"
                )
    if protocol and "Protocol" in names:
        values = conn.execute(
            'SELECT DISTINCT "Protocol" FROM read_parquet(?, hive_partitioning=false) WHERE "Protocol" IS NOT NULL',
            [str(path)],
        ).fetchall()
        if any(str(value[0]).casefold() != protocol for value in values):
            raise CompactionError("Protocol payload conflicts with input partition")


def _grouped_projection_query(family, groups, *, day, hour):
    """Build one explicit-list projection branch per schema/provenance signature."""
    query_parts, parameters = [], []
    for (protocol, columns), files in sorted(
        groups.items(), key=lambda item: (item[0][0] or "", item[0][1])
    ):
        query_parts.append(
            projection_sql(family, list(columns), day=day, hour=hour, protocol=protocol)
        )
        parameters.append([str(path) for path in files])
    return " UNION ALL ".join(f"({part})" for part in query_parts), parameters


def _output_optional_fields(conn, path: str, contract_columns: list[str]) -> bool:
    physical_schema = conn.execute(
        "SELECT name, repetition_type FROM parquet_schema(?) WHERE name <> 'schema'",
        [path],
    ).fetchall()
    repetition = {
        row[0]: row[1] for row in physical_schema if row[0] in contract_columns
    }
    return set(repetition) == set(contract_columns) and all(
        repetition[name] == "OPTIONAL" for name in contract_columns
    )


def _output_validation_counts_for_path(conn, validation_sql: str, path: str):
    return conn.execute(
        f"SELECT {validation_sql} FROM read_parquet(?, hive_partitioning=false)",
        [[path]],
    ).fetchone()


def _output_validation_counts(conn, validation_sql: str, output: list[str]):
    aggregate = None
    for path in output:
        counts = _output_validation_counts_for_path(conn, validation_sql, path)
        aggregate = (
            tuple(counts)
            if aggregate is None
            else tuple(
                (left or 0) + (right or 0)
                for left, right in zip(aggregate, counts, strict=True)
            )
        )
    return aggregate or tuple(0 for _ in validation_sql.split(","))


def _validation_sql(contract_columns: list[str]) -> str:
    count_sql = ", ".join(
        ["count(*)"] + [f"count({quote_identifier(name)})" for name in contract_columns]
    )
    partition_columns = {"dayPK", "hourPK", "protoPK"}
    payload_columns = [
        name for name in contract_columns if name not in partition_columns
    ]
    payload_scan_sql = ", ".join(
        f"coalesce(sum(hash(coalesce(cast({quote_identifier(name)} AS VARCHAR), "
        f"'__NULL__'))), 0) AS {quote_identifier('__payload_' + str(index))}"
        for index, name in enumerate(payload_columns)
    )
    return count_sql + (", " + payload_scan_sql if payload_scan_sql else "")


def _variant_counts(
    conn, query: str, parameters, output: list[str], columns: list[str]
):
    dimensions = (
        ["Protocol", "protoPK"]
        if "Protocol" in columns
        else ["ActivityType"]
        if "ActivityType" in columns
        else []
    )
    if not dimensions:
        return []
    group_sql = ", ".join(quote_identifier(name) for name in dimensions)
    source_dimensions = conn.execute(
        f"SELECT {group_sql}, count(*) FROM ({query}) GROUP BY {group_sql}",
        parameters,
    ).fetchall()
    output_dimensions = conn.execute(
        f"SELECT {group_sql}, count(*) FROM read_parquet(?, hive_partitioning=false) "
        f"GROUP BY {group_sql}",
        [output],
    ).fetchall()
    source_counts = {tuple(row[:-1]): row[-1] for row in source_dimensions}
    output_counts = {tuple(row[:-1]): row[-1] for row in output_dimensions}
    if source_counts != output_counts:
        raise CompactionError("Source and output variant counts differ")
    return [
        {"values": list(values), "count": count}
        for values, count in sorted(
            source_counts.items(), key=lambda item: repr(item[0])
        )
    ]


def compact_local_hour(
    conn,
    source_root: str | Path,
    destination_root: str | Path,
    family: str,
    hour: datetime,
    *,
    target_size_bytes: int = 128 * 1024 * 1024,
    row_group_size: int | None = None,
) -> dict:
    """Compact one local UTC family/hour without mutating its raw inputs.

    Output is direct and non-atomic: a failed hour remains visible and must be
    manually removed before retry. Any destination entry means skip.
    """
    if (
        hour.tzinfo is None
        or hour.utcoffset() is None
        or hour.utcoffset().total_seconds() != 0
    ):
        raise CompactionError("Hour must be timezone-aware UTC")
    if hour.minute or hour.second or hour.microsecond:
        raise CompactionError("Hour must be aligned to a UTC hour boundary")
    if type(target_size_bytes) is not int or target_size_bytes <= 0:
        raise CompactionError("Target size must be a positive integer")
    if row_group_size is not None and (
        type(row_group_size) is not int or row_group_size <= 0
    ):
        raise CompactionError("Row group size must be a positive integer")
    if family not in FAMILIES:
        raise CompactionError(f"Unsupported event family: {family}")

    source_root, destination_root = separate_roots(source_root, destination_root)
    day, hour_text = hour.strftime("%Y%m%d"), hour.strftime("%H")
    relative = Path(family) / f"dayPK={day}" / f"hourPK={hour_text}"
    source_hour, destination_hour = source_root / relative, destination_root / relative
    if destination_hour.exists():
        return {
            "status": "skipped_existing",
            "family": family,
            "dayPK": day,
            "hourPK": hour_text,
        }

    original_identity, groups = _source_identity(source_hour, family)
    paths = [path for group in groups.values() for path in group]
    if not paths:
        return {"status": "empty", "family": family, "dayPK": day, "hourPK": hour_text}
    projections: dict[tuple[str | None, tuple[tuple[str, str], ...]], list[Path]] = {}
    try:
        for protocol, files in sorted(groups.items(), key=lambda item: item[0] or ""):
            for path in files:
                columns = _footer_columns(conn, path)
                projection_sql(
                    family, columns, day=day, hour=hour_text, protocol=protocol
                )
                _validate_partition_values(
                    conn, path, columns, day=day, hour=hour_text, protocol=protocol
                )
                projections.setdefault((protocol, tuple(columns)), []).append(path)
    except Exception as exc:
        current_identity, _ = _source_identity(source_hour, family)
        if current_identity != original_identity:
            raise CompactionError(
                "Source-hour inventory changed during planning"
            ) from exc
        if isinstance(exc, CompactionError):
            raise
        raise CompactionError("Unable to validate source-hour inventory") from exc
    current_identity, _ = _source_identity(source_hour, family)
    if current_identity != original_identity:
        raise CompactionError("Source-hour inventory changed during planning")
    if destination_hour.exists():
        return {
            "status": "skipped_existing",
            "family": family,
            "dayPK": day,
            "hourPK": hour_text,
        }

    # One explicit list scan per exact footer schema and provenance group avoids
    # one UNION branch per tiny file and never infers a union-by-name schema.
    query, parameters = _grouped_projection_query(
        family, projections, day=day, hour=hour_text
    )
    contract_columns = [column.name for column in FAMILIES[family].columns]
    validation_sql = _validation_sql(contract_columns)
    try:
        source_counts = conn.execute(
            f"SELECT {validation_sql} FROM ({query})", parameters
        ).fetchone()
        source_count = source_counts[0]
    except Exception as exc:
        current_identity, _ = _source_identity(source_hour, family)
        if current_identity != original_identity:
            raise CompactionError(
                "Source-hour inventory changed before writing"
            ) from exc
        raise CompactionError("Unable to count planned source rows") from exc
    current_identity, _ = _source_identity(source_hour, family)
    if current_identity != original_identity:
        raise CompactionError("Source-hour inventory changed before writing")

    destination_hour.parent.mkdir(parents=True, exist_ok=True)
    try:
        destination_hour.mkdir()
    except FileExistsError:
        return {
            "status": "skipped_existing",
            "family": family,
            "dayPK": day,
            "hourPK": hour_text,
        }

    options = f"FORMAT PARQUET, COMPRESSION ZSTD, FILE_SIZE_BYTES {target_size_bytes}, RETURN_FILES"
    if row_group_size is not None:
        options += f", ROW_GROUP_SIZE {row_group_size}"
    metadata = (
        "KV_METADATA {'contract_id': '"
        + CONTRACT_ID
        + "', 'contract_digest': '"
        + CONTRACT_DIGEST
        + "'}"
    )
    options += f", {metadata}"
    try:
        output_sql_path = _quote_path(destination_hour)
        copy_query = f"COPY ({query}) TO '{output_sql_path}' ({options})"
        written_result = conn.execute(copy_query, parameters).fetchone()
    except Exception as exc:
        current_identity, _ = _source_identity(source_hour, family)
        if current_identity != original_identity:
            raise CompactionError(
                "Source-hour inventory changed during compaction; partial output requires manual cleanup"
            ) from exc
        if isinstance(exc, CompactionError):
            raise
        raise CompactionError(
            "Local Parquet write failed ("
            + type(exc).__name__
            + "); partial output requires manual cleanup"
        ) from exc
    written = sorted(
        str(Path(item).resolve())
        for item in (written_result[1] if written_result else [])
    )
    output = sorted(str(path.resolve()) for path in destination_hour.glob("*.parquet"))
    if not output or set(output) != set(written):
        raise CompactionError("Output inventory differs from the Parquet writer result")

    expected_columns = [
        {"name": col.name, "type": col.type} for col in FAMILIES[family].columns
    ]
    for output_path in output:
        actual = _footer_columns(conn, Path(output_path))
        if actual != [(column["name"], column["type"]) for column in expected_columns]:
            raise CompactionError(
                "Output schema differs from immutable family contract"
            )
        metadata_rows = conn.execute(
            "SELECT key, value FROM parquet_kv_metadata(?)", [output_path]
        ).fetchall()
        metadata = {key.decode(): value.decode() for key, value in metadata_rows}
        if (
            metadata.get("contract_id") != CONTRACT_ID
            or metadata.get("contract_digest") != CONTRACT_DIGEST
        ):
            raise CompactionError(
                "Output footer is missing the selected contract identity"
            )
    output_counts = _output_validation_counts(conn, validation_sql, output)
    output_count = output_counts[0]
    if tuple(output_counts) != tuple(source_counts):
        raise CompactionError(
            "Projected source and output row/non-NULL counts or payload scan aggregates differ"
        )

    # Reading every payload field through CAST+hash in a streaming aggregate
    # prevents footer/null-statistics-only validation. This is a read/decode check,
    # not a collision-free or row-wise fidelity proof.
    for output_path in output:
        if not _output_optional_fields(conn, output_path, contract_columns):
            raise CompactionError("Output Parquet fields are not physically OPTIONAL")

    variant_counts = _variant_counts(conn, query, parameters, output, contract_columns)

    current_identity, _ = _source_identity(source_hour, family)
    if current_identity != original_identity:
        raise CompactionError(
            "Source-hour inventory changed during compaction; partial output requires manual cleanup"
        )

    metadata = {
        "contract_id": CONTRACT_ID,
        "contract_digest": CONTRACT_DIGEST,
        "source_files": len(paths),
        "source_schema_groups": len(projections),
        "source_rows": source_count,
        "output_files": len(output),
        "output_rows": output_count,
        "variant_counts": variant_counts,
        "source_bytes": sum(item[2] for item in original_identity),
        "output_bytes": sum(Path(path).stat().st_size for path in output),
        "files": output,
        "schema": expected_columns,
    }
    return {
        "status": "merged",
        "family": family,
        "dayPK": day,
        "hourPK": hour_text,
        **metadata,
    }


def compact_local_range(
    conn,
    source_root,
    destination_root,
    families,
    start: datetime,
    end: datetime,
    **options,
) -> list[dict]:
    """Process explicit disjoint UTC ranges sequentially; no coordinator/state."""
    for value in (start, end):
        if value.tzinfo is None or value.utcoffset() != timezone.utc.utcoffset(value):
            raise CompactionError("Range endpoints must be UTC-aware")
        if value.minute or value.second or value.microsecond:
            raise CompactionError("Range endpoints must be hour-aligned")
    if end <= start:
        raise CompactionError("Range end must be after start")
    selected = set(families)
    unknown = selected.difference(FAMILIES)
    if unknown:
        raise CompactionError(f"Unsupported event family: {sorted(unknown)[0]}")
    results = []
    hour = start
    while hour < end:
        for family in sorted(selected):
            results.append(
                compact_local_hour(
                    conn, source_root, destination_root, family, hour, **options
                )
            )
        hour += timedelta(hours=1)
    return results


def catalog_json() -> str:
    return json.dumps(
        {"contract_id": CONTRACT_ID, "digest": CONTRACT_DIGEST}, sort_keys=True
    )
