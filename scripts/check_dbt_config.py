"""Offline validation for one explicitly selected DBT input contract."""

from __future__ import annotations

import datetime as dt
import os
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit


def _source_kind(value: str) -> str:
    if value.startswith("s3://"):
        uri = urlsplit(value)
        if (
            not uri.netloc
            or uri.username is not None
            or ":" in uri.netloc
            or uri.query
            or uri.fragment
            or any(char.isspace() for char in value)
            or any(char in value for char in "*?[]")
        ):
            raise ValueError("Input root must be an explicit s3://bucket[/prefix]")
        return "s3"
    if "://" in value:
        raise ValueError("Input root must be a local path or s3:// URI")
    return "local"


def _roots_overlap(left: str, right: str) -> bool:
    left_kind, right_kind = _source_kind(left), _source_kind(right)
    if left_kind != right_kind:
        return False
    if left_kind == "local":
        a, b = Path(left).expanduser().resolve(), Path(right).expanduser().resolve()
        return a == b or a in b.parents or b in a.parents
    a, b = urlsplit(left), urlsplit(right)
    if a.netloc.casefold() != b.netloc.casefold():
        return False
    aparts = tuple(part for part in a.path.split("/") if part)
    bparts = tuple(part for part in b.path.split("/") if part)
    return aparts[: len(bparts)] == bparts or bparts[: len(aparts)] == aparts


def validate(env: dict[str, str], output_only: bool = False) -> None:
    dataset = env.get("WINTAP_DBT_DATASET", "").strip()
    database = env.get("WINTAP_DBT_DATABASE", "").strip()
    if not dataset or not database:
        raise ValueError("WINTAP_DBT_DATASET and WINTAP_DBT_DATABASE are required")
    if "://" in dataset or "://" in database or database == ":memory:":
        raise ValueError("Dataset and DuckDB output must be local paths")
    db_path = Path(database).expanduser()
    if output_only:
        if not db_path.is_file() or not os.access(db_path, os.R_OK):
            raise ValueError("DuckDB database is not readable")
        return
    if db_path.exists() and (not db_path.is_file() or not os.access(db_path, os.W_OK)):
        raise ValueError("DuckDB output is not a writable file")

    mode = env.get("WINTAP_DBT_INPUT_MODE", "").strip().lower()
    if mode not in {"raw", "compacted"}:
        raise ValueError("WINTAP_DBT_INPUT_MODE must be raw or compacted")
    if mode == "compacted" and env.get(
        "WINTAP_DBT_COMPACTED_WINDOW_VALIDATED", ""
    ).strip().lower() not in {"1", "true", "yes", "on"}:
        raise ValueError(
            "Compacted input requires WINTAP_DBT_COMPACTED_WINDOW_VALIDATED=true "
            "after operator validation of the selected window's completeness"
        )
    raw_parent = env.get("WINTAP_DBT_RAW_SENSOR_DATASET", dataset).rstrip("/")
    raw_root = raw_parent + "/raw_sensor"
    if mode == "raw":
        root = raw_root
    else:
        root = env.get("WINTAP_DBT_COMPACTED_ROOT", "").strip()
        if not root:
            root = raw_parent + "/compacted"
    if mode == "compacted" and _roots_overlap(root, raw_root):
        raise ValueError(
            "Compacted event root must be separate from the raw_sensor root"
        )
    kind = _source_kind(root)
    start, end = env.get("WINTAP_DBT_START_DAY", ""), env.get("WINTAP_DBT_END_DAY", "")
    bounds = []
    for edge, day in (("START", start), ("END", end)):
        if not re.fullmatch(r"[0-9]{8}", day):
            raise ValueError(f"WINTAP_DBT_{edge}_DAY must be YYYYMMDD")
        try:
            date = dt.datetime.strptime(day, "%Y%m%d")
        except ValueError as exc:
            raise ValueError(f"Invalid calendar day: {day}") from exc
        hour = env.get(f"WINTAP_DBT_{edge}_HOUR", "").strip() or (
            "00" if edge == "START" else "23"
        )
        if not re.fullmatch(r"[0-9]{1,2}", hour) or int(hour) > 23:
            raise ValueError(f"WINTAP_DBT_{edge}_HOUR must be between 00 and 23")
        bounds.append(date.replace(hour=int(hour)))
    if bounds[1] < bounds[0]:
        raise ValueError("End day/hour must be greater than or equal to start")

    if kind == "local":
        path = Path(root).expanduser()
        required_root = path if mode == "compacted" else Path(raw_root).expanduser()
        if not required_root.is_dir() or not os.access(
            required_root, os.R_OK | os.X_OK
        ):
            label = (
                "Local compacted input root"
                if mode == "compacted"
                else "Local raw source directory"
            )
            raise ValueError(f"{label} is not readable")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if not os.access(db_path.parent, os.W_OK | os.X_OK):
        raise ValueError("DuckDB output directory is not writable")


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-only", action="store_true")
    args = parser.parse_args()
    try:
        validate(dict(os.environ), args.output_only)
    except (ValueError, OSError) as exc:
        print(f"DBT configuration error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
