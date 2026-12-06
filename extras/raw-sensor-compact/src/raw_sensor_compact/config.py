"""Small local-only configuration and error types for fixed-contract compaction."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path


class CompactionError(Exception):
    """Safe operator-facing validation or local I/O error."""


def utc_hour(value: str) -> datetime:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:00:00Z", value):
        raise CompactionError("Hours must use YYYY-MM-DDTHH:00:00Z")
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:00:00Z").replace(
            tzinfo=timezone.utc
        )
    except ValueError as exc:
        raise CompactionError("Invalid UTC hour") from exc


def separate_roots(source: str | Path, destination: str | Path) -> tuple[Path, Path]:
    source_path = Path(source).expanduser().resolve()
    destination_path = Path(destination).expanduser().resolve()
    if (
        source_path == destination_path
        or source_path in destination_path.parents
        or destination_path in source_path.parents
    ):
        raise CompactionError("Source and destination roots must be separate")
    return source_path, destination_path
