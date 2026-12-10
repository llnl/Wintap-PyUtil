"""Build a local view-only DuckDB catalog; publication is always manual."""

from __future__ import annotations

import argparse
import os
import shlex
import sys
import tempfile
from pathlib import Path

import duckdb

from .contracts import FAMILIES
from .s3_compaction import s3_location

DEFAULT_ROOT = "s3://axon-aegis-telemetry-dev-200227355506/acme/acme5/20261125/compacted"
DEFAULT_DATABASE = "s3://axon-aegis-transfer/databases/acme5-raw-compacted.duckdb"


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def secret_sql(region, profile=None):
    options = ["TYPE S3", "PROVIDER CREDENTIAL_CHAIN", f"REGION {literal(region)}"]
    if profile:
        options += ["CHAIN 'config'", f"PROFILE {literal(profile)}"]
    else:
        options += ["CHAIN 'instance'"]
    return "CREATE OR REPLACE SECRET compact_db_s3 (" + ", ".join(options) + ");"


def build_catalog(output, source_root, *, region="us-east-1", profile=None, families=None):
    output = Path(output).expanduser().absolute()
    if output.exists() or output.is_symlink():
        raise ValueError(f"Output already exists: {output}; choose a new filename")
    if not output.parent.is_dir():
        raise ValueError("Output parent directory must exist")
    source_root = str(source_root).rstrip("/")
    remote = source_root.startswith("s3://")
    if remote:
        s3_location(source_root)
    else:
        source_root = str(Path(source_root).expanduser().resolve(strict=True))
    if any(char in source_root for char in "*?[]"):
        raise ValueError("Source root must not contain glob characters")
    selected = sorted(FAMILIES if families is None else set(families))
    if not selected or set(selected) - set(FAMILIES):
        raise ValueError("Select known compacted families")
    created, skipped = [], []
    # Build privately, close, then publish locally with atomic no-replace semantics.
    with tempfile.TemporaryDirectory(prefix=".compact-db-", dir=output.parent) as scratch:
        temporary = Path(scratch) / "catalog.duckdb"
        with duckdb.connect(str(temporary)) as con:
            if remote:
                con.execute("LOAD httpfs")
                con.execute(secret_sql(region, profile))
            con.execute("BEGIN")
            for family in selected:
                pattern = f"{source_root}/{family}/**/*.parquet"
                if con.execute("SELECT file FROM glob(?) LIMIT 1", [pattern]).fetchone() is None:
                    skipped.append(family)
                    continue
                con.execute(
                    f'CREATE VIEW "{family}" AS SELECT * FROM read_parquet('
                    f"{literal(pattern)}, hive_partitioning = true, "
                    "hive_types = {'dayPK': VARCHAR, 'hourPK': VARCHAR})"
                )
                created.append(family)
            if not created:
                raise ValueError("No compacted Parquet families found; no database created")
            con.execute("COMMIT")
            con.execute("CHECKPOINT")
        os.link(temporary, output)
    return {"output": str(output), "created": created, "skipped": skipped}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("acme5-raw-compacted.duckdb"))
    parser.add_argument("--source-root", default=DEFAULT_ROOT, help="compacted S3 prefix or local directory")
    parser.add_argument("--database-uri", default=DEFAULT_DATABASE, help="publication URI; printed only")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--profile", help="optional AWS shared-file profile for this build")
    args = parser.parse_args(argv)
    try:
        s3_location(args.database_uri)
        result = build_catalog(args.output, args.source_root, region=args.region, profile=args.profile)
    except Exception as exc:
        print(f"NO GO create-compact-db: {exc}", file=sys.stderr)
        return 1
    print(f"Created {result['output']}: {len(result['created'])} views; no telemetry copied.")
    print("Views: " + ", ".join(result["created"]))
    if result["skipped"]:
        print("No files; skipped: " + ", ".join(result["skipped"]))
    print("Publish manually (review destination first; aws s3 cp can replace an existing object):")
    command = ["aws", "s3", "cp", result["output"], args.database_uri, "--region", args.region]
    if args.profile:
        command += ["--profile", args.profile]
    print(shlex.join(command))
    print("Reader SQL (credentials belong to each reader; not embedded in the database):")
    print(secret_sql(args.region))
    print(f"ATTACH {literal(args.database_uri)} AS raw (READ_ONLY); USE raw;")
    return 0
