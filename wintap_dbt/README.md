# Wintap DBT Pipeline

The DBT project runs directly through Make and DuckDB 2.0.0. Each invocation must
select exactly one input contract with `WINTAP_DBT_INPUT_MODE=raw` or
`WINTAP_DBT_INPUT_MODE=compacted`. Inputs are never mixed and compacted mode never
falls back to raw files. Raw source objects are retained by the compactor; operators
must select the intended mode explicitly when comparing old and compacted results.

## Input layouts

Raw mode reads the retained producer layout:

```text
<dataset>/raw_sensor/<event>/dayPK=YYYYMMDD/hourPK=HH/**/*.parquet
<dataset>/raw_sensor/raw_process_conn_incr/dayPK=YYYYMMDD/hourPK=HH/protoPK=tcp|udp/**/*.parquet
```

Compacted mode reads one fixed-schema family layout:

```text
<compacted-root>/<event>/dayPK=YYYYMMDD/hourPK=HH/*.parquet
<compacted-root>/raw_process_conn_incr/dayPK=YYYYMMDD/hourPK=HH/*.parquet
```

Network output is flat; `protoPK` is a physical VARCHAR column in the network
Parquet schema. Compacted scans and column discovery both set
`hive_partitioning=false, union_by_name=false`. Raw mode keeps the prior producer
reader behavior (`hive_partitioning=1, union_by_name=true`) within its raw root.
Neither mode reads the other root. Existing same-window raw rows cannot be doubled
by the reader because compacted mode does not include raw paths.

## Configuration and commands

The required settings are `WINTAP_DATA_ROOT`, `WINTAP_DBT_INPUT_MODE`,
`WINTAP_DBT_START_DAY`, and `WINTAP_DBT_END_DAY`. The Makefile derives the local
DuckDB path and default input root. `WINTAP_DBT_RAW_SENSOR_DATASET` can select a
dataset parent for raw mode; `WINTAP_DBT_COMPACTED_ROOT` selects the direct event
root for compacted mode. Local inclusive day/hour windows may be discovered by
Make from only the selected local input root; remote S3 runs require explicit
dates. S3 access setup remains, but remote resource and endpoint qualification is
not complete.

Compacted mode additionally requires
`WINTAP_DBT_COMPACTED_WINDOW_VALIDATED=true`. Set it only after independently
validating that compaction covers the full selected window. This assertion allows
an empty selected family/hour to mean zero rows; it does not prove completeness.
Preflight lists and validates only files within the selected window, rejecting
unknown routes, contract identity mismatches, and schema mismatches. It does not
scan raw input or search outside the selected window for a replacement schema.

```sh
export WINTAP_DATA_ROOT=/path/to/run-root
export WINTAP_DBT_INPUT_MODE=raw       # for the generic DBT targets; or compacted
make dbt-check-config
make dbt-check-source
make dbt-build
make dbt-test
```

For a compacted-only run, use the dedicated Make entry point. It selects
`WINTAP_DBT_INPUT_MODE=compacted` itself (so an inherited `raw` value cannot
change the source), then runs the same configuration gate and complete DBT build:

```sh
export WINTAP_DATA_ROOT=/path/to/run-root
export WINTAP_DBT_COMPACTED_WINDOW_VALIDATED=true
make dbt-build-compacted
# Optional after the build:
make dbt-test-compacted
```

`dbt-build-compacted` is a Make target, not a DBT profile target: the DBT profile
target remains `dev` and still selects the DuckDB output configuration. The
compacted input root/window are independently configured with
`WINTAP_DBT_COMPACTED_ROOT`, `WINTAP_DBT_START_DAY`/`END_DAY`, and optional hour
bounds. Set the completeness assertion only after validating the entire selected
window; this target does not infer hour completion from directory presence.

In raw mode, `dbt-check-source` checks selected-root readability/listing and one
sample footer when present. In compacted mode, it validates every selected-window
file against the generated fixed catalog. A selected compacted window with no
files is permitted only under the operator assertion; catalog-derived typed-empty
inputs preserve the schema. Build/test run directly with DBT; no retired
coordination package,
entity files, processing-metrics root or coordinator environment is required.

## Retained analytics behavior

Raw process observations still drive process summaries and recursive ancestry from
the observations in the selected analysis window. No cross-window entity cache,
missing-ancestor repair, or identity-authority guarantee is provided. The
independent raw SELinux context/identity analysis remains available. Ordinary
bronze duplicate accounting and downstream event semantics are retained.

`pidstat_metrics`, process/network/file detail, host/IP, SELinux detail and gold
summaries use the same selected input mode. `process_conn_incr` retains producer
`ConnId`; flat compacted TCP/UDP rows are read together and retain their physical
protocol provenance. Raw originals remain untouched and are not included in the
compacted-only build.
