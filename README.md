<img width="200" src="https://user-images.githubusercontent.com/50601643/218871643-2d3af433-0923-4786-b5e5-24c6a72e803e.png">

# Wintap-PyUtil

Python, DuckDB, and DBT utilities for processing Wintap/Lintap telemetry data.

DBT is now the primary post-processing path. The canonical input is a `raw_sensor` parquet dataset:

```text
<dataset>/raw_sensor/<event_type>/dayPK=YYYYMMDD/hourPK=HH/*.parquet
<dataset>/raw_sensor/raw_process_conn_incr/dayPK=YYYYMMDD/hourPK=HH/protoPK=tcp|udp/*.parquet
<dataset>/compacted/<event_type>/dayPK=YYYYMMDD/hourPK=HH/<merged>.parquet
```

Each DBT invocation explicitly selects either `raw` or `compacted` input; it never
mixes the roots or falls back between them. Compacted reads use the fixed v1
catalog with name union disabled. Before a compacted build, the operator must
validate completeness of the selected day/hour window and set
`WINTAP_DBT_COMPACTED_WINDOW_VALIDATED=true`. This is an explicit operator
assertion, not automatic proof that upstream compaction is complete.
`WINTAP_DBT_COMPACTED_ROOT` optionally overrides the compacted event root. Raw
inputs are retained; no compaction-triggered source deletion is performed.
Use `make dbt-build-compacted` to force the compacted-only input mode; see
[the DBT guide](wintap_dbt/README.md#configuration-and-commands).

The [hourly compactor](extras/raw-sensor-compact/README.md) lives in
`extras/raw-sensor-compact/` as a standalone UV project, with its own lockfile
and DuckDB **2.0.0** environment. The main PyUtil/DBT environment also uses
DuckDB **2.0.0**. From this repository root:

```bash
uv run --project extras/raw-sensor-compact --locked raw-sensor-compact --help
```

The same worker optionally maintains [durable process snapshots](extras/raw-sensor-compact/README.md#durable-process-entities-round-one)
in S3. Infrequent DBT builds use them for historical/exited parent context without
adding lifecycle observations to activity counts. Bootstrap history explicitly
and exclude readers/writers during updates and builds. See
[DBT configuration](wintap_dbt/README.md#durable-process-context).

For the full current run process, start with:

```text
review-notes/PipelineRunbook.md
```

## Minimum system requirements

- Python 3.10, 3.11, or 3.12
- [uv](https://docs.astral.sh/uv/)
- DuckDB CLI for QA scripts
- DuckDB-compatible parquet data

Install uv if needed:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

## DBT pipeline quick setup

Create a local run config from the example:

```bash
cd Wintap-PyUtil
cp wintap-run.env.example wintap-run.env
# edit wintap-run.env
source wintap-run.env
```

The local config defines one run root and derived DBT settings:

```text
WINTAP_DATA_ROOT
WINTAP_DBT_DATASET
WINTAP_DBT_DATABASE
WINTAP_DBT_START_DAY
WINTAP_DBT_END_DAY
```

Useful targets:

```bash
make print-dbt-config
make dbt-debug
make dbt-build
make dbt-test
make qa-pid-hash
make dbt-docs
```

DBT Makefile targets use `uv run --isolated --dev` by default so a missing or broken local `.venv` does not block processing. Override with `DBT_UV_RUN='uv run'` only if you intentionally want to use the project virtual environment.

## Development setup

Create the development environment and install the package in editable mode:

Create the development environment from the active `pyproject.toml` and
`uv.lock` manifests. The DBT adapter remains on the 1.9 line.

```bash
uv sync --dev
```

The historical `Pipfile`/`Pipfile.lock` workflow is retired and the lock is stale;
do not use Pipenv to provision the supported environment. The standalone
compactor has a separate `uv.lock`.

Run commands through uv:

```bash
uv run python -c "import wintappy; print(wintappy.VERSION)"
```

## Legacy Python ETL commands

The pre-DBT Python/DuckDB pipeline remains available as legacy/reference tooling while the DBT path is hardened:

```bash
uv run rawtorolling --help
uv run rawtostdview --help
uv run ubersummary --help
```

Use DBT for new processing work.

## Development tasks

For lightweight iterative checks, start with the partial
[test inventory and focused commands](tests/README.md). Configuration tests now
live under `tests/unit/config/`; four synthetic SQL modules have a `contract`
marker. Full-suite default selection is unchanged.

```bash
make fmt          # black + isort
make fmt-check    # formatting checks
make lint         # mypy + sqlfluff
make test         # pytest
make ci           # fmt-check + lint + test + dbt-build
make clean
```

## Release

LLNL-CODE-837816
