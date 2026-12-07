packages=./wintappy
analytics=./wintappy/analytics

UV_RUN=uv run
DBT_DIR=wintap_dbt
DBT=$(UV_RUN) --project . dbt
DBT_PROJECT_ARGS=--project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR)

WINTAP_DBT_DATASET ?= $(WINTAP_DATA_ROOT)
WINTAP_DBT_RAW_SENSOR_DATASET ?= $(WINTAP_DBT_DATASET)
WINTAP_DBT_COMPACTED_ROOT ?= $(WINTAP_DBT_RAW_SENSOR_DATASET)/compacted
WINTAP_DBT_COMPACTED_WINDOW_VALIDATED ?=
WINTAP_DBT_DATABASE ?= $(WINTAP_DATA_ROOT)/duckdb/wintap.duckdb
WINTAP_DBT_INPUT_ROOT = $(if $(filter compacted,$(WINTAP_DBT_INPUT_MODE)),$(WINTAP_DBT_COMPACTED_ROOT),$(WINTAP_DBT_RAW_SENSOR_DATASET)/raw_sensor)
WINTAP_DBT_START_DAY ?= $(if $(findstring ://,$(WINTAP_DBT_INPUT_ROOT)),,$(shell find "$(WINTAP_DBT_INPUT_ROOT)" -type d -name 'dayPK=*' 2>/dev/null | sed 's|.*/dayPK=||' | sort | head -1))
WINTAP_DBT_END_DAY ?= $(if $(findstring ://,$(WINTAP_DBT_INPUT_ROOT)),,$(shell find "$(WINTAP_DBT_INPUT_ROOT)" -type d -name 'dayPK=*' 2>/dev/null | sed 's|.*/dayPK=||' | sort | tail -1))

export WINTAP_DBT_DATASET
export WINTAP_DBT_RAW_SENSOR_DATASET
export WINTAP_DBT_INPUT_MODE
export WINTAP_DBT_COMPACTED_ROOT
export WINTAP_DBT_COMPACTED_WINDOW_VALIDATED
export WINTAP_DBT_DATABASE
export WINTAP_DBT_START_DAY
export WINTAP_DBT_END_DAY

fmt:
	$(UV_RUN) black $(packages)
	$(UV_RUN) isort $(packages)

fmt-check:
	$(UV_RUN) black --check $(packages)
	$(UV_RUN) isort --check $(packages)

lint:
	$(UV_RUN) mypy $(packages)
	$(UV_RUN) sqlfluff lint $(analytics)

test:
	$(UV_RUN) pytest

ci: fmt-check lint test dbt-build

venv:
	uv sync --all-extras --dev

rebuild-venv:
	rm -rf .venv
	uv sync --all-extras --dev

build:
	rm -rf dist/
	uv build

clean:
	rm -rf .venv dist build *.egg-info .pytest_cache .mypy_cache
	rm -rf $(DBT_DIR)/target $(DBT_DIR)/dbt_packages $(DBT_DIR)/logs

source-install:
	uv sync --dev

setup: venv cleanpynb

requirements:
	uv pip freeze > requirements.txt

cleanpynb:
	$(UV_RUN) nbstripout --install --attributes .gitattributes

dbt-check-output:
	@$(UV_RUN) --project . python scripts/check_dbt_config.py --output-only

dbt-check-config:
	@$(UV_RUN) --project . python scripts/check_dbt_config.py

print-dbt-config: dbt-check-config
	@echo "WINTAP_DATA_ROOT=$$WINTAP_DATA_ROOT"
	@echo "WINTAP_DBT_DATASET=$$WINTAP_DBT_DATASET"
	@echo "WINTAP_DBT_RAW_SENSOR_DATASET=$$WINTAP_DBT_RAW_SENSOR_DATASET"
	@echo "WINTAP_DBT_COMPACTED_ROOT=$$WINTAP_DBT_COMPACTED_ROOT"
	@echo "WINTAP_DBT_COMPACTED_WINDOW_VALIDATED=$$WINTAP_DBT_COMPACTED_WINDOW_VALIDATED"
	@echo "WINTAP_DBT_INPUT_MODE=$$WINTAP_DBT_INPUT_MODE"
	@echo "WINTAP_DBT_INPUT_ROOT=$$WINTAP_DBT_INPUT_ROOT"
	@case "$$WINTAP_DBT_INPUT_ROOT" in s3://*) echo "INPUT_SOURCE_TYPE=s3";; *) echo "INPUT_SOURCE_TYPE=local";; esac
	@echo "WINTAP_DBT_DATABASE=$$WINTAP_DBT_DATABASE"
	@echo "WINTAP_DBT_START_DAY=$$WINTAP_DBT_START_DAY"
	@echo "WINTAP_DBT_END_DAY=$$WINTAP_DBT_END_DAY"
	@echo "WINTAP_DBT_START_HOUR=$$WINTAP_DBT_START_HOUR"
	@echo "WINTAP_DBT_END_HOUR=$$WINTAP_DBT_END_HOUR"

dbt-check-source: dbt-check-config
	$(DBT) run-operation $(DBT_PROJECT_ARGS) validate_raw_sensor_source

dbt-debug: dbt-check-config
	$(DBT) debug $(DBT_PROJECT_ARGS)

dbt-build: dbt-check-config
	$(DBT) build $(DBT_PROJECT_ARGS)

# Input mode is independent of DBT's profile target (which remains `dev`).
dbt-build-compacted: override WINTAP_DBT_INPUT_MODE = compacted
dbt-build-compacted: dbt-check-config
	WINTAP_DBT_INPUT_MODE=compacted $(DBT) build $(DBT_PROJECT_ARGS)

dbt-test-compacted: override WINTAP_DBT_INPUT_MODE = compacted
dbt-test-compacted: dbt-check-config
	WINTAP_DBT_INPUT_MODE=compacted $(DBT) test $(DBT_PROJECT_ARGS)

dbt-test: dbt-check-config
	$(DBT) test $(DBT_PROJECT_ARGS)

dbt-docs: dbt-check-config
	$(DBT) docs generate $(DBT_PROJECT_ARGS)

qa-pid-hash: dbt-check-config
	duckdb -cmd ".maxwidth 240" "$$WINTAP_DBT_DATABASE" < $(DBT_DIR)/qa/pid_hash_orphan_checks.sql

qa-dashboard: dbt-check-output
	$(UV_RUN) --project . marimo run notebooks/wintap_dbt_overview.py

qa-pidstat: dbt-check-output
	$(UV_RUN) --project . marimo run ../Lintap/teletap/grokdata_marimo.py

.PHONY: fmt fmt-check lint test ci venv rebuild-venv build clean source-install setup requirements cleanpynb dbt-check-output dbt-check-config dbt-check-source print-dbt-config dbt-debug dbt-build dbt-build-compacted dbt-test-compacted dbt-test dbt-docs qa-pid-hash qa-dashboard qa-pidstat
