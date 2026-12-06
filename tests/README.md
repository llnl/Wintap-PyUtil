# PyUtil test inventory

The maintained default PyUtil suite runs from the repository root with:

```bash
uv run --locked pytest -q
```

Local DBT contract-mode integration uses only generated fixtures and runs with:

```bash
uv run --locked pytest tests/test_compacted_inputs.py -q
```

The fixed-contract writer has a separate DuckDB 2.0.0 environment and suite:

```bash
uv run --project extras/raw-sensor-compact --locked pytest -q
```

No maintained test command writes/deletes live S3 data. Historical entity and
coordination test trees were retired with their owning runtime integration.
