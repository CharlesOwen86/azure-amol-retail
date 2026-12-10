# Contributing

Thanks for improving this pipeline. Keep changes small, tested, and free of secrets.

## Setup

```bash
python3.11 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
make install
```

Copy examples, never commit the filled-in files:

```bash
cp .env.example .env
```

## Checks to run locally

```bash
make lint
make test
make scan
```

GitHub Actions runs the same Ruff + Pytest + scan job on Python 3.11. Unit tests must pass without PySpark, Java, Azure, or Databricks.

`python -m spark.local_run` is the no-cloud path: it copies sample CSVs into `data/lake/bronze` (ADF Copy stand-in) and writes silver parquet.

## Project conventions

- `spark/transforms.py` is the pandas implementation used by tests and `spark.local_run`.
- `spark/job.py` is the PySpark implementation for Databricks. Keep entity names, date formats, and silver columns in `spark/contract.py`.
- ADF Git JSON lives under `adf/`. Lookup must return the full array (`firstRowOnly: false`) and ForEach must iterate `@activity('LookupIngestManifest').output.value`.
- Sample Harbor Volt CSVs live in `data/source/`. Dirty rows (duplicates, null ids, zero quantity) stay in those files so tests prove the silver rules.
- Do not commit `.env`, storage keys, SAS tokens, client secrets, or lake dumps under `data/lake/bronze` and `data/lake/silver`.

## Pull requests

1. Branch from `main`.
2. Include tests for transform, ingest, or ADF JSON changes.
3. Describe whether you touched the local pandas run, the PySpark job, or ADF ARM.
