# Flood Insurance Data Platform

How much did NFIP pay for Florida losses in 2023, and how much coverage was in force at each month-end? The first extract uses FEMA's v3 claims and policy snapshots. Claims follow the date of loss. Policies follow their effective and termination dates.

## Reproduce the Florida profile

From the repository root, with Python 3.11+ and uv:

```sh
uv run --locked python scripts/download.py
uv run --locked python scripts/profile.py
```

The downloader caches about 2.63 GB under `data/raw/`. It reuses complete files with matching size and ETag. The profile reads both Parquet files locally with DuckDB and writes four small CSVs under [docs/profile/florida-2023](docs/profile/florida-2023). Source releases can change. The [profile notes](docs/profile/florida-2023/README.md) identify the files used for the checked-in results.

## Databricks replay check

Generate the input with `uv run python -c "import duckdb, pathlib; duckdb.sql(pathlib.Path('sql/profile/replay_sample.sql').read_text())"`. Upload `data/replay_claims.parquet` to the managed volume `workspace.flood_insurance.raw`, import [replay_claims.py](databricks/replay_claims.py) as a Python notebook, and run it with serverless compute.

The notebook recreates its dedicated `workspace.flood_insurance.claim_replay_check` table. It merges 200 Florida claim records, compares all four columns with the source, replays the same input and checks Delta's operation metrics. The sample is ordered by record ID so a rerun on the same snapshot selects the same rows.

## Florida batch on Databricks

The [batch notebook](databricks/florida_batch.py) loads the full Florida inputs into Bronze and Silver Delta tables. See the [batch instructions](databricks/README.md) for staging, replay and comparison with the local monthly totals.
