# Flood Insurance Data Platform

A Florida condominium contract can cover multiple units. In December 2023 the NFIP extract contains 1,115,731 active Florida contract rows covering 1,752,488 insured units. The exposure mart keeps both counts and sums coverage once per contract. The claims mart groups net building, contents and increased-cost-of-compliance payments by the month of loss.

## Batch and reporting

The [Florida profile](docs/profile/florida-2023/README.md) uses OpenFEMA v3 Parquet files and includes policy terms that started before 2023. To reproduce it from the repository root:

```sh
uv run --locked python scripts/download.py
uv run --locked python scripts/profile.py
uv run --locked python scripts/stage_florida.py
```

The download requires about 2.63 GB. The profile records the source ETags and produces independent monthly references in DuckDB.

- [Databricks batch](databricks/README.md): load 10,300 claims and 2,198,643 policy terms into Bronze and Silver Delta tables. Replaying the same release inserted and updated zero Silver rows. IDs have been checked within this release.
- [SQL Server marts](sql/server/README.md): load the same staged fields into columnstore tables and refresh a state-month with T-SQL. All 12 months reconciled to the profile, including $661,929,613.17 in net payments for 2023 losses.
- [Airflow backfill](airflow/README.md): submit one calendar month to a Databricks job over Silver. Airflow previewed all 12 intervals. The February cloud run verified the persisted Delta row against the reference.
- [Spark benchmark](bench/README.md): compare three exposure queries on the same Florida Parquet. Grouping terms with identical effective and termination dates before the calendar join reduced median local runtime from 1.617 s to 1.459 s in six trials per plan.

## Simulated claim stream

The [streaming experiment](streaming/README.md) uses a separate Kafka topic, Spark Structured Streaming and a local Delta table. The producer sent 1,050,059 records, including repeated IDs and a deliberately late event. Spark used a two-hour watermark. Two injected exceptions interrupted the first microbatch on either side of its Delta commit. The recovery and scale checks found zero missing, duplicate or unexpected IDs. The [run output](streaming/recovery-result.json) records the failures, watermark and exact ID counts.
