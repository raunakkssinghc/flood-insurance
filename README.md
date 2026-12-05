# Flood Insurance Data Platform

The national batch loads all **2,731,064 claim records** and **74,778,941 policy terms** in the OpenFEMA v3 release into Databricks Delta tables. The 2023 backfill produced [684 verified state-month rows](docs/national/state_month_2023.csv) across 57 geography codes. Source IDs are checked within each release. The 2023 marts group net payments by state and loss month and measure insured units and coverage at month-end.

- [Nationwide load and Airflow backfill](docs/national/README.md): stage the source files, load Bronze and Silver, and publish the state-month table.
- [Nationwide SQL Server marts](docs/national/sqlserver.md): refresh one month at a time with T-SQL and reconcile both marts against the source Parquet.
- [Nationwide Spark benchmark](bench/national/README.md): grouping terms by state and active month range lowered the median from **8.07 s to 4.34 s** across four warmed trials per plan on the same local compute. Every trial reproduced the independent monthly totals.

## Additional test results

- [Databricks exposure benchmark](bench/national/warehouse.md) compares 36 month-ends across five measured runs per plan. Median execution was 673 ms for the baseline and 700 ms for the grouped query.
- [Sustained Kafka recovery test](streaming/README.md#sustained-recovery-test) reconciles 3,000,001 accepted IDs after twelve failures during a 31-minute load.

[Build issues and recovery tests](docs/quality/build-issues.md)

## Florida pilot

A Florida condominium contract can cover multiple units. In December 2023 the NFIP extract contains 1,115,731 active Florida contract rows covering 1,752,488 insured units. The exposure mart keeps both counts and sums coverage once per contract. The claims mart groups net building, contents and increased-cost-of-compliance payments by the month of loss.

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
