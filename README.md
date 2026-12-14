# Flood Insurance Data Platform

Batch and streaming data pipelines for FEMA's National Flood Insurance Program (NFIP). The batch pipeline measures claim payments by loss month and policy exposure at month-end.

## Architecture

```mermaid
flowchart LR
    A[OpenFEMA Parquet] --> B[Staged release]
    B --> C[Databricks Bronze]
    C --> D[Silver Delta tables]
    D --> E[Gold state-month reporting]
    F[Airflow] --> E
    B --> G[DuckDB staging]
    G --> H[SQL Server marts]
    I[Simulated claim events] --> J[Kafka]
    J --> K[Spark Structured Streaming]
    K --> L[Local Delta table]
```

The SQL Server reporting path and local streaming experiment run separately from the Databricks batch pipeline.

## Stack

| Layer | Tools |
| --- | --- |
| Ingestion | Python, OpenFEMA Parquet, DuckDB |
| Cloud batch | Databricks, PySpark, Delta Lake |
| Reporting | SQL Server 2022, T-SQL, columnstore indexes |
| Orchestration | Apache Airflow 3.1.7 |
| Local streaming | Kafka (Confluent Platform 7.8), Spark 3.5.8, Delta Lake 3.3.2 |
| Validation | DuckDB reference queries, reconciliation scripts |
| Local environment | Docker Compose, Python, uv |

## Results

| Check | Recorded result |
| --- | --- |
| Nationwide batch | 2,731,064 claims and 74,778,941 policy terms |
| 2023 reporting | 684 verified state-month rows across 57 geography codes |
| Local Spark exposure benchmark | 8.07 s to 4.34 s median, 46% reduction |
| Databricks Photon benchmark | 673 ms baseline, 700 ms grouped; no speedup |
| Sustained Kafka recovery | 3,000,001 accepted unique IDs, 12 injected faults, zero missing or duplicate accepted IDs |

## Repository layout

| Directory | Purpose |
| --- | --- |
| scripts/ | Download, stage and reconcile source releases |
| databricks/ | Bronze and Silver loads, Delta merges and reporting |
| airflow/ | Databricks job orchestration and backfills |
| sql/ | SQL Server marts and independent reference queries |
| streaming/ | Kafka producer, Spark consumer and recovery tests |
| bench/ | Spark and Databricks exposure benchmarks |
| docs/ | Profiles, verification results and engineering notes |

## Run the batch pipeline

Use Python with uv, Docker for local services, and a Databricks workspace for the cloud batch. From the repository root:

```sh
uv run --locked python scripts/download.py
uv run --locked python scripts/stage_national.py
```

The source download requires about 2.63 GB. Copy `.env.example` to `.env` and fill in the Databricks host and token before staging. Set the job IDs after creating the jobs. SQL Server uses a separate local password as described in its setup guide.

Follow the [national load and reporting guide](docs/national/README.md) to stage a release, run the notebooks and publish the reporting year through Airflow. The [SQL Server guide](docs/national/sqlserver.md) covers the separate T-SQL implementation and monthly refreshes.

## Streaming and recovery

The [streaming guide](streaming/README.md) describes the local Kafka and Spark setup. Events are synthetic. Spark uses a two-hour event-time watermark, event-ID deduplication and a persistent checkpoint. The sustained test reconciles accepted IDs after failures before and after Delta commits, driver termination and broker restarts.

## Performance and validation

- [Local Spark benchmark](bench/national/README.md): policy interval pre-aggregation and independent monthly reconciliation.
- [Databricks SQL benchmark](bench/national/warehouse.md): controlled comparison on a Photon warehouse, where pre-aggregation did not improve runtime.
- [National reporting results](docs/national/gold_verification.json): reconciliation of all eight reporting measures.
- [Streaming recovery results](streaming/sustained-result.json): exact ID audit and recovery timings.
- [Build issues](docs/quality/build-issues.md): boundary conditions and recovery checks.

## Florida pilot

The [Florida profile](docs/profile/florida-2023/README.md) establishes the reporting rules. Active contract counts and insured unit counts are separate measures; coverage is counted once per contract. Claim payments are grouped by loss month, not disbursement month.

The pilot includes [Delta replay verification](databricks/README.md), [SQL Server marts](sql/server/README.md), [monthly Airflow backfill](airflow/README.md) and [local exposure benchmarks](bench/README.md).

## License

MIT. See [LICENSE](LICENSE).
