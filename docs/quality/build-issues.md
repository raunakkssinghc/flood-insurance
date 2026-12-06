# NFIP build issues

## Summary by category

| Category | Entries |
|---|---:|
| Backfill | 1 |
| Exposure calculation | 2 |
| Spark performance | 2 |
| Recovery test | 2 |

## Backfill

| ID | Source | Detail | Resolution |
|---|---|---|---|
| BF-01 | Airflow | The first local attempt timed out before submitting the national 2023 job. The cause is still unknown. | The retry finished. All eight measures matched the references across 684 state-months. [Verified run](../national/gold_verification.json) |

## Exposure calculation

| ID | Source | Detail | Resolution |
|---|---|---|---|
| EX-01 | Florida policy terms | At December month-end, 1,115,731 contract rows covered 1,752,488 insured units. | Keep the contract count and sum `policyCount` for insured units. Count each contract's coverage once. [Florida profile](../profile/florida-2023/README.md) |
| EX-02 | February backfill | 4,885 terms started on February 28 and 5,212 ended that day. | Include terms effective on month-end and exclude terms terminating that day. The persisted row matched the February reference. [Backfill check](../../airflow/README.md#verification) |

## Spark performance

| ID | Source | Detail | Resolution |
|---|---|---|---|
| SP-01 | Month-end exposure query | A running sum barely changed the Florida median, from 1.617 s to 1.611 s. Grouping terms by effective and termination dates took 1.459 s. [Florida trials](../../bench/README.md) | For the national query, group terms by state and active month range before the calendar join. Median runtime fell from 8.07 s to 4.34 s. All four measures matched DuckDB. [National trials](../../bench/national/README.md) |

| SP-02 | Databricks Photon warehouse | Grouping did not improve the 36-month query: median execution was 673 ms baseline and 700 ms grouped. | Retain the baseline for this warehouse workload. Both plans matched all 2,021 reference rows. [Warehouse trials](../../bench/national/warehouse.md) |

## Recovery test

| ID | Source | Detail | Resolution |
|---|---|---|---|
| ST-01 | Kafka to Delta | Two injected exceptions interrupted the first microbatch, one before the Delta write and one after the commit but before Spark recorded completion. | Resume from the same checkpoint and reuse the topic and batch ID for the Delta transaction. After replay and bulk catch-up, each of the 1,000,052 expected IDs appeared once, with zero unexpected IDs. [Test procedure](../../streaming/README.md) and [run output](../../streaming/recovery-result.json) |
| ST-02 | Sustained Kafka load | Twelve injected failures occurred while the producer was active, including driver termination and broker restarts. | Reuse the checkpoint and audit accepted IDs. All 3,000,001 expected IDs appeared once, with zero missing, duplicate or unexpected IDs. [Sustained results](../../streaming/sustained-result.json) |
