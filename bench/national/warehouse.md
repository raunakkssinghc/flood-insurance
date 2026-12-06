# Databricks month-end exposure benchmark

Run `uv run python bench/national/warehouse.py` from the repository root. It uses the existing Databricks credentials, the nationwide Silver policy table and the original local OpenFEMA policy Parquet. The runner expects one eligible single-cluster serverless SQL warehouse.

The run pinned Delta version 8 for all statements and checked the release count of 74,778,941 policies. Both queries calculate 36 month-ends from January 2021 through December 2023. The baseline joins policy terms to the calendar. The candidate groups terms by state and active month range before the join. Each output is sorted, then compared row by row with four measures from an independent DuckDB query.

One warm-up per plan precedes five measured trials per plan. The order reverses each round. A timestamp column makes result reuse detectable. The verifier also checks the warehouse ID and the result-cache flag on every statement.

| Median over five runs | Baseline | Grouped |
|---|---:|---:|
| Server execution | 673 ms | 700 ms |
| Server total | 938 ms | 993 ms |
| Shuffle sent over the network | 0 bytes | 0 bytes |
| Shuffle read (system query history) | 0 bytes | 0 bytes |
| Local disk spill | 0 bytes | 0 bytes |

On this 2X-Small Photon warehouse running Databricks SQL 2026.47, grouping took 27 ms longer at the median. Execution times overlapped, ranging from 653 to 815 ms for the baseline and 665 to 720 ms for the grouped plan. All twelve outputs matched the same 2,021 state-month rows. The measured runs had warm data caches and no result-cache hits. Each read three Delta files after pruning.

The [trial results](../../docs/national/warehouse_benchmark.json) include the shuffle-read counter from the settled query history for all twelve statements.

The plan excerpts show the operators Databricks selected. Each excerpt omits the wall-clock literal projected as `run_time`. [Baseline plan](plans/baseline.txt) and [grouped plan](plans/grouped.txt)

The raw folder under `data/benchmarks/warehouse-<UTC run time>/` contains the SQL, both `EXPLAIN FORMATTED` physical plans, the statement results, DuckDB reference and warehouse configuration. `history-api.json` holds per-query counters. `verified.json` records trial timings and medians. If only history retrieval needs a retry, pass that folder to `--metrics-only`. The [single-year local benchmark](README.md) uses a different period and engine.
