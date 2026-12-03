# Florida 2023 Spark exposure benchmark

Run from the repository root with Spark 3.5, a supported Java and Python installation, and the staged Florida policy Parquet. Use the snapshot directory printed by the staging step.

```bash
spark-submit --driver-memory 2g bench/exposure.py \
  data/stage/florida_2023/23ebe790d5401656/NfipPolicies.parquet \
  --output docs/profile/florida-2023/exposure_benchmark.json
```

Set `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to your supported Python executable if needed. On Windows, invoke `spark-submit.cmd` and pass the command on one line. Add `--plans` to print the executed Spark plans after warm-up.

The baseline broadcasts the twelve month ends, matches terms using `effective_date <= month_end AND termination_date > month_end`, and aggregates the matching rows. The boundary-delta plan assigns each term its first active month-end and first inactive month-end. It groups terms by those two dates, then adds each group's counts and coverage at entry and subtracts them at exit. January captures terms carried into 2023, and exits after December share a January 2024 boundary. Terms with zero active month-ends contribute nothing. Running sums over the twelve calendar rows reconstruct month-end exposure. This benchmark uses the profiled release, whose policy counts and coverage amounts are populated.

All three plans use the same staged Parquet and Spark session with two local task slots, eight configured shuffle partitions and adaptive execution. One warm-up per plan precedes six measured runs per plan with rotating, reversed order. Each run times SQL planning through collection of all twelve result rows, including the Parquet scan. The script verifies active term rows, policy units, building coverage and contents coverage against the independent [DuckDB profile](../docs/profile/florida-2023/monthly_exposure.csv) after each run.

The [benchmark report](../docs/profile/florida-2023/exposure_benchmark.json) records timings, runtime settings and verification. The baseline matched 13,240,617 policy-month pairs. The boundary-delta plan groups the 2,198,643 terms into at most 78 month-boundary pairs before generating at most 156 signed events. These are logical row counts and bounds, and both plans use partial aggregation.

The third plan first aggregates terms with identical effective and termination dates, then joins those smaller groups to the calendar. Median local runtimes across six trials per plan were 1.617 s for the broadcast calendar join, 1.611 s for boundary deltas, and 1.459 s for the grouped join. The grouped join was 9.7% faster by median; the observed timing ranges overlapped. These measurements apply to the Florida Parquet on the recorded machine.
