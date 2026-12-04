# National 2023 Spark exposure benchmark

Run from the repository root with the full OpenFEMA v3 policy Parquet at `data/raw/NfipPolicies.parquet`, the project's DuckDB dependency, and Spark 3.5 with supported Java and Python versions.

```bash
uv run python bench/national/reference.py data/raw/NfipPolicies.parquet docs/national/benchmark_reference.csv
spark-submit --driver-memory 4g bench/national/exposure.py data/raw/NfipPolicies.parquet \
  --output docs/national/benchmark_exposure.json
```

On Windows, invoke `spark-submit.cmd` on one line. Set `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` where needed. Add `--plans` to print both executed Spark plans.

DuckDB computes the [reference](../../docs/national/benchmark_reference.csv) directly from policy dates and the twelve month-ends. Both engines group by trimmed property state and assign blank or missing states to `UNKNOWN`. Other published labels are retained. Only state-months with active terms appear in the output.

The Spark baseline broadcasts the same twelve month-ends, matches the raw terms and aggregates the resulting term-month pairs. The candidate first sums counts and coverage for terms with identical geography, first active month-end and first inactive month-end. It then matches those grouped intervals to the calendar and sums them by state and month. Terms active before the window start use January's month-end. Terms still active in December use January 2024 as the inactive boundary. A term ending on a month-end is inactive that day. Nested sums preserve SQL null behavior.

Both plans read the same Parquet with four local task slots, 32 configured shuffle partitions and adaptive execution. One warm-up per plan precedes four measured runs per plan in alternating order. Timings cover Spark SQL planning, execution and collection. Every run verifies all state-month keys and all four measures against the reference.

The [run report](../../docs/national/benchmark_exposure.json) records the input size, verification, runtime and measured trials.
