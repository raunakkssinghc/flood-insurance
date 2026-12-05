"""Compare national month-end exposure plans on the same OpenFEMA Parquet."""

import argparse
import csv
import json
import platform
import statistics
import sys
import time
from datetime import date
from pathlib import Path



MEASURES = ("active_term_rows", "policies_in_force", "building_coverage", "contents_coverage")
MONTHS = """
    SELECT last_day(explode_day) AS month_end
    FROM (SELECT explode(sequence(DATE '2023-01-01', DATE '2023-12-01', INTERVAL 1 MONTH)) AS explode_day)
"""
POLICIES = """
    SELECT coalesce(nullif(trim(propertyState), ''), 'UNKNOWN') AS state_code,
           policyEffectiveDate AS effective_date, policyTerminationDate AS termination_date,
           policyCount AS policy_units, totalBuildingInsuranceCoverage AS building,
           totalContentsInsuranceCoverage AS contents
    FROM raw_policies
    WHERE policyEffectiveDate <= DATE '2023-12-31' AND policyTerminationDate > DATE '2023-01-31'
"""
BASELINE = """
    SELECT /*+ BROADCAST(m) */ m.month_end, p.state_code,
           count(*) AS active_term_rows, sum(p.policy_units) AS policies_in_force,
           sum(p.building) AS building_coverage, sum(p.contents) AS contents_coverage
    FROM policies p
    JOIN months m ON p.effective_date <= m.month_end AND p.termination_date > m.month_end
    GROUP BY m.month_end, p.state_code
"""
GROUPED = """
    WITH month_boundaries AS (
        SELECT state_code, greatest(last_day(effective_date), DATE '2023-01-31') AS enter_month,
               least(last_day(termination_date), DATE '2024-01-31') AS leave_month,
               policy_units, building, contents
        FROM policies
    ), intervals AS (
        SELECT state_code, enter_month, leave_month, count(*) AS term_rows,
               sum(policy_units) AS policy_units, sum(building) AS building, sum(contents) AS contents
        FROM month_boundaries
        WHERE enter_month < leave_month
        GROUP BY state_code, enter_month, leave_month
    )
    SELECT /*+ BROADCAST(m) */ m.month_end, i.state_code, sum(i.term_rows) AS active_term_rows,
           sum(i.policy_units) AS policies_in_force, sum(i.building) AS building_coverage,
           sum(i.contents) AS contents_coverage
    FROM intervals i
    JOIN months m ON i.enter_month <= m.month_end AND i.leave_month > m.month_end
    GROUP BY m.month_end, i.state_code
"""


def expected_results(path):
    with path.open(newline="", encoding="utf-8") as file:
        reference = {}
        for row in csv.DictReader(file):
            key = (date.fromisoformat(row["month_end"]), row["state_code"])
            if key in reference:
                raise ValueError(f"Duplicate reference key {key}")
            reference[key] = tuple(int(row[name]) if row[name] else None for name in MEASURES)
    if {(day.year, day.month) for day, _ in reference} != {(2023, month) for month in range(1, 13)}:
        raise ValueError("Expected the 12 exposure months of 2023 in the reference")
    return reference


def run_query(spark, name, query, reference, show_plan=False):
    start = time.perf_counter()
    result = spark.sql(query)
    rows = result.collect()
    seconds = time.perf_counter() - start
    actual = {(row.month_end, row.state_code): tuple(row[measure] for measure in MEASURES) for row in rows}
    if len(rows) != len(actual):
        raise ValueError(f"{name} returned duplicate state-month keys")
    if actual.keys() != reference.keys():
        raise ValueError(f"{name} missing keys {reference.keys() - actual.keys()} "
                         f"and extra keys {actual.keys() - reference.keys()}")
    for key, expected in reference.items():
        if actual[key] != expected:
            raise ValueError(f"{name} at {key} returned {actual[key]}, expected {expected}")
    if show_plan:
        print(f"{name} physical plan", file=sys.stderr)
        print(result._jdf.queryExecution().executedPlan().toString(), file=sys.stderr)
    print(f"{name} {seconds:.3f}s, {len(actual)} state-months verified", file=sys.stderr, flush=True)
    return seconds


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("policies", type=Path, help="national NfipPolicies.parquet")
    parser.add_argument("--expected", type=Path, default=Path(__file__).resolve().parents[2]
                        / "docs/national/benchmark_reference.csv")
    parser.add_argument("--runs", type=int, default=4, help="measured runs per plan")
    parser.add_argument("--output", type=Path, help="write the JSON report")
    parser.add_argument("--plans", action="store_true", help="print executed plans after warm-up")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")

    reference = expected_results(args.expected)
    spark = (SparkSession.builder.appName("National 2023 exposure benchmark").master("local[4]")
             .config("spark.sql.shuffle.partitions", "32")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        raw = spark.read.parquet(args.policies.resolve().as_uri())
        raw.createOrReplaceTempView("raw_policies")
        input_rows = raw.count()
        spark.sql(POLICIES).createOrReplaceTempView("policies")
        spark.sql(MONTHS).createOrReplaceTempView("months")
        plans = {"baseline": BASELINE, "grouped_intervals": GROUPED}
        warmups = {
            name: run_query(spark, name, query, reference, args.plans)
            for name, query in plans.items()
        }
        measurements = []
        for index in range(args.runs):
            order = list(plans) if index % 2 == 0 else list(reversed(plans))
            for name in order:
                seconds = run_query(spark, name, plans[name], reference)
                measurements.append({"plan": name, "seconds": round(seconds, 6)})
        medians = {
            name: statistics.median(run["seconds"] for run in measurements if run["plan"] == name)
            for name in plans
        }
        states = {state for _, state in reference}
        report = {
            "input": {
                "file": args.policies.name,
                "policy_rows": input_rows,
                "parquet_bytes": args.policies.stat().st_size,
            },
            "runtime": {
                "spark": spark.version,
                "java": spark._jvm.java.lang.System.getProperty("java.version"),
                "python": platform.python_version(),
                "os": f"{platform.system()} {platform.release()}",
                "master": spark.sparkContext.master,
                "driver_max_heap_bytes": spark._jvm.java.lang.Runtime.getRuntime().maxMemory(),
                "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
                "adaptive_execution": spark.conf.get("spark.sql.adaptive.enabled") == "true",
            },
            "verification": {
                "state_month_keys": len(reference),
                "geography_labels": len(states),
                "unknown_state_month_keys": sum(state == "UNKNOWN" for _, state in reference),
                "measures": list(MEASURES),
                "null_measure_values": sum(value is None for values in reference.values() for value in values),
                "matched_policy_month_pairs": sum(values[0] for values in reference.values()),
                "maximum_group_month_pairs_per_geography": 364,
                "reference": args.expected.name,
            },
            "warmup_seconds": {name: round(seconds, 6) for name, seconds in warmups.items()},
            "measured_runs": measurements,
            "median_seconds": {name: round(seconds, 6) for name, seconds in medians.items()},
            "median_baseline_over_grouped_intervals": round(
                medians["baseline"] / medians["grouped_intervals"], 3
            ),
        }
        serialized = json.dumps(report, indent=2) + "\n"
        if args.output:
            args.output.write_text(serialized, encoding="utf-8", newline="\n")
        print(serialized, end="")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
