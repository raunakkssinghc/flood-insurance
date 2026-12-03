"""Benchmark Spark plans for the Florida 2023 monthly exposure mart."""

import argparse
import calendar
import csv
import json
import platform
import statistics
import sys
import time
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession


MEASURES = ("active_term_rows", "policies_in_force", "building_coverage", "contents_coverage")
MONTHS = """
    SELECT last_day(explode_day) AS month_end
    FROM (SELECT explode(sequence(DATE '2023-01-01', DATE '2023-12-01', INTERVAL 1 MONTH)) AS explode_day)
"""
BASELINE = """
    WITH totals AS (
        SELECT /*+ BROADCAST(m) */ m.month_end, count(*) AS active_term_rows,
               sum(p.policyCount) AS policies_in_force,
               sum(p.totalBuildingInsuranceCoverage) AS building_coverage,
               sum(p.totalContentsInsuranceCoverage) AS contents_coverage
        FROM policies p
        JOIN months m ON p.policyEffectiveDate <= m.month_end AND p.policyTerminationDate > m.month_end
        GROUP BY m.month_end
    )
    SELECT m.month_end, coalesce(t.active_term_rows, 0) AS active_term_rows,
           t.policies_in_force, t.building_coverage, t.contents_coverage
    FROM months m LEFT JOIN totals t USING (month_end)
    ORDER BY m.month_end
"""
OPTIMIZED = """
    WITH boundaries AS (
        SELECT greatest(last_day(policyEffectiveDate), DATE '2023-01-31') AS enter_month,
               last_day(policyTerminationDate) AS leave_month,
               policyCount, totalBuildingInsuranceCoverage, totalContentsInsuranceCoverage
        FROM policies
        WHERE policyEffectiveDate < policyTerminationDate
          AND policyEffectiveDate < DATE '2024-01-01'
          AND policyTerminationDate > DATE '2023-01-31'
    ), boundary_totals AS (
        SELECT enter_month, least(leave_month, DATE '2024-01-31') AS leave_month,
               count(*) AS term_rows, sum(policyCount) AS policy_units,
               sum(totalBuildingInsuranceCoverage) AS building,
               sum(totalContentsInsuranceCoverage) AS contents
        FROM boundaries
        WHERE enter_month < leave_month
        GROUP BY enter_month, least(leave_month, DATE '2024-01-31')
    ), events AS (
        SELECT event.month_end, event.direction, term_rows, policy_units, building, contents
        FROM boundary_totals
        LATERAL VIEW explode(array(
            named_struct('month_end', enter_month, 'direction', 1L),
            named_struct('month_end', leave_month, 'direction', -1L)
        )) e AS event
        WHERE event.month_end <= DATE '2023-12-31'
    ), deltas AS (
        SELECT month_end, sum(direction * term_rows) AS active_term_rows,
               sum(direction * policy_units) AS policies_in_force,
               sum(direction * building) AS building_coverage,
               sum(direction * contents) AS contents_coverage
        FROM events
        GROUP BY month_end
    ), totals AS (
        SELECT m.month_end,
               sum(coalesce(d.active_term_rows, 0)) OVER cumulative AS active_term_rows,
               sum(coalesce(d.policies_in_force, 0)) OVER cumulative AS policies_in_force,
               sum(coalesce(d.building_coverage, 0)) OVER cumulative AS building_coverage,
               sum(coalesce(d.contents_coverage, 0)) OVER cumulative AS contents_coverage
        FROM months m LEFT JOIN deltas d USING (month_end)
        WINDOW cumulative AS (ORDER BY m.month_end ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    )
    SELECT month_end, active_term_rows,
           CASE WHEN active_term_rows > 0 THEN policies_in_force END AS policies_in_force,
           CASE WHEN active_term_rows > 0 THEN building_coverage END AS building_coverage,
           CASE WHEN active_term_rows > 0 THEN contents_coverage END AS contents_coverage
    FROM totals
    ORDER BY month_end
"""


GROUPED_JOIN = """
    WITH groups AS (
        SELECT policyEffectiveDate AS starts, policyTerminationDate AS ends,
               count(*) AS contracts, sum(policyCount) AS units,
               sum(totalBuildingInsuranceCoverage) AS building,
               sum(totalContentsInsuranceCoverage) AS contents
        FROM policies GROUP BY policyEffectiveDate, policyTerminationDate
    )
    SELECT m.month_end, coalesce(sum(g.contracts), 0) AS active_term_rows,
           sum(g.units) AS policies_in_force, sum(g.building) AS building_coverage,
           sum(g.contents) AS contents_coverage
    FROM months m LEFT JOIN groups g ON g.starts <= m.month_end AND g.ends > m.month_end
    GROUP BY m.month_end ORDER BY m.month_end
"""


def expected_results(path):
    with path.open(newline="", encoding="utf-8") as file:
        expected = [
            (date.fromisoformat(row["month_end"]), *(int(row[measure]) for measure in MEASURES))
            for row in csv.DictReader(file)
        ]
    month_ends = [date(2023, month, calendar.monthrange(2023, month)[1]) for month in range(1, 13)]
    if [row[0] for row in expected] != month_ends:
        raise ValueError("Expected CSV must contain all 12 month ends of 2023 in order")
    return expected


def run_query(spark, name, query, expected, show_plan=False):
    start = time.perf_counter()
    result = spark.sql(query)
    actual = [tuple(row) for row in result.collect()]
    seconds = time.perf_counter() - start
    if len(actual) != len(expected):
        raise ValueError(f"{name} returned {len(actual)} rows, expected {len(expected)}")
    for actual_row, expected_row in zip(actual, expected):
        if actual_row != expected_row:
            raise ValueError(f"{name} returned {actual_row}, expected {expected_row}")
    if show_plan:
        print(f"{name} physical plan", file=sys.stderr)
        print(result._jdf.queryExecution().executedPlan().toString(), file=sys.stderr)
    print(f"{name} {seconds:.3f}s, 12 month ends verified", file=sys.stderr, flush=True)
    return seconds


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("policies", type=Path, help="staged Florida 2023 NfipPolicies.parquet")
    parser.add_argument("--expected", type=Path, default=Path(__file__).resolve().parents[1]
                        / "docs/profile/florida-2023/monthly_exposure.csv")
    parser.add_argument("--runs", type=int, default=6, help="measured runs per plan")
    parser.add_argument("--output", type=Path, help="write the JSON report to this path")
    parser.add_argument("--plans", action="store_true", help="print physical plans after warm-up")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")

    expected = expected_results(args.expected)
    spark = (SparkSession.builder.appName("Florida 2023 exposure benchmark").master("local[2]")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        spark.sql(MONTHS).createOrReplaceTempView("months")
        policies = spark.read.parquet(str(args.policies.resolve()))
        policies.createOrReplaceTempView("policies")
        input_rows = policies.count()
        plans = {"baseline": BASELINE, "boundary_deltas": OPTIMIZED, "grouped_join": GROUPED_JOIN}
        warmups = {
            name: run_query(spark, name, query, expected, args.plans)
            for name, query in plans.items()
        }
        measurements = []
        for index in range(args.runs):
            names = list(plans)
            offset = index % len(names)
            order = names[offset:] + names[:offset]
            if index % 2:
                order.reverse()
            for name in order:
                seconds = run_query(spark, name, plans[name], expected)
                measurements.append({"plan": name, "seconds": round(seconds, 6)})

        medians = {
            name: statistics.median(run["seconds"] for run in measurements if run["plan"] == name)
            for name in plans
        }
        report = {
            "input": {
                "snapshot": args.policies.parent.name,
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
                "month_ends": len(expected),
                "measures": list(MEASURES),
                "matched_policy_month_pairs": sum(row[1] for row in expected),
                "maximum_boundary_groups": len(expected) * (len(expected) + 1) // 2,
                "maximum_generated_boundary_events": len(expected) * (len(expected) + 1),
                "reference": args.expected.name,
            },
            "warmup_seconds": {name: round(seconds, 6) for name, seconds in warmups.items()},
            "measured_runs": measurements,
            "median_seconds": {name: round(seconds, 6) for name, seconds in medians.items()},
            "median_baseline_over_boundary_deltas": round(
                medians["baseline"] / medians["boundary_deltas"], 3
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
