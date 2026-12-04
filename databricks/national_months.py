# Databricks notebook source
import json
import re
from datetime import date

SCHEMA = "workspace.flood_insurance"
TARGET = f"{SCHEMA}.gold_us_state_month"

for parameter in ("snapshot", "report_year"):
    dbutils.widgets.text(parameter, "")

snapshot = dbutils.widgets.get("snapshot")
year = int(dbutils.widgets.get("report_year"))
if not re.fullmatch(r"[0-9a-f]{16}", snapshot) or not 1900 <= year <= 2100:
    raise ValueError("Expected a release snapshot and a four-digit report year")

manifest = json.loads(dbutils.fs.head(f"/Volumes/workspace/flood_insurance/raw/national/{snapshot}/manifest.json"))
for dataset in ("claims", "policies"):
    actual = spark.table(f"{SCHEMA}.silver_us_{dataset}").where(f"snapshot = '{snapshot}'").count()
    if manifest["snapshot"] != snapshot or actual != manifest["rows"][dataset]:
        raise ValueError(f"Incomplete Silver load for {dataset}: {actual} rows")


report = spark.sql(
    f"""
    WITH months AS (
        SELECT month_start, last_day(month_start) AS month_end
        FROM (SELECT explode(sequence(:first_month, :last_month, INTERVAL 1 MONTH)) AS month_start)
    ), payouts AS (
        SELECT coalesce(nullif(trim(state), ''), 'UNKNOWN') AS state_code,
               last_day(dateOfLoss) AS month_end, count(*) AS claim_rows,
               sum(netBuildingPaymentAmount) AS net_building_paid,
               sum(netContentsPaymentAmount) AS net_contents_paid,
               sum(netIccPaymentAmount) AS net_icc_paid
        FROM {SCHEMA}.silver_us_claims
        WHERE snapshot = :snapshot AND dateOfLoss >= :first_month AND dateOfLoss < :next_year
        GROUP BY 1, 2
    ), policy_bounds AS (
        SELECT coalesce(nullif(trim(propertyState), ''), 'UNKNOWN') AS state_code,
               greatest(last_day(policyEffectiveDate), last_day(:first_month)) AS enter_month,
               least(last_day(policyTerminationDate), last_day(:next_year)) AS leave_month,
               policyCount, totalBuildingInsuranceCoverage, totalContentsInsuranceCoverage
        FROM {SCHEMA}.silver_us_policies
        WHERE snapshot = :snapshot AND policyEffectiveDate <= last_day(:last_month)
          AND policyTerminationDate > last_day(:first_month)
    ), policy_intervals AS (
        SELECT state_code, enter_month, leave_month, count(*) AS active_term_rows,
               sum(policyCount) AS policies_in_force,
               sum(totalBuildingInsuranceCoverage) AS building_coverage,
               sum(totalContentsInsuranceCoverage) AS contents_coverage
        FROM policy_bounds
        WHERE enter_month < leave_month
        GROUP BY 1, 2, 3
    ), exposure AS (
        SELECT /*+ BROADCAST(m) */ i.state_code, m.month_end,
               sum(i.active_term_rows) AS active_term_rows,
               sum(i.policies_in_force) AS policies_in_force,
               sum(i.building_coverage) AS building_coverage,
               sum(i.contents_coverage) AS contents_coverage
        FROM policy_intervals i JOIN months m ON i.enter_month <= m.month_end AND i.leave_month > m.month_end
        GROUP BY 1, 2
    ), geography AS (
        SELECT state_code FROM payouts UNION SELECT state_code FROM exposure
    )
    SELECT :snapshot AS snapshot, :report_year AS report_year, g.state_code,
           m.month_start, m.month_end, coalesce(p.claim_rows, 0) AS claim_rows,
           p.net_building_paid, p.net_contents_paid, p.net_icc_paid,
           coalesce(e.active_term_rows, 0) AS active_term_rows,
           e.policies_in_force, e.building_coverage, e.contents_coverage
    FROM geography g CROSS JOIN months m
    LEFT JOIN payouts p ON p.state_code = g.state_code AND p.month_end = m.month_end
    LEFT JOIN exposure e ON e.state_code = g.state_code AND e.month_end = m.month_end
    """,
    args={
        "snapshot": snapshot,
        "report_year": year,
        "first_month": date(year, 1, 1),
        "last_month": date(year, 12, 1),
        "next_year": date(year + 1, 1, 1),
    },
)

keys = ["month_end", "state_code"]
rows = report.orderBy(*keys).collect()
geography = {row.state_code for row in rows}
if len(rows) != 12 * len(geography) or len({(row.month_end, row.state_code) for row in rows}) != len(rows):
    raise RuntimeError("Expected one row for each geography in each of the twelve reporting months")

output = spark.createDataFrame(rows, report.schema)
predicate = f"snapshot = '{snapshot}' AND report_year = {year}"
output.limit(0).write.format("delta").mode("ignore").partitionBy("snapshot", "report_year").saveAsTable(TARGET)
output.write.format("delta").mode("overwrite").option("replaceWhere", predicate).saveAsTable(TARGET)
persisted = spark.table(TARGET).where(predicate).select(*output.columns).orderBy(*keys).collect()
if persisted != rows:
    raise RuntimeError("Gold rows do not match the computed state-month report")

dbutils.notebook.exit(json.dumps({"table": TARGET, "snapshot": snapshot, "report_year": year,
                                 "geography_count": len(geography), "state_month_rows": len(persisted),
                                 "rows": [row.asDict() for row in persisted]}, default=str))
