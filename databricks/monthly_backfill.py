# Databricks notebook source
import json
import re
from calendar import monthrange
from datetime import date, timedelta

for parameter in ("snapshot", "interval_start", "interval_end"):
    dbutils.widgets.text(parameter, "")

snapshot = dbutils.widgets.get("snapshot")
if not re.fullmatch(r"[0-9a-f]{16}", snapshot):
    raise ValueError("Expected the snapshot key printed by stage_florida.py")

interval_start = date.fromisoformat(dbutils.widgets.get("interval_start"))
interval_end = date.fromisoformat(dbutils.widgets.get("interval_end"))
month_end = interval_start.replace(day=monthrange(interval_start.year, interval_start.month)[1])
if interval_start.year != 2023 or interval_start.day != 1 or interval_end != month_end + timedelta(days=1):
    raise ValueError("Expected one complete calendar month in 2023 with an exclusive interval end")

source = spark.sql(
    """
    WITH claims AS (
        SELECT count(*) AS source_claim_rows,
               count(*) FILTER (WHERE dateOfLoss >= :interval_start AND dateOfLoss < :interval_end) AS claim_rows,
               sum(netBuildingPaymentAmount) FILTER
                   (WHERE dateOfLoss >= :interval_start AND dateOfLoss < :interval_end) AS net_building_paid,
               sum(netContentsPaymentAmount) FILTER
                   (WHERE dateOfLoss >= :interval_start AND dateOfLoss < :interval_end) AS net_contents_paid,
               sum(netIccPaymentAmount) FILTER
                   (WHERE dateOfLoss >= :interval_start AND dateOfLoss < :interval_end) AS net_icc_paid
        FROM workspace.flood_insurance.silver_fl23_claims
        WHERE snapshot = :snapshot AND state = 'FL'
    ), exposed_terms AS (
        SELECT policyCount, totalBuildingInsuranceCoverage, totalContentsInsuranceCoverage,
               policyEffectiveDate <= :month_end AND policyTerminationDate > :month_end AS active
        FROM workspace.flood_insurance.silver_fl23_policies
        WHERE snapshot = :snapshot AND propertyState = 'FL'
    ), exposure AS (
        SELECT count(*) AS source_term_rows,
               count(*) FILTER (WHERE active) AS active_term_rows,
               sum(policyCount) FILTER (WHERE active) AS policies_in_force,
               sum(totalBuildingInsuranceCoverage) FILTER (WHERE active) AS building_coverage,
               sum(totalContentsInsuranceCoverage) FILTER (WHERE active) AS contents_coverage
        FROM exposed_terms
    )
    SELECT :snapshot AS snapshot, :interval_start AS month_start, :month_end AS month_end,
           claims.*, exposure.*
    FROM claims CROSS JOIN exposure
    """,
    args={
        "snapshot": snapshot,
        "interval_start": interval_start,
        "interval_end": interval_end,
        "month_end": month_end,
    },
)
monthly_row = source.first()
if monthly_row.source_claim_rows == 0 or monthly_row.source_term_rows == 0:
    raise ValueError(f"Both Florida Silver sources must contain snapshot {snapshot} before monthly processing")

monthly = spark.createDataFrame([monthly_row], schema=source.schema).drop("source_claim_rows", "source_term_rows")
monthly.createOrReplaceTempView("florida_monthly_input")
target = "workspace.flood_insurance.monthly_fl23"
key = {"snapshot", "month_start"}
changed = " OR ".join(f"NOT (t.{col} <=> s.{col})" for col in monthly.columns if col not in key)
spark.sql(f"CREATE TABLE IF NOT EXISTS {target} USING DELTA AS SELECT * FROM florida_monthly_input WHERE false")
write_result = spark.sql(
    f"""
    MERGE INTO {target} AS t
    USING florida_monthly_input AS s
    ON t.snapshot = s.snapshot AND t.month_start = s.month_start
    WHEN MATCHED AND ({changed}) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """
).first()
persisted = spark.sql(
    f"SELECT * FROM {target} WHERE snapshot = :snapshot AND month_start = :month_start",
    args={"snapshot": snapshot, "month_start": interval_start},
).select(*monthly.columns).take(2)
if persisted != monthly.collect():
    raise RuntimeError(f"{target} does not contain exactly one matching row for {snapshot}, {interval_start}")

dbutils.notebook.exit(json.dumps({"row": persisted[0].asDict(), "merge": write_result.asDict()}, default=str))
