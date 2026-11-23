# Databricks notebook source
import json
import re
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("snapshot", "")
snapshot = dbutils.widgets.get("snapshot")
if not re.fullmatch("[0-9a-f]{16}", snapshot):
    raise ValueError("Expected the snapshot key printed by stage_florida.py")

schema = "workspace.flood_insurance"
folder = f"/Volumes/workspace/flood_insurance/raw/florida_2023/{snapshot}"
datasets = {
    "claims": ("NfipClaims", [
        "id", "state", "dateOfLoss", "netBuildingPaymentAmount",
        "netContentsPaymentAmount", "netIccPaymentAmount",
    ]),
    "policies": ("NfipPolicies", [
        "id", "propertyState", "policyEffectiveDate", "policyTerminationDate",
        "policyCount", "totalBuildingInsuranceCoverage", "totalContentsInsuranceCoverage",
    ]),
}
report = {"snapshot": snapshot, "loads": {}}

for name, (file, columns) in datasets.items():
    start = time.monotonic()
    bronze = f"{schema}.bronze_fl23_{name}_{snapshot}"
    silver = f"{schema}.silver_fl23_{name}"
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {bronze} USING DELTA AS
                  SELECT * FROM parquet.`{folder}/{file}.parquet`""")
    source = spark.table(bronze).select(*columns).withColumn("snapshot", F.lit(snapshot))
    counts = source.agg(F.count("*"), F.countDistinct("id")).first()
    if counts[0] == 0 or counts[0] != counts[1]:
        raise ValueError(f"{bronze}: empty source or non-unique record IDs")
    source.createOrReplaceTempView("incoming")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM incoming WHERE false")
    # FEMA IDs are verified within one release. Keep releases separate.
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in columns if c != "id")
    target = DeltaTable.forName(spark, silver)
    (target.alias("t").merge(source.alias("s"), "t.snapshot = s.snapshot AND t.id = s.id")
        .whenMatchedUpdateAll(condition=changed).whenNotMatchedInsertAll().execute())
    metrics = target.history(1).select("operationMetrics").first()[0]
    current = target.toDF().filter(F.col("snapshot") == snapshot).select(*source.columns)
    if not source.exceptAll(current).isEmpty() or not current.exceptAll(source).isEmpty():
        raise RuntimeError(f"{silver}: rows differ from source")
    report["loads"][name] = {
        "rows": counts[0], "inserted": int(metrics["numTargetRowsInserted"]),
        "updated": int(metrics["numTargetRowsUpdated"]), "seconds": round(time.monotonic() - start, 2),
    }
    current.createOrReplaceTempView(name)

def records(query):
    return [r.asDict() for r in spark.sql(query).collect()]

report["monthly_claims"] = records("""
    SELECT last_day(dateOfLoss) AS loss_month_end, count(*) AS claim_rows,
           sum(netBuildingPaymentAmount) AS net_building_paid,
           sum(netContentsPaymentAmount) AS net_contents_paid, sum(netIccPaymentAmount) AS net_icc_paid
    FROM claims GROUP BY last_day(dateOfLoss) ORDER BY loss_month_end
""")
report["monthly_exposure"] = records("""
    WITH months AS (
        SELECT last_day(explode_day) AS month_end
        FROM (SELECT explode(sequence(DATE '2023-01-01', DATE '2023-12-01', INTERVAL 1 MONTH)) AS explode_day)
    )
    SELECT month_end, count(p.id) AS active_term_rows, sum(policyCount) AS policies_in_force,
           sum(totalBuildingInsuranceCoverage) AS building_coverage,
           sum(totalContentsInsuranceCoverage) AS contents_coverage
    FROM months LEFT JOIN policies p ON p.policyEffectiveDate <= month_end AND p.policyTerminationDate > month_end
    GROUP BY month_end ORDER BY month_end
""")
dbutils.notebook.exit(json.dumps(report, default=str))
