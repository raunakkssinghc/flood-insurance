# Databricks notebook source
import json
import re

from pyspark.sql import functions as F

for parameter in ("dataset", "snapshot", "expected_rows"):
    dbutils.widgets.text(parameter, "")

name = dbutils.widgets.get("dataset")
snapshot = dbutils.widgets.get("snapshot")
expected_rows = int(dbutils.widgets.get("expected_rows"))
fields = {
    "claims": ["id", "state", "dateOfLoss", "netBuildingPaymentAmount",
               "netContentsPaymentAmount", "netIccPaymentAmount"],
    "policies": ["id", "propertyState", "policyEffectiveDate", "policyTerminationDate",
                 "policyCount", "totalBuildingInsuranceCoverage", "totalContentsInsuranceCoverage"],
}
if name not in fields or not re.fullmatch("[0-9a-f]{16}", snapshot) or expected_rows <= 0:
    raise ValueError("Invalid dataset, release or expected count")

schema = "workspace.flood_insurance"
folder = f"/Volumes/workspace/flood_insurance/raw/national/{snapshot}/{name}"
bronze = f"{schema}.bronze_us_{name}_{snapshot}"
silver = f"{schema}.silver_us_{name}"
columns = fields[name]
if not spark.catalog.tableExists(bronze) and spark.read.parquet(folder).count() != expected_rows:
    raise ValueError("Staging is incomplete; finish the upload before creating Bronze")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {bronze} USING DELTA AS
              SELECT * FROM parquet.`{folder}`""")

source = (spark.table(bronze).select(*columns).withColumn("snapshot", F.lit(snapshot))
          .withColumn("batch", F.expr("id DIV 10000000")))
source.createOrReplaceTempView("release_input")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {silver} USING DELTA PARTITIONED BY (snapshot,batch)
              AS SELECT * FROM release_input WHERE false""")

# Separate commits by ID range so a retry can resume after a partial load.
def signature(frame):
    return {row.batch: (row.rows, row.ids, str(row.checksum)) for row in
            frame.groupBy("batch").agg(F.count("*").alias("rows"), F.countDistinct("id").alias("ids"),
                F.sum(F.xxhash64(*columns).cast("decimal(38,0)")).alias("checksum")).collect()}

expected = signature(source)
if sum(v[0] for v in expected.values()) != expected_rows or any(v[0] != v[1] for v in expected.values()):
    raise ValueError("Bronze count or unique ID check failed")
previous = signature(spark.table(silver).where(F.col("snapshot") == snapshot))
changed = " OR ".join(f"NOT(t.{c} <=> s.{c})" for c in columns if c != "id")
batches = []
for batch, (rows, _, _) in sorted(expected.items()):
    if previous.get(batch) == expected[batch]:
        batches.append({"batch": batch, "rows": rows, "action": "already verified"})
        continue
    merge = spark.sql(f"""
        MERGE INTO {silver} t USING (SELECT * FROM release_input WHERE batch={batch}) s
        ON t.snapshot='{snapshot}' AND t.batch={batch} AND t.id=s.id
        WHEN MATCHED AND ({changed}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).first()
    batches.append({"batch": batch, "rows": rows, "merge": merge.asDict()})
if signature(spark.table(silver).where(F.col("snapshot") == snapshot)) != expected:
    raise RuntimeError("Silver count, distinct IDs or projected-column checksum differs from Bronze")

dbutils.notebook.exit(json.dumps({"dataset": name, "snapshot": snapshot, "verified_rows": expected_rows,
                                  "batches": batches}, default=str))
