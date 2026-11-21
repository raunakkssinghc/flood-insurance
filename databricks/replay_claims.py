# Databricks notebook source
from delta.tables import DeltaTable

source = spark.read.parquet("/Volumes/workspace/flood_insurance/raw/replay_claims.parquet")
source.createOrReplaceTempView("replay_source")
expected = source.count()
assert expected > 0 and source.select("id").distinct().count() == expected
target = "workspace.flood_insurance.claim_replay_check"

# Dedicate this table to replay checks; the production tables live separately.
spark.sql(f"CREATE OR REPLACE TABLE {target} USING DELTA AS SELECT * FROM replay_source WHERE false")

def merge_claims():
    (DeltaTable.forName(spark, target).alias("t")
        .merge(source.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll(condition="NOT (t.netBuildingPaymentAmount <=> s.netBuildingPaymentAmount)")
        .whenNotMatchedInsertAll()
        .execute())

def verify():
    actual = spark.table(target)
    assert actual.count() == expected
    assert actual.exceptAll(source).isEmpty() and source.exceptAll(actual).isEmpty()

merge_claims()
verify()
merge_claims()
verify()
metrics = DeltaTable.forName(spark, target).history(1).select("operationMetrics").first()[0]
assert int(metrics["numTargetRowsInserted"]) == int(metrics["numTargetRowsUpdated"]) == 0
dbutils.notebook.exit(f"{expected} claims matched on both runs; 0 inserts and 0 updates on replay")
