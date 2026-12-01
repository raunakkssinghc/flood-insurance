"""Run a finite Kafka-to-Delta catch-up from a durable streaming checkpoint."""

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

SCHEMA = "event_id string, event_time timestamp, state string, amount_cents long"
FAILURE = "injected streaming failure"


def kafka_events(spark, broker, topic):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 250_000)
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("event"))
        .select("event.*")
        .where(F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
        .withWatermark("event_time", "2 hours")
        .dropDuplicatesWithinWatermark(["event_id"])
    )


def run(args):
    spark = (
        SparkSession.builder.appName("flood-claims-stream")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    delta_path = str(args.run_dir / "delta")

    def write_batch(batch, batch_id):
        if args.inject == "before-delta":
            raise RuntimeError(f"{FAILURE} {args.inject} batch {batch_id}")

        # A replay can skip the Delta write. Consume the stateful batch either way.
        with_cache = batch.persist()
        try:
            if with_cache.count():
                (
                    with_cache.write.format("delta")
                    .mode("append")
                    .option("txnAppId", args.topic)
                    .option("txnVersion", batch_id)
                    .save(delta_path)
                )
        finally:
            with_cache.unpersist()

        if args.inject == "after-delta":
            raise RuntimeError(f"{FAILURE} {args.inject} batch {batch_id}")

    try:
        query = (
            kafka_events(spark, args.broker, args.topic)
            .writeStream.foreachBatch(write_batch)
            .option("checkpointLocation", str(args.run_dir / "checkpoint"))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        report = {
            "spark_version": spark.version,
            "query_id": str(query.id),
            "query_run_id": str(query.runId),
            "progress": query.recentProgress,
        }

        expected_path = args.run_dir / "expected.json"
        if expected_path.exists():
            fixture = json.loads(expected_path.read_text())
            expected = spark.createDataFrame(
                [(event_id,) for event_id in fixture["probe_ids"]], ["event_id"]
            ).union(
                spark.range(fixture["bulk_count"])
                .select(F.format_string("claim-%07d", "id").alias("event_id"))
            ).withColumn("expected", F.lit(True))
            counts = spark.read.format("delta").load(delta_path).groupBy("event_id").count()
            report["audit"] = expected.join(counts, "event_id", "full").agg(
                F.count("expected").alias("expected_ids"),
                F.count("count").alias("actual_ids"),
                F.sum("count").alias("output_rows"),
                F.count_if(F.col("count").isNull()).alias("missing_ids"),
                F.count_if(F.col("count") > 1).alias("duplicate_ids"),
                F.count_if(F.col("expected").isNull()).alias("unexpected_ids"),
            ).first().asDict()

        (args.run_dir / "query.json").write_text(json.dumps(report, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--inject", choices=["before-delta", "after-delta"])
    run(parser.parse_args())
