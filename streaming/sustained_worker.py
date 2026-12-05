"""Producer and Spark driver for the sustained recovery run. Runs inside Compose."""

import argparse
import json
import logging
import os
import time
from pathlib import Path

from benchmark import BROKER, claim, publish
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic


def save(path, value):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value, default=str))
    temp.replace(path)


def record(path, **values):
    with path.open("a") as out:
        out.write(json.dumps({"time": time.time(), **values}, default=str) + "\n")


def produce(folder, topic, unique, duration):
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    admin.create_topics([NewTopic(topic, num_partitions=4, replication_factor=1)])
    admin.close()
    settings = dict(
        acks="all",
        retries=100,
        linger_ms=8,
        compression_type="gzip",
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=30000,
    )
    producer = KafkaProducer(
        bootstrap_servers=BROKER, value_serializer=lambda v: json.dumps(v).encode(), **settings
    )
    save(
        folder / "producer-config.json",
        dict(settings, unique=unique, duration=duration, topic=topic, partitions=4, chunk=5000),
    )
    start = time.time()
    sent = 0
    probes = False
    for first in range(0, unique, 5000):
        time.sleep(max(0, start + first * duration / unique - time.time()))
        last = min(first + 5000, unique)
        rows = [claim(f"claim-{i:07}", 360 + i % 30, 500 + i % 500000) for i in range(first, last)]
        if first:
            rows.append(claim("claim-0000000", 360))
        if not probes and (folder / "send-probes.json").exists():
            rows.extend([claim("inside-watermark", 300), claim("outside-watermark", 120)])
            probes = True
        sent += publish(producer, topic, rows)["acknowledged_records"]
        record(folder / "producer.jsonl", acknowledged=sent, unique=last, probes=probes)
    producer.close()
    save(
        folder / "producer-done.json",
        dict(acknowledged=sent, unique=unique, probes=probes, start=start, end=time.time()),
    )


def drive(folder, topic):
    from kafka_to_delta import kafka_events
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("NFIP sustained recovery")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    generation = os.environ["GENERATION"]
    log = folder / f"driver-{generation}.jsonl"
    record(log, event="started", spark=spark.version, config=dict(spark.sparkContext.getConf().getAll()))

    def write(batch, batch_id):
        cached = batch.persist()
        try:
            count = cached.count()
            if not count:
                return
            request = folder / "request.json"
            fault = json.loads(request.read_text()) if request.exists() else {}

            def inject(phase):
                if fault.get("kind") != phase:
                    return
                request.unlink()
                item = dict(
                    **fault, batch=int(batch_id), time=time.time(), generation=generation, rows=count
                )
                save(folder / ("fault-%02d.json" % fault["number"]), item)
                if phase == "driver":
                    # Leave the active foreachBatch at a known point until Docker kills its JVM.
                    time.sleep(90)
                    raise TimeoutError("driver termination was not delivered")
                raise RuntimeError(f"injected {phase} at batch {batch_id}")

            inject("before")
            inject("driver")
            cached.write.format("delta").mode("append").option("txnAppId", topic).option(
                "txnVersion", batch_id
            ).save(str(folder / "delta"))
            inject("after")
        finally:
            cached.unpersist()

    from pyspark.sql.streaming import StreamingQueryListener

    class Progress(StreamingQueryListener):
        def onQueryStarted(self, event):
            record(log, event="query", id=str(event.id), run=str(event.runId))

        def onQueryProgress(self, event):
            record(log, event="progress", progress=json.loads(event.progress.json))

        def onQueryTerminated(self, event):
            record(log, event="terminated", exception=event.exception)

        def onQueryIdle(self, event):
            pass

    spark.streams.addListener(Progress())
    try:
        query = (
            kafka_events(spark, BROKER, topic)
            .writeStream.foreachBatch(write)
            .option("checkpointLocation", str(folder / "checkpoint"))
            .trigger(processingTime="8 seconds")
            .start()
        )
        while not query.awaitTermination(2):
            if (folder / "finish").exists():
                query.stop()
                break
    finally:
        spark.stop()


def audit(folder):
    from pyspark.sql import SparkSession, functions as F

    spark = (
        SparkSession.builder.appName("NFIP accepted IDs")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .getOrCreate()
    )
    try:
        fixture = json.loads((folder / "producer-done.json").read_text())
        assert fixture["probes"]
        expected = spark.range(fixture["unique"]).select(
            F.format_string("claim-%07d", "id").alias("event_id")
        )
        expected = expected.union(
            spark.createDataFrame([("inside-watermark",)], ["event_id"])
        ).withColumn("expected", F.lit(1))
        actual = spark.read.format("delta").load(str(folder / "delta")).groupBy("event_id").count()
        joined = expected.join(actual, "event_id", "full")
        stats = (
            joined.agg(
                F.count("expected").alias("expected_ids"),
                F.count("count").alias("actual_ids"),
                F.sum("count").alias("rows"),
                F.count_if(F.col("count").isNull()).alias("missing"),
                F.count_if(F.col("count") > 1).alias("duplicates"),
                F.count_if(F.col("expected").isNull()).alias("unexpected"),
            )
            .first()
            .asDict()
        )
        samples = joined.where("expected is null or count is null or count <> 1").limit(100).collect()
        save(folder / "audit.json", dict(**stats, discrepancies=[r.asDict() for r in samples]))
        if any(stats[k] for k in ("missing", "duplicates", "unexpected")):
            raise ValueError(stats)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["produce", "drive", "audit"])
    parser.add_argument("topic")
    parser.add_argument("--events", type=int, default=3000000)
    parser.add_argument("--seconds", type=int, default=1860)
    args = parser.parse_args()
    folder = Path("/work") / args.topic
    if args.action == "produce":
        logging.basicConfig(level=logging.WARNING)
        from extend_load import extend

        produce(folder, args.topic, args.events, args.seconds)
        extend(folder)
    elif args.action == "drive":
        drive(folder, args.topic)
    else:
        audit(folder)
