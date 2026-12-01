"""Publish a deterministic claims fixture and verify checkpoint and Delta recovery."""

import argparse
from datetime import datetime, timedelta, timezone
from itertools import chain, islice
import json
from pathlib import Path
import subprocess
from time import perf_counter
from uuid import uuid4

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic


BROKER = "kafka:9092"
PACKAGES = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,io.delta:delta-spark_2.12:3.3.2"
BASE_TIME = datetime(2023, 9, 1, tzinfo=timezone.utc)
FIRST_BATCH_UNIQUE_IDS = 51


def claim(event_id, minutes, amount_cents=1_000):
    return {
        "event_id": event_id,
        "event_time": (BASE_TIME + timedelta(minutes=minutes)).isoformat(),
        "state": "FL",
        "amount_cents": amount_cents,
    }


def publish(producer, topic, events):
    started = perf_counter()
    events = iter(events)
    sent = 0
    while chunk := list(islice(events, 10_000)):
        futures = [
            producer.send(topic, key=event["event_id"].encode(), value=event)
            for event in chunk
        ]
        producer.flush(timeout=120)
        for future in futures:
            future.get(timeout=10)
        sent += len(futures)
    return {"acknowledged_records": sent, "elapsed_ms": round((perf_counter() - started) * 1_000)}


def run_query(run_dir, phase, topic, failure=None):
    command = [
        "spark-submit", "--master", "local[2]", "--driver-memory", "1536m",
        "--conf", "spark.jars.ivySettings=/opt/ivysettings.xml",
        "--packages", PACKAGES, "/app/kafka_to_delta.py",
        "--broker", BROKER, "--topic", topic, "--run-dir", str(run_dir),
    ]
    if failure:
        command.extend(["--inject", failure])
    log = run_dir / f"{phase}.log"
    print(f"Running {phase}", flush=True)
    started = perf_counter()
    with log.open("w") as output:
        result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, timeout=600)
    elapsed = round((perf_counter() - started) * 1_000)
    if failure:
        marker = f"injected streaming failure {failure} batch 0"
        if result.returncode == 0 or marker not in log.read_text(errors="replace"):
            raise RuntimeError(f"{phase} did not reach the intended failure. See {log}")
        return {"exit_code": result.returncode, "elapsed_ms": elapsed, "batch_id": 0}
    if result.returncode:
        raise RuntimeError(f"{phase} failed. See {log}")
    report = json.loads((run_dir / "query.json").read_text())
    report["elapsed_ms"] = elapsed
    return report


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def batches(progress):
    return [
        {
            "batch_id": batch["batchId"],
            "input_rows": batch["numInputRows"],
            "trigger_execution_ms": batch["durationMs"].get("triggerExecution"),
            "watermark": batch["eventTime"]["watermark"],
            "dropped_by_watermark": sum(
                operator["numRowsDroppedByWatermark"] for operator in batch["stateOperators"]
            ),
            "dropped_as_duplicates": sum(
                operator["customMetrics"].get("numDroppedDuplicateRows", 0)
                for operator in batch["stateOperators"]
            ),
        }
        for batch in progress
        if "watermark" in batch.get("eventTime", {})
    ]


def benchmark(event_count):
    topic = f"flood-claims-{uuid4().hex[:12]}"
    run_dir = Path("/work") / topic
    run_dir.mkdir()
    print(f"Run directory {run_dir}", flush=True)
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    admin.create_topics([NewTopic(topic, num_partitions=4, replication_factor=1)])
    admin.close()
    producer = KafkaProducer(
        bootstrap_servers=BROKER,
        value_serializer=lambda value: json.dumps(value).encode(),
        acks="all",
        linger_ms=10,
        compression_type="gzip",
    )

    seed = [claim(f"seed-{i:03}", i % 10) for i in range(FIRST_BATCH_UNIQUE_IDS - 1)]
    seed.append(claim("watermark-anchor", 300))
    seed_duplicates = [
        dict(event, event_time=claim(event["event_id"], 30)["event_time"])
        for event in seed[:5]
    ]
    initial_publish = publish(producer, topic, seed + seed_duplicates)
    offset = run_dir / "checkpoint" / "offsets" / "0"
    commit = run_dir / "checkpoint" / "commits" / "0"
    delta_log = run_dir / "delta" / "_delta_log"

    before = run_query(run_dir, "fail-before-delta", topic, "before-delta")
    before.update(
        checkpoint_offset_exists=offset.exists(),
        checkpoint_commit_exists=commit.exists(),
        delta_commit_exists=any(delta_log.glob("*.json")),
    )
    require(
        before["checkpoint_offset_exists"] and not before["checkpoint_commit_exists"]
        and not before["delta_commit_exists"],
        "The first failure must leave a planned Spark batch with no checkpoint or Delta commit",
    )

    after = run_query(run_dir, "fail-after-delta", topic, "after-delta")
    after.update(
        checkpoint_offset_exists=offset.exists(),
        checkpoint_commit_exists=commit.exists(),
        delta_commit_exists=(delta_log / "00000000000000000000.json").exists(),
    )
    require(
        after["checkpoint_offset_exists"] and not after["checkpoint_commit_exists"]
        and after["delta_commit_exists"],
        "The second failure must commit Delta before Spark marks batch 0 complete",
    )

    expected = [event["event_id"] for event in seed]
    expected_path = run_dir / "expected.json"
    expected_path.write_text(json.dumps({"probe_ids": expected, "bulk_count": 0}))
    recovery = run_query(run_dir, "resume-from-checkpoint", topic)
    require(commit.exists(), "Spark never marked recovered batch 0 complete")
    require(
        recovery["audit"] == {
            "expected_ids": len(expected), "actual_ids": len(expected),
            "output_rows": len(expected), "missing_ids": 0,
            "duplicate_ids": 0, "unexpected_ids": 0,
        },
        "The recovered Delta table had missing, duplicate or unexpected IDs",
    )

    recovery_batches = batches(recovery["progress"])
    watermark = max(datetime.fromisoformat(batch["watermark"]) for batch in recovery_batches)
    within = claim("out-of-order-within-watermark", 240)
    late = claim("out-of-order-behind-watermark", 90)
    require(
        datetime.fromisoformat(late["event_time"]) < watermark
        < datetime.fromisoformat(within["event_time"]),
        f"Probes must straddle the observed watermark {watermark.isoformat()}",
    )
    bulk = (claim(f"claim-{i:07}", 360 + i % 30, 500 + i % 500_000) for i in range(event_count))
    duplicate_indices = range(0, event_count, 20)
    bulk_duplicates = (claim(f"claim-{i:07}", 400, 500 + i % 500_000) for i in duplicate_indices)
    cross_batch_duplicate = claim("watermark-anchor", 301)
    final_publish = publish(producer, topic, chain([within, late, cross_batch_duplicate], bulk, bulk_duplicates))
    producer.close()

    expected.append(within["event_id"])
    expected_path.write_text(json.dumps({"probe_ids": expected, "bulk_count": event_count}))
    final = run_query(run_dir, "verify-scale-and-lateness", topic)
    final_batches = batches(final["progress"])
    audit = final["audit"]
    require(final["query_id"] == recovery["query_id"], "The second catch-up lost the Spark checkpoint")
    require(final["query_run_id"] != recovery["query_run_id"], "The second catch-up reused the prior run")
    require(audit["output_rows"] == len(expected) + event_count, f"Incorrect final row count: {audit}")
    require(
        not any(audit[key] for key in ("missing_ids", "duplicate_ids", "unexpected_ids")),
        f"The final Delta table failed the exact ID audit: {audit}",
    )
    require(
        sum(batch["dropped_by_watermark"] for batch in final_batches) == 1,
        f"Expected one Spark watermark drop: {final_batches}",
    )
    require(
        sum(batch["dropped_as_duplicates"] for batch in final_batches) == len(duplicate_indices) + 1,
        f"Unexpected Spark duplicate metrics: {final_batches}",
    )
    input_batches = [batch for batch in final_batches if batch["input_rows"]]
    require(
        sum(batch["input_rows"] for batch in input_batches) == final_publish["acknowledged_records"],
        f"Kafka and Spark input totals differed: {input_batches}",
    )
    execution_ms = sum(batch["trigger_execution_ms"] for batch in input_batches)
    evidence = {
        "status": "passed",
        "scope": "one local Kafka broker, four partitions, Spark local[2], local Delta table",
        "spark_version": final["spark_version"],
        "delta_version": "3.3.2",
        "topic": topic,
        "initial_kafka_publish": initial_publish,
        "failure_before_delta_commit": before,
        "failure_after_delta_commit": after,
        "checkpoint_recovery": {
            "batch_0_committed": commit.exists(),
            "driver_elapsed_ms": recovery["elapsed_ms"],
            "batches": recovery_batches,
            "audit": recovery["audit"],
        },
        "event_time_watermark": {
            "delay": "2 hours",
            "observed_before_probes": watermark.isoformat(),
            "accepted_out_of_order_event_time": within["event_time"],
            "dropped_late_event_time": late["event_time"],
        },
        "scale_catch_up": {
            "distinct_bulk_ids": event_count,
            "kafka_publish": final_publish,
            "driver_elapsed_ms": final["elapsed_ms"],
            "input_trigger_execution_ms": execution_ms,
            "input_records_per_second_during_triggers": round(final_publish["acknowledged_records"] * 1_000 / execution_ms, 1),
            "batches": final_batches,
            "audit": audit,
        },
    }
    output = json.dumps(evidence, indent=2)
    (run_dir / "result.json").write_text(output + "\n")
    print(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=1_000_000)
    arguments = parser.parse_args()
    if arguments.events < 1:
        parser.error("--events must be positive")
    benchmark(arguments.events)
