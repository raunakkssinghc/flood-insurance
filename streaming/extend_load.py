"""Keep the same paced Kafka fixture running until the final fault, within its cap."""

import argparse
import json
import time
from pathlib import Path

from kafka import KafkaProducer

from benchmark import BROKER, claim, publish


def final_broker_restarted(folder):
    for line in (folder / "timeline.jsonl").read_text().splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event["event"] == "restored" and event["number"] == 12:
            return True
    return False


def extend(folder):
    from sustained_worker import record, save

    manifest = folder / "producer-done.json"
    while not manifest.exists():
        time.sleep(0.5)
    if final_broker_restarted(folder):
        return
    initial = json.loads(manifest.read_text())
    setup = json.loads((folder / "producer-config.json").read_text())
    save(folder / "producer-initial.json", initial)
    policy = dict(
        max_input_records=5_000_000,
        max_seconds=3600,
        stop_after="first acknowledged chunk sent after the twelfth fault's restart",
    )
    save(folder / "extension-config.json", policy)
    settings = {
        k: setup[k]
        for k in (
            "acks",
            "retries",
            "linger_ms",
            "compression_type",
            "max_in_flight_requests_per_connection",
            "request_timeout_ms",
        )
    }
    client = KafkaProducer(
        bootstrap_servers=BROKER, value_serializer=lambda v: json.dumps(v).encode(), **settings
    )
    unique = initial["unique"]
    sent = initial["acknowledged"]
    chunk = setup["chunk"]
    try:
        while True:
            if sent + chunk + 1 > policy["max_input_records"] or time.time() - initial["start"] >= 3540:
                raise RuntimeError("Load cap reached before the final fault recovered")
            delay = initial["start"] + unique * setup["duration"] / setup["unique"] - time.time()
            time.sleep(max(0, delay))
            last = final_broker_restarted(folder)
            rows = [
                claim(f"claim-{i:07}", 360 + i % 30, 500 + i % 500000)
                for i in range(unique, unique + chunk)
            ]
            rows.append(claim("claim-0000000", 360))
            sent += publish(client, setup["topic"], rows)["acknowledged_records"]
            unique += chunk
            record(folder / "producer.jsonl", acknowledged=sent, unique=unique, probes=True)
            if last:
                break
    finally:
        client.close()
    save(
        manifest,
        dict(start=initial["start"], end=time.time(), unique=unique, acknowledged=sent, probes=True),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topic")
    extend(Path("/work") / parser.parse_args().topic)
