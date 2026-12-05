"""Reconcile a sustained run and calculate recovery times from its raw logs."""

import argparse
import json
import statistics
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def read(path):
    return json.loads(path.read_text())


def require(value, message):
    if not value:
        raise ValueError(message)


def distribution(values):
    return {
        "n": len(values),
        "p50": round(statistics.median(values), 3),
        "p95": round(statistics.quantiles(values, n=100, method="inclusive")[94], 3),
    }


def summarize(folder):
    timeline = lines(folder / "timeline.jsonl")
    fixture = read(folder / "producer-done.json")
    config = read(folder / "configuration.json")
    audit = read(folder / "audit.json")
    producers = lines(folder / "producer.jsonl")
    logs = [event for path in folder.glob("driver-*.jsonl") for event in lines(path)]
    queries = [e for e in logs if e["event"] == "query"]
    progress = sorted(
        (e["progress"] for e in logs if e["event"] == "progress"), key=lambda p: p["batchId"]
    )
    checkpoints = [e for e in timeline if e["event"] == "checkpoint"]
    topic = config["topic"]
    attempts = []
    for n in range(1, 13):

        def get(event):
            found = [e for e in timeline if e.get("number") == n and e["event"] == event]
            require(len(found) == 1, f"Expected one {event} record for injection {n}")
            return found[0]

        inject, restored, first, caught = map(
            get, ("injected", "restored", "first-progress", "caught-up")
        )
        kind = inject["kind"]
        require(inject["batch"] > 0 and first["offset"] > restored["offset"], f"Injection {n} was idle")
        require(
            fixture["start"] < inject["at"] < producers[-1]["time"], f"Fault {n} outside producer window"
        )
        require(caught["offset"] >= restored["target"], f"Fault {n} left pre-restart backlog")
        if kind == "broker":
            get("broker-stopped")
        else:
            fault = read(folder / f"fault-{n:02d}.json")
            require(
                fault["rows"]
                and fault["batch"] == inject["batch"]
                and inject["delta_txn"] == (kind == "after"),
                f"Fault {n} in wrong commit phase",
            )
        observed = inject["time"] if kind in ("before", "after") else inject["at"]
        attempts.append(
            dict(
                number=n,
                kind=kind,
                batch=inject["batch"],
                backlog_at_restore=max(0, restored["target"] - restored["offset"]),
                first_progress_seconds=round(first["time"] - observed, 3),
                catch_up_from_restore_seconds=round(caught["time"] - restored["time"], 3),
                catch_up_from_fault_seconds=round(caught["time"] - observed, 3),
            )
        )
    require(
        Counter(a["kind"] for a in attempts) == {"before": 3, "after": 3, "driver": 3, "broker": 3},
        "Expected three injections of each type",
    )
    require(len(set(a["batch"] for a in attempts)) == 12, "Reused fault batch")
    require(
        len({q["id"] for q in queries}) == 1 and len({q["run"] for q in queries}) == 10,
        "Expected ten driver lifetimes using one checkpoint",
    )
    require(
        audit["expected_ids"] == fixture["unique"] + 1
        and audit["rows"] == audit["actual_ids"] == audit["expected_ids"]
        and not any(audit[k] for k in ("missing", "duplicates", "unexpected")),
        "Delta ID reconciliation failed",
    )

    acknowledged = fixture["acknowledged"]
    seconds = fixture["end"] - fixture["start"]
    require(3_000_000 <= acknowledged <= 5_000_000 and 1800 <= seconds <= 3600, "Load target missed")
    require(checkpoints[-1]["offset"] == acknowledged, "Kafka and checkpoint totals differ")
    num_dupes = sum(
        s["customMetrics"].get("numDroppedDuplicateRows", 0)
        for p in progress
        for s in p["stateOperators"]
    )
    num_late = sum(s["numRowsDroppedByWatermark"] for p in progress for s in p["stateOperators"])
    require(
        num_late == 1 and num_dupes == acknowledged - fixture["unique"] - 2,
        "Drop counters differ from fixture",
    )
    first_probe = next(p for p in producers if p["probes"])
    wm_ms = read(folder / "send-probes.json")["watermark_ms"]
    outside = datetime(2023, 9, 1, 2, tzinfo=timezone.utc).timestamp() * 1000
    inside = datetime(2023, 9, 1, 5, tzinfo=timezone.utc).timestamp() * 1000
    require(outside < wm_ms < inside, "Probes did not straddle the observed watermark")
    for q in queries:
        require(
            any(
                p["runId"] == q["run"]
                and any(
                    s["customMetrics"].get("numDroppedDuplicateRows", 0) for s in p["stateOperators"]
                )
                for p in progress
            ),
            "Missing cross-batch duplicate evidence for a driver lifetime",
        )
    # Use distinct Kafka offsets: stateful foreachBatch may report multiple input reads.
    final_progress = next(
        p for p in progress if sum(p["sources"][0]["endOffset"][topic].values()) == acknowledged
    )
    trigger_start = datetime.fromisoformat(
        final_progress["timestamp"].replace("Z", "+00:00")
    ).timestamp()
    wall = trigger_start + final_progress["durationMs"]["triggerExecution"] / 1000 - fixture["start"]
    duration_keys = (
        "first_progress_seconds",
        "catch_up_from_restore_seconds",
        "catch_up_from_fault_seconds",
    )
    stats = {
        label: {
            key: distribution([r[key] for r in attempts if label == "all" or r["kind"] == label])
            for key in duration_keys
        }
        for label in ("all", "before", "after", "driver", "broker")
    }
    return dict(
        topic=topic,
        status="passed",
        producer_seconds=round(seconds, 3),
        acknowledged_records=acknowledged,
        accepted_ids=audit["actual_ids"],
        final_checkpoint_offset=checkpoints[-1]["offset"],
        producer_records_per_second=round(acknowledged / seconds, 2),
        end_to_end_seconds=round(wall, 3),
        end_to_end_input_records_per_second=round(acknowledged / wall, 2),
        end_to_end_accepted_ids_per_second=round(audit["actual_ids"] / wall, 2),
        microbatches_with_progress=len(progress),
        driver_lifetimes=len(queries),
        checkpoint_query_id=queries[0]["id"],
        watermark_ms_before_probes=wm_ms,
        probes_acknowledged_at=first_probe["time"],
        watermark_drops=num_late,
        duplicate_drops=num_dupes,
        audit=audit,
        percentiles="linear interpolation across observed faults; seconds",
        recovery="fault time to first newly committed input offsets beyond offsets at restart",
        backlog="acknowledged producer records at restart; catch-up ends at the first checkpoint covering them",
        polling_interval_seconds=1.5,
        failures=attempts,
        latencies=stats,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    folder = parser.parse_args().folder
    result = summarize(folder)
    (folder / "sustained-result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
