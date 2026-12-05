# Local Kafka-to-Delta claims stream

Run from the repository root with Docker Desktop in Linux-container mode.

```powershell
docker compose -p flood-insurance-streaming -f streaming/compose.yml build spark
docker compose -p flood-insurance-streaming -f streaming/compose.yml run --rm spark python benchmark.py --events 1000000
```

The first build downloads Java, Spark, and the Kafka and Delta connectors. Use a smaller `--events` value for a quick run. Kafka listens on the private Compose network. The benchmark generates repeatable synthetic Florida claim events and creates a fresh topic, Delta table, and Spark checkpoint on each run.

Spark uses a two-hour watermark on the event timestamp and deduplicates by `event_id` within that window. The benchmark publishes one set of probe events, then runs Spark in separate driver processes. The first process raises an exception before writing to Delta. The next raises an exception after Delta commits and before Spark records the batch as complete. A successful third process uses the same checkpoint to replay the unfinished batch. Delta uses the topic and Spark batch ID as its transaction identity to make the retry idempotent. Keep the Kafka topic, Delta table, and checkpoint together when resuming a run.

After the watermark advances, the benchmark publishes a new ID inside the watermark, a new ID behind it, a repeated ID from the first run, and the bulk fixture with additional repeats. It checks both Spark's drop counters and the exact expected IDs and row counts in Delta. Timings distinguish Kafka publish time, Spark input microbatch execution time, and total Spark driver run time including startup and the audit.

Per-run logs, checkpoints, the Delta table, and `result.json` land in `streaming/.work/flood-claims-*/`. Stop the local broker when finished.

```powershell
docker compose -p flood-insurance-streaming -f streaming/compose.yml stop kafka
```

The [recorded run](recovery-result.json) acknowledged 1,050,059 input records. Delta contained 1,000,052 expected IDs exactly once after the replay and bulk catch-up.

## Sustained recovery test

The producer sent 3,000,601 records over 31 minutes to four partitions on one local Kafka broker. The Spark query used ten driver processes and the same checkpoint. The first failure hit batch 3 and the last hit while batch 35 was the latest committed batch. All twelve failures occurred while the producer was active.

| Fault | Injections |
|---|---:|
| Exception before the Delta write | 3 |
| Exception after the Delta commit, before Spark checkpoint completion | 3 |
| Driver container killed with SIGKILL during a nonempty microbatch | 3 |
| Broker stopped and restarted | 3 |

Spark dropped 599 repeated IDs and one late event. With a two-hour watermark at 04:29 UTC, the 05:00 probe reached Delta and the 02:00 probe was dropped. The final full join against the expected IDs found 3,000,001 accepted IDs, each present once, and zero unexpected IDs.

| Across 12 faults | p50 | p95 |
|---|---:|---:|
| Fault to first checkpoint with new input | 92.8 s | 145.0 s |
| Restart to checkpoint covering the acknowledged backlog at restart | 117.1 s | 175.8 s |
| Fault to that same backlog checkpoint | 119.1 s | 177.8 s |

The producer averaged 1,613 input records/s. From producer start through the final input trigger, the pipeline averaged 1,591 input records/s, including downtime. Recovery times use the controller clock. For an exception, timing starts when the controller sees the fault marker. The controller polls every 1.5 seconds. End-to-end throughput uses the producer and Spark timestamps from Docker. The percentiles describe these twelve observations. The [per-fault results](sustained-result.json) include backlog sizes and timings.

To repeat the run from the repository root using Docker Desktop in Linux-container mode:

```powershell
docker compose -p flood-insurance-streaming -f streaming/compose.yml build spark
python streaming/sustained.py
```

The controller creates a dedicated network, broker and topic for each run. It targets 3 million unique bulk IDs over 31 minutes and can continue at the same rate through the final broker restart. The recorded run finished within the initial producer window. Raw logs, Spark progress, producer acknowledgements, checkpoint, Delta table, configuration and the ID audit are under `streaming/.work/<topic>/`. To recompute the summary, run `python streaming/sustained_report.py streaming/.work/<topic>`.
