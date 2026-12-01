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
