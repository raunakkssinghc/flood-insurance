"""Run a 31-minute load against a dedicated, disposable single-broker network."""

import argparse
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from sustained_report import summarize

ROOT = Path(__file__).resolve().parent
IMAGE = "flood-insurance-streaming-spark:latest"
PACKAGES = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,io.delta:delta-spark_2.12:3.3.2"


def docker(*args, check=True):
    result = subprocess.run(
        ["docker", *map(str, args)], capture_output=True, text=True, errors="replace"
    )
    if check and result.returncode:
        raise RuntimeError(f"docker {args[0]}: {result.stderr[-2000:]}")
    return result.stdout.strip()


def save(path, obj):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(obj, indent=2) + "\n")
    temp.replace(path)


def newest_commit(folder, topic):
    base = folder / "checkpoint"
    files = [int(p.name) for p in (base / "commits").glob("*") if p.name.isdigit()]
    if not files:
        return -1, 0
    batch = max(files)
    offsets = (base / "offsets" / str(batch)).read_text().splitlines()
    return batch, sum(json.loads(offsets[-1])[topic].values())


def latest_ack(folder):
    file = folder / "producer.jsonl"
    if not file.exists():
        return 0
    lines = file.read_text().splitlines()
    for line in reversed(lines[-2:]):
        try:
            return json.loads(line)["acknowledged"]
        except ValueError:
            pass
    return 0


def main(args):
    topic = "nfip-load-" + uuid4().hex[:10]
    folder = ROOT / ".work" / topic
    folder.mkdir(parents=True)
    compose = ["compose", "-p", topic, "-f", str(ROOT / "compose.yml")]
    containers = []
    generation = 0
    spark = [
        "spark-submit",
        "--master",
        "local[2]",
        "--driver-memory",
        "1536m",
        "--conf",
        "spark.jars.ivySettings=/opt/ivysettings.xml",
        "--packages",
        PACKAGES,
        "/app/sustained_worker.py",
    ]

    def launch(role, *command):
        name = f"{topic}-{role}"
        docker(
            "run",
            "-d",
            "--name",
            name,
            "--network",
            topic + "_default",
            "-e",
            "SPARK_LOCAL_IP=127.0.0.1",
            "-e",
            f"GENERATION={generation}",
            "--mount",
            f"type=bind,source={ROOT},target=/app,readonly",
            "--mount",
            f"type=bind,source={ROOT / '.work'},target=/work",
            IMAGE,
            *command,
        )
        containers.append(name)
        return name

    def state(name):
        return json.loads(docker("inspect", "-f", "{{json .State}}", name))

    def logs(name):
        with (folder / f"{name}.log").open("wb") as output:
            subprocess.run(
                ["docker", "logs", "--timestamps", name], stdout=output, stderr=subprocess.STDOUT
            )

    def event(event_name, **data):
        with (folder / "timeline.jsonl").open("a") as out:
            out.write(json.dumps(dict(time=time.time(), event=event_name, **data)) + "\n")
        print(event_name, data, flush=True)

    try:
        docker(*compose, "up", "-d", "--wait", "kafka")
        broker = docker(*compose, "ps", "-q", "kafka")
        save(
            folder / "configuration.json",
            dict(
                topic=topic,
                events=args.events,
                seconds=args.seconds,
                image=docker("image", "inspect", "-f", "{{.Id}}", IMAGE),
                spark_command=spark,
                compose=docker(*compose, "config"),
                docker=docker("version", "--format", "{{.Server.Version}}"),
                broker_image=docker("inspect", "-f", "{{.Image}}", broker),
                outage_seconds=20,
            ),
        )
        producer = launch(
            "producer",
            "python",
            "/app/sustained_worker.py",
            "produce",
            topic,
            "--events",
            str(args.events),
            "--seconds",
            str(args.seconds),
        )
        deadline = time.time() + 150
        while not latest_ack(folder):
            if time.time() > deadline or not state(producer)["Running"]:
                raise RuntimeError("producer did not acknowledge its first chunk")
            time.sleep(2)
        driver = launch("driver-0", *spark, "drive", topic)
        start = time.time()
        pending = None
        n = 0
        sequence = ["before", "after", "driver", "broker"] * 3
        previous = (-1, 0)
        last_check = 0
        while time.time() - start < args.seconds + 900:
            now = time.time()
            batch, offset = newest_commit(folder, topic)
            ack = latest_ack(folder)
            if (batch, offset) != previous:
                event("checkpoint", batch=batch, offset=offset, ack=ack)
                previous = (batch, offset)
            if batch >= 2 and not (folder / "send-probes.json").exists():
                # Offset metadata gives the actual watermark used by Spark for this batch.
                meta = json.loads(
                    (folder / "checkpoint" / "offsets" / str(batch)).read_text().splitlines()[1]
                )
                wm = meta["batchWatermarkMs"]
                from datetime import timedelta

                base = datetime(2023, 9, 1, tzinfo=timezone.utc)
                if (
                    (base + timedelta(minutes=120)).timestamp() * 1000
                    < wm
                    < (base + timedelta(minutes=300)).timestamp() * 1000
                ):
                    save(folder / "send-probes.json", dict(batch=batch, watermark_ms=wm))
            if pending:
                kind = pending["kind"]
                marker = folder / ("fault-%02d.json" % n)
                if "injected" not in pending and (kind == "broker" or marker.exists()):
                    item = json.loads(marker.read_text()) if kind != "broker" else {}
                    when = item.get("time", time.time())
                    if kind == "driver":
                        docker("kill", "--signal", "KILL", driver)
                        when = time.time()
                    if kind == "broker":
                        when = time.time()
                        docker("stop", "-t", "4", broker)
                        event("broker-stopped", number=n)
                    planned = item.get("batch", batch)
                    cp = folder / "checkpoint"
                    txn = False
                    if kind != "broker":
                        for f in sorted((folder / "delta" / "_delta_log").glob("*.json"), reverse=True)[
                            :5
                        ]:
                            for line in f.read_text().splitlines():
                                tx = json.loads(line).get("txn", {})
                                if tx.get("appId") == topic and tx.get("version") == planned:
                                    txn = True
                        if (
                            (cp / "commits" / str(planned)).exists()
                            or not (cp / "offsets" / str(planned)).exists()
                            or txn != (kind == "after")
                        ):
                            raise RuntimeError(f"incorrect checkpoint/Delta state for fault {n}")
                    pending.update(injected=when, prior_offset=offset, planned=planned)
                    event(
                        "injected",
                        number=n,
                        kind=kind,
                        at=when,
                        batch=planned,
                        offset=offset,
                        ack=ack,
                        delta_txn=txn,
                    )
                if "injected" in pending and "restored" not in pending:
                    restore = False
                    if kind == "broker" and time.time() - pending["injected"] >= 20:
                        docker("start", broker)
                        restore = True
                    elif kind != "broker" and not state(driver)["Running"]:
                        info = state(driver)
                        if (
                            not info["ExitCode"]
                            or info["OOMKilled"]
                            or (kind == "driver" and info["ExitCode"] != 137)
                        ):
                            raise RuntimeError(f"unexpected driver exit {info}")
                        logs(driver)
                        generation += 1
                        driver = launch(f"driver-{generation}", *spark, "drive", topic)
                        restore = True
                    if restore:
                        restore_batch, restore_offset = newest_commit(folder, topic)
                        pending.update(
                            restored=time.time(),
                            target=latest_ack(folder),
                            restore_offset=restore_offset,
                        )
                        event(
                            "restored",
                            number=n,
                            kind=kind,
                            target=pending["target"],
                            offset=restore_offset,
                            batch=restore_batch,
                        )
                elif (
                    "restored" in pending
                    and offset > max(pending["prior_offset"], pending["restore_offset"])
                    and batch >= pending["planned"]
                ):
                    if "first" not in pending:
                        pending["first"] = now
                        event("first-progress", number=n, offset=offset)
                    if offset >= pending["target"]:
                        event("caught-up", number=n, offset=offset, target=pending["target"])
                        pending = None
            elif n < len(sequence) and batch >= 2 and now - start >= 90 + n * (args.seconds - 220) / 11:
                n += 1
                pending = dict(number=n, kind=sequence[n - 1])
                event("arm", **pending, offset=offset, ack=ack)
                if pending["kind"] != "broker":
                    save(folder / "request.json", pending)
            if now - last_check > 12:
                last_check = now
                producer_state = state(producer)
                if not producer_state["Running"] and (
                    producer_state["ExitCode"] or not (folder / "producer-done.json").exists()
                ):
                    raise RuntimeError("producer exited before completion")
                if not state(driver)["Running"] and not (pending and pending["kind"] != "broker"):
                    raise RuntimeError("driver exited without an armed driver fault")
            if (
                n == 12
                and not pending
                and (folder / "producer-done.json").exists()
                and offset == ack
                and not state(producer)["Running"]
            ):
                event("drained", offset=offset, batch=batch)
                break
            time.sleep(1.5)
        else:
            raise TimeoutError("test did not finish all recoveries and drain Kafka")
        (folder / "finish").touch()
        if docker("wait", driver) != "0":
            raise RuntimeError("final driver failed")
        auditor = launch("audit", *spark, "audit", topic)
        if docker("wait", auditor) != "0":
            raise RuntimeError("accepted-ID audit failed")
        event("audited", **json.loads((folder / "audit.json").read_text()))
        save(folder / "sustained-result.json", summarize(folder))
    finally:
        for name in containers:
            logs(name)
            if state(name)["Running"]:
                docker("stop", "-t", "5", name)
        if "broker" in locals():
            logs(broker)
            docker(*compose, "stop", "kafka")
        print(folder, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=3000000)
    parser.add_argument("--seconds", type=int, default=1860)
    args = parser.parse_args()
    if not 3000000 <= args.events <= 4900000 or not 1804 <= args.seconds <= 3600:
        parser.error("choose 3M to 4.9M unique events over 1804 to 3600 seconds")
    main(args)
