"""Benchmark 36 month-ends on one Databricks SQL warehouse. Run from the repo root."""

import argparse
import csv
import json
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import requests

from exposure import BASELINE, GROUPED, MONTHS, POLICIES
from reference import QUERY

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from stage_national import workspace

TABLE = "workspace.flood_insurance.silver_us_policies"
SNAPSHOT = "23ebe790d5401656"


def save(path, value):
    path.write_text(json.dumps(value, indent=2, default=str) + "\n", encoding="utf-8")


class Warehouse:
    def __init__(self, run):
        self.run = run
        self.url, auth = workspace()
        self.session = requests.Session()
        self.session.headers.update(auth)
        warehouses = self.api("GET", "/api/2.0/sql/warehouses")["warehouses"]
        eligible = [
            w for w in warehouses if w["enable_serverless_compute"] and w["max_num_clusters"] == 1
        ]
        if len(eligible) != 1:
            raise ValueError("Expected one single-cluster serverless warehouse")
        self.config = {
            k: eligible[0].get(k)
            for k in (
                "id",
                "cluster_size",
                "min_num_clusters",
                "max_num_clusters",
                "enable_serverless_compute",
                "warehouse_type",
                "auto_stop_mins",
                "channel",
            )
        }
        self.was_stopped = eligible[0]["state"] == "STOPPED"
        save(run / "warehouse.json", self.config)

    def api(self, method, path, **kw):
        res = self.session.request(method, self.url + path, timeout=(20, 65), **kw)
        res.raise_for_status()
        return res.json()

    def query(self, name, sql):
        start = time.perf_counter()
        (self.run / (name + ".sql")).write_text(sql, encoding="utf-8")
        stmt = self.api(
            "POST",
            "/api/2.0/sql/statements",
            json=dict(warehouse_id=self.config["id"], wait_timeout="0s", statement=sql),
        )
        sid = stmt["statement_id"]
        while stmt["status"]["state"] in ("PENDING", "RUNNING"):
            time.sleep(1.5)
            stmt = self.api("GET", "/api/2.0/sql/statements/" + sid)
        save(self.run / (name + ".json"), stmt)
        if stmt["status"]["state"] != "SUCCEEDED":
            raise RuntimeError(
                f"{name} failed: {stmt['status'].get('error', {}).get('message', '')[:500]}"
            )
        if stmt["manifest"].get("truncated"):
            raise RuntimeError("Statement results truncated")
        rows = list(stmt["result"].get("data_array", []))
        more = stmt["result"].get("next_chunk_internal_link")
        while more:
            chunk = self.api("GET", more)
            rows.extend(chunk.get("data_array", []))
            more = chunk.get("next_chunk_internal_link")
        return sid, rows, time.perf_counter() - start


def run_benchmark(db, folder):
    _, history, _ = db.query("table-history", f"DESCRIBE HISTORY {TABLE} LIMIT 1")
    version = int(history[0][0])
    src = f"{TABLE} VERSION AS OF {version}"
    _, rows, _ = db.query("policy-count", f"SELECT count(*) FROM {src} WHERE snapshot='{SNAPSHOT}'")
    if int(rows[0][0]) != 74778941:
        raise ValueError(rows)

    def bounds(sql):
        return sql.replace("2023-01-", "2021-01-")

    policy_sql = bounds(POLICIES).replace("raw_policies", src)
    policy_sql = policy_sql.replace("WHERE ", f"WHERE snapshot = '{SNAPSHOT}' AND ", 1)
    context = f"WITH months AS ({bounds(MONTHS)}), policies AS ({policy_sql})"
    plans = {"baseline": BASELINE, "grouped": bounds(GROUPED)}
    queries = {
        k: f"{context} SELECT q.*, current_timestamp() AS run_time FROM ({v}) q ORDER BY month_end,state_code"
        for k, v in plans.items()
    }
    for name, sql in queries.items():
        _, plan, _ = db.query(name + "-explain", "EXPLAIN FORMATTED " + sql)
        (folder / (name + "-plan.txt")).write_text("\n".join(x[0] for x in plan), encoding="utf-8")

    with duckdb.connect(config={"threads": 2}) as con:
        data = con.execute(bounds(QUERY), ["data/raw/NfipPolicies.parquet"]).fetchall()
    ref = [[str(v) if v is not None else None for v in row] for row in data]
    with (folder / "duckdb-reference.csv").open("w", newline="") as out:
        csv.writer(out).writerows(ref)
    measures = []
    for i in range(6):
        order = ["baseline", "grouped"] if i % 2 else ["grouped", "baseline"]
        for name in order:
            tag = f"{i}-{name}"
            sid, actual, elapsed = db.query(tag, queries[name])
            mismatch = sum(a[:-1] != b for a, b in zip(actual, ref)) + abs(len(actual) - len(ref))
            item = dict(
                plan=name,
                round=i,
                statement_id=sid,
                client_seconds=elapsed,
                rows=len(actual),
                mismatches=mismatch,
            )
            measures.append(item)
            save(folder / "runs.json", measures)
            print(tag, round(elapsed, 2), len(actual), "rows,", mismatch, "mismatches", flush=True)
            if mismatch:
                raise ValueError(f"{tag} differed from independent reference")
    return measures


def metrics(db, folder, runs):
    ids = {r["statement_id"] for r in runs}
    first = min(
        datetime.fromisoformat(
            json.loads((folder / f"{r['round']}-{r['plan']}.json").read_text())["result"]["data_array"][
                0
            ][-1].replace("Z", "+00:00")
        ).timestamp()
        for r in runs
    )
    payload = {
        "filter_by": {
            "warehouse_ids": [db.config["id"]],
            "query_start_time_range": {
                "start_time_ms": int((first - 120) * 1000),
                "end_time_ms": int((first + 3600) * 1000),
            },
        },
        "include_metrics": True,
        "max_results": 100,
    }
    records = {}
    while True:
        response = db.api("GET", "/api/2.0/sql/history/queries", json=payload)
        for row in response.get("res", []):
            if row["query_id"] in ids:
                records[row["query_id"]] = {
                    k: row.get(k)
                    for k in (
                        "query_id",
                        "warehouse_id",
                        "channel_used",
                        "plans_state",
                        "query_start_time_ms",
                        "execution_end_time_ms",
                        "query_end_time_ms",
                        "is_final",
                        "status",
                        "duration",
                        "metrics",
                    )
                }
        if len(records) == len(ids) or not response.get("has_next_page"):
            break
        payload = {
            "page_token": response["next_page_token"],
            "include_metrics": True,
            "max_results": 100,
        }
    if ids != records.keys():
        raise RuntimeError("Incomplete query history; retry with --metrics-only")
    save(folder / "history-api.json", list(records.values()))
    for item in runs:
        record = records[item["statement_id"]]
        m = record["metrics"]
        if record["warehouse_id"] != db.config["id"] or m["result_from_cache"] is not False:
            raise ValueError("Result cache hit or mismatched compute")
        item.update(
            execution_ms=m["execution_time_ms"],
            total_ms=m["total_time_ms"],
            shuffle_network_bytes=m["network_sent_bytes"],
            spilled_local_bytes=m["spill_to_disk_bytes"],
            read_bytes=m["read_bytes"],
            read_io_cache_percent=m["bytes_read_from_cache_percentage"],
            from_result_cache=False,
        )
    summary = {}
    for plan in ("baseline", "grouped"):
        sample = [r for r in runs if r["round"] and r["plan"] == plan]
        if len(sample) < 5:
            raise ValueError("incomplete measured trials")
        summary[plan] = {
            k: statistics.median(r[k] for r in sample)
            for k in ("execution_ms", "total_ms", "shuffle_network_bytes", "spilled_local_bytes")
        }
    save(
        folder / "verified.json",
        dict(
            period=["2021-01", "2023-12"],
            policy_rows=74778941,
            warehouse=db.config,
            round_zero="warmup",
            median=summary,
            runs=runs,
        ),
    )
    print(summary, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metrics-only", type=Path)
    args = parser.parse_args()
    folder = args.metrics_only or Path("data/benchmarks") / datetime.now(timezone.utc).strftime(
        "warehouse-%Y%m%dT%H%M%SZ"
    )
    folder.mkdir(parents=True, exist_ok=bool(args.metrics_only))
    print(folder, flush=True)
    db = Warehouse(folder)
    try:
        runs = (
            json.loads((folder / "runs.json").read_text())
            if args.metrics_only
            else run_benchmark(db, folder)
        )
        metrics(db, folder, runs)
    finally:
        if db.was_stopped and not args.metrics_only:
            db.api("POST", "/api/2.0/sql/warehouses/" + db.config["id"] + "/stop")
