"""Check the Databricks load reports against the original nationwide Parquet files."""
import json
from pathlib import Path

import duckdb

from download import RAW, release_key

for dataset, file in (("claims", "NfipClaims"), ("policies", "NfipPolicies")):
    source = RAW / f"{file}.parquet"
    report = json.loads(Path(f"docs/national/{dataset}_load.json").read_text())
    with duckdb.connect(config={"threads": 2}) as db:
        expected = dict(db.execute("""
            SELECT id // 10000000 AS batch, count(*) AS rows FROM read_parquet(?) GROUP BY batch
        """, [str(source)]).fetchall())
    actual = {b["batch"]: b["rows"] for b in report["batches"]}
    if (report["snapshot"] != release_key() or actual != expected or len(actual) != len(report["batches"])
            or sum(expected.values()) != report["verified_rows"]):
        raise ValueError(f"{dataset}: source and Databricks counts differ")
    print(f"{dataset}: {sum(expected.values()):,} source records verified across {len(actual)} Delta batches")
