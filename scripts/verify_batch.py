"""Compare Databricks task outputs with the independently computed local profiles."""
import argparse
import csv
import json
from pathlib import Path


def verify(before, after, profile):
    if before["snapshot"] != after["snapshot"]:
        raise ValueError("Load and replay refer to different releases")
    for name, table, count in (
        ("claims", "claim_profile", "claim_rows"),
        ("policies", "policy_profile", "term_rows"),
    ):
        with (profile / f"{table}.csv").open() as f:
            expected = int(next(csv.DictReader(f))[count])
        for run in (before, after):
            if run["loads"][name]["rows"] != expected:
                raise ValueError(f"{name}: source count differs from local extract")
        replay = after["loads"][name]
        if replay["inserted"] or replay["updated"]:
            raise ValueError(f"{name}: replay changed rows")

    for table in ("monthly_claims", "monthly_exposure"):
        with (profile / f"{table}.csv").open() as f:
            expected = list(csv.DictReader(f))
        if len(expected) != 12:
            raise ValueError(f"{table}: expected 12 reference months")
        for run in (before, after):
            actual = [{k: str(v) for k, v in row.items()} for row in run[table]]
            if actual != expected:
                raise ValueError(f"{table}: Spark results differ from the local profile")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("load", type=Path)
    parser.add_argument("replay", type=Path)
    parser.add_argument("--profile", type=Path, default=Path("docs/profile/florida-2023"))
    args = parser.parse_args()
    verify(json.loads(args.load.read_text()), json.loads(args.replay.read_text()), args.profile)
    print("Both inputs and all 12 months match on both runs; replay inserted and updated zero rows.")
