"""Compare a persisted 2023 Databricks Gold report with independent local references."""

import argparse
from calendar import monthrange
import csv
from datetime import date
from decimal import Decimal
import json
from pathlib import Path

import duckdb

CLAIMS = Path("data/raw/NfipClaims.parquet")
EXPOSURE = Path("docs/national/benchmark_reference.csv")
CLAIM_MEASURES = ("claim_rows", "net_building_paid", "net_contents_paid", "net_icc_paid")
POLICY_MEASURES = ("active_term_rows", "policies_in_force", "building_coverage", "contents_coverage")


def measure(value):
    return None if value is None or value == "" else Decimal(str(value))


def verify(report):
    if report["report_year"] != 2023:
        raise ValueError("The independent reference covers 2023")
    months = {date(2023, month, monthrange(2023, month)[1]) for month in range(1, 13)}
    with duckdb.connect(config={"threads": 4}) as db:
        claims = {
            (day, code): tuple(measure(value) for value in values)
            for day, code, *values in db.execute(
                """
                SELECT last_day(dateOfLoss), coalesce(nullif(trim(state), ''), 'UNKNOWN'),
                       count(*), sum(netBuildingPaymentAmount), sum(netContentsPaymentAmount),
                       sum(netIccPaymentAmount)
                FROM read_parquet(?)
                WHERE dateOfLoss >= DATE '2023-01-01' AND dateOfLoss < DATE '2024-01-01'
                GROUP BY 1, 2
                """, [str(CLAIMS)]
            ).fetchall()
        }
    with EXPOSURE.open(newline="", encoding="utf-8") as source:
        policies = {}
        for row in csv.DictReader(source):
            key = (date.fromisoformat(row["month_end"]), row["state_code"])
            if key in policies:
                raise ValueError(f"Duplicate exposure reference: {key}")
            policies[key] = tuple(measure(row[column]) for column in POLICY_MEASURES)

    geography = {code for _, code in claims.keys() | policies.keys()}
    expected_keys = {(end, state) for end in months for state in geography}
    if not claims.keys() <= expected_keys or not policies.keys() <= expected_keys:
        raise ValueError("Sparse reference contains unknown keys")
    actual = {}
    for row in report["rows"]:
        day = date.fromisoformat(row["month_end"])
        key = (day, row["state_code"])
        if key in actual:
            raise ValueError(f"Duplicate Gold key: {key}")
        if row["month_start"] != day.replace(day=1).isoformat():
            raise ValueError(f"Incorrect calendar interval: {key}")
        if row["report_year"] != 2023 or row["snapshot"] != report["snapshot"]:
            raise ValueError(f"Unexpected release or year: {key}")
        actual[key] = row

    if expected_keys != actual.keys():
        raise ValueError(f"Missing Gold keys {expected_keys - actual.keys()}, unexpected {actual.keys() - expected_keys}")
    empty = (0, None, None, None)
    for key, row in actual.items():
        for columns, reference in ((CLAIM_MEASURES, claims), (POLICY_MEASURES, policies)):
            expected = reference.get(key, empty)
            found = tuple(measure(row[column]) for column in columns)
            if found != expected:
                raise ValueError(f"Gold {key} {columns}: got {found}, expected {expected}")

    return {
        "table": report["table"],
        "snapshot": report["snapshot"],
        "report_year": report["report_year"],
        "months": len(months),
        "geography_codes": sorted(geography),
        "gold_state_month_rows": len(actual),
        "reference_claim_state_months": len(claims),
        "reference_exposure_state_months": len(policies),
        "claim_rows": int(sum(row[0] for row in claims.values())),
        "active_term_months": int(sum(row[0] for row in policies.values())),
        "policy_units_months": int(sum(row[1] or 0 for row in policies.values())),
        "state_month_mismatches": 0,
        "exposure_reference": EXPOSURE.as_posix(),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path, help="Databricks notebook result JSON")
    args = parser.parse_args()
    print(json.dumps(verify(json.loads(args.report.read_text(encoding="utf-8"))), indent=2))
