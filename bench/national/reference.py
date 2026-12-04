"""Build an independent national month-end exposure reference with DuckDB."""

import argparse
import csv
from pathlib import Path

import duckdb


QUERY = """
    WITH months AS (
        SELECT last_day(d) AS month_end
        FROM generate_series(DATE '2023-01-01', DATE '2023-12-01', INTERVAL 1 MONTH) AS t(d)
    )
    SELECT month_end,
           coalesce(nullif(trim(propertyState), ''), 'UNKNOWN') AS state_code,
           count(*) AS active_term_rows,
           sum(policyCount) AS policies_in_force,
           sum(totalBuildingInsuranceCoverage) AS building_coverage,
           sum(totalContentsInsuranceCoverage) AS contents_coverage
    FROM read_parquet(?) AS p
    JOIN months ON p.policyEffectiveDate <= month_end AND p.policyTerminationDate > month_end
    WHERE p.policyEffectiveDate <= DATE '2023-12-31'
      AND p.policyTerminationDate > DATE '2023-01-31'
    GROUP BY month_end, state_code
    ORDER BY month_end, state_code
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("policies", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()

    with duckdb.connect(config={"threads": "4"}) as db:
        result = db.execute(QUERY, [str(args.policies)])
        columns = [item[0] for item in result.description]
        rows = result.fetchall()
    with args.output.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(rows)
    print(f"Wrote {len(rows)} state-month rows to {args.output}")


if __name__ == "__main__":
    main()
