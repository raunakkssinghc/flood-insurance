"""Stage and verify nationwide 2023 reporting marts in the project's local SQL Server."""
import calendar
import csv
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from sqlserver_marts import query
from stage_florida import snapshot_dir

SQL = Path("sql/national")
INPUT = Path("data/sqlserver")
PROFILE = Path("docs/profile/florida-2023")
PROFILED_RELEASE = "23ebe790d5401656"


def load(release, connection):
    connection.execute((SQL / "stage.sql").read_text())
    claim_groups, source_claims = connection.execute(
        "SELECT count(*), sum(claim_rows) FROM claim_day"
    ).fetchone()
    term_groups, source_terms = connection.execute(
        "SELECT count(*), sum(active_terms) FROM term_window"
    ).fetchone()
    if not claim_groups or not term_groups:
        raise ValueError("Both nationwide source tables must contain 2023 data")
    max_state_length = connection.execute("""
        SELECT max(length(state_key)) FROM (
            SELECT state_key FROM claim_day UNION ALL SELECT state_key FROM term_window
        )
    """).fetchone()[0]
    if max_state_length > 256:
        raise ValueError("A source state string exceeds 128 UTF-8 bytes")

    INPUT.mkdir(parents=True, exist_ok=True)
    query((SQL / "schema.sql").read_text())
    with TemporaryDirectory(prefix="national_", dir=INPUT) as temp:
        staging = Path(temp)
        connection.table("claim_day").write_csv(str(staging / "claims.csv"), header=False)
        connection.table("term_window").write_csv(str(staging / "terms.csv"), header=False)
        query((SQL / "import.sql").read_text(), variables=(
            f"InputDir={staging.name}", f"Release={release}", f"ClaimGroups={claim_groups}",
            f"TermGroups={term_groups}", f"SourceClaims={source_claims}", f"SourceTerms={source_terms}",
        ))
    connection.execute("DROP TABLE claim_day")
    connection.execute("DROP TABLE term_window")
    return {
        "claim_day_groups": claim_groups,
        "term_window_groups": term_groups,
        "source_claims": source_claims,
        "source_terms": source_terms,
    }


def month_rows(release):
    raw = query(f"""USE FloodInsurance; SET NOCOUNT ON;
        SELECT CONVERT(varchar(256), c.state_key, 2), CONVERT(char(10), c.month_end, 23),
               c.claim_rows, c.net_building, c.net_contents, c.net_icc, e.active_terms,
               e.policies, e.building, e.contents
        FROM nfip_national.claim_payout_month AS c
        JOIN nfip_national.exposure_month AS e
          ON e.release = c.release AND e.state_key = c.state_key AND e.month_end = c.month_end
        WHERE c.release = '{release}'
        ORDER BY CONVERT(varchar(256), c.state_key, 2), c.month_end;""")
    return [
        (state, date.fromisoformat(month), *numbers(metrics))
        for line in raw
        for state, month, *metrics in [line.split("|")]
    ]


def numbers(values):
    return tuple(Decimal(value) if value not in ("", "NULL") else None for value in values)


def compare_florida(rows):
    with (PROFILE / "monthly_claims.csv").open() as claims, (PROFILE / "monthly_exposure.csv").open() as exposure:
        expected = []
        for payment, coverage in zip(csv.reader(claims), csv.reader(exposure), strict=True):
            if payment[0] == "loss_month_end":
                continue
            if payment[0] != coverage[0]:
                raise ValueError("Florida references use different months")
            expected.append((date.fromisoformat(payment[0]), *numbers(payment[1:] + coverage[1:])))
    if [row[1:] for row in rows if row[0] == "464C"] != expected:
        raise ValueError("Florida rows differ from the original snapshot reference")


def verify_guards():
    query("""
        USE FloodInsurance;
        SET NOCOUNT ON;
        BEGIN TRY
            EXEC nfip_national.refresh_month 'ffffffffffffffff', '20240229';
            THROW 50120, 'Invalid 2023 scope accepted', 1;
        END TRY
        BEGIN CATCH
            IF ERROR_NUMBER() <> 50101 THROW;
        END CATCH;

        DECLARE @missing char(16) = LOWER(LEFT(REPLACE(CONVERT(char(36), NEWID()), '-', ''), 16));
        BEGIN TRY
            EXEC nfip_national.refresh_month @missing, '20230228';
            THROW 50121, 'Missing national release accepted', 1;
        END TRY
        BEGIN CATCH
            IF ERROR_NUMBER() <> 50103 THROW;
            IF @@TRANCOUNT > 0 ROLLBACK;
        END CATCH;
    """)


def main():
    release = snapshot_dir().name
    with duckdb.connect(config={"threads": 4, "memory_limit": "2GB", "preserve_insertion_order": False}) as connection:
        stats = load(release, connection)
        expected = connection.execute((SQL / "reference.sql").read_text()).fetchall()
    for month in range(1, 13):
        end = date(2023, month, calendar.monthrange(2023, month)[1])
        query(f"USE FloodInsurance; EXEC nfip_national.refresh_month '{release}', '{end:%Y%m%d}';")
    actual = month_rows(release)
    if actual != expected:
        for target, reference in zip(actual, expected):
            if target != reference:
                raise ValueError(f"SQL Server row {target!r} differs from raw DuckDB reference {reference!r}")
        raise ValueError(f"Expected {len(expected)} rows, found {len(actual)}")

    florida_checked = release == PROFILED_RELEASE
    if florida_checked:
        compare_florida(actual)
    query(f"USE FloodInsurance; EXEC nfip_national.refresh_month '{release}', '20230228';")
    if month_rows(release) != actual:
        raise ValueError("February replay changed the national state-month rows")
    verify_guards()
    print(json.dumps({
        "release": release,
        **stats,
        "state_groups": len({state for state, *_ in actual}),
        "state_month_rows_per_mart": len(actual),
        "months_verified": 12,
        "florida_reference_verified": florida_checked,
        "february_replay_verified": True,
        "year_and_release_guards_verified": True,
    }, indent=2))


if __name__ == "__main__":
    main()
