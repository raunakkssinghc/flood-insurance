"""Load and reconcile the Florida marts in the project's SQL Server container."""
import calendar
import csv
import json
from datetime import date
from decimal import Decimal
from pathlib import Path
import subprocess

import duckdb

from stage_florida import snapshot_dir

SQL = Path("sql/server")
OUT = Path("data/sqlserver")
PROFILE = Path("docs/profile/florida-2023")
COMPOSE = ["docker", "compose", "--env-file", "data/sqlserver.env", "-p", "flood-insurance", "-f", str(SQL / "compose.yml")]


def query(sql, *, variables=()):
    # The credential is already inside the container. Keep it out of command output.
    args = [*COMPOSE, "exec", "-T", "sqlserver", "sh", "-c",
            'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -h -1 -W -s "|" "$@"', "sqlcmd"]
    if variables:
        args.extend(["-v", *variables])
    result = subprocess.run(args, input=sql, text=True, stdout=subprocess.PIPE)
    if result.returncode:
        raise RuntimeError(result.stdout.strip())
    return [line.strip() for line in result.stdout.splitlines() if "|" in line]


def expected(name):
    with (PROFILE / f"{name}.csv").open() as f:
        return list(csv.reader(f))[1:]


def export_csv():
    OUT.mkdir(parents=True, exist_ok=True)
    stage = snapshot_dir()
    reference_release = json.loads((PROFILE / 'databricks/load.json').read_text())['snapshot']
    if stage.name != reference_release:
        raise ValueError('The staged release differs from the version used for the reference CSVs')
    with duckdb.connect() as db:
        for file, cols, target in (
            ("NfipClaims", "id,state,dateOfLoss,netBuildingPaymentAmount,netContentsPaymentAmount,netIccPaymentAmount", "claims"),
            ("NfipPolicies", "id,propertyState,policyEffectiveDate,policyTerminationDate,policyCount,totalBuildingInsuranceCoverage,totalContentsInsuranceCoverage", "policies"),
        ):
            db.read_parquet(str(stage / f"{file}.parquet")).project(cols).write_csv(str(OUT / f"{target}.csv"), header=False)
    return stage.name


def check(release):
    for table, cols, ref in (
        ("claim_payout_month", "claims,net_building,net_contents,net_icc", "monthly_claims"),
        ("exposure_month", "contracts,policies,building,contents", "monthly_exposure"),
    ):
        rows = query(f"""USE FloodInsurance; SET NOCOUNT ON;
            SELECT CONVERT(char(10),month_end,23),{cols} FROM nfip.{table}
            WHERE release='{release}' AND state_code='FL' ORDER BY month_end;""")
        def typed(row):
            return (row[0], *(Decimal(v) if v not in ("", "NULL") else None for v in row[1:]))

        if [typed(row.split("|")) for row in rows] != [typed(row) for row in expected(ref)]:
            raise ValueError(f"{table} differs from {ref}: {rows[:2]}")
        print(f"{table}: all 12 months match")


def main():
    release = export_csv()
    query((SQL / "schema.sql").read_text())
    query((SQL / "import.sql").read_text(), variables=(
        f"Release={release}", f"ClaimRows={expected('claim_profile')[0][0]}",
        f"PolicyRows={expected('policy_profile')[0][0]}"))
    for month in range(1, 13):
        end = date(2023, month, calendar.monthrange(2023, month)[1])
        query(f"USE FloodInsurance; EXEC nfip.refresh_month '{release}','FL','{end}';")
    check(release)
    query(f"USE FloodInsurance; EXEC nfip.refresh_month '{release}','FL','2023-02-28';")
    check(release)
    print("February replay preserved the full year")
    query((SQL / "check_boundaries.sql").read_text())
    print("Renewal, cancellation boundary and payment correction checks passed")


if __name__ == "__main__":
    main()
