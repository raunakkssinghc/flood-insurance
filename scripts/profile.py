"""Write the Florida 2023 profile tables from the two cached snapshots."""
from pathlib import Path

import duckdb


def main():
    out = Path("docs/profile/florida-2023")
    out.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as db:
        db.execute(Path("sql/profile/florida_2023.sql").read_text())
        for table in ("claim_profile", "policy_profile", "monthly_claims", "monthly_exposure"):
            db.table(table).write_csv(str(out / f"{table}.csv"), header=True)
        print("Claims:", db.table("claim_profile").fetchone())
        print("Policies:", db.table("policy_profile").fetchone())
        assert db.sql("SELECT count(*) = count(DISTINCT id) FROM claims").fetchone()[0]
        assert db.sql("SELECT count(*) = count(DISTINCT id) FROM terms").fetchone()[0]
        assert db.sql("SELECT sum(claim_rows) = (SELECT count(*) FROM claims) FROM monthly_claims").fetchone()[0]
        assert db.table("monthly_exposure").count("*").fetchone()[0] == 12


if __name__ == "__main__":
    main()
