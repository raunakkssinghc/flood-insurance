"""Extract the Florida pilot, retaining every source column."""
from pathlib import Path

import duckdb

from download import RAW, release_key

SCOPE = {
    "NfipClaims": "state = 'FL' AND dateOfLoss >= DATE '2023-01-01' AND dateOfLoss < DATE '2024-01-01'",
    "NfipPolicies": "propertyState = 'FL' AND policyEffectiveDate < DATE '2024-01-01' AND policyTerminationDate > DATE '2023-01-01'",
}


def snapshot_dir():
    return Path("data/stage/florida_2023") / release_key()


if __name__ == "__main__":
    out = snapshot_dir()
    out.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as db:
        for name, condition in SCOPE.items():
            source = RAW / (name + ".parquet")
            target = out / source.name
            rows = db.read_parquet(str(source)).filter(condition)
            rows.write_parquet(str(target), compression="zstd")
            print(target, target.stat().st_size, "bytes")
