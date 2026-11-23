"""Extract the Florida pilot, retaining every source column."""
import hashlib
from pathlib import Path

import duckdb

RAW = Path("data/raw")
SCOPE = {
    "NfipClaims": "state = 'FL' AND dateOfLoss >= DATE '2023-01-01' AND dateOfLoss < DATE '2024-01-01'",
    "NfipPolicies": "propertyState = 'FL' AND policyEffectiveDate < DATE '2024-01-01' AND policyTerminationDate > DATE '2023-01-01'",
}


def snapshot_dir():
    tags = [RAW.joinpath(name + ".etag").read_text().strip() for name in SCOPE]
    key = hashlib.sha256("\n".join(tags).encode()).hexdigest()[:16]
    return Path("data/stage/florida_2023") / key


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
