"""Cache official NFIP v3 Parquet snapshots under data/raw/."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import hashlib
import os
import time

import requests

BASE = "https://www.fema.gov/about/reports-and-data/openfema/v3/"
RAW = Path("data/raw")
CHUNK = 8 * 1024 * 1024


SOURCES = ('NfipClaims', 'NfipPolicies')


def release_key():
    tags = [(RAW / f'{name}.etag').read_text().strip() for name in SOURCES]
    return hashlib.sha256('\n'.join(tags).encode()).hexdigest()[:16]


def download(name):
    url = BASE + name + "V3.parquet"
    first = requests.get(url, headers={"Range": "bytes=0-3"}, timeout=60)
    first.raise_for_status()
    if first.content != b"PAR1" or first.status_code != 206:
        raise ValueError("Expected a ranged Parquet response")
    size = int(first.headers["Content-Range"].split("/")[-1])
    etag = first.headers["ETag"]
    path = RAW / (name + ".parquet")
    marker = path.with_suffix(".etag")
    if path.exists() and path.stat().st_size == size and marker.exists() and marker.read_text() == etag:
        return

    temp = path.with_suffix(".part")
    with temp.open("wb") as f:
        f.truncate(size)

    def fetch(start):
        end = min(start + CHUNK, size) - 1
        for attempt in range(4):
            try:
                r = requests.get(url, headers={"Range": f"bytes={start}-{end}", "If-Match": etag}, timeout=90)
                r.raise_for_status()
                if r.headers.get("Content-Range") != f"bytes {start}-{end}/{size}" or r.headers.get("ETag") != etag or len(r.content) != end-start+1:
                    raise ValueError("Snapshot changed or incomplete range")
                with temp.open("r+b") as f:
                    f.seek(start)
                    f.write(r.content)
                return
            except requests.RequestException:
                if attempt == 3:
                    raise
                time.sleep(2 ** attempt)

    with ThreadPoolExecutor(max_workers=4) as pool:
        for _ in pool.map(fetch, range(0, size, CHUNK)):
            pass
    os.replace(temp, path)
    marker.write_text(etag)
    print(name, size, etag, flush=True)


if __name__ == "__main__":
    RAW.mkdir(parents=True, exist_ok=True)
    for dataset in SOURCES:
        download(dataset)
