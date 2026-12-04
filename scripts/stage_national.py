"""Upload a complete OpenFEMA release to a Databricks volume in resumable pieces."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from urllib.parse import urlsplit

import duckdb
import requests

from download import release_key

SOURCES = {"claims": "NfipClaims", "policies": "NfipPolicies"}
VOLUME = "/Volumes/workspace/flood_insurance/raw/national"
BATCH_SIZE = 2_000_000


def workspace():
    settings = {}
    for line in Path(".env").read_text(encoding="utf-8-sig").splitlines():
        name, sep, value = line.partition("=")
        if sep:
            settings[name.strip()] = value.strip().strip("\"'")
    host = settings["DATABRICKS_HOST"]
    url = urlsplit(host if "://" in host else "https://" + host)
    if url.scheme != "https" or url.username or not (url.hostname or "").endswith(
        (".cloud.databricks.com", ".azuredatabricks.net", ".gcp.databricks.com")
    ):
        raise ValueError("Expected a Databricks workspace URL")
    return "https://" + url.hostname, {"Authorization": "Bearer " + settings["DATABRICKS_TOKEN"]}


def stage(name, release, host, headers):
    source = Path("data/raw") / (SOURCES[name] + ".parquet")
    cache = Path("data/national") / release / name
    cache.mkdir(parents=True, exist_ok=True)
    folder = f"{VOLUME}/{release}/{name}"
    with requests.Session() as session:
        session.headers.update(headers)
        session.put(host + "/api/2.0/fs/directories" + folder, timeout=40).raise_for_status()
    with duckdb.connect(config={"threads": 2}) as db:
        low, high, total, missing = db.execute(
            "SELECT min(id), max(id), count(*), count(*)-count(id) FROM read_parquet(?)", [str(source)]
        ).fetchone()
    if missing:
        raise ValueError(f"{source}: {missing} records without IDs")

    def upload(start):
        path = cache / f"{start}.parquet"
        if not path.exists():
            temp = path.with_suffix(".part")
            with duckdb.connect(config={"threads": 1}) as db:
                records = db.read_parquet(str(source)).filter(f"id >= {start} AND id < {start+BATCH_SIZE}")
                records.write_parquet(str(temp), compression="zstd")
            temp.replace(path)
        url = host + "/api/2.0/fs/files" + folder + "/" + path.name
        with requests.Session() as client:
            client.headers.update(headers)
            for attempt in range(3):
                try:
                    status = client.head(url, timeout=30)
                    if status.ok:
                        if int(status.headers["Content-Length"]) != path.stat().st_size:
                            raise ValueError(f"Remote size mismatch: {path.name}")
                        break
                    if status.status_code != 404:
                        status.raise_for_status()
                    with path.open("rb") as data:
                        response = client.put(url, params={"overwrite": "false"}, data=data, timeout=(20, 240))
                        response.raise_for_status()
                    break
                except requests.RequestException:
                    if attempt == 2:
                        raise
        with duckdb.connect(config={"threads": 1}) as db:
            count = db.read_parquet(str(path)).count("*").fetchone()[0]
        print(f"{name}/{path.name}: {count:,} rows", flush=True)
        return count

    with ThreadPoolExecutor(max_workers=3) as pool:
        staged = sum(pool.map(upload, range(low, high+1, BATCH_SIZE)))
    if staged != total:
        raise ValueError(f"{name}: staged {staged}, expected {total}")
    return staged


def save_manifest(release, counts):
    host, headers = workspace()
    path = f"{VOLUME}/{release}/manifest.json"
    body = json.dumps({"snapshot": release, "rows": counts})
    r = requests.put(host + "/api/2.0/fs/files" + path, params={"overwrite": "true"},
                     headers=headers, data=body.encode(), timeout=30)
    r.raise_for_status()


if __name__ == "__main__":
    base, auth = workspace()
    release = release_key()
    counts = {name: stage(name, release, base, auth) for name in SOURCES}
    save_manifest(release, counts)
