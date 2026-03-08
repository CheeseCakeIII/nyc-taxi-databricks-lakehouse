"""Download REAL NYC TLC files into DBFS landing zone.

Downloads:
- Yellow taxi tripdata monthly parquet: yellow_tripdata_<YYYY-MM>.parquet
- Taxi zone lookup CSV: taxi_zone_lookup.csv

Sources are the public NYC TLC distribution (CloudFront).
"""

import argparse
import os
import urllib.request
from urllib.error import URLError, HTTPError

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
TRIP_TEMPLATE = BASE_URL + "/trip-data/yellow_tripdata_{month}.parquet"
ZONES_URL = BASE_URL + "/misc/taxi_zone_lookup.csv"

def dbfs_to_local(dbfs_path: str) -> str:
    """Convert dbfs:/... to /dbfs/... for local file writing in Databricks."""
    if not dbfs_path.startswith("dbfs:/"):
        raise ValueError(f"Expected dbfs:/ path, got: {dbfs_path}")
    return "/dbfs" + dbfs_path[len("dbfs:"):]  # keep leading /

def download(url: str, dst_local_path: str) -> None:
    os.makedirs(os.path.dirname(dst_local_path), exist_ok=True)
    tmp_path = dst_local_path + ".tmp"
    try:
        with urllib.request.urlopen(url) as resp, open(tmp_path, "wb") as f:
            chunk = resp.read(1024 * 1024)
            while chunk:
                f.write(chunk)
                chunk = resp.read(1024 * 1024)
        os.replace(tmp_path, dst_local_path)
    except (HTTPError, URLError) as e:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise RuntimeError(f"Failed to download {url}: {e}") from e

def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--raw-base-path", required=True, help="e.g. dbfs:/tmp/nyc_taxi/raw")
    p.add_argument("--month", required=True, help="YYYY-MM, e.g. 2024-01")
    args = p.parse_args()

    raw_base = args.raw_base_path.rstrip("/")
    month = args.month

    trips_url = TRIP_TEMPLATE.format(month=month)
    trips_dbfs = f"{raw_base}/yellow/trips/month={month}/yellow_tripdata_{month}.parquet"
    zones_dbfs = f"{raw_base}/reference/taxi_zone_lookup.csv"

    trips_local = dbfs_to_local(trips_dbfs)
    zones_local = dbfs_to_local(zones_dbfs)

    print(f"⬇️  Downloading trips: {trips_url}")
    download(trips_url, trips_local)

    print(f"⬇️  Downloading zones: {ZONES_URL}")
    download(ZONES_URL, zones_local)

    print("✅ Download complete")
    print(f"Trips -> {trips_dbfs}")
    print(f"Zones -> {zones_dbfs}")

if __name__ == "__main__":
    main()
