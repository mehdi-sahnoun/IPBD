import glob
import json
import os
from typing import List

import pandas as pd
import requests

OS_URL = os.getenv("OS_URL", "http://opensearch:9200")
INDEX = os.getenv("OS_INDEX", "nyc-fhv-trips")
RAW_GLOB = os.getenv("RAW_GLOB", "/opt/airflow/data/raw/*.parquet")
PROCESSED_PATH = os.getenv("PROCESSED_PATH", "/opt/airflow/data/processed/nyc_fhv.ndjson")

COLS = [
    "hvfhs_license_num",
    "pickup_datetime",
    "dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_miles",
    "base_passenger_fare",
    "driver_pay",
    "tips",
]

PLATFORM_MAP = {
    "HV0002": "Juno",
    "HV0003": "Lyft",
    "HV0004": "Via",
    "HV0005": "Uber",
}


def check_raw_files():
    files = sorted(glob.glob(RAW_GLOB))
    if not files:
        raise FileNotFoundError(f"No parquet files found for pattern: {RAW_GLOB}")
    print("Raw files found:")
    for f in files:
        print(f" - {f}")
    return files


def create_index():
    requests.delete(f"{OS_URL}/{INDEX}", timeout=30)

    mapping = {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "pickup_datetime": {"type": "date", "format": "yyyy-MM-dd'T'HH:mm:ss"},
                "dropoff_datetime": {"type": "date", "format": "yyyy-MM-dd'T'HH:mm:ss"},
                "platform": {"type": "keyword"},
                "trip_miles": {"type": "float"},
                "duration_min": {"type": "float"},
                "base_passenger_fare": {"type": "float"},
                "driver_pay": {"type": "float"},
                "tips": {"type": "float"},
                "pickup_hour": {"type": "integer"},
                "pickup_year": {"type": "integer"},
                "pickup_month": {"type": "integer"},
                "pickup_day_of_week": {"type": "integer"},
                "PULocationID": {"type": "integer"},
                "DOLocationID": {"type": "integer"},
                "fare_per_mile": {"type": "float"},
                "tip_pct": {"type": "float"}
            }
        }
    }

    resp = requests.put(f"{OS_URL}/{INDEX}", json=mapping, timeout=30)
    resp.raise_for_status()
    print(f"Index {INDEX} created.")


def prepare_ndjson(limit_per_file: int = 200_000):
    files = check_raw_files()
    os.makedirs(os.path.dirname(PROCESSED_PATH), exist_ok=True)

    total_docs = 0

    with open(PROCESSED_PATH, "w", encoding="utf-8") as out:
        for f in files:
            print(f"Reading: {f}")
            df = pd.read_parquet(f, columns=COLS)

            if limit_per_file:
                df = df.head(limit_per_file)

            df = df.dropna(subset=["pickup_datetime", "dropoff_datetime"])
            df["pickup_datetime"] = pd.to_datetime(df["pickup_datetime"])
            df["dropoff_datetime"] = pd.to_datetime(df["dropoff_datetime"])

            df["platform"] = df["hvfhs_license_num"].map(PLATFORM_MAP).fillna("Other")
            df["pickup_hour"] = df["pickup_datetime"].dt.hour
            df["pickup_year"] = df["pickup_datetime"].dt.year
            df["pickup_month"] = df["pickup_datetime"].dt.month
            df["pickup_day_of_week"] = df["pickup_datetime"].dt.dayofweek

            df["duration_min"] = (
                df["dropoff_datetime"] - df["pickup_datetime"]
            ).dt.total_seconds() / 60.0

            df = df[
                (df["duration_min"] > 1)
                & (df["trip_miles"] > 0)
                & (df["base_passenger_fare"] > 0)
            ].copy()

            df["fare_per_mile"] = df["base_passenger_fare"] / df["trip_miles"]
            df["tip_pct"] = (df["tips"] / df["base_passenger_fare"]) * 100.0

            df["pickup_datetime"] = df["pickup_datetime"].dt.strftime("%Y-%m-%dT%H:%M:%S")
            df["dropoff_datetime"] = df["dropoff_datetime"].dt.strftime("%Y-%m-%dT%H:%M:%S")

            records = df.to_dict("records")
            for doc in records:
                out.write(json.dumps(doc, default=str) + "\n")

            total_docs += len(records)
            print(f"Kept {len(records):,} rows from {os.path.basename(f)}")

    print(f"Prepared {total_docs:,} documents into {PROCESSED_PATH}")
    return total_docs


def _send_batch(batch: List[dict]):
    body_lines = []
    for doc in batch:
        body_lines.append(json.dumps({"index": {"_index": INDEX}}))
        body_lines.append(json.dumps(doc, default=str))
    body = "\n".join(body_lines) + "\n"

    resp = requests.post(
        f"{OS_URL}/_bulk",
        data=body,
        headers={"Content-Type": "application/x-ndjson"},
        timeout=60,
    )
    resp.raise_for_status()

    result = resp.json()
    if result.get("errors"):
        raise RuntimeError("Bulk indexing returned errors.")


def bulk_index(batch_size: int = 2000):
    if not os.path.exists(PROCESSED_PATH):
        raise FileNotFoundError(f"Missing prepared NDJSON file: {PROCESSED_PATH}")

    total = 0
    batch = []

    with open(PROCESSED_PATH, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue

            batch.append(json.loads(line))

            if len(batch) >= batch_size:
                _send_batch(batch)
                total += len(batch)
                print(f"Indexed {total:,} docs...")
                batch = []

    if batch:
        _send_batch(batch)
        total += len(batch)

    print(f"Finished indexing {total:,} documents.")
    return total


def verify_index():
    resp = requests.get(f"{OS_URL}/{INDEX}/_count", timeout=30)
    resp.raise_for_status()
    count = resp.json().get("count", 0)
    print(f"OpenSearch count for {INDEX}: {count:,}")

    if count <= 0:
        raise ValueError("Index exists but contains 0 documents.")

    return count
