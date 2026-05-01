import pandas as pd
import json, glob, requests
from tqdm import tqdm

OS_URL = "http://localhost:9200"
INDEX  = "nyc-fhv-trips"

requests.delete(f"{OS_URL}/{INDEX}")

mapping = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0},
    "mappings": {
        "properties": {
            "pickup_datetime":     {"type": "date", "format": "yyyy-MM-dd'T'HH:mm:ss"},
            "platform":            {"type": "keyword"},
            "trip_miles":          {"type": "float"},
            "duration_min":        {"type": "float"},
            "base_passenger_fare": {"type": "float"},
            "driver_pay":          {"type": "float"},
            "tips":                {"type": "float"},
            "pickup_hour":         {"type": "integer"},
            "pickup_year":         {"type": "integer"},
            "pickup_month":        {"type": "integer"},
            "PULocationID":        {"type": "integer"},
            "DOLocationID":        {"type": "integer"},
        }
    }
}
requests.put(f"{OS_URL}/{INDEX}", json=mapping)

COLS = ["hvfhs_license_num","pickup_datetime","dropoff_datetime",
        "PULocationID","DOLocationID","trip_miles",
        "base_passenger_fare","driver_pay","tips"]

files = sorted(glob.glob("/home/groupe8/bigdata-nyc/data/raw/*.parquet"))

all_docs = []
for f in files:
    print(f"Lecture: {f.split('/')[-1]}")
    df = pd.read_parquet(f, columns=COLS).head(200_000)
    df = df.dropna(subset=["pickup_datetime"])
    df["pickup_datetime"]  = pd.to_datetime(df["pickup_datetime"]).dt.strftime("%Y-%m-%dT%H:%M:%S")
    df["dropoff_datetime"] = pd.to_datetime(df["dropoff_datetime"]).dt.strftime("%Y-%m-%dT%H:%M:%S")
    df["platform"] = df["hvfhs_license_num"].map({
        "HV0002":"Juno","HV0003":"Lyft","HV0004":"Via","HV0005":"Uber"
    }).fillna("Other")
    df["pickup_hour"]  = pd.to_datetime(df["pickup_datetime"]).dt.hour
    df["pickup_year"]  = pd.to_datetime(df["pickup_datetime"]).dt.year
    df["pickup_month"] = pd.to_datetime(df["pickup_datetime"]).dt.month
    df["duration_min"] = (
        pd.to_datetime(df["dropoff_datetime"]) -
        pd.to_datetime(df["pickup_datetime"])
    ).dt.total_seconds() / 60
    df = df[(df["duration_min"]>1) & (df["trip_miles"]>0) & (df["base_passenger_fare"]>0)]
    all_docs.extend(df.to_dict("records"))

print(f"Total: {len(all_docs):,} documents")

for i in tqdm(range(0, len(all_docs), 2000), desc="Indexation"):
    batch = all_docs[i:i+2000]
    body = ""
    for doc in batch:
        body += json.dumps({"index": {"_index": INDEX}}) + "\n"
        body += json.dumps(doc, default=str) + "\n"
    requests.post(f"{OS_URL}/_bulk",
        data=body,
        headers={"Content-Type": "application/x-ndjson"})

count = requests.get(f"{OS_URL}/{INDEX}/_count").json()
print(f"\n✓ {count.get('count',0):,} documents indexés !")
