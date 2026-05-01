import pandas as pd
import json, glob, requests
from tqdm import tqdm

OS_URL = "http://localhost:9200"
INDEX  = "nyc-fhv-trips"

# Supprimer l'index s'il existe
requests.delete(f"{OS_URL}/{INDEX}")

# Créer l'index avec mapping
mapping = {
    "settings": {
        "number_of_shards": 2,
        "number_of_replicas": 0,
        "refresh_interval": "30s"
    },
    "mappings": {
        "properties": {
            "pickup_datetime":     {"type": "date", "format": "yyyy-MM-dd'T'HH:mm:ss"},
            "dropoff_datetime":    {"type": "date", "format": "yyyy-MM-dd'T'HH:mm:ss"},
            "platform":            {"type": "keyword"},
            "hvfhs_license_num":   {"type": "keyword"},
            "trip_miles":          {"type": "float"},
            "duration_min":        {"type": "float"},
            "base_passenger_fare": {"type": "float"},
            "driver_pay":          {"type": "float"},
            "tips":                {"type": "float"},
            "speed_mph":           {"type": "float"},
            "fare_per_mile":       {"type": "float"},
            "pickup_hour":         {"type": "integer"},
            "pickup_year":         {"type": "integer"},
            "pickup_month":        {"type": "integer"},
            "pickup_weekday":      {"type": "integer"},
            "PULocationID":        {"type": "integer"},
            "DOLocationID":        {"type": "integer"},
        }
    }
}

r = requests.put(f"{OS_URL}/{INDEX}", json=mapping)
print(f"Index créé: {r.status_code}")

# Lire les fichiers Parquet
COLS = [
    "hvfhs_license_num","pickup_datetime","dropoff_datetime",
    "PULocationID","DOLocationID","trip_miles",
    "base_passenger_fare","driver_pay","tips"
]

files = sorted(glob.glob("/home/groupe8/bigdata-nyc/data/raw/*.parquet"))
print(f"Fichiers trouvés: {len(files)}")

all_docs = []
for f in files:
    print(f"Lecture: {f}")
    df = pd.read_parquet(f, columns=COLS).head(100_000)
    df = df.dropna(subset=["pickup_datetime"])
    df["pickup_datetime"]  = pd.to_datetime(df["pickup_datetime"]).dt.strftime("%Y-%m-%dT%H:%M:%S")
    df["dropoff_datetime"] = pd.to_datetime(df["dropoff_datetime"]).dt.strftime("%Y-%m-%dT%H:%M:%S")
    df["platform"] = df["hvfhs_license_num"].map({
        "HV0002":"Juno","HV0003":"Lyft","HV0004":"Via","HV0005":"Uber"
    }).fillna("Other")
    df["pickup_hour"]    = pd.to_datetime(df["pickup_datetime"]).dt.hour
    df["pickup_year"]    = pd.to_datetime(df["pickup_datetime"]).dt.year
    df["pickup_month"]   = pd.to_datetime(df["pickup_datetime"]).dt.month
    df["pickup_weekday"] = pd.to_datetime(df["pickup_datetime"]).dt.weekday
    df["duration_min"]   = (
        pd.to_datetime(df["dropoff_datetime"]) -
        pd.to_datetime(df["pickup_datetime"])
    ).dt.total_seconds() / 60
    df["speed_mph"]     = df["trip_miles"] / (df["duration_min"] / 60 + 1e-9)
    df["fare_per_mile"] = df["base_passenger_fare"] / (df["trip_miles"] + 1e-9)
    df = df[
        (df["duration_min"] > 1) &
        (df["trip_miles"] > 0) &
        (df["base_passenger_fare"] > 0) &
        (df["speed_mph"] < 100)
    ]
    all_docs.extend(df.to_dict("records"))

print(f"Total documents: {len(all_docs):,}")

# Bulk indexation
BULK = 2000
errors = 0
for i in tqdm(range(0, len(all_docs), BULK), desc="Indexation"):
    batch = all_docs[i:i+BULK]
    body = ""
    for doc in batch:
        body += json.dumps({"index": {"_index": INDEX}}) + "\n"
        body += json.dumps(doc, default=str) + "\n"
    r = requests.post(
        f"{OS_URL}/_bulk",
        data=body,
        headers={"Content-Type": "application/x-ndjson"}
    )
    if r.json().get("errors"):
        errors += 1

print(f"\n✓ Indexation terminée ! Erreurs: {errors}")
count = requests.get(f"{OS_URL}/{INDEX}/_count").json()
print(f"Documents indexés: {count.get('count',0):,}")
