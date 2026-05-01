import pandas as pd
import json, time, glob
from kafka import KafkaProducer
from tqdm import tqdm

TOPIC = "nyc-fhv-trips"
BATCH = 500

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    compression_type="gzip",
)

files = sorted(glob.glob("/home/groupe8/bigdata-nyc/data/raw/*.parquet"))
if not files:
    print("Aucun fichier trouvé dans data/raw/")
    exit(1)

for fpath in files:
    print(f"\n→ Envoi: {fpath}")
    df = pd.read_parquet(fpath, columns=[
        "hvfhs_license_num","dispatching_base_num",
        "pickup_datetime","dropoff_datetime",
        "PULocationID","DOLocationID",
        "trip_miles","trip_time","base_passenger_fare",
        "tolls","bcf","sales_tax","congestion_surcharge","tips",
        "driver_pay","shared_request_flag","shared_match_flag"
    ])
    df = df.dropna(subset=["pickup_datetime","PULocationID","DOLocationID"])
    df["pickup_datetime"] = df["pickup_datetime"].astype(str)
    df["dropoff_datetime"] = df["dropoff_datetime"].astype(str)

    records = df.to_dict("records")
    for i in tqdm(range(0, len(records), BATCH), desc="Batches"):
        batch = records[i:i+BATCH]
        producer.send(TOPIC, value=batch)
        time.sleep(0.05)

    producer.flush()
    print(f"  ✓ {len(records):,} trips envoyés")

producer.close()
print("\nProduction terminée !")
