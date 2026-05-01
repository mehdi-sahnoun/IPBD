import json
import os

import geopandas as gpd
import requests

OS_URL = os.getenv("OS_URL", "http://opensearch:9200")
TRIPS_INDEX = os.getenv("TRIPS_INDEX", "nyc-fhv-trips")
PICKUPS_INDEX = os.getenv("PICKUPS_INDEX", "nyc-taxi-zones-pickups")
DROPOFFS_INDEX = os.getenv("DROPOFFS_INDEX", "nyc-taxi-zones-dropoffs")

SHP_PATH = "/opt/airflow/mapdata/taxi_zones.shp"
GEOJSON_PATH = "/opt/airflow/mapdata/taxi_zones.geojson"
PICKUP_COUNTS_PATH = "/opt/airflow/mapdata/pickup_counts.json"
DROPOFF_COUNTS_PATH = "/opt/airflow/mapdata/dropoff_counts.json"
PICKUP_GEOJSON_PATH = "/opt/airflow/mapdata/taxi_zones_pickups.geojson"
DROPOFF_GEOJSON_PATH = "/opt/airflow/mapdata/taxi_zones_dropoffs.geojson"


def check_zone_files():
    required = [
        "/opt/airflow/mapdata/taxi_zones.shp",
        "/opt/airflow/mapdata/taxi_zones.shx",
        "/opt/airflow/mapdata/taxi_zones.dbf",
        "/opt/airflow/mapdata/taxi_zones.prj",
    ]
    missing = [f for f in required if not os.path.exists(f)]
    if missing:
        raise FileNotFoundError(f"Missing shapefile components: {missing}")
    print("All shapefile files are present.")


def convert_shapefile_to_geojson():
    gdf = gpd.read_file(SHP_PATH)

    if gdf.crs is not None:
        gdf = gdf.to_crs(epsg=4326)

    gdf.to_file(GEOJSON_PATH, driver="GeoJSON")
    print(f"Created {GEOJSON_PATH}")


def _aggregate_terms(field_name: str, out_path: str):
    query = {
        "size": 0,
        "aggs": {
            "zones": {
                "terms": {
                    "field": field_name,
                    "size": 1000
                }
            }
        }
    }

    r = requests.get(f"{OS_URL}/{TRIPS_INDEX}/_search", json=query, timeout=60)
    r.raise_for_status()

    buckets = r.json()["aggregations"]["zones"]["buckets"]
    counts = {int(b["key"]): b["doc_count"] for b in buckets}

    with open(out_path, "w") as f:
        json.dump(counts, f, indent=2)

    print(f"Saved {len(counts)} counts to {out_path}")


def aggregate_pickups():
    _aggregate_terms("PULocationID", PICKUP_COUNTS_PATH)


def aggregate_dropoffs():
    _aggregate_terms("DOLocationID", DROPOFF_COUNTS_PATH)


def _enrich_geojson(counts_path: str, output_geojson: str, count_field: str):
    with open(GEOJSON_PATH) as f:
        geo = json.load(f)

    with open(counts_path) as f:
        counts = {int(k): v for k, v in json.load(f).items()}

    for feature in geo["features"]:
        props = feature["properties"]
        loc_id = int(props["LocationID"])
        props[count_field] = counts.get(loc_id, 0)

    with open(output_geojson, "w") as f:
        json.dump(geo, f)

    print(f"Created {output_geojson}")


def enrich_pickup_geojson():
    _enrich_geojson(PICKUP_COUNTS_PATH, PICKUP_GEOJSON_PATH, "trip_count")


def enrich_dropoff_geojson():
    _enrich_geojson(DROPOFF_COUNTS_PATH, DROPOFF_GEOJSON_PATH, "trip_count")


def _create_geo_index(index_name: str):
    requests.delete(f"{OS_URL}/{index_name}", timeout=30)

    mapping = {
        "mappings": {
            "properties": {
                "LocationID": {"type": "integer"},
                "zone": {"type": "keyword"},
                "borough": {"type": "keyword"},
                "trip_count": {"type": "integer"},
                "geometry": {"type": "geo_shape"}
            }
        }
    }

    r = requests.put(f"{OS_URL}/{index_name}", json=mapping, timeout=30)
    r.raise_for_status()
    print(f"Created index {index_name}")


def create_pickups_index():
    _create_geo_index(PICKUPS_INDEX)


def create_dropoffs_index():
    _create_geo_index(DROPOFFS_INDEX)


def _load_geojson(path: str, index_name: str):
    with open(path) as f:
        data = json.load(f)

    for feature in data["features"]:
        props = feature["properties"]
        doc = {
            "LocationID": int(props["LocationID"]),
            "zone": props.get("zone"),
            "borough": props.get("borough"),
            "trip_count": int(props.get("trip_count", 0)),
            "geometry": feature["geometry"]
        }
        r = requests.post(f"{OS_URL}/{index_name}/_doc", json=doc, timeout=30)
        r.raise_for_status()

    print(f"Loaded {index_name}")


def load_pickups_index():
    _load_geojson(PICKUP_GEOJSON_PATH, PICKUPS_INDEX)


def load_dropoffs_index():
    _load_geojson(DROPOFF_GEOJSON_PATH, DROPOFFS_INDEX)


def verify_geo_indices():
    for index_name in [PICKUPS_INDEX, DROPOFFS_INDEX]:
        r = requests.get(f"{OS_URL}/{index_name}/_count", timeout=30)
        r.raise_for_status()
        count = r.json().get("count", 0)
        print(f"{index_name}: {count}")
        if count <= 0:
            raise ValueError(f"{index_name} is empty")
