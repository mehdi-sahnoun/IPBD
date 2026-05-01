import os
from typing import Optional

import requests
from fastapi import FastAPI, Query, HTTPException

OPENSEARCH_URL = os.getenv("OPENSEARCH_URL", "http://opensearch:9200")
TRIPS_INDEX = os.getenv("TRIPS_INDEX", "nyc-fhv-trips")
PICKUPS_INDEX = os.getenv("PICKUPS_INDEX", "nyc-taxi-zones-pickups")
DROPOFFS_INDEX = os.getenv("DROPOFFS_INDEX", "nyc-taxi-zones-dropoffs")

app = FastAPI(
    title="NYC FHV Trips API",
    description="API on top of OpenSearch for trip analytics and zone maps",
    version="1.0.0",
)


def os_get(path: str, body: Optional[dict] = None):
    url = f"{OPENSEARCH_URL}{path}"
    r = requests.get(url, json=body, timeout=60)
    if not r.ok:
        raise HTTPException(status_code=500, detail=r.text)
    return r.json()


@app.get("/health")
def health():
    r = requests.get(f"{OPENSEARCH_URL}", timeout=10)
    if not r.ok:
        raise HTTPException(status_code=500, detail="OpenSearch not reachable")
    return {"api": "ok", "opensearch": "ok"}


@app.get("/stats/platforms")
def stats_platforms():
    query = {
        "size": 0,
        "aggs": {
            "platforms": {
                "terms": {
                    "field": "platform",
                    "size": 10
                }
            }
        }
    }
    data = os_get(f"/{TRIPS_INDEX}/_search", query)
    buckets = data["aggregations"]["platforms"]["buckets"]
    return {
        "index": TRIPS_INDEX,
        "results": [
            {"platform": b["key"], "trip_count": b["doc_count"]}
            for b in buckets
        ]
    }


@app.get("/stats/hours")
def stats_hours(platform: Optional[str] = Query(default=None)):
    must_filters = []
    if platform:
        must_filters.append({"term": {"platform": platform}})

    query = {
        "size": 0,
        "query": {
            "bool": {
                "filter": must_filters
            }
        },
        "aggs": {
            "hours": {
                "terms": {
                    "field": "pickup_hour",
                    "size": 24,
                    "order": {"_key": "asc"}
                }
            }
        }
    }

    data = os_get(f"/{TRIPS_INDEX}/_search", query)
    buckets = data["aggregations"]["hours"]["buckets"]
    return {
        "platform": platform,
        "results": [
            {"pickup_hour": b["key"], "trip_count": b["doc_count"]}
            for b in buckets
        ]
    }


@app.get("/stats/revenue-by-month")
def revenue_by_month(platform: Optional[str] = Query(default=None)):
    must_filters = []
    if platform:
        must_filters.append({"term": {"platform": platform}})

    query = {
        "size": 0,
        "query": {
            "bool": {
                "filter": must_filters
            }
        },
        "aggs": {
            "months": {
                "date_histogram": {
                    "field": "pickup_datetime",
                    "calendar_interval": "month"
                },
                "aggs": {
                    "revenue": {"sum": {"field": "base_passenger_fare"}},
                    "driver_pay": {"sum": {"field": "driver_pay"}},
                    "tips": {"sum": {"field": "tips"}}
                }
            }
        }
    }

    data = os_get(f"/{TRIPS_INDEX}/_search", query)
    buckets = data["aggregations"]["months"]["buckets"]
    return {
        "platform": platform,
        "results": [
            {
                "month": b["key_as_string"],
                "trip_count": b["doc_count"],
                "revenue": b["revenue"]["value"],
                "driver_pay": b["driver_pay"]["value"],
                "tips": b["tips"]["value"],
            }
            for b in buckets
        ]
    }


@app.get("/zones/top-pickups")
def top_pickups(limit: int = Query(default=10, ge=1, le=50)):
    query = {
        "size": limit,
        "sort": [{"trip_count": {"order": "desc"}}],
        "_source": ["LocationID", "zone", "borough", "trip_count"]
    }
    data = os_get(f"/{PICKUPS_INDEX}/_search", query)
    return {
        "index": PICKUPS_INDEX,
        "results": [hit["_source"] for hit in data["hits"]["hits"]]
    }


@app.get("/zones/top-dropoffs")
def top_dropoffs(limit: int = Query(default=10, ge=1, le=50)):
    query = {
        "size": limit,
        "sort": [{"trip_count": {"order": "desc"}}],
        "_source": ["LocationID", "zone", "borough", "trip_count"]
    }
    data = os_get(f"/{DROPOFFS_INDEX}/_search", query)
    return {
        "index": DROPOFFS_INDEX,
        "results": [hit["_source"] for hit in data["hits"]["hits"]]
    }


@app.get("/zones/zone/{location_id}")
def zone_details(location_id: int):
    pickup_query = {
        "query": {"term": {"LocationID": location_id}},
        "_source": ["LocationID", "zone", "borough", "trip_count"]
    }
    dropoff_query = {
        "query": {"term": {"LocationID": location_id}},
        "_source": ["LocationID", "zone", "borough", "trip_count"]
    }

    pickup_data = os_get(f"/{PICKUPS_INDEX}/_search", pickup_query)
    dropoff_data = os_get(f"/{DROPOFFS_INDEX}/_search", dropoff_query)

    pickup_hit = pickup_data["hits"]["hits"]
    dropoff_hit = dropoff_data["hits"]["hits"]

    if not pickup_hit and not dropoff_hit:
        raise HTTPException(status_code=404, detail="Zone not found")

    result = {"LocationID": location_id}

    if pickup_hit:
        result["pickup"] = pickup_hit[0]["_source"]
    if dropoff_hit:
        result["dropoff"] = dropoff_hit[0]["_source"]

    return result
