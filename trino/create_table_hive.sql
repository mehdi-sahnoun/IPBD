DROP TABLE IF EXISTS nyc.trips;

CREATE EXTERNAL TABLE IF NOT EXISTS nyc.trips (
    hvfhs_license_num     STRING,
    PULocationID          INT,
    DOLocationID          INT,
    trip_miles            DOUBLE,
    base_passenger_fare   DOUBLE,
    driver_pay            DOUBLE,
    tips                  DOUBLE,
    pickup_hour           INT,
    pickup_weekday        INT,
    duration_min          DOUBLE,
    speed_mph             DOUBLE,
    fare_per_mile         DOUBLE
)
PARTITIONED BY (
    pickup_year   INT,
    pickup_month  INT,
    platform      STRING
)
STORED AS PARQUET
LOCATION 's3a://nyc-fhv/processed/';

MSCK REPAIR TABLE nyc.trips;

SELECT COUNT(*) FROM nyc.trips;
