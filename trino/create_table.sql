-- Créer le schéma
CREATE SCHEMA IF NOT EXISTS hive.nyc
WITH (location = 's3a://nyc-fhv/');

-- Créer la table externe partitionnée
CREATE TABLE IF NOT EXISTS hive.nyc.trips (
    hvfhs_license_num     VARCHAR,
    PULocationID          INTEGER,
    DOLocationID          INTEGER,
    trip_miles            DOUBLE,
    base_passenger_fare   DOUBLE,
    driver_pay            DOUBLE,
    tips                  DOUBLE,
    pickup_hour           INTEGER,
    pickup_weekday        INTEGER,
    duration_min          DOUBLE,
    speed_mph             DOUBLE,
    fare_per_mile         DOUBLE,
    pickup_year           INTEGER,
    pickup_month          INTEGER,
    platform              VARCHAR
)
WITH (
    format = 'PARQUET',
    external_location = 's3a://nyc-fhv/processed/',
    partitioned_by = ARRAY['pickup_year','pickup_month','platform']
);
