from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("NYC-FHV-ETL") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.shuffle.partitions", "50") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Lecture des données brutes...")
df = spark.read.parquet("/home/groupe8/bigdata-nyc/data/raw/*.parquet")
print(f"Total lignes brutes : {df.count():,}")

df_clean = df \
    .filter(col("pickup_datetime").isNotNull()) \
    .filter(col("dropoff_datetime").isNotNull()) \
    .filter(col("trip_miles") > 0) \
    .filter(col("base_passenger_fare") > 0) \
    .withColumn("pickup_date",    to_date("pickup_datetime")) \
    .withColumn("pickup_year",    year("pickup_datetime")) \
    .withColumn("pickup_month",   month("pickup_datetime")) \
    .withColumn("pickup_hour",    hour("pickup_datetime")) \
    .withColumn("pickup_weekday", dayofweek("pickup_datetime")) \
    .withColumn("duration_min",
        round((unix_timestamp("dropoff_datetime") -
               unix_timestamp("pickup_datetime")) / 60, 2)) \
    .withColumn("speed_mph",
        when(col("duration_min") > 0,
             round(col("trip_miles") / (col("duration_min") / 60), 2))
        .otherwise(None)) \
    .withColumn("fare_per_mile",
        when(col("trip_miles") > 0,
             round(col("base_passenger_fare") / col("trip_miles"), 2))
        .otherwise(None)) \
    .withColumn("platform",
        when(col("hvfhs_license_num") == "HV0002", "Juno")
        .when(col("hvfhs_license_num") == "HV0003", "Lyft")
        .when(col("hvfhs_license_num") == "HV0004", "Via")
        .when(col("hvfhs_license_num") == "HV0005", "Uber")
        .otherwise("Other")) \
    .filter(col("duration_min").between(1, 300)) \
    .filter(col("trip_miles") < 200)

print(f"Lignes après nettoyage : {df_clean.count():,}")

print("\n=== Stats par plateforme ===")
df_clean.groupBy("platform") \
    .agg(
        count("*").alias("nb_trips"),
        round(avg("trip_miles"), 2).alias("avg_miles"),
        round(avg("duration_min"), 2).alias("avg_duration_min"),
        round(avg("base_passenger_fare"), 2).alias("avg_fare"),
        round(sum("base_passenger_fare"), 0).alias("total_revenue")
    ) \
    .orderBy(desc("nb_trips")) \
    .show(truncate=False)

print("\n=== Volume par année ===")
df_clean.groupBy("pickup_year") \
    .agg(count("*").alias("nb_trips")) \
    .orderBy("pickup_year") \
    .show()

print("\n=== Heures de pointe ===")
df_clean.groupBy("pickup_hour") \
    .agg(count("*").alias("nb_trips"),
         round(avg("duration_min"), 1).alias("avg_duration")) \
    .orderBy("pickup_hour") \
    .show(24)

OUTPUT = "s3a://nyc-fhv/processed/"
print(f"\nÉcriture vers {OUTPUT}...")
df_clean.write \
    .mode("overwrite") \
    .partitionBy("pickup_year", "pickup_month", "platform") \
    .parquet(OUTPUT)

print("✓ Écriture terminée !")
spark.stop()
