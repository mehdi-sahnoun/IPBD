import os
os.environ["PYSPARK_SUBMIT_ARGS"] = "--driver-memory 8g pyspark-shell"

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import glob

spark = SparkSession.builder \
    .appName("NYC-FHV-ETL") \
    .config("spark.driver.memory", "8g") \
    .config("spark.executor.memory", "8g") \
    .config("spark.driver.maxResultSize", "4g") \
    .config("spark.sql.shuffle.partitions", "20") \
    .config("spark.sql.parquet.enableVectorizedReader", "false") \
    .config("spark.sql.files.maxPartitionBytes", "134217728") \
    .config("spark.local.dir", "/home/groupe8/bigdata-nyc/spark-tmp") \
    .config("spark.hadoop.fs.s3a.fast.upload.buffer", "array") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.maximum", "100") \
    .config("spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

COLS = [
    "hvfhs_license_num","pickup_datetime","dropoff_datetime",
    "PULocationID","DOLocationID","trip_miles",
    "base_passenger_fare","driver_pay","tips",
    "shared_request_flag","shared_match_flag"
]

files = sorted(glob.glob("/home/groupe8/bigdata-nyc/data/raw/*.parquet"))
print(f"Fichiers trouvés: {len(files)}")

dfs = []
for f in files:
    print(f"Lecture: {f.split('/')[-1]}")
    try:
        df = spark.read.parquet(f)
        cols_present = [c for c in COLS if c in df.columns]
        df = df.select(cols_present)
        dfs.append(df)
    except Exception as e:
        print(f"  ✗ Erreur: {e}")

print("Union des dataframes...")
df = dfs[0]
for d in dfs[1:]:
    df = df.unionByName(d, allowMissingColumns=True)

print(f"Total lignes brutes: {df.count():,}")

df_clean = df \
    .filter(col("pickup_datetime").isNotNull()) \
    .filter(col("dropoff_datetime").isNotNull()) \
    .filter(col("trip_miles") > 0) \
    .filter(col("base_passenger_fare") > 0) \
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

print(f"Lignes après nettoyage: {df_clean.count():,}")

print("\n=== Stats par plateforme ===")
df_clean.groupBy("platform") \
    .agg(
        count("*").alias("nb_trips"),
        round(avg("trip_miles"), 2).alias("avg_miles"),
        round(avg("base_passenger_fare"), 2).alias("avg_fare")
    ) \
    .orderBy(desc("nb_trips")) \
    .show(truncate=False)

print("\n=== Volume par année ===")
df_clean.groupBy("pickup_year") \
    .agg(count("*").alias("nb_trips")) \
    .orderBy("pickup_year") \
    .show()

df_clean = df_clean.repartition(20)
OUTPUT = "s3a://nyc-fhv/processed/"
print(f"\nÉcriture vers {OUTPUT}...")
df_clean.write \
    .mode("overwrite") \
    .partitionBy("pickup_year", "pickup_month", "platform") \
    .parquet(OUTPUT)

print("✓ Écriture terminée !")
spark.stop()
