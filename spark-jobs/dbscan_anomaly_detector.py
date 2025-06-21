from pyspark.sql import SparkSession
from pyspark.sql.functions import col, collect_list, struct, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, IntegerType
from sklearn.cluster import DBSCAN
import numpy as np
import os

# Initialize Spark session
spark = SparkSession.builder.appName("DBSCAN_Anomaly_Detection").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# JDBC configuration
jdbc_url = "jdbc:postgresql://timescaledb:5432/air_traffic"
jdbc_properties = {
    "user": "postgres",
    "password": "postgres",
    "driver": "org.postgresql.Driver"
}

# Read processed aircraft data
df = spark.read.format("jdbc") \
    .option("url", jdbc_url) \
    .option("dbtable", "processed_aircraft_data") \
    .option("user", jdbc_properties["user"]) \
    .option("password", jdbc_properties["password"]) \
    .option("driver", jdbc_properties["driver"]) \
    .load()

# Filter rows with valid lat/lon
valid_df = df.filter(col("lat").isNotNull() & col("lon").isNotNull())

# Group recent points by aircraft
grouped_df = valid_df.groupBy("icao24").agg(
    collect_list(struct(
        "timestamp", "lat", "lon", "callsign", "altitude", "velocity"
    )).alias("trajectory")
)

def detect_outliers(icao24, rows):
    coords = np.array([[float(row.lat), float(row.lon)] for row in rows])
    if len(coords) < 5:
        return []  # Skip small samples

    db = DBSCAN(eps=0.05, min_samples=3).fit(coords)
    labels = db.labels_

    outliers = []
    for idx, label in enumerate(labels):
        if label == -1:
            r = rows[idx]
            outliers.append((r.timestamp, icao24, r.callsign, r.lat, r.lon, r.altitude, r.velocity,
                             "trajectory_dbscan", None, -1))
    return outliers

# Apply detection per aircraft
all_outliers = grouped_df.rdd.flatMap(lambda row: detect_outliers(row["icao24"], row["trajectory"])).collect()

# Convert to DataFrame only if non-empty
if all_outliers:
    schema = StructType([
    StructField("timestamp", LongType(), False),     
    StructField("icao24", StringType(), True),
    StructField("callsign", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("altitude", DoubleType(), True),
    StructField("velocity", DoubleType(), True),
    StructField("anomaly_type", StringType(), True),
    StructField("z_score", DoubleType(), True),
    StructField("cluster_id", IntegerType(), True),
])
    anomalies_df = spark.createDataFrame(all_outliers, schema=schema)

    # Write anomalies to DB
    anomalies_df.write.mode("append").jdbc(jdbc_url, "statistical_anomalies", properties=jdbc_properties)
    print("✅ DBSCAN anomaly detection complete and saved to TimescaleDB.")
else:
    print("ℹ️ No trajectory anomalies detected. All flights follow expected patterns.")

spark.stop()
