from pyspark.sql import SparkSession
from pyspark.sql.functions import col, mean, stddev, lit
from pyspark.sql.types import IntegerType

# Initialize Spark session
spark = SparkSession.builder.appName("ZScoreAnomalyDetection").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# JDBC config
jdbc_url = "jdbc:postgresql://timescaledb:5432/air_traffic"
jdbc_properties = {
    "user": "postgres",
    "password": "postgres",
    "driver": "org.postgresql.Driver"
}

# Read data
df = spark.read.format("jdbc") \
    .option("url", jdbc_url) \
    .option("dbtable", "processed_aircraft_data") \
    .option("user", jdbc_properties["user"]) \
    .option("password", jdbc_properties["password"]) \
    .option("driver", jdbc_properties["driver"]) \
    .load()

# Compute mean and stddev
mean_std = df.select(mean("velocity").alias("mean_velocity"), stddev("velocity").alias("std_velocity")).collect()[0]
mean_val = mean_std["mean_velocity"]
std_val = mean_std["std_velocity"]

if std_val == 0 or std_val is None:
    print("⚠️ Standard deviation is zero or undefined. Skipping Z-score computation.")
    spark.stop()
    exit()

# Compute Z-score
zscore_df = df.withColumn("z_score", ((col("velocity") - lit(mean_val)) / lit(std_val)))

# Identify anomalies
anomalies = zscore_df.filter((col("z_score") > 3) | (col("z_score") < -3)) \
    .withColumn("anomaly_type", lit("z_score_velocity")) \
    .withColumn("cluster_id", lit(None).cast(IntegerType())) \
    .dropDuplicates(["timestamp", "icao24", "z_score"]) \
    .select(
        "timestamp", "icao24", "callsign", "lat", "lon", "altitude", "velocity",
        "anomaly_type", "z_score", "cluster_id"
    )

# Check if empty
if anomalies.rdd.isEmpty():
    print("✅ No Z-score anomalies detected.")
else:
    print("🚨 Z-score anomalies detected:")
    anomalies.show(truncate=False)

    # Save to DB
    anomalies.write \
        .mode("append") \
        .jdbc(jdbc_url, "statistical_anomalies", properties=jdbc_properties)
    print("✅ Z-score anomalies saved to TimescaleDB.")

spark.stop()
