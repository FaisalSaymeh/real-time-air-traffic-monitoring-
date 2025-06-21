from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType

# JDBC Connection Details
jdbc_url = "jdbc:postgresql://timescaledb:5432/air_traffic"
jdbc_properties = {
    "user": "postgres",
    "password": "postgres",  # ← Add actual password if set, leave blank if none
    "driver": "org.postgresql.Driver"
}

# Define schema
schema = StructType([
    StructField("timestamp", LongType()),
    StructField("icao24", StringType()),
    StructField("callsign", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("altitude", DoubleType()),
    StructField("velocity", DoubleType()),
    StructField("velocity_alert", BooleanType()),
    StructField("geo_fence_alert", BooleanType()),
    StructField("zone", StringType()),
    StructField("alert_type", StringType()),
    StructField("flight_phase", StringType()),
])

spark = SparkSession.builder.appName("WriteToTimescaleDB").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Read from Kafka topic: processed-aircraft-data
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "processed-aircraft-data") \
    .load()

parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# 🔄 Write full processed data to processed_aircraft_data (no filter)
processed_writer = parsed_df.writeStream \
    .foreachBatch(lambda df, _: 
        df.write
          .mode("append")
          .jdbc(jdbc_url, "processed_aircraft_data", properties=jdbc_properties)
    ) \
    .start()

# 🔄 Filter alerts and write to alerts table
alerts_writer = parsed_df.filter((col("velocity_alert") | col("geo_fence_alert"))) \
    .writeStream \
    .foreachBatch(lambda df, _: df.write.mode("append").jdbc(jdbc_url, "alerts", properties=jdbc_properties)) \
    .start()

spark.streams.awaitAnyTermination()
