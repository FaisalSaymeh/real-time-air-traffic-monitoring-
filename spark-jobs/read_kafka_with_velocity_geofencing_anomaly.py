import math
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, udf, struct, when, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType, ArrayType


# Geo-fence configuration
GEO_FENCE_ZONES = [
    {"name": "Area 51", "lat": 37.2350, "lon": -115.8111, "radius_km": 10, "altitude_threshold_m": 2000},
    {"name": "White House / Capitol / Pentagon", "lat": 38.8951, "lon": -77.0364, "radius_km": 5, "altitude_threshold_m": 1250},
    {"name": "Mecca", "lat": 21.4225, "lon": 39.8262, "radius_km": 3, "altitude_threshold_m": 1000},
    {"name": "Medina", "lat": 24.5247, "lon": 39.5692, "radius_km": 3, "altitude_threshold_m": 1000},
    {"name": "Vatican City", "lat": 41.9029, "lon": 12.4534, "radius_km": 2, "altitude_threshold_m": 1000},
    {"name": "Taj Mahal", "lat": 27.1751, "lon": 78.0421, "radius_km": 2, "altitude_threshold_m": 1000},
    {"name": "Dome of the Rock / Al-Aqsa", "lat": 31.7767, "lon": 35.2356, "radius_km": 2, "altitude_threshold_m": 1000},
    {"name": "Galápagos Islands", "lat": -0.9538, "lon": -90.9656, "radius_km": 10, "altitude_threshold_m": 1250},
    {"name": "Yellowstone National Park", "lat": 44.4280, "lon": -110.5885, "radius_km": 15, "altitude_threshold_m": 1250},
    {"name": "Mount Everest", "lat": 27.9881, "lon": 86.9250, "radius_km": 10, "altitude_threshold_m": 2000},
    {"name": "Amazon Rainforest (Brazil/Peru)", "lat": -3.4653, "lon": -62.2159, "radius_km": 50, "altitude_threshold_m": 1250},
    {"name": "New York City - Manhattan", "lat": 40.7831, "lon": -73.9712, "radius_km": 5, "altitude_threshold_m": 1200},
    {"name": "London - Westminster", "lat": 51.4995, "lon": -0.1248, "radius_km": 3, "altitude_threshold_m": 1200},
    {"name": "Paris - Eiffel Tower", "lat": 48.8584, "lon": 2.2945, "radius_km": 3, "altitude_threshold_m": 1200},
    {"name": "Tokyo - Imperial Palace", "lat": 35.6852, "lon": 139.7528, "radius_km": 3, "altitude_threshold_m": 1200},
    {"name": "North Korea (central point)", "lat": 40.3399, "lon": 127.5101, "radius_km": 100, "altitude_threshold_m": 5000},
    {"name": "Baikonur Cosmodrome", "lat": 45.9646, "lon": 63.3050, "radius_km": 20, "altitude_threshold_m": 6000},
    {"name": "Cape Canaveral", "lat": 28.3922, "lon": -80.6077, "radius_km": 15, "altitude_threshold_m": 6000},
    {"name": "Woomera Test Range", "lat": -30.9500, "lon": 136.5000, "radius_km": 100, "altitude_threshold_m": 6000},
    {"name": "Kremlin / Moscow Center", "lat": 55.7517, "lon": 37.6178, "radius_km": 5, "altitude_threshold_m": 1250},
    {"name": "Syria - Damascus", "lat": 33.5138, "lon": 36.2765, "radius_km": 50, "altitude_threshold_m": 5000},
    {"name": "Ukraine - Donetsk", "lat": 48.0159, "lon": 37.8028, "radius_km": 50, "altitude_threshold_m": 5000},
    {"name": "Libya - Tripoli", "lat": 32.8872, "lon": 13.1913, "radius_km": 50, "altitude_threshold_m": 5000},
    {"name": "Yemen - Sana'a", "lat": 15.3694, "lon": 44.1910, "radius_km": 30, "altitude_threshold_m": 5000},
    {"name": "Ethiopia - Tigray", "lat": 14.0323, "lon": 38.3166, "radius_km": 50, "altitude_threshold_m": 5000},
    {"name": "Sudan - Khartoum", "lat": 15.5007, "lon": 32.5599, "radius_km": 30, "altitude_threshold_m": 5000},
    {"name": "China - Lop Nur Test Zone", "lat": 40.5600, "lon": 90.9000, "radius_km": 50, "altitude_threshold_m": 2000},
    {"name": "South China Sea - Spratly Islands", "lat": 10.0000, "lon": 114.0000, "radius_km": 50, "altitude_threshold_m": 2000},
    {"name": "Los Alamos National Lab", "lat": 35.8800, "lon": -106.3031, "radius_km": 5, "altitude_threshold_m": 2000},
    {"name": "RAF Menwith Hill", "lat": 54.0080, "lon": -1.6117, "radius_km": 5, "altitude_threshold_m": 2000},
    {"name": "Canadian Forces Base North Bay", "lat": 46.3634, "lon": -79.4221, "radius_km": 5, "altitude_threshold_m": 2000},
    {"name": "Indian Military Base - Pokhran", "lat": 27.0955, "lon": 71.7536, "radius_km": 10, "altitude_threshold_m": 2000},
    {"name": "Chinese Military Zone - Hainan", "lat": 19.5664, "lon": 109.9497, "radius_km": 50, "altitude_threshold_m": 2000},
    {"name": "Kapustin Yar (Russia)", "lat": 48.5667, "lon": 45.7833, "radius_km": 50, "altitude_threshold_m": 2000},
    {"name": "UN HQ - New York", "lat": 40.7496, "lon": -73.9676, "radius_km": 2, "altitude_threshold_m": 1250},
    {"name": "NATO HQ - Brussels", "lat": 50.8780, "lon": 4.4329, "radius_km": 3, "altitude_threshold_m": 1250},
    {"name": "G20 Summit (example - Osaka)", "lat": 34.6937, "lon": 135.5023, "radius_km": 5, "altitude_threshold_m": 1250},
    {"name": "Olympics - Paris 2024", "lat": 48.8566, "lon": 2.3522, "radius_km": 10, "altitude_threshold_m": 1250},
    {"name": "Chinese Spaceport - Wenchang", "lat": 19.6144, "lon": 110.9516, "radius_km": 20, "altitude_threshold_m": 6000},
    {"name": "French Guiana - Kourou", "lat": 5.2360, "lon": -52.7680, "radius_km": 20, "altitude_threshold_m": 6000},
    {"name": "Cheyenne Mountain Complex", "lat": 38.7442, "lon": -104.8467, "radius_km": 5, "altitude_threshold_m": 2000}
]

# Haversine
def haversine(lat1, lon1, lat2, lon2):
    R = 6371
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2)**2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2)**2
    return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))

# Geo-fencing
def check_geo_fence(lat, lon, alt):
    if lat is None or lon is None or alt is None:
        return (False, None)
    for zone in GEO_FENCE_ZONES:
        dist = haversine(lat, lon, zone['lat'], zone['lon'])
        if dist <= zone['radius_km'] and alt <= zone['altitude_threshold_m']:
            return (True, zone['name'])
    return (False, None)

# Velocity validation with anomaly check
def validate_velocity(given_velocity, vertical_rate):
    if given_velocity is None:
        return (None, True)
    if given_velocity >= 350:
        return (given_velocity, True)
    if given_velocity == 0 and vertical_rate != 0:
        return (given_velocity, True)
    return (given_velocity, False)

# Updated flight phase detection with velocity_kmh
def detect_flight_phase(altitude, vertical_rate, velocity_kmh):
    if altitude is None or vertical_rate is None or velocity_kmh is None:
        return None

    if velocity_kmh == 0 and vertical_rate == 0:
        return "parked"
    elif velocity_kmh <= 30:
        return "taxiing"
    elif altitude < 100 and vertical_rate > 1.5:
        return "takeoff"
    elif vertical_rate > 1.5:
        return "climb"
    elif vertical_rate < -1.5:
        return "descent"
    elif altitude > 1000 and abs(vertical_rate) <= 1.5:
        return "cruise"
    elif altitude < 300 and vertical_rate < -1.5:
        return "landing"
    else:
        return "unknown"

# Spark session
spark = SparkSession.builder.appName("VelocityGeoFenceDetection").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Kafka schema
schema = StructType([
    StructField("timestamp", LongType()),
    StructField("data", ArrayType(StringType()))
])

# UDFs
@udf(returnType=StructType([StructField("velocity", DoubleType()), StructField("alert", BooleanType())]))
def velocity_udf(given_vel, vertical_rate):
    return validate_velocity(given_vel, vertical_rate)

@udf(returnType=StructType([StructField("alert", BooleanType()), StructField("zone", StringType())]))
def geo_fence_udf(lat, lon, alt):
    return check_geo_fence(lat, lon, alt)

@udf(StringType())
def flight_phase_udf(altitude, vertical_rate, velocity_kmh):
    return detect_flight_phase(altitude, vertical_rate, velocity_kmh)

# Read raw aircraft Kafka stream
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "raw-aircraft-data") \
    .load()

parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("json"))

flat_df = parsed_df.select(
    col("json.timestamp").alias("timestamp"),
    col("json.data")[0].alias("icao24"),
    col("json.data")[1].alias("callsign"),
    col("json.data")[5].cast("double").alias("lon"),
    col("json.data")[6].cast("double").alias("lat"),
    col("json.data")[7].cast("double").alias("altitude"),
    col("json.data")[9].cast("double").alias("velocity"),
    col("json.data")[11].cast("double").alias("vertical_rate")
)

# Add velocity logic and km/h conversion
with_velocity = flat_df.withColumn("velocity_check", velocity_udf("velocity", "vertical_rate"))
with_velocity = with_velocity.withColumn("velocity", col("velocity_check.velocity"))
with_velocity = with_velocity.withColumn("velocity_alert", col("velocity_check.alert"))
with_velocity = with_velocity.withColumn("velocity_kmh", col("velocity") * 3.6)

# Add geo-fence alerts
with_geo = with_velocity.withColumn("geo_check", geo_fence_udf("lat", "lon", "altitude"))
with_geo = with_geo.withColumn("geo_fence_alert", col("geo_check.alert"))
with_geo = with_geo.withColumn("zone", col("geo_check.zone"))

# Add flight phase using km/h
final_df = with_geo.withColumn("flight_phase", flight_phase_udf("altitude", "vertical_rate", "velocity_kmh"))

# Add alert_type
final_df = final_df.withColumn(
    "alert_type",
    when(
        col("velocity_alert") & col("geo_fence_alert") &
        (col("flight_phase").isNull() | (col("flight_phase") == "") | (col("flight_phase") == "unknown")),
        "velocity and geo_fence and flight_phase_unknown"
    )
    .when(col("velocity_alert") & col("geo_fence_alert"), "velocity and geo_fence")
    .when(col("velocity_alert") & ((col("flight_phase").isNull()) | (col("flight_phase") == "") | (col("flight_phase") == "unknown")), "velocity and flight_phase_unknown")
    .when(col("geo_fence_alert") & ((col("flight_phase").isNull()) | (col("flight_phase") == "") | (col("flight_phase") == "unknown")), "geo_fence_violation and flight_phase_unknown")
    .when(col("velocity_alert"), "velocity")
    .when(col("geo_fence_alert"), "geo_fence_violation")
    .when(col("flight_phase").isNull() | (col("flight_phase") == "") | (col("flight_phase") == "unknown"), "flight_phase_unknown")
    .otherwise(None)
)

# Write to Kafka: processed data
processed_query = final_df.selectExpr(
    "to_json(named_struct(" +
    "'timestamp', timestamp, " +
    "'icao24', icao24, " +
    "'callsign', callsign, " +
    "'lat', lat, " +
    "'lon', lon, " +
    "'altitude', altitude, " +
    "'velocity', velocity, " +
    "'velocity_kmh', velocity_kmh, " +
    "'velocity_alert', velocity_alert, " +
    "'geo_fence_alert', geo_fence_alert, " +
    "'zone', zone, " +
    "'alert_type', alert_type, " +
    "'flight_phase', flight_phase" +
    ")) AS value"
).writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic", "processed-aircraft-data") \
    .option("checkpointLocation", "/tmp/spark-checkpoint-processed") \
    .start()

# Write alerts only
alerts_query = final_df.filter(col("velocity_alert") | col("geo_fence_alert")) \
    .selectExpr(
        "to_json(named_struct(" +
        "'timestamp', timestamp, " +
        "'icao24', icao24, " +
        "'callsign', callsign, " +
        "'lat', lat, " +
        "'lon', lon, " +
        "'altitude', altitude, " +
        "'velocity', velocity, " +
        "'velocity_kmh', velocity_kmh, " +
        "'velocity_alert', velocity_alert, " +
        "'geo_fence_alert', geo_fence_alert, " +
        "'zone', zone, " +
        "'alert_type', alert_type, " +
        "'flight_phase', flight_phase" +
        ")) AS value"
    ) \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic", "alerts") \
    .option("checkpointLocation", "/tmp/spark-checkpoint-alerts") \
    .start()

spark.streams.awaitAnyTermination()


