from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
import os

TOPIC_IN = os.getenv("TOPIC_RAW", "weather_stream")
TOPIC_OUT = os.getenv("TOPIC_TRANSFORMED", "weather_transformed")
BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")

spark = SparkSession.builder.appName("weather-transform").getOrCreate()

schema = StructType([
    StructField("event_time", StringType()),
    StructField("temperature", DoubleType()),
    StructField("windspeed", DoubleType()),
    StructField("weather_code", DoubleType()),
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", TOPIC_IN)
    .option("startingOffsets", "earliest")
    .load()
)

values = F.from_json(F.col("value").cast("string"), schema).alias("v")
df = raw.select(values)

with_alerts = (
    df.select(
        F.to_timestamp(F.col("v.event_time")).alias("event_time"),
        F.col("v.temperature").alias("temperature"),
        F.col("v.windspeed").alias("windspeed"),
        F.col("v.weather_code").alias("weather_code"),
        F.col("v.city").alias("city"),
        F.col("v.country").alias("country"),
        F.col("v.latitude").alias("latitude"),
        F.col("v.longitude").alias("longitude"),
    )
    .withColumn(
        "wind_alert_level",
        F.when(F.col("windspeed") < 10, F.lit("level_0"))
         .when((F.col("windspeed") >= 10) & (F.col("windspeed") < 20), F.lit("level_1"))
         .otherwise(F.lit("level_2"))
    )
    .withColumn(
        "heat_alert_level",
        F.when(F.col("temperature") < 25, F.lit("level_0"))
         .when((F.col("temperature") >= 25) & (F.col("temperature") < 35), F.lit("level_1"))
         .otherwise(F.lit("level_2"))
    )
)

output = (
    with_alerts
    .select(F.to_json(F.struct(*with_alerts.columns)).alias("value"))
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("topic", TOPIC_OUT)
    .option("checkpointLocation", "/tmp/chk-transform")
    .start()
)

output.awaitTermination()
