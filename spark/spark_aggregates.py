from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import os

TOPIC = os.getenv("TOPIC_TRANSFORMED", "weather_transformed")
BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")

spark = SparkSession.builder.appName("weather-aggregates").getOrCreate()

schema = StructType([
    StructField("event_time", TimestampType()),
    StructField("temperature", DoubleType()),
    StructField("windspeed", DoubleType()),
    StructField("weather_code", DoubleType()),
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("wind_alert_level", StringType()),
    StructField("heat_alert_level", StringType()),
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

val = F.from_json(F.col("value").cast("string"), schema).alias("v")
S = raw.select(val)

agg = (
    S.select(
        F.window(F.col("v.event_time"), "5 minutes", "1 minute").alias("win"),
        F.col("v.city").alias("city"),
        F.col("v.country").alias("country"),
        F.col("v.temperature").alias("temperature"),
        F.col("v.wind_alert_level").alias("wind"),
        F.col("v.heat_alert_level").alias("heat"),
    )
    .groupBy("win", "city", "country")
    .agg(
        F.avg("temperature").alias("temp_avg"),
        F.min("temperature").alias("temp_min"),
        F.max("temperature").alias("temp_max"),
        F.sum(F.when(F.col("wind") == "level_1", 1).otherwise(0)).alias("wind_lvl1"),
        F.sum(F.when(F.col("wind") == "level_2", 1).otherwise(0)).alias("wind_lvl2"),
        F.sum(F.when(F.col("heat") == "level_1", 1).otherwise(0)).alias("heat_lvl1"),
        F.sum(F.when(F.col("heat") == "level_2", 1).otherwise(0)).alias("heat_lvl2"),
        F.count("*").alias("total_events"),
    )
)

query_console = (
    agg.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", False)
    .start()
)

query_hdfs = (
    agg.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", "/hdfs-data/aggregates")
    .option("checkpointLocation", "/tmp/chk-aggregates")
    .start()
)

query_console.awaitTermination()
query_hdfs.awaitTermination()
