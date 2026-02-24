"""
Spark Structured Streaming — Kafka Consumer
============================================
click-events topic'inden gerçek zamanlı veri okur, JSON parse eder ve basit analizler yapar.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, sum as _sum,
    avg, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, TimestampType
)

# 1. Spark Session
spark = (
    SparkSession.builder
    .appName("ClickEventsConsumer")
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. JSON Şeması (log_generator.py ile aynı)
schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("user_id",   IntegerType(), True),
    StructField("product",   StringType(), True),
    StructField("action",    StringType(), True),
    StructField("price",     DoubleType(), True),
])

# 3. Kafka'dan Okuma
raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "click-events")
    .option("startingOffsets", "latest")
    .load()
)

# 4. JSON Parse
# Kafka'dan gelen "value" sütunu binary olur, String'e çevirip parse ediyoruz.
events_df = (
    raw_df
    .selectExpr("CAST(value AS STRING) as json_str")
    .select(from_json(col("json_str"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_time", col("timestamp").cast(TimestampType()))
)

# 5. Konsol Çıktısı — Ham Veriler
# Gelen her event'i olduğu gibi konsola yazdırır.
raw_query = (
    events_df
    .writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", False)
    .option("numRows", 50)
    .queryName("raw_events")
    .start()
)

# 6. Ürün Bazlı Analiz (30 saniyelik window)
# Her 30 saniyede bir: ürün başına event sayısı, toplam ve ortalama fiyat.
product_stats = (
    events_df
    .withWatermark("event_time", "1 minute")
    .groupBy(
        window(col("event_time"), "30 seconds"),
        col("product")
    )
    .agg(
        count("*").alias("event_count"),
        _sum("price").alias("total_revenue"),
        avg("price").alias("avg_price"),
    )
)

product_query = (
    product_stats
    .writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", False)
    .option("numRows", 50)
    .queryName("product_stats")
    .start()
)

# 7. Aksiyon Bazlı Analiz (30 saniyelik window)
# view / click / add_to_cart / purchase dağılımı.
action_stats = (
    events_df
    .withWatermark("event_time", "1 minute")
    .groupBy(
        window(col("event_time"), "30 seconds"),
        col("action")
    )
    .agg(
        count("*").alias("action_count"),
        _sum("price").alias("total_value"),
    )
)

action_query = (
    action_stats
    .writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", False)
    .option("numRows", 50)
    .queryName("action_stats")
    .start()
)

print("=" * 60)
print("  Spark Streaming başladı — click-events topic dinleniyor")
print("  Durdurmak için CTRL+C")
print("=" * 60)

spark.streams.awaitAnyTermination()
