#!/usr/bin/env python3
"""
Spark Structured Streaming pipeline that reads from Kafka topic 'sensor-events',
cleans, detects anomalies, computes 5-minute rolling averages, and writes to
three data lake zones: raw, curated, consumption.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Define JSON schema matching the message format
schema = StructType([
    StructField("sensor", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("unit", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("source", StringType(), True),
    StructField("anomaly", BooleanType(), True),
])

def main():
    # Create Spark session
    spark = SparkSession.builder \
        .appName("SensorPipeline") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

    # Read stream from Kafka
    raw_stream = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", "kafka1:29092,kafka2:29092,kafka3:29092") \
        .option("subscribe", "sensor-events") \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()

    # Parse JSON and convert timestamp to event time
    parsed = raw_stream.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*") \
     .withColumn("event_time", to_timestamp(col("timestamp"))) \
     .withColumn("ingestion_time", current_timestamp()) \
     .withWatermark("event_time", "2 minutes")

    # Filter out invalid records (nulls or out-of-range values)
    valid_data = parsed.filter(
        (col("sensor").isNotNull()) &
        (col("value").isNotNull()) &
        (col("event_time").isNotNull()) &
        (
            (col("sensor") == "temperature") & (col("value").between(10.0, 60.0)) |
            (col("sensor") == "humidity") & (col("value").between(0.0, 100.0)) |
            (col("sensor") == "pressure") & (col("value").between(950.0, 1050.0))
        )
    )

    # Add anomaly flag based on business rule (overrides producer's flag)
    anomaly_condition = (
        ((col("sensor") == "temperature") & (col("value") > 35)) |
        ((col("sensor") == "humidity") & (col("value") > 90)) |
        ((col("sensor") == "pressure") & ((col("value") < 990) | (col("value") > 1030)))
    )
    enriched = valid_data.withColumn("is_anomaly", anomaly_condition)

    # ================== 1. Raw zone: JSON, partitioned by ingestion_time ==================
    # Use ingestion_time for partitioning
    raw_with_partitions = enriched \
        .withColumn("year", year(col("ingestion_time"))) \
        .withColumn("month", month(col("ingestion_time"))) \
        .withColumn("day", dayofmonth(col("ingestion_time"))) \
        .withColumn("hour", hour(col("ingestion_time")))

    # Columns to keep inside the JSON value (exclude partitioning columns)
    partition_cols = ["year", "month", "day", "hour"]
    value_columns = ["sensor", "value", "unit", "timestamp", "source", "anomaly", "is_anomaly"]

    raw_output_df = raw_with_partitions \
        .select(to_json(struct(*value_columns)).alias("value"), *partition_cols)

    raw_output = raw_output_df \
        .writeStream \
        .format("json") \
        .option("path", "/tmp/datalake/raw/source=kafka/topic=sensor-events") \
        .option("checkpointLocation", "/tmp/checkpoint/raw") \
        .partitionBy(*partition_cols) \
        .outputMode("append") \
        .start()

    # ================== 2. Curated zone: Parquet, partitioned by sensor_type/event_time ==================
    curated_zone = enriched \
        .withColumn("year", year(col("event_time"))) \
        .withColumn("month", month(col("event_time"))) \
        .withColumn("day", dayofmonth(col("event_time")))

    curated_output = curated_zone.writeStream \
        .format("parquet") \
        .option("compression", "snappy") \
        .option("path", "/tmp/datalake/curated/domain=iot") \
        .option("checkpointLocation", "/tmp/checkpoint/curated") \
        .partitionBy("sensor", "year", "month", "day") \
        .outputMode("append") \
        .start()

    # ================== 3. Consumption zone: 5-minute window aggregates ==================
    windowed_agg = enriched \
        .withWatermark("event_time", "2 minutes") \
        .groupBy(
            window(col("event_time"), "5 minutes"),
            col("sensor")
        ).agg(
            avg("value").alias("mean"),
            min("value").alias("min"),
            max("value").alias("max"),
            count("*").alias("observation_count"),
            sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count")
        ) \
        .withColumn("window_end", col("window").getField("end")) \
        .withColumn("year", year(col("window_end"))) \
        .withColumn("month", month(col("window_end"))) \
        .withColumn("day", dayofmonth(col("window_end"))) \
        .drop("window")

    consumption_output = windowed_agg.writeStream \
        .format("parquet") \
        .option("compression", "snappy") \
        .option("path", "/tmp/datalake/consumption/use_case=sensor_averages") \
        .option("checkpointLocation", "/tmp/checkpoint/consumption") \
        .partitionBy("sensor", "year", "month") \
        .outputMode("append") \
        .trigger(processingTime="1 minute") \
        .start()

    # Wait for all streams
    raw_output.awaitTermination()
    curated_output.awaitTermination()
    consumption_output.awaitTermination()

if __name__ == "__main__":
    main()