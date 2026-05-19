#!/usr/bin/env python3
"""
Analytical queries on the data lake using Spark SQL.
- Top 5 hours with highest number of anomalies (all sensors)
- Global statistics per sensor type (mean, min, max, stddev, anomaly rate %)
- Daily evolution for temperature sensor
- Partition pruning demonstration with speedup factor
Results printed to console and saved as CSV.
"""

from pyspark.sql import SparkSession
import time
import os

# Constants
DATALAKE_PATH = "/tmp/datalake"
OUTPUT_DIR = "outputs/analytics"

def main():
    # Create Spark session
    spark = SparkSession.builder \
        .appName("DataLakeAnalytics") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

    # Ensure output directory exists (on host, but Spark writes will be in container)
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # ============================================================
    # 1. Load data from curated zone (includes all sensor events)
    # ============================================================
    curated_path = f"{DATALAKE_PATH}/curated/domain=iot"
    print(f"Loading curated data from {curated_path}...")
    df_curated = spark.read.parquet(curated_path)
    df_curated.createOrReplaceTempView("sensor_events")

    # ============================================================
    # Query 1: Top 5 hours with highest number of anomalies (all sensors combined)
    # ============================================================
    print("\n" + "="*60)
    print("QUERY 1: Top 5 hours with highest anomaly count")
    print("="*60)
    query1 = """
        SELECT 
            year(event_time) AS year,
            month(event_time) AS month,
            day(event_time) AS day,
            hour(event_time) AS hour,
            COUNT(*) AS anomaly_count
        FROM sensor_events
        WHERE is_anomaly = true
        GROUP BY year(event_time), month(event_time), day(event_time), hour(event_time)
        ORDER BY anomaly_count DESC
        LIMIT 5
    """
    df_q1 = spark.sql(query1)
    df_q1.show(truncate=False)
    df_q1.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{OUTPUT_DIR}/top5_anomaly_hours")

    # ============================================================
    # Query 2: For each sensor type: global stats + anomaly rate %
    # ============================================================
    print("\n" + "="*60)
    print("QUERY 2: Global statistics per sensor type")
    print("="*60)
    query2 = """
        SELECT 
            sensor,
            AVG(value) AS mean,
            MIN(value) AS min,
            MAX(value) AS max,
            STDDEV(value) AS stddev,
            SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS anomaly_rate_percent
        FROM sensor_events
        GROUP BY sensor
        ORDER BY sensor
    """
    df_q2 = spark.sql(query2)
    df_q2.show(truncate=False)
    df_q2.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{OUTPUT_DIR}/global_stats_per_sensor")

    # ============================================================
    # Query 3: Daily evolution of mean and anomaly count for temperature sensor
    # ============================================================
    print("\n" + "="*60)
    print("QUERY 3: Daily evolution for temperature sensor")
    print("="*60)
    query3 = """
        SELECT 
            year(event_time) AS year,
            month(event_time) AS month,
            day(event_time) AS day,
            AVG(value) AS daily_mean_temp,
            SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) AS daily_anomaly_count
        FROM sensor_events
        WHERE sensor = 'temperature'
        GROUP BY year(event_time), month(event_time), day(event_time)
        ORDER BY year, month, day
    """
    df_q3 = spark.sql(query3)
    df_q3.show(truncate=False)
    df_q3.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{OUTPUT_DIR}/temperature_daily_evolution")

    # ============================================================
    # Query 4: Partition pruning demonstration
    # Count total rows with and without partition filters
    # ============================================================
    print("\n" + "="*60)
    print("QUERY 4: Partition pruning demonstration")
    print("="*60)

    # Query without partition filter (full scan)
    start_no_filter = time.time()
    count_no_filter = spark.sql("SELECT COUNT(*) FROM sensor_events").collect()[0][0]
    duration_no_filter = time.time() - start_no_filter

    # Query with partition filter (using the partition columns that exist: year, month, day)
    # Dynamically determine available partitions to avoid empty results
    partitions_df = spark.sql("SELECT DISTINCT year, month, day FROM sensor_events LIMIT 1")
    if partitions_df.count() > 0:
        row = partitions_df.first()
        sample_year, sample_month, sample_day = row["year"], row["month"], row["day"]
    else:
        sample_year, sample_month, sample_day = 2026, 5, 19  # fallback

    start_with_filter = time.time()
    count_with_filter = spark.sql(f"""
        SELECT COUNT(*) FROM sensor_events 
        WHERE year = {sample_year} AND month = {sample_month} AND day = {sample_day}
    """).collect()[0][0]
    duration_with_filter = time.time() - start_with_filter

    speedup = duration_no_filter / duration_with_filter if duration_with_filter > 0 else float('inf')

    print(f"Query without partition filter: {count_no_filter} rows, time = {duration_no_filter:.3f} sec")
    print(f"Query with partition filter (year={sample_year}, month={sample_month}, day={sample_day}): {count_with_filter} rows, time = {duration_with_filter:.3f} sec")
    print(f"Speedup factor: {speedup:.2f}x")

    # Save partition pruning results
    with open(f"{OUTPUT_DIR}/partition_pruning_results.txt", "w") as f:
        f.write(f"Without partition filter: {duration_no_filter:.3f} seconds, {count_no_filter} rows\n")
        f.write(f"With partition filter: {duration_with_filter:.3f} seconds, {count_with_filter} rows\n")
        f.write(f"Speedup factor: {speedup:.2f}x\n")
        f.write(f"Used partition: year={sample_year}, month={sample_month}, day={sample_day}\n")

    # ============================================================
    # Load consumption zone aggregates (optional display)
    # ============================================================
    consumption_path = f"{DATALAKE_PATH}/consumption/use_case=sensor_averages"
    # Check existence in container; we'll just try to read and handle error gracefully
    try:
        df_cons = spark.read.parquet(consumption_path)
        print("\n" + "="*60)
        print("Sample from consumption zone (5-minute aggregates)")
        print("="*60)
        df_cons.show(10, truncate=False)
    except Exception as e:
        print(f"\nConsumption zone not found or empty: {e}")

    spark.stop()
    print("\nAll queries completed. Results saved in 'outputs/analytics/' directory.")

if __name__ == "__main__":
    main()