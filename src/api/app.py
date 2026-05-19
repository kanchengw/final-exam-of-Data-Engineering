#!/usr/bin/env python3
"""
Flask REST API exposing sensor data and statistics from the data lake and Kafka.
Endpoints:
- GET /api/v1/health
- GET /api/v1/sensors
- GET /api/v1/sensors/<type>/latest
- GET /api/v1/sensors/<type>/stats?days=N
- GET /api/v1/anomalies?sensor=<type>&limit=N
- POST /api/v1/readings
"""

from flask import Flask, request, jsonify
import pandas as pd
import os
import json
from datetime import datetime, timedelta
from kafka import KafkaProducer

app = Flask(__name__)

# Configuration
DATALAKE_PATH = "/tmp/datalake"
SENSOR_TYPES = ["temperature", "humidity", "pressure"]

# Kafka producer for POST /readings
producer = KafkaProducer(
    bootstrap_servers=["kafka1:29092", "kafka2:29092", "kafka3:29092"],
    acks="all",
    retries=3,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# ------------------- Helper functions -------------------
def load_curated_data(sensor_type=None, days=None):
    """Load curated Parquet files for a sensor type, optionally filtered by last N days."""
    base_path = os.path.join(DATALAKE_PATH, "curated/domain=iot")
    if not os.path.exists(base_path):
        return None
    import glob, re
    # 如果指定了 sensor_type，只读取该传感器的分区
    if sensor_type:
        pattern = f"{base_path}/sensor={sensor_type}/**/*.parquet"
    else:
        pattern = f"{base_path}/**/*.parquet"
    all_files = glob.glob(pattern, recursive=True)
    if not all_files:
        return None
    dfs = []
    for f in all_files:
        # 从路径中提取 sensor 值（例如 .../sensor=temperature/...）
        match = re.search(r'/sensor=([^/]+)/', f)
        sensor_val = match.group(1) if match else None
        df = pd.read_parquet(f)
        if sensor_val:
            df['sensor'] = sensor_val
        dfs.append(df)
    if not dfs:
        return None
    df = pd.concat(dfs, ignore_index=True)
    if 'event_time' in df.columns:
        df['event_time'] = pd.to_datetime(df['event_time'])
        if days:
            cutoff = datetime.utcnow() - timedelta(days=days)
            df = df[df['event_time'] >= cutoff]
    return df

def load_consumption_data(sensor_type=None, days=None):
    """Load aggregated consumption data for a sensor type."""
    base_path = os.path.join(DATALAKE_PATH, "consumption/use_case=sensor_averages")
    if not os.path.exists(base_path):
        return None
    import glob, re
    if sensor_type:
        pattern = f"{base_path}/sensor={sensor_type}/**/*.parquet"
    else:
        pattern = f"{base_path}/**/*.parquet"
    all_files = glob.glob(pattern, recursive=True)
    if not all_files:
        return None
    dfs = []
    for f in all_files:
        match = re.search(r'/sensor=([^/]+)/', f)
        sensor_val = match.group(1) if match else None
        df = pd.read_parquet(f)
        if sensor_val:
            df['sensor'] = sensor_val
        dfs.append(df)
    if not dfs:
        return None
    df = pd.concat(dfs, ignore_index=True)
    if 'window_end' in df.columns:
        df['window_end'] = pd.to_datetime(df['window_end'])
        if days:
            cutoff = datetime.utcnow() - timedelta(days=days)
            df = df[df['window_end'] >= cutoff]
    return df
# ------------------- Endpoints -------------------
@app.route("/api/v1/health", methods=["GET"])
def health():
    return jsonify({"status": "ok"}), 200

@app.route("/api/v1/sensors", methods=["GET"])
def list_sensors():
    return jsonify({"sensors": SENSOR_TYPES}), 200

@app.route("/api/v1/sensors/<sensor_type>/latest", methods=["GET"])
def latest_reading(sensor_type):
    if sensor_type not in SENSOR_TYPES:
        return jsonify({"error": "Invalid sensor type"}), 404
    # Read latest from curated zone (most recent event_time)
    df = load_curated_data(sensor_type, days=1)
    if df is None or df.empty:
        return jsonify({"error": "No data found"}), 404
    latest = df.sort_values("event_time", ascending=False).iloc[0]
    return jsonify(latest.to_dict()), 200

@app.route("/api/v1/sensors/<sensor_type>/stats", methods=["GET"])
def stats(sensor_type):
    if sensor_type not in SENSOR_TYPES:
        return jsonify({"error": "Invalid sensor type"}), 404
    days = request.args.get("days", default=7, type=int)
    if days < 1 or days > 90:
        return jsonify({"error": "days must be between 1 and 90"}), 400
    df = load_consumption_data(sensor_type, days=days)
    if df is None or df.empty:
        return jsonify({"error": "No aggregated data for given period"}), 404
    # Compute daily stats from windowed aggregates
    df["date"] = df["window_end"].dt.date
    daily = df.groupby("date").agg({
        "mean": "mean",
        "min": "min",
        "max": "max",
        "observation_count": "sum",
        "anomaly_count": "sum"
    }).reset_index()
    result = daily.to_dict(orient="records")
    return jsonify(result), 200

@app.route("/api/v1/anomalies", methods=["GET"])
def anomalies():
    sensor_type = request.args.get("sensor")
    limit = request.args.get("limit", default=50, type=int)
    if sensor_type and sensor_type not in SENSOR_TYPES:
        return jsonify({"error": "Invalid sensor type"}), 400
    if limit < 1 or limit > 1000:
        limit = 50
    # Load curated data and filter anomalies
    df = load_curated_data(sensor_type) if sensor_type else load_curated_data("temperature")
    if df is None or df.empty:
        return jsonify([]), 200
    anomalies_df = df[df["is_anomaly"] == True].sort_values("event_time", ascending=False).head(limit)
    # Select relevant columns
    cols = ["sensor", "value", "unit", "event_time", "source", "is_anomaly"]
    result = anomalies_df[cols].to_dict(orient="records")
    return jsonify(result), 200

@app.route("/api/v1/readings", methods=["POST"])
def publish_reading():
    data = request.get_json()
    if not data:
        return jsonify({"error": "Request body must be JSON"}), 400
    # Validate required fields
    required = ["sensor", "value", "unit", "timestamp", "source", "anomaly"]
    for field in required:
        if field not in data:
            return jsonify({"error": f"Missing field: {field}"}), 422
    if data["sensor"] not in SENSOR_TYPES:
        return jsonify({"error": "Invalid sensor type"}), 422
    if not isinstance(data["value"], (int, float)):
        return jsonify({"error": "value must be numeric"}), 422
    # Optional range validation for semantic correctness
    if data["sensor"] == "temperature" and not (15 <= data["value"] <= 45):
        # Accept outside but warn? We'll just pass, but can reject with 422
        pass
    # Send to Kafka
    try:
        future = producer.send("sensor-events", key=data["sensor"], value=data)
        future.get(timeout=5)
        return jsonify({"status": "published", "message": "Reading sent to Kafka"}), 201
    except Exception as e:
        app.logger.error(f"Kafka send error: {e}")
        return jsonify({"error": "Failed to publish to Kafka"}), 500

# Error handlers
@app.errorhandler(404)
def not_found(e):
    return jsonify({"error": "Endpoint not found"}), 404

@app.errorhandler(405)
def method_not_allowed(e):
    return jsonify({"error": "Method not allowed"}), 405

@app.errorhandler(500)
def internal_error(e):
    return jsonify({"error": "Internal server error"}), 500

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)