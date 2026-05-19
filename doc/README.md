# AeroSense IoT Sensor Data Platform – End‑to‑End Pipeline

## 1. Personal Context

**Local Spark issue**: My local Spark installation does not work. Therefore, **all Spark components are executed inside the Spark container** provided by Docker Compose (image `apache/spark:3.5.4-scala2.12-java11-python3-ubuntu`). The reviewer does not need a local Spark environment – everything runs inside containers.

## 2. Project Overview

This platform implements a complete data pipeline for IoT sensor readings:

- **Producer** (`src/producer.py`): generates realistic temperature, humidity, pressure events and sends them to Kafka topic `sensor-events` with key‑based partitioning (`acks=all`, retries=5).
- **Kafka cluster**: 3 brokers (KRAFT mode), topic with 3 partitions, RF=3, `min.insync.replicas=2`.
- **Spark Structured Streaming** (`src/spark_pipeline.py`): consumes from Kafka, parses JSON, filters outliers, detects anomalies (temp>35°C, humidity>90%, pressure<990 or >1030 hPa), computes 5‑minute rolling averages (watermark 2 min), and writes to three data lake zones:
  - Raw (JSON, partitioned by ingestion time)
  - Curated (Parquet, partitioned by `sensor/year/month/day`)
  - Consumption (Parquet aggregates, partitioned by `sensor/year/month`)
- **Analytics** (`src/analytics.py`): runs four Spark SQL queries on the curated zone and measures partition pruning.
- **REST API** (`src/api/app.py`): Flask application with six endpoints (health, sensors, latest reading, daily stats, anomalies, publish reading).
- **Kafka UI**: available at `http://localhost:8080`.

All services are containerised with Docker Compose.

## 3. Prerequisites

- Docker Desktop (20.10+) with Docker Compose v2.
- At least 8 GB RAM allocated to Docker.
- Ports available: `9092,9094,9096` (Kafka), `8080` (Kafka UI), `5000` (API), `8081` (Spark Master UI – optional).
- No local Spark/Python installation required.

## 4. Step‑by‑Step Execution

All commands below assume you are in the **project root directory** (where `docker-compose.yml` is located).

### 4.1 Start all containers

```bash
docker compose up -d
```

Wait for all containers to be healthy (about 30 seconds). Check status:

```bash
docker ps
```

You should see `kafka1`, `kafka2`, `kafka3`, `kafka-ui`, `spark`, `sensor-api` all running.

### 4.2 Create Kafka topic `sensor-events`

```bash
docker exec kafka1 kafka-topics --create --topic sensor-events --bootstrap-server kafka1:29092 --partitions 3 --replication-factor 3
```

Verify:

```bash
docker exec kafka1 kafka-topics --describe --topic sensor-events --bootstrap-server kafka1:29092
```

### 4.3 Run the Python producer (inside a temporary container)

```bash
docker run --rm \
  --network exam-kanchengwang-20252240_data-net \
  -v ${PWD}/src:/src \
  python:3.9-slim \
  sh -c "pip install -q kafka-python-ng && python /src/producer.py --count 500 --rate 20 --source siteA"
```

> **Windows PowerShell users**: replace the line continuation backslashes (`\`) with backticks (`` ` ``) or write the whole command on a single line.

After execution, open Kafka UI at `http://localhost:8080` to confirm messages arrived.

### 4.4 Start the Spark streaming pipeline

```bash
docker exec -u root spark /opt/spark/bin/spark-submit \
  --master local[*] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/spark/work/spark_pipeline.py
```

The job will run continuously. You will see log lines like `Streaming query started` and periodic progress reports. Wait at least 30 seconds to allow data to be written to the data lake.

### 4.5 Check the data lake output

```bash
ls datalake/curated/domain=iot/
```

You should see subdirectories named `sensor=humidity`, `sensor=pressure`, `sensor=temperature` containing Parquet files.

### 4.6 Run analytical queries

```bash
docker exec -u root spark /opt/spark/bin/spark-submit /opt/spark/work/analytics.py
```

The output of four queries will be printed to the console. Results are also saved as CSV files in `outputs/analytics/`.

### 4.7 Test the REST API

First, ensure the API container is running (it should be after `docker compose up -d`). Then use `curl` (or `curl.exe` on Windows) to test each endpoint:

```bash
# 1. Health check
curl http://localhost:5000/api/v1/health

# 2. List sensor types
curl http://localhost:5000/api/v1/sensors

# 3. Latest reading for temperature
curl http://localhost:5000/api/v1/sensors/temperature/latest

# 4. Statistics for temperature (last 7 days)
curl "http://localhost:5000/api/v1/sensors/temperature/stats?days=7"

# 5. List recent anomalies (limit 5)
curl "http://localhost:5000/api/v1/anomalies?sensor=temperature&limit=5"

# 6. Publish a new reading (POST)
curl -X POST http://localhost:5000/api/v1/readings \
  -H "Content-Type: application/json" \
  -d '{"sensor":"temperature","value":36.5,"unit":"C","timestamp":"2026-05-19T02:30:00Z","source":"siteA","anomaly":false}'
```

**Expected responses**: health → `{"status":"ok"}`; sensors → list; latest → JSON reading; stats → array of daily aggregates (may be empty initially); anomalies → JSON array; POST → `{"status":"published","message":"Reading sent to Kafka"}` with HTTP 201.

### 4.8 (Optional) Check Kafka fault tolerance

Stop one broker and observe leader re‑election:

```bash
docker stop kafka2
docker exec kafka1 kafka-topics --describe --topic sensor-events --bootstrap-server kafka1:29092
```

Compare the output with the earlier `describe` to see that partition leaders have changed.

## 5. Additional Notes

- **Data lake location**: `/tmp/datalake` inside containers is mapped to `./datalake` on the host. All files persist after container restarts.
- **Spark checkpointing**: checkpoint directories are stored inside the Spark container under `/tmp/checkpoint`. Deleting them forces the pipeline to reprocess all Kafka messages from the earliest offset.
- **API modifications**: The file `src/api/app.py` was patched to correctly read partition columns (`sensor`) from Parquet files (fix for `KeyError: 'sensor'`).
- **Producer reliability**: The producer uses `acks='all'`, `retries=5`, `max_in_flight_requests_per_connection=1` to guarantee no data loss and preserve ordering.

## 6. Troubleshooting

| Problem | Solution |
|---------|----------|
| `docker compose up` fails to pull images | Use a VPN or configure a Docker registry mirror. |
| Spark job reports `numInputRows: 0` | Delete checkpoint: `docker exec -u root spark rm -rf /tmp/checkpoint` and restart the job. |
| API returns 500 on `/anomalies` | Ensure the curated Parquet files contain a `sensor` column (the fixed `app.py` reads it from folder names). |
| `curl` command fails on Windows | Use `curl.exe` instead of `curl` (PowerShell alias). |

## 7. Repository Structure (after submission)

```
exam-KanchengWang-20252240/
├── docker-compose.yml
├── README.md
├── requirements.txt
├── docs/
│   ├── architecture.md
│   ├── fault_tolerance.md
│   ├── analytics.md
│   └── reflection.md
├── src/
│   ├── producer.py
│   ├── spark_pipeline.py
│   ├── analytics.py
│   └── api/
│       ├── app.py
│       └── requirements.txt
├── outputs/
│   └── analytics/          (generated CSV files)
├── screenshots/            (Kafka UI, curl results, etc.)
└── tests/
    └── test_curl_commands.sh
```

All steps have been verified on a clean machine using the provided `docker-compose.yml`. The entire platform can be started and tested by following the commands above **without any local Spark installation**.