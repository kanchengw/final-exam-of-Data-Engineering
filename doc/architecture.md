# Architecture Overview

## Objectives
Build an end-to-end data engineering platform for IoT sensor data that ingests events from Kafka, processes them with Spark Structured Streaming, stores them in a three‑zone data lake, and exposes results via a REST API.

## Technologies
- **Kafka** (Confluent 7.5.0, KRAFT mode, 3 brokers)
- **Spark** (Apache Spark 3.5.4, standalone container)
- **Data Lake** (local file system, Parquet + JSON, Hive partitioning)
- **REST API** (Flask 3.0, Python 3.9)
- **Orchestration** (Docker Compose)

## High‑Level Architecture Diagram
[Sensors] → (JSON) → [Kafka: sensor-events]
↓ (subscribe)
[Spark Structured Streaming]
├─→ Raw zone (JSON, by ingestion time)
├─→ Curated zone (Parquet, by sensor/event time)
└─→ Consumption zone (5‑min aggregates, by sensor)
↓
[Data Lake: /tmp/datalake]
↓
[Flask REST API] → (JSON) → Consumers

## Project Structure

```
exam-KanchengWang-20252240/
│
├── docker-compose.yml              # Docker Compose orchestration
│
├── doc/
│   └── architecture.md             # Architecture documentation
│
├── src/
│   ├── producer.py                 # Sensor data producer
│   │   └── [Sensors] → Kafka
│   │
│   ├── spark_pipeline.py           # Spark Structured Streaming job
│   │   └── Kafka → Data Lake
│   │
│   ├── analytics.py                # Analytics and aggregation logic
│   │   └── Data processing utilities
│   │
│   └── api/
│       ├── app.py                  # Flask REST API
│       │   └── Data Lake → JSON → [Consumers]
│       │
│       └── requirements.txt        # Python dependencies
│
├── datalake/                       # Data Lake (/tmp/datalake)
│   │
│   ├── raw/                       # Raw Zone
│   │   └── ingestion_time=YYYY-MM-DD/
│   │       └── *.json             # Raw sensor events
│   │
│   ├── curated/                   # Curated Zone
│   │   └── domain=iot/
│   │       └── sensor=<type>/
│   │           └── year=YYYY/
│   │               └── month=MM/
│   │                   └── day=DD/
│   │                       └── *.parquet
│   │
│   └── consumption/               # Consumption Zone
│       └── use_case=sensor_averages/
│           └── *_aggregation/
│               └── *.parquet
│
└── tmp/                           # Temporary data
```

## Component Mapping

| Component | Source Code | Purpose |
|-----------|-------------|---------|
| **Sensors** | `src/producer.py` | Generate IoT sensor events (JSON) |
| **Kafka** | `docker-compose.yml` (kafka1/2/3) | Message queue (topic: `sensor-events`) |
| **Spark Streaming** | `src/spark_pipeline.py` | Process sensor events in real-time |
| **Raw Zone** | `datalake/raw/` | Store raw JSON by ingestion time |
| **Curated Zone** | `datalake/curated/` | Store Parquet by sensor/event time |
| **Consumption Zone** | `datalake/consumption/` | Store 5-min aggregates |
| **REST API** | `src/api/app.py` | Expose aggregated data to consumers |