# Reflection Questions (Bonus)

## 1. Pipeline crash after raw zone but before curated zone – impact and checkpoint strategy

**Impact**: Raw zone already contains the JSON files (ingested), so no data loss from Kafka. However, curated zone misses the processed events for that batch, meaning the Parquet files are incomplete for those records. If the job restarts without proper checkpointing, it will re‑read the same Kafka messages (depending on offset management) and re‑write raw (duplicates) but will not fill the curated gap unless the offset is rolled back.

**Prevention**: Use Spark’s write‑ahead logs (WAL) and checkpointing for each sink. Checkpointing stores the progress offsets and state after each micro‑batch. With separate checkpoint directories for raw and curated, if the curated sink fails, Spark can restart from the last committed offset for that sink only. In practice, Structured Streaming commits offsets after all sinks have completed. A better design would use a two‑phase commit or idempotent writes.

## 2. Bottlenecks when scaling to 50,000 messages/sec

First bottlenecks would be:
- **Kafka network bandwidth** (single broker might saturate 1 Gbps).
- **Spark CPU** (parsing JSON, window aggregation, three sinks).
- **Local disk I/O** for checkpointing and Parquet writes.

**Fixes**:
- Increase Kafka partitions to 6–9, spread load.
- Use more Spark executors/cores (in cluster mode).
- Tune Spark: increase `spark.sql.shuffle.partitions`, enable `spark.sql.adaptive.enabled`, use `kryo` serializer.
- Move data lake to SSDs or a distributed filesystem (HDFS, S3).

## 3. Kafka vs Parquet data lake as source of truth

| Aspect | Kafka | Parquet Data Lake |
|--------|-------|-------------------|
| **Advantages** | Low latency, replayable, exactly‑once semantics (with idempotent producer) | Cheap storage, columnar format for analytics, schema evolution, partition pruning |
| **Drawbacks** | Expensive long‑term retention, limited query capabilities | High latency, no built‑in pub/sub |

**When to prefer Kafka**: Real‑time dashboards, event‑driven microservices, short‑term windowing (minutes to hours).  
**When to prefer Parquet**: Historical analysis, machine learning, ad‑hoc SQL queries, cost‑sensitive long‑term storage.

## 4. Sensor breaks and emits aberrant values for 2 hours – detection and isolation

**Detection**: Our pipeline already filters values outside physical plausibility ranges (10‑60°C, 0‑100%, 950‑1050 hPa). Values outside these ranges are dropped. Additionally, the anomaly flag marks values >35°C, >90% humidity, or pressure outside [990,1030] hPa.

**Isolation without deletion**: Aberrant values that pass the plausibility filter (e.g., 45°C) remain in the data lake. To isolate them, we can:
- Add an `is_sensor_faulty` column via a separate job that flags consecutive anomalies from the same source.
- Store them in a separate “quarantine” zone (e.g., `/tmp/datalake/quarantine/`).
- Or simply add a `quality` column with values `good`, `suspect`, `rejected`.

## 5. Adding new sensor type `co2` – required modifications

**Files to modify**:
1. `producer.py` – add `"co2"` to `SENSOR_RANGES` with realistic range (e.g., 350‑450 ppm) and unit.
2. `spark_pipeline.py` – extend `valid_data` filter and `anomaly_condition` (e.g., co2 > 500 ppm as anomaly). Also add to the JSON schema’s `sensor` enum check.
3. `app.py` – add `"co2"` to the `SENSOR_TYPES` list.
4. `analytics.py` – no change needed because queries aggregate by sensor dynamically.
5. `docker-compose.yml` – unchanged.
6. Documentation – update instructions and architecture diagram.

**Optional**: Update data lake partitioning – curated zone already uses `sensor` as partition column, so new sensor will automatically create new subdirectories.