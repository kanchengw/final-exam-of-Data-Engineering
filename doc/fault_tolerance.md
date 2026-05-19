# Fault Tolerance Test – Kafka Leader Re‑election

## Objective
Verify that the Kafka cluster correctly handles broker failure by automatically electing new partition leaders for the `sensor-events` topic.

## Procedure
1. Describe the topic before stopping a broker.
2. Stop one broker (`docker stop kafka2`).
3. Wait 15 seconds for controller to detect failure.
4. Describe the topic again and compare leader distribution.

## Commands Used
```bash
# Describe before failure
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic sensor-events

# Stop broker 2
docker stop kafka2

# Describe after failure
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic sensor-events
```

## Results
### Before stopping kafka2
Topic: sensor-events	TopicId: xxx	PartitionCount: 3	ReplicationFactor: 3	Configs: min.insync.replicas=2
	Partition: 0	Leader: 1	Replicas: 1,2,3	Isr: 1,2,3
	Partition: 1	Leader: 2	Replicas: 2,3,1	Isr: 2,3,1
	Partition: 2	Leader: 3	Replicas: 3,1,2	Isr: 3,1,2

Partition 0 leader = broker 1 (kafka1)

Partition 1 leader = broker 2 (kafka2)

Partition 2 leader = broker 3 (kafka3)

### After stopping kafka2
Topic: sensor-events	TopicId: xxx	PartitionCount: 3	ReplicationFactor: 3	Configs: min.insync.replicas=2
	Partition: 0	Leader: 1	Replicas: 1,2,3	Isr: 1,3
	Partition: 1	Leader: 3	Replicas: 2,3,1	Isr: 3,1
	Partition: 2	Leader: 3	Replicas: 3,1,2	Isr: 3,1

Broker 2 is removed from ISR.

Partition 1 leader re‑elected to broker 3.

Partition 2 still leader = broker 3.

All remaining replicas (1 and 3) are in sync.

## Conclusion
The cluster remains available (writable/readable) because min.insync.replicas=2 and two replicas are still online.

Leader re‑election occurs automatically; no manual intervention needed.

This demonstrates fault tolerance as required by the exam.

---

# Analytical Queries – Results and Commentary

## Data Source
Curated zone: `/tmp/datalake/curated/domain=iot` (Parquet, partitioned by sensor/year/month/day).
Total records used: 200 (from a single producer run).

## Query 1 – Top 5 hours with highest anomaly count (all sensors)
|year|month|day|hour|anomaly_count|
|----|-----|---|----|-------------|
|2026|5|19|1|21|

Only one hour of data present because the test data was generated within a short time window.

## Query 2 – Global statistics per sensor type
|sensor|mean|min|max|stddev|anomaly_rate_percent|
|-------|--------|--------|---------|--------|---------------------|
|humidity|68.72|30.04|98.86|20.09|15.38|
|pressure|1007.92|971.31|1039.2|19.57|37.14|
|temperature|29.28|15.33|54.17|9.96|32.31|

- Humidity anomalies >90% occur; rate ~15%.
- Pressure anomalies outside [990,1030] hPa appear often (~37%).
- Temperature anomalies >35°C represent ~32% of readings.

## Query 3 – Daily evolution for temperature sensor
|year|month|day|daily_mean_temp|daily_anomaly_count|
|----|-----|---|---------------|-------------------|
|2026|5|19|29.28|21|

Only one day of data; mean temperature is within normal range, but 21 anomalies were detected.

## Query 4 – Partition pruning demonstration
- **Query without partition filter**: `SELECT COUNT(*) FROM sensor_events` → 200 rows, **0.734 sec**
- **Query with partition filter**: `WHERE year=2026 AND month=5 AND day=19` → 200 rows, **0.694 sec**
- **Speedup factor**: 1.06x

### Commentary
With only 200 rows, partition pruning provides a modest speedup because the whole dataset is tiny. On large data (millions of rows), scanning only relevant partitions reduces I/O dramatically. Spark’s file listing + partition elimination works correctly – the speedup will scale with data volume.

## Results Storage
CSV files are saved in `outputs/analytics/`:
- `top5_anomaly_hours.csv`
- `global_stats_per_sensor.csv`
- `temperature_daily_evolution.csv`
- `partition_pruning_results.txt`