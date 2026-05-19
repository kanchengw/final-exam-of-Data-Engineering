#!/usr/bin/env python3
"""
Producer for IoT sensor events.
Sends messages to Kafka topic 'sensor-events' with key = sensor type.
"""

import argparse
import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

# Sensor types and their realistic ranges
SENSOR_RANGES = {
    "temperature": (15.0, 45.0),   # °C
    "humidity": (30.0, 95.0),      # %
    "pressure": (980.0, 1040.0),   # hPa
}

# Units
UNITS = {
    "temperature": "C",
    "humidity": "%",
    "pressure": "hPa",
}

def generate_event(sensor_type, source, force_anomaly=False):
    """Generate a single sensor event."""
    min_val, max_val = SENSOR_RANGES[sensor_type]
    if force_anomaly:
        # Generate anomaly: outside normal range but still plausible for test
        if sensor_type == "temperature":
            value = random.uniform(46.0, 55.0)   # >45
        elif sensor_type == "humidity":
            value = random.uniform(96.0, 100.0)  # >95
        else:  # pressure
            value = random.uniform(970.0, 979.0)  # <980
    else:
        value = random.uniform(min_val, max_val)

    event = {
        "sensor": sensor_type,
        "value": round(value, 2),
        "unit": UNITS[sensor_type],
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "source": source,
        "anomaly": force_anomaly,   # self-declared flag
    }
    return event

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=100, help="Number of events to produce")
    parser.add_argument("--rate", type=int, default=10, help="Events per second")
    parser.add_argument("--source", type=str, default="site-A-rack-12", help="Source identifier")
    args = parser.parse_args()

    # Kafka producer configuration (reliable)
    producer = KafkaProducer(
        bootstrap_servers=["kafka1:29092", "kafka2:29092", "kafka3:29092"],
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=5,
        batch_size=16384,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    sensor_types = list(SENSOR_RANGES.keys())
    events_sent = 0

    try:
        for i in range(args.count):
            sensor_type = random.choice(sensor_types)
            # At least 10% anomalies: randomly choose with probability 0.1
            is_anomaly = random.random() < 0.1
            event = generate_event(sensor_type, args.source, force_anomaly=is_anomaly)

            future = producer.send("sensor-events", key=sensor_type, value=event)
            # Optional: wait for ack (but we want throughput; error handling done)
            future.get(timeout=5)   # block to ensure delivery (for reliability)
            events_sent += 1

            if args.rate > 0:
                time.sleep(1.0 / args.rate)

            if (i + 1) % 100 == 0:
                print(f"Sent {i+1} events")
    except KeyboardInterrupt:
        print("Interrupted, flushing remaining messages...")
    finally:
        producer.flush()
        producer.close()
        print(f"Finished. Sent {events_sent} events.")

if __name__ == "__main__":
    main()