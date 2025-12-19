import json
import os
import random
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# Kafka connection
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Separate Kafka topic => separate stream => "multiple data sources"
TOPIC = "air_quality_readings"

# Simulated fleet + locations
devices = [f"airq-{i:03d}" for i in range(1, 51)]
locations = ["Building-A", "Building-B", "Building-C"]

riyadh_tz = ZoneInfo("Asia/Riyadh")


def _random_walk(prev: float, step: float, low: float, high: float) -> float:
    next_val = prev + random.uniform(-step, step)
    return max(low, min(high, next_val))


def create_event(prev_co2: float, prev_pm25: float) -> tuple[dict, float, float]:
    """Create one air-quality event and return (event, new_co2, new_pm25)."""

    device_id = random.choice(devices)
    location = random.choice(locations)

    co2_ppm = round(_random_walk(prev_co2, step=60, low=350, high=2000), 1)

    pm25_ugm3 = round(_random_walk(prev_pm25, step=6, low=0, high=150), 1)

    event = {
        "device_id": device_id,
        "timestamp": datetime.now(riyadh_tz).isoformat(),
        "co2_ppm": co2_ppm,
        "pm25_ugm3": pm25_ugm3,
        "location": location,
    }

    return event, co2_ppm, pm25_ugm3


def create_producer() -> KafkaProducer:
    """Connect to Kafka, retrying until the broker is ready."""

    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            print(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except NoBrokersAvailable:
            print("Kafka not ready yet, retrying in 5 seconds...")
            time.sleep(5)


def main() -> None:
    producer = create_producer()

    # Start from a reasonable baseline so the random-walk is stable.
    prev_co2 = random.uniform(420, 800)
    prev_pm25 = random.uniform(5, 25)

    while True:
        event, prev_co2, prev_pm25 = create_event(prev_co2, prev_pm25)

        # Send the JSON event to Kafka.
        producer.send(TOPIC, value=event)

        # Print to container logs.
        print("Sent:", event)

        time.sleep(3)


if __name__ == "__main__":
    main()
