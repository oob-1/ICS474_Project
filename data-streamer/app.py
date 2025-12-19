import json
import os
import random
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# Kafka broker address
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Kafka topic this producer writes to
TOPIC = "sensor_readings"

# Simulated device fleet and possible locations
devices = [f"sensor-{i:03d}" for i in range(1, 51)]
locations = ["Building-A", "Building-B", "Building-C"]

# Timezone used for timestamps (matches your project requirement)
riyadh_tz = ZoneInfo("Asia/Riyadh")


def create_event() -> dict:
    """Create one synthetic IoT sensor event."""

    # Pick which physical sensor produced the reading
    device_id = random.choice(devices)

    # Generate realistic-ish values
    temperature = round(random.uniform(20, 35), 2)  # °C
    humidity = round(random.uniform(30, 70), 2)     # %

    # Pick which building the sensor is in
    location = random.choice(locations)

    return {
        "device_id": device_id,
        "timestamp": datetime.now(riyadh_tz).isoformat(),
        "temperature": temperature,
        "humidity": humidity,
        "location": location,
    }


def create_producer() -> KafkaProducer:
    """Connect to Kafka and retry until it becomes available.

    Docker containers start in parallel, so Kafka might not be ready
    the moment this producer starts.
    """

    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                # This turns dict -> JSON bytes automatically
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            print(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except NoBrokersAvailable:
            print("Kafka not ready yet, retrying in 5 seconds...")
            time.sleep(5)


def main() -> None:
    producer = create_producer()

    while True:
        # 1) generate event
        event = create_event()

        # 2) publish to Kafka
        producer.send(TOPIC, value=event)

        # 3) log to console so you can see the stream working
        print("Sent:", event)

        # 4) control event rate
        time.sleep(2)


if __name__ == "__main__":
    main()
