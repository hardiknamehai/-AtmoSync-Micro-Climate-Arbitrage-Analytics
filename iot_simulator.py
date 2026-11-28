"""
AtmoSync - IoT Container Telemetry Simulator
----------------------------------------------
Generates mock sensor readings (temperature, humidity, vibration) for a
fleet of shipping containers and streams them to a Kafka topic as JSON.

A handful of containers are intentionally configured to "drift" over time
(temperature/humidity creeping upward) so that downstream Spoilage
Arbitrage logic has something interesting to detect.

Usage:
    python iot_simulator.py
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "container-telemetry"
NUM_CONTAINERS = 10
MESSAGE_INTERVAL_SECONDS = 1.0   # how often each container reports
DRIFTING_CONTAINER_COUNT = 2      # number of containers simulating spoilage risk

CARGO_TYPES = ["avocados", "bananas", "strawberries", "salmon", "dairy", "flowers"]


class Container:
    """Holds the evolving sensor state for a single shipping container."""

    def __init__(self, container_id: str, is_drifting: bool):
        self.container_id = container_id
        self.cargo_type = random.choice(CARGO_TYPES)
        self.is_drifting = is_drifting

        # Baseline "healthy" readings
        self.temperature_c = round(random.uniform(2.0, 6.0), 2)   # cold-chain baseline
        self.humidity_pct = round(random.uniform(55.0, 65.0), 2)
        self.vibration_g = round(random.uniform(0.01, 0.05), 3)

        # Drift rate per tick, only applied if is_drifting
        self.temp_drift_rate = round(random.uniform(0.05, 0.15), 3)
        self.humidity_drift_rate = round(random.uniform(0.1, 0.3), 3)

    def tick(self):
        """Advance this container's sensor readings by one time step."""
        if self.is_drifting:
            self.temperature_c += self.temp_drift_rate
            self.humidity_pct += self.humidity_drift_rate
        else:
            # small random noise around baseline for healthy containers
            self.temperature_c += random.uniform(-0.1, 0.1)
            self.humidity_pct += random.uniform(-0.3, 0.3)

        self.vibration_g = max(0.0, self.vibration_g + random.uniform(-0.01, 0.01))

        return {
            "event_id": str(uuid.uuid4()),
            "container_id": self.container_id,
            "cargo_type": self.cargo_type,
            "temperature_c": round(self.temperature_c, 2),
            "humidity_pct": round(self.humidity_pct, 2),
            "vibration_g": round(self.vibration_g, 3),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }


def build_fleet():
    drifting_ids = set(random.sample(range(NUM_CONTAINERS), DRIFTING_CONTAINER_COUNT))
    fleet = []
    for i in range(NUM_CONTAINERS):
        container_id = f"CONT-{i+1:04d}"
        fleet.append(Container(container_id, is_drifting=(i in drifting_ids)))
    return fleet


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    fleet = build_fleet()
    print(f"Starting simulation for {NUM_CONTAINERS} containers "
          f"({DRIFTING_CONTAINER_COUNT} drifting) -> topic '{TOPIC_NAME}'")
    print("Drifting containers:", [c.container_id for c in fleet if c.is_drifting])

    message_count = 0
    start_time = time.time()

    try:
        while True:
            for container in fleet:
                payload = container.tick()
                producer.send(TOPIC_NAME, value=payload)
                message_count += 1

            producer.flush()

            elapsed = time.time() - start_time
            if message_count % (NUM_CONTAINERS * 10) == 0:
                rate = message_count / elapsed if elapsed > 0 else 0
                print(f"[{message_count} messages sent | "
                      f"{rate:.1f} msgs/sec | elapsed {elapsed:.0f}s]")

            time.sleep(MESSAGE_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print(f"\nStopped. Total messages sent: {message_count}")
        producer.close()


if __name__ == "__main__":
    main()
