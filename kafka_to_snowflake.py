"""
AtmoSync - Kafka -> Snowflake Consumer
----------------------------------------
Reads container telemetry events off the Kafka topic produced by
iot_simulator.py and inserts them into a Snowflake raw table.

This is intentionally simple (direct INSERTs, micro-batched) so it is
something you can demo working end-to-end before the mid-project review.
Later (Week 4) you can replace this with Snowpipe / a proper Kafka
connector for production-grade ingestion.

Prerequisites:
    1. A Snowflake account + warehouse/database/schema created.
    2. Run the SQL in snowflake_setup.sql first to create the raw table.
    3. Set the environment variables below (or hardcode for local testing).

Usage:
    python kafka_to_snowflake.py
"""

import json
import os
import time

import snowflake.connector
from kafka import KafkaConsumer

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "container-telemetry"

SNOWFLAKE_CONFIG = {
    "account": os.environ.get("SNOWFLAKE_ACCOUNT", "<your_account_identifier>"),
    "user": os.environ.get("SNOWFLAKE_USER", "<your_username>"),
    "password": os.environ.get("SNOWFLAKE_PASSWORD", "<your_password>"),
    "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "ATMOSYNC_WH"),
    "database": os.environ.get("SNOWFLAKE_DATABASE", "ATMOSYNC_DB"),
    "schema": os.environ.get("SNOWFLAKE_SCHEMA", "RAW"),
}

BATCH_SIZE = 20          # rows per insert batch
BATCH_TIMEOUT_SECONDS = 5  # flush even if batch isn't full after this long

INSERT_SQL = """
    INSERT INTO container_telemetry_raw
        (event_id, container_id, cargo_type, temperature_c, humidity_pct,
         vibration_g, event_timestamp, loaded_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP())
"""


def get_connection():
    return snowflake.connector.connect(**SNOWFLAKE_CONFIG)


def main():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="atmosync-snowflake-loader",
    )

    conn = get_connection()
    cursor = conn.cursor()

    print(f"Listening on topic '{TOPIC_NAME}', writing to "
          f"{SNOWFLAKE_CONFIG['database']}.{SNOWFLAKE_CONFIG['schema']}.container_telemetry_raw")

    batch = []
    last_flush = time.time()
    total_loaded = 0

    def flush(batch):
        nonlocal total_loaded
        if not batch:
            return
        rows = [
            (
                e["event_id"], e["container_id"], e["cargo_type"],
                e["temperature_c"], e["humidity_pct"], e["vibration_g"],
                e["timestamp"],
            )
            for e in batch
        ]
        cursor.executemany(INSERT_SQL, rows)
        conn.commit()
        total_loaded += len(rows)
        print(f"Flushed {len(rows)} rows (total loaded: {total_loaded})")

    try:
        for message in consumer:
            batch.append(message.value)

            if len(batch) >= BATCH_SIZE or (time.time() - last_flush) > BATCH_TIMEOUT_SECONDS:
                flush(batch)
                batch = []
                last_flush = time.time()

    except KeyboardInterrupt:
        flush(batch)  # flush whatever's left
        print(f"\nStopped. Total rows loaded: {total_loaded}")
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    main()
