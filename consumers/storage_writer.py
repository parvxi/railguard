"""
RailGuard storage writer (Parts 2 + 3).

Reads every event from the telemetry topic, in its own consumer group, and inserts it
into the apu_readings table.

Run (from the project folder, with the producer running in another window):
    python consumers/storage_writer.py

Delivery guarantee: "at least once".
  1. take a batch of messages from Kafka
  2. insert them into Postgres and COMMIT the database transaction
  3. only then commit the Kafka offsets ("I've finished these")
If the script crashes between 2 and 3, Kafka re-sends that batch on restart.
The duplicates are harmless: event_id is the primary key and we use ON CONFLICT DO NOTHING.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # so "common" can be imported

import psycopg
from confluent_kafka import Consumer

from common.db import READING_COLUMNS, connect, ensure_schema

TOPIC = os.getenv("KAFKA_TOPIC", "railguard.apu.telemetry")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
GROUP_ID = os.getenv("STORAGE_GROUP", "railguard-storage")

INSERT_SQL = (
    f"INSERT INTO apu_readings ({', '.join(READING_COLUMNS)}) "
    f"VALUES ({', '.join(['%s'] * len(READING_COLUMNS))}) "
    "ON CONFLICT (event_id) DO NOTHING"
)


def write_batch(conn, rows, retries=5):
    """Insert rows; if the database connection drops, reconnect and try again."""
    for attempt in range(1, retries + 1):
        try:
            with conn.cursor() as cur:
                cur.executemany(INSERT_SQL, rows)
            conn.commit()
            return conn
        except psycopg.OperationalError as err:
            print(f"Database error (attempt {attempt}/{retries}): {err}. Reconnecting ...")
            time.sleep(2 * attempt)
            try:
                conn.close()
            except Exception:
                pass
            conn = connect()
    # Give up without committing Kafka offsets: on restart, Kafka re-sends this batch.
    raise SystemExit("Could not write to the database. Exiting so no events are lost.")


def main():
    conn = connect()
    ensure_schema(conn)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",   # a brand-new group starts from the oldest message
        "enable.auto.commit": False,       # we commit offsets ourselves, after the DB write
    })
    consumer.subscribe([TOPIC])
    print(f"storage-writer listening on '{TOPIC}' as group '{GROUP_ID}'. Ctrl+C to stop.")

    running = {"on": True}
    signal.signal(signal.SIGINT, lambda *_: running.update(on=False))
    total = 0

    try:
        while running["on"]:
            messages = consumer.consume(num_messages=200, timeout=1.0)
            if not messages:
                continue

            rows = []
            for msg in messages:
                if msg.error():
                    print(f"Kafka error: {msg.error()}")
                    continue
                try:
                    event = json.loads(msg.value())
                    rows.append(tuple(event.get(col) for col in READING_COLUMNS))
                except (ValueError, TypeError) as err:
                    print(f"Skipping a malformed message at offset {msg.offset()}: {err}")

            if rows:
                conn = write_batch(conn, rows)
            consumer.commit(asynchronous=False)

            total += len(rows)
            last = rows[-1] if rows else None
            if last:
                print(f"stored {len(rows):>3} rows | total {total:,} | latest reading {last[1]} ({last[4]})")
    finally:
        consumer.close()   # leaves the group cleanly so Kafka rebalances immediately
        conn.close()
        print(f"Stopped. Stored {total:,} rows this run.")


if __name__ == "__main__":
    main()
