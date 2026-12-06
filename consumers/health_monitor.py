"""
RailGuard health monitor (Part 4: stream processing).

Reads the same telemetry topic as the storage writer but in a DIFFERENT consumer group
(railguard-health), so it gets its own full copy of the stream.

For each compressor it keeps a rolling 10-minute window of readings (by sensor time) and,
once per sensor-minute, writes a health snapshot to the apu_health table:
    loading share, off share, average pressures, oil temperature, motor current, status.

Status rule (checked against the 4 documented failures in MetroPT-3, see README):
    AIR_LEAK  loading >= 80% of the window AND average oil temperature >= 72 °C
    WARNING   loading >= 50% of the window
    NORMAL    otherwise
Once AIR_LEAK is raised it only clears when loading drops below 50% ("hysteresis"),
so the alert doesn't flicker on and off.

Every change into or out of AIR_LEAK becomes an alert: a row in apu_alerts AND a message
on the railguard.apu.alerts Kafka topic (so other services could react to it).

Run:
    python consumers/health_monitor.py
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
import uuid
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import psycopg
from confluent_kafka import Consumer, Producer

from common.db import connect, ensure_schema

TOPIC = os.getenv("KAFKA_TOPIC", "railguard.apu.telemetry")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "railguard.apu.alerts")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
GROUP_ID = os.getenv("HEALTH_GROUP", "railguard-health")

WINDOW = timedelta(minutes=10)
MIN_READINGS = 30            # don't judge until the window has ~5 minutes of data
LEAK_LOADING = 0.80
LEAK_OIL_C = 72.0
WARN_LOADING = 0.50


class HealthTracker:
    """Rolling-window state for ONE compressor. Pure Python, no Kafka or DB, so it's easy to test."""

    def __init__(self, unit_id: str):
        self.unit_id = unit_id
        self.window: deque = deque()       # (event_time, reading dict)
        self.current_minute: datetime | None = None
        self.status = "NORMAL"

    def update(self, event: dict):
        """Add one reading. Returns (health_row or None, alert or None)."""
        t = datetime.fromisoformat(event["event_time"])

        # The producer loops back to the start of the file at the end: time jumps backwards.
        if self.window and t < self.window[-1][0] - timedelta(hours=1):
            self.__init__(self.unit_id)

        minute = t.replace(second=0, microsecond=0)
        health_row, alert = None, None

        # A new sensor-minute has started: publish a snapshot for the one that just finished.
        if self.current_minute is not None and minute > self.current_minute and self.window:
            health_row, alert = self._snapshot(self.current_minute + timedelta(minutes=1))
        self.current_minute = minute

        self.window.append((t, event))
        while self.window and self.window[0][0] < t - WINDOW:
            self.window.popleft()
        return health_row, alert

    def _snapshot(self, window_end: datetime):
        readings = [e for _, e in self.window]
        n = len(readings)
        mean = lambda key: sum(r[key] for r in readings) / n
        loading = sum(r["compressor_state"] == "loading" for r in readings) / n
        off = sum(r["compressor_state"] == "off" for r in readings) / n
        oil = mean("oil_temp")

        previous = self.status
        if n < MIN_READINGS:
            status = previous                       # not enough data yet: keep what we had
        elif loading >= LEAK_LOADING and oil >= LEAK_OIL_C:
            status = "AIR_LEAK"
        elif previous == "AIR_LEAK" and loading >= WARN_LOADING:
            status = "AIR_LEAK"                     # hysteresis: stay in alert until clearly better
        elif loading >= WARN_LOADING:
            status = "WARNING"
        else:
            status = "NORMAL"
        self.status = status

        row = {
            "unit_id": self.unit_id,
            "window_end": window_end,
            "readings": n,
            "loading_share": round(loading, 4),
            "off_share": round(off, 4),
            "avg_tp2": round(mean("tp2"), 4),
            "avg_tp3": round(mean("tp3"), 4),
            "avg_oil_temp": round(oil, 3),
            "max_oil_temp": round(max(r["oil_temp"] for r in readings), 3),
            "avg_motor_current": round(mean("motor_current"), 4),
            "status": status,
        }

        alert = None
        if status == "AIR_LEAK" and previous != "AIR_LEAK":
            alert = self._alert(window_end, "AIR_LEAK_SUSPECTED", "high", loading, oil,
                                f"Pumping {loading:.0%} of the last 10 min with oil at {oil:.1f} °C. "
                                f"The compressor cannot hold pressure, which points to an air leak.")
        elif previous == "AIR_LEAK" and status != "AIR_LEAK":
            alert = self._alert(window_end, "RECOVERED", "info", loading, oil,
                                f"Duty cycle back down to {loading:.0%}. The compressor is cycling normally again.")
        return row, alert

    def _alert(self, when, alert_type, severity, loading, oil, message):
        return {
            "alert_id": str(uuid.uuid4()),
            "unit_id": self.unit_id,
            "alert_time": when,
            "alert_type": alert_type,
            "severity": severity,
            "loading_share": round(loading, 4),
            "avg_oil_temp": round(oil, 3),
            "message": message,
        }


HEALTH_COLS = ["unit_id", "window_end", "readings", "loading_share", "off_share", "avg_tp2", "avg_tp3",
               "avg_oil_temp", "max_oil_temp", "avg_motor_current", "status"]
HEALTH_SQL = (
    f"INSERT INTO apu_health ({', '.join(HEALTH_COLS)}) VALUES ({', '.join(['%s'] * len(HEALTH_COLS))}) "
    "ON CONFLICT (unit_id, window_end) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in HEALTH_COLS[2:]) + ", computed_at = now()"
)
ALERT_COLS = ["alert_id", "unit_id", "alert_time", "alert_type", "severity", "loading_share", "avg_oil_temp", "message"]
ALERT_SQL = (
    f"INSERT INTO apu_alerts ({', '.join(ALERT_COLS)}) VALUES ({', '.join(['%s'] * len(ALERT_COLS))}) "
    "ON CONFLICT (unit_id, alert_time, alert_type) DO NOTHING"
)


def write_results(conn, health_rows, alerts, retries=5):
    for attempt in range(1, retries + 1):
        try:
            with conn.cursor() as cur:
                if health_rows:
                    cur.executemany(HEALTH_SQL, [tuple(r[c] for c in HEALTH_COLS) for r in health_rows])
                if alerts:
                    cur.executemany(ALERT_SQL, [tuple(a[c] for c in ALERT_COLS) for a in alerts])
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
    raise SystemExit("Could not write to the database. Exiting so no results are lost.")


def main():
    conn = connect()
    ensure_schema(conn)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    alert_producer = Producer({"bootstrap.servers": BOOTSTRAP, "client.id": "railguard-health"})
    print(f"health-monitor listening on '{TOPIC}' as group '{GROUP_ID}'. Alerts go to '{ALERTS_TOPIC}'.")

    trackers: dict[str, HealthTracker] = {}
    running = {"on": True}
    signal.signal(signal.SIGINT, lambda *_: running.update(on=False))

    try:
        while running["on"]:
            messages = consumer.consume(num_messages=200, timeout=1.0)
            if not messages:
                continue

            health_rows, alerts = [], []
            for msg in messages:
                if msg.error():
                    print(f"Kafka error: {msg.error()}")
                    continue
                try:
                    event = json.loads(msg.value())
                except ValueError:
                    continue
                tracker = trackers.setdefault(event["unit_id"], HealthTracker(event["unit_id"]))
                row, alert = tracker.update(event)
                if row:
                    health_rows.append(row)
                if alert:
                    alerts.append(alert)

            if health_rows or alerts:
                conn = write_results(conn, health_rows, alerts)
            for a in alerts:
                payload = {**a, "alert_time": a["alert_time"].isoformat()}
                alert_producer.produce(ALERTS_TOPIC, key=a["unit_id"], value=json.dumps(payload))
                print(f"*** {a['alert_type']} at {a['alert_time']}: {a['message']}")
            alert_producer.poll(0)
            consumer.commit(asynchronous=False)

            for row in health_rows:
                print(f"{row['window_end']}  {row['status']:<8} loading {row['loading_share']:>5.0%}  "
                      f"oil {row['avg_oil_temp']:.1f} °C  ({row['readings']} readings in window)")
    finally:
        alert_producer.flush(5)
        consumer.close()
        conn.close()
        print("Stopped.")


if __name__ == "__main__":
    main()
