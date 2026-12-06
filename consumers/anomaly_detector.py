"""
RailGuard anomaly detector (bonus: sequential model on the live stream).

A third consumer group (railguard-anomaly) on the telemetry topic. For every finished minute it:
  1. builds the same rolling 10/30/60-minute features used in training (model/features.py),
  2. scores them with the Isolation Forest from model/train.py (higher = more unusual),
  3. smooths the score with a 15-minute rolling median,
  4. writes the minute to apu_anomaly,
  5. raises MODEL_ANOMALY after 15 consecutive minutes over the threshold, and MODEL_CLEARED when
     the score drops back under it. Alerts go to apu_alerts and the railguard.apu.alerts topic,
     next to the rule's alerts, so the two can be compared live.

Run (after `python model/train.py` has created model/artifacts/anomaly_model.joblib):
    python consumers/anomaly_detector.py
"""

from __future__ import annotations

import json
import os
import signal
import statistics
import sys
import time
import uuid
from collections import deque
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import joblib
import pandas as pd
import psycopg
from confluent_kafka import Consumer, Producer

from common.db import connect, ensure_schema
from model.features import OnlineFeatures

TOPIC = os.getenv("KAFKA_TOPIC", "railguard.apu.telemetry")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "railguard.apu.alerts")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
GROUP_ID = os.getenv("ANOMALY_GROUP", "railguard-anomaly")
MODEL_PATH = ROOT / "model" / "artifacts" / "anomaly_model.joblib"


class AnomalyScorer:
    """Per-compressor state: features, smoothing window, and the run of minutes over the threshold."""

    def __init__(self, unit_id: str, artifact: dict):
        self.unit_id = unit_id
        self.a = artifact
        self.features = OnlineFeatures()
        self.recent = deque()             # (minute, raw score) for the smoothing window
        self.run = 0                      # consecutive minutes over the threshold
        self.prev_minute = None
        self.alerting = False

    def update(self, event: dict):
        """Returns (anomaly_row or None, alert or None)."""
        done = self.features.update(event)
        if not done or done[1] is None:
            return None, None
        minute, feats = done

        # The replay looped or the producer was restarted: time went backwards, so start fresh.
        if self.prev_minute is not None and minute < self.prev_minute:
            self.recent.clear()
            self.run, self.prev_minute, self.alerting = 0, None, False

        x = pd.DataFrame([[feats[f] for f in self.a["features"]]], columns=self.a["features"])
        score = float(-self.a["model"].score_samples(self.a["scaler"].transform(x))[0])
        self.recent.append((minute, score))
        while self.recent[0][0] <= minute - timedelta(minutes=self.a["smooth_minutes"]):
            self.recent.popleft()
        smoothed = statistics.median(s for _, s in self.recent)

        over = smoothed > self.a["threshold"]
        consecutive = self.prev_minute is not None and minute - self.prev_minute == timedelta(minutes=1)
        self.run = (self.run + 1 if consecutive else 1) if over else 0
        self.prev_minute = minute

        alert = None
        if self.run == self.a["sustain_minutes"] and not self.alerting:
            self.alerting = True
            alert = self._alert(minute, "MODEL_ANOMALY", "medium", smoothed,
                                f"The anomaly model has scored this compressor as unusual for "
                                f"{self.a['sustain_minutes']} minutes in a row (score {smoothed:.3f}, "
                                f"threshold {self.a['threshold']:.3f}). Early warning: check for a developing leak.")
        elif self.alerting and not over:
            self.alerting = False
            alert = self._alert(minute, "MODEL_CLEARED", "info", smoothed,
                                f"Anomaly score back under the threshold ({smoothed:.3f}).")

        row = {"unit_id": self.unit_id, "minute": minute, "score": round(score, 5),
               "smoothed_score": round(smoothed, 5), "threshold": round(self.a["threshold"], 5),
               "is_anomaly": over, "minutes_over": self.run}
        return row, alert

    def _alert(self, minute, alert_type, severity, smoothed, message):
        return {"alert_id": str(uuid.uuid4()), "unit_id": self.unit_id, "alert_time": minute,
                "alert_type": alert_type, "severity": severity, "loading_share": None,
                "avg_oil_temp": None, "message": message}


ROW_COLS = ["unit_id", "minute", "score", "smoothed_score", "threshold", "is_anomaly", "minutes_over"]
ROW_SQL = (f"INSERT INTO apu_anomaly ({', '.join(ROW_COLS)}) VALUES ({', '.join(['%s'] * len(ROW_COLS))}) "
           "ON CONFLICT (unit_id, minute) DO UPDATE SET "
           + ", ".join(f"{c} = EXCLUDED.{c}" for c in ROW_COLS[2:]))
ALERT_COLS = ["alert_id", "unit_id", "alert_time", "alert_type", "severity", "loading_share", "avg_oil_temp", "message"]
ALERT_SQL = (f"INSERT INTO apu_alerts ({', '.join(ALERT_COLS)}) VALUES ({', '.join(['%s'] * len(ALERT_COLS))}) "
             "ON CONFLICT (unit_id, alert_time, alert_type) DO NOTHING")


def write_results(conn, rows, alerts, retries=5):
    for attempt in range(1, retries + 1):
        try:
            with conn.cursor() as cur:
                if rows:
                    cur.executemany(ROW_SQL, [tuple(r[c] for c in ROW_COLS) for r in rows])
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
    if not MODEL_PATH.exists():
        raise SystemExit(f"{MODEL_PATH} not found. Run: python model/train.py")
    artifact = joblib.load(MODEL_PATH)
    conn = connect()
    ensure_schema(conn)

    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP_ID,
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([TOPIC])
    alert_producer = Producer({"bootstrap.servers": BOOTSTRAP, "client.id": "railguard-anomaly"})
    print(f"anomaly-detector listening on '{TOPIC}' as group '{GROUP_ID}' "
          f"(threshold {artifact['threshold']:.3f}). The first score appears after ~30 min of sensor time.")

    scorers: dict[str, AnomalyScorer] = {}
    running = {"on": True}
    signal.signal(signal.SIGINT, lambda *_: running.update(on=False))
    try:
        while running["on"]:
            messages = consumer.consume(num_messages=200, timeout=1.0)
            if not messages:
                continue
            rows, alerts = [], []
            for msg in messages:
                if msg.error():
                    print(f"Kafka error: {msg.error()}")
                    continue
                try:
                    event = json.loads(msg.value())
                except ValueError:
                    continue
                scorer = scorers.setdefault(event["unit_id"], AnomalyScorer(event["unit_id"], artifact))
                row, alert = scorer.update(event)
                if row:
                    rows.append(row)
                if alert:
                    alerts.append(alert)
            if rows or alerts:
                conn = write_results(conn, rows, alerts)
            for a in alerts:
                alert_producer.produce(ALERTS_TOPIC, key=a["unit_id"],
                                       value=json.dumps({**a, "alert_time": a["alert_time"].isoformat()}))
                print(f"*** {a['alert_type']} at {a['alert_time']}: {a['message']}")
            alert_producer.poll(0)
            consumer.commit(asynchronous=False)
            for r in rows:
                note = f"  ({r['minutes_over']} min over)" if r["is_anomaly"] else ""
                flag = "ANOMALY" if r["is_anomaly"] else "normal "
                print(f"{r['minute']}  {flag}  score {r['smoothed_score']:.3f} / {r['threshold']:.3f}{note}")
    finally:
        alert_producer.flush(5)
        consumer.close()
        conn.close()
        print("Stopped.")


if __name__ == "__main__":
    main()
