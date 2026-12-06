"""
RailGuard producer — replays the MetroPT-3 compressor sensor log into Kafka.

Each CSV row is one reading from the Air Production Unit (APU) of a Porto metro train.
We send rows one by one with a short delay, so the stream behaves like a live feed.

Run:
    python producer/producer.py                      # defaults from .env
    python producer/producer.py --rate 10            # 10 events per second
    python producer/producer.py --start "2020-07-15 10:00:00"
    python producer/producer.py --dry-run            # print events, don't touch Kafka
"""

from __future__ import annotations  # lets "str | None" hints work on Python 3.9

import argparse
import json
import os
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

import pandas as pd
from dotenv import load_dotenv

load_dotenv()

TOPIC = os.getenv("KAFKA_TOPIC", "railguard.apu.telemetry")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
UNIT_ID = os.getenv("UNIT_ID", "APU-1")

# CSV column -> our event field name. Analogue sensors first, then digital (0/1) signals.
COLUMN_MAP = {
    "timestamp": "event_time",
    "TP2": "tp2",                       # bar, pressure on the compressor
    "TP3": "tp3",                       # bar, pressure at the pneumatic panel
    "H1": "h1",                         # bar, pressure drop when the cyclonic separator discharges
    "DV_pressure": "dv_pressure",       # bar, pressure drop when towers discharge the air dryers
    "Reservoirs": "reservoirs",         # bar, downstream reservoir pressure
    "Oil_temperature": "oil_temp",      # °C
    "Motor_current": "motor_current",   # A
    "COMP": "comp",
    "DV_eletric": "dv_electric",        # (sic: the dataset spells it "eletric")
    "Towers": "towers",
    "MPG": "mpg",
    "LPS": "lps",
    "Pressure_switch": "pressure_switch",
    "Oil_level": "oil_level",
    "Caudal_impulses": "caudal_impulses",
}
FLOAT_FIELDS = ["tp2", "tp3", "h1", "dv_pressure", "reservoirs", "oil_temp", "motor_current"]
INT_FIELDS = ["comp", "dv_electric", "towers", "mpg", "lps", "pressure_switch", "oil_level", "caudal_impulses"]


def compressor_state(motor_current: float, comp: int) -> str:
    """Category field: what the compressor is doing right now.

    From the dataset description: motor current is ~0 A when the motor is off,
    ~4 A when running offloaded and ~7 A under load. COMP is active (1) when there
    is NO air intake, so COMP == 0 with the motor running means it is pumping air.
    """
    if motor_current < 1.0:
        return "off"
    if comp == 0:
        return "loading"
    return "offload"


def load_rows(csv_path: str, start: str | None) -> pd.DataFrame:
    df = pd.read_csv(csv_path, usecols=lambda c: c in COLUMN_MAP)
    df = df.rename(columns=COLUMN_MAP)
    df["event_time"] = pd.to_datetime(df["event_time"])
    df = df.sort_values("event_time").reset_index(drop=True)
    if start:
        df = df[df["event_time"] >= pd.Timestamp(start)].reset_index(drop=True)
    if df.empty:
        sys.exit(f"No rows at or after start={start!r}. Check the --start value.")
    return df


def row_to_event(row) -> dict:
    event = {
        "event_id": str(uuid.uuid4()),
        "event_time": row.event_time.isoformat(),
        "ingest_time": datetime.now(timezone.utc).isoformat(),
        "unit_id": UNIT_ID,
    }
    for f in FLOAT_FIELDS:
        event[f] = round(float(getattr(row, f)), 4)
    for f in INT_FIELDS:
        event[f] = int(round(float(getattr(row, f))))
    event["compressor_state"] = compressor_state(event["motor_current"], event["comp"])
    return event


def main():
    parser = argparse.ArgumentParser(description="Replay MetroPT-3 into Kafka")
    parser.add_argument("--csv", default=os.getenv("DATA_CSV", "data/metropt3.csv"))
    parser.add_argument("--rate", type=float, default=float(os.getenv("PRODUCER_RATE", "5")),
                        help="events per second")
    parser.add_argument("--start", default=os.getenv("REPLAY_START", "2020-05-29 21:00:00"),
                        help="sensor time to start replaying from (default: 2.5h before the 29 May air leak)")
    parser.add_argument("--no-loop", action="store_true", help="stop at end of file instead of starting over")
    parser.add_argument("--dry-run", action="store_true", help="print events instead of sending to Kafka")
    args = parser.parse_args()

    if not os.path.exists(args.csv):
        sys.exit(f"CSV not found at {args.csv}. Run: python scripts/download_data.py")

    print(f"Loading {args.csv} ...")
    df = load_rows(args.csv, args.start)
    print(f"{len(df):,} rows from {df.event_time.iloc[0]} onward. Sending {args.rate}/s to '{TOPIC}'.")

    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": BOOTSTRAP, "client.id": "railguard-producer"})

    stats = {"sent": 0, "failed": 0}

    def on_delivery(err, msg):
        if err is not None:
            stats["failed"] += 1
            print(f"Delivery failed: {err}")
        else:
            stats["sent"] += 1
            if stats["sent"] % 50 == 0:
                print(f"  delivered {stats['sent']:,} (partition {msg.partition()}, offset {msg.offset()})")

    running = {"on": True}
    signal.signal(signal.SIGINT, lambda *_: running.update(on=False))

    delay = 1.0 / args.rate
    while running["on"]:
        for row in df.itertuples(index=False):
            if not running["on"]:
                break
            event = row_to_event(row)
            if args.dry_run:
                print(json.dumps(event))
            else:
                producer.produce(
                    TOPIC,
                    key=event["unit_id"],      # same unit -> same partition -> readings stay in order
                    value=json.dumps(event),
                    on_delivery=on_delivery,
                )
                producer.poll(0)               # serve delivery callbacks
            time.sleep(delay)
        if args.no_loop:
            break
        if running["on"]:
            print("Reached end of file, replaying from the start.")

    if producer is not None:
        producer.flush(10)
    print(f"Stopped. delivered={stats['sent']:,} failed={stats['failed']}")


if __name__ == "__main__":
    main()
