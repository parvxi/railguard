"""
Features for the RailGuard anomaly model, shared by training (model/train.py) and the live
consumer (consumers/anomaly_detector.py). Keeping one definition here guarantees the model sees
exactly the same features in the stream as it did in training.

Two steps:
  1. Per-minute aggregates: count readings, pumping readings, pump starts, sums of sensors.
  2. Window features at the end of each minute, looking back 10, 30 and 60 minutes:
     duty cycle, share off, mean oil temperature, mean pressures, mean motor current, pump starts
     per hour, plus two trends (last 10 min vs last 60 min).

Looking at the same minute through three window lengths is what makes this a sequence model:
it compares the recent past with the longer past instead of judging one reading alone.
"""

from __future__ import annotations

from collections import deque
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

WINDOWS = (10, 30, 60)                 # minutes
MIN_READINGS_60 = 180                  # need at least half an hour of readings in the 60-min window
SECONDS_PER_READING = 10               # MetroPT-3 logs about one reading every 10 s

SUM_FIELDS = ["n", "n_loading", "n_off", "n_starts", "sum_oil", "sum_tp2", "sum_tp3", "sum_motor"]

FEATURES = (
    [f"{name}_{w}" for w in WINDOWS for name in
     ("duty", "off", "oil", "tp2", "tp3", "motor", "starts_per_h")]
    + ["oil_trend", "tp3_trend"]
)


def state_array(motor_current, comp):
    """Vectorised version of the producer's compressor_state()."""
    motor_current, comp = np.asarray(motor_current), np.asarray(comp)
    return np.where(motor_current < 1.0, "off", np.where(comp == 0, "loading", "offload"))


# ---------------- offline (pandas) ----------------
def minute_aggregates(df: pd.DataFrame) -> pd.DataFrame:
    """df columns: event_time, compressor_state, oil_temp, tp2, tp3, motor_current (sorted by time)."""
    loading = df["compressor_state"].eq("loading")
    starts = loading & ~loading.shift(1, fill_value=False)       # off/idle -> pumping
    g = df.assign(
        minute=df["event_time"].dt.floor("min"),
        n=1, n_loading=loading.astype(int), n_off=df["compressor_state"].eq("off").astype(int),
        n_starts=starts.astype(int), sum_oil=df["oil_temp"], sum_tp2=df["tp2"], sum_tp3=df["tp3"],
        sum_motor=df["motor_current"],
    ).groupby("minute")[SUM_FIELDS].sum()
    return g


def window_features(agg: pd.DataFrame) -> pd.DataFrame:
    """Rolling features at the end of every minute. Window (t - w, t], gaps are simply absent minutes."""
    out = {}
    for w in WINDOWS:
        r = agg.rolling(f"{w}min").sum()
        n = r["n"]
        out[f"duty_{w}"] = r["n_loading"] / n
        out[f"off_{w}"] = r["n_off"] / n
        out[f"oil_{w}"] = r["sum_oil"] / n
        out[f"tp2_{w}"] = r["sum_tp2"] / n
        out[f"tp3_{w}"] = r["sum_tp3"] / n
        out[f"motor_{w}"] = r["sum_motor"] / n
        out[f"starts_per_h_{w}"] = r["n_starts"] / n * (3600 / SECONDS_PER_READING)
        if w == 60:
            out["n_60"] = n
    f = pd.DataFrame(out, index=agg.index)
    f["oil_trend"] = f["oil_10"] - f["oil_60"]
    f["tp3_trend"] = f["tp3_10"] - f["tp3_60"]
    return f


# ---------------- online (one event at a time) ----------------
class OnlineFeatures:
    """Builds the same features as window_features(), one reading at a time."""

    def __init__(self):
        self.minutes: deque = deque()          # (minute, aggregate dict) for finished minutes
        self.cur_minute: datetime | None = None
        self.cur: dict | None = None
        self.prev_loading = False

    def update(self, event: dict):
        """Add a reading. When a minute finishes, returns (minute, features dict or None)."""
        t = datetime.fromisoformat(event["event_time"])
        minute = t.replace(second=0, microsecond=0)
        result = None

        if self.cur_minute is not None and minute < self.cur_minute - timedelta(hours=1):
            self.__init__()                     # replay looped back to the start of the file

        if self.cur_minute is not None and minute > self.cur_minute:
            self.minutes.append((self.cur_minute, self.cur))
            while self.minutes and self.minutes[0][0] <= self.cur_minute - timedelta(minutes=max(WINDOWS)):
                self.minutes.popleft()
            result = (self.cur_minute, self._features(self.cur_minute))
            self.cur = None

        if self.cur is None:
            self.cur_minute, self.cur = minute, {k: 0.0 for k in SUM_FIELDS}

        loading = event["compressor_state"] == "loading"
        a = self.cur
        a["n"] += 1
        a["n_loading"] += loading
        a["n_off"] += event["compressor_state"] == "off"
        a["n_starts"] += loading and not self.prev_loading
        a["sum_oil"] += event["oil_temp"]
        a["sum_tp2"] += event["tp2"]
        a["sum_tp3"] += event["tp3"]
        a["sum_motor"] += event["motor_current"]
        self.prev_loading = loading
        return result

    def _features(self, t: datetime) -> dict | None:
        f = {}
        for w in WINDOWS:
            s = {k: 0.0 for k in SUM_FIELDS}
            for m, a in self.minutes:
                if m > t - timedelta(minutes=w):
                    for k in SUM_FIELDS:
                        s[k] += a[k]
            n = s["n"]
            f[f"duty_{w}"] = s["n_loading"] / n
            f[f"off_{w}"] = s["n_off"] / n
            f[f"oil_{w}"] = s["sum_oil"] / n
            f[f"tp2_{w}"] = s["sum_tp2"] / n
            f[f"tp3_{w}"] = s["sum_tp3"] / n
            f[f"motor_{w}"] = s["sum_motor"] / n
            f[f"starts_per_h_{w}"] = s["n_starts"] / n * (3600 / SECONDS_PER_READING)
            if w == 60:
                f["n_60"] = n
        if f["n_60"] < MIN_READINGS_60:
            return None                          # not enough history yet to judge
        f["oil_trend"] = f["oil_10"] - f["oil_60"]
        f["tp3_trend"] = f["tp3_10"] - f["tp3_60"]
        return f
