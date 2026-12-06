"""
Train and evaluate the RailGuard anomaly model (bonus: sequential modelling).

    python model/train.py

What it does
1. Turns the MetroPT-3 log into one row per minute of window features (model/features.py).
2. Trains an Isolation Forest on February-March 2020 only. Isolation Forest is unsupervised: it never
   sees a failure label. It learns what ordinary operation looks like and scores how unusual each
   minute is (higher = stranger).
3. Cleans the training data first: minutes where the compressor pumped non-stop for the past hour
   (duty_60 >= 0.9) are dropped. A healthy compressor never does that, and March contains two long
   stretches like it that look like unlogged leaks. Left in, the model learns "leak = normal".
4. Leaves out absolute oil temperature: it follows the seasons (winter vs summer), so a model trained
   in Feb-Mar would flag the whole summer. Only the oil *trend* is used.
5. Smooths the score with a 15-minute rolling median and sets the alarm threshold at the 99.5th
   percentile of the training scores (so ~0.5% of normal training minutes would be over it).
6. Raises an alert after 15 consecutive minutes over the threshold, and compares that with the rule
   from consumers/health_monitor.py, judged the same way, on April-August (data the model never saw).

Outputs: model/artifacts/anomaly_model.joblib and model/artifacts/evaluation.json
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

from model.features import FEATURES, MIN_READINGS_60, minute_aggregates, state_array, window_features

CSV = ROOT / "data" / "metropt3.csv"
ARTIFACTS = ROOT / "model" / "artifacts"

MODEL_FEATURES = [f for f in FEATURES if not (f.startswith("oil_") and f != "oil_trend")]
TRAIN_END = pd.Timestamp("2020-04-01")
CLEAN_DUTY_60 = 0.9
THRESHOLD_QUANTILE = 0.995
SMOOTH_MINUTES = 15
SUSTAIN_MINUTES = 15
RULE_DUTY, RULE_OIL = 0.80, 72.0

# Failures from the operator's maintenance reports (UCI dataset page).
FAILURES = [
    ("2020-04-18 00:00", "2020-04-18 23:59"),
    ("2020-05-29 23:30", "2020-05-30 06:00"),
    ("2020-06-05 10:00", "2020-06-07 14:30"),
    ("2020-07-15 14:30", "2020-07-15 19:00"),
]
EARLY_WINDOW = pd.Timedelta(hours=6)   # an alert up to 6 h before a failure counts as catching it


def load_features() -> pd.DataFrame:
    print(f"Reading {CSV} ...")
    raw = pd.read_csv(CSV, usecols=["timestamp", "TP2", "TP3", "Oil_temperature", "Motor_current", "COMP"])
    df = pd.DataFrame({
        "event_time": pd.to_datetime(raw["timestamp"]),
        "tp2": raw["TP2"], "tp3": raw["TP3"], "oil_temp": raw["Oil_temperature"],
        "motor_current": raw["Motor_current"],
        "compressor_state": state_array(raw["Motor_current"], raw["COMP"].round()),
    }).sort_values("event_time").reset_index(drop=True)
    print("Building minute features ...")
    feats = window_features(minute_aggregates(df))
    return feats[feats["n_60"] >= MIN_READINGS_60]


def alerts_from_flags(flag: pd.Series) -> list[dict]:
    """An alert fires on the SUSTAIN_MINUTES-th consecutive flagged minute, like the live consumer."""
    alerts, run_start, run_len, prev = [], None, 0, None
    for t, f in flag.items():
        consecutive = prev is not None and t - prev == pd.Timedelta(minutes=1)
        if f:
            run_start, run_len = (run_start, run_len + 1) if (consecutive and run_len) else (t, 1)
            if run_len == SUSTAIN_MINUTES:
                alerts.append({"start": run_start, "alert": t, "end": t})
            elif run_len > SUSTAIN_MINUTES:
                alerts[-1]["end"] = t
        else:
            run_start, run_len = None, 0
        prev = t
    return alerts


def evaluate(flag: pd.Series) -> dict:
    alerts = alerts_from_flags(flag)
    used, per_failure = set(), []
    for a, b in FAILURES:
        a, b = pd.Timestamp(a), pd.Timestamp(b)
        hits = [i for i, al in enumerate(alerts) if a - EARLY_WINDOW <= al["alert"] <= b]
        used |= set(hits)
        first = alerts[hits[0]]["alert"] if hits else None
        per_failure.append({
            "failure_start": str(a),
            "caught": bool(hits),
            "first_alert": str(first) if first is not None else None,
            "minutes_before_start": round((a - first).total_seconds() / 60) if first is not None else None,
        })
    return {
        "failures_caught": sum(p["caught"] for p in per_failure),
        "false_alarms": len(alerts) - len(used),
        "per_failure": per_failure,
    }


def main():
    feats = load_features()
    train = feats[feats.index < TRAIN_END]
    train = train[train["duty_60"] < CLEAN_DUTY_60]
    test = feats[feats.index >= TRAIN_END]
    print(f"Training minutes: {len(train):,} (Feb-Mar, cleaned)   Test minutes: {len(test):,} (Apr-Aug)")

    scaler = StandardScaler().fit(train[MODEL_FEATURES])
    model = IsolationForest(n_estimators=200, max_samples=2048, random_state=42, n_jobs=-1)
    model.fit(scaler.transform(train[MODEL_FEATURES]))

    def smoothed_scores(frame):
        raw = pd.Series(-model.score_samples(scaler.transform(frame[MODEL_FEATURES])), index=frame.index)
        return raw.rolling(f"{SMOOTH_MINUTES}min").median()

    threshold = float(smoothed_scores(train).quantile(THRESHOLD_QUANTILE))
    test_scores = smoothed_scores(test)

    model_eval = evaluate(test_scores > threshold)
    rule_eval = evaluate((test["duty_10"] >= RULE_DUTY) & (test["oil_10"] >= RULE_OIL))

    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    joblib.dump({
        "model": model, "scaler": scaler, "features": MODEL_FEATURES, "threshold": threshold,
        "smooth_minutes": SMOOTH_MINUTES, "sustain_minutes": SUSTAIN_MINUTES,
    }, ARTIFACTS / "anomaly_model.joblib", compress=3)

    evaluation = {
        "test_period": "2020-04-01 to 2020-09-01 (never seen in training)",
        "how_judged": (f"An alert fires after {SUSTAIN_MINUTES} consecutive flagged minutes. It catches a failure "
                       f"if it fires between 6 h before the logged start and the logged end. Any other alert "
                       f"is a false alarm."),
        "threshold": round(threshold, 4),
        "rule": rule_eval,
        "model": model_eval,
    }
    (ARTIFACTS / "evaluation.json").write_text(json.dumps(evaluation, indent=2))

    print(f"\nThreshold (99.5th pct of training scores): {threshold:.3f}")
    print(f"{'':8}{'caught':>8}{'false alarms':>15}   first alert vs logged start (min, + = earlier)")
    for name, ev in [("Rule", rule_eval), ("Model", model_eval)]:
        leads = [p["minutes_before_start"] for p in ev["per_failure"]]
        print(f"{name:8}{ev['failures_caught']:>6}/4{ev['false_alarms']:>15}   {leads}")
    print(f"\nSaved {ARTIFACTS / 'anomaly_model.joblib'} and evaluation.json")


if __name__ == "__main__":
    main()
