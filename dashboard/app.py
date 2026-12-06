"""
RailGuard dashboard (Part 5).

Reads the tables written by the consumers and refreshes itself every few seconds.
Visual language: see DESIGN.md (a railway signal box, not a generic SaaS dashboard).

Run locally:   streamlit run dashboard/app.py
Deployed:      Streamlit Community Cloud, with DATABASE_URL set in the app's Secrets.
"""

from __future__ import annotations

import html
import json
import os
from pathlib import Path
from datetime import datetime, timedelta

import pandas as pd
import plotly.graph_objects as go
import psycopg
import streamlit as st

st.set_page_config(page_title="RailGuard: compressor health", page_icon="🚆", layout="wide",
                   initial_sidebar_state="collapsed")

# ---------- design tokens (mirrors DESIGN.md) ----------
PAGE, INK, INK2, RULE = "#F3F5F6", "#17262E", "#5B6B74", "#D5DCE0"
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"          # data series, fixed order
GOOD, WARN, CRIT = "#0aac23", "#fbb315", "#dc3c3d"            # status only, always with a label
STATE_COLORS = {"off": BLUE, "loading": ORANGE, "offload": AQUA}
STATE_LABELS = {"off": "Off", "loading": "Pumping", "offload": "Idling"}
LEAK_DUTY, LEAK_OIL_C = 0.80, 72.0                             # same thresholds as the health monitor
REFRESH_SECONDS = 3
EVALUATION_FILE = Path(__file__).resolve().parents[1] / "model" / "artifacts" / "evaluation.json"
SERIOUS = "#f18a59"                                           # status: model early warning
WINDOWS = {"30 min": 30, "1 h": 60, "2 h": 120, "6 h": 360}

CSS = f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Barlow:wght@400;500;600&family=Barlow+Semi+Condensed:wght@500;600;700&display=swap');

.stApp {{ background: {PAGE}; color: {INK}; font-family: 'Barlow', sans-serif; }}
.stApp p, .stApp li, .stApp label, .stApp input {{ font-family: 'Barlow', sans-serif; }}
[data-testid="stHeader"] {{ background: transparent; }}
[data-testid="stToolbar"], [data-testid="stSidebarCollapsedControl"] {{ display: none; }}
.block-container {{ max-width: 1320px; padding-top: 1.6rem; padding-bottom: 3rem; }}
.rg-num {{ font-variant-numeric: tabular-nums; }}
/* keep the page steady while it refreshes (Streamlit fades "stale" elements by default) */
[data-testid="stElementContainer"][data-stale="true"], [data-stale="true"] {{
  opacity: 1 !important; filter: none !important; transition: none !important; }}

/* top bar */
.stApp .rg-brand {{ font-family: 'Barlow Semi Condensed', sans-serif; font-weight: 700; font-size: 2rem;
             letter-spacing: -0.01em; line-height: 1; margin: 0; color: {INK}; }}
.rg-sub {{ color: {INK2}; font-size: 1rem; margin-top: 4px; }}
.rg-live {{ display: flex; justify-content: flex-end; margin-top: 10px; align-items: center; gap: 8px; color: {INK2}; font-size: 0.95rem; }}
.rg-live b {{ color: {INK}; font-weight: 600; }}
.rg-dot {{ width: 9px; height: 9px; border-radius: 50%; background: {GOOD}; animation: rg-blink 2s infinite; }}
@keyframes rg-blink {{ 50% {{ opacity: .35; }} }}

/* signal box: the one dark, memorable element */
.rg-box {{ display: flex; gap: 32px; align-items: stretch; background: {INK}; color: #EAF0F2;
           border-radius: 14px; padding: 26px 30px; margin: 8px 0 8px; flex-wrap: wrap; }}
.rg-head {{ background: #0F1A20; border-radius: 40px; padding: 14px 12px; display: flex; flex-direction: column;
            gap: 12px; align-self: center; box-shadow: inset 0 0 0 2px #24353E; }}
.rg-lamp {{ width: 44px; height: 44px; border-radius: 50%; background: #26343B;
            box-shadow: inset 0 3px 6px rgba(0,0,0,.55); position: relative; }}
.rg-lamp::before {{ content: ""; position: absolute; left: -5px; right: -5px; top: -6px; height: 14px;
                    border-radius: 14px 14px 0 0; background: #0F1A20; }}   /* lamp hood */
.rg-lamp.on {{ box-shadow: 0 0 18px 4px var(--c), inset 0 -4px 8px rgba(0,0,0,.25); background: var(--c); }}
.rg-lamp.on.pulse {{ animation: rg-pulse 1.6s ease-in-out infinite; }}
@keyframes rg-pulse {{ 50% {{ box-shadow: 0 0 6px 1px var(--c), inset 0 -4px 8px rgba(0,0,0,.25); }} }}
@media (prefers-reduced-motion: reduce) {{ .rg-lamp.on.pulse, .rg-dot {{ animation: none; }} }}

.rg-verdict {{ flex: 1; min-width: 280px; display: flex; flex-direction: column; justify-content: center; }}
.stApp .rg-status {{ font-family: 'Barlow Semi Condensed', sans-serif; font-weight: 700; font-size: 2.4rem;
              line-height: 1.05; margin: 0; color: #FFFFFF; }}
.rg-status-tag {{ display: inline-block; font-size: .9rem; font-weight: 600; padding: 2px 10px; border-radius: 4px;
                  margin-bottom: 10px; color: #0F1A20; background: var(--c); width: fit-content; }}
.stApp .rg-explain {{ max-width: 62ch; color: #C5D1D6; font-size: 1.05rem; line-height: 1.5; margin: 8px 0 18px; }}
.rg-gauges {{ display: flex; gap: 34px; flex-wrap: wrap; border-top: 1px solid #2C3E47; padding-top: 14px; }}
.rg-gauge span {{ display: block; color: #93A4AC; font-size: .9rem; }}
.rg-gauge b {{ font-family: 'Barlow Semi Condensed', sans-serif; font-weight: 600; font-size: 1.75rem;
               color: #FFFFFF; font-variant-numeric: tabular-nums; }}
.rg-gauge b.alarm {{ color: #FF8E8E; }}

/* section headings: a rule and a plain title, no cards */
.rg-section {{ border-top: 1px solid {RULE}; padding-top: 14px; margin-top: 18px; }}
.rg-section h3 {{ font-family: 'Barlow Semi Condensed', sans-serif; font-weight: 600; font-size: 1.25rem;
                  margin: 0; color: {INK}; padding: 0; }}
.rg-section p {{ color: {INK2}; margin: 2px 0 0; font-size: .95rem; max-width: 75ch; }}

/* event log */
.rg-log {{ list-style: none; padding: 0; margin: 8px 0 0; }}
.rg-log li {{ display: grid; grid-template-columns: 14px 1fr; gap: 10px; padding: 10px 0;
              border-bottom: 1px solid {RULE}; }}
.rg-log i {{ width: 10px; height: 10px; border-radius: 50%; margin-top: 7px; background: var(--c); }}
.rg-log b {{ font-weight: 600; }}
.rg-log time {{ color: {INK2}; margin-left: 8px; font-variant-numeric: tabular-nums; }}
.rg-log div div {{ color: {INK2}; font-size: .95rem; }}

/* rule vs model comparison */
.rg-compare {{ width: 100%; border-collapse: collapse; margin-top: 10px; font-variant-numeric: tabular-nums; }}
.rg-compare th, .rg-compare td {{ text-align: left; padding: 9px 10px 9px 0; border-bottom: 1px solid {RULE}; }}
.rg-compare th {{ color: {INK2}; font-weight: 500; }}
.rg-compare td:first-child {{ color: {INK2}; }}
.rg-note {{ color: {INK2}; font-size: .95rem; max-width: 75ch; margin-top: 10px; }}

/* pipeline drawn as a metro line */
.rg-line {{ display: flex; justify-content: space-between; position: relative; margin: 22px 6px 6px; gap: 8px; }}
.rg-line::before {{ content: ""; position: absolute; left: 8px; right: 8px; top: 7px; height: 4px;
                    background: {INK}; border-radius: 2px; }}
.rg-stop {{ position: relative; text-align: left; flex: 1; }}
.rg-stop:last-child {{ text-align: right; }}
.rg-stop::before {{ content: ""; display: block; width: 18px; height: 18px; border-radius: 50%; background: {PAGE};
                    border: 4px solid {INK}; box-sizing: border-box; margin-bottom: 10px; }}
.rg-stop:last-child::before {{ margin-left: auto; }}
.rg-stop b {{ display: block; font-weight: 600; }}
.rg-stop span {{ color: {INK2}; font-size: .9rem; font-variant-numeric: tabular-nums; }}
@media (max-width: 760px) {{ .rg-line {{ flex-direction: column; }} .rg-line::before {{ display: none; }}
                             .rg-stop:last-child {{ text-align: left; }} .rg-stop:last-child::before {{ margin-left: 0; }} }}
</style>
"""

STATUS = {
    "NORMAL": dict(lamp="green", label="Normal operation", color=GOOD,
                   explain="The compressor pumps in short bursts and rests in between, as a healthy unit should. "
                           "Duty cycle is {duty} over the last 10 minutes."),
    "WARNING": dict(lamp="amber", label="High duty cycle", color=WARN,
                    explain="The compressor has been pumping for {duty} of the last 10 minutes. "
                            "That is above normal. Watch for an air leak."),
    "AIR_LEAK": dict(lamp="red", label="Air leak suspected", color=CRIT,
                     explain="The compressor has been pumping for {duty} of the last 10 minutes and the oil is at "
                             "{oil}. It cannot hold pressure, which points to an air leak. Flagged at {since}."),
}


# ---------- database ----------
def database_url() -> str | None:
    try:
        return st.secrets["DATABASE_URL"]          # Streamlit Cloud
    except Exception:
        from dotenv import load_dotenv             # local run: read .env
        load_dotenv()
        return os.getenv("DATABASE_URL")


@st.cache_resource
def get_conn():
    # prepare_threshold=None keeps it compatible with Supabase's connection pooler.
    return psycopg.connect(database_url(), autocommit=True, connect_timeout=10, prepare_threshold=None)


def query(sql: str, params=None) -> pd.DataFrame:
    for attempt in range(2):
        try:
            with get_conn().cursor() as cur:
                cur.execute(sql, params)
                cols = [d.name for d in cur.description]
                return pd.DataFrame(cur.fetchall(), columns=cols)
        except psycopg.OperationalError:
            get_conn.clear()                       # stale connection: drop it and reconnect once
            if attempt:
                raise


# ---------- charts ----------
def style(fig: go.Figure, height: int = 300) -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=8, r=12, t=30, b=8),
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Barlow, sans-serif", size=13, color=INK2),
        hovermode="x unified",
        hoverlabel=dict(bgcolor="#FFFFFF", bordercolor=RULE, font=dict(family="Barlow, sans-serif", color=INK)),
        legend=dict(orientation="h", yanchor="bottom", y=1.0, xanchor="left", x=0, title=None,
                    font=dict(color=INK)),
        xaxis=dict(title=None, showgrid=False, linecolor=RULE, tickcolor=RULE, automargin=True),
        yaxis=dict(gridcolor=RULE, gridwidth=1, zeroline=False, title=None, automargin=True),
    )
    return fig


def leak_periods(health: pd.DataFrame) -> list[tuple]:
    periods, start, prev = [], None, None
    for t, status in zip(health["window_end"], health["status"]):
        if status == "AIR_LEAK" and start is None:
            start = t
        if status != "AIR_LEAK" and start is not None:
            periods.append((start, prev))
            start = None
        prev = t
    if start is not None:
        periods.append((start, prev))
    return periods


def duty_chart(health: pd.DataFrame) -> go.Figure:
    fig = go.Figure(go.Scatter(
        x=health["window_end"], y=health["loading_share"] * 100, mode="lines", name="Duty cycle",
        line=dict(color=BLUE, width=2), fill="tozeroy", fillcolor="rgba(37,125,224,0.08)",
        hovertemplate="Duty cycle %{y:.0f}%<extra></extra>", showlegend=False,
    ))
    for i, (a, b) in enumerate(leak_periods(health)):
        fig.add_vrect(x0=a, x1=b, fillcolor=CRIT, opacity=0.10, line_width=0)
        fig.add_vline(x=a, line_color=CRIT, line_width=2)
        if i == 0:
            fig.add_annotation(x=a, y=112, text=f"Leak flagged {a:%H:%M}", showarrow=False, xanchor="left",
                               xshift=6, font=dict(color=CRIT, size=13))
    fig.add_hline(y=LEAK_DUTY * 100, line_dash="dot", line_color=INK2, line_width=1,
                  annotation_text="Alert level 80%", annotation_position="bottom right",
                  annotation_font=dict(color=INK2, size=12))
    fig.update_yaxes(range=[0, 118], tickvals=[0, 25, 50, 75, 100], ticktext=["0%", "25%", "50%", "75%", "100%"])
    return style(fig, 300)


def pressure_chart(readings: pd.DataFrame) -> go.Figure:
    fig = go.Figure()
    for col, name, color in [("tp2", "TP2, at the compressor", BLUE), ("tp3", "TP3, at the pneumatic panel", ORANGE)]:
        fig.add_trace(go.Scatter(x=readings["event_time"], y=readings[col], mode="lines", name=name,
                                 line=dict(color=color, width=1.6),
                                 hovertemplate=f"{name.split(',')[0]} %{{y:.2f}} bar<extra></extra>"))
    fig.update_yaxes(ticksuffix=" bar")
    return style(fig)


def oil_chart(readings: pd.DataFrame) -> go.Figure:
    fig = go.Figure(go.Scatter(x=readings["event_time"], y=readings["oil_temp"], mode="lines", name="Oil",
                               line=dict(color=BLUE, width=2), showlegend=False,
                               hovertemplate="Oil %{y:.1f} °C<extra></extra>"))
    fig.add_hline(y=LEAK_OIL_C, line_dash="dot", line_color=INK2, line_width=1,
                  annotation_text="Alert level 72 °C", annotation_position="bottom right",
                  annotation_font=dict(color=INK2, size=12))
    fig.update_yaxes(ticksuffix=" °C")
    return style(fig)


def anomaly_chart(anom: pd.DataFrame, health: pd.DataFrame) -> go.Figure:
    thr = float(anom["threshold"].iloc[-1])
    fig = go.Figure(go.Scatter(x=anom["minute"], y=anom["smoothed_score"], mode="lines", name="Anomaly score",
                               line=dict(color=BLUE, width=2), showlegend=False,
                               hovertemplate="Score %{y:.3f}<extra></extra>"))
    fig.add_hline(y=thr, line_dash="dot", line_color=INK2, line_width=1,
                  annotation_text=f"Model threshold {thr:.3f}", annotation_position="bottom right",
                  annotation_font=dict(color=INK2, size=12))
    flagged = anom[anom["minutes_over"] >= 15]
    if not flagged.empty:
        first = flagged["minute"].iloc[0]
        fig.add_vline(x=first, line_color=SERIOUS, line_width=2)
        fig.add_annotation(x=first, y=1.06, yref="paper", text=f"Model alert {first:%H:%M}", showarrow=False,
                           xanchor="left", xshift=6, font=dict(color="#B5582A", size=13))
    leaks = leak_periods(health) if not health.empty else []
    if leaks:
        fig.add_vline(x=leaks[0][0], line_color=CRIT, line_width=2, line_dash="dash")
        fig.add_annotation(x=leaks[0][0], y=0.92, yref="paper", text=f"Rule alert {leaks[0][0]:%H:%M}",
                           showarrow=False, xanchor="right", xshift=-6, font=dict(color=CRIT, size=13))
    return style(fig, 280)


def comparison_html() -> str:
    try:
        ev = json.loads(EVALUATION_FILE.read_text())
    except (OSError, ValueError):
        return "<p class='rg-note'>Run <code>python model/train.py</code> to create the evaluation.</p>"

    def july(e):
        lead = e["per_failure"][3]["minutes_before_start"]
        return f"{lead} min before the log" if lead and lead > 0 else f"{-lead} min after the log start"

    rule, model = ev["rule"], ev["model"]
    rows = [
        ("Logged air leaks caught (Apr to Aug)", f"{rule['failures_caught']} of 4", f"{model['failures_caught']} of 4"),
        ("False alarms (Apr to Aug)", rule["false_alarms"], model["false_alarms"]),
        ("15 July leak flagged", july(rule), july(model)),
        ("Learned from", "Thresholds set by looking at the data", "Feb to Mar only, no failure labels"),
    ]
    body = "".join(f"<tr><td>{a}</td><td>{b}</td><td>{c}</td></tr>" for a, b, c in rows)
    return (f"<table class='rg-compare'><tr><th></th><th>Rule (health monitor)</th><th>Model (Isolation Forest)</th></tr>"
            f"{body}</table><p class='rg-note'>The rule is stricter and confirms leaks; the model is noisier but can "
            f"notice a leak developing before the compressor is pumping flat out. Used together, the model is an "
            f"early warning and the rule is the confirmation. Each alert counts after 15 minutes in a row.</p>")


def mix_chart(readings: pd.DataFrame) -> go.Figure:
    df = readings.assign(bucket=readings["event_time"].dt.floor("10min"))
    mix = pd.crosstab(df["bucket"], df["compressor_state"], normalize="index") * 100
    fig = go.Figure()
    for state in ["off", "loading", "offload"]:               # fixed order, fixed colours
        if state in mix:
            fig.add_trace(go.Bar(x=mix.index, y=mix[state], name=STATE_LABELS[state],
                                 marker=dict(color=STATE_COLORS[state], line=dict(color=PAGE, width=2)),
                                 hovertemplate=f"{STATE_LABELS[state]} %{{y:.0f}}%<extra></extra>"))
    fig.update_layout(barmode="stack", bargap=0.18, legend_traceorder="normal")
    fig.update_yaxes(range=[0, 100], tickvals=[0, 25, 50, 75, 100], ticktext=["0%", "25%", "50%", "75%", "100%"])
    return style(fig)


# ---------- html pieces ----------
def section(title: str, note: str | None = None):
    st.markdown(f"<div class='rg-section'><h3>{title}</h3>{f'<p>{note}</p>' if note else ''}</div>",
                unsafe_allow_html=True)


def signal_box(status: str, duty: float | None, oil: float | None, since: str, totals) -> str:
    s = STATUS[status]
    lamps = "".join(
        f"<div class='rg-lamp {'on' + (' pulse' if status == 'AIR_LEAK' else '') if s['lamp'] == name else ''}' "
        f"style='--c:{color}' role='img' aria-label='{name} lamp {'lit' if s['lamp'] == name else 'off'}'></div>"
        for name, color in [("red", CRIT), ("amber", WARN), ("green", GOOD)]
    )
    duty_txt = f"{duty:.0%}" if duty is not None else "n/a"
    oil_txt = f"{oil:.1f} °C" if oil is not None else "n/a"
    explain = s["explain"].format(duty=duty_txt, oil=oil_txt, since=since)
    duty_alarm = "alarm" if duty is not None and duty >= LEAK_DUTY else ""
    oil_alarm = "alarm" if oil is not None and oil >= LEAK_OIL_C else ""
    return f"""
    <div class='rg-box'>
      <div class='rg-head'>{lamps}</div>
      <div class='rg-verdict'>
        <div class='rg-status'>{s["label"]}</div>
        <div class='rg-explain'>{explain}</div>
        <div class='rg-gauges'>
          <div class='rg-gauge'><span>Duty cycle, last 10 min</span><b class='{duty_alarm}'>{duty_txt}</b></div>
          <div class='rg-gauge'><span>Oil temperature</span><b class='{oil_alarm}'>{oil_txt}</b></div>
          <div class='rg-gauge'><span>Readings stored</span><b>{int(totals['readings']):,}</b></div>
          <div class='rg-gauge'><span>Kafka to database</span><b>{float(totals['latency_s'] or 0):.1f} s</b></div>
          <div class='rg-gauge'><span>Leak alerts raised</span><b>{int(totals['leak_alerts'])}</b></div>
        </div>
      </div>
    </div>"""


def event_log(alerts: pd.DataFrame) -> str:
    if alerts.empty:
        return ("<p style='color:#5B6B74;margin-top:10px'>No alerts in this replay yet. The health monitor raises "
                "one when the duty cycle stays above 80% with the oil over 72 °C.</p>")
    names = {"AIR_LEAK_SUSPECTED": ("Rule: air leak suspected", CRIT), "RECOVERED": ("Rule: back to normal", GOOD),
             "MODEL_ANOMALY": ("Model: early warning", SERIOUS), "MODEL_CLEARED": ("Model: back to normal", GOOD)}
    items = []
    for row in alerts.itertuples(index=False):
        label, color = names.get(row.alert_type, (row.alert_type, "#5B6B74"))
        items.append(f"<li><i style='--c:{color}'></i><div><b>{label}</b><time>{row.alert_time:%d %b, %H:%M}</time>"
                     f"<div>{html.escape(row.message)}</div></div></li>")
    return f"<ul class='rg-log'>{''.join(items)}</ul>"


def pipeline_line(totals) -> str:
    stops = [
        ("Replay", "MetroPT-3 sensor log, 5 readings/s"),
        ("Kafka", "topic railguard.apu.telemetry"),
        ("Storage writer", f"{int(totals['readings']):,} readings stored"),
        ("Health monitor", f"{int(totals['snapshots']):,} health snapshots"),
        ("Anomaly model", "scores every minute"),
        ("Dashboard", f"refreshes every {REFRESH_SECONDS} s"),
    ]
    return "<div class='rg-line'>" + "".join(
        f"<div class='rg-stop'><b>{a}</b><span>{b}</span></div>" for a, b in stops) + "</div>"


# ---------- page ----------
st.markdown(CSS, unsafe_allow_html=True)

if not database_url():
    st.error("DATABASE_URL is not set. Add it to .env to run locally, or to Secrets on Streamlit Cloud.")
    st.stop()

top_left, top_right = st.columns([3, 1], vertical_alignment="bottom")
with top_left:
    st.markdown("<div class='rg-brand'>RailGuard</div>"
                "<div class='rg-sub'>Air compressor health for train unit APU-1, Porto metro</div>",
                unsafe_allow_html=True)
with top_right:
    window_label = st.segmented_control("Time window", list(WINDOWS), default="2 h",
                                                 label_visibility="collapsed") or "2 h"
window = WINDOWS[window_label]


@st.fragment(run_every=f"{REFRESH_SECONDS}s")
def live():
    latest = query("SELECT event_time FROM apu_readings ORDER BY stored_at DESC LIMIT 1")
    if latest.empty:
        st.info("No readings yet. Start the producer and both consumers, and this page fills in on its own.")
        return
    now_sensor = pd.Timestamp(latest["event_time"].iloc[0])
    st.markdown(f"<div class='rg-live'><span class='rg-dot'></span>Live. Train clock reads "
                f"<b class='rg-num'>{now_sensor:%d %b %Y, %H:%M}</b></div>", unsafe_allow_html=True)
    since = now_sensor - timedelta(minutes=window)

    readings = query("SELECT event_time, tp2, tp3, oil_temp, motor_current, compressor_state "
                     "FROM apu_readings WHERE event_time > %s AND event_time <= %s ORDER BY event_time",
                     (since, now_sensor))
    health = query("SELECT window_end, loading_share, avg_oil_temp, status FROM apu_health "
                   "WHERE window_end > %s AND window_end <= %s ORDER BY window_end",
                   (since, now_sensor + timedelta(minutes=1)))
    totals = query("""
        SELECT (SELECT count(*) FROM apu_readings) AS readings,
               (SELECT count(*) FROM apu_health) AS snapshots,
               (SELECT count(*) FROM apu_alerts WHERE alert_type = 'AIR_LEAK_SUSPECTED') AS leak_alerts,
               to_regclass('apu_anomaly') IS NOT NULL AS has_anomaly,
               (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM stored_at - ingest_time))
                  FROM (SELECT stored_at, ingest_time FROM apu_readings ORDER BY stored_at DESC LIMIT 200) s
               ) AS latency_s
    """).iloc[0]
    alerts = query("SELECT alert_time, alert_type, message FROM apu_alerts ORDER BY alert_time DESC, created_at DESC LIMIT 8")
    has_anomaly = bool(totals["has_anomaly"])
    anom = query("SELECT minute, smoothed_score, threshold, is_anomaly, minutes_over FROM apu_anomaly "
                 "WHERE minute > %s AND minute <= %s ORDER BY minute",
                 (since, now_sensor + timedelta(minutes=1))) if has_anomaly else pd.DataFrame()

    # Verdict comes from the health monitor's newest snapshot (the derived result)
    status, duty, oil, flagged = "NORMAL", None, None, ""
    if not health.empty:
        last = health.iloc[-1]
        status, duty, oil = last["status"], float(last["loading_share"]), float(last["avg_oil_temp"])
        leaks = leak_periods(health)
        if status == "AIR_LEAK" and leaks:
            start = leaks[-1][0]
            mins = int((now_sensor - start).total_seconds() // 60)
            flagged = f"{start:%H:%M}, {mins} min ago on the train clock"
    st.markdown(signal_box(status, duty, oil, flagged or "the start of this window", totals),
                unsafe_allow_html=True)

    if readings.empty:
        st.info("No readings in this time window. Pick a longer window above.")
        return

    section("Duty cycle", "Share of the last 10 minutes the compressor spent pumping, computed live by the "
                          "health monitor. A healthy unit stays well below the alert level.")
    if health.empty:
        st.caption("Waiting for the health monitor's first snapshot.")
    else:
        st.plotly_chart(duty_chart(health), theme=None, config={"displayModeBar": False})

    section("Anomaly model", "A machine-learning model trained on two months of normal running scores how unusual "
                             "each minute looks. It never saw a failure. Higher means stranger.")
    if anom.empty:
        st.caption("No model scores yet. Start consumers/anomaly_detector.py; it needs about 30 minutes "
                   "of train-clock history before its first score.")
    else:
        st.plotly_chart(anomaly_chart(anom, health), theme=None, config={"displayModeBar": False})
    st.markdown(comparison_html(), unsafe_allow_html=True)

    left, right = st.columns(2, gap="large")
    with left:
        section("Air pressure", "A leak shows up as pressure that never settles while the compressor keeps pumping.")
        st.plotly_chart(pressure_chart(readings), theme=None, config={"displayModeBar": False})
    with right:
        section("Oil temperature", "Non-stop pumping heats the oil. The health monitor also checks this.")
        st.plotly_chart(oil_chart(readings), theme=None, config={"displayModeBar": False})

    left, right = st.columns(2, gap="large")
    with left:
        section("What the compressor was doing", "Share of each 10-minute block spent off, idling or pumping.")
        st.plotly_chart(mix_chart(readings), theme=None, config={"displayModeBar": False})
    with right:
        section("Event log", "Alerts from the rule and the anomaly model, published to Kafka and stored.")
        st.markdown(event_log(alerts), unsafe_allow_html=True)

    section("Pipeline", "How each reading reaches this page.")
    st.markdown(pipeline_line(totals), unsafe_allow_html=True)

    with st.expander("Show the latest readings as a table"):
        st.dataframe(readings.tail(50).iloc[::-1], hide_index=True, width="stretch")
    st.caption(f"Updated {datetime.now():%H:%M:%S}. Data: MetroPT-3, Veloso et al. (2022), UCI Machine Learning Repository.")


live()
