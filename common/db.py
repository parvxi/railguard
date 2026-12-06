"""Shared database helpers for the RailGuard consumers."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv

load_dotenv()

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_FILE = ROOT / "db" / "schema.sql"

# Order matters: it must match the INSERT statement built from it.
READING_COLUMNS = [
    "event_id", "event_time", "ingest_time", "unit_id", "compressor_state",
    "tp2", "tp3", "h1", "dv_pressure", "reservoirs", "oil_temp", "motor_current",
    "comp", "dv_electric", "towers", "mpg", "lps", "pressure_switch", "oil_level", "caudal_impulses",
]


def connect() -> psycopg.Connection:
    url = os.getenv("DATABASE_URL")
    if not url:
        raise SystemExit("DATABASE_URL is not set. Copy .env.example to .env and fill it in.")
    # prepare_threshold=None keeps it compatible with Supabase's connection pooler.
    return psycopg.connect(url, connect_timeout=10, prepare_threshold=None)


def ensure_schema(conn: psycopg.Connection) -> None:
    """Create the tables if they don't exist yet."""
    with conn.cursor() as cur:
        cur.execute(SCHEMA_FILE.read_text())
    conn.commit()
