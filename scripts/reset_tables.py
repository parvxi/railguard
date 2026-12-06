"""
Empty all RailGuard tables in the database that DATABASE_URL points to (local or Supabase).
Use it before a clean demo so the dashboard starts from zero.

    python scripts/reset_tables.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.db import connect, ensure_schema

TABLES = ["apu_readings", "apu_health", "apu_alerts", "apu_anomaly"]


def main():
    conn = connect()
    ensure_schema(conn)
    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE {', '.join(TABLES)}")
    conn.commit()
    conn.close()
    print("Emptied: " + ", ".join(TABLES))


if __name__ == "__main__":
    main()
