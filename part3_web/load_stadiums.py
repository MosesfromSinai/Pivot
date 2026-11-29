"""Load data/stadiums.csv into the stadiums table (creates it if missing, replaces rows).
Run from the repo root: python part3_web/load_stadiums.py"""
import csv
import os

from db import get_connection

CSV_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "stadiums.csv")

CREATE = """
CREATE TABLE IF NOT EXISTS stadiums (
    team    VARCHAR(8) PRIMARY KEY,
    stadium VARCHAR(64),
    city    VARCHAR(64),
    lat     DOUBLE,
    lon     DOUBLE,
    surface VARCHAR(16),
    roof    VARCHAR(16)
)
"""

INSERT = (
    "INSERT INTO stadiums (team, stadium, city, lat, lon, surface, roof)"
    " VALUES (%s, %s, %s, %s, %s, %s, %s)"
)


def read_rows():
    with open(CSV_PATH, newline="", encoding="utf-8") as f:
        return [
            (r["team"], r["stadium"], r["city"], float(r["lat"]), float(r["lon"]),
             r["surface"], r["roof"])
            for r in csv.DictReader(f)
        ]


def main():
    rows = read_rows()
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE)
            cur.execute("DELETE FROM stadiums")
            cur.executemany(INSERT, rows)
        conn.commit()
    finally:
        conn.close()
    print(f"Loaded {len(rows)} stadiums")


if __name__ == "__main__":
    main()
