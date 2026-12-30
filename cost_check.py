"""Part 5 (Srawan): Query cost & scan comparison (SQLite equivalent of BigQuery partitioning/clustering)."""

import sqlite3
import time
from pathlib import Path
import pandas as pd

DB_PATH = Path("database/citypulse.db")
OUT_CSV = Path("output/cost_comparison.csv")


def measure_query(conn: sqlite3.Connection, label: str, sql: str):
    plan = " | ".join(r[3] for r in conn.execute(f"EXPLAIN QUERY PLAN {sql}").fetchall())
    t0 = time.perf_counter()
    rows = conn.execute(sql).fetchall()
    ms = round((time.perf_counter() - t0) * 1000.0, 3)
    return {"query": label, "rows_returned": len(rows), "time_ms": ms, "query_plan": plan}


def run_cost_check(db_path: Path = DB_PATH):
    OUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)

    total_trips = conn.execute("SELECT COUNT(*) FROM refined_trips").fetchone()[0]
    avg_row_bytes = 220  # rough estimate of one refined_trips row in bytes

    # 1. Broad full scan (no date/zone filter)
    broad = measure_query(
        conn,
        "Full Table Scan (all dates & zones)",
        "SELECT COUNT(*), ROUND(SUM(fare_amount), 2) FROM refined_trips",
    )
    broad["est_rows_scanned"] = total_trips
    broad["est_kb_scanned"] = round(total_trips * avg_row_bytes / 1024.0, 2)

    # 2. Partition + Cluster filtered query (uses idx_trips_date_zone)
    indexed = measure_query(
        conn,
        "Date + Zone Filtered (composite index)",
        "SELECT COUNT(*), ROUND(SUM(fare_amount), 2) FROM refined_trips WHERE event_date = '2026-12-28' AND pickup_zone = 'Downtown'",
    )
    matched = conn.execute(
        "SELECT COUNT(*) FROM refined_trips WHERE event_date = '2026-12-28' AND pickup_zone = 'Downtown'"
    ).fetchone()[0]
    indexed["est_rows_scanned"] = matched
    indexed["est_kb_scanned"] = round(matched * avg_row_bytes / 1024.0, 2)

    conn.close()
    df = pd.DataFrame([broad, indexed])
    df.to_csv(OUT_CSV, index=False)
    print("\nCost / Scan Comparison:")
    print(df[["query", "est_rows_scanned", "est_kb_scanned", "time_ms", "query_plan"]].to_string(index=False))
    return df


if __name__ == "__main__":
    run_cost_check()
