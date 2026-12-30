"""Part 3 (Adarsh): SQLite warehouse (simulates BigQuery raw/refined/mart/audit layers).

Includes SQL window-function deduplication, idempotent UPSERT (MERGE equivalent),
indexes (partitioning/clustering equivalent), and trip lifecycle reconstruction.
"""

import json
import sqlite3
from datetime import datetime
from pathlib import Path
import pandas as pd

DB_PATH = Path("database/citypulse.db")
SOURCE_DIR = Path("source_data")
CURATED_DIR = Path("storage/curated")
QUARANTINE_DIR = Path("storage/quarantine")

STAGE_RANK = {
    "BOOKED": 1,
    "DRIVER_ASSIGNED": 2,
    "ARRIVED": 3,
    "STARTED": 4,
    "COMPLETED": 5,
    "CANCELLED": 5,
}


def get_conn(db_path: Path = DB_PATH) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return sqlite3.connect(db_path)


def init_tables(conn: sqlite3.Connection):
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS refined_trips (
        trip_id TEXT PRIMARY KEY,
        event_date TEXT,
        vehicle_id TEXT,
        driver_id TEXT,
        pickup_zone TEXT,
        drop_zone TEXT,
        booking_channel TEXT,
        fare_amount REAL,
        final_status TEXT,
        final_rank INTEGER,
        cancellation_stage TEXT,
        booked_time TEXT,
        arrived_time TEXT,
        started_time TEXT,
        completed_time TEXT,
        pickup_wait_min REAL,
        trip_duration_min REAL,
        last_event_time TEXT,
        last_event_id TEXT
    );

    CREATE TABLE IF NOT EXISTS audit_rejected_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        topic TEXT,
        event_id TEXT,
        reason_code TEXT,
        raw TEXT,
        logged_at TEXT
    );

    CREATE TABLE IF NOT EXISTS audit_pipeline_runs (
        run_id INTEGER PRIMARY KEY AUTOINCREMENT,
        stage TEXT,
        status TEXT,
        row_count INTEGER,
        notes TEXT,
        run_at TEXT
    );
    """)
    conn.commit()


def reconstruct_trips(events_df: pd.DataFrame):
    """Build one clean lifecycle row per trip; flag impossible event sequences."""
    trips = []
    impossible = []

    if events_df.empty:
        return pd.DataFrame(), impossible

    df = events_df.copy()
    df["stage_rank"] = df["event_type"].map(STAGE_RANK).fillna(0).astype(int)
    # Sort once globally: deterministic tie-breaker (event_time, sequence_no, event_id)
    df = df.sort_values(["trip_id", "stage_rank", "event_time", "sequence_no", "event_id"])

    for trip_id, grp in df.groupby("trip_id", sort=False):
        times = dict(zip(grp["event_type"], grp["event_time"]))
        # Check impossible sequence: COMPLETED before STARTED
        if "COMPLETED" in times and "STARTED" in times:
            if datetime.fromisoformat(times["COMPLETED"]) < datetime.fromisoformat(times["STARTED"]):
                impossible.append({
                    "topic": "trip_lifecycle",
                    "event_id": grp.iloc[-1]["event_id"],
                    "reason_code": "IMPOSSIBLE_SEQUENCE_COMPLETED_BEFORE_STARTED",
                    "raw": f"trip_id={trip_id}",
                })
                continue

        # Last row has highest (stage_rank, event_time, sequence_no, event_id)
        winner = grp.iloc[-1]
        booked_dt = datetime.fromisoformat(times["BOOKED"]) if "BOOKED" in times else None
        arrived_dt = datetime.fromisoformat(times["ARRIVED"]) if "ARRIVED" in times else None
        started_dt = datetime.fromisoformat(times["STARTED"]) if "STARTED" in times else None
        completed_dt = datetime.fromisoformat(times["COMPLETED"]) if "COMPLETED" in times else None

        wait_min = round((arrived_dt - booked_dt).total_seconds() / 60.0, 2) if (booked_dt and arrived_dt) else None
        dur_min = round((completed_dt - started_dt).total_seconds() / 60.0, 2) if (started_dt and completed_dt) else None

        cancel_stage = None
        if winner["event_type"] == "CANCELLED":
            non_cancel = grp[grp["event_type"] != "CANCELLED"]
            cancel_stage = non_cancel.iloc[-1]["event_type"] if not non_cancel.empty else "BOOKED"

        base_dt = booked_dt or datetime.fromisoformat(winner["event_time"])
        trips.append({
            "trip_id": trip_id,
            "event_date": base_dt.strftime("%Y-%m-%d"),
            "vehicle_id": winner["vehicle_id"],
            "driver_id": winner["driver_id"],
            "pickup_zone": winner["pickup_zone"],
            "drop_zone": winner["drop_zone"],
            "booking_channel": winner["booking_channel"],
            "fare_amount": float(winner["fare_amount"]),
            "final_status": winner["event_type"],
            "final_rank": int(winner["stage_rank"]),
            "cancellation_stage": cancel_stage,
            "booked_time": times.get("BOOKED"),
            "arrived_time": times.get("ARRIVED"),
            "started_time": times.get("STARTED"),
            "completed_time": times.get("COMPLETED"),
            "pickup_wait_min": wait_min,
            "trip_duration_min": dur_min,
            "last_event_time": winner["event_time"],
            "last_event_id": winner["event_id"],
        })

    return pd.DataFrame(trips), impossible


def upsert_refined_trips(conn: sqlite3.Connection, trips_df: pd.DataFrame):
    """Idempotent MERGE equivalent: only overwrite if incoming event is newer/higher rank."""
    sql = """
    INSERT INTO refined_trips (
        trip_id, event_date, vehicle_id, driver_id, pickup_zone, drop_zone,
        booking_channel, fare_amount, final_status, final_rank, cancellation_stage,
        booked_time, arrived_time, started_time, completed_time,
        pickup_wait_min, trip_duration_min, last_event_time, last_event_id
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trip_id) DO UPDATE SET
        final_status = CASE WHEN excluded.final_rank >= refined_trips.final_rank AND excluded.last_event_time >= refined_trips.last_event_time
                            THEN excluded.final_status ELSE refined_trips.final_status END,
        final_rank = MAX(refined_trips.final_rank, excluded.final_rank),
        cancellation_stage = COALESCE(excluded.cancellation_stage, refined_trips.cancellation_stage),
        arrived_time = COALESCE(excluded.arrived_time, refined_trips.arrived_time),
        started_time = COALESCE(excluded.started_time, refined_trips.started_time),
        completed_time = COALESCE(excluded.completed_time, refined_trips.completed_time),
        pickup_wait_min = COALESCE(excluded.pickup_wait_min, refined_trips.pickup_wait_min),
        trip_duration_min = COALESCE(excluded.trip_duration_min, refined_trips.trip_duration_min),
        last_event_time = CASE WHEN excluded.last_event_time >= refined_trips.last_event_time
                               THEN excluded.last_event_time ELSE refined_trips.last_event_time END,
        last_event_id = CASE WHEN excluded.last_event_time >= refined_trips.last_event_time
                             THEN excluded.last_event_id ELSE refined_trips.last_event_id END
    """
    rows = trips_df.where(pd.notnull(trips_df), None).values.tolist()
    conn.executemany(sql, rows)
    conn.commit()


def build_warehouse(db_path: Path = DB_PATH):
    conn = get_conn(db_path)
    init_tables(conn)
    now = datetime.now().isoformat(timespec="seconds")

    # 1. Raw tables
    pd.read_csv(SOURCE_DIR / "trips.csv").to_sql("raw_trips", conn, if_exists="replace", index=False)
    pd.read_csv(SOURCE_DIR / "payments.csv").to_sql("raw_payments", conn, if_exists="replace", index=False)
    pd.read_csv(SOURCE_DIR / "vehicles.csv").to_sql("raw_vehicles", conn, if_exists="replace", index=False)
    pd.read_csv(SOURCE_DIR / "drivers.csv").to_sql("raw_drivers", conn, if_exists="replace", index=False)
    pd.read_csv(SOURCE_DIR / "service_incidents.csv").to_sql("raw_incidents", conn, if_exists="replace", index=False)

    # 2. Refined stream events & GPS (with partition-like event_date column)
    trip_ev_df = pd.read_csv(CURATED_DIR / "curated_trip_events.csv")
    trip_ev_df["event_date"] = trip_ev_df["event_time"].str[:10]
    trip_ev_df.to_sql("refined_trip_events", conn, if_exists="replace", index=False)

    gps_df = pd.read_csv(CURATED_DIR / "curated_gps_events.csv")
    gps_df["event_date"] = gps_df["event_time"].str[:10]
    gps_df.to_sql("refined_gps", conn, if_exists="replace", index=False)

    pd.read_csv(CURATED_DIR / "demand_5min_windows.csv").to_sql("mart_demand_5min", conn, if_exists="replace", index=False)

    # 3. Deduplicate payments using SQL window function (ROW_NUMBER)
    conn.execute("DROP TABLE IF EXISTS refined_payments")
    conn.execute("""
    CREATE TABLE refined_payments AS
    SELECT payment_id, trip_id, payment_time, substr(payment_time, 1, 10) AS event_date,
           amount, payment_status, payment_method, transaction_reference
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY payment_id ORDER BY payment_time DESC) AS rn
        FROM raw_payments
    )
    WHERE rn = 1
    """)

    # 4. Reconstruct trip lifecycle & idempotent UPSERT into refined_trips
    trips_df, impossible = reconstruct_trips(trip_ev_df)
    conn.execute("DELETE FROM refined_trips")
    upsert_refined_trips(conn, trips_df)

    # 5. Create indexes (local equivalent of BigQuery partitioning & clustering)
    conn.executescript("""
    CREATE INDEX IF NOT EXISTS idx_trips_date_zone ON refined_trips(event_date, pickup_zone);
    CREATE INDEX IF NOT EXISTS idx_gps_date_vehicle ON refined_gps(event_date, vehicle_id);
    CREATE INDEX IF NOT EXISTS idx_pay_trip ON refined_payments(trip_id);
    """)

    # 6. Audit rejected events (quarantine + impossible sequences)
    quarantine = json.loads((QUARANTINE_DIR / "rejected_events.json").read_text())
    all_rejected = quarantine + impossible
    conn.execute("DELETE FROM audit_rejected_events")
    conn.executemany(
        "INSERT INTO audit_rejected_events (topic, event_id, reason_code, raw, logged_at) VALUES (?, ?, ?, ?, ?)",
        [(r["topic"], r.get("event_id"), r["reason_code"], r["raw"], now) for r in all_rejected],
    )

    conn.execute(
        "INSERT INTO audit_pipeline_runs (stage, status, row_count, notes, run_at) VALUES (?, ?, ?, ?, ?)",
        ("warehouse_build", "SUCCESS", len(trips_df), f"impossible_flagged={len(impossible)}", now),
    )
    conn.commit()
    conn.close()
    print(f"Warehouse ready at '{db_path}': refined_trips={len(trips_df)}, gps={len(gps_df)}, impossible={len(impossible)}")


if __name__ == "__main__":
    build_warehouse()
