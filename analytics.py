"""Part 4 (Zaid): Payment reconciliation, quality gate & 10 SQL analytics marts."""

import json
import sqlite3
from datetime import datetime
from pathlib import Path
import pandas as pd

DB_PATH = Path("database/citypulse.db")
CURATED_DIR = Path("storage/curated")
MAX_ORPHAN_PCT = 5.0  # Block trusted revenue mart if orphan payments exceed 5%


def run_reconciliation(conn: sqlite3.Connection, max_orphan_pct: float = MAX_ORPHAN_PCT):
    now = datetime.now().isoformat(timespec="seconds")

    trips = pd.read_sql_query("SELECT trip_id, event_date, pickup_zone, final_status, fare_amount FROM refined_trips", conn)
    raw_pay = pd.read_sql_query("SELECT payment_id, trip_id, amount FROM raw_payments", conn)
    dedup_pay = pd.read_sql_query("SELECT payment_id, trip_id, amount, payment_status FROM refined_payments", conn)

    dup_payment_count = len(raw_pay) - len(dedup_pay)

    # Identify orphan payments (trip_id not found in refined_trips)
    valid_trip_ids = set(trips["trip_id"])
    dedup_pay["is_orphan"] = ~dedup_pay["trip_id"].isin(valid_trip_ids)
    orphan_count = int(dedup_pay["is_orphan"].sum())
    orphan_pct = round((orphan_count / max(len(dedup_pay), 1)) * 100.0, 2)

    # Sum valid captured payments per trip
    pay_by_trip = (
        dedup_pay[~dedup_pay["is_orphan"]]
        .groupby("trip_id", as_index=False)["amount"]
        .sum()
        .rename(columns={"amount": "paid_amount"})
    )

    completed = trips[trips["final_status"] == "COMPLETED"].merge(pay_by_trip, on="trip_id", how="left")
    completed["paid_amount"] = completed["paid_amount"].fillna(0.0)

    def classify(row):
        fare = round(float(row["fare_amount"]), 2)
        paid = round(float(row["paid_amount"]), 2)
        if paid == 0:
            return "UNPAID"
        if abs(paid - fare) < 0.01:
            return "PAID"
        if paid < fare:
            return "PARTIALLY_PAID"
        return "OVERPAID"

    completed["recon_status"] = completed.apply(classify, axis=1)

    summary_rows = completed.groupby("recon_status", as_index=False).agg(
        record_count=("trip_id", "count"),
        expected_total=("fare_amount", "sum"),
        actual_total=("paid_amount", "sum"),
    )
    extra_rows = pd.DataFrame([
        {
            "recon_status": "DUPLICATE",
            "record_count": dup_payment_count,
            "expected_total": 0.0,
            "actual_total": 0.0,
        },
        {
            "recon_status": "ORPHAN",
            "record_count": orphan_count,
            "expected_total": 0.0,
            "actual_total": round(float(dedup_pay[dedup_pay["is_orphan"]]["amount"].sum()), 2),
        },
    ])
    recon_df = pd.concat([summary_rows, extra_rows], ignore_index=True)
    recon_df["expected_total"] = recon_df["expected_total"].round(2)
    recon_df["actual_total"] = recon_df["actual_total"].round(2)
    recon_df.to_sql("audit_reconciliation", conn, if_exists="replace", index=False)

    # Save trip-level detail for revenue analytics
    completed.to_sql("refined_trip_payments", conn, if_exists="replace", index=False)

    # Quality gate: block trusted revenue mart if orphan rate exceeds threshold
    if orphan_pct > max_orphan_pct:
        status = "BLOCKED"
        note = f"CRITICAL: orphan_pct={orphan_pct}% > {max_orphan_pct}% threshold"
        conn.execute("DROP TABLE IF EXISTS mart_revenue_daily")
        print(f"  QUALITY GATE {status}: {note}")
    else:
        status = "PUBLISHED"
        note = f"orphan_pct={orphan_pct}% <= {max_orphan_pct}% threshold"
        rev_sql = """
        CREATE TABLE mart_revenue_daily AS
        SELECT event_date,
               pickup_zone,
               COUNT(*) AS completed_trips,
               ROUND(SUM(fare_amount), 2) AS expected_fare,
               ROUND(SUM(paid_amount), 2) AS net_revenue,
               SUM(CASE WHEN recon_status = 'PAID' THEN 1 ELSE 0 END) AS paid_trips,
               SUM(CASE WHEN recon_status = 'UNPAID' THEN 1 ELSE 0 END) AS unpaid_trips
        FROM refined_trip_payments
        GROUP BY event_date, pickup_zone
        ORDER BY event_date, pickup_zone
        """
        conn.execute("DROP TABLE IF EXISTS mart_revenue_daily")
        conn.execute(rev_sql)
        print(f"  QUALITY GATE {status}: {note}")

    conn.execute(
        "INSERT INTO audit_pipeline_runs (stage, status, row_count, notes, run_at) VALUES (?, ?, ?, ?, ?)",
        ("revenue_mart_gate", status, len(completed), note, now),
    )
    conn.commit()
    return status, orphan_pct, recon_df


def build_10_analytics(conn: sqlite3.Connection):
    # Query 1: mart_demand_5min (already built in Part 2 & loaded in Part 3)

    # Query 2: Average pickup wait time & trip duration by zone
    conn.executescript("""
    DROP TABLE IF EXISTS mart_zone_kpis;
    CREATE TABLE mart_zone_kpis AS
    SELECT pickup_zone,
           COUNT(*) AS total_trips,
           SUM(CASE WHEN final_status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed_trips,
           SUM(CASE WHEN final_status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled_trips,
           ROUND(AVG(pickup_wait_min), 2) AS avg_pickup_wait_min,
           ROUND(AVG(trip_duration_min), 2) AS avg_trip_duration_min
    FROM refined_trips
    GROUP BY pickup_zone
    ORDER BY total_trips DESC;

    -- Query 3: Vehicle utilisation by vehicle type and service zone
    DROP TABLE IF EXISTS mart_vehicle_util;
    CREATE TABLE mart_vehicle_util AS
    SELECT v.vehicle_type,
           v.service_zone,
           COUNT(DISTINCT v.vehicle_id) AS fleet_size,
           COUNT(DISTINCT t.vehicle_id) AS active_vehicles,
           ROUND(100.0 * COUNT(DISTINCT t.vehicle_id) / MAX(COUNT(DISTINCT v.vehicle_id), 1), 1) AS utilisation_pct,
           COUNT(t.trip_id) AS trips_served
    FROM raw_vehicles v
    LEFT JOIN refined_trips t ON v.vehicle_id = t.vehicle_id AND t.final_status = 'COMPLETED'
    GROUP BY v.vehicle_type, v.service_zone
    ORDER BY v.service_zone, v.vehicle_type;

    -- Query 4: Cancellation rate by booking channel, zone & lifecycle stage
    DROP TABLE IF EXISTS mart_cancellations;
    CREATE TABLE mart_cancellations AS
    SELECT booking_channel,
           pickup_zone,
           COALESCE(cancellation_stage, 'NOT_CANCELLED') AS cancellation_stage,
           COUNT(*) AS trip_count
    FROM refined_trips
    GROUP BY booking_channel, pickup_zone, COALESCE(cancellation_stage, 'NOT_CANCELLED')
    ORDER BY pickup_zone, booking_channel;

    -- Query 5: Driver activity & completed trips by day
    DROP TABLE IF EXISTS mart_driver_daily;
    CREATE TABLE mart_driver_daily AS
    SELECT event_date,
           driver_id,
           COUNT(*) AS total_assigned,
           SUM(CASE WHEN final_status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed_trips,
           ROUND(SUM(CASE WHEN final_status = 'COMPLETED' THEN fare_amount ELSE 0 END), 2) AS gross_fare
    FROM refined_trips
    GROUP BY event_date, driver_id
    ORDER BY event_date, completed_trips DESC;

    -- Query 6: mart_revenue_daily (created by run_reconciliation when gate passes)

    -- Query 7: GPS event freshness & late-arrival distribution
    DROP TABLE IF EXISTS mart_gps_freshness;
    CREATE TABLE mart_gps_freshness AS
    SELECT CASE
               WHEN arrival_delay_min <= 1 THEN '0-1 min'
               WHEN arrival_delay_min <= 5 THEN '1-5 min'
               WHEN arrival_delay_min <= 10 THEN '5-10 min'
               ELSE '>10 min (LATE)'
           END AS delay_bucket,
           COUNT(*) AS gps_count,
           ROUND(AVG(arrival_delay_min), 2) AS avg_delay_min
    FROM refined_gps
    GROUP BY delay_bucket
    ORDER BY avg_delay_min;

    -- Query 8: Incident severity & resolution time by zone
    DROP TABLE IF EXISTS mart_incidents_zone;
    CREATE TABLE mart_incidents_zone AS
    SELECT COALESCE(t.pickup_zone, 'Unknown') AS pickup_zone,
           i.severity,
           COUNT(*) AS incident_count,
           ROUND(AVG(i.resolution_minutes), 1) AS avg_resolution_min
    FROM raw_incidents i
    LEFT JOIN refined_trips t ON i.trip_id = t.trip_id
    GROUP BY COALESCE(t.pickup_zone, 'Unknown'), i.severity
    ORDER BY pickup_zone, i.severity;

    -- Query 9: Zones with demand/supply imbalance
    DROP TABLE IF EXISTS mart_supply_demand;
    CREATE TABLE mart_supply_demand AS
    SELECT t.pickup_zone AS service_zone,
           COUNT(DISTINCT t.trip_id) AS trip_demand,
           COALESCE(v.active_supply, 0) AS active_vehicles,
           ROUND(1.0 * COUNT(DISTINCT t.trip_id) / MAX(COALESCE(v.active_supply, 0), 1), 1) AS trips_per_vehicle,
           CASE
               WHEN 1.0 * COUNT(DISTINCT t.trip_id) / MAX(COALESCE(v.active_supply, 0), 1) >= 25 THEN 'HIGH_DEMAND_SHORTAGE'
               WHEN 1.0 * COUNT(DISTINCT t.trip_id) / MAX(COALESCE(v.active_supply, 0), 1) >= 15 THEN 'BALANCED'
               ELSE 'SURPLUS_SUPPLY'
           END AS status
    FROM refined_trips t
    LEFT JOIN (
        SELECT service_zone, COUNT(*) AS active_supply
        FROM raw_vehicles
        WHERE active_flag = 1
        GROUP BY service_zone
    ) v ON t.pickup_zone = v.service_zone
    GROUP BY t.pickup_zone
    ORDER BY trips_per_vehicle DESC;
    """)

    # Query 10: Operational data-quality & pipeline-freshness scorecard
    stream_sum_path = CURATED_DIR / "stream_summary.json"
    stream_sum = json.loads(stream_sum_path.read_text()) if stream_sum_path.exists() else {}
    rejected_cnt = conn.execute("SELECT COUNT(*) FROM audit_rejected_events").fetchone()[0]
    reconciled_cnt = conn.execute("SELECT COALESCE(SUM(record_count), 0) FROM audit_reconciliation WHERE recon_status = 'PAID'").fetchone()[0]
    accepted_cnt = conn.execute("SELECT COUNT(*) FROM refined_trips").fetchone()[0]
    late_cnt = int(stream_sum.get("trip_late", 0)) + int(stream_sum.get("gps_late", 0))
    dup_cnt = int(stream_sum.get("trip_dups_dropped", 0)) + int(stream_sum.get("gps_dups_dropped", 0))
    gate_status = conn.execute(
        "SELECT status FROM audit_pipeline_runs WHERE stage = 'revenue_mart_gate' ORDER BY run_id DESC LIMIT 1"
    ).fetchone()[0]

    scorecard = pd.DataFrame([
        {"metric": "Accepted Trips (Refined)", "value": accepted_cnt},
        {"metric": "Rejected / Quarantined Events", "value": rejected_cnt},
        {"metric": "Duplicate Stream Events Dropped", "value": dup_cnt},
        {"metric": "Late Events Flagged (>10m)", "value": late_cnt},
        {"metric": "Reconciled Paid Trips", "value": reconciled_cnt},
        {"metric": "Revenue Mart Quality Gate", "value": gate_status},
    ])
    scorecard.to_sql("mart_quality_scorecard", conn, if_exists="replace", index=False)
    conn.commit()


def run_analytics(db_path: Path = DB_PATH):
    conn = sqlite3.connect(db_path)
    gate_status, orphan_pct, _ = run_reconciliation(conn)
    build_10_analytics(conn)
    conn.close()
    print(f"Analytics built: 10 marts updated (revenue gate={gate_status}, orphan_pct={orphan_pct}%).")
    return gate_status


if __name__ == "__main__":
    run_analytics()
