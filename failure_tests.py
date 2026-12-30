"""Part 5 (Srawan): 6 mandatory failure-injection & recovery drills."""

import sqlite3
from pathlib import Path
import pandas as pd

from stream_processor import process_batch
from warehouse import init_tables, reconstruct_trips, upsert_refined_trips
from analytics import run_reconciliation

TEST_DB = Path("database/test_citypulse.db")
REPORT_TXT = Path("output/failure_test_report.txt")
REPORT_CSV = Path("output/failure_test_report.csv")


def sample_trip_event(ev_id, trip_id, ev_type, ev_time, pub_time, seq):
    return {
        "event_id": ev_id,
        "event_type": ev_type,
        "event_time": ev_time,
        "publish_time": pub_time,
        "schema_version": "1.0",
        "sequence_no": seq,
        "payload": {
            "trip_id": trip_id,
            "vehicle_id": "V0001",
            "driver_id": "D0001",
            "pickup_zone": "Downtown",
            "drop_zone": "Airport",
            "booking_channel": "mobile_app",
            "fare_amount": 30.0,
        },
    }


def run_all_tests():
    results = []
    if TEST_DB.exists():
        TEST_DB.unlink()
    TEST_DB.parent.mkdir(parents=True, exist_ok=True)
    REPORT_TXT.parent.mkdir(parents=True, exist_ok=True)

    # Test 1: Duplicate message replay (publish same batch 3 times)
    batch = [sample_trip_event("E1", "T1", "BOOKED", "2026-12-28T10:00:00", "2026-12-28T10:00:10", 1)]
    valid_trips, _, _, stats = process_batch(batch * 3, [])
    ok1 = (len(valid_trips) == 1 and stats["trip_dups"] == 2)
    results.append({"test": "1. Duplicate Replay (3x)", "status": "PASS" if ok1 else "FAIL", "evidence": f"kept={len(valid_trips)}, dups_dropped={stats['trip_dups']}"})

    # Test 2: Out-of-order trip events (BOOKED arrives after COMPLETED)
    ooo = [
        sample_trip_event("E10", "T2", "COMPLETED", "2026-12-28T10:30:00", "2026-12-28T10:30:10", 5),
        sample_trip_event("E11", "T2", "BOOKED", "2026-12-28T10:00:00", "2026-12-28T10:35:00", 1),
    ]
    v2, _, _, _ = process_batch(ooo, [])
    tdf2, _ = reconstruct_trips(pd.DataFrame(v2))
    final_status = tdf2.iloc[0]["final_status"]
    ok2 = (final_status == "COMPLETED")
    results.append({"test": "2. Out-of-Order Events", "status": "PASS" if ok2 else "FAIL", "evidence": f"final_status={final_status}"})

    # Test 3: Late GPS event (>10 min allowed lateness)
    late_gps = [{
        "event_id": "G_LATE_TEST",
        "trip_id": "T1",
        "vehicle_id": "V0001",
        "event_time": "2026-12-28T10:00:00",
        "publish_time": "2026-12-28T10:25:00",
        "latitude": 12.97,
        "longitude": 77.59,
        "speed_kmph": 35.0,
        "heading": 120,
        "device_id": "DEV0001",
    }]
    _, vg3, _, _ = process_batch([], late_gps)
    ok3 = (len(vg3) == 1 and vg3[0]["is_late"] == 1)
    results.append({"test": "3. Late GPS Event Flagging", "status": "PASS" if ok3 else "FAIL", "evidence": f"is_late={vg3[0]['is_late']}, delay_min={vg3[0]['arrival_delay_min']}"})

    # Test 4: Poison message (malformed + invalid latitude=999)
    poison_gps = [
        {"event_id": "G_BAD", "trip_id": "T1", "vehicle_id": "V0001", "event_time": "2026-12-28T10:00:00", "latitude": 999.0, "longitude": 77.59, "speed_kmph": 20, "heading": 90, "device_id": "DEV1"},
        "not-even-a-json-object",
        {"event_id": "G_OK", "trip_id": "T1", "vehicle_id": "V0001", "event_time": "2026-12-28T10:00:00", "latitude": 12.97, "longitude": 77.59, "speed_kmph": 20, "heading": 90, "device_id": "DEV1"},
    ]
    _, vg4, rej4, _ = process_batch([], poison_gps)
    reasons = [r["reason_code"] for r in rej4]
    ok4 = (len(vg4) == 1 and len(rej4) == 2 and "INVALID_LATITUDE" in reasons)
    results.append({"test": "4. Poison Message Quarantine", "status": "PASS" if ok4 else "FAIL", "evidence": f"valid={len(vg4)}, quarantined={len(rej4)}, reasons={reasons}"})

    # Test 5: Partial warehouse load & idempotent rerun
    conn = sqlite3.connect(TEST_DB)
    init_tables(conn)
    upsert_refined_trips(conn, tdf2)
    upsert_refined_trips(conn, tdf2)  # rerun after simulated crash before mart update
    cnt = conn.execute("SELECT COUNT(*) FROM refined_trips").fetchone()[0]
    ok5 = (cnt == 1)
    results.append({"test": "5. Partial Load Idempotent Rerun", "status": "PASS" if ok5 else "FAIL", "evidence": f"rows_after_double_upsert={cnt}"})

    # Test 6: Payment mismatch blocks trusted revenue mart
    pd.DataFrame([
        {"payment_id": "P1", "trip_id": "T2", "payment_time": "2026-12-28T10:35:00", "amount": 30.0, "payment_status": "CAPTURED"},
        {"payment_id": "P_ORPH", "trip_id": "UNKNOWN_TRIP", "payment_time": "2026-12-28T10:35:00", "amount": 50.0, "payment_status": "CAPTURED"},
    ]).to_sql("raw_payments", conn, if_exists="replace", index=False)
    conn.execute("DROP TABLE IF EXISTS refined_payments")
    conn.execute("CREATE TABLE refined_payments AS SELECT * FROM raw_payments")
    gate_status, orphan_pct, _ = run_reconciliation(conn, max_orphan_pct=5.0)
    ok6 = (gate_status == "BLOCKED")
    results.append({"test": "6. Payment Mismatch Gate Block", "status": "PASS" if ok6 else "FAIL", "evidence": f"gate={gate_status}, orphan_pct={orphan_pct}%"})
    conn.close()

    # Save report
    df = pd.DataFrame(results)
    df.to_csv(REPORT_CSV, index=False)
    lines = ["CITYPULSE FAILURE-INJECTION TEST REPORT", "=" * 50]
    for r in results:
        lines.append(f"[{r['status']}] {r['test']} -> {r['evidence']}")
    REPORT_TXT.write_text("\n".join(lines))
    print("\n".join(lines))
    return results


if __name__ == "__main__":
    run_all_tests()
