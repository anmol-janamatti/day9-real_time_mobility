"""Part 2 (Apurva): Local stream processor (simulates Pub/Sub + Dataflow/Beam).

Validates events against contracts.json, quarantines bad records with reason codes,
deduplicates by event_id, flags late events, and creates 5-minute event-time windows.
"""

import json
from datetime import datetime
from pathlib import Path
import pandas as pd

CONTRACT_PATH = Path("contracts.json")
RAW_DIR = Path("storage/raw")
SOURCE_DIR = Path("source_data")
CURATED_DIR = Path("storage/curated")
QUARANTINE_DIR = Path("storage/quarantine")


def load_contract() -> dict:
    return json.loads(CONTRACT_PATH.read_text())


def parse_dt(value: str):
    try:
        return datetime.fromisoformat(str(value))
    except Exception:
        return None


def validate_trip_event(ev: dict, contract: dict):
    rules = contract["trip_event"]
    for field in rules["required_fields"]:
        if field not in ev or ev[field] in (None, ""):
            return f"MISSING_{field.upper()}"
    if ev["schema_version"] not in rules["allowed_schema_versions"]:
        return "INVALID_SCHEMA_VERSION"
    if ev["event_type"] not in rules["allowed_event_types"]:
        return "INVALID_EVENT_TYPE"
    if parse_dt(ev["event_time"]) is None or parse_dt(ev["publish_time"]) is None:
        return "INVALID_TIMESTAMP"
    if not isinstance(ev["payload"], dict) or not ev["payload"].get("trip_id"):
        return "MISSING_TRIP_ID"
    return None


def validate_gps_event(ev: dict, contract: dict):
    rules = contract["gps"]
    for field in rules["required_fields"]:
        if field not in ev or ev[field] in (None, ""):
            return f"MISSING_{field.upper()}"
    if parse_dt(ev["event_time"]) is None:
        return "INVALID_TIMESTAMP"
    try:
        lat = float(ev["latitude"])
        lon = float(ev["longitude"])
        spd = float(ev["speed_kmph"])
        hdg = float(ev["heading"])
    except Exception:
        return "INVALID_NUMERIC_VALUE"
    if not (rules["latitude_range"][0] <= lat <= rules["latitude_range"][1]):
        return "INVALID_LATITUDE"
    if not (rules["longitude_range"][0] <= lon <= rules["longitude_range"][1]):
        return "INVALID_LONGITUDE"
    if not (rules["speed_kmph_range"][0] <= spd <= rules["speed_kmph_range"][1]):
        return "INVALID_SPEED"
    if not (rules["heading_range"][0] <= hdg <= rules["heading_range"][1]):
        return "INVALID_HEADING"
    return None


def process_batch(trip_events: list, gps_events: list, contract: dict = None):
    """Reusable function (also called by Srawan's failure tests)."""
    contract = contract or load_contract()
    allowed_lateness = contract["allowed_lateness_minutes"]
    proc_time = datetime.now().isoformat(timespec="seconds")

    rejected = []

    # --- Topic 1: trip_events ---
    seen_trip_ids = set()
    valid_trips = []
    trip_dups = 0
    for ev in trip_events:
        if not isinstance(ev, dict):
            rejected.append({"topic": "trip_events", "event_id": None, "reason_code": "MALFORMED_JSON", "raw": str(ev)})
            continue
        err = validate_trip_event(ev, contract)
        if err:
            rejected.append({"topic": "trip_events", "event_id": ev.get("event_id"), "reason_code": err, "raw": json.dumps(ev)})
            continue
        if ev["event_id"] in seen_trip_ids:
            trip_dups += 1
            continue
        seen_trip_ids.add(ev["event_id"])

        ev_dt = parse_dt(ev["event_time"])
        pub_dt = parse_dt(ev["publish_time"])
        delay_min = round((pub_dt - ev_dt).total_seconds() / 60.0, 2)
        p = ev["payload"]
        valid_trips.append({
            "event_id": ev["event_id"],
            "trip_id": p.get("trip_id"),
            "vehicle_id": p.get("vehicle_id", ""),
            "driver_id": p.get("driver_id", ""),
            "pickup_zone": p.get("pickup_zone", "Unknown"),
            "drop_zone": p.get("drop_zone", "Unknown"),
            "booking_channel": p.get("booking_channel", "unknown"),
            "fare_amount": float(p.get("fare_amount", 0.0)),
            "event_type": ev["event_type"],
            "sequence_no": int(ev.get("sequence_no", 0)),
            "event_time": ev["event_time"],
            "publish_time": ev["publish_time"],
            "processing_time": proc_time,
            "arrival_delay_min": delay_min,
            "is_late": 1 if delay_min > allowed_lateness else 0,
        })

    # --- Topic 2: gps_events ---
    seen_gps_ids = set()
    valid_gps = []
    gps_dups = 0
    for ev in gps_events:
        if not isinstance(ev, dict):
            rejected.append({"topic": "gps_events", "event_id": None, "reason_code": "MALFORMED_JSON", "raw": str(ev)})
            continue
        err = validate_gps_event(ev, contract)
        if err:
            rejected.append({"topic": "gps_events", "event_id": ev.get("event_id"), "reason_code": err, "raw": json.dumps(ev)})
            continue
        if ev["event_id"] in seen_gps_ids:
            gps_dups += 1
            continue
        seen_gps_ids.add(ev["event_id"])

        ev_dt = parse_dt(ev["event_time"])
        pub_dt = parse_dt(ev.get("publish_time") or ev["event_time"])
        delay_min = round((pub_dt - ev_dt).total_seconds() / 60.0, 2)
        valid_gps.append({
            "event_id": ev["event_id"],
            "trip_id": ev["trip_id"],
            "vehicle_id": ev["vehicle_id"],
            "event_time": ev["event_time"],
            "publish_time": ev.get("publish_time") or ev["event_time"],
            "processing_time": proc_time,
            "latitude": float(ev["latitude"]),
            "longitude": float(ev["longitude"]),
            "speed_kmph": float(ev["speed_kmph"]),
            "heading": int(ev["heading"]),
            "device_id": ev["device_id"],
            "arrival_delay_min": delay_min,
            "is_late": 1 if delay_min > allowed_lateness else 0,
        })

    return valid_trips, valid_gps, rejected, {"trip_dups": trip_dups, "gps_dups": gps_dups}


def build_5min_windows(trip_df: pd.DataFrame) -> pd.DataFrame:
    """5-minute event-time window for BOOKED demand per pickup_zone."""
    booked = trip_df[trip_df["event_type"] == "BOOKED"].copy()
    if booked.empty:
        return pd.DataFrame(columns=["window_5min", "pickup_zone", "bookings"])
    booked["event_dt"] = pd.to_datetime(booked["event_time"])
    booked["window_5min"] = booked["event_dt"].dt.floor("5min").dt.strftime("%Y-%m-%d %H:%M")
    return (
        booked.groupby(["window_5min", "pickup_zone"], as_index=False)
        .agg(bookings=("trip_id", "nunique"))
        .sort_values(["window_5min", "pickup_zone"])
    )


def process_streams():
    CURATED_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)

    trip_raw = json.loads((SOURCE_DIR / "stream_events.json").read_text())
    gps_raw = json.loads((SOURCE_DIR / "gps_events.json").read_text())
    valid_trips, valid_gps, rejected, stats = process_batch(trip_raw, gps_raw)

    trip_df = pd.DataFrame(valid_trips)
    gps_df = pd.DataFrame(valid_gps)
    win_df = build_5min_windows(trip_df)

    trip_df.to_csv(CURATED_DIR / "curated_trip_events.csv", index=False)
    gps_df.to_csv(CURATED_DIR / "curated_gps_events.csv", index=False)
    win_df.to_csv(CURATED_DIR / "demand_5min_windows.csv", index=False)
    (QUARANTINE_DIR / "rejected_events.json").write_text(json.dumps(rejected, indent=2))

    summary = {
        "trip_valid": len(valid_trips),
        "trip_dups_dropped": stats["trip_dups"],
        "trip_late": int(trip_df["is_late"].sum()) if not trip_df.empty else 0,
        "gps_valid": len(valid_gps),
        "gps_dups_dropped": stats["gps_dups"],
        "gps_late": int(gps_df["is_late"].sum()) if not gps_df.empty else 0,
        "quarantined": len(rejected),
        "windows_5min": len(win_df),
    }
    (CURATED_DIR / "stream_summary.json").write_text(json.dumps(summary, indent=2))
    print(f"Stream processed: {summary}")
    return summary


if __name__ == "__main__":
    process_streams()
