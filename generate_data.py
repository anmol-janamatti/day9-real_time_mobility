"""Part 1 (Anmol): Generate synthetic CityPulse mobility data."""

import json
from datetime import datetime, timedelta
from pathlib import Path
import numpy as np
import pandas as pd

# Change these to 25000 / 50000 for full hackathon scale
NUM_TRIPS = 2500
NUM_GPS = 6000
NUM_VEHICLES = 120
NUM_DRIVERS = 150
NUM_INCIDENTS = 250

SOURCE_DIR = Path("source_data")
ZONES = ["Downtown", "Airport", "TechPark", "Suburbs", "Harbor"]
CHANNELS = ["mobile_app", "web", "kiosk", "partner_api"]
VEHICLE_TYPES = ["sedan", "suv", "ev_compact", "van"]
PAY_METHODS = ["card", "upi", "wallet", "cash"]
INCIDENT_TYPES = ["traffic_delay", "breakdown", "route_deviation", "app_issue"]
SEVERITIES = ["LOW", "MEDIUM", "HIGH"]

# City center coordinates for simulated GPS pings
BASE_LAT, BASE_LON = 12.9716, 77.5946


def generate_all(seed: int = 42, out_dir: Path = SOURCE_DIR):
    rng = np.random.default_rng(seed)
    out_dir.mkdir(parents=True, exist_ok=True)
    start_day = datetime(2026, 12, 28, 6, 0, 0)

    # 1. Vehicles
    vehicles = pd.DataFrame({
        "vehicle_id": [f"V{i:04d}" for i in range(1, NUM_VEHICLES + 1)],
        "vehicle_type": rng.choice(VEHICLE_TYPES, NUM_VEHICLES),
        "capacity": rng.choice([4, 6, 4, 8], NUM_VEHICLES),
        "service_zone": rng.choice(ZONES, NUM_VEHICLES),
        "active_flag": rng.choice([1, 1, 1, 0], NUM_VEHICLES),
    })
    vehicles.to_csv(out_dir / "vehicles.csv", index=False)

    # 2. Drivers
    drivers = pd.DataFrame({
        "driver_id": [f"D{i:04d}" for i in range(1, NUM_DRIVERS + 1)],
        "driver_type": rng.choice(["full_time", "part_time"], NUM_DRIVERS, p=[0.65, 0.35]),
        "home_zone": rng.choice(ZONES, NUM_DRIVERS),
        "active_flag": rng.choice([1, 1, 1, 0], NUM_DRIVERS),
    })
    drivers.to_csv(out_dir / "drivers.csv", index=False)

    # 3. Trips + 4. Stream lifecycle events
    trips_rows = []
    stream_events = []
    event_counter = 1

    for i in range(1, NUM_TRIPS + 1):
        trip_id = f"T{i:05d}"
        booking_id = f"B{i:05d}"
        rider_id = f"R{rng.integers(1, 900):04d}"
        driver_id = f"D{rng.integers(1, NUM_DRIVERS + 1):04d}"
        vehicle_id = f"V{rng.integers(1, NUM_VEHICLES + 1):04d}"
        pickup_zone = rng.choice(ZONES, p=[0.30, 0.22, 0.25, 0.13, 0.10])
        drop_zone = rng.choice(ZONES)
        channel = rng.choice(CHANNELS, p=[0.60, 0.20, 0.10, 0.10])
        fare = round(float(rng.uniform(8, 65)), 2)

        # Spread bookings across 2 days (minutes 0..2400)
        book_dt = start_day + timedelta(minutes=int(rng.integers(0, 2400)))
        wait_min = int(rng.integers(2, 16))
        dur_min = int(rng.integers(8, 45))
        assign_dt = book_dt + timedelta(minutes=1)
        arrive_dt = book_dt + timedelta(minutes=wait_min)
        start_dt = arrive_dt + timedelta(minutes=int(rng.integers(1, 4)))
        end_dt = start_dt + timedelta(minutes=dur_min)

        outcome = rng.choice(["COMPLETED", "CANCELLED"], p=[0.84, 0.16])
        if outcome == "COMPLETED":
            stages = [
                ("BOOKED", book_dt),
                ("DRIVER_ASSIGNED", assign_dt),
                ("ARRIVED", arrive_dt),
                ("STARTED", start_dt),
                ("COMPLETED", end_dt),
            ]
            trip_start_str = start_dt.isoformat()
            trip_end_str = end_dt.isoformat()
        else:
            cancel_at = rng.choice(["BOOKED", "DRIVER_ASSIGNED", "ARRIVED"])
            if cancel_at == "BOOKED":
                stages = [("BOOKED", book_dt), ("CANCELLED", book_dt + timedelta(minutes=2))]
            elif cancel_at == "DRIVER_ASSIGNED":
                stages = [("BOOKED", book_dt), ("DRIVER_ASSIGNED", assign_dt), ("CANCELLED", assign_dt + timedelta(minutes=2))]
            else:
                stages = [("BOOKED", book_dt), ("DRIVER_ASSIGNED", assign_dt), ("ARRIVED", arrive_dt), ("CANCELLED", arrive_dt + timedelta(minutes=1))]
            trip_start_str = ""
            trip_end_str = ""

        trips_rows.append({
            "trip_id": trip_id,
            "booking_id": booking_id,
            "rider_id": rider_id,
            "driver_id": driver_id,
            "vehicle_id": vehicle_id,
            "pickup_zone": pickup_zone,
            "drop_zone": drop_zone,
            "booking_channel": channel,
            "booking_time": book_dt.isoformat(),
            "trip_start_time": trip_start_str,
            "trip_end_time": trip_end_str,
            "trip_status": outcome,
            "fare_amount": fare if outcome == "COMPLETED" else 0.0,
        })

        for seq, (status, ev_dt) in enumerate(stages, start=1):
            pub_delay = int(rng.integers(5, 90))
            if rng.random() < 0.03:
                pub_delay = int(rng.integers(900, 2400))  # late event (>10 min)
            stream_events.append({
                "event_id": f"EV{event_counter:06d}",
                "event_type": status,
                "event_time": ev_dt.isoformat(),
                "publish_time": (ev_dt + timedelta(seconds=pub_delay)).isoformat(),
                "schema_version": "1.0",
                "sequence_no": seq,
                "payload": {
                    "trip_id": trip_id,
                    "vehicle_id": vehicle_id,
                    "driver_id": driver_id,
                    "pickup_zone": pickup_zone,
                    "drop_zone": drop_zone,
                    "booking_channel": channel,
                    "fare_amount": fare if outcome == "COMPLETED" else 0.0,
                },
            })
            event_counter += 1

    trips = pd.DataFrame(trips_rows)
    trips.to_csv(out_dir / "trips.csv", index=False)

    # Add realistic messy data into stream_events.json
    # a) Duplicate events
    dup_samples = [dict(stream_events[i]) for i in rng.integers(0, len(stream_events), 80)]
    stream_events.extend(dup_samples)

    # b) Out-of-order: shuffle publish order
    rng.shuffle(stream_events)

    # c) Poison / invalid stream events
    for k in range(15):
        stream_events.append({
            "event_id": f"BAD_EV_{k:03d}",
            "event_type": "FLYING_AWAY",
            "event_time": "not-a-date",
            "publish_time": start_day.isoformat(),
            "schema_version": "1.0",
            "sequence_no": 1,
            "payload": {"trip_id": "T99999"},
        })

    # d) Impossible sequence (COMPLETED before STARTED) for lifecycle test
    stream_events.append({
        "event_id": "IMPOSSIBLE_001",
        "event_type": "COMPLETED",
        "event_time": (start_day + timedelta(minutes=10)).isoformat(),
        "publish_time": (start_day + timedelta(minutes=11)).isoformat(),
        "schema_version": "1.0",
        "sequence_no": 5,
        "payload": {"trip_id": "T_IMP_001", "vehicle_id": "V0001", "driver_id": "D0001", "pickup_zone": "Downtown", "drop_zone": "Airport", "booking_channel": "mobile_app", "fare_amount": 25.0},
    })
    stream_events.append({
        "event_id": "IMPOSSIBLE_002",
        "event_type": "STARTED",
        "event_time": (start_day + timedelta(minutes=25)).isoformat(),
        "publish_time": (start_day + timedelta(minutes=26)).isoformat(),
        "schema_version": "1.0",
        "sequence_no": 4,
        "payload": {"trip_id": "T_IMP_001", "vehicle_id": "V0001", "driver_id": "D0001", "pickup_zone": "Downtown", "drop_zone": "Airport", "booking_channel": "mobile_app", "fare_amount": 25.0},
    })

    with open(out_dir / "stream_events.json", "w") as f:
        json.dump(stream_events, f)

    # 5. GPS Events (with duplicates, late pings, and invalid coordinates)
    gps_events = []
    for i in range(1, NUM_GPS + 1):
        row = trips_rows[int(rng.integers(0, NUM_TRIPS))]
        ev_dt = datetime.fromisoformat(row["booking_time"]) + timedelta(minutes=int(rng.integers(0, 40)))
        gps_events.append({
            "event_id": f"GPS{i:06d}",
            "trip_id": row["trip_id"],
            "vehicle_id": row["vehicle_id"],
            "event_time": ev_dt.isoformat(),
            "publish_time": (ev_dt + timedelta(seconds=int(rng.integers(2, 120)))).isoformat(),
            "latitude": round(float(BASE_LAT + rng.normal(0, 0.08)), 6),
            "longitude": round(float(BASE_LON + rng.normal(0, 0.08)), 6),
            "speed_kmph": round(float(rng.uniform(0, 80)), 1),
            "heading": int(rng.integers(0, 360)),
            "device_id": f"DEV{rng.integers(1, NUM_VEHICLES + 1):04d}",
        })

    # Inject 100 duplicate GPS pings
    gps_events.extend([dict(gps_events[i]) for i in rng.integers(0, len(gps_events), 100)])
    # Inject 40 late GPS pings (>10 min publish delay)
    for k in range(40):
        ev = dict(gps_events[k])
        ev["event_id"] = f"GPS_LATE_{k:03d}"
        ev_dt = datetime.fromisoformat(ev["event_time"])
        ev["publish_time"] = (ev_dt + timedelta(minutes=int(rng.integers(15, 60)))).isoformat()
        gps_events.append(ev)
    # Inject 25 invalid GPS pings (out-of-range lat/speed)
    for k in range(25):
        gps_events.append({
            "event_id": f"GPS_BAD_{k:03d}",
            "trip_id": "T00001",
            "vehicle_id": "V0001",
            "event_time": start_day.isoformat(),
            "publish_time": start_day.isoformat(),
            "latitude": 999.0 if k % 2 == 0 else 12.97,
            "longitude": 77.59,
            "speed_kmph": -10.0 if k % 2 == 1 else 40.0,
            "heading": 90,
            "device_id": "DEV0001",
        })

    with open(out_dir / "gps_events.json", "w") as f:
        json.dump(gps_events, f)

    # 6. Payments (completed trips with realistic paid, partial, unpaid, overpaid, duplicate, orphan)
    payments_rows = []
    pay_id = 1
    completed = [t for t in trips_rows if t["trip_status"] == "COMPLETED"]
    for t in completed:
        roll = rng.random()
        if roll < 0.02:
            continue  # UNPAID (missing payment)
        elif roll < 0.04:
            amt = round(t["fare_amount"] * 0.6, 2)  # PARTIALLY_PAID
            status = "PARTIAL"
        elif roll < 0.055:
            amt = round(t["fare_amount"] * 1.15, 2)  # OVERPAID
            status = "CAPTURED"
        else:
            amt = t["fare_amount"]  # PAID
            status = "CAPTURED"

        pay_dt = datetime.fromisoformat(t["trip_end_time"]) + timedelta(minutes=int(rng.integers(1, 10)))
        payments_rows.append({
            "payment_id": f"P{pay_id:06d}",
            "trip_id": t["trip_id"],
            "payment_time": pay_dt.isoformat(),
            "amount": amt,
            "payment_status": status,
            "payment_method": rng.choice(PAY_METHODS),
            "transaction_reference": f"TXN{pay_id:07d}",
        })
        pay_id += 1

    # Duplicate payment rows (exact same payment_id)
    dup_pays = [dict(payments_rows[i]) for i in rng.integers(0, len(payments_rows), 20)]
    payments_rows.extend(dup_pays)

    # Orphan payments (unknown trip_id)
    for k in range(10):
        payments_rows.append({
            "payment_id": f"P_ORPH_{k:03d}",
            "trip_id": f"T_UNKNOWN_{k:03d}",
            "payment_time": start_day.isoformat(),
            "amount": round(float(rng.uniform(10, 40)), 2),
            "payment_status": "CAPTURED",
            "payment_method": "card",
            "transaction_reference": f"TXN_ORPH_{k:03d}",
        })

    pd.DataFrame(payments_rows).to_csv(out_dir / "payments.csv", index=False)

    # 7. Service Incidents
    incidents = []
    for i in range(1, NUM_INCIDENTS + 1):
        row = trips_rows[int(rng.integers(0, NUM_TRIPS))]
        inc_dt = datetime.fromisoformat(row["booking_time"]) + timedelta(minutes=int(rng.integers(2, 30)))
        incidents.append({
            "incident_id": f"INC{i:04d}",
            "trip_id": row["trip_id"],
            "incident_time": inc_dt.isoformat(),
            "incident_type": rng.choice(INCIDENT_TYPES),
            "severity": rng.choice(SEVERITIES, p=[0.55, 0.30, 0.15]),
            "resolution_status": rng.choice(["RESOLVED", "OPEN"], p=[0.85, 0.15]),
            "resolution_minutes": int(rng.integers(5, 90)),
        })
    pd.DataFrame(incidents).to_csv(out_dir / "service_incidents.csv", index=False)

    print(f"Generated synthetic data in '{out_dir}/':")
    print(f"  trips={len(trips)}, stream_events={len(stream_events)}, gps={len(gps_events)}, payments={len(payments_rows)}")


if __name__ == "__main__":
    generate_all()
