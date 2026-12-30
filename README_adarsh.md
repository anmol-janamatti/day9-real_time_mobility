# Part 3 — Adarsh (SQLite Warehouse, MERGE & Trip Lifecycle)

## Files in this folder
- `warehouse.py` — creates `database/citypulse.db` with raw, refined, mart, and audit tables:
  - Loads raw CSVs into `raw_*` tables
  - Deduplicates payments using SQL `ROW_NUMBER() OVER (PARTITION BY payment_id ...)`
  - Reconstructs trip lifecycle states (`BOOKED -> DRIVER_ASSIGNED -> ARRIVED -> STARTED -> COMPLETED / CANCELLED`) with `event_time`, `sequence_no`, and `event_id` tie-breakers
  - Prevents stale events from overwriting newer states
  - Flags impossible sequences (`COMPLETED` before `STARTED`) into `audit_rejected_events`
  - Uses idempotent `INSERT ... ON CONFLICT DO UPDATE` (SQLite equivalent of `MERGE`)
  - Adds indexes on `(event_date, pickup_zone)` and `(event_date, vehicle_id)` to mimic BigQuery partitioning and clustering

## How to run alone
```bash
python warehouse.py
```
