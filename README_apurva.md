# Part 2 — Apurva (Streaming Validation, Deduplication & Windowing)

## Files in this folder
- `stream_processor.py` — simulates Pub/Sub topics (`trip_events`, `gps_events`) and Dataflow/Beam processing using Python + pandas:
  - Validates records against `contracts.json`
  - Quarantines invalid or malformed events into `storage/quarantine/rejected_events.json` with a `reason_code`
  - Deduplicates events using `event_id`
  - Keeps `event_time`, `publish_time`, and `processing_time` separate
  - Flags late events (> 10 min delay) for backfill tracking
  - Builds 5-minute event-time demand windows (`storage/curated/demand_5min_windows.csv`)

## How to run alone
```bash
python stream_processor.py
```
