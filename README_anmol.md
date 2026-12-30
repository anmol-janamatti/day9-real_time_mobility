# Part 1 — Anmol (Data Landing, Contracts & IAM)

## Files in this folder
- `generate_data.py` — creates synthetic CSV/JSON datasets (`trips`, `gps_events`, `payments`, `vehicles`, `drivers`, `service_incidents`, `stream_events`) with intentional duplicates, late events, invalid GPS coordinates, and poison records.
- `landing.py` — organizes files into `storage/raw/<source>/ingestion_date=.../batch_id=.../` and creates `storage/manifest.csv` with MD5 checksums.
- `contracts.json` — JSON data contracts for GPS, trip events, and payments (required fields, value ranges, schema version, retention policy).
- `access_check.py` — simulates least-privilege IAM roles (`ingestion`, `processing`, `analytics`), masks `rider_id`, and proves SQLite read-only access blocks writes to `raw_trips`.

## How to run alone
```bash
python generate_data.py
python landing.py
python access_check.py
```
