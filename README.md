# CityPulse Mobility Intelligence Platform (Local Python Version)

A beginner-friendly local version of the Day 09 Real-Time Mobility Intelligence hackathon project.
No GCP services are required — everything runs locally using **Python, pandas, numpy, SQLite, Excel (openpyxl), and FastAPI**.

## GCP vs Local Mapping

| Layer | PDF GCP Service | Local Tool Used |
|---|---|---|
| Batch Landing | Cloud Storage | `storage/raw/`, `storage/quarantine/`, `storage/curated/` |
| Streaming | Pub/Sub | `stream_events.json` + simulated topic routing |
| Processing | Dataflow / Beam | Python + pandas (`stream_processor.py`) |
| Warehouse | BigQuery | SQLite (`database/citypulse.db`) |
| Transformation | BigQuery SQL / Dataform | SQL window functions & UPSERT (`warehouse.py`) |
| Analytics / BI | Looker / BigQuery | Excel Dashboard (`output/citypulse_dashboard.xlsx`) + FastAPI (`api.py`) |
| Security / IAM | IAM / Secret Manager | Role check simulation (`access_check.py`) |
| Testing & Cost | Monitoring / Bytes Scanned | Failure drills (`failure_tests.py`) & `EXPLAIN QUERY PLAN` (`cost_check.py`) |

## Team File Split (All in Project Root)

| Member | Zip File | Files They Own |
|---|---|---|
| **Anmol** | `anmol.zip` | `generate_data.py`, `landing.py`, `contracts.json`, `access_check.py`, `README_anmol.md` |
| **Apurva** | `apurva.zip` | `stream_processor.py`, `README_apurva.md` |
| **Adarsh** | `adarsh.zip` | `warehouse.py`, `README_adarsh.md` |
| **Zaid** | `zaid.zip` | `analytics.py`, `dashboard.py`, `api.py`, `README_zaid.md` |
| **Srawan** | `srawan.zip` | `failure_tests.py`, `cost_check.py`, `run_all.py`, `requirements.txt`, `README.md`, `README_srawan.md` |

## How to Run

1. Install packages:
   ```bash
   pip install -r requirements.txt
   ```
2. Run the full pipeline:
   ```bash
   python run_all.py
   ```
3. Open the Excel dashboard:
   `output/citypulse_dashboard.xlsx`
4. (Optional) Start the FastAPI server:
   ```bash
   uvicorn api:app --reload
   ```
   Then open `http://127.0.0.1:8000/docs` in your browser.

## Scale-Test Note

By default, `generate_data.py` generates **2,500 trips** and **6,000+ GPS pings** so it runs in a few seconds on any laptop. To test hackathon full scale (`25,000+` trips and `50,000+` GPS events), change `NUM_TRIPS = 25000` and `NUM_GPS = 50000` at the top of `generate_data.py`.

## Outputs Generated

- `storage/manifest.csv` — checksums & ingestion audit log
- `storage/quarantine/rejected_events.json` — invalid records with reason codes
- `database/citypulse.db` — SQLite warehouse (raw, refined, mart, audit tables)
- `output/citypulse_dashboard.xlsx` — Excel dashboard with KPIs, charts & 10 analytics sheets
- `output/failure_test_report.txt` — evidence for all 6 failure-injection drills
- `output/cost_comparison.csv` — unindexed vs indexed query scan comparison
