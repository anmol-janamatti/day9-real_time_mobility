# Part 4 — Zaid (Reconciliation, 10 Analytics, Excel Dashboard & FastAPI)

## Files in this folder
- `analytics.py` — reconciles trip fares against payments (`PAID`, `UNPAID`, `PARTIALLY_PAID`, `OVERPAID`, `DUPLICATE`, `ORPHAN`), enforces a quality gate that blocks `mart_revenue_daily` if orphan payments exceed 5%, and builds 10 analytical marts.
- `dashboard.py` — builds `output/citypulse_dashboard.xlsx` using `openpyxl` with KPI cards, Data Quality Scorecard, 2 Excel charts, and 11 detailed sheets.
- `api.py` — minimal read-only FastAPI app serving `/scorecard`, `/zone-kpis`, `/demand-5min`, `/revenue`, `/reconciliation`, and `/imbalance`.

## How to run alone
```bash
python analytics.py
python dashboard.py
uvicorn api:app --reload
```
