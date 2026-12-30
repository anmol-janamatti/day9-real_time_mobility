"""Part 4 (Zaid): Minimal read-only FastAPI app for CityPulse marts."""

import sqlite3
from pathlib import Path
from fastapi import FastAPI, HTTPException

app = FastAPI(title="CityPulse Mobility API", version="1.0")
DB_PATH = Path("database/citypulse.db")


def query(sql: str):
    if not DB_PATH.exists():
        raise HTTPException(status_code=503, detail="Database not built yet. Run: python run_all.py")
    # Open read-only (analytics role cannot modify raw data)
    conn = sqlite3.connect(f"file:{DB_PATH.as_posix()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql).fetchall()]
    finally:
        conn.close()


@app.get("/")
def home():
    return {
        "project": "CityPulse Mobility Intelligence (Local)",
        "endpoints": ["/scorecard", "/zone-kpis", "/demand-5min", "/revenue", "/reconciliation", "/imbalance"],
    }


@app.get("/scorecard")
def scorecard():
    return query("SELECT * FROM mart_quality_scorecard")


@app.get("/zone-kpis")
def zone_kpis():
    return query("SELECT * FROM mart_zone_kpis")


@app.get("/demand-5min")
def demand_5min(limit: int = 50):
    return query(f"SELECT * FROM mart_demand_5min LIMIT {int(limit)}")


@app.get("/revenue")
def revenue():
    exists = query("SELECT name FROM sqlite_master WHERE type='table' AND name='mart_revenue_daily'")
    if not exists:
        raise HTTPException(status_code=403, detail="Revenue mart is BLOCKED by quality gate.")
    return query("SELECT * FROM mart_revenue_daily")


@app.get("/reconciliation")
def reconciliation():
    return query("SELECT * FROM audit_reconciliation")


@app.get("/imbalance")
def imbalance():
    return query("SELECT * FROM mart_supply_demand")
