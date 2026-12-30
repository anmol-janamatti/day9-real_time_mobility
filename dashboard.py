"""Part 4 (Zaid): Build an Excel dashboard with KPI cards, tables & charts."""

import sqlite3
from pathlib import Path
import pandas as pd
from openpyxl import Workbook
from openpyxl.chart import BarChart, Reference
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from openpyxl.utils.dataframe import dataframe_to_rows

DB_PATH = Path("database/citypulse.db")
OUT_PATH = Path("output/citypulse_dashboard.xlsx")

HEADER_FILL = PatternFill("solid", fgColor="1F4E78")
HEADER_FONT = Font(color="FFFFFF", bold=True, size=11)
CARD_FILL = PatternFill("solid", fgColor="D9E1F2")
TITLE_FILL = PatternFill("solid", fgColor="16365C")


def write_df_sheet(wb: Workbook, title: str, df: pd.DataFrame):
    ws = wb.create_sheet(title=title)
    for r_idx, row in enumerate(dataframe_to_rows(df, index=False, header=True), start=1):
        ws.append(row)
        if r_idx == 1:
            for c_idx in range(1, len(row) + 1):
                cell = ws.cell(row=1, column=c_idx)
                cell.fill = HEADER_FILL
                cell.font = HEADER_FONT
                cell.alignment = Alignment(horizontal="center")

    ws.freeze_panes = "A2"
    for col_idx, col_name in enumerate(df.columns, start=1):
        max_len = max(len(str(col_name)), df[col_name].astype(str).map(len).max() if not df.empty else 0)
        ws.column_dimensions[get_column_letter(col_idx)].width = min(max_len + 4, 40)


def build_excel_dashboard(db_path: Path = DB_PATH, out_path: Path = OUT_PATH):
    out_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)

    zone_kpis = pd.read_sql_query("SELECT * FROM mart_zone_kpis", conn)
    demand_5m = pd.read_sql_query("SELECT * FROM mart_demand_5min LIMIT 500", conn)
    veh_util = pd.read_sql_query("SELECT * FROM mart_vehicle_util", conn)
    cancels = pd.read_sql_query("SELECT * FROM mart_cancellations", conn)
    drivers = pd.read_sql_query("SELECT * FROM mart_driver_daily LIMIT 300", conn)
    gps_fresh = pd.read_sql_query("SELECT * FROM mart_gps_freshness", conn)
    incidents = pd.read_sql_query("SELECT * FROM mart_incidents_zone", conn)
    imbalance = pd.read_sql_query("SELECT * FROM mart_supply_demand", conn)
    recon = pd.read_sql_query("SELECT * FROM audit_reconciliation", conn)
    scorecard = pd.read_sql_query("SELECT * FROM mart_quality_scorecard", conn)
    rejected = pd.read_sql_query("SELECT topic, event_id, reason_code, logged_at FROM audit_rejected_events", conn)

    has_rev = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='mart_revenue_daily'"
    ).fetchone()
    revenue = pd.read_sql_query("SELECT * FROM mart_revenue_daily", conn) if has_rev else pd.DataFrame(
        {"status": ["BLOCKED BY QUALITY GATE"]}
    )
    conn.close()

    wb = Workbook()
    ws = wb.active
    ws.title = "Dashboard"

    # Title Banner
    ws.merge_cells("A1:I1")
    title_cell = ws["A1"]
    title_cell.value = "CityPulse Mobility Intelligence Dashboard"
    title_cell.fill = TITLE_FILL
    title_cell.font = Font(color="FFFFFF", bold=True, size=16)
    title_cell.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 32

    # KPI Cards
    total_trips = int(zone_kpis["total_trips"].sum()) if not zone_kpis.empty else 0
    comp_trips = int(zone_kpis["completed_trips"].sum()) if not zone_kpis.empty else 0
    avg_wait = round(float(zone_kpis["avg_pickup_wait_min"].mean()), 1) if not zone_kpis.empty else 0
    net_rev = round(float(revenue["net_revenue"].sum()), 2) if "net_revenue" in revenue.columns else 0
    active_veh = int(veh_util["active_vehicles"].sum()) if not veh_util.empty else 0
    kpis = [
        ("Total Trips", total_trips),
        ("Completed Trips", comp_trips),
        ("Net Revenue ($)", net_rev),
        ("Avg Wait (min)", avg_wait),
        ("Active Vehicles", active_veh),
        ("Quarantined", len(rejected)),
    ]
    for idx, (label, value) in enumerate(kpis):
        col = idx + 1
        c_lbl = ws.cell(row=3, column=col, value=label)
        c_val = ws.cell(row=4, column=col, value=value)
        c_lbl.fill = HEADER_FILL
        c_lbl.font = Font(color="FFFFFF", bold=True, size=10)
        c_lbl.alignment = Alignment(horizontal="center")
        c_val.fill = CARD_FILL
        c_val.font = Font(bold=True, size=14)
        c_val.alignment = Alignment(horizontal="center")
        ws.column_dimensions[get_column_letter(col)].width = 18

    # Mini Data Tables on Dashboard (source for charts)
    ws.cell(row=6, column=1, value="Trips by Pickup Zone").font = Font(bold=True, size=12)
    ws.cell(row=7, column=1, value="Zone").fill = HEADER_FILL
    ws.cell(row=7, column=2, value="Total Trips").fill = HEADER_FILL
    ws.cell(row=7, column=3, value="Completed").fill = HEADER_FILL
    for c in (1, 2, 3):
        ws.cell(row=7, column=c).font = HEADER_FONT
    for i, r in zone_kpis.iterrows():
        ws.cell(row=8 + i, column=1, value=r["pickup_zone"])
        ws.cell(row=8 + i, column=2, value=int(r["total_trips"]))
        ws.cell(row=8 + i, column=3, value=int(r["completed_trips"]))

    # Data Quality Scorecard on Dashboard
    ws.cell(row=6, column=5, value="Data Quality Scorecard").font = Font(bold=True, size=12)
    ws.cell(row=7, column=5, value="Metric").fill = HEADER_FILL
    ws.cell(row=7, column=6, value="Value").fill = HEADER_FILL
    ws.cell(row=7, column=5).font = HEADER_FONT
    ws.cell(row=7, column=6).font = HEADER_FONT
    ws.column_dimensions["E"].width = 30
    ws.column_dimensions["F"].width = 16
    for i, r in scorecard.iterrows():
        ws.cell(row=8 + i, column=5, value=r["metric"])
        ws.cell(row=8 + i, column=6, value=r["value"])

    # Payment Reconciliation mini table (row 16)
    ws.cell(row=15, column=1, value="Payment Reconciliation Summary").font = Font(bold=True, size=12)
    ws.cell(row=16, column=1, value="Status").fill = HEADER_FILL
    ws.cell(row=16, column=2, value="Count").fill = HEADER_FILL
    ws.cell(row=16, column=1).font = HEADER_FONT
    ws.cell(row=16, column=2).font = HEADER_FONT
    for i, r in recon.iterrows():
        ws.cell(row=17 + i, column=1, value=r["recon_status"])
        ws.cell(row=17 + i, column=2, value=int(r["record_count"]))

    # Chart 1: Trips by Zone
    c1 = BarChart()
    c1.title = "Trips by Pickup Zone"
    c1.y_axis.title = "Trips"
    data1 = Reference(ws, min_col=2, max_col=3, min_row=7, max_row=7 + len(zone_kpis))
    cats1 = Reference(ws, min_col=1, min_row=8, max_row=7 + len(zone_kpis))
    c1.add_data(data1, titles_from_data=True)
    c1.set_categories(cats1)
    c1.width = 16
    c1.height = 8
    ws.add_chart(c1, "A25")

    # Chart 2: Payment Reconciliation Breakdown
    c2 = BarChart()
    c2.title = "Payment Reconciliation Counts"
    c2.y_axis.title = "Records"
    data2 = Reference(ws, min_col=2, min_row=16, max_row=16 + len(recon))
    cats2 = Reference(ws, min_col=1, min_row=17, max_row=16 + len(recon))
    c2.add_data(data2, titles_from_data=True)
    c2.set_categories(cats2)
    c2.width = 16
    c2.height = 8
    ws.add_chart(c2, "E25")

    # Detailed Analytics Tabs (10 queries + reconciliation + quarantine)
    sheets = [
        ("Zone KPIs", zone_kpis),
        ("5min Demand", demand_5m),
        ("Vehicle Util", veh_util),
        ("Cancellations", cancels),
        ("Driver Daily", drivers),
        ("Revenue", revenue),
        ("GPS Freshness", gps_fresh),
        ("Incidents", incidents),
        ("Supply Demand", imbalance),
        ("Reconciliation", recon),
        ("Rejected Events", rejected),
    ]
    for name, df in sheets:
        write_df_sheet(wb, name, df)

    wb.save(out_path)
    print(f"Excel dashboard saved to '{out_path}' ({len(wb.sheetnames)} tabs).")


if __name__ == "__main__":
    build_excel_dashboard()
