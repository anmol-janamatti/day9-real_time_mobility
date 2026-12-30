"""Master runner that executes all 5 team parts end-to-end."""

from generate_data import generate_all
from landing import land_files
from access_check import run_access_demo
from stream_processor import process_streams
from warehouse import build_warehouse
from analytics import run_analytics
from dashboard import build_excel_dashboard
from failure_tests import run_all_tests
from cost_check import run_cost_check


def main():
    print("=" * 60)
    print("CITYPULSE MOBILITY INTELLIGENCE PIPELINE (LOCAL)")
    print("=" * 60)

    print("\n[1/5] Anmol: Generating data & landing files...")
    generate_all()
    land_files()

    print("\n[2/5] Apurva: Validating, deduplicating & windowing streams...")
    process_streams()

    print("\n[3/5] Adarsh: Loading SQLite warehouse & reconstructing trips...")
    build_warehouse()

    print("\n[4/5] Zaid: Reconciling payments, running 10 analytics & Excel dashboard...")
    run_analytics()
    build_excel_dashboard()
    run_access_demo()

    print("\n[5/5] Srawan: Running 6 failure tests & query cost check...")
    run_all_tests()
    run_cost_check()

    print("\n" + "=" * 60)
    print("ALL DONE!")
    print("Database : database/citypulse.db")
    print("Dashboard: output/citypulse_dashboard.xlsx")
    print("API      : uvicorn api:app --reload")
    print("=" * 60)


if __name__ == "__main__":
    main()
