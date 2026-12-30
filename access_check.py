"""Part 1 (Anmol): Simple IAM role simulation & ID masking demo."""

import hashlib
import sqlite3
from pathlib import Path

DB_PATH = Path("database/citypulse.db")

ROLE_PERMISSIONS = {
    "ingestion": {"read": ["raw_*"], "write": ["raw_*"]},
    "processing": {"read": ["raw_*", "refined_*"], "write": ["refined_*", "audit_*"]},
    "analytics": {"read": ["mart_*"], "write": []},
}


def mask_id(raw_id: str) -> str:
    """Pseudonymise sensitive IDs (e.g. rider_id) with a short SHA-256 hash."""
    return "MASK_" + hashlib.sha256(str(raw_id).encode()).hexdigest()[:10]


def can_access(role: str, action: str, table: str) -> bool:
    patterns = ROLE_PERMISSIONS.get(role, {}).get(action, [])
    return any(table.startswith(p.replace("*", "")) for p in patterns)


def run_access_demo(db_path: Path = DB_PATH):
    print("IAM Access Check:")
    checks = [
        ("analytics", "read", "mart_zone_kpis"),
        ("analytics", "write", "raw_trips"),
        ("ingestion", "write", "raw_trips"),
        ("processing", "write", "refined_trips"),
    ]
    for role, action, table in checks:
        status = "ALLOWED" if can_access(role, action, table) else "DENIED"
        print(f"  role={role:<10} action={action:<5} table={table:<15} -> {status}")

    print(f"  Masking example: rider_id 'R0123' -> '{mask_id('R0123')}'")

    # Prove SQLite read-only enforcement for analytics users
    if db_path.exists():
        ro_conn = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True)
        try:
            ro_conn.execute("DELETE FROM raw_trips")
            print("  ERROR: analytics write should have been blocked!")
        except sqlite3.OperationalError:
            print("  SQLite Read-Only Check: analytics DELETE on raw_trips BLOCKED as expected.")
        finally:
            ro_conn.close()


if __name__ == "__main__":
    run_access_demo()
