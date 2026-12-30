# Part 5 — Srawan (Failure Tests, Cost Check & Integration)

## Files in this folder
- `failure_tests.py` — runs all 6 mandatory failure-injection drills on an isolated `database/test_citypulse.db` and writes `output/failure_test_report.txt` & `.csv`:
  1. Duplicate message replay (3x)
  2. Out-of-order trip events
  3. Late GPS event flagging
  4. Poison message quarantine
  5. Partial warehouse load & idempotent rerun
  6. Payment mismatch blocks trusted revenue mart
- `cost_check.py` — compares a full table scan vs a date+zone indexed query using `EXPLAIN QUERY PLAN` and writes `output/cost_comparison.csv`.
- Root integration files included in `srawan.zip`: `run_all.py`, `requirements.txt`, `README.md`.

## How to run alone
```bash
python failure_tests.py
python cost_check.py
```
