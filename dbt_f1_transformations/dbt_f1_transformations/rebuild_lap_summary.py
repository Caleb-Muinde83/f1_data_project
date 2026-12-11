"""Rebuild fct_telemetry_lap_summary in scoped chunks, only for sessions that contain a brake=104 ('no data') sample.

Run from dbt_f1_transformations/ with F1_DUCKDB_PATH and F1_RAW_DATA_PATH set and the venv active:
    python rebuild_lap_summary.py --dry-run     # only counts, changes nothing
    python rebuild_lap_summary.py               # rebuilds in chunks
Close the Streamlit dashboard and any Airflow dbt task first: dbt needs the DuckDB write lock.
"""
import argparse, json, os, subprocess, sys, time
import duckdb

ap = argparse.ArgumentParser()
ap.add_argument("--dry-run", action="store_true")
ap.add_argument("--chunk", type=int, default=40)
args = ap.parse_args()

DB = os.environ.get("F1_DUCKDB_PATH")
if not DB or "airflow" not in DB.replace("\\", "/"):
    sys.exit(f"F1_DUCKDB_PATH is {DB!r}: it must point at airflow/data/warehouse/f1_local_warehouse.duckdb. Set it first.")
if not os.environ.get("F1_RAW_DATA_PATH"):
    sys.exit("F1_RAW_DATA_PATH is not set (expected F:/DaTech/f1_data_project/airflow/data/raw).")

con = duckdb.connect(DB, read_only=True)
keys = [r[0] for r in con.execute(
    "SELECT DISTINCT session_key FROM fct_telemetry WHERE brake > 100 AND lap_number IS NOT NULL ORDER BY 1").fetchall()]
before = con.execute("SELECT COUNT(*) FROM fct_telemetry_lap_summary").fetchone()[0]
con.close()                                    # dbt needs the write lock

n_chunks = -(-len(keys) // args.chunk)
print(f"{len(keys)} sessions contain a brake=104 sample -> {n_chunks} chunks of {args.chunk}; lap-summary rows before: {before}")
if args.dry_run:
    sys.exit(0)

t0 = time.time()
for i in range(0, len(keys), args.chunk):
    chunk = keys[i:i + args.chunk]
    cmd = ["dbt", "run", "--profiles-dir", ".", "--target", "dev", "--select", "fct_telemetry_lap_summary",
           "--vars", json.dumps({"session_keys": chunk})]
    t = time.time()
    r = subprocess.run(cmd, capture_output=True, text=True)
    print(f"chunk {i // args.chunk + 1}/{n_chunks} ({len(chunk)} sessions): {'OK' if r.returncode == 0 else 'FAILED'} in {time.time() - t:.0f}s", flush=True)
    if r.returncode != 0:
        print(r.stdout[-2500:])
        sys.exit(1)
print(f"done in {(time.time() - t0) / 60:.1f} min")

con = duckdb.connect(DB, read_only=True)
q = lambda s: con.execute(s).fetchall()
print("rows after (must equal before):", q("SELECT COUNT(*) FROM fct_telemetry_lap_summary"))
print("braking_fraction, five sessions:", q(
    "SELECT session_key, ROUND(AVG(braking_fraction),4) FROM fct_telemetry_lap_summary "
    "WHERE session_key IN (9673,9998,11240,11241,11245) GROUP BY 1 ORDER BY 1"))
print("stationary time coverage by year (stops, with stationary time):", q(
    "SELECT s.year, COUNT(*), COUNT(p.stationary_time_seconds) FROM fct_pit_stops p JOIN dim_sessions s USING(session_key) GROUP BY 1 ORDER BY 1"))
print("pit-lane warn rows: total vs in sessions with a red flag:", q(
    "WITH w AS (SELECT session_key, COUNT(*) AS n FROM fct_pit_stops WHERE pit_lane_time_seconds < 10 OR pit_lane_time_seconds > 120 GROUP BY 1) "
    "SELECT SUM(n), SUM(CASE WHEN session_key IN (SELECT session_key FROM fct_safety_car_events WHERE track_status = 'RED') THEN n END) FROM w"))