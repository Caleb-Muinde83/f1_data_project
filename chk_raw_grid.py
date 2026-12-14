import os, duckdb
import pandas as pd
pd.set_option("display.width", 250); pd.set_option("display.max_columns", 50)
raw = os.environ["F1_RAW_DATA_PATH"]
con = duckdb.connect(os.environ["F1_DUCKDB_PATH"], read_only=True)
ids = "(11420, 11436)"
print("raw starting_grid rows:")
try:
    print(con.sql(f"SELECT session_key, COUNT(*) n FROM read_parquet('{raw}/starting_grid_*_extracted.parquet') WHERE session_key IN {ids} GROUP BY 1").df())
except Exception as e:
    print("  ", str(e)[:200])
print("raw files named for these sessions:")
import glob
print([os.path.basename(f) for f in glob.glob(raw + "/starting_grid_*") ][-5:], len(glob.glob(raw + "/starting_grid_*")), "starting_grid files total")
print("qualifying sessions of these weekends:")
print(con.sql("SELECT s.session_key, s.session_name, s.session_type, (SELECT COUNT(*) FROM fct_race_results r WHERE r.session_key = s.session_key) results FROM dim_sessions s WHERE s.meeting_key IN (SELECT meeting_key FROM dim_sessions WHERE session_key IN (11420, 11436)) ORDER BY s.session_start_time").df().to_string())
print("most recent races and whether they have a grid:")
print(con.sql("SELECT s.session_key, s.circuit_short_name, s.session_start_time, (SELECT COUNT(*) FROM stg_starting_grid g WHERE g.session_key = s.session_key) grid_rows FROM dim_sessions s WHERE s.session_type = 'Race' AND s.year = 2026 ORDER BY s.session_start_time DESC LIMIT 6").df().to_string())
