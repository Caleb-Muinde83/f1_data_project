import sys, os, duckdb
pd = __import__("pandas"); pd.set_option("display.width", 250); pd.set_option("display.max_columns", 50); pd.set_option("display.max_colwidth", 120)
con = duckdb.connect(os.environ["F1_DUCKDB_PATH"], read_only=True)
print(con.sql(sys.argv[1]).df().to_string())
