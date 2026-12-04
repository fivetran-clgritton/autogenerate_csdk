import os
import sys

import duckdb

WORK = os.environ.get("CSDK_WORK_DIR", os.path.expanduser("~/csdk-debug"))
for db in sys.argv[1:]:
    con = duckdb.connect(f"{WORK}/tc/{db}/files/warehouse.db", read_only=True)
    cols = con.execute(
        "SELECT table_schema, table_name, column_name FROM information_schema.columns "
        "WHERE data_type = 'BIGINT'"
    ).fetchall()
    for schema, table, column in cols:
        lo, hi = con.execute(f'SELECT min("{column}"), max("{column}") FROM "{schema}"."{table}"').fetchone()
        if lo is not None and (abs(lo) > 2**53 or abs(hi) > 2**53):
            print(db, table, column, lo, hi)
