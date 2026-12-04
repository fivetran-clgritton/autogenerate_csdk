import collections
import sys
import os

import duckdb

WORK = os.environ.get("CSDK_WORK_DIR", os.path.expanduser("~/csdk-debug"))
for db in sys.argv[1:]:
    con = duckdb.connect(f"{WORK}/tc/{db}/files/warehouse.db", read_only=True)
    rows = con.execute(
        "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns "
        "WHERE column_name NOT LIKE '_fivetran%' AND table_schema NOT IN ('information_schema','main')"
    ).fetchall()
    print("==", db, len(rows), "columns,", len({(r[0], r[1]) for r in rows}), "tables")
    print(" type counts:", dict(collections.Counter(r[3] for r in rows)))
    for r in rows:
        if r[1].lower() == "ftstr":
            print("  ftstr", r[2], r[3])
        if db == "iris" and r[3] in ("DOUBLE", "FLOAT"):
            print("  ", r[1], r[2], r[3])
