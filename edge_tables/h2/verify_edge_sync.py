"""Compare the FTTEST edge tables in H2 with what `fivetran debug` wrote to the local DuckDB destination.

Usage: python verify_edge_sync.py --config scn.config.json --warehouse <project>/files/warehouse.db

Each source value is read with getString (H2's own text) and compared with the destination value after the
conversion the connector documents (integers, DECIMAL, TIMESTAMP, TIMESTAMP WITH TIME ZONE -> UTC, DATE, float,
BOOLEAN, binary, text). NaN is stored as NULL by the SDK. Prints one line per column that differs, and the
destination column types.
"""
import argparse
import json
import math
from datetime import date, datetime, timezone
from decimal import Decimal

import duckdb

from build_edge_tables import Db

TABLES = ["TYPESDEMO", "COMPOSITEPK", "MixedCase", "NUMTEST", "TIES", "CUSTIDX"]
# Differences caused by the local SDK tester, not by the connector (see README.md)
KNOWN = {("TYPESDEMO", "C_REAL"): "subnormal float flushed to 0.0",
         ("TYPESDEMO", "C_DOUBLE"): "subnormal double flushed to 0.0"}
INTEGERS = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT"}


def expected(data_type, text, dest_type):
    """H2 getString text -> the value the destination should hold, or the string 'SKIP' when it is only length-checked."""
    if text is None:
        return None
    if data_type in ("BINARY", "BINARY VARYING", "BINARY LARGE OBJECT", "JAVA_OBJECT"):
        return bytes.fromhex(text)
    if data_type == "JSON":
        return json.loads(text)
    if data_type in INTEGERS:
        return int(text)
    if data_type in ("NUMERIC", "DECFLOAT"):
        return Decimal(text) if dest_type.startswith("DECIMAL") else text
    if data_type in ("REAL", "DOUBLE PRECISION"):
        return None if text == "NaN" else float(text)
    if data_type == "BOOLEAN":
        return text == "TRUE"
    if data_type == "DATE":
        return date.fromisoformat(text)
    if data_type == "TIMESTAMP":
        return datetime.fromisoformat(text[:26])  # fractions beyond microseconds are truncated
    if data_type == "TIMESTAMP WITH TIME ZONE":
        return datetime.fromisoformat(text).astimezone(timezone.utc)
    return text


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--warehouse", required=True)
    args = parser.parse_args()
    db = Db(args.config)
    dst = duckdb.connect(args.warehouse, read_only=True)
    bad = 0
    for table in TABLES:
        cols = db.rows(f"SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA='FTTEST' "
                       f"AND TABLE_NAME='{table}' ORDER BY ORDINAL_POSITION")
        dcols = {c.upper(): (c, t) for c, t in dst.execute(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema='FTTEST' "
            "AND table_name = ?", [table]).fetchall()}
        names = [c for c, _ in cols]
        skip = set()
        binary = {c for c, t in cols if t in ("BINARY", "BINARY VARYING", "BINARY LARGE OBJECT", "JAVA_OBJECT")}
        select = [f'LOWER(RAWTOHEX(CAST("{c}" AS VARBINARY)))' if c in binary else f'"{c}"' for c in names]
        src = db.rows(f"SELECT {', '.join(select)} FROM FTTEST.\"{table}\" ORDER BY 1")
        # key columns = the leading ones that identify a row; compare by position of sort order of the first column(s)
        dest_rows = dst.execute(f'SELECT {", ".join(chr(34) + dcols[c.upper()][0] + chr(34) for c in names if c.upper() in dcols)} '
                                f'FROM FTTEST."{table}"').fetchall()
        present = [c for c in names if c.upper() in dcols]
        npk = {"COMPOSITEPK": 3}.get(table, 1)
        index = {tuple(str(v) for v in r[:npk]): r for r in dest_rows}
        missing = [c for c in names if c.upper() not in dcols]
        diffs = {}
        for row in src:
            key = tuple(row[:npk])
            drow = index.get(key)
            if drow is None:
                diffs.setdefault("ROW MISSING", []).append(key)
                continue
            for i, (name, dtype) in enumerate(cols):
                if name not in present or name in skip:
                    continue
                want = expected(dtype, row[i], dcols[name.upper()][1])
                got = drow[present.index(name)]
                if dtype == "JSON" and isinstance(got, str):
                    got = json.loads(got)
                if dtype in INTEGERS and dcols[name.upper()][1] != "BIGINT":
                    diffs.setdefault(name + " TYPE", []).append((key, "BIGINT", dcols[name.upper()][1]))
                if isinstance(got, datetime) and got.tzinfo is None and isinstance(want, datetime):
                    want = want.replace(tzinfo=None)
                if isinstance(got, Decimal) and isinstance(want, Decimal):
                    ok = got == want
                elif isinstance(got, float) and isinstance(want, float):
                    ok = got == want or (dtype == "REAL" and math.isclose(got, want, rel_tol=1e-7)) or (abs(got) == math.inf and got == want)
                else:
                    ok = got == want
                if not ok:
                    diffs.setdefault(name, []).append((key, want, got))
        known = {k: v for k, v in diffs.items() if (table, k) in KNOWN}
        diffs = {k: v for k, v in diffs.items() if (table, k) not in KNOWN}
        for k, v in known.items():
            print(f"  KNOWN SDK quirk, {table}.{k}: {KNOWN[(table, k)]} {v[:2]}")
        print(f"{table}: source {len(src)}, destination {len(dest_rows)}, missing columns {missing}, "
              f"{'all compared values equal' if not diffs else 'DIFFERENCES: ' + str({k: v[:3] for k, v in diffs.items()})}")
        bad += bool(diffs or missing or len(src) != len(dest_rows))
        print("  destination types:", {dcols[c.upper()][0]: dcols[c.upper()][1] for c in names if c.upper() in dcols}
              if table in ("TYPESDEMO", "NUMTEST") else "(not shown)")
    print("RESULT:", "all tables equal" if not bad else f"{bad} table(s) differ")


if __name__ == "__main__":
    main()
