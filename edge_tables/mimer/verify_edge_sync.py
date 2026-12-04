"""Run the Mimer connector (`fivetran debug`) against the FTTest edge tables and check the result.

Usage (on the VM, after build_edge_tables.py):

    export PATH=/opt/sdk-test-dbs/venv/bin:$PATH
    python verify_edge_sync.py --config ~/scn-run/scn/mimer/scn.config.json \
        --connector ~/scn-run/scn/mimer/connector.py --work ~/scn-run/edge-mimer/work

Checks, in order:
 1. A first sync of all ten edge tables from empty state: nopk synced insert-only with exactly one warning (its
    exact duplicate rows merge: 3 rows), every other table delivered, every row of every table compared field by field with the source, LOB lengths and SHA-256 equal.
 2. Hand-written resume positions (state with an `after` key) for ts9cur (nanosecond ties), ties (string key),
    compositepk (three-column position) and uuidpk (full reload): only the rows after the position arrive.
 3. Nanosecond cursor: the saved cursor is the exact nanosecond text; a row 1 ns later is picked up by the next sync,
    and a row written at exactly the saved cursor value is picked up by the one after.
It only reads the edge tables (the third check adds two rows to FTTest.ts9cur; run build_edge_tables.py again to
reset it). Passwords are never printed.
"""
import argparse
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime
from decimal import Decimal

import duckdb

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_edge_tables import SCHEMA, TABLES, Db, Raw, connect, lob_values  # noqa: E402

SYNCED = list(TABLES)
RESULTS = []


def check(name, ok, detail=""):
    RESULTS.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f": {detail}" if detail else ""), flush=True)



def copy_connector(source_dir, dest):
    """Copy every connector module, requirements.txt and drivers/ from source_dir into dest."""
    for name in sorted(os.listdir(source_dir)):
        path = os.path.join(source_dir, name)
        if (name.endswith(".py") and not name.startswith(".") and name != "scenarios.py") or name == "requirements.txt":
            shutil.copy(path, dest)
        elif name == "drivers" and os.path.isdir(path):
            shutil.copytree(path, os.path.join(dest, name), dirs_exist_ok=True)


class Sync:
    def __init__(self, base, connector, work):
        self.base, self.connector, self.work = base, connector, os.path.abspath(work)
        shutil.rmtree(self.work, ignore_errors=True)
        os.makedirs(self.work)
        self.seq = 0

    def config(self, include):
        path = os.path.join(self.work, "config_" + "_".join(include)[:40] + ".json")
        config = dict(self.base, schemas=SCHEMA, include_tables=",".join(include), exclude_tables="",
                      cursor_columns="updated_at", cursor_overrides="")
        with open(path, "w") as f:
            json.dump(config, f)
        os.chmod(path, 0o600)
        return path

    def project(self, name, state=None):
        path = os.path.join(self.work, name)
        shutil.rmtree(path, ignore_errors=True)
        os.makedirs(path)
        copy_connector(os.path.dirname(self.connector), path)
        with open(os.path.join(path, "state.json"), "w") as f:
            json.dump(state or {}, f)
        return path

    def run(self, path, include, label):
        self.seq += 1
        log_path = os.path.join(self.work, f"{self.seq:02d}_{label}.log")
        with open(log_path, "w") as log:
            proc = subprocess.run(["fivetran", "debug", "--configuration", self.config(include), "--state",
                                   os.path.join(path, "state.json"), "--naming", "SOURCE", "--non-interactive"],
                                  cwd=path, stdout=log, stderr=subprocess.STDOUT, env=dict(os.environ, PYTHONUNBUFFERED="1"),
                                  timeout=1800)
        text = open(log_path).read()
        upserts = re.search(r"Upserts\s*\|\s*(\d+)", text)
        return {"ok": "SYNC SUCCEEDED" in text, "rc": proc.returncode, "text": text, "log": log_path,
                "upserts": int(upserts.group(1)) if upserts else None,
                "state": json.load(open(os.path.join(path, "state.json"))),
                "db": os.path.join(path, "files", "warehouse.db")}


# ---------------------------------------------------------------------------------------------
# Expected destination values
# ---------------------------------------------------------------------------------------------


def columns_of(db, table):
    return db.x("SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION", [SCHEMA, table])


def expected_value(data_type, precision, value):
    """What the connector delivers for a source value mimerpy returned."""
    if value is None:
        return None
    data_type = data_type.lower()
    if data_type == "decimal":
        return value if precision <= 38 else format(value, "f")
    if data_type == "float":
        return float(value) if precision <= 15 else format(value, "f")
    if data_type == "time":
        return value.isoformat()
    if data_type == "boolean":
        return bool(value)
    if data_type in ("interval", "user-defined"):
        return str(value)
    return value


def same(expected, actual, data_type):
    if expected is None or actual is None:
        return expected is None and actual is None
    if isinstance(expected, float):
        # REAL is delivered as a 32-bit FLOAT, DOUBLE PRECISION as a 64-bit DOUBLE
        return math.isclose(expected, actual, rel_tol=1e-6 if data_type.lower() == "real" else 0)
    if isinstance(expected, Decimal):
        return Decimal(str(actual)) == expected
    if isinstance(expected, (bytes, bytearray, memoryview)):
        return bytes(expected) == bytes(actual)
    if isinstance(actual, datetime):
        actual = actual.replace(tzinfo=None)
    return expected == actual


def compare_table(db, dest, table):
    """Field-by-field comparison of every source row with the destination. Returns (ok, summary, diffs)."""
    cols = columns_of(db, table)
    names = [c[0] for c in cols]
    pk = [r[0] for r in db.x("SELECT k.COLUMN_NAME FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE k JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS c "
                             "ON c.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA AND c.CONSTRAINT_NAME = k.CONSTRAINT_NAME "
                             "WHERE k.TABLE_SCHEMA = ? AND k.TABLE_NAME = ? AND c.CONSTRAINT_TYPE = 'PRIMARY KEY' "
                             "ORDER BY k.ORDINAL_POSITION", [SCHEMA, table])]
    source = {}
    for row in db.x(f"SELECT {', '.join(names)} FROM {SCHEMA}.{table}"):
        record = dict(zip(names, row))
        source[tuple(str(record[k]) for k in pk)] = record
    have = dest.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = ? AND lower(table_name) = ?",
                        [SCHEMA, table]).fetchall()
    if not have:
        return len(source) == 0, f"{table}: no destination table, source {len(source)} rows", []
    dest_cols = {c[0].lower(): c[0] for c in have}
    dest_rows = {}
    for row in dest.execute(f'SELECT {", ".join(chr(34) + dest_cols[n.lower()] + chr(34) for n in names)} FROM "{SCHEMA}"."{table}"').fetchall():
        record = dict(zip(names, row))
        dest_rows[tuple(str(record[k]) for k in pk)] = record
    diffs = []
    for key, s_row in source.items():
        d_row = dest_rows.get(key)
        if d_row is None:
            diffs.append((key, "missing"))
            continue
        for name, data_type, precision in cols:
            if not same(expected_value(data_type, precision, s_row[name]), d_row[name], data_type):
                diffs.append((key, name))
    extra = set(dest_rows) - set(source)
    ok = not diffs and not extra and len(dest_rows) == len(source)
    return ok, f"{table}: source {len(source)}, destination {len(dest_rows)}, {len(diffs)} field diffs, {len(extra)} extra", diffs[:5]


# ---------------------------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", required=True)
    parser.add_argument("--connector", required=True, help="the connector.py to test; its folder's modules and requirements are copied into the work directory")
    parser.add_argument("--work", required=True, help="scratch directory (recreated)")
    args = parser.parse_args()
    base = json.load(open(args.config))
    db = Db(connect(base))
    sync = Sync(base, os.path.abspath(args.connector), args.work)

    # 1. First sync of everything, nopk included: it has no primary key and is synced insert-only
    main_dir = sync.project("main")
    res = sync.run(main_dir, TABLES, "first_sync")
    first_state = res["state"]
    check("1a sync succeeded", res["ok"], f"upserts {res['upserts']}")
    expected_upserts = sum(db.x(f"SELECT COUNT(*) FROM {SCHEMA}.{t}")[0][0] for t in SYNCED)
    check("1b upsert count equals rows of the 10 tables", res["upserts"] == expected_upserts,
          f"{res['upserts']} vs {expected_upserts}")
    warnings = re.findall(r"tables? have no primary key and are synced insert-only: ([^\n]*)", res["text"])
    check("1c nopk synced insert-only with exactly one warning", len(warnings) == 1 and "FTTest.nopk" in warnings[0],
          f"{len(warnings)} warning(s): {warnings}")
    dest = duckdb.connect(res["db"], read_only=True)
    delivered = {t.lower() for (t,) in dest.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = ?", [SCHEMA]).fetchall()}
    check("1d nopk delivered with 3 rows (4 source rows, 2 of them exact duplicates)",
          "nopk" in delivered and dest.execute(f'SELECT COUNT(*) FROM "{SCHEMA}"."nopk"').fetchone()[0] == 3)
    check("1e uq (empty, UNIQUE constraint) synced without error and delivered no rows",
          "uq" not in delivered or dest.execute(f'SELECT COUNT(*) FROM "{SCHEMA}"."uq"').fetchone()[0] == 0,
          "table present in destination" if "uq" in delivered else "no destination table (nothing to deliver)")
    for table in SYNCED:
        if table in ("uq", "nopk"):  # nopk has no key to match rows on; 1d checks its rows
            continue
        ok, summary, diffs = compare_table(db, dest, table)
        check(f"1f field-by-field {table}", ok, summary + (f"; {diffs}" if diffs else ""))

    # LOB lengths and hashes against the values the build script wrote
    lobs = {row_id: values for row_id, values in lob_values().items()}
    got = {r[0]: r for r in dest.execute(f'SELECT id, c_clob, c_nclob, c_blob FROM "{SCHEMA}"."lobtest"').fetchall()}
    def digest(value):
        if value is None:
            return None
        raw = value if isinstance(value, (bytes, bytearray)) else value.encode("utf-8")
        return len(value), hashlib.sha256(bytes(raw)).hexdigest()
    bad = [row_id for row_id, expected in lobs.items() if any(digest(e) != digest(g) for e, g in zip(expected, got[row_id][1:]))]
    sizes = {row_id: [None if v is None else len(v) for v in expected] for row_id, expected in lobs.items()}
    check("1g lobtest lengths and SHA-256 equal to the written values", not bad, f"mismatching ids {bad}; (clob chars, nclob chars, blob bytes) per id {sizes}")
    dest.close()

    # 2. Resume from hand-written positions. The rows expected are those strictly after the position in the order
    # the connector reads, counted by the database itself (row-value comparison), so Mimer's collation decides.
    def resume(name, table, after_state, where, params, full=False):
        names = sorted(c[0] for c in columns_of(db, table))
        state = {"mode": "full", "columns": names} if full else {"mode": "incremental", "cursor_column": "updated_at", "columns": names}
        state["after"] = after_state
        path = sync.project(name, {"tables": {f"{SCHEMA}.{table}": state}})
        res = sync.run(path, [table], name)
        expected = db.x(f"SELECT COUNT(*) FROM {SCHEMA}.{table} WHERE {where}", params)[0][0]
        d = duckdb.connect(res["db"], read_only=True)
        arrived = d.execute(f'SELECT COUNT(*) FROM "{SCHEMA}"."{table}"').fetchone()[0]
        d.close()
        extra = ""
        if full:
            extra = f"; 'resuming full reload' logged: {'resuming full reload' in res['text']}"
        ok = res["ok"] and arrived == expected and expected > 0 and (not full or "resuming full reload" in res["text"])
        check(f"2 resume {table}", ok, f"after={after_state}: {arrived} rows arrived, expected {expected}{extra}")
        return res

    resume("resume_ts9cur", "ts9cur", ["2024-01-01 00:00:00.123456200", 2],
           "(updated_at, id) > (CAST(? AS TIMESTAMP(9)), ?)", ["2024-01-01 00:00:00.123456200", 2])
    ts_ids = [r[0] for r in db.x(f"SELECT id FROM {SCHEMA}.ts9cur WHERE (updated_at, id) > (CAST(? AS TIMESTAMP(9)), ?) ORDER BY updated_at, id",
                                 ["2024-01-01 00:00:00.123456200", 2])]
    check("2 resume ts9cur: rows after (200 ns, id 2) are ids 3-6, so the 100 and 200 ns rows are not re-sent", ts_ids == [3, 4, 5, 6], f"{ts_ids}")
    resume("resume_ties", "ties", ["2024-07-01 00:00:00.000000", "k12"],
           "(updated_at, id) > (CAST(? AS TIMESTAMP(6)), ?)", ["2024-07-01 00:00:00.000000", "k12"])
    resume("resume_composite", "compositepk", ["2024-06-01 08:00:00.000000", "north", 1],
           "(updated_at, region, seq) > (CAST(? AS TIMESTAMP(6)), ?, ?)", ["2024-06-01 08:00:00.000000", "north", 1])
    first_uuid = db.x(f"SELECT id FROM {SCHEMA}.uuidpk ORDER BY id")[1][0]
    resume("resume_uuidpk", "uuidpk", [str(first_uuid)], "id > BUILTIN.UUID_FROM_TEXT(?)", [str(first_uuid)], full=True)

    # 3. Nanosecond cursor on the main state (the first sync's state file)
    cursor = first_state["tables"][f"{SCHEMA}.ts9cur"].get("cursor")
    check("3a saved cursor is the exact nanosecond text", cursor == "2024-01-01 00:00:01.000000003", f"{cursor}")
    db.insert("ts9cur", {"id": 7, "updated_at": Raw("TIMESTAMP '2024-01-01 00:00:01.000000004'"), "label": "plus 1 ns"})
    res = sync.run(main_dir, ["ts9cur"], "ts9cur_plus1ns")
    d = duckdb.connect(res["db"], read_only=True)
    ids = sorted(r[0] for r in d.execute(f'SELECT id FROM "{SCHEMA}"."ts9cur"').fetchall())
    d.close()
    new_cursor = res["state"]["tables"][f"{SCHEMA}.ts9cur"].get("cursor")
    check("3b row 1 ns after the cursor is picked up", 7 in ids and new_cursor == "2024-01-01 00:00:01.000000004",
          f"destination ids {ids}, upserts {res['upserts']} (ts9cur rows at or after the old cursor: 6 and 7), cursor now {new_cursor}")
    db.insert("ts9cur", {"id": 8, "updated_at": Raw("TIMESTAMP '2024-01-01 00:00:01.000000004'"), "label": "tie with the cursor"})
    res = sync.run(main_dir, ["ts9cur"], "ts9cur_tie")
    d = duckdb.connect(res["db"], read_only=True)
    ids = sorted(r[0] for r in d.execute(f'SELECT id FROM "{SCHEMA}"."ts9cur"').fetchall())
    d.close()
    check("3c row written at exactly the saved cursor is picked up", 8 in ids, f"destination ids {ids}, upserts {res['upserts']}")

    failed = [name for name, ok, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)} of {len(RESULTS)} checks passed" + (f"; FAILED: {failed}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
