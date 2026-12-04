"""Sync schema FTTEST (all tables included) with the deployed connector via `fivetran debug`, from empty state,
then check what arrived against what build_edge_tables.py created.

Usage (on the VM):

    PATH=/opt/sdk-test-dbs/venv/bin:$PATH python verify_edge_sync.py --config <config.json> \
        --connector <dir with connector.py + requirements.txt> --work <scratch dir>

Prints one line per check (PASS/FAIL/INFO). Writes the sync logs and the DuckDB destination under --work.
Run order: sync 1 (empty state, everything included), then sync 2 (second run from the saved state) and
sync 3 (exclude_tables=Collide, to see whether a name collision can be resolved).
"""
import argparse
import json
import os
import re
import shutil
import subprocess
from datetime import date, datetime, timezone
from decimal import Decimal

import duckdb

SCHEMA = "FTTEST"
results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f": {detail}" if detail else ""), flush=True)


def info(text):
    print(f"[INFO] {text}", flush=True)


def sync(work, config_path, state_path, label):
    log_path = os.path.join(work, f"{label}.log")
    command = ["fivetran", "debug", "--configuration", config_path, "--state", state_path,
               "--naming", "SOURCE", "--non-interactive"]
    with open(log_path, "w") as log:
        proc = subprocess.run(command, cwd=work, stdout=log, stderr=subprocess.STDOUT,
                              env=dict(os.environ, PYTHONUNBUFFERED="1"), timeout=900)
    text = open(log_path).read()
    return proc.returncode, text, log_path


def upserts_by_table(text):
    """Upsert counts per table from the SDK's summary table, e.g. 'FTTEST.STRPK ... 12'."""
    return {m.group(1): int(m.group(2)) for m in re.finditer(r"^\s*([\w.\"{} ]+?)\s*\|\s*(\d+)\s*$", text, re.M)}


def copy_connector(source_dir, dest):
    """Copy every connector module, requirements.txt and drivers/ from source_dir into dest."""
    for name in sorted(os.listdir(source_dir)):
        path = os.path.join(source_dir, name)
        if (name.endswith(".py") and not name.startswith(".") and name != "scenarios.py") or name == "requirements.txt":
            shutil.copy(path, dest)
        elif name == "drivers" and os.path.isdir(path):
            shutil.copytree(path, os.path.join(dest, name), dirs_exist_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", required=True)
    parser.add_argument("--connector", required=True, help="directory holding the connector modules (connector.py, ...) and requirements.txt")
    parser.add_argument("--work", required=True)
    args = parser.parse_args()

    work = os.path.abspath(args.work)
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    copy_connector(args.connector, work)
    base = json.load(open(args.config))

    def write_config(name, **overrides):
        cfg = dict(base, schemas=SCHEMA, include_tables="", exclude_tables="FTMUT_FULL,FTMUT_INC",
                   cursor_columns="updated_at",
                   cursor_overrides="")
        cfg.update(overrides)
        path = os.path.join(work, name)
        with open(path, "w") as f:
            json.dump(cfg, f)
        os.chmod(path, 0o600)
        return path

    config = write_config("config.json")
    state = os.path.join(work, "state.json")
    open(state, "w").write("{}")

    # ---- sync 1: everything included, empty state -------------------------------------------------
    rc, text, log_path = sync(work, config, state, "sync1")
    check("sync 1 succeeded", rc == 0 and "SYNC SUCCEEDED" in text, f"rc {rc}, log {log_path}")
    warnings = [ln.strip() for ln in text.splitlines() if " WARNING " in ln and "Example: Databases" not in ln]
    for w in warnings:
        info("warning: " + w.split("connector", 1)[-1].strip()[:400])
    no_pk = [w for w in warnings if "no primary key" in w]
    check("NOPK synced insert-only, with exactly one warning",
          len(no_pk) == 1 and "FTTEST.NOPK" in no_pk[0] and "1 tables" in no_pk[0] and "insert-only" in no_pk[0])
    coll = [w for w in warnings if "differ only in case or punctuation" in w]
    check("collision tables skipped with one warning naming all three",
          len(coll) == 1 and all(n in coll[0] for n in ("FTTEST.COLCOLLIDE", "FTTEST.COLLIDE", "FTTEST.Collide")))
    check("no other warnings", len(warnings) == len(no_pk) + len(coll), f"{len(warnings)} warnings in total")
    check("strategies logged: 6 incremental, 1 full reload (TYPESDEMO, STRPK, odd, NOPK, CUSTOMERS, ORDERS / COMPOSITEPK)",
          "Syncing 7 tables: 6 incremental, 1 full reload" in text,
          next((ln.split("connector", 1)[-1].strip() for ln in text.splitlines() if "Syncing " in ln), "no line"))
    check("disabled-key info for COMPOSITEPK", "FTTEST.COMPOSITEPK" in "".join(
        ln for ln in text.splitlines() if "disabled (unenforced)" in ln))

    dst = duckdb.connect(os.path.join(work, "files", "warehouse.db"), read_only=True)
    tables = dst.execute("SELECT table_schema, table_name FROM information_schema.tables "
                         "WHERE table_schema NOT IN ('information_schema', 'main') ORDER BY 2").fetchall()
    info("destination tables: " + ", ".join(f"{s}.{t}" for s, t in tables))
    names = {t for _, t in tables}
    expected = {"TYPESDEMO", "STRPK", "COMPOSITEPK", 'odd "name" {x}', "NOPK", "CUSTOMERS", "ORDERS"}
    check("destination holds exactly the 7 synced tables", {n for n in names if not n.startswith("_")} == expected
          or {n.upper() for n in names} == {e.upper() for e in expected}, str(sorted(names)))

    def q(table):
        schema = next(s for s, t in tables if t.upper() == table.upper() or t == table)
        name = next(t for s, t in tables if s == schema and (t.upper() == table.upper() or t == table))
        return '"' + schema.replace('"', '""') + '"."' + name.replace('"', '""') + '"'

    def rows(table, order):
        cur = dst.execute(f"SELECT * FROM {q(table)} ORDER BY {order}")
        cols = [d[0] for d in cur.description]
        return cols, [dict(zip(cols, r)) for r in cur.fetchall()]

    # ---- NOPK: no primary key; the exact duplicate row merges, the other row arrives ---------------
    cols, t = rows("NOPK", '"ID"')
    check("NOPK: 2 rows (ids 1 and 2; the two identical rows became one)",
          [r["ID"] for r in t] == [1, 2], str([r["ID"] for r in t]))

    # ---- TYPESDEMO ---------------------------------------------------------------------------------
    cols, t = rows("TYPESDEMO", '"ID"')
    types = dict(dst.execute("SELECT column_name, data_type FROM information_schema.columns "
                             "WHERE lower(table_name) = 'typesdemo'").fetchall())
    info("TYPESDEMO destination types: " + ", ".join(f"{k}={v}" for k, v in types.items()))
    check("TYPESDEMO: 6 rows", len(t) == 6, str(len(t)))
    by = {r["ID"]: r for r in t}
    r1, r2, r3, r4, r5, r6 = (by[i] for i in (1, 999999999999999999, 3, 4, 5, 6))
    check("TYPESDEMO row 1 scalars", r1["C_BOOL"] is True and r1["C_CHAR"].rstrip() == "abc" and r1["C_INT"] == 42
          and r1["C_BIGINT"] == 9000000000 and Decimal(str(r1["C_DEC_10_2"])) == Decimal("12345678.90")
          and r1["C_DATE"] == date(2024, 2, 29), str({k: r1[k] for k in ("C_BOOL", "C_CHAR", "C_INT", "C_DEC_10_2", "C_DATE")}))
    check("TYPESDEMO DECIMAL(36,0) 35 digits exact", str(r1["C_DEC_36_0"]) == "12345678901234567890123456789012345", str(r1["C_DEC_36_0"]))
    check("TYPESDEMO DECIMAL(36,18) exact", str(r1["C_DEC_36_18"]) == "123456789012345678.123456789012345678", str(r1["C_DEC_36_18"]))
    check("TYPESDEMO DOUBLE not narrowed to float32", r1["C_DOUBLE"] == 3.14159265358979 and r2["C_DOUBLE"] == -1e300
          and r6["C_DOUBLE"] == 1.7e308 and r4["C_DOUBLE"] == 1e-300, f"{r1['C_DOUBLE']!r} {r2['C_DOUBLE']!r} {r6['C_DOUBLE']!r} {r4['C_DOUBLE']!r}")
    check("TYPESDEMO TIMESTAMP(3) and TIMESTAMP(9) (9 truncated to microseconds)",
          r1["C_TS3"] == datetime(2024, 3, 1, 12, 34, 56, 789000) and r1["C_TS9"] == datetime(2024, 3, 1, 12, 34, 56, 123456),
          f"{r1['C_TS3']!r} {r1['C_TS9']!r}")
    ltz = r1["C_TSLTZ"]
    check("TYPESDEMO LOCAL TIME ZONE: 12:00 Berlin (CEST) delivered as 10:00 UTC",
          ltz.replace(tzinfo=None) == datetime(2024, 7, 1, 10, 0, 0, 123456) and (ltz.utcoffset() is None or ltz.utcoffset().total_seconds() == 0), repr(ltz))
    check("TYPESDEMO date and timestamp extremes", r2["C_DATE"] == date(1, 1, 1) and r2["C_TS3"] == datetime(9999, 12, 31, 23, 59, 59, 999000)
          and r4["C_DATE"] == date(9999, 12, 31), f"{r2['C_DATE']!r} {r2['C_TS3']!r} {r4['C_DATE']!r}")
    check("TYPESDEMO extreme integers", r2["ID"] == 999999999999999999 and r2["C_BIGINT"] == -999999999999999999
          and str(r2["C_DEC_36_0"]) == "999999999999999999999999999999999999", f"{r2['C_BIGINT']} {r2['C_DEC_36_0']}")
    check("TYPESDEMO quotes/braces/unicode string intact", r2["C_VARCHAR"] == "'\" {x} {0} %s \\ ünï 日本語 😀", repr(r2["C_VARCHAR"]))
    check("TYPESDEMO strings that look like other types stay strings",
          (r1["C_STRGUESS"], r2["C_STRGUESS"], r4["C_STRGUESS"], r5["C_STRGUESS"], r6["C_STRGUESS"]) == ("t", "123", "2024-01-01", "1.50", "true"),
          str((r1["C_STRGUESS"], r2["C_STRGUESS"], r4["C_STRGUESS"], r5["C_STRGUESS"], r6["C_STRGUESS"])))
    check("TYPESDEMO empty string arrives as NULL (Exasol semantics)", r5["C_VARCHAR_ASCII"] is None and r5["C_CHAR"] is None, "")
    check("TYPESDEMO CHAR(10) keeps its padding", len(r1["C_CHAR"]) == 10, repr(r1["C_CHAR"]))
    check("TYPESDEMO all-NULL row", all(r3[c] is None for c in cols if c not in ("ID", "UPDATED_AT", "_fivetran_synced", "_fivetran_deleted")), "")
    check("TYPESDEMO NULL-cursor row present", r4["UPDATED_AT"] is None and r4["C_VARCHAR"] == "row with NULL updated_at", "")
    info(f"TYPESDEMO interval/geometry/hash: YM={r1['C_IVAL_YM']!r} DS={r1['C_IVAL_DS']!r} GEOM={r1['C_GEOM']!r} HASH={r1['C_HASH']!r}")
    info(f"TYPESDEMO row 2 interval/geometry/hash: YM={r2['C_IVAL_YM']!r} DS={r2['C_IVAL_DS']!r} GEOM={r2['C_GEOM']!r} HASH={r2['C_HASH']!r}")
    info(f"TYPESDEMO row 6 TIMESTAMP(9) {r6['C_TS9']!r}, LTZ (ambiguous 02:30 on 2024-10-27 Berlin) {r6['C_TSLTZ']!r}")

    # ---- STRPK -------------------------------------------------------------------------------------
    cols, s = rows("STRPK", '"K"')
    keys = {r["K"] for r in s}
    want = {"it's", 'say "hi"', "{x}", "{0}", "100%", "back\\slash", "ünï 日本語 😀", " lead and trail ", "semi;colon -- not a comment", "a", "B", "plain"}
    check("STRPK: all 12 keys arrived intact", keys == want, f"missing {sorted(want - keys)} extra {sorted(keys - want)}")
    check("STRPK: TIMESTAMP(9) ties produced no duplicates", len(s) == len(keys) == 12, "")

    # ---- COMPOSITEPK (full reload) -------------------------------------------------------------------
    cols, c = rows("COMPOSITEPK", '"A", "B"')
    check("COMPOSITEPK: 6 rows, composite keys unique", len({(r["A"], r["B"]) for r in c}) == 6 == len(c), "")
    check("COMPOSITEPK: braces/quote keys intact", {(2, "it's"), (10, "{b}")} <= {(r["A"], r["B"]) for r in c}, "")
    check("COMPOSITEPK: full reload logged", "FTTEST.COMPOSITEPK: full reload" in text, "")

    # ---- odd "name" {x} ------------------------------------------------------------------------------
    cols, o = rows('odd "name" {x}', '"id"')
    info('odd "name" {x} destination columns: ' + ", ".join(cols))
    check('odd "name" {x}: 4 rows', len(o) == 4, str(len(o)))
    by = {r["id"]: r for r in o}
    check('odd "name" {x}: LTZ cursor column converted (14:00 CEST = 12:00 UTC, 14:00 CET = 13:00 UTC)',
          by[1]["updated_at"].replace(tzinfo=None) == datetime(2024, 7, 1, 12, 0) and by[2]["updated_at"].replace(tzinfo=None) == datetime(2024, 1, 15, 13, 0),
          f"{by[1]['updated_at']!r} {by[2]['updated_at']!r}")
    check('odd "name" {x}: quoted and braced values intact', by[1]["{brace}"] == "{1}" and by[2]["{brace}"] == "it's" and by[4]["{brace}"] == '"quoted"', "")
    info(f"odd table row 4 (ambiguous Berlin 02:30 on 2024-10-27) updated_at = {by[4]['updated_at']!r}")

    # ---- fixture tables -----------------------------------------------------------------------------
    n_c = dst.execute(f"SELECT COUNT(*) FROM {q('CUSTOMERS')}").fetchone()[0]
    n_o = dst.execute(f"SELECT COUNT(*) FROM {q('ORDERS')}").fetchone()[0]
    check("CUSTOMERS/ORDERS synced as well (1,000 / 10,000)", (n_c, n_o) == (1000, 10000), f"{n_c} / {n_o}")
    dst.close()

    # ---- sync 2: nothing changed; incremental re-reads only boundary + NULL-cursor rows -------------
    rc2, text2, _ = sync(work, config, state, "sync2")
    m = re.search(r"Upserts\s*\|\s*(\d+)", text2)
    info(f"sync 2 (no source changes): rc {rc2}, upserts {m.group(1) if m else '?'}")
    check("sync 2 re-reads only boundary rows, NULL-cursor rows and the full-reload table (2+1+1+6+1+1+1 = 13)",
          bool(m) and int(m.group(1)) == 13, m.group(1) if m else "no count")
    check("sync 2 succeeded", rc2 == 0 and "SYNC SUCCEEDED" in text2, "")

    # ---- sync 3: can a collision be resolved with exclude_tables? ----------------------------------------
    config3 = write_config("config3.json", exclude_tables="Collide")
    state3 = os.path.join(work, "state3.json")
    open(state3, "w").write("{}")
    rc3, text3, _ = sync(work, config3, state3, "sync3_exclude_Collide")
    syncing = next((ln.split("connector", 1)[-1].strip() for ln in text3.splitlines() if "Syncing " in ln), "no 'Syncing' line")
    coll3 = [ln.split("connector", 1)[-1].strip()[:300] for ln in text3.splitlines() if "differ only in case" in ln]
    info(f"sync 3 with exclude_tables=Collide: rc {rc3}; {syncing}; collision warning: {coll3}")

    print(f"\n{sum(results)} of {len(results)} checks passed")


if __name__ == "__main__":
    main()
