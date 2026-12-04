"""Failure-midway test of one csdk connector against a throwaway table (run on the test VM).

Usage: python tests/csdk/fault_injection.py <db>   (h2, cubrid, exasol, mimer, iris)

Needs the verify/ package from the verification harness (its source writers) and a source config per
database in $CSDK_CONFIG_DIR (default ~/verify-run/local/<db>.config.json). Reads the connector from the
repo folder <db>/ (override with $CSDK_CONNECTOR_ROOT) and works in $CSDK_WORK_DIR (default ~/csdk-debug).

Creates <SCHEMA>.FTFI_TMP (id primary key, val) with N rows, syncs only that table with the
connector's own code in `fivetran debug` mode (programmatic connector.debug), and makes the sync
fail by raising from op.upsert after K upserts. Always drops the table afterwards.
"""

import json
import os
import shutil
import subprocess
import sys
import time

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO)
from verify.writers import WRITERS  # noqa: E402  (the harness's source writers)

N = 250_000
FAIL_AT = 130_000  # fails after a checkpoint at 100,000 rows (the row cap of a narrow table)
EARLY_FAIL_AT = 50_000  # fails before the first checkpoint
HOME = os.path.expanduser("~")
BASE = os.environ.get("CSDK_WORK_DIR", f"{HOME}/csdk-debug")
CONNECTORS = os.environ.get("CSDK_CONNECTOR_ROOT", REPO)
CONFIGS = os.environ.get("CSDK_CONFIG_DIR", f"{HOME}/verify-run/local")
PY = os.environ.get("CSDK_PYTHON", f"{HOME}/verify-venv/bin/python")

# schema, table, id column, val column, include_tables entry
DIALECTS = {
    "h2": ("FTTEST", "FTFI_TMP", "ID", "VAL"),
    "exasol": ("FTTEST", "FTFI_TMP", "ID", "VAL"),
    "cubrid": ("FTTEST", "ftfi_tmp", "id", "val"),
    "mimer": ("FTTest", "ftfi_tmp", "id", "val"),
    "iris": ("FTTest", "ftfi_tmp", "id", "val"),
}

RUNNER = '''
import json, os, sys
mode, fail_at = sys.argv[1], int(sys.argv[2])
import connector, sync
configuration = json.load(open("configuration.json"))
state = json.load(open("files/state.json")) if os.path.exists("files/state.json") else None
if fail_at:
    real_op, calls = sync.op, [0]
    class Proxy:
        def __getattr__(self, name):
            return getattr(real_op, name)
        def upsert(self, *a, **k):
            calls[0] += 1
            if calls[0] >= fail_at:
                raise RuntimeError("INJECTED FAILURE at upsert %d" % calls[0])
            return real_op.upsert(*a, **k)
    sync.op = Proxy()
connector.connector.debug(configuration=configuration, state=state)
'''


def q(name):
    return '"' + name + '"'


class Case:
    def __init__(self, db):
        self.db = db
        self.schema, self.table, self.idc, self.valc = DIALECTS[db]
        self.ref = f"{q(self.schema)}.{q(self.table)}"
        source = json.load(open(f"{CONFIGS}/{db}.config.json"))
        self.source = source
        self.writer = WRITERS[db](source)
        if db in ("h2", "cubrid"):
            from verify.sources import prestart_jvm

            prestart_jvm([f"{CONFIGS}/{db}.config.json"])
        self.writer.open()
        self.dir = f"{BASE}/fi/{db}"
        self.report = {"db": db, "rows": N, "steps": []}

    # ---- source side
    def sql(self, text):
        self.writer.execute(text)

    def drop(self):
        try:
            self.sql(f"DROP TABLE {self.ref}")
        except Exception:
            pass

    def count(self):
        return self.scalar(f"SELECT COUNT(*) FROM {self.ref}")

    def scalar(self, text):
        return self.writer._fetch(text)[0][0]

    def create_and_fill(self):
        self.drop()
        self.sql(
            f"CREATE TABLE {self.ref} ({q(self.idc)} INTEGER PRIMARY KEY, {q(self.valc)} VARCHAR(20))"
        )
        i, v = q(self.idc), q(self.valc)
        db = self.db
        if db == "h2":
            self.sql(f"INSERT INTO {self.ref} SELECT X, 'v' FROM SYSTEM_RANGE(1, {N})")
        elif db == "exasol":
            self.sql(f"INSERT INTO {self.ref} SELECT LEVEL, 'v' FROM DUAL CONNECT BY LEVEL <= {N}")
        elif db == "cubrid":
            self.sql(
                f"INSERT INTO {self.ref} SELECT ROWNUM, 'v' FROM db_class a, db_class b, "
                f"db_class c WHERE ROWNUM <= {N}"
            )
        elif db == "mimer":
            cursor = self.writer.conn.cursor()
            for start in range(1, N + 1, 10_000):
                cursor.executemany(
                    f"INSERT INTO {self.ref} ({i}, {v}) VALUES (?, ?)",
                    [(n, "v") for n in range(start, min(start + 10_000, N + 1))],
                )
            self.writer.conn.commit()
            cursor.close()
        else:  # iris
            from sqlalchemy import text

            for start in range(1, N + 1, 10_000):
                self.writer.conn.execute(
                    text(f"INSERT INTO {self.ref} ({i}, {v}) VALUES (:i, :v)"),
                    [{"i": n, "v": "v"} for n in range(start, min(start + 10_000, N + 1))],
                )
            self.writer.conn.commit()
        got = self.count()
        assert int(got) == N, f"expected {N} rows, found {got}"

    # ---- connector side
    def prepare_dir(self):
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir)
        for name in os.listdir(f"{CONNECTORS}/{self.db}"):
            if name.endswith(".py") or name == "requirements.txt":
                shutil.copy(f"{CONNECTORS}/{self.db}/{name}", self.dir)
        if os.path.isdir(f"{CONNECTORS}/{self.db}/drivers"):
            shutil.copytree(f"{CONNECTORS}/{self.db}/drivers", f"{self.dir}/drivers")
        configuration = dict(self.source)
        configuration["include_tables"] = f"{self.schema}.{self.table}"
        path = f"{self.dir}/configuration.json"
        with open(path, "w") as handle:
            json.dump(configuration, handle)
        os.chmod(path, 0o600)
        with open(f"{self.dir}/run_fi.py", "w") as handle:
            handle.write(RUNNER)
        os.makedirs(f"{BASE}/fi/logs", exist_ok=True)

    def run(self, label, fail_at=0):
        started = time.time()
        log_path = f"{BASE}/fi/logs/{self.db}.{label}.log"
        with open(log_path, "w") as log:
            code = subprocess.call(
                [PY, "run_fi.py", label, str(fail_at)],
                cwd=self.dir,
                stdout=log,
                stderr=log,
                env={**os.environ, "PATH": f"{HOME}/verify-venv/bin:" + os.environ["PATH"]},
            )
        text = open(log_path, errors="replace").read()
        step = {
            "step": label,
            "exit": code,
            "seconds": round(time.time() - started),
            "truncated_msgs": text.count("truncated"),
            "resuming_log": "resuming full reload" in text,
            "injected": "INJECTED FAILURE" in text,
            "succeeded": "SYNC SUCCEEDED" in text,
            "failed": "SYNC FAILED" in text,
        }
        step.update(self.warehouse())
        step["state"] = self.state()
        self.report["steps"].append(step)
        return step

    def state(self):
        path = f"{self.dir}/files/state.json"
        if not os.path.exists(path):
            return None
        tables = json.load(open(path)).get("tables", {})
        return {
            key: {k: v for k, v in value.items() if k in ("mode", "after")}
            for key, value in tables.items()
        }

    def warehouse(self):
        import duckdb

        path = f"{self.dir}/files/warehouse.db"
        if not os.path.exists(path):
            return {"warehouse": None}
        con = duckdb.connect(path, read_only=True)
        try:
            found = con.execute(
                "SELECT table_schema, table_name FROM information_schema.tables "
                "WHERE lower(table_name) = ?",
                [self.table.lower()],
            ).fetchall()
            out = {"warehouse": None}
            if found:
                schema, name = found[0]
                full = f'"{schema}"."{name}"'
                cols = [r[0] for r in con.execute(f"DESCRIBE {full}").fetchall()]
                idc = next(c for c in cols if c.lower() == "id")
                valc = next(c for c in cols if c.lower() == "val")
                flag = next((c for c in cols if c.lower() == "_fivetran_deleted"), None)
                live = f"NOT {flag}" if flag else "true"
                row = con.execute(
                    f"SELECT count(*) FILTER (WHERE {live}), "
                    f"count(*) FILTER (WHERE {live} AND {valc} = 'w'), "
                    f"count(*) FILTER (WHERE {live} AND {valc} = 'v'), "
                    f"count(*) FILTER (WHERE NOT ({live})) FROM {full}"
                ).fetchone()
                out["warehouse"] = {
                    "live_rows": row[0],
                    "live_new_value": row[1],
                    "live_old_value": row[2],
                    "flagged_deleted": row[3],
                    "id5_live": con.execute(
                        f"SELECT count(*) FROM {full} WHERE {idc} = 5 AND {live}"
                    ).fetchone()[0],
                    "id200000_live": con.execute(
                        f"SELECT count(*) FROM {full} WHERE {idc} = 200000 AND {live}"
                    ).fetchone()[0],
                }
            for schema, name in con.execute(
                "SELECT table_schema, table_name FROM information_schema.columns "
                "WHERE column_name = 'key' INTERSECT SELECT table_schema, table_name FROM "
                "information_schema.columns WHERE column_name = 'value'"
            ).fetchall():
                rows = con.execute(
                    f'SELECT value FROM "{schema}"."{name}" WHERE key = \'deferred_truncates\''
                ).fetchall()
                out["deferred_truncates_kept"] = rows[0][0] if rows else ""
            return out
        finally:
            con.close()

    def finish(self):
        self.drop()
        try:
            os.remove(f"{self.dir}/configuration.json")
        except OSError:
            pass
        self.writer.close()


def main(db):
    case = Case(db)
    try:
        case.create_and_fill()
        case.report["source_rows_at_start"] = N
        case.prepare_dir()
        case.run("A_control")
        case.sql(f"UPDATE {case.ref} SET {q(case.valc)} = 'w'")
        case.run("B_fails_after_checkpoint", FAIL_AT)
        case.sql(f"DELETE FROM {case.ref} WHERE {q(case.idc)} IN (5, 200000)")
        case.report["source_rows_after_delete"] = int(case.count())
        case.run("C_resume")
        case.run("D_next_full_reload")
        case.run("E_fails_before_checkpoint", EARLY_FAIL_AT)
        case.run("F_after_early_failure")
    finally:
        case.finish()
        case.report["table_dropped"] = True
    print(json.dumps(case.report, indent=1, default=str))


if __name__ == "__main__":
    main(sys.argv[1])
