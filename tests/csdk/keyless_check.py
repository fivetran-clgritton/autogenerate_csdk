"""Check how a connector syncs one table that has no primary key.

Runs `fivetran debug` twice (second run from the saved state) against a single table and checks:
  1. both syncs succeed;
  2. the first sync raises exactly one warning that names the table as having no primary key;
  3. the destination table holds one row per distinct source row (rows that are exact duplicates
     merge, because Fivetran hashes every value into _fivetran_id);
  4. the second sync, with no source change, adds no rows.

Run it on the test VM, with the venv that has the SDK CLI and the database driver:

    python tests/csdk/keyless_check.py --connector iris --config scratch.config.json \
        --schema FTTest --table nopk --work /tmp/keyless-iris --expected-rows 4

The config is a scratch file outside the repo with the connection settings; the script overrides
schemas, include_tables and cursor_columns. --expected-rows is the number of distinct rows.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys

import duckdb

results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f": {detail}" if detail else ""), flush=True)


def copy_connector(source_dir, dest):
    """Copy every connector module, requirements.txt and drivers/ from source_dir into dest."""
    for name in sorted(os.listdir(source_dir)):
        path = os.path.join(source_dir, name)
        if (name.endswith(".py") and not name.startswith(".") and name != "scenarios.py") or (
            name == "requirements.txt"
        ):
            shutil.copy(path, dest)
        elif name == "drivers" and os.path.isdir(path):
            shutil.copytree(path, os.path.join(dest, name), dirs_exist_ok=True)


def run_sync(work, config_path, state_path, label):
    log_path = os.path.join(work, f"{label}.log")
    command = [
        "fivetran",
        "debug",
        "--configuration",
        config_path,
        "--state",
        state_path,
        "--naming",
        "SOURCE",
        "--non-interactive",
    ]
    with open(log_path, "w") as log:
        process = subprocess.run(
            command,
            cwd=work,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=dict(os.environ, PYTHONUNBUFFERED="1"),
            timeout=900,
        )
    return process.returncode, open(log_path).read()


def count_rows(work, table):
    destination = duckdb.connect(os.path.join(work, "files", "warehouse.db"), read_only=True)
    try:
        found = destination.execute(
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE lower(table_name) = ?",
            [table.lower()],
        ).fetchall()
        if not found:
            return None
        schema_name, table_name = found[0]
        return destination.execute(f'SELECT count(*) FROM "{schema_name}"."{table_name}"').fetchone()[0]
    finally:
        destination.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--connector", required=True, help="the connector directory")
    parser.add_argument("--config", required=True, help="scratch config with the connection settings")
    parser.add_argument("--schema", required=True, help="the source schema of the table")
    parser.add_argument("--table", required=True, help="the table without a primary key")
    parser.add_argument("--work", required=True, help="scratch directory; it is emptied")
    parser.add_argument("--expected-rows", type=int, required=True, help="distinct rows in the table")
    parser.add_argument("--cursor-columns", default="updated_at")
    args = parser.parse_args()

    work = os.path.abspath(args.work)
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    copy_connector(args.connector, work)
    config = dict(
        json.load(open(args.config)),
        schemas=args.schema,
        include_tables=args.table,
        exclude_tables="",
        cursor_columns=args.cursor_columns,
        cursor_overrides="",
    )
    config_path = os.path.join(work, "config.json")
    with open(config_path, "w") as handle:
        json.dump(config, handle)
    os.chmod(config_path, 0o600)
    state_path = os.path.join(work, "state.json")
    open(state_path, "w").write("{}")

    code, text = run_sync(work, config_path, state_path, "sync1")
    check("sync 1 succeeded", code == 0 and "SYNC SUCCEEDED" in text, f"exit code {code}")
    warnings = [line for line in text.splitlines() if "no primary key" in line and "WARNING" in line]
    check(
        "one warning names the table as having no primary key",
        len(warnings) == 1 and args.table.lower() in warnings[0].lower(),
        f"{len(warnings)} warning(s)",
    )
    first = count_rows(work, args.table)
    check(
        f"destination holds {args.expected_rows} rows (one per distinct source row)",
        first == args.expected_rows,
        f"found {first}",
    )

    code, text = run_sync(work, config_path, state_path, "sync2")
    check("sync 2 succeeded", code == 0 and "SYNC SUCCEEDED" in text, f"exit code {code}")
    second = count_rows(work, args.table)
    check("sync 2 added no rows", second == first, f"{first} -> {second}")

    failed = results.count(False)
    print(f"RESULT: {len(results) - failed} pass, {failed} fail")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
