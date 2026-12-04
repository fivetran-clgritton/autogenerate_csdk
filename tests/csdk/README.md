# tests/csdk

Tests and probes for the five database connectors (`iris`, `exasol`, `cubrid`, `h2`, `mimer`) that are not part of the 12 scenarios or the Snowflake harness.
They run on the test VM against the real source databases and need the `verify/` package from the verification harness (its source writers and readers).

| File | What it does |
|---|---|
| `fault_injection.py <db>` | Failure-midway test. Creates a throwaway table with 250,000 rows, runs the connector's own code with `fivetran debug`, makes `op.upsert` raise after 130,000 rows (after a checkpoint), then 50,000 rows (before one), and records what the local warehouse holds after each step: control, fails after a checkpoint, resume, next full reload, fails before a checkpoint, next sync. Drops the table in `finally`. See `docs/csdk-findings.md` for the expected result. |
| `typecheck_sync.sh <db>...` | Fresh `fivetran debug` sync of each connector from this repo into `$CSDK_WORK_DIR/tc/<db>` (the local DuckDB warehouse is `files/warehouse.db`). |
| `show_column_types.py <db>...` | Prints the column types the SDK chose for each table in that warehouse. |
| `big_values.py <db>...` | Lists BIGINT columns whose values pass 2^53 (these were typed FLOAT before the LONG declaration). |
| `keyless_check.py --connector <dir> --config <scratch config> --schema S --table T --expected-rows N [--cursor-columns X]` | Syncs one table that has no primary key twice with `fivetran debug` and checks: both syncs succeed, exactly one "no primary key ... insert-only" warning, one destination row per distinct source row (exact duplicates merge), and no new rows on the second sync. Pass `--cursor-columns` with a name the table does not have to test the full-reload path. Run on the VM. |
| `check_scenario_patches.py <db>...` | No database needed. Applies the scenario 7 and 12 patches from `<db>/scenarios.py` to the modules in this repo and fails if a patch target is not found exactly once or the patched code has undefined names (needs `pyflakes`). Run it after every connector change. |

Environment: `CSDK_CONFIG_DIR` (default `~/verify-run/local`, `<db>.config.json` per database), `CSDK_WORK_DIR` (default `~/csdk-debug`), `CSDK_CONNECTOR_ROOT` (default: this repo),
`CSDK_PYTHON` / `CSDK_VENV` (default `~/verify-venv`). Configs hold real credentials: keep them outside the repo, mode 600, and never print them.
