# Edge-case tables and scenario runners

Everything needed to rebuild the edge-case test tables on the test VM and to run the 12 test scenarios against the
connectors as they stand in `community_connectors` (the rewritten versions, not the first drafts kept in `<db>/connector.py`).

The edge-case tables used to be built by hand, one session at a time, and described only in each `<db>/NOTES.md` ("Tests run").
They were lost whenever the VM was rebuilt (it was, on 2026-12-01). These scripts rebuild them. The rows are new:
`NOTES.md` gives one line per table, not the data, so each script is a reconstruction from those descriptions plus
what each connector's type handling needs to be tested.

## What is here

| Path | What it is |
|---|---|
| `<db>/build_edge_tables.py` | Drops and recreates the edge tables in the database's test schema. Idempotent. Touches only its own tables, never the fixture tables (`customers`, `orders`) and never the seeded data. Never prints the password. |
| `<db>/verify_edge_sync.py` | (Exasol, H2, Mimer) Runs the connector once with `fivetran debug` against all test tables from an empty state and checks the log and every value in the local DuckDB destination. CUBRID does this inside `build_edge_tables.py --verify`. |
| `<db>/README.md` | Per table: what it contains, which connector behaviour it tests, what `NOTES.md` described that could not be reproduced. |
| `../<db>/scenarios.py` | The 12-scenario runner for the connector in `<db>/` (Exasol, H2, CUBRID, Mimer). It lives next to the connector modules and copies them. See below. IRIS has no scenario runner yet. |

Test schemas: `FTTEST` (Exasol, H2, CUBRID), `FTTest` (IRIS, Mimer; Mimer inside databank `FTTESTDB`).

## How to run (on the VM)

Run on the VM, not a laptop: Mimer needs the Linux `libmimerapi.so`, and the JDBC jars are there.

1. Python venv with the drivers and the SDK CLI: `export PATH=/opt/sdk-test-dbs/venv/bin:$PATH`. It needs `fivetran-connector-sdk` 3.1.2
   (`fivetran debug`), `duckdb`, `jpype1` (H2, CUBRID), `pyexasol`, `mimerpy`, `sqlalchemy-iris`. JDBC jars are in `/opt/sdk-test-dbs/jars`.
2. A scratch config per database, outside the repo, mode 600: `host` (use `localhost` on the VM), `port`, `username`, `password`,
   plus `database` (H2, CUBRID, Mimer), `jar_path` (H2) or `jdbc_jar` (CUBRID). Passwords are in `CLAUDE.md` ("VM Database Passwords"),
   or in the VM's `.env`.
3. Build the tables: `python build_edge_tables.py --config scn.config.json`.
4. Verify: `python verify_edge_sync.py --config scn.config.json --connector <connector folder, e.g. ../../h2> --work <scratch>`
   (CUBRID: `build_edge_tables.py --config ... --verify ../../cubrid/connector.py --work <scratch>`; Mimer: `--connector ../../mimer/connector.py`; both copy the whole folder.).
5. Scenarios: run `python <db>/scenarios.py --config scn.config.json --work <scratch>` from the repo root (the runner copies every module and `drivers/` from its own folder, so it tests the code that is in the repo). About 2 minutes. It rebuilds the fixture (`customers` ids <= 1,000,
   `orders` ids <= 10,000) at the start; the Mimer runner also rebuilds it at the end. After any run, rebuild the fixture before pointing a Fivetran connection at the schema.

Run long jobs with `nohup ... > file 2>&1 < /dev/null &`; an ssh call that keeps a background process attached to its output hangs.

## How the scenario runners patch the connector

Scenarios 7 (crash after 5 checkpoints) and 12 (writes from a second connection between two queries) run patched copies of the
connector so the failure happens at a known point. The connector is split into modules, so each patch is a function of the
dict of module sources (`patch(files)`): `sub_in(files, "sync.py", old, new)` changes one module, `sub_any(files, old, new)`
changes whichever module holds `old`. Both assert that the target appears exactly once, so a connector change fails loudly
instead of silently testing nothing. The patches lower the row caps (`__CHECKPOINT_ROW_CAP`, `__MIN_CHECKPOINT_ROW_CAP`, the batch
or fetch sizes, `ROWS_PER_QUERY` in Exasol's `constants.py`) to 1,000 and inject a counter or a hook into `sync.py`. To check that the
patches still apply after a connector change without a database, run the patch functions on the module sources
(see `tests/csdk/README.md`).

Scenario 7 crashes at a different place per database (3,000 orders delivered for H2 and CUBRID, 4,000 for Exasol and Mimer) because the
checkpoint counter counts different checkpoints: H2 and CUBRID wrap every checkpoint call, Exasol and Mimer count only the row-cap checkpoints
inside the upsert loop. All four then resume and end with source equal to destination.

## Results, 2026-12-02 (deployed connectors, SDK 3.1.2 local tester, rebuilt VM with 10,000 customers and 100,000 orders seeded)

| Database | 12 scenarios | Edge tables | Edge sync check |
|---|---|---|---|
| Exasol | 12 of 12 pass (5 and 12 with known gaps) | TYPESDEMO, STRPK, COMPOSITEPK, NOPK, `odd "name" {x}`, Collide, COLLIDE, COLCOLLIDE | 34 of 34 (2026-12-04, with NOPK synced) |
| H2 | 12 of 12 pass (5 and 12 with known gaps) | TYPESDEMO, COMPOSITEPK, NOPK, "MixedCase", NUMTEST, TIES, CUSTIDX | all values equal, bar the SDK findings below |
| CUBRID | 12 of 12 pass (5 and 12 with known gaps) | typesdemo, strpk, compositepk, nopk, fullreload, batchtest, unicodepk, binkey, charsets, enumpk | 56 of 56 on 2026-12-04 (NOPK synced; earlier 54 of 55 with the BIGINT finding) |
| Mimer | 12 of 12 pass (5 and 12 with known gaps) | typesdemo, strpk, compositepk, nopk, t9, ts9cur, uuidpk, uq, lobtest, ties | 22 of 22 (2026-12-04, with nopk synced) |
| IRIS | no scenario runner yet | typesdemo, typeguess, strguess, compositepk, nopk, coll_ide, coll-ide, colcoll, CamelCase, camel_case | 11 tables synced; nopk is now synced too (insert-only, one warning; `tests/csdk/keyless_check.py`) |

Known gaps (the same in every database, by design of a cursor-based sync): hard deletes are not seen by incremental tables (scenario 5), and rows
committed late with an old cursor value are missed (scenario 12). Both are documented in each connector's README.

## Results, 2026-12-04 (rewritten, split connectors from this repo, VM, SDK 3.1.2 local tester)

| Database | 12 scenarios |
|---|---|
| Exasol | 12 of 12 pass (5 and 12 known gaps), 68 s |
| H2 | 12 of 12 pass (5 and 12 known gaps), 94 s |
| CUBRID | 12 of 12 pass (5 and 12 known gaps), 72 s |
| Mimer | 12 of 12 pass (5 and 12 known gaps), 58 s |

Same verdicts as the run of 2026-12-02 on the earlier versions. After each run the fixture was rebuilt (`<db>/scenarios.py --rebuild-fixture`; Mimer `--fixture-only`): `customers` 1,000 and `orders` 10,000 rows in all four.

## Findings from this run (connector code left unchanged; none of these is fixed yet)

1. **BIGINT at +-2^63 is typed FLOAT** (H2: the minimum value; CUBRID: both limits; IRIS: the int64 minimum). Cause: the connector leaves integer columns
   undeclared and the local SDK 3.1.2 infers the type from the data (`abs(-2^63)` is one more than the Java long maximum). The whole column becomes FLOAT and
   loses precision. Fix, checked on a scratch copy for CUBRID: declare `LONG` for the integer types, as Exasol does. Whether production behaves
   like the local tester is not verified.
2. **IRIS: undeclared types.** DOUBLE and REAL arrive as 32-bit FLOAT (`3.14159265358979` becomes `3.1415927410125732`; `1.797e308` becomes `inf`).
   Undeclared strings are type-guessed from content (`'false'` becomes BOOLEAN, `'-0045'` becomes -45, `'1.50'` becomes 1.5). Fix: declare `DOUBLE`, `LONG` and
   `STRING` as the Exasol port does.
3. **IRIS: MONEY becomes NULL.** The catalog reports NUMERIC(15,4) but IRIS stores 18 digits, so the SDK rejects the value ("too many digits for DECIMAL(15,4)").
4. **Exasol: a case-only name collision cannot be resolved.** `_is_table_listed` compares lower-cased names, so `exclude_tables=Collide` also excludes `COLLIDE`,
   and the connector's warning ("Exclude one of each pair with exclude_tables") is not actionable. `NOTES.md` claimed it synced once one was excluded.
5. SDK quirks seen in the local tester, not connector bugs: subnormal floats become 0.0 (H2); NaN is stored as NULL with a warning; an all-NULL column or an empty table creates no destination table.

## Gaps (not scripted)

- The mutation-based tests described in each `NOTES.md` (add/drop column after the first sync, update, delete, a `cursor_overrides` strategy change, hand-written
  `after` resume state, a multi-batch scratch copy with `BATCH_SIZE = 2`, wrong-password and closed-port runs). The scenario runners cover some of these; the new tables are the starting point for the rest.
- The stress test (full sync of the seeded tables under the lock). The VM is now seeded smaller (10,000 customers, 100,000 orders), so the
  `NOTES.md` timings and memory figures (for 1M and 10M rows) are not reproducible without reseeding. H2's `CUSTIDX` is therefore a 10,000-row copy and does not exercise the
  "delta larger than one batch" branch.
- IRIS has no `scenarios.py`; the 12 scenarios have never been run against it.
- Facts that cannot be tested on the source database: CUBRID rejects year 0001 for zoned types and caps NUMERIC at 38 digits; IRIS rejects column names that differ only by case;
  IRIS rounds values wider than about 19 digits before the connector sees them.
