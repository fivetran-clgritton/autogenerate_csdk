# Exasol edge-case tables (schema FTTEST)

Reproducible version of the edge-case tables described in `exasol/NOTES.md` ("Tests run"). They were
built by hand before and never scripted.

## Files

| File | What |
|---|---|
| `build_edge_tables.py` | Drops and recreates the edge tables in FTTEST (idempotent). Touches only `FTTEST.<its own tables>`; never `FTTEST.CUSTOMERS` / `FTTEST.ORDERS` or `TESTDB`. |
| `verify_edge_sync.py` | Runs the deployed connector with `fivetran debug` against FTTEST (all tables included, empty state), checks the logs and every value in the DuckDB destination, then runs a second sync and an `exclude_tables` sync. 33 checks. |

## Run (on the VM)

```bash
export PATH=/opt/sdk-test-dbs/venv/bin:$PATH
python build_edge_tables.py --config scn.config.json          # host, port, username, password, validate_certificate (mode 600)
python verify_edge_sync.py --config scn.config.json --connector <dir with connector.py + requirements.txt> --work <scratch dir>
```

Neither script prints the password.

## Tables and what each tests

| Table | Contents | Connector behaviour tested |
|---|---|---|
| `TYPESDEMO` | 6 rows, 21 columns: BOOLEAN, CHAR (UTF8, ASCII), VARCHAR (UTF8, ASCII), DECIMAL(9,0), (18,0), (10,2), (36,0), (36,18), DOUBLE, DATE, TIMESTAMP(3), TIMESTAMP(9), TIMESTAMP(6) WITH LOCAL TIME ZONE, INTERVAL YEAR TO MONTH, INTERVAL DAY TO SECOND, GEOMETRY, HASHTYPE. Rows: typical; extremes (18-digit and 36-digit DECIMAL, DOUBLE -1e300, DATE 0001-01-01, TIMESTAMP 9999-12-31, quotes/braces/`%s`/backslash/CJK/emoji string); all-NULL; **NULL `updated_at` cursor**; empty strings and strings that look like other types; DOUBLE 1.7e308 and a Berlin DST-ambiguous local timestamp | Declared types (LONG, DECIMAL(p,s), DOUBLE, NAIVE_DATETIME, UTC_DATETIME, NAIVE_DATE, STRING), no type guessing from string content, no float32 narrowing, DECIMAL up to 36 digits exact, local-time-zone to UTC, microsecond truncation of TIMESTAMP(9), NULL-cursor rows re-sent every sync |
| `STRPK` | VARCHAR primary key `K` (`it's`, `say "hi"`, `{x}`, `{0}`, `100%`, backslash, unicode incl. emoji, leading/trailing spaces, `semi;colon -- not a comment`, `a`, `B`, `plain`), TIMESTAMP(9) cursor with nanosecond ties (3 rows at `...000000002`, 2 at `...001`, 4 at `...003`) | Keyset literals for string keys, `>=` boundary re-read, tie handling at nanosecond precision, no SQL injection or `str.format` trouble with braces |
| `COMPOSITEPK` | PK `(A DECIMAL, B VARCHAR)` as a **disabled** constraint, no cursor column | Full reload path (deferred truncate), composite keyset ordering, "disabled primary key" log line |
| `NOPK` | No primary key (3 rows, two exact duplicates) | Synced insert-only with exactly one `op.warning`; the exact duplicates merge (2 rows arrive) |
| `odd "name" {x}` | Quotes and braces in the table name; lower-case quoted columns `id`, `lower col`, `{brace}`, `quote"col`; `updated_at` is TIMESTAMP(3) WITH LOCAL TIME ZONE | Identifier quoting, brace-safe SQL building, local-time-zone cursor (CEST 14:00 -> 12:00 UTC, CET 14:00 -> 13:00 UTC) |
| `Collide`, `COLLIDE` | Same shape, one row each | Destination-name collision: both skipped with one warning |
| `COLCOLLIDE` | Columns `NAME` and `"Name"` | Column-name collision: table skipped with the same warning |

## Expected result of `verify_edge_sync.py`

7 tables synced (TYPESDEMO, STRPK, COMPOSITEPK, `odd "name" {x}`, NOPK, CUSTOMERS, ORDERS), two warnings
(NOPK; the three collision tables), 6 incremental + 1 full reload, a second sync re-reads exactly 13 rows
(2 TYPESDEMO + 1 STRPK + 1 odd + 1 NOPK + 6 COMPOSITEPK + 1 CUSTOMERS + 1 ORDERS). The verifier excludes the harness tables
FTMUT_FULL and FTMUT_INC, which live in the same schema.

## What NOTES.md describes that could not be reproduced

- **"Name collisions, `exclude_tables` resolving one: synced once excluded."** With the deployed
  (rewritten) connector, `exclude_tables=Collide` excludes **both** `Collide` and `COLLIDE`, and
  `include_tables=COLLIDE` selects **both**: `_is_table_listed` compares lower-cased names, so a
  case-only pair can never be separated by include/exclude. The warning text ("Exclude one of each pair
  with exclude_tables") is therefore not actionable for this case; the only way out is renaming a table.
  (A pair that differs by punctuation, e.g. `a_b` / `a-b`, can still be separated.)
- Not scripted here (they are changes to the data after a first sync, which the `scenarios.py` runner
  style does): the second-sync add/drop column, update, hard delete, `cursor_overrides` strategy changes,
  hand-written `after` resume, `ROWS_PER_QUERY = 2` multi-query run, wrong-password and closed-port tests.
  The tables here are the starting point for them.
