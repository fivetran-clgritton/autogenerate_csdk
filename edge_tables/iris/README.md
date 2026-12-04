# IRIS edge-case tables (schema FTTest)

`build_edge_tables.py` drops and recreates ten tables in `FTTest` (the schema name is stored as
`FTTest`; IRIS matches it case-insensitively). It touches nothing else: not `FTTest.customers` /
`FTTest.orders` (scenario fixture) and not the seeded `SQLUser` tables. Rerunning gives the same state.

## Run

On the VM (IRIS is reachable on localhost:1972), with the project venv:

    /opt/sdk-test-dbs/venv/bin/python build_edge_tables.py --config <connector config json>
    ... --list        # tables and row counts in FTTest
    ... --drop-only   # remove the edge tables

`--config` is the connector config (host, port, username, password, namespace); the password is never
printed. `IRIS_HOST`, `IRIS_PORT`, `IRIS_USER`, `IRIS_PASSWORD`, `IRIS_NAMESPACE` override it.
Then sync with `fivetran debug --configuration <config with schemas=FTTEST> --state state.json --naming SOURCE --non-interactive`.

## Tables

| Table | Rows | Strategy | What it tests |
|---|---|---|---|
| `typesdemo` | 9 (7 + 2 with NULL `updated_at`) | incremental on `updated_at` | Every IRIS type: BIGINT, INTEGER, SMALLINT, TINYINT, BIT, CHAR, VARCHAR, LONGVARCHAR (19 KB), NUMERIC(10,2), DECIMAL(38,10) (catalog says 29,10), NUMERIC(19,0), MONEY, DOUBLE, REAL, DATE, TIME, TIMESTAMP, POSIXTIME, BINARY, VARBINARY, LONGVARBINARY (10 KB), UNIQUEIDENTIFIER. Row 1 minimums (incl. year 0001), row 2 maximums (incl. year 9999), zeros, quotes / backslash / unicode / emoji, all-NULL row, tied `updated_at` (rows 1-2), 2 NULL-cursor rows that are re-sent every sync |
| `typeguess` | 4 | full reload (no cursor) | Columns the connector does not declare (BIGINT, INTEGER, SMALLINT, TINYINT, DOUBLE, REAL, TIME, VARCHAR, LONGVARCHAR), small values first and large or fractional ones later; an all-NULL column; a column starting with NULLs; BIGINT min (`g_i64min`) and 2^53+1 (`g_2p53`) |
| `strguess` | 2 | full reload | VARCHAR values that look like a boolean (`t`, `false`), integer (`123`, `-0045`), decimal (`1.50`), date, timestamp, `NaN`, `Infinity`, JSON, leading-zero zip: they must arrive as text |
| `compositepk` | 9 | full reload (3-column key: VARCHAR, INTEGER, VARCHAR) | Composite keyset paging; keys with a quote, trailing space, single space, empty string, unicode |
| `nopk` | 5 | synced | No primary key: synced insert-only with one `op.warning`; contains an exact duplicate row (4 rows arrive) |
| `coll_ide`, `"coll-ide"` | 1 each | full reload | Table names that differ only by punctuation |
| `colcoll` | 1 | full reload | Column names that differ only by punctuation or case style: `col_a`, `"col-a"`, `"Col A"`, `ColA` |
| `CamelCase`, `camel_case` | 0 each | full reload | Table names that collide under Fivetran's default (CamelCase to camel_case) naming; empty |

## Not reproduced exactly

- The exact old contents are unknown (no notes survived), so the values are new. Row counts match the old
  set (typesdemo 7 + 2 NULL-cursor rows read as 9 in total, typeguess 4, strguess 2, compositepk 9, the
  collision tables 1 / 1 / 1 / 0 / 0). The old `typesdemo` may have held 7 rows in total.
- IRIS cannot hold what some edge cases need: SQL identifiers are case-insensitive, so column names that
  differ only by case are rejected (`COL_A` vs `col_a`); `.` is not allowed in a delimited identifier;
  NUMERIC values beyond about 19 digits are rejected, and wide DECIMALs lose digits inside IRIS
  (`1234567890123456789.0123456789` is read back as `1234567890123456789`); `BOOLEAN` and `GUID` are not
  IRIS SQL types (`BIT` and `UNIQUEIDENTIFIER` are used).
- IRIS keeps `CHAR`, `NVARCHAR`, `NCHAR` as `VARCHAR`, and `DATETIME`, `SMALLDATETIME`, `POSIXTIME` as
  `TIMESTAMP` in `INFORMATION_SCHEMA`, so those need no separate columns (`POSIXTIME` is included anyway).
