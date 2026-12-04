# Mimer SQL edge-case tables

Scripts that rebuild the edge-case tables the earlier Mimer runs (`mimer/NOTES.md`, "Tests run") made by hand, and check
the deployed connector against them. Everything lives in schema `FTTest`, databank `FTTESTDB`, on the test VM.

| File | What |
|---|---|
| `build_edge_tables.py` | Drops and recreates the ten edge tables (idempotent). Touches only those ten names; never `FTTest.customers` / `orders` (scenario fixture) or `SYSADM` (seeded data). |
| `verify_edge_sync.py` | Runs `fivetran debug` against them with the connector you point it at, and checks the destination. 22 checks. |

## Run

```bash
export PATH=/opt/sdk-test-dbs/venv/bin:$PATH        # mimerpy 1.3.11, duckdb, fivetran CLI
python build_edge_tables.py --config ~/scn-run/scn/mimer/scn.config.json
python verify_edge_sync.py  --config ~/scn-run/scn/mimer/scn.config.json \
    --connector ~/scn-run/scn/mimer/connector.py --work ~/scn-run/edge-mimer/work
```

The config needs `host`, `port`, `database`, `username`, `password`. Both scripts write their own SQLHOSTS file (from
host / port / database) into a temp directory and set `MIMER_SQLHOSTS`, the way the connector does, so no root-owned
file is needed (`mimerpy` otherwise fails with `-21180 Error opening SQLHOSTS file`). `libmimerapi.so` is found
without `MIMERAPI_PATH` on the VM. The verifier adds two rows to `ts9cur`; re-run the build script to reset it.

## Tables

| Table | Rows | Key / cursor | Tests |
|---|---|---|---|
| `typesdemo` | 2 | `id` / `updated_at` NULL in both rows | Every column type: SMALLINT/INTEGER/BIGINT, DECIMAL(10,2), (38,10), (45,5), NUMERIC, DOUBLE PRECISION, REAL, FLOAT(10), FLOAT(30), CHAR, VARCHAR, NCHAR, NVARCHAR, CLOB, NCLOB, BINARY, VARBINARY, BLOB, DATE, TIME(0/3/9), TIMESTAMP(3/6/9), BOOLEAN, both INTERVAL kinds, BUILTIN.UUID. Row 1 ordinary values, row 2 extremes (DOUBLE 1.5e300, DECIMAL(45,5) maximum, BIGINT max, year 9999) and NULLs. The NULL cursor means both rows are re-sent every sync (NULL-cursor pass). |
| `strpk` | 12 | NVARCHAR(100) / `updated_at` with ties | String key with mixed case (`Alpha`, `alpha`, `ALPHA`), unicode, CJK, emoji, leading and inner spaces, quote, comma and semicolon. |
| `compositepk` | 12 | (VARCHAR region, INT seq) / `updated_at` | Composite key (also `north` vs `North`), three-column keyset position. |
| `nopk` | 4 | none | Synced insert-only with exactly one `op.warning`; includes exact duplicate rows (3 rows arrive). |
| `t9` | 3 | `id`, no cursor column | Full reload (deferred truncate) with TIMESTAMP(9), UUID and DATE columns. |
| `ts9cur` | 6 | `id` / `updated_at` TIMESTAMP(9) | Nanosecond cursor: rows 1-3 share one microsecond (100/200/300 ns), rows 4-6 differ by 1 ns. The delivered datetime is truncated to microseconds, so the connector must keep the exact text as its position. |
| `uuidpk` | 5 | BUILTIN.UUID, no cursor | UUID primary key, full reload, resume bound with `BUILTIN.UUID_FROM_TEXT(?)`. |
| `uq` | 0 | `id` / `updated_at`, UNIQUE(`code`) | Empty table with a unique constraint: the constraint must not be taken for the key; zero rows must not break the sync. |
| `lobtest` | 5 | `id` / `updated_at` | CLOB 1,000,000 chars (ASCII and Latin-1 `é`), NCLOB 1,000,000 chars (é, euro, emoji), BLOB 1,500,000 bytes (random, seeded), plus a small row, an all-NULL row and an empty-LOB row. Uses `LOB_FETCH_ROWS`-sized batches (100 rows). |
| `ties` | 25 | string `id` (`k01`..`k25`) / 3 cursor values | Keyset paging on (cursor, string key) with 8-9 rows per cursor value. |

## What the verifier checks

1. First sync of all ten tables from empty state: success, 74 upserts (every row of the ten tables), exactly one
   "tables have no primary key and are synced insert-only: FTTest.nopk" warning, `nopk` delivered with 3 rows (its two exact
   duplicates merge), every row of every other table equal to the source field by field (type-aware: DECIMAL(45) and FLOAT(30) arrive as strings, FLOAT(10) as
   DOUBLE, TIME as ISO text, BOOLEAN from 0/1, UUID and INTERVAL as text), LOB lengths and SHA-256 equal to the values
   the build script wrote.
2. Resume from hand-written `after` positions: `ts9cur` (nanosecond tie), `ties` (string key), `compositepk`
   (three-column position), `uuidpk` (full reload, must log "resuming full reload" and not truncate again). The expected row
   count comes from a row-value comparison run by the database.
3. Nanosecond cursor: saved cursor is `2024-01-01 00:00:01.000000003`; a row 1 ns later is picked up; a row at exactly
   the saved cursor value is picked up by the next sync.

## From NOTES.md and not reproduced

- The exact keys and timestamps of the original `strpk`, `ties`, `ts9cur`, `compositepk` rows are not recorded in NOTES.md;
  the data here is reconstructed to the described shape, so the numbers in NOTES.md (3, 6, 1, 4 resumed rows; `k15`) differ.
- Not scripted (they are sync-time steps, not tables): the second sync after ADD COLUMN / DROP COLUMN / update / delete /
  insert, the `cursor_overrides` strategy-change tests (`strpk=` and `t9=d`, unknown table, VARCHAR override error),
  the scratch copy with `BATCH_SIZE=2` and a failure at row 7 of `ties`, and the 11M-row stress test. The 12 scenario
  runner covers add/drop column, hard deletes and mid-sync failure on the fixture tables instead.
- The GIS types (`BUILTIN.GIS_LATITUDE`, `GIS_LONGITUDE`) are not in the NOTES.md type table and are not covered
  (the connector delivers any user-defined type as text through `_to_sdk_value`, untested here).

## Findings to know about

- mimerpy cannot write CLOB / NCLOB parameters over about 64k characters, or any non-ASCII CLOB, unless its setter is
  replaced (`set_lob_text_chunked`, same fix as the scenario runner's). BLOB parameters of 1.5 MB and ASCII CLOB of 1M
  work unpatched. This is a test-side limit; the connector only reads LOBs.
- Delivered precision: REAL arrives as a 32-bit float (`-1.5e30` as `-1.4999999470133356e+30`); TIME(9) and TIMESTAMP(9)
  values arrive truncated to microseconds (`12:34:56.123456`); TIME(3) arrives as `12:34:56.789000`; CHAR is blank-padded.
- The empty table `uq` creates no destination table (nothing is delivered), although `schema()` declares it.
