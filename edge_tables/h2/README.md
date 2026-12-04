# H2 edge-case tables (schema FTTEST)

`h2/NOTES.md` ("Tests run") describes these tables but they were built by hand. `build_edge_tables.py` rebuilds them.

## Run

On the test VM (the venv has JPype1, duckdb and the `fivetran` CLI):

    export PATH=/opt/sdk-test-dbs/venv/bin:$PATH
    python build_edge_tables.py --config scn.config.json          # drop + recreate, safe to repeat
    # sync every FTTEST table with the deployed connector (config: schemas=FTTEST, other filters empty)
    fivetran debug --configuration config.json --state state.json --naming SOURCE --non-interactive
    python verify_edge_sync.py --config scn.config.json --warehouse <project>/files/warehouse.db

`--config` is the connection JSON (host, port, database, username, password, jar_path). The script only writes
schema FTTEST, drops only its own seven tables, never touches `FTTEST.CUSTOMERS` / `FTTEST.ORDERS` (the scenario
fixture) and only reads `PUBLIC`.

## Tables and what they test

| Table | Rows | Tests |
|---|---|---|
| TYPESDEMO | 10 | Every H2 column type with edge values (max/min integers, 40-digit NUMERIC, DECFLOAT 1.5E+300, -0.0001, 0.0000001, DST-gap timestamp 2024-03-10 02:30:00.123456, nanosecond fraction, year 0001, 9999-12-31, +02:00 zone, Infinity/-Infinity/NaN, multibyte UTF-8, empty strings/binary, JSON, ARRAY, ROW, ENUM, UUID, INTERVAL, TIME [WITH TIME ZONE], GEOMETRY, JAVA_OBJECT, BLOB, CLOB). Nullable `UPDATED_AT` cursor with 3 NULL rows (ids 6, 9, 10): NULL rows re-sent every sync; LOB batch limits. |
| COMPOSITEPK | 12 | 3-column key (VARCHAR, VARCHAR, INT) with `EU/eu/Eu`, `a/A`, `e/é`, CJK values: keyset paging on a composite key, case-sensitive key comparison |
| NOPK | 3 | No primary key: synced insert-only with exactly one warning; the exact duplicate merges (2 rows arrive) |
| "MixedCase" | 4 | Quoted mixed-case table and columns (`"Key"`, `"Some Col"`, `"Value"`, `"Updated_At"`), case-sensitive string key `k1`/`K1`; `cursor_overrides` target (`fttest.mixedcase=Some Col`) |
| NUMTEST | 4 | NUMERIC/DECIMAL precision and scale: (10,2), (18,0), (38,10), (38,38) declared DECIMAL; (39,0), (50,10) and bare NUMERIC delivered as STRING; FLOAT; negative and zero values |
| TIES | 11 | Cursor values tied in groups of 3 (ids 1-3, 4-6, 7-9, 10-11): tie handling at the `>=` boundary, multi-batch paging (use a scratch copy with a batch size of 2) |
| CUSTIDX | 10,000 | Copy of `PUBLIC.CUSTOMERS` with `ID <= 100000`, PK on ID, index `FX_CUSTIDX_UPDATED_AT` on `UPDATED_AT`, 2 NULL-cursor rows (id 7 and the last id): cursor-index choice (`COUNT(*)` through the index), separate NULL-cursor pass |

## What NOTES.md described that could not be reproduced as written

- **CUSTIDX is 10,000 rows, not 100,000 (or 1M).** `PUBLIC.CUSTOMERS` on the VM now holds 10,000 rows (ids 1-10,000;
  `PUBLIC.ORDERS` 100,000), not the 1M / 10M NOTES.md mentions, so the `ID <= 100000` copy is the whole table.
  With a 50,000-row batch the delta always fits one batch, so the "delta too big, read in primary-key order"
  branch of `_choose_index` is not exercised (use a scratch copy with a smaller `__BATCH_ROWS`, or a bigger source).
- NOTES.md gives no column list for NUMTEST, COMPOSITEPK, "MixedCase" or TIES beyond the one-line descriptions; the column
  layouts and values here are new, designed from those descriptions (and from `cursor_overrides` `fttest.mixedcase=Some Col`).
- NOTES.md's 2 NULL-cursor rows in CUSTIDX are added by an UPDATE after the copy (so it is not a pure copy).
- GEOMETRY works on this server (JTS is in the jar), (the JTS classes are in the jar).
- Not built (needs separate steps, not tables): the second-sync mutations (add/drop column, update, delete), `cursor_overrides`
  runs, hand-written resume state, `BATCH_SIZE = 2` scratch copy. The tables are the inputs for those.

## Observed with the deployed connector (first sync of all FTTEST tables, SDK 3.1.2 local tester)

Result on 2026-12-02: NOPK skipped with one warning, 8 tables synced (21,041 upserts),
every compared value equal except two SDK quirks (subnormal floats become 0.0) and one real finding (a column holding
-9223372036854775808 is typed FLOAT by the SDK; the connector leaves integer columns undeclared). `C_BIGINT_MIN` holds
that value alone so the rest of the BIGINT checks (max value in `C_BIGINT`) stay clean.
