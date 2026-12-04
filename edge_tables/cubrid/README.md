# CUBRID edge-case tables (schema FTTEST)

`build_edge_tables.py` drops and recreates ten tables in schema FTTEST (idempotent; touches nothing else, in
particular not FTTEST.customers / FTTEST.orders or DBA) and can then run the connector once against them.

    python build_edge_tables.py --config scn.config.json                                  # build only
    python build_edge_tables.py --config scn.config.json --verify connector.py --work ./verify-work
    python build_edge_tables.py --config scn.config.json --verify connector.py --work ./verify-work --no-build

Needs jpype1 + duckdb + the `fivetran` CLI (the VM venv: `PATH=/opt/sdk-test-dbs/venv/bin:$PATH`). The config is the
runner's JSON (host, port, database, username, password, jdbc_jar). `--verify` runs `fivetran debug --naming SOURCE`
(schemas=FTTEST, include_tables = the ten tables, empty state, scratch dir) and prints PASS/FAIL per check (exit 1 on
any FAIL). Non-ASCII text is built with `CHR(n USING charset)` from exact bytes (the driver sends SQL in iso88591).

| Table | Purpose / connector behaviour tested |
|---|---|
| typesdemo | Every mapped type: SHORT/INT/BIGINT (incl. +-2**63), NUMERIC(38,0) with 38 nines, NUMERIC(38,10), zero NUMERIC, FLOAT/DOUBLE/MONETARY, DATE/TIME/TIMESTAMP/DATETIME (year 0001, 9999, ms 1/5/7/10/99/123/999), TIMESTAMPTZ/LTZ and DATETIMETZ/LTZ (offsets +05:30, -03:00, -09:30, region names Asia/Kolkata and America/New_York EDT: must come out in UTC), BIT/BIT VARYING/BLOB, CHAR padding, VARCHAR, ENUM, JSON, CLOB, SET/MULTISET/SEQUENCE (incl. empty), an all-NULL row. The BLOB/CLOB columns also exercise the LOB fetch limits. |
| strpk | VARCHAR key `utf8_en_ci`, mixed case, `'ü'` (utf8), empty string, `O'Brien`, 2 NULL cursors, tied cursors: string keyset literals, ordering by collation, NULL-cursor re-send. |
| compositepk | (INT, VARCHAR) key, case-sensitive iso88591_bin, empty string and negative INT in the key, ties and a NULL cursor. |
| nopk | No primary key, one exact duplicate row: synced insert-only with one "no primary key" warning; the duplicate merges (3 rows arrive). |
| fullreload | Primary key, no `updated_at`: full reload with deferred truncate. |
| batchtest | 25 rows, 4 distinct cursor values, 3 NULL cursors (batch boundaries inside runs of equal cursors). |
| unicodepk | Composite key: iso88591 non-ASCII (é ü ñ) + utf8 2-, 3- and 4-byte characters (€, 한, emoji, U+10348): keyset values rebuilt with `CHR(n USING charset)`. |
| binkey | `VARCHAR ... CHARSET binary` key with non-UTF-8 bytes and a NUL byte. |
| charsets | euckr, binary, utf8 and iso88591 data columns (Korean text decoded by column charset; binary delivered as BINARY). |
| enumpk | Primary key (ENUM, INT): must be skipped with a "cannot be used for paging" warning. |

## Differences from the hand-built tables described in NOTES.md

NOTES.md gives only a one-line description of each table, so row contents are new; the original rows are not
reproduced. Things that could not be built as described:
- Year 0001 exists only in DATE and DATETIME. CUBRID rejects it for the zoned types (`Invalid utime: '0001-01-01 00:00:00.000 +05:30'`).
- NUMERIC precision is capped at 38 by CUBRID, so the "wider than 38, delivered as string" path cannot be reached.
- A binary-charset value cannot be inserted with `CAST(X'C3BC' AS VARCHAR CHARSET binary)` (it stores the ASCII text of the hex digits);
  `CHR(n USING binary)` per byte is needed. BIT VARYING(32) holds 32 bits (4 bytes), not 32 bytes.
- Zero dates (`0000-00-00`, delivered as NULL per NOTES.md) are not in `typesdemo`; creating them was not tried.

## Known failing check (a connector finding, not a script problem)

`typesdemo 1/3 BIGINT at +-2**63`: with BIGINT values 9223372036854775807 / -9223372036854775808 in the column and no declared
type, the destination column becomes FLOAT and the values lose precision (9.223372036854776e+18). Up to 2**62 the column is
BIGINT. Declaring BIGINT as `"LONG"` in `_get_simple_declared_type` fixes it (checked on a scratch copy only).
