# What we learned about the Connector SDK (3.1.2) while testing the database connectors

Facts found by running the connectors, with where each one shows up. Checked against SDK 3.1.2 (`fivetran debug` and the Fivetran runtime).

## Types: the SDK infers every column you do not declare

`schema()` may declare a column's type; for an undeclared column the SDK infers the type from the values it sees. That inference reads the
content, not the source type:

- A string such as `'true'` becomes BOOLEAN, `'-0045'` NUMBER, text that looks like a date becomes DATE, `'1.50'` FLOAT, text that looks like a timestamp TIMESTAMP_TZ.
  Leading zeros and original formatting are lost.
- A Python float becomes a 32-bit FLOAT, so a DOUBLE column loses precision.
- An integer column holding +-2^63 or a value above 2^53 can be typed FLOAT and lose digits (`abs(-2^63)` is one more than the 64-bit maximum).

The rule the connectors follow (type-driven, nothing for a customer to maintain): **declare every column's type except plain integers**, and declare
BIGINT as `LONG`. Text and unknown types are declared `STRING`; floats `DOUBLE` where the driver returns Python floats (IRIS); wide numerics
`STRING`. Mimer leaves `REAL` and its integers to inference. Probes: `tests/csdk/show_column_types.py`, `tests/csdk/big_values.py`; the
string-retyping test is `python -m verify strings` (table `ftstr` in CUBRID and Mimer).

Snowflake keeps the type a column first had. After changing a connector's types, **drop the destination schema and run a historical resync** before judging the result.

## Full reloads: the deferred truncate

A full-reload table calls `op.truncate(..., deferred=True)` before upserting every row. The SDK applies a deferred truncate only when `update()` ends
successfully, and the truncate soft-deletes (`_fivetran_deleted`) only rows delivered before the truncate call.

- A sync that fails before it ends deletes nothing.
- If it fails *after* a checkpoint, the SDK keeps the deferred truncate with its original call time and applies it when a later sync ends well
  (`runner.py`: `_keep_deferred_truncates`, `resume_deferred_truncates`, `apply_deferred_truncates`). Rows delivered after the original truncate call survive.
- A fresh start (no state, no state file) forgets kept truncates.
- Consequence for the connectors: when a full reload is resumed from its last checkpoint, rows deleted in the source stay in the destination until the next
  full reload. Documented in a code comment in each `sync.py`; not repeated in the README, which is not the place to explain the SDK.

Tested locally by injecting a failure into `op.upsert` after a checkpoint (`tests/csdk/fault_injection.py`): identical results on all five connectors, throwaway table dropped afterwards.
Not tested on the real Fivetran runtime (CUBRID has no data value that fails the connector, and stopping the container mid-sync was not wanted).

## Checkpoints

The SDK-facing code checkpoints every 100,000 rows (narrow tables), at least every 60 s, and at the end of each table. Rows upserted after the last checkpoint are dropped when a sync fails.

## Cursor-based incremental syncs: known gaps

By design of a cursor sync: hard deletes are not seen, and a row committed late with an old cursor value is missed. An update that does not change the cursor column is missed too.
Rows whose cursor is NULL are re-sent on every sync. Deletes are handled per table with `cursor_overrides` (full reload). Documented in each connector README.

## Deploying and running

- `fivetran deploy` zips the project folder: keep real configuration files outside it (`deploy/local/`) and pass `--configuration`.
- For CUBRID (and once for H2) `fivetran deploy` prints `Read timed out (read timeout=60)` at the setup test. The package is uploaded and live; confirm the connection's `package_id` with `GET /v1/connections/{id}`. Cause not explained.
- Fivetran's sandbox can reach the VM only if the VM's firewall allows Fivetran's published IP ranges for the destination's region.
- `sqlalchemy-iris` 0.19.1 and 0.20.0 ignore the URL host (see `iris/NOTES.md`); `fivetran debug` on the VM with host `localhost` hid it.
- Mimer needs the proprietary `libmimerapi.so` (not in the repo) and OpenSSL 3.

## Gotchas when testing

- JVM-based readers (H2, CUBRID) need the JVM started once per process before threads use it (`prestart_jvm` in `verify/sources.py`).
- Importing duckdb and the IRIS driver in one process segfaults; read the DuckDB warehouse and the IRIS source in separate processes.
- The SDK's local warehouse counts soft-deleted rows; filter on `_fivetran_deleted` when comparing live rows.
- Never use `curl -u "$FIVETRAN_API_KEY"`: curl echoes the user part in its password prompt if it has no colon. Send `-H "Authorization: Basic $FIVETRAN_API_KEY"` and never print the value.
