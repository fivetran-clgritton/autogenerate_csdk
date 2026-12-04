# InterSystems IRIS connector notes

Maintainer notes for `iris/`. What customers need is in `iris/README.md`; this file is for whoever maintains, tests or redeploys the connector.
The notes of the first-draft connector (stress-test numbers, edge-case findings) are kept in `docs/first-draft-notes/` where one exists.

## Layout

Modules, all in this folder: `connector.py` (entry points, setup form), `settings.py`, `connection.py`, `sql_builder.py`, `discovery.py`,
`type_conversion.py`, `sync.py`, `constants.py`.
Client: SQLAlchemy + sqlalchemy-iris 0.20.0 + intersystems-irispython.
Fivetran connection (sandbox): `auto_iris`; test schema `FTTest (namespace USER)` on the test VM.
**sqlalchemy-iris 0.19.1 and 0.20.0 ignore the host in the SQLAlchemy URL** (`connect()` reads `hostname`, not `host`), so the connection silently went to `localhost`. `connection.py` passes `connect_args={"hostname": host}`. Every `fivetran debug` run on the VM used `localhost` and hid this; a deployed connection or a laptop run failed with `Failed to connect to server`. Pinning 0.18.1 avoids the bug but breaks `schema()` with SQLAlchemy 2.1.9.

## Types

Everything is declared except `INTEGER`, `SMALLINT` and `TINYINT`; floats are declared `DOUBLE` (an undeclared Python float becomes a 32-bit FLOAT), `BIGINT` is `LONG`, and wide numerics are `STRING`.
The rule is by column type, so there is nothing for a customer to maintain. See `docs/csdk-findings.md` for why (the SDK infers the type of
every undeclared column from its values).

## Testing and reproducing

- Source tables and rows: `edge_tables/iris/` (`build_edge_tables.py` rebuilds the edge tables, `README.md` lists them).
- 12 scenarios: There is no scenario runner for IRIS yet (the 12 scenarios are described in `CLAUDE.md`, "Test Scenarios"; the edge tables are in `edge_tables/iris/`).
- Source-vs-Snowflake checks, mutation test, type check and string check: `verify/` (see its README).
- Failure-midway test (fault injection, local): `python tests/csdk/fault_injection.py iris`.
- Deploy, sync and resync against Fivetran: `deploy/README.md`.

## Results

- Harness: After the type fixes were redeployed and resynced (2026-12-03): 7 pass, 1 fail. The fail is `C_MONEY`, which arrives as NULL. IRIS reports `REAL` as `double`, so the harness config lists the REAL columns under `single_precision`.
- Failure-midway (local fault injection, 2026-12-03): a sync that fails after a checkpoint keeps the deferred truncate and deletes nothing; the next sync applies it at its end; rows delivered before the failure stay live until the next full reload. Same result on all five connectors.
- Mutation test (insert, update, delete on a table synced incrementally and on one fully reloaded): the expected behaviour, with the two known gaps (an update that does not change the cursor column is missed; an incremental sync never sees deletes).

## Known limits

- `MONEY` values arrive as NULL.
- Tables without a primary key are synced insert-only (one dashboard warning; decided 2026-12-04). Their rows are paged in `%ID` order, the unique row id that IRIS gives every SQL table; `%ID` is used only for ordering and is not delivered. No primary key is declared, so Fivetran hashes the row into `_fivetran_id`: exact duplicates merge, a changed row in an incremental table arrives as a new row, deletes are not seen (a full-reload table has neither limit). Check with `python tests/csdk/keyless_check.py` (see `tests/csdk/README.md`).
- Rows deleted in the source stay in the destination until a full reload of the table (`cursor_overrides`); rows committed late with an old cursor value are missed.

## Maintaining

- Keep this folder identical to the community_connectors copy, which holds only the connector files, `README.md`, `configuration.json`, `requirements.txt` and `drivers/`.
- After any code change: run the scenarios and the harness, redeploy with `deploy/deploy.sh iris`, then drop the destination schema and resync (`deploy/resync.sh iris`) before judging types, because Snowflake keeps the old column types.
