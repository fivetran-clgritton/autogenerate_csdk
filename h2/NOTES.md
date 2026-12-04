# H2 Database connector notes

Maintainer notes for `h2/`. What customers need is in `h2/README.md`; this file is for whoever maintains, tests or redeploys the connector.
The notes of the first-draft connector (stress-test numbers, edge-case findings) are kept in `docs/first-draft-notes/` where one exists.

## Layout

Modules, all in this folder: `connector.py` (entry points, setup form), `settings.py`, `connection.py`, `sql_builder.py`, `discovery.py`,
`type_conversion.py`, `sync.py`, `constants.py`, plus `drivers/installation.sh`.
Client: JPype1 + the H2 JDBC jar (2.1.214, Java 17 installed by `drivers/installation.sh`).
Fivetran connection (sandbox): `auto_h2`; test schema `FTTEST` on the test VM.


## Types

Everything is declared except integers; BIGINT is declared `LONG` (undeclared, a column holding -2^63 was typed FLOAT and lost digits).
The rule is by column type, so there is nothing for a customer to maintain. See `docs/csdk-findings.md` for why (the SDK infers the type of
every undeclared column from its values).

## Testing and reproducing

- Source tables and rows: `edge_tables/h2/` (`build_edge_tables.py` rebuilds the edge tables, `README.md` lists them).
- 12 scenarios: `python h2/scenarios.py --config <scratch config> --work <scratch>` on the VM. Run on the split connectors on 2026-12-04 (VM, SDK 3.1.2 local tester): 12 of 12 pass, scenarios 5 and 12 as known gaps (hard deletes are not seen; rows committed late with an old cursor are missed). `--rebuild-fixture` restores the baseline fixture (`customers` ids <= 1,000, `orders` ids <= 10,000) afterwards. `python tests/csdk/check_scenario_patches.py h2` checks without a database that the scenario 7 and 12 patches still apply after a code change.
- Source-vs-Snowflake checks, mutation test, type check and string check: `verify/` (see its README).
- Failure-midway test (fault injection, local): `python tests/csdk/fault_injection.py h2`.
- Deploy, sync and resync against Fivetran: `deploy/README.md`.

## Results

- Harness: After the type fixes were redeployed and resynced (2026-12-03): 11 pass, 1 fail, 1 warn. The fail is `FTTEST.NUMTEST.N_38_38`: `NUMERIC(38,38)` arrives as FLOAT (Snowflake's maximum scale is probably 37; not verified), treated as a documented limit. The warn is the table without a primary key, skipped by design.
- Failure-midway (local fault injection, 2026-12-03): a sync that fails after a checkpoint keeps the deferred truncate and deletes nothing; the next sync applies it at its end; rows delivered before the failure stay live until the next full reload. Same result on all five connectors.
- Mutation test (insert, update, delete on a table synced incrementally and on one fully reloaded): the expected behaviour, with the two known gaps (an update that does not change the cursor column is missed; an incremental sync never sees deletes).

## Known limits

- `NUMERIC(38,38)` is delivered as FLOAT.
- Tables without a primary key are synced insert-only (one dashboard warning; decided 2026-12-04). Their rows are paged in `_ROWID_` order, the unique row id that H2 gives every table; `_ROWID_` is used only for ordering and is not delivered. No primary key is declared, so Fivetran hashes the row into `_fivetran_id`: exact duplicates merge, a changed row in an incremental table arrives as a new row, deletes are not seen (a full-reload table has neither limit). Check with `python tests/csdk/keyless_check.py` (see `tests/csdk/README.md`).
- Rows deleted in the source stay in the destination until a full reload of the table (`cursor_overrides`); rows committed late with an old cursor value are missed.

## Maintaining

- Keep this folder identical to the community_connectors copy, which holds only the connector files, `README.md`, `configuration.json`, `requirements.txt` and `drivers/`.
- After any code change: run the scenarios and the harness, redeploy with `deploy/deploy.sh h2`, then drop the destination schema and resync (`deploy/resync.sh h2`) before judging types, because Snowflake keeps the old column types.
