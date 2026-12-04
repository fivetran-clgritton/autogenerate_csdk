# Exasol connector notes

Maintainer notes for `exasol/`. What customers need is in `exasol/README.md`; this file is for whoever maintains, tests or redeploys the connector.
The notes of the first-draft connector (stress-test numbers, edge-case findings) are kept in `docs/first-draft-notes/` where one exists.

## Layout

Modules, all in this folder: `connector.py` (entry points, setup form), `settings.py`, `connection.py`, `sql_builder.py`, `discovery.py`,
`type_conversion.py`, `sync.py`, `constants.py`.
Client: pyexasol (pure Python, no driver install).
Fivetran connection (sandbox): `auto_exasol`; test schema `FTTEST` on the test VM.
The connector sets `TIME_ZONE='UTC'` on its session; the harness reader must do the same.

## Types

Declared types, including `LONG` for integers; this connector was the model for the BIGINT fix on the others. Its code was not changed by the 2026-12-03 type work.
The rule is by column type, so there is nothing for a customer to maintain. See `docs/csdk-findings.md` for why (the SDK infers the type of
every undeclared column from its values).

## Testing and reproducing

- Source tables and rows: `edge_tables/exasol/` (`build_edge_tables.py` rebuilds the edge tables, `README.md` lists them).
- 12 scenarios: `python exasol/scenarios.py --config <scratch config> --work <scratch>` on the VM. Run on the split connectors on 2026-12-04 (VM, SDK 3.1.2 local tester): 12 of 12 pass, scenarios 5 and 12 as known gaps (hard deletes are not seen; rows committed late with an old cursor are missed). `--rebuild-fixture` restores the baseline fixture (`customers` ids <= 1,000, `orders` ids <= 10,000) afterwards. `python tests/csdk/check_scenario_patches.py exasol` checks without a database that the scenario 7 and 12 patches still apply after a code change.
- Source-vs-Snowflake checks, mutation test, type check and string check: `verify/` (see its README).
- Failure-midway test (fault injection, local): `python tests/csdk/fault_injection.py exasol`.
- Deploy, sync and resync against Fivetran: `deploy/README.md`.

## Results

- Harness: Last run (2026-12-03, deployed code): 10 pass, 0 fail. The deployed Fivetran connection still runs an older package than this folder (identical code; only the README differs).
- Failure-midway (local fault injection, 2026-12-03): a sync that fails after a checkpoint keeps the deferred truncate and deletes nothing; the next sync applies it at its end; rows delivered before the failure stay live until the next full reload. Same result on all five connectors.
- Mutation test (insert, update, delete on a table synced incrementally and on one fully reloaded): the expected behaviour, with the two known gaps (an update that does not change the cursor column is missed; an incremental sync never sees deletes).

## Known limits

- Identifiers that differ only in case collide in the destination (the `Collide`, `COLLIDE`, `COLCOLLIDE` edge tables; see `edge_tables/exasol/README.md`).
- Tables without a primary key are synced insert-only (one dashboard warning; decided 2026-12-04). Without a unique order to continue from, a keyless table is read with one query, ordered by the cursor column when it has one, instead of in chunks. No primary key is declared, so Fivetran hashes the row into `_fivetran_id`: exact duplicates merge, a changed row in an incremental table arrives as a new row, deletes are not seen (a full-reload table has neither limit). Check with `python tests/csdk/keyless_check.py` (see `tests/csdk/README.md`).
- Rows deleted in the source stay in the destination until a full reload of the table (`cursor_overrides`); rows committed late with an old cursor value are missed.

## Maintaining

- Keep this folder identical to the community_connectors copy, which holds only the connector files, `README.md`, `configuration.json`, `requirements.txt` and `drivers/`.
- After any code change: run the scenarios and the harness, redeploy with `deploy/deploy.sh exasol`, then drop the destination schema and resync (`deploy/resync.sh exasol`) before judging types, because Snowflake keeps the old column types.
