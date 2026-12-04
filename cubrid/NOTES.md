# CUBRID connector notes

Maintainer notes for `cubrid/`. What customers need is in `cubrid/README.md`; this file is for whoever maintains, tests or redeploys the connector.
The notes of the first-draft connector (stress-test numbers, edge-case findings) are kept in `docs/first-draft-notes/` where one exists.

## Layout

Modules, all in this folder: `connector.py` (entry points, setup form), `settings.py`, `connection.py`, `sql_builder.py`, `discovery.py`,
`type_conversion.py`, `sync.py`, `constants.py`, plus `drivers/installation.sh`.
Client: JPype1 + the CUBRID JDBC jar (Java installed by `drivers/installation.sh`).
Fivetran connection (sandbox): `auto_cubrid`; test schema `FTTEST` on the test VM.


## Types

Everything is declared except integers; BIGINT is declared `LONG` (both -2^63 and 2^63-1 used to turn the column into FLOAT). Text columns are declared so that a value such as `'true'` or `'00123'` is not retyped by the SDK.
The rule is by column type, so there is nothing for a customer to maintain. See `docs/csdk-findings.md` for why (the SDK infers the type of
every undeclared column from its values).

## Testing and reproducing

- Source tables and rows: `edge_tables/cubrid/` (`build_edge_tables.py` rebuilds the edge tables, `README.md` lists them).
- 12 scenarios: `python cubrid/scenarios.py --config <scratch config> --work <scratch>` on the VM. Run on the split connectors on 2026-12-04 (VM, SDK 3.1.2 local tester): 12 of 12 pass, scenarios 5 and 12 as known gaps (hard deletes are not seen; rows committed late with an old cursor are missed). `--rebuild-fixture` restores the baseline fixture (`customers` ids <= 1,000, `orders` ids <= 10,000) afterwards. `python tests/csdk/check_scenario_patches.py cubrid` checks without a database that the scenario 7 and 12 patches still apply after a code change.
- Source-vs-Snowflake checks, mutation test, type check and string check: `verify/` (see its README).
- Failure-midway test (fault injection, local): `python tests/csdk/fault_injection.py cubrid`.
- Deploy, sync and resync against Fivetran: `deploy/README.md`.

## Results

- Harness: After the type fixes were redeployed and resynced (2026-12-03): 15 pass, 0 fail. String-retyping check (`python -m verify strings`, table `FTTEST.ftstr`): 5 of 5.
- Failure-midway (local fault injection, 2026-12-03): a sync that fails after a checkpoint keeps the deferred truncate and deletes nothing; the next sync applies it at its end; rows delivered before the failure stay live until the next full reload. Same result on all five connectors.
- Mutation test (insert, update, delete on a table synced incrementally and on one fully reloaded): the expected behaviour, with the two known gaps (an update that does not change the cursor column is missed; an incremental sync never sees deletes).

## Known limits

- Zero dates (`0000-00-00`) read as NULL through `getString`; no data value makes the connector fail, so a failure-midway test against the real Fivetran runtime was not run (local fault injection only).
- The database charset is iso88591 and some seeded text holds UTF-8 bytes, which read back garbled (see `docs/first-draft-notes/cubrid.md`).
- `fivetran deploy` prints a 60 s read timeout at the setup test; the package still goes live (check the connection's package id through the API). Cause not explained.
- Tables without a primary key are synced insert-only (one dashboard warning; decided 2026-12-04). Without a unique order to continue from, a keyless table is read with one query, ordered by the cursor column when it has one, instead of in chunks. No primary key is declared, so Fivetran hashes the row into `_fivetran_id`: exact duplicates merge, a changed row in an incremental table arrives as a new row, deletes are not seen (a full-reload table has neither limit). Check with `python tests/csdk/keyless_check.py` (see `tests/csdk/README.md`).
- Rows deleted in the source stay in the destination until a full reload of the table (`cursor_overrides`); rows committed late with an old cursor value are missed.

## Maintaining

- Keep this folder identical to the community_connectors copy, which holds only the connector files, `README.md`, `configuration.json`, `requirements.txt` and `drivers/`.
- After any code change: run the scenarios and the harness, redeploy with `deploy/deploy.sh cubrid`, then drop the destination schema and resync (`deploy/resync.sh cubrid`) before judging types, because Snowflake keeps the old column types.
