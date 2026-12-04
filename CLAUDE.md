# Fivetran SDK Connector Project

## What this is
Building Fivetran Connector SDK connectors for legacy databases that have no managed Fivetran connector and are not in `fivetran/community_connectors`. Priority ordered by Gong call demand + build feasibility.

History of what was tried and why things are set up this way: `LESSONS_LEARNED.md`.

The API connectors (AfterShip, EasyPost, Rillet, Omnia, Jobber, Moz, Degreed, Lazada) are a separate workstream, one `<source>-connector` branch each. Status, API findings and next steps: `API_CONNECTORS_HANDOFF.md`.

## Where to run Claude Code

- **Anything that touches the databases** (seeding, `fivetran debug`, test scenarios, container logs): run Claude Code **on the VM**, inside tmux so a dropped SSH doesn't kill long jobs:
  ```bash
  tmux new -s claude        # reattach later with: tmux attach -t claude
  cd /opt/sdk-test-dbs/connectors
  claude
  ```
- **Claude Code cloud sessions** can edit code, change GCP firewall rules (via `GCLOUD_SERVICE_ACCOUNT_KEY`) and query BigQuery, but cannot SSH to the VM (IAP tunnel blocked by the egress proxy) or reach any DB port.
- The VM checkout needs GitHub push credentials (e.g. `gh auth login` or a PAT) before a VM session can commit fixes; `seed_all.sh` resets the checkout to `origin/main` on every run.

## VM layout

| Path | What |
|------|------|
| `/opt/sdk-test-dbs/connectors` | Clone of this repo (`fivetran-clgritton/autogenerate_csdk`, **public**) |
| `/opt/sdk-test-dbs/docker-compose.yml` | The compose file the running containers come from. It is a **separate copy**, not this repo's `docker-compose.yml` (container names differ, e.g. `exasol` vs `connectors-exasol-1`). Port or flag changes made in the repo copy must be applied here by hand. Never run `docker compose` from the repo directory — it creates a second project with blank passwords. |
| `/opt/sdk-test-dbs/.env` | `VERTICA_PASS`, `CUBRID_PASS`, `MIMER_PASS` used by compose |
| `/opt/sdk-test-dbs/venv` | Python 3.14 venv (3.14 built from source; Debian only ships 3.11) |
| `/opt/sdk-test-dbs/jars` | `cubrid_jdbc.jar` and `h2.jar`, copied out of the containers by `seed_all.sh` (JDBC seeders and connectors use them) |
| `/opt/sdk-test-dbs/sqlhosts` | Mimer client SQLHOSTS file (`MIMER_SQLHOSTS`), written by `seed_all.sh` |
| `/mnt/data/<service>` | Container data (500GB SSD) |

## GCP Test Infrastructure

| Item | Value |
|------|-------|
| VM | `sdk-test-dbs` |
| IP | `35.202.214.246` |
| Zone | `us-central1-a` |
| Project | `internal-sales` |
| Machine | `n2-standard-8` (8 vCPU, 32GB RAM) |
| Data disk | `sdk-test-data` — 500GB SSD at `/mnt/data`, created with `auto-delete=no` |
| Firewall | `sdk-test-db-ports` (DB ports + 8563 + 52773, allowlisted source IPs only), `sdk-test-ssh` (22) |

**Required GCP labels** (`internal-sales` is a non-production account; Cloud Custodian deletes untagged VMs within 7 days of creation — no grace period if the VM is older than 7 days when a tag goes missing):

| Label | Value |
|-------|-------|
| `ft_service` | `shared` |
| `department` | `customer_solutions_group` |
| `team` | `solution_architects` |
| `owner` | `cherillin_gritton` (GCP format: `firstname_lastname`, no `@` or `.`) |
| `expires_on` | `yyyy-mm-dd`, max 1 year from today. Set to `2027-12-01`; extend before it lapses. |
| `shutdown_offhours_timezone` | `est` (stops Mon–Fri 22:00, starts 08:00 ET) |

The data disk survives VM recreation (created with `auto-delete=no`) and must carry the same labels. Static IP (`sdk-test-dbs-ip`) and firewall rules (`sdk-test-ssh`, `sdk-test-db-ports`) also survive VM deletion. When recreating the VM:

```bash
gcloud compute instances create sdk-test-dbs \
  --project=internal-sales --zone=us-central1-a \
  --machine-type=n2-standard-8 \
  --image-family=debian-12 --image-project=debian-cloud \
  --boot-disk-size=50GB --boot-disk-type=pd-ssd \
  --disk="name=sdk-test-data,auto-delete=no" \
  --address=sdk-test-dbs-ip --network-tier=PREMIUM \
  --tags=sdk-test-db-server \
  --no-service-account --no-scopes \
  --labels="ft_service=shared,department=customer_solutions_group,team=solution_architects,owner=cherillin_gritton,expires_on=YYYY-MM-DD,shutdown_offhours_timezone=est" \
  --metadata-from-file=startup-script=vm-startup.sh
```

If the data disk was also deleted, recreate it first:

```bash
gcloud compute disks create sdk-test-data \
  --project=internal-sales --zone=us-central1-a \
  --size=500GB --type=pd-ssd \
  --labels="ft_service=shared,department=customer_solutions_group,team=solution_architects,owner=cherillin_gritton,expires_on=YYYY-MM-DD"
```

SSH from a laptop:
```bash
gcloud compute ssh sdk-test-dbs --zone=us-central1-a --project=internal-sales --tunnel-through-iap
```

gcloud from a cloud session (API calls only, e.g. firewall rules — no SSH):
```bash
unset CLOUDSDK_AUTH_ACCESS_TOKEN   # set to `proxy-injected` by the environment
echo "${GCLOUD_SERVICE_ACCOUNT_KEY}" > /tmp/sa-key.json
gcloud auth activate-service-account --key-file=/tmp/sa-key.json
gcloud config set project internal-sales
```

## VM Database Passwords

**These are committed to a public repo.** TODO (user decision pending): move them to a gitignored `.env` and rotate. Do not add new secrets to tracked files; generate random passwords when one is needed.

| Database | Password |
|----------|----------|
| Exasol | `exasol` (default) |
| Vertica | `ISn7D4o7psvJJ9WAxqPIm8H` |
| CUBRID | `TapSnlMKuWhuiGirAWlTCquZ` |
| Mimer | `cHGH1buf8XGnLS5CeuI8xjZ` |
| IRIS | `I1DzGh0z0@YoJw` (`_SYSTEM`; changed in the portal on 2026-11-20) |
| H2 | no password (`sa`/``) |

## Running Databases (Docker Compose on VM)

| Database | Ports | Status |
|----------|-------|--------|
| InterSystems IRIS Community | 1972, portal 52773 | Running |
| Exasol | 8563 (unencrypted — used by seeder and connector), 9563 (TLS) | Running |
| Apache Geode | 10334 locator / 40404 server / 7070 locator HTTP / 8081 dev REST | Running |
| CUBRID | 33000 | Running |
| Mimer SQL | 1360 | Running |
| H2 | 9092 TCP, 8082 web console | Running |
| VoltDB | 21212 | SKIPPED — Developer Edition requires a paid license file |
| Vertica | 5433 | Needs Docker Hub login to pull `vertica/vertica-ce` — TODO |

To start Vertica once Docker Hub credentials are available (on the VM):
```bash
echo "$DOCKER_HUB_TOKEN" | docker login --username "$DOCKER_HUB_USER" --password-stdin
cd /opt/sdk-test-dbs && docker compose pull vertica && docker compose up -d vertica
```

## Seeding

Each database gets `customers` (1M rows: id, name, email, created_at, updated_at, status) and `orders` (10M rows: id, customer_id, amount, status, created_at, updated_at). Geode gets 100K / 1M because it loads over REST. Data is deterministic (fixed Faker/random seeds).

```bash
sudo bash /opt/sdk-test-dbs/connectors/seed_all.sh iris cubrid   # any subset; no args = all six
```

- The script resets the checkout to `origin/main` and re-runs the updated copy, so uncommitted edits on the VM are wiped. To test local edits: `sudo SEED_SKIP_UPDATE=1 bash /opt/sdk-test-dbs/connectors/seed_all.sh <db>`.
- Piping into `tee` hides the exit code; read the final `FAILED databases:` / `All requested databases seeded` line.
- To iterate on one DB, run the seeder directly with small counts first:
  ```bash
  source /opt/sdk-test-dbs/venv/bin/activate
  python /opt/sdk-test-dbs/connectors/seed_data.py --db h2 --host localhost --customers 1000 --orders 10000
  ```
- Every seeder clears its tables/regions before loading, so re-running after a partial failure is safe (a failed run on a big load can take a while to clear).

### Seeding status (2026-11-21)

All six databases are seeded: 1M customers / 10M orders each, except Geode (100K / 1M). Row counts were checked directly in each database.

| DB | Notes |
|----|-------|
| Exasol | Reloaded cleanly (truncates first); no duplicate ids. |
| IRIS | The password contains `@`, so the seeder builds the URL with `sqlalchemy.engine.URL.create` (an f-string URL breaks the sqlalchemy-iris dialect). |
| CUBRID | CUBRID-Python fails on Python 3.14 ("Invalid connection handle"), so seeder and connector use the JDBC jar via jaydebeapi. The compose `CUBRID_PASSWORD` env var does **not** set the `dba` password; it was empty until set with `csql ... ALTER USER dba PASSWORD ...`. If the container is rebuilt, set it again. |
| Mimer | The client resolves the database name (`mimerdb`) through an SQLHOSTS file, not host:port. `libmimerapi.so` is a symlink inside the container (copy the real file under `/opt/mimersqlsrv*/lib`). There is no `CREATE TABLE IF NOT EXISTS` (`IF` is reserved), and `SYSADM` has no default databank, so tables live in a `SEEDDB` databank the seeder creates. |
| Geode | Persistent regions need persistent PDX metadata or every REST write fails with a misleading "Json doc ... invalid" 400. Fixed with `configure pdx --disk-store --read-serialized=true` (stored in cluster config). Do not pass `--bind-address=0.0.0.0` to the locator or server (JGroups rejects it and the container crash-loops). The compose command removes stale `.pid` files so restarts work. |
| H2 | The `oscarfonts/h2` image listens on 1521 (TCP) and 81 (web) inside the container, so compose maps `9092:1521` and `8082:81`, and runs with `-ifNotExists`. The client jar must match the server (2.1.214). Database name is `test` (relative to the server's baseDir). |
| Vertica | Not running; needs Docker Hub login |
| VoltDB | Skipped (no free license); the container crash-loops |

Seeders for IRIS, CUBRID, Mimer, H2 and Geode now clear their tables/regions before loading, so re-runs are safe.

## Connector Requirements

These are **general connectors** for customers running these databases, not harnesses for the seeded test data. Every connector must meet these requirements (decided 2026-11-21):

1. **Discover tables and columns from the database catalog.** Never hardcode table names, column lists, primary keys or cursor columns. Use the source's catalog: `INFORMATION_SCHEMA` (IRIS, Mimer, H2), `EXA_ALL_TABLES` / `EXA_ALL_COLUMNS` / `EXA_ALL_CONSTRAINT_COLUMNS` (Exasol), `db_class` / `db_attribute` / `db_index` (CUBRID), the region list from the dev REST API (Geode, sampling entries for fields), and so on for new databases.
2. **Let the user scope the sync.** Configuration should allow selecting schemas and including or excluding tables (flat string values, e.g. comma-separated lists, per the SDK's `configuration.json` rules). Exclude system schemas by default.
3. **Take primary keys from the catalog. Tables without one are synced insert-only** (first pass 2026-11-22 skipped them; changed 2026-12-04). Declare no primary key for them and list them in one `op.warning`. Without a key, Fivetran hashes every value into `_fivetran_id`: exact-duplicate rows merge (IRIS test: 5 source rows became 2), a changed row of an incremental table arrives as a new row, deletes are not seen, and the hashing is slow on large tables, which the README says. Paging needs a unique order: IRIS orders by `%ID` and H2 by `_ROWID_` (selected after the columns, never delivered); Exasol, CUBRID and Mimer read such a table with one query, ordered only by the cursor column, and resume an interrupted incremental sync at `cursor >=` the last value (re-read rows get the same hash, so they do not duplicate).
4. **Choose a sync strategy per table.**
   - **Incremental:** when a usable cursor column exists (configurable, defaulting to a convention such as `updated_at`). Read `cursor >= last value` with keyset paging on `(cursor, primary key)`.
   - **Full reload:** for tables with no usable cursor. Use `op.truncate(table, deferred=True)` and then upsert every row, so a failed sync deletes nothing.
5. **Avoid unbounded reads of large tables.** This is a guideline, not a hard rule. A single unbounded `SELECT *` over tens or hundreds of millions of rows is usually a bad pattern, so prefer bounded batches (`TOP n` / `LIMIT n` / `FETCH FIRST n`) continuing after the last `(cursor, pk)` delivered. Decide per database: some drivers stream a single query well with server-side cursors, others buffer client-side. Check memory with a full sync of the 10M-row orders table in the stress-test stage, which comes last (see **Test order**). Example: the IRIS driver grew memory linearly (2.4 GB after 6M rows) on one streamed query and would have hit the 4 GB limit that `fivetran debug` and production enforce, so IRIS uses batches.
   - **Server-side cursors are a good pattern where the database supports them.** The reference is the Redshift `large_data_volume` connector in `fivetran/community_connectors` (`redshift/large_data_volume/redshift_client.py`): `BEGIN`, `DECLARE <name> NO SCROLL CURSOR FOR <query>`, a loop of `FETCH <n> FROM <name>`, then `CLOSE` and `COMMIT`. The database holds the result set, the client holds one batch, and there is no repeated per-batch sort. Where a driver exposes the equivalent natively (a server-side result-set handle, a JDBC fetch size, lazy query execution), that counts too, but verify it with a memory check.
   - For very large incremental tables, the same connector **chunks** the cursor. It finds an upper bound with `ORDER BY rk LIMIT 1 OFFSET chunk_size-1`, declares a cursor over `rk > bookmark AND rk <= upper_bound`, and checkpoints `upper_bound` after each chunk. The `<=` keeps all rows with the boundary value in one chunk, so ties are safe and each transaction stays bounded. (Its extra row-count checkpoints inside a chunk use the last row's value with `>`, which can skip ties on resume. Don't copy that part.)
   - The same connector is also the reference for discovery: `information_schema` tables, columns and primary keys, replication-key inference from column types, include/exclude projection, full-resync fallback, and parallel tables through a connection pool.
   - Unverified per-database notes, to check during the full-sync memory tests: Exasol (pyexasol reads through a server-side result handle in chunks), IRIS (SQL `DECLARE CURSOR` may exist only in embedded SQL; also test the raw DB-API cursor without SQLAlchemy), H2 (materializes results unless `LAZY_QUERY_EXECUTION=1`), CUBRID (JDBC fetch size), Mimer (mimerpy server cursor), Vertica (streams natively).
6. **Checkpoint cadence bounds memory.** The SDK buffers upserted rows in memory until the next `op.checkpoint()` flushes them, so memory scales with the rows between checkpoints, not with table size. Measured with a database-free test connector (2M rows): one checkpoint at the end peaked at 3.5 GB; every 60 s peaked at 1.4 GB; every 10,000 rows peaked at 290 MB. The SDK reference says to checkpoint no more than once a minute, which doesn't account for this. Checkpoint on **whichever comes first: about 60 s or a row cap** (~100k rows, lower for wide rows), plus at the end of each table. A mid-table checkpoint stores the keyset position so a resume is exact. (IRIS with 60 s only peaked at 2.54 GB on the full sync; with a 100k-row cap it peaked at 1.99 GB.)
7. **Handle schema drift:** pick up new columns and cope with dropped ones without failing the sync. Declare column types only where a type must be forced (e.g. `DECIMAL` precision/scale, `UTC_DATETIME`), so the SDK can infer the rest and evolve the schema.
8. **Follow the SDK reference** in the `fivetran-connector-sdk` Claude Code plugin (https://github.com/fivetran/connector_sdk_tools, installed on the VM). In particular: call `op.*` directly (never `yield`), run `/evaluate-connector` before calling a connector done, and keep dependencies the Fivetran runtime lacks (Java/JDBC jars, native client libraries) in mind. Those need the SDK's custom-driver mechanism (`drivers/installation.sh`, Private Preview) or a pure-Python driver.

**Current state (2026-11-22):** IRIS meets requirements 1-7 and is the template (see **Porting the IRIS template**). It passed edge-case tests (string/composite keys, keyless table skipped, every column type, NULL cursors, add/drop column, update, delete, strategy change, resume from a saved position, multi-batch paging with tied cursor values) and a full initial sync of 1M customers + 10M orders (29 min, peak 1.99 GB, `--naming SOURCE`) with a content comparison against the source: counts, distinct ids, column sums, min/max timestamps, per-status counts and a 2,000-row field-by-field sample per table. The 12 test scenarios have not been run on IRIS yet (they now come before stress testing; see **Test order**). Exasol, Mimer, CUBRID and H2 have been ported from it (see **Connector Code**). Geode, Vertica and VoltDB are still the old hardcoded connectors (`customers` / `orders` with `id` / `updated_at`; Geode reads regions from config and samples one entry).

## Porting the IRIS template

`iris/connector.py` is the reference implementation of the requirements above. Database-specific parts are marked `IRIS:`; everything else should carry over with little change. To port it:

1. **Catalog queries** (`_discover`, `_load_schema_catalog`): base tables, columns (name, type, precision, scale, nullable), primary-key columns in key order, and leading index columns (for the "cursor not indexed" warning). Exclude system schemas by default (`SYSTEM_SCHEMAS`, `SYSTEM_SCHEMA_PREFIXES`); a schema listed in `schemas` is synced even if it is a system schema.
2. **Type sets** (`TIMESTAMP_TYPES`, `DECIMAL_TYPES`, ...): map the catalog's type names. Declare in `schema()` only DECIMAL (precision/scale, max 38), timestamps (`NAIVE_DATETIME` unless the type carries a zone, then `UTC_DATETIME`), dates, booleans and binary. Everything else is inferred.
3. **Batched reads** (`_read_rows`): `TOP n` becomes `LIMIT n` / `FETCH FIRST n ROWS ONLY` as the dialect needs. `_keyset_condition` expands `(a, b) > (x, y)` into OR/AND form, so it works without row-value comparison. Or replace batching with a server-side cursor where the driver supports one (requirement 5), and verify memory with the full sync.
4. **Driver quirks**: IRIS returns ordered columns in an internal form unless cast (`_select_expr`). Check your driver: select a timestamp, date and numeric column while ordering by it and look at the Python types that come back.
5. **Tables without a primary key** are synced insert-only (requirement 3): IRIS and H2 add their row id (`%ID`, `_ROWID_`) as the last keyset column, the other three read the table with one unchunked query.
6. **Keep unchanged**: config keys (`schemas`, `include_tables`, `exclude_tables`, `cursor_columns`, `cursor_overrides`), state layout (`{"tables": {"<schema>.<table>": {"mode", "cursor_column", "cursor", "after", "columns"}}}`), `schema=` on every operation, checkpoint cadence (60 s or row cap), deferred truncate for full reloads (not re-issued on resume), NULL-cursor re-send, strategy-change reset, drift warnings.

Test with the same steps IRIS used: small edge-case tables in a separate schema (string PK, composite PK, no PK (must be skipped with a warning), nullable cursor with NULLs, every column type), a second sync after add/drop column + update + delete, a `cursor_overrides` strategy change, a resume from a hand-written `after` position. Then run the 12 test scenarios on the small fixture (see **Test Scenarios**), run `/evaluate-connector`, and only then the stress test (see **Test order**).

## Parallel work (one agent per database)

After IRIS, each remaining connector is ported by its own Claude session in its own git worktree (`~/wt-<db>`, i.e. `/home/CLAbeel/wt-<db>`, branch `<db>-general`; `/opt/sdk-test-dbs` is root-owned).

**Starting the agents:** `bash /opt/sdk-test-dbs/connectors/start_porting_agents.sh exasol mimer cubrid h2` (any subset of `exasol mimer cubrid h2 geode iris`; `iris` runs the scenarios only). It creates missing worktrees, fast-forwards untouched ones to `origin/main`, and starts each agent in a tmux session named after the database with the prompt "Do your porting task" (see **Porting tasks** below). Attach with `tmux attach -t <db>`; list with `tmux ls`. Re-running it skips sessions that already exist.

**Operator steps (for the user):**

1. In a shell on the VM (inside tmux is fine), run `bash /opt/sdk-test-dbs/connectors/start_porting_agents.sh exasol mimer cubrid h2`.
2. Visit each session once to answer Claude's "trust this folder" prompt: inside tmux, `Ctrl-b s`, pick the session, Enter; outside tmux, `tmux attach -t <db>`. Leave with `Ctrl-b d` (detach; the agent keeps running).
3. Agents may pause for tool-permission prompts or questions; check each session now and then (`Ctrl-b s`). `Ctrl-b [` scrolls back (`q` to leave).
4. Disconnecting SSH does not stop them. To come back: SSH in, `tmux ls`, `tmux attach -t <db>`.
5. Results: `<db>/NOTES.md` and commits on `<db>-general` (`git -C ~/wt-<db> log --oneline origin/main..`).
6. If an agent's Claude has exited, the session shows a shell: run `claude "Do your porting task"` in it. To start a session over: `tmux kill-session -t <db>` and re-run the script.
7. Start `geode` the same way once one SQL port is done.

Rules:

- **Own one database.** Only touch your connector directory and your database. Test tables go in a schema of your own (e.g. `FTTest`). Do not reseed or change the seeded `customers` / `orders`.
- **Never run `seed_all.sh`** while other agents are working: it resets the main checkout and reloads data under other agents' tests. Ask the user.
- **The lock is for stress tests only.** A full 11M-row sync runs under the shared lock so agents queue instead of overlapping: `flock /home/CLAbeel/.full-sync.lock fivetran debug ...` (it waits until the previous holder finishes). Check `free -g` first and do not start with less than 8 GB available. Edge-case tests and the 12 scenarios use small tables (seconds per sync, well under 300 MB) and run without the lock, in parallel across databases.
- **Run `fivetran debug` from your worktree** (or a scratch copy) so the `files/warehouse.db` output is yours. Keep config/state files with passwords in your session scratchpad, never in the repo.
- **Record results in `<db>/NOTES.md`**, not in this file: what was tested, numbers, quirks found. CLAUDE.md is merged once at the end.
- **Commit and push your branch**; the user opens the PRs.

## Porting tasks

If you were started in `~/wt-<db>` and asked to "do your porting task", this is it. Your database is the one in the worktree's name (`git branch --show-current` gives `<db>-general`).

1. Read **Connector Requirements**, **Porting the IRIS template** and **Parallel work** above, then `iris/connector.py` in full.
2. Explore your database's catalog and driver behaviour with small queries (types returned for every column type, ordering quirks, how keyset comparisons behave on string keys).
3. Rewrite `<db>/connector.py`, `configuration.json` (placeholders only) and `requirements.txt` (pinned versions) from the IRIS template.
4. Test like IRIS: edge-case tables in your own test schema (string PK, composite PK, a table without a PK that must be skipped with a warning, nullable cursor with NULLs, every column type the database has); a second sync after add/drop column + update + delete; a `cursor_overrides` strategy change; a resume from a hand-written `after` position; a multi-batch run with a scratch copy set to `BATCH_SIZE = 2` and tied cursor values.
5. Run the 12 test scenarios on the small fixture in your test schema (see **Test Scenarios**). No lock needed.
6. Run `/evaluate-connector` and fix required issues; re-run the scenarios after any fix.
7. Write `<db>/NOTES.md` (what was tested, per-scenario results, quirks, open questions), commit, push `<db>-general`, and tell the user what is left.
8. **Stress test, last, and only once all 12 scenarios pass:** full sync of the seeded `customers` / `orders` under the lock (see **Parallel work**) with `--naming SOURCE` and `PYTHONUNBUFFERED=1`, then a content comparison against the source: counts, distinct ids, sums, min/max timestamps, per-status counts, a 2,000-row field-by-field sample per table. Add timings and peak memory to `NOTES.md`, commit and push.

Stop and ask the user before anything outside your database: reseeding, container restarts, compose changes, firewall changes.

**IRIS (`~/wt-iris`, branch `iris-general`) is already ported.** It passed the edge-case tests and the stress test (see **Current state** under Connector Requirements), so its task is steps 5-7 only:

- Write `iris/scenarios.py` for the 12 scenarios (copy the structure of `exasol/scenarios.py`, `mimer/scenarios.py`, `cubrid/scenarios.py` or `h2/scenarios.py`) and run it on a small fixture in the `FTTest` schema (it already holds the edge-case tables `typesdemo`, `compositepk`, `nopk`; leave or reuse them).
- If a scenario finds a connector bug, fix `iris/connector.py` (it is the template, so note the fix in `NOTES.md` for the ports to pick up), re-run all 12 and `/evaluate-connector`.
- Create `iris/NOTES.md` with the scenario results, plus the edge-case and stress-test results now kept only in this file.
- Commit and push `iris-general`. Skip step 8 unless a fix could change memory use or speed; then re-run the stress test under the lock.

| DB | Notes |
|----|-------|
| iris | Scenarios only (see above). Port 1972, user `_SYSTEM`; the password contains `@`, so build the SQLAlchemy URL with `URL.create`. Selecting a column while ordering by it can return an internal sort-encoded value (the connector casts; a scenario script reading IRIS directly should too). |
| exasol | Catalog: `EXA_ALL_TABLES` / `EXA_ALL_COLUMNS` / `EXA_ALL_CONSTRAINT_COLUMNS`. Unquoted names are upper-cased (seeded schema `TESTDB`). pyexasol needs `fetch_mapper=pyexasol.exasol_mapper` and `validate_certificate=false`; port 8563. Compare pyexasol's streamed result handle against `LIMIT` batches on memory and time. |
| mimer | Catalog: `INFORMATION_SCHEMA`. Needs `MIMER_SQLHOSTS=/opt/sdk-test-dbs/sqlhosts` and `libmimerapi.so` on the loader path; `connect(dsn="mimerdb")`. Seeded tables live in the `SEEDDB` databank. No `IF NOT EXISTS`. Use `FETCH FIRST n ROWS ONLY`; try mimerpy's server cursor. The native client library needs the SDK's custom-driver mechanism to deploy; note what that would take. |
| cubrid | Catalog: `db_class` / `db_attribute` / `db_index`. JDBC via jaydebeapi with `/opt/sdk-test-dbs/jars/cubrid_jdbc.jar` and `PYTHONPATH=~/connector-deps`. Use `LIMIT`; test the JDBC fetch size for streaming. Java is needed in production (custom drivers). Open question from earlier: one run reported 9,548 upserts instead of 9,989. |
| h2 | Catalog: H2 2.x `INFORMATION_SCHEMA`. jaydebeapi with `/opt/sdk-test-dbs/jars/h2.jar` (must match server 2.1.214); database `test`, port 9092. Test `LAZY_QUERY_EXECUTION=1` against `LIMIT` batches. |
| geode | Not SQL: regions from the dev REST API (port 8081), fields by sampling entries, OQL with no `OFFSET` and no working `bind-values`. The primary key is the region key. Apply the requirements where they fit and record where they don't. Start after one SQL port is done. |

## Connector Code

One directory per connector in this repo (`<name>/connector.py`, `configuration.json`, `requirements.txt`). Set the host in `configuration.json` (`localhost` when running `fivetran debug` on the VM, `35.202.214.246` from elsewhere).

| Connector | Driver | Sync strategy | Status |
|-----------|--------|---------------|--------|
| vertica | vertica-python | cursor on updated_at | Not yet run against a real DB |
| iris | sqlalchemy-iris | catalog discovery; incremental on `updated_at` (configurable) or full reload | General connector; edge-case tests + full initial sync with content comparison passed (2026-11-22); 12 scenarios not yet run |
| exasol | pyexasol (pure Python) | catalog discovery; incremental (configurable cursor) or full reload | General connector (PR #5). Edge-case tests, 12 scenarios (`exasol/scenarios.py`) and stress test passed (2026-11-22): 22 min, peak 1.60 GB. See `exasol/NOTES.md` |
| voltdb | requests (REST) | cursor on updated_at | SKIPPED |
| geode | requests (REST + OQL, port 8081) | cursor on updated_at | Smoke-tested: small incremental sync + one full initial sync, row counts match (2026-11-21) |
| cubrid | JPype1 + CUBRID JDBC jar (needs Java) | catalog discovery; incremental (configurable cursor) or full reload | General connector (PR #4). Edge-case tests, 12 scenarios and stress test passed (2026-11-22): 26.5 min, peak 1.40 GB. See `cubrid/NOTES.md` |
| mimer | mimerpy (needs native `libmimerapi.so`) | catalog discovery; incremental (configurable cursor) or full reload | General connector (PR #7). Edge-case tests, 12 scenarios and stress test passed (2026-11-22): 24 min, peak 1.56 GB. See `mimer/NOTES.md` |
| h2 | JPype1 + H2 JDBC jar (needs Java) | catalog discovery; incremental (configurable cursor) or full reload | General connector (PR #6). Edge-case tests, 12 scenarios and stress test passed (2026-11-22): 34 min, peak 1.40 GB. See `h2/NOTES.md` |

`fivetran debug` has been run on the VM for `iris`, `exasol`, `mimer`, `geode`, `cubrid` and `h2` (incremental from a late cursor: 9,989 rows each for the SQL databases; Geode's smaller dataset gives 985). Geode also had a full initial sync (100,000 customers / 1,000,000 orders, about 6 minutes, peak 393 MB). `vertica` has not run (no instance) and `voltdb` is skipped.

**What "smoke-tested" does and does not mean** (now only Geode). The connector connects, builds its schema and upserts a small slice (rows updated after late Dec 2024) with counts matching the database. Not tested: content/type fidelity beyond row counts, resume after a mid-sync failure, deletes, schema drift (schemas are hardcoded), concurrent writes. Do not call a connector "working" until it passes a full initial sync with a content comparison and the test scenarios. Open question: CUBRID's first run reported 9,548 upserts instead of 9,989; not reproducible, cause unknown.

Running `fivetran debug` on the VM:
- The `fivetran` CLI uses system Python 3.11 and does not install connector requirements. Install JDBC deps without root: `/usr/bin/python3 -m pip install --target ~/connector-deps jaydebeapi JPype1`, then run with `PYTHONPATH=~/connector-deps`.
- Use a scratch config/state file instead of editing `configuration.json`, so real passwords stay out of the repo. `debug` writes the final checkpoint back to the `--state` file.
- For long runs use `PYTHONUNBUFFERED=1` when redirecting output to a file (otherwise the log lags by minutes) and `--naming SOURCE`: the local debug runner re-normalizes every column name on every row, which was ~40% of sync time in a profile and does not happen in production. Column names that are already lowercase snake_case come out the same either way.
- Connectors log a timing breakdown every 250k rows and per table (`query`, `fetch`, `convert`, `upsert`, `checkpoint`). IRIS full sync of orders (10M rows): upsert 38%, query 22% (no index on `updated_at`, so each 50k batch re-scans and sorts the remaining rows, ~1.8 s), fetch 13%, convert 13%, checkpoint 13%. Fetch and convert time per row doubled over the run while process memory grew to ~2 GB. Cause confirmed with `gc.callbacks` timing (now in the log as "of which gc"): about 16 full collections per 250k rows throughout, each slower as the heap grows, so GC time per 250k rows rose from 1.3 s to 6.2 s by 4M rows. The connector holds at most one batch; the growth is most likely the debug runner (it keeps a set of every upserted key for the whole sync), so production may not see it. Not mitigated in the connector (no `gc.freeze()` / threshold changes).
- Pass timestamps and dates to `op.upsert` as `datetime`/`date` objects, not ISO strings: the SDK re-parses strings with `strptime` (~13% of sync time in a profile).
- Seeded data is dated 2022-2024. To test without syncing 11M rows, start from a late cursor, e.g. `{"customers_cursor": "2024-12-30 12:00:00", "orders_cursor": "2024-12-31 12:00:00"}`.
- The SDK requires `DECIMAL` columns to declare `precision`/`scale` in `schema()`, `DECIMAL` values as `str`/`int`, and `UTC_DATETIME` values as ISO 8601 with a zone. `schema()` returns a list of dicts (`{"table", "primary_key", "columns": {name: type}}`); there is no `SchemaBuilder` or `DataType`. `op.upsert` takes one record dict, not a list. `vertica` and `voltdb` were written against the same wrong API and will need the same treatment.
- Connector-specific gotchas found while debugging:
  - IRIS: selecting `updated_at` while also `ORDER BY updated_at` returns an internal sort-encoded value (e.g. `'1154657064703846976'`), so the connector selects `CAST(updated_at AS TIMESTAMP)`.
  - Exasol: unquoted identifiers are upper-cased, so the schema is `TESTDB`; pyexasol returns timestamps as strings unless `fetch_mapper=pyexasol.exasol_mapper`; set `validate_certificate` to `false` for the self-signed test cert.
  - Mimer: needs `MIMER_SQLHOSTS=/opt/sdk-test-dbs/sqlhosts` and `libmimerapi.so` on the loader path; `connect(dsn=...)` takes the database name (`mimerdb`), not host:port.
  - Geode: OQL has no `OFFSET` and the dev REST API's `bind-values` does not work, so the connector pages by keyset on `updated_at` and validates the cursor before putting it in the query. The old key-scan fallback used a wrong URL and silently returned zero rows, so it was removed (failures now surface).
- All connectors read with `updated_at >= cursor` (not `>`): rows sharing the cursor timestamp are never skipped on resume or with concurrent writes, and primary-key upserts make the re-read harmless.

## Test order

Decided 2026-11-22: **prove correctness on small data first, stress-test last.**

1. Edge-case tests (see **Porting the IRIS template**).
2. The 12 test scenarios below, on a small fixture. Each sync takes seconds, so the whole set can be re-run after every connector change, and databases run in parallel without the lock.
3. Stress test: the full 1M + 10M-row sync of the seeded tables under the lock, with peak memory and a content comparison. Only after all 12 scenarios pass.

Exasol, Mimer, CUBRID and H2 already ran the stress test (before this order was set); their next step is the scenarios.

## Test Scenarios

The 12 scenarios are listed in `test_scenarios.sql` (this repo). That file is written at full size against the seeded `orders`: **do not run it against the seeded tables.** Run the scaled-down versions below against a fixture in your own test schema.

**Fixture:** in your test schema, `customers` = seeded rows with `id <= 1000` and `orders` = seeded rows with `id <= 10000` (`CREATE TABLE ... AS SELECT`, then a primary key on `id`). The seeded tables are only read. The fixture is identical in every database, so expected results are the same everywhere. Recreate it before each full run of the scenarios. Point the connector at it with `schemas` set to your test schema and `include_tables` set to `customers,orders`.

**Check after every scenario:** compare the whole destination with the source (the fixture is small enough for a full field-by-field comparison): row counts, no duplicate primary keys, every column of every row equal, except where the scenario expects a difference.

1. Initial sync baseline
2. Incremental — new rows
3. Incremental — updates
4. Soft deletes
5. Hard deletes
6. Prolonged outage
7. Mid-sync failure
8. Schema drift — add column
9. Schema drift — drop column
10. Large payload rows
11. Cursor boundary fence-post
12. Concurrent writes during sync

Scaled-down versions (sync = `fivetran debug` re-using the saved state, unless noted):

| # | Change on the fixture | Expected |
|---|---|---|
| 1 | Initial sync from empty state | 1,000 + 10,000 rows, every field equal |
| 2 | Insert 500 orders (ids 10001-10500) with `updated_at` after the saved cursor | All 500 arrive; only those plus the boundary rows (`>=`) are re-read |
| 3 | Update `amount` on 100 orders and bump `updated_at` | New values in the destination; count unchanged |
| 4 | Set `status = 'cancelled'` on 50 orders and bump `updated_at` | Status updated in the destination |
| 5 | Hard-delete 10 orders | Still in the destination (cursor-based sync can't see deletes). Record as a known gap, not a failure |
| 6 | Outage: sync with the port pointed at a closed port, then insert 200 orders, then sync normally | First sync fails with a clear error and leaves state unchanged; the second picks up all 200, no duplicates. No container stops |
| 7 | Mid-sync failure: from empty state, run a scratch copy with a small checkpoint row cap (e.g. 1,000) that raises after a few checkpoints; then resume with the real connector | Resume completes; destination equals source, no duplicates |
| 8 | Add a nullable `discount_pct DECIMAL(5,2)`, set it on 100 orders and bump their `updated_at` | Column appears; values on those rows, NULL elsewhere |
| 9 | Add a `notes VARCHAR` column, sync, then drop it and sync | No failure; drift warning logged |
| 10 | Add a large text column and insert 5 orders with ~1 MB values | Values arrive intact (compare length and hash) |
| 11 | Insert 20 orders with `updated_at` exactly equal to the saved cursor value | All 20 arrive on the next sync |
| 12 | Concurrent writes: run a scratch copy with a small batch size and a short sleep per batch, and insert/update rows from a second connection while it runs; then sync again | After the follow-up sync the destination equals the source |

Record a pass/fail row per scenario in `<db>/NOTES.md`, with counts and anything the connector does by design.

## Infrastructure Reference

Full setup guide (gcloud commands, docker-compose.yml, startup script):
https://claude.ai/artifact/GhkQhLXsQFxPXWyd3A4NjR

## Priority Order (top 10 from Gong demand + build feasibility)

1. Vertica — highest demand (57 Gong calls), lowest friction
2. InterSystems IRIS / Caché
3. PICK/MultiValue (UniVerse, UniData, jBASE)
4. IBM TM1 / Planning Analytics
5. Netezza (IBM)
6. IBM Domino / Lotus Notes
7. CA IDMS
8. Progress OpenEdge
9. VSAM (IBM Mainframe)
10. BAAN / Infor LN / M3

## Environment Variables Needed

| Variable | Purpose |
|----------|---------|
| `GCLOUD_SERVICE_ACCOUNT_KEY` | GCP service account JSON for `sdk-test-deploy@internal-sales.iam.gserviceaccount.com` (cloud sessions) |
| `DOCKER_HUB_USER` | Docker Hub username (for pulling `vertica/vertica-ce`) |
| `DOCKER_HUB_TOKEN` | Docker Hub personal access token |

## Current state of the five database connectors (2026-12-04)

`iris/`, `exasol/`, `cubrid/`, `h2/` and `mimer/` hold the rewritten connectors (8 modules each, `README.md` for customers, `NOTES.md` for maintainers), the same code that goes into `community_connectors`, plus the maintainer material. Where things are:

| What | Where |
|---|---|
| Connector code and customer docs | `<db>/` |
| Maintainer notes (layout, types, results, known limits) | `<db>/NOTES.md` |
| Edge-case tables and 12-scenario runners | `edge_tables/`, `<db>/scenarios.py` |
| Source-vs-Snowflake harness, type and string checks, mutation test | `verify/` |
| Failure-midway fault injection, type probes, scenario patch check | `tests/csdk/` |
| Deploy, sync and resync against Fivetran | `deploy/` |
| What the SDK does with types, truncates and checkpoints; why the type rule is what it is | `docs/csdk-findings.md` |
| Notes of the first-draft connectors | `docs/first-draft-notes/` |

Tables without a primary key are synced insert-only since 2026-12-04 (requirement 3; checked locally on the VM with `tests/csdk/keyless_check.py`, the edge verifiers and the 12 scenarios). That change is **not deployed to Fivetran yet**, so Snowflake still lacks those tables and the harness still expects them to be skipped until it is redeployed.

Open items: Mimer's native library cannot be redistributed yet (Mimer's Linux downloads are behind an emailed 24-hour link and no licence text on redistribution was found, 2026-12-04); IRIS `MONEY` arrives as NULL; H2 `NUMERIC(38,38)` arrives as FLOAT; there is no IRIS scenario runner.

## Handoff / current state (2026-11-22)

- Everything is merged to `main` (seeding fixes PR #3; the Exasol, CUBRID, H2 and Mimer connectors PRs #4-#7). New work branches from `main`; the main checkout on the VM is on `main`. Each port agent's worktree (`~/wt-<db>`) is still there, with its test schema in its database.
- VM state outside the repo: `gh` installed and logged in (OAuth device login, 2026-11-22; can push and open PRs); git identity set in this checkout; JDBC/driver deps for `fivetran debug` in `~/connector-deps` (use `PYTHONPATH=~/connector-deps`); VM compose backup at `/opt/sdk-test-dbs/docker-compose.yml.bak-20261120233821`; Geode PDX persistence configured in its cluster config; Mimer `SEEDDB` databank created; CUBRID `dba` password set.
- Scratch `fivetran debug` config/state files live in each session's scratchpad and are lost between sessions. Recreate them from the password table above, outside the repo. IRIS state is `{"tables": {"<schema>.<table>": {...}}}` (see the porting guide); the old connectors use Geode `{"<region>": {"last_updated_at": "<ISO ts>"}}`, Exasol `{"<table>": {"updated_at": "..."}}`, the rest `{"<table>_cursor": "..."}`. Mimer also needs `MIMER_SQLHOSTS=/opt/sdk-test-dbs/sqlhosts`.
- **Edge-case tables are scripted** (2026-12-02). They used to be built by hand and were lost when the VM was rebuilt on 2026-12-01. `edge_tables/<db>/build_edge_tables.py` rebuilds them in each database's test schema (`FTTEST`, or `FTTest` for IRIS and Mimer), and `edge_tables/README.md` says how to run them, what each table tests, the results of the 2026-12-02 runs and what is not covered. IRIS's `FTTest` holds `typesdemo`, `typeguess`, `strguess`, `compositepk`, `nopk`, `coll_ide`, `coll-ide`, `colcoll`, `CamelCase` and `camel_case`; none of it is seeded data. After any change to a database or a connector, rebuild the tables rather than recreating them by hand, and update the script if the test needs a new table.
- **Scenario runners:** `<db>/scenarios.py` (Exasol, H2, CUBRID, Mimer) now test the rewritten, split connectors that are in this folder (2026-12-04): they copy every module and patch by exact text across modules. `python tests/csdk/check_scenario_patches.py <db>` checks the patches without a database. The first-draft runners are in git history (before this change); the first-draft notes are in `docs/first-draft-notes/`. They were re-run on the VM on 2026-12-04: 12 of 12 pass on all four, 5 and 12 as known gaps.
- Seeded data: `seed_data.py` creates Exasol's primary keys as disabled constraints (`CUSTOMERS_PK`, `ORDERS_PK`, the same ones that were first added by hand), and adds them to existing tables on a reseed. CUBRID's database charset is iso88591 but some seeded text holds UTF-8 bytes, which reads back garbled (see `cubrid/NOTES.md`).

## Next Steps

1. Port Geode: agent `geode` started 2026-11-22. Exasol, Mimer, CUBRID and H2 are done: edge cases, 12 scenarios and stress test.
2. Run the 12 scenarios on IRIS: agent `iris` started 2026-11-22 (see the IRIS note under **Porting tasks**). Still open on 2026-12-02: there is no `iris/scenarios.py`; the IRIS edge tables exist (`edge_tables/iris/`) and the connector findings are listed in `edge_tables/README.md`.
3. Decide what to do about CUBRID's charset (see the seeding note above).
4. Deployment: Mimer needs its native client library and CUBRID/H2 need Java, so all three need the SDK's custom-driver mechanism (Private Preview). Exasol is pure Python.
5. Get Vertica running (Docker Hub login), then port its connector to the current SDK API (it uses the same nonexistent APIs the others did)
6. Move credentials out of the repo and rotate them
7. `fivetran deploy` to a Fivetran workspace for end-to-end testing
