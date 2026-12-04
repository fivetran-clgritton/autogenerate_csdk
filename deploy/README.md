# deploy

Scripts to deploy the five database connectors (`iris`, `exasol`, `cubrid`, `h2`, `mimer`) from this repo to Fivetran sandbox connections and to trigger syncs and resyncs, so the Snowflake checks in `verify/` run against the code in the repo.

## Setup (once)

1. A Python 3.12 venv with the Fivetran CLI and SDK (tested with fivetran-cli 1.1.0 and fivetran-connector-sdk 3.1.2); put `fivetran` on `PATH` or set `FIVETRAN=/path/to/fivetran`.
2. In the environment: `FIVETRAN_API_KEY` (the base64 key used for Basic auth; never print it, never pass it to `curl -u`) and `FIVETRAN_DESTINATION_NAME` (the destination's name).
3. One real config per database, **outside the project folders** (`fivetran deploy` zips the folder it deploys): `deploy/local/<db>.config.json` (git-ignored, mode 600). Use the `<db>/configuration.json` files as templates; they hold placeholders only.
   `host` must be an address Fivetran's sandbox can reach, never `localhost` (this cost a day with IRIS; see `iris/NOTES.md`). The VM's firewall must allow Fivetran's published IP ranges for the destination's region.
4. Copy `deploy/connections.example.env` to `deploy/connections.local.env` and fill in the connection ids (the last part of each connection's dashboard URL). Connections are named `auto_<db>`; the first `fivetran deploy` creates a missing one (it starts paused: unpause it).
5. Mimer only: copy the proprietary `libmimerapi.so` to `mimer/drivers/` before deploying (it is git-ignored).

## Use

```bash
deploy/deploy.sh h2 cubrid            # deploy the folders as they are in this repo
deploy/sync.sh h2                     # trigger a normal sync and wait for it to finish
deploy/resync.sh h2                   # trigger a historical resync and wait (all names if none given)
```

The scripts print the trigger result and a finished line per connection (`scheduled <succeeded_at> <failed_at>`); a finish after the trigger time with an unchanged `failed_at` is a success.

- `fivetran deploy` can print `Read timed out (read timeout=60)` at the setup test (seen for CUBRID and once for H2). The package is uploaded and live. Confirm with `GET /v1/connections/<id>`: `config.package_id` is the new package and the status is connected.
- Before judging column types in Snowflake, **drop the connector's destination schemas** (`AUTO_<DB>_<SOURCE_SCHEMA>`) and then run `deploy/resync.sh <db>`. Snowflake keeps the type a column first had. Dropping a schema is done by whoever has Snowflake access, not by these scripts.
- After deploying, record `md5` of each file in the folder, so the copy that the verification harness reads on the VM can be checked against what Fivetran runs.
- Leave failed connections enabled; do not pause them.

## What is not scripted

Creating the destination, the VM and its databases (see `CLAUDE.md`), the Snowflake key pair used by the harness (see `verify/`), and unpausing a brand-new connection.
