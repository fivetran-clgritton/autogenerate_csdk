---
name: "Mimer SQL"
description: "Syncs tables from a Mimer SQL database using the mimerpy client, with incremental syncs on a cursor column and server-side cursors."
category: "Databases"
---

# Mimer SQL Connector Example

## Connector overview

This connector syncs tables from Mimer SQL. It discovers tables, columns and primary keys from `INFORMATION_SCHEMA` and picks a strategy for each table:

- Incremental sync – The table has a usable cursor column (`updated_at` by default). Each sync reads the rows at or after the stored cursor value and upserts them. Rows whose cursor is `NULL` are read again on every sync, so they are never lost.
- Full reload – The table has no usable cursor column. The connector truncates the destination table in a deferred step and upserts every row in primary-key order, so a failed sync deletes nothing.

Deleted rows – An incremental sync only sees rows that exist, so a row deleted in the source stays in the destination. To make deletes reach the destination, force a full reload of the tables that need it with `cursor_overrides` (`schema.table=`); each sync then truncates the destination table in a deferred step and upserts every row. Decide this per table, because a full reload reads the whole table on every sync. If a full reload of a table is interrupted, the next sync continues from the last checkpoint without truncating again, so deletions made in the source stay in the destination until that table's next full reload.

Tables without a primary key are synced too, insert-only, and the connector raises a dashboard warning that lists them. Without a key, Fivetran hashes every value of a row into `_fivetran_id` and uses the hash as the row's identity. In an incremental sync a row that changes in the source arrives as a new row and the old version stays, and a row deleted in the source is not removed; a table without a cursor column is reloaded in full on every sync, so it does not have those two limits. Rows that are exact duplicates merge into one. Hashing every value of every row makes upserts slow on large tables, so give large tables a primary key or list them in `exclude_tables`. Without a unique order to continue from, such a table is read without keyset continuation: one query, ordered by the cursor column when it has one.

The code is split into one module per concern, all in the same folder:

- `connector.py` – The entry points (`schema`, `update`, `validate_configuration`) and the setup form.
- `settings.py` – Reading the configuration settings.
- `connection.py` – The Mimer SQL session class, connecting and retries.
- `sql_builder.py` – Building the SQL text, identifier quoting and keyset conditions.
- `discovery.py` – Finding the tables, columns, primary keys and cursor columns, and choosing a strategy per table.
- `type_conversion.py` – Mapping Mimer SQL column types to Fivetran types and converting values.
- `sync.py` – Reading tables in keyset batches and the incremental and full-reload strategies.
- `constants.py` – Constants shared by more than one module.

## Requirements
- [Supported Python versions](https://github.com/fivetran/community_connectors/blob/main/README.md#requirements)
- Operating system:
  - Windows: 10 or later (64-bit only)
  - macOS: 13 (Ventura) or later (Apple Silicon [arm64] or Intel [x86_64])
  - Linux: Distributions such as Ubuntu 20.04 or later, Debian 10 or later, or Amazon Linux 2 or later (arm64 or x86_64)
- The Mimer client library `libmimerapi.so` (Mimer SQL 11 or later, Linux x86-64, which needs OpenSSL 3). It is proprietary and is not included in this repository. Get it from a Mimer SQL client or server installation, for example the Linux download on the [Mimer developer site](https://developer.mimer.com/products/downloads/mimer-sql-for-linux/), and check Mimer's license terms for your use. To deploy to Fivetran, copy `libmimerapi.so` into the `drivers` folder before you run `fivetran deploy`; `drivers/installation.sh` then installs it with the OpenSSL 3 runtime into `/usr/local/lib`, where the connector finds it. To run it on your own machine, set `MIMERAPI_PATH`, place the library next to `connector.py`, or install it on the system loader path.

## Getting started
Refer to the [Connector SDK Setup Guide](https://fivetran.com/docs/connector-sdk/getting-started) to get started.

To initialize a new Connector SDK project using this connector as a starting point, run:

```
fivetran init --template mimer
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

> Note: This connector was developed against `fivetran-connector-sdk` 3.1.2. It passes `schema` in table definitions and `op.*` calls and uses a deferred `op.truncate()`, which older SDK versions such as 3.0.0 do not accept.

> Note: Ensure you have updated the `configuration.json` file with the necessary parameters before running `fivetran debug`. See the [Configuration file](#configuration-file) section for details on the required configuration parameters.


## Features
- Discovers tables, columns and primary keys from the source catalog, so no table list is needed.
- Chooses incremental sync or full reload for each table.
- Resumes an interrupted read from its last checkpoint.
- Filters tables with `schemas`, `include_tables` and `exclude_tables`.
- Reads each table with one server-side cursor in a read-only transaction, so the client holds one batch at a time.
- Retries connecting and starting a query with exponential backoff.
- Writes an `SQLHOSTS` file from the host, port and database settings, because the Mimer client resolves database names through it.

## Configuration file
The connector declares a setup form with one field for each key, and a setup test that checks the values without connecting to the database. It reads these keys from `configuration.json`. All values are strings. A value in angle brackets is a required placeholder; replace it before running. Optional keys can stay empty.

```
{
  "host": "<MIMER_HOST>",
  "port": "",
  "database": "",
  "username": "",
  "password": "<MIMER_PASSWORD>",
  "schemas": "",
  "include_tables": "",
  "exclude_tables": "",
  "cursor_columns": "",
  "cursor_overrides": ""
}
```

- `host` – Host name or IP address of the Mimer SQL server.
- `port` – Port of the Mimer SQL server. Leave empty to use `1360`.
- `database` – Database name. Leave empty to use `mimerdb`.
- `username` – Database user. Leave empty to use `SYSADM`.
- `password` – Password of the database user.
- `schemas` – Comma-separated list of schemas to sync. Leave empty to sync every non-system schema.
- `include_tables` – Comma-separated list of tables to sync, as `schema.table` or a bare table name. Leave empty to sync all tables.
- `exclude_tables` – Comma-separated list of tables to skip, as `schema.table` or a bare table name.
- `cursor_columns` – Comma-separated candidate cursor column names, in order of preference. Leave empty to use `updated_at`.
- `cursor_overrides` – Comma-separated `schema.table=column` entries that choose the cursor column for one table. Use `schema.table=` with no column to force a full reload of that table.

> Note: When submitting connector code as a community connector in the open-source [Community Connector repository](https://github.com/fivetran/community_connectors/tree/main), ensure the `configuration.json` file has placeholder values. When adding the connector to your production repository, ensure that the `configuration.json` file is not checked into version control to protect sensitive information.


## Requirements file
The `requirements.txt` file lists the Python libraries the connector needs. This connector needs `mimerpy`, the Mimer SQL driver, pinned to the version it was tested with:

```
mimerpy==1.3.11
```

> Note: [Some packages](https://fivetran.com/docs/connector-sdk/technical-reference#preinstalledpackages) are pre-installed in the Connector SDK runtime environment. To avoid dependency conflicts, do not declare them in your `requirements.txt`.

## Authentication
The connector signs in with the database user and password from `configuration.json`. The user needs read access to the tables to sync and to `INFORMATION_SCHEMA`. Refer to `_connect()` for how the connection is made: it calls `_open_connection()`, which checks that the server is reachable, writes the `SQLHOSTS` file with `_write_sqlhosts()`, and opens a read-only `mimerpy` connection. The `_import_mimerpy()` function loads the client library. Use a dedicated read-only user, not an administrator account.


## Pagination
Each table is read with keyset paging through one server-side cursor, not with offsets. Refer to `_read_rows()`, which starts the query with `start_query()` and streams the result set in batches. `_build_select_sql()` and `build_keyset_condition()` build the query so that it continues strictly after the last `(cursor, primary key)` position delivered. If a sync is interrupted, the position saved at the last checkpoint is used to resume. The `_upsert_rows()` function checkpoints on a row cap or a time interval, whichever comes first. The module docstring in `connector.py` describes the details that are specific to Mimer SQL.


## Data handling
- Discovery – `discover()` reads tables, columns, primary keys and indexes from `INFORMATION_SCHEMA`, applies the `schemas`, `include_tables` and `exclude_tables` settings, and picks the cursor column with `_choose_cursor()`. Tables without a primary key are skipped.
- Schema – `schema()` calls `build_table_definition()`, which declares the primary key of every synced table and, through `_get_declared_type()`, a type for every column except integers and `REAL`, which the SDK infers from the values. Text columns are declared, so a string such as `'true'` or `'00123'` is not retyped.
- Conversion – `get_converter()` and `_convert_rows()` turn driver values into the types the SDK accepts. Values that Python cannot hold exactly are delivered as strings. `TIME` and `TIMESTAMP` values with more than six fractional digits are cut to microseconds, because the driver returns Python `time` and `datetime` objects.
- Sync strategy – `_sync_incremental()` upserts rows at or after the stored cursor value and then re-sends rows with a `NULL` cursor with `_sync_null_cursor_rows()`. `_sync_full()` uses a deferred `op.truncate()` and then upserts every row.
- Privacy – Primary-key values are left out of log messages, because they can be personal data.


## Error handling
- Configuration – `validate_configuration()` raises a `ValueError` before any connection is made when a required value is missing, still a placeholder, or malformed. An invalid `cursor_overrides` entry is rejected by `validate_cursor_overrides()` with a message that shows the expected format.
- Retry with exponential backoff – `_wait_before_retry()` sleeps for `__RETRY_BASE_DELAY_SECONDS * 2^(attempt - 1)` seconds between attempts, up to `__MAX_RETRY_ATTEMPTS`. `_call_with_retry()` retries `OSError` (for example a refused connection or a timeout) and a dropped connection (`mimerpy` `OperationalError`). `_connect()` uses it to open the connection, and `start_query()` uses it to start a query on a new connection, only before any row of that query has been read, so no row is skipped or sent twice. A failure in the middle of a result set is not retried. After the last attempt, a `RuntimeError` is raised.
- Bad credentials – `_is_login_failure()` recognises Mimer login errors and any error that mentions the login, the password or authentication. These fail at once with a `RuntimeError`, without a retry.
- Fetch array size – `_set_array_size()` raises the rows per network round trip through the native library. If that fails, the sync still works, only slower, and one `op.warning()` tells you.
- Keyless tables – `_report_keyless_tables()` reports tables without a primary key, which are synced insert-only, with `op.warning()`, so they appear on the dashboard.


## Tables created
The connector creates one destination table for each synced source table. The table keeps the source table name, and the source schema name is passed to the SDK as the schema. Columns and primary keys follow the source table. The set of tables depends on the source database and the `schemas`, `include_tables` and `exclude_tables` settings.


## Additional considerations
The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
