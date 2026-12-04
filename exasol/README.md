---
name: "Exasol"
description: "Syncs tables from an Exasol database using pyexasol, with incremental syncs on a cursor column and streamed reads."
category: "Databases"
---

# Exasol Connector Example

## Connector overview

This connector syncs tables from Exasol. It discovers tables, columns and primary keys from the `EXA_ALL_*` catalog views and picks a strategy for each table:

- Incremental sync – The table has a usable cursor column (`updated_at` by default). Each sync reads the rows at or after the stored cursor value and upserts them. Rows whose cursor is `NULL` are read again on every sync, so they are never lost.
- Full reload – The table has no usable cursor column. The connector truncates the destination table in a deferred step and upserts every row in primary-key order, so a failed sync deletes nothing.

Deleted rows – An incremental sync only sees rows that exist, so a row deleted in the source stays in the destination. To make deletes reach the destination, force a full reload of the tables that need it with `cursor_overrides` (`schema.table=`); each sync then truncates the destination table in a deferred step and upserts every row. Decide this per table, because a full reload reads the whole table on every sync. If a full reload of a table is interrupted, the next sync continues from the last checkpoint without truncating again, so deletions made in the source stay in the destination until that table's next full reload.

Tables without a primary key are synced too, insert-only, and the connector raises a dashboard warning that lists them. Without a key, Fivetran hashes every value of a row into `_fivetran_id` and uses the hash as the row's identity. In an incremental sync a row that changes in the source arrives as a new row and the old version stays, and a row deleted in the source is not removed; a table without a cursor column is reloaded in full on every sync, so it does not have those two limits. Rows that are exact duplicates merge into one. Hashing every value of every row makes upserts slow on large tables, so give large tables a primary key or list them in `exclude_tables`. Without a unique order to continue from, such a table is read with one query, ordered by the cursor column when it has one, instead of in chunks.

The code is split into one module per concern, all in the same folder:

- `connector.py` – The entry points (`schema`, `update`, `validate_configuration`) and the setup form.
- `settings.py` – Reading the configuration settings.
- `connection.py` – The Exasol session class, connecting and retries.
- `sql_builder.py` – Building the SQL text, identifier quoting and keyset conditions.
- `discovery.py` – Finding the tables, columns, primary keys and cursor columns, and choosing a strategy per table.
- `type_conversion.py` – Mapping Exasol column types to Fivetran types and converting values.
- `sync.py` – Reading tables in keyset batches and the incremental and full-reload strategies.
- `constants.py` – Constants shared by more than one module.

## Requirements
- [Supported Python versions](https://github.com/fivetran/community_connectors/blob/main/README.md#requirements)
- Operating system:
  - Windows: 10 or later (64-bit only)
  - macOS: 13 (Ventura) or later (Apple Silicon [arm64] or Intel [x86_64])
  - Linux: Distributions such as Ubuntu 20.04 or later, Debian 10 or later, or Amazon Linux 2 or later (arm64 or x86_64)
- An Exasol database reachable over its WebSocket port.

## Getting started
Refer to the [Connector SDK Setup Guide](https://fivetran.com/docs/connector-sdk/getting-started) to get started.

To initialize a new Connector SDK project using this connector as a starting point, run:

```
fivetran init --template exasol
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

> Note: This connector was developed against `fivetran-connector-sdk` 3.1.2. It passes `schema` in table definitions and `op.*` calls and uses a deferred `op.truncate()`, which older SDK versions such as 3.0.0 do not accept.

> Note: Ensure you have updated the `configuration.json` file with the necessary parameters before running `fivetran debug`. See the [Configuration file](#configuration-file) section for details on the required configuration parameters.


## Features
- Discovers tables, columns and primary keys from the source catalog, so no table list is needed.
- Chooses incremental sync or full reload for each table.
- Resumes an interrupted read from its last checkpoint.
- Filters tables with `schemas`, `include_tables` and `exclude_tables`.
- Streams each query's result set through the pyexasol result-set handle, so the connector holds one chunk at a time.
- Retries connecting and starting a query with exponential backoff.
- Treats disabled (unenforced) primary-key constraints as primary keys. Exasol does not check them, so duplicate key values in the source collapse into one destination row.


## Configuration file
The connector declares a setup form with one field for each key, and a setup test that checks the values without connecting to the database. It reads these keys from `configuration.json`. All values are strings. A value in angle brackets is a required placeholder; replace it before running. Optional keys can stay empty.

```
{
  "host": "<EXASOL_HOST>",
  "port": "",
  "username": "<EXASOL_USER>",
  "password": "<EXASOL_PASSWORD>",
  "validate_certificate": "",
  "schemas": "",
  "include_tables": "",
  "exclude_tables": "",
  "cursor_columns": "",
  "cursor_overrides": ""
}
```

- `host` – Host name or IP address of the Exasol server.
- `port` – Port of the Exasol server. Leave empty to use `8563`.
- `username` – Database user.
- `password` – Password of the database user.
- `validate_certificate` – `true` or `false`. Leave empty to use `true`. Set `false` only for servers with a self-signed certificate.
- `schemas` – Comma-separated list of schemas to sync. Leave empty to sync every non-system schema. Virtual schemas, which are views over other systems, are skipped unless named here.
- `include_tables` – Comma-separated list of tables to sync, as `schema.table` or a bare table name. Leave empty to sync all tables.
- `exclude_tables` – Comma-separated list of tables to skip, as `schema.table` or a bare table name.
- `cursor_columns` – Comma-separated candidate cursor column names, in order of preference. Leave empty to use `updated_at`. A column can be a cursor only if its type is `TIMESTAMP`, `TIMESTAMP WITH LOCAL TIME ZONE`, `DATE` or a `DECIMAL` with scale 0; other columns with a matching name are ignored.
- `cursor_overrides` – Comma-separated `schema.table=column` entries that choose the cursor column for one table. Use `schema.table=` with no column to force a full reload of that table.

> Note: When submitting connector code as a community connector in the open-source [Community Connector repository](https://github.com/fivetran/community_connectors/tree/main), ensure the `configuration.json` file has placeholder values. When adding the connector to your production repository, ensure that the `configuration.json` file is not checked into version control to protect sensitive information.


## Requirements file
The `requirements.txt` file lists the Python libraries the connector needs. This connector needs `pyexasol`, the Exasol driver:

```
pyexasol==4.1.0
```

> Note: [Some packages](https://fivetran.com/docs/connector-sdk/technical-reference#preinstalledpackages) are pre-installed in the Connector SDK runtime environment. To avoid dependency conflicts, do not declare them in your `requirements.txt`.

## Authentication
The connector signs in with the database user and password from `configuration.json`. The user needs read access to the tables to sync and to the `EXA_ALL_*` catalog views. Refer to `_connect()` for how the connection is made: it calls `_open_connection()`, which opens an encrypted connection, optionally skips certificate validation for self-signed certificates, and applies the session settings that fix the timestamp and number formats. Use a dedicated read-only user, not an administrator account.


## Pagination
Each table is read with keyset paging, not with offsets. Refer to `_read_rows()`, which runs one query per chunk of up to `ROWS_PER_QUERY` rows and streams the result set through `_fetch_batches()`. `build_select_sql()` and `_build_keyset_condition()` build each query so that it continues strictly after the last `(cursor, primary key)` position delivered. If a sync is interrupted, the position saved at the last checkpoint is used to resume. The `_upsert_rows()` function checkpoints on a row cap or a time interval, whichever comes first. The module docstring in `connector.py` describes the details that are specific to Exasol.


## Data handling
- Discovery – `discover()` reads tables, columns and primary keys from the `EXA_ALL_*` catalog views, applies the `schemas`, `include_tables` and `exclude_tables` settings, and picks the cursor column with `_choose_cursor()`. Tables whose destination names would collide, and tables without a primary key, are skipped.
- Schema – `schema()` calls `build_table_definition()`, which declares the primary key of every synced table and, through `_get_declared_type()`, a type for every column. Every column is declared because the SDK's type inference guesses wrong for some values: a `VARCHAR` holding `'t'` becomes a boolean, `'123'` an integer, and a Python float a 32-bit `FLOAT`.
- Conversion – `get_converter()` and `convert_row()` turn raw driver values into the types the SDK accepts. Values that Python cannot hold exactly, such as wide `DECIMAL` values, are delivered as strings.
- Sync strategy – `_sync_incremental()` upserts rows at or after the stored cursor value and then re-sends rows with a `NULL` cursor with `_sync_null_cursor_rows()`. `_sync_full()` uses a deferred `op.truncate()` and then upserts every row.
- Privacy – Primary-key values are left out of log messages, because they can be personal data.


## Error handling
- Configuration – `validate_configuration()` raises a `ValueError` before any connection is made when a required value is missing, still a placeholder, or malformed. An invalid `cursor_overrides` entry is rejected by `validate_cursor_overrides()` with a message that shows the expected format.
- Retry with exponential backoff – `_wait_before_retry()` sleeps for `__RETRY_BASE_DELAY_SECONDS * 2^(attempt - 1)` seconds between attempts, up to `__MAX_RETRY_ATTEMPTS`. `_connect()` retries transient network failures and fails at once when Exasol rejects the credentials. `execute_with_retry()` retries the start of a query on a new connection, and only before any row of that query has been read, so no row is skipped or sent twice. A failure in the middle of a result set is not retried. After the last attempt, a `RuntimeError` is raised.
- Keyless tables – `_report_keyless_tables()` reports tables without a primary key, which are synced insert-only, with `op.warning()`, so they appear on the dashboard.


## Tables created
The connector creates one destination table for each synced source table. The table keeps the source table name, and the source schema name is passed to the SDK as the schema. Columns and primary keys follow the source table. The set of tables depends on the source database and the `schemas`, `include_tables` and `exclude_tables` settings.


## Additional considerations
The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
