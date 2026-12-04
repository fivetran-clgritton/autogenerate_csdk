---
name: "InterSystems IRIS"
description: "Syncs tables from an InterSystems IRIS database using SQLAlchemy and the InterSystems IRIS driver, with incremental syncs on a cursor column."
category: "Databases"
---

# InterSystems IRIS Connector Example

## Connector overview

This connector syncs tables from InterSystems IRIS. It discovers tables, columns and primary keys from `INFORMATION_SCHEMA` and picks a strategy for each table:

- Incremental sync – The table has a usable cursor column (`updated_at` by default). Each sync reads the rows at or after the stored cursor value and upserts them. Rows whose cursor is `NULL` are read again on every sync, so they are never lost.
- Full reload – The table has no usable cursor column. The connector truncates the destination table in a deferred step and upserts every row in primary-key order, so a failed sync deletes nothing.

Deleted rows – An incremental sync only sees rows that exist, so a row deleted in the source stays in the destination. To make deletes reach the destination, force a full reload of the tables that need it with `cursor_overrides` (`schema.table=`); each sync then truncates the destination table in a deferred step and upserts every row. Decide this per table, because a full reload reads the whole table on every sync. If a full reload of a table is interrupted, the next sync continues from the last checkpoint without truncating again, so deletions made in the source stay in the destination until that table's next full reload.

Tables without a primary key are synced too, insert-only, and the connector raises a dashboard warning that lists them. Without a key, Fivetran hashes every value of a row into `_fivetran_id` and uses the hash as the row's identity. In an incremental sync a row that changes in the source arrives as a new row and the old version stays, and a row deleted in the source is not removed; a table without a cursor column is reloaded in full on every sync, so it does not have those two limits. Rows that are exact duplicates merge into one. Hashing every value of every row makes upserts slow on large tables, so give large tables a primary key or list them in `exclude_tables`. The rows of such a table are paged in `%ID` order, the unique row id that IRIS gives every SQL table; `%ID` is used only for ordering and is not delivered.

The code is split into one module per concern, all in the same folder:

- `connector.py` – The entry points (`schema`, `update`, `validate_configuration`) and the setup form.
- `settings.py` – Reading the configuration settings.
- `connection.py` – The InterSystems IRIS session class, connecting and retries.
- `sql_builder.py` – Building the SQL text, identifier quoting and keyset conditions.
- `discovery.py` – Finding the tables, columns, primary keys and cursor columns, and choosing a strategy per table.
- `type_conversion.py` – Mapping InterSystems IRIS column types to Fivetran types and converting values.
- `sync.py` – Reading tables in keyset batches and the incremental and full-reload strategies.
- `constants.py` – Constants shared by more than one module.

## Requirements
- [Supported Python versions](https://github.com/fivetran/community_connectors/blob/main/README.md#requirements)
- Operating system:
  - Windows: 10 or later (64-bit only)
  - macOS: 13 (Ventura) or later (Apple Silicon [arm64] or Intel [x86_64])
  - Linux: Distributions such as Ubuntu 20.04 or later, Debian 10 or later, or Amazon Linux 2 or later (arm64 or x86_64)
- An InterSystems IRIS database reachable over its SuperServer port (Caché is reachable through IRIS SQL).

## Getting started
Refer to the [Connector SDK Setup Guide](https://fivetran.com/docs/connector-sdk/getting-started) to get started.

To initialize a new Connector SDK project using this connector as a starting point, run:

```
fivetran init --template iris
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

> Note: This connector was developed against `fivetran-connector-sdk` 3.1.2. It passes `schema` in table definitions and `op.*` calls and uses a deferred `op.truncate()`, which older SDK versions such as 3.0.0 do not accept.

> Note: Ensure you have updated the `configuration.json` file with the necessary parameters before running `fivetran debug`. See the [Configuration file](#configuration-file) section for details on the required configuration parameters.


## Features
- Discovers tables, columns and primary keys from the source catalog, so no table list is needed.
- Chooses incremental sync or full reload for each table.
- Resumes an interrupted read from its last checkpoint.
- Filters tables with `schemas`, `include_tables` and `exclude_tables`.
- Skips IRIS system schemas (`INFORMATION_SCHEMA`, `%` schemas, the Ensemble schemas `Ens`, `Ens_*`, `EnsLib_*` and `EnsPortal_*`, and the HealthShare schemas `HS_*`, `HSFHIR*` and `HSMOD_*`) unless a schema is named in `schemas`.
- Retries connecting and running a batch query with exponential backoff.

## Configuration file
The connector declares a setup form with one field for each key, and a setup test that checks the values without connecting to the database. It reads these keys from `configuration.json`. All values are strings. A value in angle brackets is a required placeholder; replace it before running. Optional keys can stay empty.

```
{
  "host": "<IRIS_HOST>",
  "port": "",
  "username": "",
  "password": "<IRIS_PASSWORD>",
  "namespace": "",
  "schemas": "",
  "include_tables": "",
  "exclude_tables": "",
  "cursor_columns": "",
  "cursor_overrides": ""
}
```

- `host` – Host name or IP address of the IRIS server.
- `port` – Port of the IRIS SuperServer. Leave empty to use `1972`.
- `username` – Database user. Leave empty to use `_SYSTEM`.
- `password` – Password of the database user.
- `namespace` – IRIS namespace to read from. Leave empty to use `USER`.
- `schemas` – Comma-separated list of schemas to sync. Leave empty to sync every non-system schema.
- `include_tables` – Comma-separated list of tables to sync, as `schema.table` or a bare table name. Leave empty to sync all tables.
- `exclude_tables` – Comma-separated list of tables to skip, as `schema.table` or a bare table name.
- `cursor_columns` – Comma-separated candidate cursor column names, in order of preference. Leave empty to use `updated_at`.
- `cursor_overrides` – Comma-separated `schema.table=column` entries that choose the cursor column for one table. Use `schema.table=` with no column to force a full reload of that table.

> Note: When submitting connector code as a community connector in the open-source [Community Connector repository](https://github.com/fivetran/community_connectors/tree/main), ensure the `configuration.json` file has placeholder values. When adding the connector to your production repository, ensure that the `configuration.json` file is not checked into version control to protect sensitive information.


## Requirements file
The `requirements.txt` file lists the Python libraries the connector needs. This connector needs the InterSystems IRIS driver, SQLAlchemy and the IRIS dialect for SQLAlchemy:

```
intersystems-irispython==5.3.2
SQLAlchemy==2.1.9
sqlalchemy-iris==0.20.0
```

> Note: [Some packages](https://fivetran.com/docs/connector-sdk/technical-reference#preinstalledpackages) are pre-installed in the Connector SDK runtime environment. To avoid dependency conflicts, do not declare them in your `requirements.txt`.

## Authentication
The connector signs in with the database user and password from `configuration.json`. The user needs read access to the tables to sync and to `INFORMATION_SCHEMA`. Refer to `_create_engine()` for how the connection URL is built (it keeps special characters such as `@` in the password intact) and to `_connect()` for how the connection is opened. `_create_engine()` also passes the host as a `hostname` connect argument, because `sqlalchemy-iris` 0.19.1 and 0.20.0 ignore the host in the URL and silently connect to `localhost`. Use a dedicated read-only user, not an administrator account.


## Pagination
Each table is read with keyset paging, not with offsets. Refer to `_read_rows()`, which runs one bounded query per batch and continues each query strictly after the last `(cursor, primary key)` position delivered. `build_select_sql()` and `_build_keyset_condition()` build each query, and `_get_batch_limits()` sets the batch size, which is smaller for wide tables and for tables with stream columns. If a sync is interrupted, the position saved at the last checkpoint is used to resume. The `_upsert_rows()` function checkpoints on a row cap or a time interval, whichever comes first. The module docstring in `connector.py` describes the details that are specific to InterSystems IRIS.


## Data handling
- Discovery – `discover()` reads tables, columns, primary keys and indexes from `INFORMATION_SCHEMA`, applies the `schemas`, `include_tables` and `exclude_tables` settings, and picks the cursor column with `_choose_cursor()`. Tables without a primary key are skipped.
- Schema – `schema()` calls `build_table_definition()`, which declares the primary key of every synced table and, through `_get_declared_type()`, a type for every column except integers, which the SDK infers from the values. Text columns are declared, so a string such as `'true'` or `'00123'` is not retyped.
- Conversion – `get_converter()` and `convert_row()` turn driver values into the types the SDK accepts. Values that Python cannot hold exactly, such as wide `DECIMAL` values, are delivered as strings.
- Sync strategy – `_sync_incremental()` upserts rows at or after the stored cursor value and then re-sends rows with a `NULL` cursor with `_sync_null_cursor_rows()`. `_sync_full()` uses a deferred `op.truncate()` and then upserts every row.
- Privacy – Primary-key values are left out of log messages, because they can be personal data.


## Error handling
- Configuration – `validate_configuration()` raises a `ValueError` before any connection is made when a required value is missing, still a placeholder, or malformed. An invalid `cursor_overrides` entry is rejected by `validate_cursor_overrides()` with a message that shows the expected format.
- Retry with exponential backoff – `_wait_before_retry()` sleeps for `__RETRY_BASE_DELAY_SECONDS * 2^(attempt - 1)` seconds between attempts, up to `__MAX_RETRY_ATTEMPTS`. `_connect()` retries transient connection failures and fails at once when IRIS rejects the credentials. `fetch_rows()` retries a batch query on a new connection. A batch is fetched and converted completely before its first row is delivered, so a retry never skips or repeats a row. A failure while rows are being upserted is not retried, and the next sync resumes from the last checkpoint. After the last attempt, a `RuntimeError` is raised.
- Skipped and keyless tables – `_build_specs()` reports tables that have no columns in the catalog, and `_report_keyless_tables()` reports tables without a primary key, which are synced insert-only, with `op.warning()` so they appear on the dashboard.


## Tables created
The connector creates one destination table for each synced source table. The table keeps the source table name, and the source schema name is passed to the SDK as the schema. Columns and primary keys follow the source table. The set of tables depends on the source database and the `schemas`, `include_tables` and `exclude_tables` settings.


## Additional considerations
The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
