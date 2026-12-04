---
name: "CUBRID"
description: "Syncs tables from a CUBRID 11.x database through the CUBRID JDBC driver and JPype, with incremental syncs on a cursor column."
category: "Databases"
---

# CUBRID Connector Example

## Connector overview

This connector syncs tables from CUBRID. It discovers tables, columns and primary keys from the CUBRID catalog (`db_class`, `db_attribute`, `db_index`, `db_index_key`) and picks a strategy for each table:

- Incremental sync – The table has a usable cursor column (`updated_at` by default). The first sync reads the whole table in primary-key order and stores the cursor maximum that was read before the sync started. Later syncs read the rows at or after the stored cursor value and upsert them. Rows whose cursor is `NULL` are read again on every sync, so they are never lost.
- Full reload – The table has no usable cursor column. The connector truncates the destination table in a deferred step and upserts every row in primary-key order, so a failed sync deletes nothing.

Deleted rows – An incremental sync only sees rows that exist, so a row deleted in the source stays in the destination. To make deletes reach the destination, force a full reload of the tables that need it with `cursor_overrides` (`schema.table=`); each sync then truncates the destination table in a deferred step and upserts every row. Decide this per table, because a full reload reads the whole table on every sync. If a full reload of a table is interrupted, the next sync continues from the last checkpoint without truncating again, so deletions made in the source stay in the destination until that table's next full reload.

Tables without a primary key are synced too, insert-only, and the connector raises a dashboard warning that lists them. Without a key, Fivetran hashes every value of a row into `_fivetran_id` and uses the hash as the row's identity. In an incremental sync a row that changes in the source arrives as a new row and the old version stays, and a row deleted in the source is not removed; a table without a cursor column is reloaded in full on every sync, so it does not have those two limits. Rows that are exact duplicates merge into one. Hashing every value of every row makes upserts slow on large tables, so give large tables a primary key or list them in `exclude_tables`. Without a unique order to continue from, such a table is read with one query, ordered by the cursor column when it has one, instead of in chunks.

The code is split into one module per concern, all in the same folder:

- `connector.py` – The entry points (`schema`, `update`, `validate_configuration`) and the setup form.
- `settings.py` – Reading the configuration settings.
- `connection.py` – The CUBRID session class, connecting and retries.
- `sql_builder.py` – Building the SQL text, identifier quoting and keyset conditions.
- `discovery.py` – Finding the tables, columns, primary keys and cursor columns, and choosing a strategy per table.
- `type_conversion.py` – Mapping CUBRID column types to Fivetran types and converting values.
- `sync.py` – Reading tables in keyset batches and the incremental and full-reload strategies.
- `constants.py` – Constants shared by more than one module.

## Requirements
- [Supported Python versions](https://github.com/fivetran/community_connectors/blob/main/README.md#requirements)
- Operating system:
  - Windows: 10 or later (64-bit only)
  - macOS: 13 (Ventura) or later (Apple Silicon [arm64] or Intel [x86_64])
  - Linux: Distributions such as Ubuntu 20.04 or later, Debian 10 or later, or Amazon Linux 2 or later (arm64 or x86_64)
- A Java runtime.
- A Java runtime and the CUBRID JDBC jar. In Fivetran, `drivers/installation.sh` installs OpenJDK 17 and the jar (CUBRID JDBC 11.3.2.0053 from Maven Central, with its checksum verified) to `/opt/cubrid/cubrid_jdbc.jar`, which the connector finds without configuration. To run it on your own machine, install Java, download the jar and place it as `drivers/cubrid_jdbc.jar`, or point `jdbc_jar` at it.

## Getting started
Refer to the [Connector SDK Setup Guide](https://fivetran.com/docs/connector-sdk/getting-started) to get started.

To initialize a new Connector SDK project using this connector as a starting point, run:

```
fivetran init --template cubrid
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

> Note: This connector was developed against `fivetran-connector-sdk` 3.1.2. It passes `schema` in table definitions and `op.*` calls and uses a deferred `op.truncate()`, which older SDK versions such as 3.0.0 do not accept. Running this connector in Fivetran needs a Java runtime and the CUBRID JDBC jar, which `drivers/installation.sh` installs when you deploy.

> Note: Ensure you have updated the `configuration.json` file with the necessary parameters before running `fivetran debug`. See the [Configuration file](#configuration-file) section for details on the required configuration parameters.


## Features
- Discovers tables, columns and primary keys from the source catalog, so no table list is needed.
- Chooses incremental sync or full reload for each table.
- Resumes a large read after the last row delivered (keyset paging), so a failed sync continues from its last checkpoint.
- Checkpoints on a row cap or a time interval, whichever comes first, to keep memory bounded.
- Filters tables with `schemas`, `include_tables` and `exclude_tables`.
- Reads through the JDBC driver with JPype instead of `jaydebeapi`, whose value converters shift timestamps and turn scaled `NUMERIC` values into floats.
- Retries connecting and starting a query with exponential backoff.

## Configuration file
The connector declares a setup form with one field for each key, and a setup test that checks the values without connecting to the database. It reads these keys from `configuration.json`. All values are strings. A value in angle brackets is a required placeholder; replace it before running. Optional keys can stay empty.

```
{
  "host": "<CUBRID_HOST>",
  "port": "",
  "database": "<CUBRID_DATABASE>",
  "username": "<CUBRID_USER>",
  "password": "",
  "jdbc_jar": "",
  "schemas": "",
  "include_tables": "",
  "exclude_tables": "",
  "cursor_columns": "",
  "cursor_overrides": ""
}
```

- `host` – Host name or IP address of the CUBRID broker.
- `port` – Broker port. Leave empty to use `33000`.
- `database` – Name of the CUBRID database.
- `username` – Database user.
- `password` – Password of the database user. Leave empty if the user has none.
- `jdbc_jar` – Path to the CUBRID JDBC jar. Leave empty to use the `CUBRID_JDBC_JAR` environment variable, then `drivers/cubrid_jdbc.jar` next to `connector.py`, then `/opt/cubrid/cubrid_jdbc.jar`, where `drivers/installation.sh` installs it.
- `schemas` – Comma-separated list of schemas to sync. Leave empty to sync every non-system schema.
- `include_tables` – Comma-separated list of tables to sync, as `schema.table` or a bare table name. Leave empty to sync all tables.
- `exclude_tables` – Comma-separated list of tables to skip, as `schema.table` or a bare table name.
- `cursor_columns` – Comma-separated candidate cursor column names, in order of preference. Leave empty to use `updated_at`.
- `cursor_overrides` – Comma-separated `schema.table=column` entries that choose the cursor column for one table. Use `schema.table=` with no column to force a full reload of that table.

> Note: When submitting connector code as a community connector in the open-source [Community Connector repository](https://github.com/fivetran/community_connectors/tree/main), ensure the `configuration.json` file has placeholder values. When adding the connector to your production repository, ensure that the `configuration.json` file is not checked into version control to protect sensitive information.


## Requirements file
The `requirements.txt` file lists the Python libraries the connector needs. This connector needs `JPype1`, which starts the Java runtime and calls the JDBC driver:

```
JPype1==1.8.1
```

> Note: [Some packages](https://fivetran.com/docs/connector-sdk/technical-reference#preinstalledpackages) are pre-installed in the Connector SDK runtime environment. To avoid dependency conflicts, do not declare them in your `requirements.txt`.

## Authentication
The connector signs in with the database user and password from `configuration.json`. The user needs read access to the tables to sync and to the catalog tables. Refer to `_connect()` for how the connection is made: it finds the jar with `_find_jdbc_jar()`, starts the JVM once per process with `_start_jvm()`, and opens a read-only connection with `_open_connection()`, which builds the URL in `_build_jdbc_url()`. The user and password are passed as connection properties, not in the URL. Use a dedicated read-only user, not an administrator account.


## Pagination
Rows are streamed from the database through the JDBC fetch size, so the connector holds one fetch at a time. `_read_rows()` reads a table with keyset paging, not with offsets. `build_select_sql()` and `_build_keyset_condition()` build each query so that it continues strictly after the last position delivered, and `_stream_batches()` converts the rows in groups. If a sync is interrupted, the position saved at the last checkpoint is used to resume.

The number of queries depends on the strategy:
- Incremental sync, later syncs – `_sync_incremental()` runs one query ordered by the cursor and then the primary key. Its sort covers only the rows changed since the last sync.
- First incremental sync, full reload and rows with a `NULL` cursor – `_sync_incremental_initial()`, `_sync_full()` and `_sync_null_cursor_rows()` read in primary-key order, which the primary-key index serves without a sort, and run one query for each `__ROWS_PER_QUERY` rows. The CUBRID server materializes a query's whole result before it returns the first row, and the chunks keep each query bounded.

`_upsert_rows()` checkpoints on a row cap or a time interval, whichever comes first, because the SDK buffers upserted rows in memory until the next checkpoint. The module docstring in `connector.py` describes the details that are specific to CUBRID.


## Data handling
- Discovery – `discover()` reads tables, columns and primary keys from the catalog with `_select_tables()` and `_load_catalog()`, applies the `schemas`, `include_tables` and `exclude_tables` settings, and picks the cursor column with `_choose_cursor()`. Views, partitions (they are read through their parent table) and tables without a primary key are not synced.
- Schema – `schema()` calls `build_table_definition()`, which declares the primary key of every synced table and, through `_get_declared_type()`, a type for every column except integers, which the SDK infers from the values. Text columns are declared, so a string such as `'true'` or `'00123'` is not retyped.
- Conversion – `get_converter()` and `convert_row()` turn raw driver values into the types the SDK accepts. Timestamps and dates are passed as `datetime` and `date` objects, because the SDK is slower when it parses text. Values with a time zone are read with `TO_CHAR` so that the offset is kept, and are delivered in UTC. Values that Python cannot hold exactly, such as wide `NUMERIC` values, are delivered as strings.
- Sync strategy – `_sync_incremental_initial()` reads the whole table in primary-key order on the first sync of an incremental table. `_sync_incremental()` upserts rows at or after the stored cursor value on later syncs and then re-sends rows with a `NULL` cursor with `_sync_null_cursor_rows()`. `_sync_full()` uses a deferred `op.truncate()` and then upserts every row. `_prepare_table_state()` restarts a table from the beginning when its strategy or cursor column changes, and reports added and dropped columns.
- Garbage collection – `_checkpoint()` calls `_freeze_garbage_collector()` after each checkpoint. JPype triggers many full Python garbage collections while rows are fetched, and each one walks every long-lived object. Freezing the survivors keeps them out of later collections.
- Privacy – Primary-key values are left out of log messages, because they can be personal data.


## Error handling
- Configuration – `validate_configuration()` raises a `ValueError` before any connection is made when a required value is missing, still a placeholder, or malformed. An invalid `cursor_overrides` entry is rejected by `validate_cursor_overrides()` with a message that shows the expected format.
- Retry with exponential backoff – `_wait_before_retry()` sleeps for `__RETRY_BASE_DELAY_SECONDS * 2^(attempt - 1)` seconds between attempts, up to `__MAX_RETRY_ATTEMPTS`. `_connect()` retries transient connection failures, using `_handle_connect_failure()` to decide, and fails at once when CUBRID rejects the credentials (`_is_auth_error()`) or the error is not a connection problem (`_is_transient_error()`). `start_query()` retries the start of a query (prepare and execute) on a new connection, and only before any row of that query has been read, so no row is skipped or sent twice. A failure in the middle of a result set is not retried. After the last attempt, a `RuntimeError` is raised.
- Skipped and keyless tables – `_report_skipped_tables()` reports skipped tables, and tables without a primary key, which are synced insert-only, with `op.warning()`, so they appear on the dashboard.
- Database errors during a table sync – `sync_tables()` wraps them in a `RuntimeError` that names the table. The next sync resumes that table from its last checkpoint.


## Tables created
The connector creates one destination table for each synced source table. The table keeps the source table name, and the source schema name is passed to the SDK as the schema. Columns and primary keys follow the source table. The set of tables depends on the source database and the `schemas`, `include_tables` and `exclude_tables` settings.


## Additional considerations
The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
