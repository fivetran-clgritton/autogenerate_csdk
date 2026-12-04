# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Fivetran Connector SDK connector for CUBRID (11.x; owner-qualified table names from 11.2).

Discovers tables, columns and primary keys from the CUBRID catalog (db_class, db_attribute,
db_index, db_index_key) and picks a strategy per table:

- Incremental: the table has a usable cursor column (configurable, default
  `updated_at`).
  - The first sync reads the whole table in primary-key order and then stores the cursor's maximum,
    captured before the read started, as the cursor value. CUBRID's default sort buffer is 2 MB,
    and ordering a 10M-row table by an unindexed cursor column produced no first row after 25
    minutes, while the primary-key index returns rows in key order without a sort.
  - Later syncs read `cursor >= last value` ordered by (cursor, primary key): one query whose sort
    covers only the rows changed since the last sync. Rows whose cursor is NULL are re-read every
    sync, so they are never lost.
- Full reload: tables with no usable cursor. Deferred truncate, then upsert every
  row in primary-key order, so a failed sync deletes nothing.

Rows are streamed through the JDBC driver's fetch size (the server holds the result; the client
holds one fetch). Reads in primary-key order are also split into queries of at most
__ROWS_PER_QUERY rows, which the primary-key index serves cheaply, so no single query materializes
the whole table on the server. Each query continues after the last primary key delivered.

Connecting and starting a query are retried with exponential backoff on transient connection
errors. A query is retried only before its first row is delivered (on a new connection), so no row
is skipped or sent twice; a failure in the middle of a result set fails the sync, and the next sync
resumes from the last checkpoint. Bad credentials fail at once.

Tables without a primary key are synced too, insert-only (with a dashboard warning listing them).
Fivetran hashes every value of a row into `_fivetran_id`, so in an incremental sync a changed row
arrives as a new row and a deleted row is not removed, rows that are exact duplicates merge into
one, and the hashing is slow on large tables. A table without a cursor column is reloaded in full.
Without a unique order to continue after, such a table is read with one query (ordered by the
cursor column, if any) instead of in chunks.

The connector talks to the CUBRID JDBC driver through JPype rather than jaydebeapi: jaydebeapi's
converters corrupt values (timestamps with milliseconds below 100 are shifted, NUMERIC values with
a scale become floats). It needs a Java runtime and the CUBRID JDBC jar.

Database-specific parts are marked "CUBRID:".

Code layout, one module per concern:
- `connector.py`: the entry points (`schema`, `update`, `validate_configuration`) and the setup
  form.
- `settings.py`: reading the configuration settings.
- `connection.py`: the CUBRID session class, connecting and retries.
- `sql_builder.py`: building the SQL text, identifier quoting and keyset conditions.
- `discovery.py`: finding the tables, columns, primary keys and cursor columns, and choosing a
  strategy per table.
- `type_conversion.py`: mapping CUBRID column types to Fivetran types and converting values.
- `sync.py`: reading tables in keyset batches and the incremental and full-reload strategies.
- `constants.py`: constants shared by more than one module.
"""

# For reading configuration.json when this file is run directly
import json

# Import required classes from fivetran_connector_sdk.
# For supporting Connector operations like Update() and Schema()
from fivetran_connector_sdk import Connector

# For declaring the setup form, its fields and its setup test
from fivetran_connector_sdk import ConfigurationForm, Test, form_field

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For opening sessions and running queries
from connection import CubridSession

# For discovering tables and choosing a sync strategy for each
from discovery import discover

# For reading and validating the configuration settings
from settings import get_port, validate_cursor_overrides

# For reading rows and running the sync strategies
from sync import sync_tables

# For mapping column types and converting values
from type_conversion import build_table_definition


def validate_configuration(configuration: dict):
    """
    Validate the configuration dictionary before any connection is made.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Raises:
        ValueError: if a required value is missing or still a placeholder, or if port or
            cursor_overrides is malformed.
    """
    for key in ("host", "database", "username"):
        value = configuration.get(key)
        if not value or str(value).startswith("<"):
            raise ValueError(f"Missing required configuration value: {key}")
    port = get_port(configuration)
    if not (port.isascii() and port.isdigit() and 1 <= int(port) <= 65535):
        raise ValueError("port must be a number from 1 to 65535")
    validate_cursor_overrides(configuration)


def schema(configuration: dict):
    """
    Define the schema the connector delivers: one table per discovered source table, with its
    primary key and a declared type for the columns whose type the SDK cannot infer.
    Types are declared only where the SDK cannot infer a faithful one from the delivered values,
    such as DECIMAL precision and scale, floating-point width, time zones, binary values and
    collections. Every other column is left to the SDK.
    See the technical reference documentation for more details on the schema function:
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#schema
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        A list of table definition dicts.
    """
    validate_configuration(configuration)
    session = CubridSession(configuration)
    try:
        specs = discover(session, configuration, is_verbose=False)
    finally:
        session.close()
    return [build_table_definition(spec) for spec in specs]


def update(configuration: dict, state: dict):
    """
    Define the update function, which lets you configure how your connector fetches data.
    See the technical reference documentation for more details on the update function:
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#update
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
        state: a dictionary that holds the state of the connector from the previous sync.
    """
    # Log a marker so the sync log shows which connector ran, in the repository's required format
    log.warning("Example: Databases : CUBRID")

    validate_configuration(configuration)
    state.setdefault("tables", {})
    session = CubridSession(configuration)
    try:
        specs = discover(session, configuration)
        if not specs:
            op.warning("No tables matched the schemas / include_tables / exclude_tables settings")
            return
        sync_tables(session, specs, state)
    finally:
        session.close()


def _check_configuration(configuration: dict):
    """
    Setup test: check the configuration values without connecting to CUBRID.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        A Test success, or a Test failure with the reason the values are rejected.
    """
    try:
        validate_configuration(configuration)
    except ValueError as error:
        return Test().failure(str(error))
    return Test().success()


def configuration_form() -> ConfigurationForm:
    """
    Declare the setup form Fivetran shows for this connector: one field for each key of
    configuration.json, and a setup test that checks the values.
    Returns:
        A ConfigurationForm with the fields and the setup test.
    """
    form = ConfigurationForm()
    form.add_field(
        form_field.TextField(
            "host",
            label="Host",
            required=True,
            description="Host name or IP address of the CUBRID broker.",
        )
    )
    form.add_field(
        form_field.TextField(
            "port",
            label="Port",
            description="Broker port. Leave empty to use `33000`.",
        )
    )
    form.add_field(
        form_field.TextField(
            "database",
            label="Database",
            required=True,
            description="Name of the CUBRID database.",
        )
    )
    form.add_field(
        form_field.TextField(
            "username",
            label="Username",
            required=True,
            description="Database user.",
        )
    )
    form.add_field(
        form_field.TextField(
            "password",
            label="Password",
            field_type=form_field.TextField.password,
            description="Password of the database user. Leave empty if the user has none.",
        )
    )
    form.add_field(
        form_field.TextField(
            "jdbc_jar",
            label="CUBRID JDBC jar path",
            description=(
                "Path to the CUBRID JDBC jar. Leave empty to use the "
                "`CUBRID_JDBC_JAR` environment variable, then "
                "`drivers/cubrid_jdbc.jar` next to `connector.py`, then "
                "`/opt/cubrid/cubrid_jdbc.jar`, where `drivers/installation.sh` installs it."
            ),
        )
    )
    form.add_field(
        form_field.TextField(
            "schemas",
            label="Schemas",
            description=(
                "Comma-separated list of schemas to sync. Leave empty to sync every "
                "non-system schema."
            ),
        )
    )
    form.add_field(
        form_field.TextField(
            "include_tables",
            label="Tables to include",
            description=(
                "Comma-separated list of tables to sync, as `schema.table` or a bare "
                "table name. Leave empty to sync all tables."
            ),
        )
    )
    form.add_field(
        form_field.TextField(
            "exclude_tables",
            label="Tables to exclude",
            description=(
                "Comma-separated list of tables to skip, as `schema.table` or a bare "
                "table name."
            ),
        )
    )
    form.add_field(
        form_field.TextField(
            "cursor_columns",
            label="Cursor column candidates",
            description=(
                "Comma-separated candidate cursor column names, in order of "
                "preference. Leave empty to use `updated_at`."
            ),
        )
    )
    form.add_field(
        form_field.TextField(
            "cursor_overrides",
            label="Cursor overrides and forced full reloads",
            description=(
                "Comma-separated `schema.table=column` entries that choose the "
                "cursor column for one table. Use `schema.table=` with no column to "
                "force a full reload of that table."
            ),
        )
    )
    form.add_test(label="Check the configuration values", func=_check_configuration)
    return form


# Create the connector object using the schema and update functions
connector = Connector(update=update, schema=schema, configuration_form=configuration_form)

# Check if the script is being run as the main module.
# This is Python's standard entry method allowing your script to be run directly from the command
# line or IDE 'run' button.
# This is useful for debugging while you write your code. Note this method is not called by
# Fivetran when executing your connector in production.
# IMPORTANT: The recommended way to test your connector is the Fivetran debug command:
#   fivetran debug
if __name__ == "__main__":
    # Open the configuration.json file and load its contents
    with open("configuration.json", "r") as f:
        configuration = json.load(f)

    # Test the connector locally
    connector.debug(configuration=configuration)
