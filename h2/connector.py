# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Fivetran Connector SDK connector for H2 Database (2.x, TCP server mode).

Discovers tables, columns and primary keys from INFORMATION_SCHEMA and picks a strategy per table:

- Incremental: the table has a usable cursor column (configurable, default
  `updated_at`). Each sync first records the cursor's current maximum (the high-water mark), then
  reads every row with `cursor >= previous high-water mark` in bounded batches in primary-key
  order. When the table is done, the recorded maximum becomes the lower bound of the next sync.
  Rows whose cursor is NULL are re-read every sync, so they are never lost.
- Full reload: tables with no usable cursor. Deferred truncate, then upsert every
  row in keyset batches on the primary key, so a failed sync deletes nothing.

Tables without a primary key are synced too, insert-only (with a dashboard warning listing them).
Fivetran hashes every value of a row into `_fivetran_id`, so in an incremental sync a changed row
arrives as a new row and a deleted row is not removed, rows that are exact duplicates merge into
one, and the hashing is slow on large tables. A table without a cursor column is reloaded in full.
Their rows are paged in `_ROWID_` order, H2's unique row id; it is used only for ordering and is
not delivered.

H2: why primary-key order instead of (cursor, primary key) order. H2 sorts large results by
spilling them to disk, and that is very slow: a query over a 10M-row test table ordered by an
unindexed `updated_at` ran for more than 25 minutes without returning a row, and a `LIMIT` batch in
that order pays for the same sort every time. In primary-key order H2 walks the primary-key index
and stops after each batch, so nothing is sorted. The high-water mark is taken before the read
starts, so rows that change during the read get a cursor value at or above it and are picked up by
the next sync. An interrupted read resumes after the last primary key delivered; the cursor lower
bound and the high-water mark are kept in the state next to it.

Connecting and starting a query are retried with exponential backoff when H2 reports a broken
connection (error 90067, which covers refused, timed-out and reset connections). A query is retried
only before its first row is delivered (on a new connection), so no row is skipped or sent twice; a
failure in the middle of a result set fails the sync, and the next sync resumes from the last
checkpoint. A wrong database name or password fails at once.

Database-specific parts are marked "H2:".

Code layout, one module per concern:
- `connector.py`: the entry points (`schema`, `update`, `validate_configuration`) and the setup
  form.
- `settings.py`: reading the configuration settings.
- `connection.py`: the H2 Database session class, connecting and retries.
- `sql_builder.py`: building the SQL text, identifier quoting and keyset conditions.
- `discovery.py`: finding the tables, columns, primary keys and cursor columns, and choosing a
  strategy per table.
- `type_conversion.py`: mapping H2 Database column types to Fivetran types and converting values.
- `sync.py`: reading tables in keyset batches and the incremental and full-reload strategies.
- `constants.py`: constants shared by more than one module.
"""

# For reading configuration.json when this file is run directly
import json

# For checking the host and database values that go into the JDBC URL
import re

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
from connection import H2Session

# For discovering tables and choosing a sync strategy for each
from discovery import discover

# For reading and validating the configuration settings
from settings import get_port, validate_cursor_overrides, validate_required_values

# For reading rows and running the sync strategies
from sync import sync_tables

# For mapping column types and converting values
from type_conversion import build_table_definition

# H2: a host name or IP address, and a database name or path. Both go into the JDBC URL, where a
# ';' would let a configuration value add connection settings (H2 accepts settings such as INIT
# there).
__HOST_PATTERN = re.compile(r"^[A-Za-z0-9.\-:\[\]]+\Z")
__DATABASE_PATTERN = re.compile(r"^[A-Za-z0-9_.\-/~]+\Z")


def validate_configuration(configuration: dict):
    """
    Validate the configuration dictionary before any connection is made.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Raises:
        ValueError: if a required value is missing or still a placeholder, if host or database
            contains characters that do not belong in a JDBC URL, or if port or cursor_overrides
            is malformed.
    """
    validate_required_values(configuration)
    if not __HOST_PATTERN.match(configuration["host"]):
        raise ValueError("host must be a host name or IP address")
    if not __DATABASE_PATTERN.match(configuration["database"]):
        raise ValueError("database must be a database name or path (letters, digits, _ . - / ~)")
    port = get_port(configuration)
    if not (port.isascii() and port.isdigit() and 1 <= int(port) <= 65535):
        raise ValueError("port must be a number from 1 to 65535")
    validate_cursor_overrides(configuration)


def schema(configuration: dict):
    """
    Define the schema function which lets you configure the schema your connector delivers: one
    table per discovered source table, with its primary key and a declared type for the columns
    that need one.
    Every column except integers is declared, which goes beyond a minimal schema on purpose. Left
    undeclared, the SDK infers a Python float as a 32-bit FLOAT (3.141592653589793 arrived as
    3.1415927) and guesses the type of a string from its text ('t' became BOOLEAN, '123' a number,
    '2024-01-01' a DATE), which changes the source types.
    See the technical reference documentation for more details on the schema function:
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#schema
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        A list of table definition dicts.
    """
    validate_configuration(configuration)
    session = H2Session(configuration)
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
    log.warning("Example: Databases : H2 Database")

    validate_configuration(configuration)
    # Per-table progress is kept under state["tables"], keyed by 'schema.table'
    state.setdefault("tables", {})
    session = H2Session(configuration)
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
    Setup test: check the configuration values without connecting to H2.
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
            description="Host name or IP address of the H2 TCP server.",
        )
    )
    form.add_field(
        form_field.TextField(
            "port",
            label="Port",
            description="Port of the H2 TCP server. Leave empty to use `9092`.",
        )
    )
    form.add_field(
        form_field.TextField(
            "database",
            label="Database",
            required=True,
            description="Database name or path, for example `~/test` or `mydb`.",
        )
    )
    form.add_field(
        form_field.TextField(
            "username",
            label="Username",
            description="Database user. Leave empty to use `sa`.",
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
            "jar_path",
            label="H2 JDBC jar path",
            description=(
                "Path to the H2 JDBC jar. Leave empty to use the `H2_JAR` "
                "environment variable, then `drivers/h2.jar` next to `connector.py`, then "
                "`/opt/h2/h2.jar`, where `drivers/installation.sh` installs it."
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
