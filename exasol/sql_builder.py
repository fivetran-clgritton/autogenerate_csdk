# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Building the SQL text: identifier quoting, queries and keyset conditions."""

# For recognising plain number text
import re

# For the constants shared by more than one module
from constants import DECIMAL_TYPES, ROWS_PER_QUERY

__NUMBER_PATTERN = re.compile(r"^[+-]?[0-9]+(\.[0-9]+)?\Z")


def quote_identifier(identifier: str) -> str:
    """
    Quote an identifier for SQL, doubling embedded double quotes.
    Args:
        identifier: a schema, table or column name.
    Returns:
        The quoted identifier.
    """
    return '"' + identifier.replace('"', '""') + '"'


def quote_string(value: str) -> str:
    """
    Quote a string literal for SQL, doubling embedded single quotes.
    Args:
        value: the text to quote.
    Returns:
        The quoted literal.
    """
    return "'" + value.replace("'", "''") + "'"


def _get_table_ref(spec: dict) -> str:
    """
    Build the quoted schema.table reference of a table for use in SQL.
    Args:
        spec: the table spec built by discover.
    Returns:
        The quoted reference.
    """
    return f"{quote_identifier(spec['schema'])}.{quote_identifier(spec['table'])}"


def get_table_key(spec: dict) -> str:
    """
    Build the unquoted 'schema.table' name used for state and log messages.
    Args:
        spec: the table spec built by discover.
    Returns:
        The 'schema.table' name.
    """
    return f"{spec['schema']}.{spec['table']}"


def build_literal(column: dict, value) -> str:
    """
    Build a SQL literal for a keyset value (a raw driver value, as stored in state).
    Args:
        column: the column spec the value belongs to.
        value: the raw value; None, bool, int, float or str.
    Returns:
        The SQL literal text.
    Raises:
        ValueError: if a DECIMAL column holds a saved value that is not a number.
    """
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return f"CAST('{value!r}' AS DOUBLE)"
    text = str(value)
    if column["type"] in DECIMAL_TYPES:
        if not __NUMBER_PATTERN.match(text):
            # The value itself is not shown: primary-key values can be personal data
            raise ValueError(
                f"Invalid numeric keyset value for {column['name']} in the saved state"
            )
        return text
    # Exasol: casting to the column's own catalog type parses the string with the session formats
    # set in __SESSION_SETTINGS (TIMESTAMP WITH LOCAL TIME ZONE in the session time zone, UTC).
    return f"CAST({quote_string(text)} AS {column['sql_type']})"


def _build_keyset_condition(order_columns: list, after: list) -> str:
    """
    Build a condition for the rows strictly after a position in order_columns order. Written as
    an expanded OR of AND terms, because Exasol has no row-value comparison.
    Args:
        order_columns: the column specs the rows are ordered by.
        after: the raw values of those columns at the last row delivered.
    Returns:
        The SQL condition.
    """
    clauses = []
    for index, column in enumerate(order_columns):
        parts = [
            f"{quote_identifier(earlier['name'])} = {build_literal(earlier, value)}"
            for earlier, value in zip(order_columns[:index], after[:index])
        ]
        parts.append(f"{quote_identifier(column['name'])} > {build_literal(column, after[index])}")
        clauses.append("(" + " AND ".join(parts) + ")")
    return "(" + " OR ".join(clauses) + ")"


def build_select_sql(spec: dict, order_columns: list, conditions: list, after) -> str:
    """
    Build one chunked SELECT: the table's columns, ordered, at most ROWS_PER_QUERY rows. For a
    table without a primary key it is one SELECT for all the rows, ordered only by the cursor
    column (if any): keyset continuation needs a unique order, which such a table does not have.
    Args:
        spec: the table spec built by discover.
        order_columns: the column specs to order by.
        conditions: SQL conditions that always apply.
        after: the keyset position to continue after, or None to start at the beginning.
    Returns:
        The SQL text.
    """
    select_list = ", ".join(quote_identifier(column["name"]) for column in spec["columns"])
    where = list(conditions)
    is_keyless = not spec["primary_key"]
    if after is not None and not is_keyless:
        where.append(_build_keyset_condition(order_columns, after))
    sql = f"SELECT {select_list} FROM {_get_table_ref(spec)}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if order_columns:
        sql += " ORDER BY " + ", ".join(
            quote_identifier(column["name"]) for column in order_columns
        )
    if not is_keyless:
        sql += f" LIMIT {ROWS_PER_QUERY}"
    return sql
