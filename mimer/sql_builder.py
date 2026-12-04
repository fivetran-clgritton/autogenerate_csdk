# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Building the SQL text: identifier quoting, queries and keyset conditions."""

# For reading the text inside a quoted value
import re

# For the constants shared by more than one module
from constants import BINARY_TYPES, DATE_TYPES, TIMESTAMP_TYPES, TIME_TYPES

__UUID_TYPES = {"builtin.uuid"}
# datetime and time hold microseconds; Mimer allows up to 9 fractional digits
__PYTHON_DATETIME_PRECISION_DIGITS = 6
# Fractional digits assumed for a TIMESTAMP or TIME column whose catalog precision is missing
__DEFAULT_TIMESTAMP_PRECISION_DIGITS = 6
__DEFAULT_TIME_PRECISION_DIGITS = 0


def quote_identifier(identifier: str) -> str:
    """
    Quote an identifier for SQL, doubling embedded double quotes.
    Args:
        identifier: a schema, table or column name.
    Returns:
        The quoted identifier.
    """
    return '"' + identifier.replace('"', '""') + '"'


def get_table_ref(spec: dict) -> str:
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


def is_exact_text_needed(column: dict) -> bool:
    """
    Tell whether a keyset column has values that Python cannot hold exactly.
    Mimer: TIMESTAMP(7..9) and TIME(7..9) keep nanoseconds, but mimerpy returns datetime/time with
    microseconds, so a position built from the delivered value could skip rows on resume. Those
    keyset values are read as text instead.
    Args:
        column: the column spec.
    Returns:
        True for a timestamp or time column with more than six fractional digits.
    """
    is_time_type = column["type"] in TIMESTAMP_TYPES | TIME_TYPES
    digits = column.get("datetime_precision") or 0
    has_extra_digits = digits > __PYTHON_DATETIME_PRECISION_DIGITS
    return is_time_type and has_extra_digits


def parse_exact_text(value: str) -> str:
    """
    Take the literal out of a timestamp or time read as text.
    Mimer: CAST(timestamp AS VARCHAR) gives the literal form, e.g.
    TIMESTAMP'2024-01-01 00:00:00.123456100'.
    Args:
        value: the text Mimer returned.
    Returns:
        The text between the quotes, or the value itself when it has no quotes.
    """
    match = re.search(r"'(.*)'", value or "")
    return match.group(1) if match else value


def build_param_expression(column: dict) -> str:
    """
    Build the SQL for one keyset parameter marker, cast to the column's type.
    Args:
        column: the column spec the value belongs to.
    Returns:
        The SQL text, for example `CAST(? AS DATE)`.
    """
    data_type = column["type"]
    precision = column.get("datetime_precision")
    if data_type in TIMESTAMP_TYPES:
        return f"CAST(? AS TIMESTAMP({int(precision or __DEFAULT_TIMESTAMP_PRECISION_DIGITS)}))"
    if data_type in DATE_TYPES:
        return "CAST(? AS DATE)"
    if data_type in TIME_TYPES:
        return f"CAST(? AS TIME({int(precision or __DEFAULT_TIME_PRECISION_DIGITS)}))"
    if data_type in __UUID_TYPES:
        return "BUILTIN.UUID_FROM_TEXT(?)"
    return "?"


def _get_bind_value(column: dict, value):
    """
    Turn a keyset value from state back into the value to bind.
    Args:
        column: the column spec the value belongs to.
        value: the value as saved in state.
    Returns:
        Bytes for a binary column saved as hex text, otherwise the value itself.
    """
    if column["type"] in BINARY_TYPES and isinstance(value, str):
        return bytes.fromhex(value)
    return value


def build_keyset_condition(order_columns: list, after: list, params: list) -> str:
    """
    Build a condition for the rows strictly after a position in order_columns order, as an
    expanded OR of AND terms. Mimer supports row-value comparison too; the expanded form is kept
    from the template.
    Args:
        order_columns: the column specs the rows are ordered by.
        after: the saved values of those columns at the last row delivered.
        params: the list of bind values; the values this condition needs are appended in place.
    Returns:
        The SQL condition.
    """
    clauses = []
    for index, column in enumerate(order_columns):
        parts = []
        for earlier, value in zip(order_columns[:index], after[:index]):
            parts.append(
                f"{quote_identifier(earlier['name'])} = {build_param_expression(earlier)}"
            )
            params.append(_get_bind_value(earlier, value))
        parts.append(f"{quote_identifier(column['name'])} > {build_param_expression(column)}")
        params.append(_get_bind_value(column, after[index]))
        clauses.append("(" + " AND ".join(parts) + ")")
    return "(" + " OR ".join(clauses) + ")"
