# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Mapping column types to Fivetran types and converting the values read."""

# For parsing JSON column values
import json

# For converting H2 timestamps and dates into the types the SDK accepts
from datetime import date, datetime, timezone

# For the constants shared by more than one module
from constants import (
    BINARY_TYPES,
    DATE_TYPES,
    DECIMAL_TYPES,
    INTEGER_TYPES,
    TIMESTAMP_TYPES,
    TIMESTAMP_TZ_TYPES,
)

__FLOAT_TYPES = {"real", "double precision"}
__BOOLEAN_TYPES = {"boolean"}
__JSON_TYPES = {"json"}
# The SDK's DECIMAL limit; wider values are delivered as strings
__MAX_DECIMAL_PRECISION = 38
# BIGINT is declared LONG: left to inference, a column holding values near +-2^63 was typed FLOAT
# and lost digits (9007199254740993 arrived as 9007199254740992.0)
__LONG_TYPES = {"bigint"}
# The SDK type declared in schema() for each H2 type that needs one. Integers other than BIGINT
# are left out (the SDK infers them) and DECIMAL is handled by _get_decimal_declared_type.
# Everything else (character types, DECFLOAT, TIME, TIME WITH TIME ZONE, INTERVAL, UUID, ENUM,
# ARRAY, ROW, GEOMETRY) is declared STRING and delivered as the string H2 returns for it, e.g.
# '[1, 2, 3]' for an ARRAY.
__DECLARED_TYPES = {
    "double precision": "DOUBLE",
    "real": "FLOAT",
    **dict.fromkeys(TIMESTAMP_TYPES, "NAIVE_DATETIME"),
    **dict.fromkeys(TIMESTAMP_TZ_TYPES, "UTC_DATETIME"),
    **dict.fromkeys(DATE_TYPES, "NAIVE_DATE"),
    **dict.fromkeys(__BOOLEAN_TYPES, "BOOLEAN"),
    **dict.fromkeys(BINARY_TYPES, "BINARY"),
    **dict.fromkeys(__JSON_TYPES, "JSON"),
}


def _get_decimal_declared_type(column: dict):
    """
    Choose the type to declare for a NUMERIC or DECIMAL column.
    Args:
        column: the column spec.
    Returns:
        A DECIMAL dict with the column's precision and scale, or 'STRING' when the precision is
        missing or wider than the SDK's DECIMAL allows (the exact text is delivered).
    """
    precision = column["precision"]
    if precision and precision <= __MAX_DECIMAL_PRECISION:
        return {"type": "DECIMAL", "precision": precision, "scale": column["scale"] or 0}
    return "STRING"


def _get_declared_type(column: dict):
    """
    Choose the type to declare in schema(), or None to let the SDK infer it from the delivered
    value.
    Only integers other than BIGINT are left to inference. The others are declared because
    inference gets them wrong: the SDK types an undeclared Python float as a 32-bit FLOAT (a DOUBLE
    PRECISION value 3.141592653589793 arrived as 3.1415927), and it infers the type of an
    undeclared string from its text, so a VARCHAR holding 't', '123' or '2024-01-01' would become a
    BOOLEAN, number or date column, and a NUMERIC(50,10) delivered as a string became a DOUBLE.
    Args:
        column: the column spec.
    Returns:
        An SDK type name, a DECIMAL dict, or None for an integer column other than BIGINT.
    """
    data_type = column["type"]
    if data_type in __LONG_TYPES:
        return "LONG"
    if data_type in INTEGER_TYPES:
        return None
    if data_type in DECIMAL_TYPES:
        return _get_decimal_declared_type(column)
    return __DECLARED_TYPES.get(data_type, "STRING")


def build_table_definition(spec: dict) -> dict:
    """
    Build the schema() entry of one table: schema name, table name, primary key (when it has one)
    and column types.
    Args:
        spec: the table spec built by discover.
    Returns:
        A table definition dict for the SDK.
    """
    definition = {"schema": spec["schema"], "table": spec["table"]}
    if spec["primary_key"]:
        # A table without a key declares none: Fivetran then hashes the row into _fivetran_id.
        definition["primary_key"] = spec["primary_key"]
    declared = {}
    for column in spec["columns"]:
        declared_type = _get_declared_type(column)
        if declared_type:
            declared[column["name"]] = declared_type
    if declared:
        definition["columns"] = declared
    return definition


# Timestamps and dates are passed to the SDK as datetime/date objects, not ISO strings: the SDK
# re-parses strings with strptime, which took about 13% of sync time in a profile of a similar
# SQL connector. H2: values are read with getString, not getTimestamp, which would shift them
# through the JVM's default time zone (and change times that fall in a daylight-saving gap). H2's
# text ('2024-01-01 12:00:00.5', '2024-06-01 12:00:00+02', nanosecond fractions) is parsed by
# datetime.fromisoformat from Python 3.11 on (the SDK runtime supports 3.11 and later); fractions
# beyond microseconds are truncated.
def _to_datetime(value: str):
    """
    Convert H2's text for a TIMESTAMP to a naive datetime.
    Args:
        value: the text H2 returned.
    Returns:
        A datetime, or the text unchanged when it is outside Python's range (year above 9999 or
        before year 1); the SDK reports such a value.
    """
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return value


def _to_utc_datetime(value: str):
    """
    Convert H2's text for a TIMESTAMP WITH TIME ZONE to a datetime in UTC.
    Args:
        value: the text H2 returned, with its UTC offset.
    Returns:
        A datetime in UTC, or the text unchanged when it is outside Python's range.
    """
    try:
        return datetime.fromisoformat(value).astimezone(timezone.utc)
    except ValueError:
        return value


def _to_date(value: str):
    """
    Convert H2's text for a DATE to a date.
    Args:
        value: the text H2 returned.
    Returns:
        A date, or the text unchanged when it is outside Python's range.
    """
    try:
        return date.fromisoformat(value)
    except ValueError:
        return value


def _to_boolean(value: str) -> bool:
    """
    Convert H2's text for a BOOLEAN to a bool.
    Args:
        value: the text H2 returned, 'TRUE' or 'FALSE'.
    Returns:
        True only for 'TRUE'.
    """
    return value == "TRUE"


def get_converter(column: dict):
    """
    Choose the function that turns H2's text for a value of this column into what the SDK accepts.
    H2: DECIMAL values stay strings, because H2 returns them in plain notation
    (BigDecimal.toPlainString).
    Args:
        column: the column spec.
    Returns:
        A converter function, or None to keep the string.
    """
    data_type = column["type"]
    if data_type in TIMESTAMP_TYPES:
        return _to_datetime
    if data_type in TIMESTAMP_TZ_TYPES:
        return _to_utc_datetime
    if data_type in DATE_TYPES:
        return _to_date
    if data_type in INTEGER_TYPES:
        return int
    if data_type in __FLOAT_TYPES:
        return float  # also parses H2's 'Infinity', '-Infinity' and 'NaN'
    if data_type in __BOOLEAN_TYPES:
        return _to_boolean
    if data_type in __JSON_TYPES:
        return json.loads
    return None


def convert_row(names: list, converters: list, row: list) -> dict:
    """
    Turn one fetched row into a record for op.upsert().
    Args:
        names: the column names, in select order.
        converters: the converter of each column (None for none), in select order.
        row: the values read from H2, in select order.
    Returns:
        A dict from column name to converted value; NULLs are passed through.
    """
    record = {}
    for name, convert, value in zip(names, converters, row):
        record[name] = convert(value) if convert and value is not None else value
    return record
