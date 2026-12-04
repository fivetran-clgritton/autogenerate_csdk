# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Mapping column types to Fivetran types and converting the values read."""

# For converting Mimer timestamps, dates and times into the types the SDK accepts
from datetime import date, datetime, time as dt_time, timezone

# For delivering DECIMAL values without losing digits
from decimal import Decimal

# For turning UUID values into text
from uuid import UUID

# For the constants shared by more than one module
from constants import BINARY_TYPES, DATE_TYPES, TIMESTAMP_TYPES, TIME_TYPES

__DECIMAL_TYPES = {"decimal", "numeric"}
# Mimer: FLOAT(p) is a decimal floating-point type that mimerpy returns as Decimal
__DECIMAL_FLOAT_TYPES = {"float"}
__DOUBLE_TYPES = {"double precision"}
__BOOLEAN_TYPES = {"boolean"}
# Left to the SDK, which infers them from the values: integers, and REAL (a Python float, which
# the SDK types as the 32-bit FLOAT that REAL is)
__INFERRED_TYPES = {"smallint", "integer", "bigint", "real"}
# The SDK's DECIMAL limit; wider values (Mimer allows 45) are delivered as strings
__MAX_DECIMAL_PRECISION = 38
# FLOAT(p) up to this precision fits a double exactly; wider is delivered as a string
__MAX_FLOAT_DIGITS = 15


def _get_decimal_declared_type(column: dict):
    """
    Choose the declared type of an exact DECIMAL or NUMERIC column.
    Args:
        column: the column spec.
    Returns:
        A DECIMAL dict when the precision fits the SDK, otherwise "STRING".
    """
    precision = column["precision"]
    if precision and precision <= __MAX_DECIMAL_PRECISION:
        return {
            "type": "DECIMAL",
            "precision": int(precision),
            "scale": int(column["scale"] or 0),
        }
    # Delivered as a string. Declared, because the SDK infers numeric-looking strings as DOUBLE
    # (DECIMAL(45,5) arrived as 1.2345678901234568e+39 when left to inference).
    return "STRING"


def _is_exact_float(column: dict) -> bool:
    """
    Tell whether a FLOAT(p) column fits a Python double exactly.
    Args:
        column: the column spec.
    Returns:
        True when the precision is known and at most __MAX_FLOAT_DIGITS.
    """
    precision = column.get("precision") or 0
    return 0 < precision <= __MAX_FLOAT_DIGITS


def _get_declared_type(column: dict):
    """
    Choose the type to declare in schema(). Every column is declared except the types the SDK
    infers correctly (see __INFERRED_TYPES).
    Args:
        column: the column spec.
    Returns:
        An SDK type name or DECIMAL dict, or None for the types the SDK infers correctly.
    """
    data_type = column["type"]
    if data_type in __DECIMAL_TYPES:
        return _get_decimal_declared_type(column)
    if data_type in __DECIMAL_FLOAT_TYPES:
        return "DOUBLE" if _is_exact_float(column) else "STRING"
    if data_type in __DOUBLE_TYPES:
        # Declared, because the SDK infers a Python float as FLOAT (32-bit): 1.5e300 arrived as inf
        return "DOUBLE"
    if data_type in TIMESTAMP_TYPES:
        # Mimer: TIMESTAMP has no time zone (there is no WITH TIME ZONE type)
        return "NAIVE_DATETIME"
    if data_type in DATE_TYPES:
        return "NAIVE_DATE"
    if data_type in __BOOLEAN_TYPES:
        return "BOOLEAN"
    if data_type in BINARY_TYPES:
        return "BINARY"
    # Every other type (CHARACTER, CHARACTER VARYING, the LOB and NATIONAL types, TIME, INTERVAL,
    # user-defined types) is delivered as text. Declared, because the SDK types an undeclared
    # string from its content: 'true' became BOOLEAN, '-0045' NUMBER and '1.50' FLOAT.
    return None if data_type in __INFERRED_TYPES else "STRING"


def build_table_definition(spec: dict) -> dict:
    """
    Build the schema() entry of one table: schema name, table name, primary key and the column
    types that need declaring.
    Args:
        spec: the table spec built by discover.
    Returns:
        A table definition dict for the SDK.
    """
    definition = {"schema": spec["schema"], "table": spec["table"]}
    if spec["primary_key"]:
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
# re-parses strings with strptime, which took about 13% of sync time in a profile of 200k rows.
def _to_datetime(value):
    """
    Convert a TIMESTAMP value to a naive datetime in UTC (Mimer has no time zone type, so a
    timestamp with a time zone only appears if the driver supplies one).
    Args:
        value: a datetime from mimerpy, or anything else, which is converted from its text.
    Returns:
        A naive datetime, or an ISO-like string for a value that is not a datetime.
    """
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
    return str(value).replace(" ", "T", 1)


def _to_date(value):
    """
    Pass a DATE value through.
    Args:
        value: a date from mimerpy.
    Returns:
        The date, or its text if it is not a date.
    """
    return value if isinstance(value, date) else str(value)


def _to_time_text(value) -> str:
    """
    Convert a TIME value to ISO text.
    Args:
        value: a time from mimerpy.
    Returns:
        The ISO text.
    """
    return value.isoformat() if isinstance(value, dt_time) else str(value)


def _to_decimal_text(value) -> str:
    """
    Convert a DECIMAL value to plain text without an exponent, so no digit is lost.
    Args:
        value: a Decimal from mimerpy.
    Returns:
        The number as text.
    """
    return format(value, "f") if isinstance(value, Decimal) else str(value)


def _to_bytes(value):
    """
    Convert a binary value to bytes.
    Args:
        value: bytes, bytearray or memoryview from mimerpy.
    Returns:
        The value as bytes where it was a buffer, otherwise unchanged.
    """
    return bytes(value) if isinstance(value, (memoryview, bytearray)) else value


def _to_sdk_value(value):
    """
    Convert a value of a type the SDK does not take (UUIDs, GIS and other user-defined types) to
    a string.
    Args:
        value: the value from mimerpy.
    Returns:
        The value itself if the SDK takes its type, otherwise its text.
    """
    if isinstance(value, (str, int, float, bool, bytes)):
        return value
    return str(value)


def _get_other_converter(data_type: str):
    """
    Choose the converter for the types that need no precision to decide.
    Args:
        data_type: the lower-cased column type.
    Returns:
        A converter function, or None to pass the value through.
    """
    if data_type in __BOOLEAN_TYPES:
        return bool  # Mimer: mimerpy returns BOOLEAN as 0/1
    if data_type in BINARY_TYPES:
        return _to_bytes
    if "." in data_type:
        return _to_sdk_value  # user-defined types, e.g. builtin.uuid
    return None


def get_converter(column: dict):
    """
    Choose the function that turns a driver value of this column into one the SDK accepts.
    Args:
        column: the column spec.
    Returns:
        A converter function, or None to pass the value through.
    """
    data_type = column["type"]
    if data_type in TIMESTAMP_TYPES:
        return _to_datetime
    if data_type in DATE_TYPES:
        return _to_date
    if data_type in TIME_TYPES:
        return _to_time_text
    if data_type in __DECIMAL_TYPES:
        return _to_decimal_text
    if data_type in __DECIMAL_FLOAT_TYPES:
        return float if _is_exact_float(column) else _to_decimal_text
    return _get_other_converter(data_type)


def to_key_value(value):
    """
    Convert a keyset value to a JSON-serialisable form, stored in state and bound back into the
    next query.
    Args:
        value: the value from mimerpy.
    Returns:
        Text for dates, times, decimals, UUIDs and binary values; the value itself otherwise.
    """
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(value, (date, dt_time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    return value
