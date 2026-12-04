# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Mapping column types to Fivetran types and converting the values read."""

# For converting IRIS timestamps, dates and times into the types the SDK accepts
from datetime import date, datetime, time as dt_time, timezone

# For converting exact numeric values without losing precision
from decimal import Decimal

# For the constants shared by more than one module
from constants import DATE_TYPES, DECIMAL_TYPES, TIMESTAMP_TYPES, TIME_TYPES

__BOOLEAN_TYPES = {"bit"}
__BINARY_TYPES = {"binary", "varbinary", "longvarbinary"}
# IRIS reports REAL, FLOAT and DOUBLE PRECISION as DOUBLE or its own names; all are 64-bit
__DOUBLE_TYPES = {"double", "double precision", "float", "real"}
# Left to the SDK, which infers them from the values
__INTEGER_TYPES = {"integer", "smallint", "tinyint"}
# BIGINT is declared LONG: left to inference, a column holding values near +-2^63 was typed FLOAT
# and lost digits (9007199254740993 arrived as 9007199254740992.0)
__LONG_TYPES = {"bigint"}
# The SDK's DECIMAL limit; wider values are delivered as strings
__MAX_DECIMAL_PRECISION = 38


def _get_declared_type(column: dict):
    """
    Choose the type to declare in schema(). Every column is declared except integers other than
    BIGINT, whose type the SDK infers from the values.
    Args:
        column: the column spec.
    Returns:
        An SDK type name or DECIMAL dict, or None to let the SDK infer the type.
    """
    data_type = column["type"]
    if data_type in DECIMAL_TYPES:
        precision = column["precision"]
        if precision and precision <= __MAX_DECIMAL_PRECISION:
            return {
                "type": "DECIMAL",
                "precision": int(precision),
                "scale": int(column["scale"] or 0),
            }
        return "STRING"  # no usable precision: delivered as a string
    if data_type in TIMESTAMP_TYPES:
        return "NAIVE_DATETIME"  # IRIS: TIMESTAMP has no time zone
    if data_type in DATE_TYPES:
        return "NAIVE_DATE"
    if data_type in __BOOLEAN_TYPES:
        return "BOOLEAN"
    if data_type in __BINARY_TYPES:
        return "BINARY"
    if data_type in __LONG_TYPES:
        return "LONG"
    if data_type in __DOUBLE_TYPES:
        # Declared, because the SDK types a Python float as the 32-bit FLOAT: 3.14159265358979
        # arrived as 3.1415927410125732
        return "DOUBLE"
    # Every other type (VARCHAR, LONGVARCHAR, GUID, TIME) is delivered as text. Declared, because
    # the SDK types an undeclared string from its content: 'true' became BOOLEAN, '-0045' NUMBER
    # and '1.50' FLOAT.
    return None if data_type in __INTEGER_TYPES else "STRING"


def build_table_definition(spec: dict) -> dict:
    """
    Build the schema() entry of one table: schema name, table name, primary key and column types.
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
    Convert a TIMESTAMP value to a naive UTC datetime.
    Args:
        value: a datetime from the driver, or text.
    Returns:
        A naive datetime (an aware one is converted to UTC first), or the text in ISO form.
    """
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
    return str(value).replace(" ", "T", 1)


def _to_date(value):
    """
    Convert a DATE value.
    Args:
        value: a date from the driver, or text.
    Returns:
        The date, or the text unchanged.
    """
    return value if isinstance(value, date) else str(value)


def _to_time(value):
    """
    Convert a TIME value to ISO text.
    Args:
        value: a time from the driver, or text.
    Returns:
        The ISO text.
    """
    return value.isoformat() if isinstance(value, dt_time) else str(value)


def _to_decimal_text(value):
    """
    Convert a DECIMAL value to plain text, without an exponent.
    Args:
        value: a Decimal from the driver, or text.
    Returns:
        The text.
    """
    return format(value, "f") if isinstance(value, Decimal) else str(value)


def _to_bytes(value):
    """
    Convert a binary value to bytes.
    Args:
        value: a memoryview, bytearray or bytes from the driver.
    Returns:
        Bytes for a memoryview or bytearray; other values unchanged.
    """
    return bytes(value) if isinstance(value, (memoryview, bytearray)) else value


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
        return _to_time
    if data_type in DECIMAL_TYPES:
        return _to_decimal_text
    if data_type in __BOOLEAN_TYPES:
        return bool
    if data_type in __BINARY_TYPES:
        return _to_bytes
    return None


def to_key_value(value):
    """
    Convert a keyset value to a JSON-serialisable form. It is stored in state and bound back into
    the next query.
    Args:
        value: the value of an order column in the last row delivered.
    Returns:
        Text for datetimes, dates, times and decimals; other values unchanged.
    """
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(value, (date, dt_time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    return value


def convert_row(names: list, converters: list, row) -> dict:
    """
    Turn one fetched row into a record for op.upsert().
    Args:
        names: the column names, in select order.
        converters: the converter of each column (None for none), in select order.
        row: the raw values, in select order.
    Returns:
        A dict from column name to converted value; NULLs are passed through.
    """
    record = {}
    for name, convert, value in zip(names, converters, row):
        record[name] = convert(value) if convert and value is not None else value
    return record
