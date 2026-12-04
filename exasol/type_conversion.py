# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Mapping column types to Fivetran types and converting the values read."""

# For converting Exasol timestamps and dates into the types the SDK accepts
from datetime import date, datetime, timezone

# For the constants shared by more than one module
from constants import DATE_TYPES, DECIMAL_TYPES, TIMESTAMP_TYPES, TIMESTAMP_TZ_TYPES

__FLOAT_TYPES = {"double"}
__BOOLEAN_TYPES = {"boolean"}
# DECIMAL(p,0) with p <= 18 always fits a 64-bit LONG
__MAX_LONG_DIGITS = 18
# Precision assumed for a DECIMAL whose catalog precision is missing: too wide for a LONG
__UNKNOWN_PRECISION_DIGITS = 99
# The SDK's DECIMAL limit (Exasol's own limit is 36)
__MAX_DECIMAL_PRECISION = 38
# Exasol: a raw timestamp is 'YYYY-MM-DD HH:MM:SS.fffffffff'. Python keeps microseconds, which is
# the first 26 characters.
__MICROSECOND_TIMESTAMP_LENGTH = 26


def _is_long(column: dict) -> bool:
    """
    Tell whether a DECIMAL column always fits a 64-bit integer.
    Args:
        column: the column spec.
    Returns:
        True for DECIMAL(p,0) with p <= 18.
    """
    is_whole_number = column["type"] in DECIMAL_TYPES and not column["scale"]
    precision = column["precision"] or __UNKNOWN_PRECISION_DIGITS
    return is_whole_number and precision <= __MAX_LONG_DIGITS


def _get_declared_type(column: dict):
    """
    Choose the type to declare in schema(). Every column is declared: the SDK guesses types of
    undeclared strings from their content, and infers floats as 32-bit FLOAT.
    Args:
        column: the column spec.
    Returns:
        An SDK type name or DECIMAL dict, or None for a column delivered as a string.
    """
    data_type = column["type"]
    if data_type in DECIMAL_TYPES:
        # Exasol: INT / BIGINT are DECIMAL(18,0) / DECIMAL(36,0)
        if _is_long(column):
            return "LONG"
        precision = column["precision"]
        if precision and precision <= __MAX_DECIMAL_PRECISION:
            return {
                "type": "DECIMAL",
                "precision": int(precision),
                "scale": int(column["scale"] or 0),
            }
        return None  # delivered as a string
    if data_type in TIMESTAMP_TYPES:
        return "NAIVE_DATETIME"
    if data_type in TIMESTAMP_TZ_TYPES:
        return "UTC_DATETIME"
    if data_type in DATE_TYPES:
        return "NAIVE_DATE"
    if data_type in __FLOAT_TYPES:
        # Declared: the SDK infers Python floats as 32-bit FLOAT, which rounded 3.14159265358979 to
        # 3.1415927 and turned -1e300 into -inf in a test
        return "DOUBLE"
    if data_type in __BOOLEAN_TYPES:
        return "BOOLEAN"
    # Declared: without it the SDK guesses a type from the first values it sees. A test turned
    # VARCHAR 't' into BOOLEAN, '123' into an integer, '2024-01-01' into a DATE and '1.50' into
    # 1.5. CHAR, VARCHAR, INTERVAL, GEOMETRY and HASHTYPE are all delivered as strings.
    return "STRING"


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


# Exasol: raw values use the session formats in __SESSION_SETTINGS. Timestamps are
# 'YYYY-MM-DD HH:MM:SS.fffffffff'; Python keeps microseconds, so the last three digits are dropped.
# They are passed to the SDK as datetime/date objects, not ISO strings: the SDK re-parses strings
# with strptime, which took about 13% of sync time in a profile of a similar SQL connector.
def _to_datetime(value: str) -> datetime:
    """
    Convert a raw TIMESTAMP value to a naive datetime, dropping digits below microseconds.
    Args:
        value: the raw timestamp text.
    Returns:
        A naive datetime.
    """
    return datetime.fromisoformat(value[:__MICROSECOND_TIMESTAMP_LENGTH])


def _to_utc_datetime(value: str) -> datetime:
    """
    Convert a raw TIMESTAMP WITH LOCAL TIME ZONE value (UTC session) to an aware datetime.
    Args:
        value: the raw timestamp text.
    Returns:
        A datetime in UTC.
    """
    return _to_datetime(value).replace(tzinfo=timezone.utc)


def _to_date(value: str) -> date:
    """
    Convert a raw DATE value to a date.
    Args:
        value: the raw date text.
    Returns:
        A date.
    """
    return date.fromisoformat(value)


def get_converter(column: dict):
    """
    Choose the function that turns a raw driver value of this column into one the SDK accepts.
    Exasol: DECIMAL(p,0) with p <= 18 arrives as int; wider and scaled DECIMALs arrive as str,
    which the SDK accepts for DECIMAL. DOUBLE arrives as float and BOOLEAN as bool. CHAR, VARCHAR,
    INTERVAL, GEOMETRY (WKT) and HASHTYPE (hex) arrive as str and are delivered as strings.
    Args:
        column: the column spec.
    Returns:
        A converter function, or None to pass the value through.
    """
    data_type = column["type"]
    if data_type in TIMESTAMP_TYPES:
        return _to_datetime
    if data_type in TIMESTAMP_TZ_TYPES:
        return _to_utc_datetime
    if data_type in DATE_TYPES:
        return _to_date
    if data_type in DECIMAL_TYPES:
        return int if _is_long(column) else str
    return None


def convert_row(names: list, converters: list, row: list) -> dict:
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
