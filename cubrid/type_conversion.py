# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Mapping column types to Fivetran types and converting the values read."""

# For converting CUBRID timestamps and dates into the types the SDK accepts
from datetime import date, datetime, timezone

# For normalising NUMERIC values that the driver prints in scientific notation
from decimal import Decimal

# For the constants shared by more than one module
from constants import (
    BINARY_TYPES,
    COLLECTION_TYPES,
    DATE_TYPES,
    DECIMAL_TYPES,
    DOUBLE_TYPES,
    FLOAT_TYPES,
    INTEGER_TYPES,
    STRING_TYPES,
    TIMESTAMP_TYPES,
    ZONED_TYPES,
)

# The SDK's DECIMAL limit; wider values are delivered as strings
__MAX_DECIMAL_PRECISION = 38
# BIGINT is declared LONG: left to inference, a column holding values near +-2^63 was typed FLOAT
# and lost digits (9007199254740993 arrived as 9007199254740992.0)
__LONG_TYPES = {"bigint"}
# CUBRID: TO_CHAR output ends in ' +HH:MM'. The offset is 6 characters, and 7 with the space before
# it, which Python's fromisoformat does not accept.
__ZONE_OFFSET_LENGTH = 6
__ZONE_OFFSET_WITH_SPACE_LENGTH = 7


def _is_binary_string(column: dict) -> bool:
    """
    Tell whether a CHAR / VARCHAR column has the binary charset: raw bytes, which getString
    returns as spaced hex.
    Args:
        column: the column spec.
    Returns:
        True for a binary-charset string column.
    """
    return column["type"] in STRING_TYPES and column.get("charset") == "binary"


def _get_decimal_type(column: dict):
    """
    Choose the SDK type of a NUMERIC / DECIMAL column.
    Args:
        column: the column spec.
    Returns:
        A DECIMAL dict with precision and scale, or None when the precision is missing or wider
        than the SDK allows (the value is then delivered as a string, see _get_declared_type).
    """
    precision = column["precision"]
    if precision and precision <= __MAX_DECIMAL_PRECISION:
        return {
            "type": "DECIMAL",
            "precision": int(precision),
            "scale": int(column["scale"] or 0),
        }
    return None


def _get_simple_declared_type(data_type: str):
    """
    Choose the SDK type for a column type that maps to one fixed SDK type.
    Args:
        data_type: the lower-cased CUBRID data type.
    Returns:
        An SDK type name, or None for an integer other than BIGINT, which the SDK infers.
    """
    if data_type in TIMESTAMP_TYPES:
        return "NAIVE_DATETIME"  # CUBRID: TIMESTAMP / DATETIME carry no time zone
    if data_type in ZONED_TYPES:
        return "UTC_DATETIME"
    if data_type in DATE_TYPES:
        return "NAIVE_DATE"
    if data_type in FLOAT_TYPES:
        return "FLOAT"
    if data_type in DOUBLE_TYPES:
        return "DOUBLE"
    if data_type in BINARY_TYPES:
        return "BINARY"
    if data_type in COLLECTION_TYPES:
        return "JSON"
    if data_type in __LONG_TYPES:
        return "LONG"
    # Every other type (CHAR, VARCHAR, ENUM, JSON, CLOB, TIME) is delivered as text. Declared,
    # because the SDK types an undeclared string from its content: 'true' became BOOLEAN, '-0045'
    # NUMBER and '1.50' FLOAT.
    return None if data_type in INTEGER_TYPES else "STRING"


def _get_declared_type(column: dict):
    """
    Choose the type to declare in schema(). Every column is declared except integers other than
    BIGINT, whose type the SDK infers from the values.
    Args:
        column: the column spec.
    Returns:
        An SDK type name or DECIMAL dict, or None to let the SDK infer the type.
    """
    if _is_binary_string(column):
        return "BINARY"
    if column["type"] in DECIMAL_TYPES:
        # A NUMERIC without a usable precision is delivered as a string, so declare it as one
        return _get_decimal_type(column) or "STRING"
    return _get_simple_declared_type(column["type"])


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


# Raw values come from getString (str) for most types, so the converters parse strings. Timestamps
# and dates are passed to the SDK as datetime/date objects, not ISO strings: the SDK re-parses
# strings with strptime, which took about 13% of sync time in a profile of 200k rows.
def _to_datetime(value: str) -> datetime:
    """
    Convert a raw TIMESTAMP / DATETIME value to a naive datetime.
    Args:
        value: the raw text.
    Returns:
        A naive datetime.
    """
    return datetime.fromisoformat(value)


def _to_utc_datetime(value: str) -> datetime:
    """
    Convert a raw zoned timestamp (TO_CHAR output 'YYYY-MM-DD HH:MM:SS[.fff] +HH:MM') to UTC.
    Args:
        value: the raw text, with a space before the offset.
    Returns:
        An aware datetime in UTC.
    """
    without_space = value[:-__ZONE_OFFSET_WITH_SPACE_LENGTH] + value[-__ZONE_OFFSET_LENGTH:]
    return datetime.fromisoformat(without_space).astimezone(timezone.utc)


def _to_date(value: str) -> date:
    """
    Convert a raw DATE value to a date.
    Args:
        value: the raw text.
    Returns:
        A date.
    """
    return date.fromisoformat(value)


def _to_decimal_text(value: str) -> str:
    """
    Normalise a NUMERIC value to plain notation. CUBRID's getString prints plain notation already;
    this covers anything else (e.g. '1E-10').
    Args:
        value: the raw text.
    Returns:
        The value as plain decimal text.
    """
    return format(Decimal(value), "f") if "E" in value or "e" in value else value


def _to_json_list(value) -> list:
    """
    Convert a SET / MULTISET / SEQUENCE, which arrives as a Java array, to a JSON-ready list.
    Args:
        value: the Java array.
    Returns:
        A list of None, str, bool, int, float and text for everything else (BigDecimal values are
        kept exact as text).
    """
    items = []
    for item in value:
        if item is None or isinstance(item, (str, bool)):
            items.append(item)
        elif isinstance(item, int):  # boxed java.lang.Integer / Long / Short
            items.append(int(item))
        elif isinstance(item, float):
            items.append(float(item))
        elif hasattr(item, "toPlainString"):  # java.math.BigDecimal, kept exact as text
            items.append(str(item.toPlainString()))
        else:  # dates, timestamps, nested values
            items.append(str(item))
    return items


def _get_type_converter(data_type: str):
    """
    Choose the converter for a CUBRID data type.
    Args:
        data_type: the lower-cased CUBRID data type.
    Returns:
        A converter function, or None to pass the value through (strings: CHAR, VARCHAR, ENUM,
        JSON, CLOB; and TIME as 'HH:MM:SS').
    """
    if data_type in TIMESTAMP_TYPES:
        return _to_datetime
    if data_type in ZONED_TYPES:
        return _to_utc_datetime
    if data_type in DATE_TYPES:
        return _to_date
    if data_type in INTEGER_TYPES:
        return int
    if data_type in DECIMAL_TYPES:
        return _to_decimal_text
    if data_type in FLOAT_TYPES | DOUBLE_TYPES:
        return float
    if data_type in BINARY_TYPES:
        return bytes
    if data_type in COLLECTION_TYPES:
        return _to_json_list
    return None


def get_converter(column: dict):
    """
    Choose the function that turns a raw driver value of this column into one the SDK accepts.
    Args:
        column: the column spec.
    Returns:
        A converter function, or None to pass the value through.
    """
    if _is_binary_string(column):
        return bytes.fromhex  # getString gives 'C3 BC 41 '; fromhex ignores the spaces
    return _get_type_converter(column["type"])


def get_result_getter(column: dict) -> str:
    """
    Choose the ResultSet method that reads this column's raw value.
    Args:
        column: the column spec.
    Returns:
        The method name.
    """
    data_type = column["type"]
    if data_type in BINARY_TYPES:
        return "getBytes"  # BIT / BIT VARYING as byte[], BLOB contents
    if data_type in COLLECTION_TYPES:
        return "getObject"  # Java array (getString fails with a type conversion error)
    return "getString"


def to_key_value(column: dict, raw):
    """
    Turn a raw driver value into a JSON-serialisable keyset value, stored in state and bound back
    into the next query.
    Args:
        column: the column spec.
        raw: the raw value from the driver.
    Returns:
        None, an int, a hex string, or the database's own text form (bound back as a string and
        cast to the column type).
    """
    if raw is None:
        return None
    if column["type"] in INTEGER_TYPES:
        return int(raw)
    if column["type"] in BINARY_TYPES:
        return bytes(raw).hex()
    if _is_binary_string(column):
        return raw.replace(" ", "").lower()
    return raw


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
