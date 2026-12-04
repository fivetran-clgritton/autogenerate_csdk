"""Canonical forms for values, so a source value and a Snowflake value compare equal when they mean
the same thing.

Source values usually arrive as text (the connectors read with getString or similar) and Snowflake
values arrive typed (Decimal, float, datetime, ...). Both sides are converted to a canonical text
by the *kind* of the Snowflake column, so '5.00' and Decimal('5') both become '5'.
"""

import json
import math
import re
import struct
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

INT, DECIMAL, FLOAT, FLOAT32, BOOL, DATE, TS_NTZ, TS_TZ, TIME, BINARY, VARIANT, TEXT = (
    "int",
    "decimal",
    "float",
    "float32",
    "bool",
    "date",
    "ts_ntz",
    "ts_tz",
    "time",
    "binary",
    "variant",
    "text",
)

_TRUE = {"true", "t", "1", "yes", "y"}
_FALSE = {"false", "f", "0", "no", "n"}
_SPECIAL_FLOATS = {
    "nan": "nan",
    "inf": "inf",
    "+inf": "inf",
    "infinity": "inf",
    "-inf": "-inf",
    "-infinity": "-inf",
}


def kind_for_snowflake_type(data_type: str, scale=None) -> str:
    """Kind of a Snowflake column, from INFORMATION_SCHEMA.COLUMNS (DATA_TYPE, NUMERIC_SCALE)."""
    name = (data_type or "").upper()
    if name in {"NUMBER", "DECIMAL", "NUMERIC", "FIXED"}:
        return DECIMAL if scale else INT
    if name in {"FLOAT", "DOUBLE", "REAL", "FLOAT4", "FLOAT8", "DOUBLE PRECISION"}:
        return FLOAT
    if name == "BOOLEAN":
        return BOOL
    if name == "DATE":
        return DATE
    if name == "TIMESTAMP_NTZ":
        return TS_NTZ
    if name in {"TIMESTAMP_TZ", "TIMESTAMP_LTZ"}:
        return TS_TZ
    if name == "TIME":
        return TIME
    if name == "BINARY":
        return BINARY
    if name in {"VARIANT", "OBJECT", "ARRAY"}:
        return VARIANT
    return TEXT


def _number(value) -> str:
    text = str(value).strip()
    special = _SPECIAL_FLOATS.get(text.lower())
    if special:
        return special
    number = Decimal(text)
    if number == number.to_integral_value():
        return str(int(number))
    return format(number.normalize(), "f")


def _float(value) -> str:
    number = float(value)
    if math.isnan(number):
        return "nan"
    if math.isinf(number):
        return "inf" if number > 0 else "-inf"
    return format(number, ".15g")


def _float32(value) -> str:
    number = float(value)
    if math.isnan(number):
        return "nan"
    try:
        single = struct.unpack("f", struct.pack("f", number))[0]
    except OverflowError:
        return "inf" if number > 0 else "-inf"
    if math.isinf(single):
        return "inf" if single > 0 else "-inf"
    return format(single, ".7g")


def _bool(value) -> str:
    if isinstance(value, (bool, int)):
        return "true" if value else "false"
    text = str(value).strip().lower()
    if text in _TRUE:
        return "true"
    if text in _FALSE:
        return "false"
    raise ValueError(text)


# CUBRID prints zoned timestamps as '2024-06-15 12:00:00.0 +05:30' or
# '2024-07-01 08:00:00.0 Asia/Kolkata IST': a space before the zone, and sometimes an abbreviation.
_ZONED = re.compile(r"^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2}(?:\.\d+)?)\s+(\S+)(?:\s+\S+)?$")
_OFFSET = re.compile(r"^([+-])(\d{2}):?(\d{2})?$")


def _datetime(value) -> datetime:
    if isinstance(value, datetime):
        return value
    text = str(value).strip().replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        pass
    match = _ZONED.match(text)
    if not match:
        raise ValueError(text)
    day, clock, zone = match.groups()
    moment = datetime.fromisoformat(f"{day} {clock}")
    offset = _OFFSET.match(zone)
    if zone.upper() == "UTC":
        tz = timezone.utc
    elif offset:
        sign, hours, minutes = offset.groups()
        delta = timedelta(hours=int(hours), minutes=int(minutes or 0))
        tz = timezone(delta if sign == "+" else -delta)
    else:
        try:
            tz = ZoneInfo(zone)
        except Exception as error:  # unknown zone name
            raise ValueError(text) from error
    return moment.replace(tzinfo=tz)


def _date(value) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return date.fromisoformat(str(value).strip()[:10]).isoformat()


def _ts_ntz(value) -> str:
    # Wall-clock time: a time zone offset on the source value is dropped, not applied.
    return _datetime(value).replace(tzinfo=None).isoformat(timespec="microseconds")


def _ts_tz(value) -> str:
    moment = _datetime(value)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _time(value) -> str:
    text = str(value).strip()
    head, _, fraction = text.partition(".")
    return f"{head}.{(fraction + '000000')[:6]}" if fraction else f"{head}.000000"


def _binary(value) -> str:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    # Some databases print bytes as hex with spaces ('de ad be ef'); drop spaces and prefixes.
    text = "".join(str(value).split()).lower()
    for prefix in ("0x", "\\x"):
        if text.startswith(prefix):
            return text[len(prefix) :]
    return text


def _variant(value) -> str:
    parsed = json.loads(value) if isinstance(value, (str, bytes, bytearray)) else value
    if parsed is None:  # the JSON literal null: Fivetran stores it as SQL NULL
        return None
    return json.dumps(parsed, sort_keys=True, separators=(",", ":"), default=str)


def _text(value) -> str:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", errors="replace")
    return str(value)


_CANON = {
    INT: _number,
    DECIMAL: _number,
    FLOAT: _float,
    FLOAT32: _float32,
    BOOL: _bool,
    DATE: _date,
    TS_NTZ: _ts_ntz,
    TS_TZ: _ts_tz,
    TIME: _time,
    BINARY: _binary,
    VARIANT: _variant,
    TEXT: _text,
}


def canon(value, kind: str):
    """Canonical text for a value (None stays None). A value that cannot be parsed as its kind
    becomes an 'unparsed' marker, so it can never equal a well-formed value on the other side."""
    if value is None:
        return None
    try:
        return _CANON[kind](value)
    except (ValueError, TypeError, InvalidOperation, OverflowError):
        return f"<unparsed:{value!r}>"
