"""Check that Snowflake gave each column the kind of type the source column has.

The value comparison (compare.py) turns both sides into text by the kind of the Snowflake column,
so a text column that Snowflake typed BOOLEAN or NUMBER still compares equal ('t' and TRUE both
become 'true'). This module closes that gap: it classifies the source type by its name and checks
the Snowflake kind against what that class may become.

The classification is by name, not by a table of every type of every database, so a new type needs
no change here unless it is not recognised (then the column is listed as not checked).

A deliberate delivery as text is not an error, because it loses no information: a wide DECIMAL or
a TIME delivered as a string, for instance. It is reported as a WARN-level note so it stays visible.
Anything else that differs is a FAIL.
"""

import re

from .canon import (
    BINARY,
    BOOL,
    DATE,
    DECIMAL,
    FLOAT,
    INT,
    TEXT,
    TIME,
    TS_NTZ,
    TS_TZ,
    VARIANT,
)

OK, DELIVERED_AS_TEXT, MISMATCH, NOT_CHECKED = "ok", "text", "mismatch", "not-checked"

_PARENS = re.compile(r"\(.*?\)")
_SPACES = re.compile(r"\s+")
_ZONED = ("with time zone", "with local time zone", "timestamptz", "timestamp_tz", "timestamp_ltz")
_BINARY = ("binary", "blob", "bytea", "raw", "bit varying", "varbit", "image")
_COLLECTION = ("json", "array", "set", "multiset", "sequence", "list")
_TEXT = ("char", "text", "clob", "string", "enum", "uuid", "interval", "xml")
_INTEGERS = {"tinyint", "smallint", "mediumint", "int", "integer", "bigint", "int2", "int4", "int8"}
_DECIMALS = {"decimal", "numeric", "number", "dec", "fixed", "money", "smallmoney"}
_FLOATS = {"float", "real", "double", "double precision", "float4", "float8", "binary_float"}
_FLOATS |= {"binary_double"}


def _normal(source_type: str) -> str:
    return _SPACES.sub(" ", _PARENS.sub("", str(source_type or "").lower())).strip()


def expected_kinds(source_type: str):
    """The Snowflake kinds a source column of this type may have, or None if not recognised."""
    name = _normal(source_type)
    if not name:
        return None
    if any(z in name for z in _ZONED) or name.endswith(("ltz", "tz")):
        return frozenset({TS_TZ, TEXT}) if name.startswith("time ") else frozenset({TS_TZ})
    if "timestamp" in name or "datetime" in name:
        return frozenset({TS_NTZ})
    if any(b in name for b in _BINARY):
        return frozenset({BINARY})
    if name == "bit":
        return frozenset({BOOL, BINARY})  # a flag in some databases, a bit string in others
    if name in _COLLECTION:
        return frozenset({VARIANT, TEXT})
    if "bool" in name:
        return frozenset({BOOL})
    if any(t in name for t in _TEXT):
        return frozenset({TEXT})
    if name in _INTEGERS:
        return frozenset({INT, DECIMAL})
    if name in _DECIMALS:
        return frozenset({INT, DECIMAL, TEXT})
    if name in _FLOATS:
        return frozenset({FLOAT})
    if name == "date":
        return frozenset({DATE})
    if name == "time":
        return frozenset({TIME, TEXT})
    return None


def check_column(source_type: str, snowflake_kind: str, accepted=()) -> str:
    """OK, DELIVERED_AS_TEXT, MISMATCH or NOT_CHECKED for one column.

    `accepted` lists extra kinds the config allows for this column (a known, explained exception).
    """
    expected = expected_kinds(source_type)
    if expected is None:
        return NOT_CHECKED
    if snowflake_kind in expected or snowflake_kind in accepted:
        return OK
    return DELIVERED_AS_TEXT if snowflake_kind == TEXT else MISMATCH


def check_table(source_types: dict, column_map: dict, kinds: dict, accepted: dict = None) -> list:
    """Check every mapped column of one table.

    source_types: source column -> source type; column_map: source column -> Snowflake column;
    kinds: Snowflake column -> kind; accepted: source column -> extra allowed kinds.
    Returns [(source column, source type, snowflake kind, outcome)] for everything but OK.
    """
    findings = []
    for column, destination in column_map.items():
        source_type = source_types.get(column)
        if source_type is None:
            continue
        kind = kinds.get(destination, TEXT)
        outcome = check_column(source_type, kind, (accepted or {}).get(column, ()))
        if outcome != OK:
            findings.append((column, source_type, kind, outcome))
    return findings
