"""Map source names to the names Fivetran creates in the Snowflake destination.

Fivetran turns every name into snake case: camelCase is split, runs of characters that are not
letters or digits become one underscore, and a boundary between letters and digits gets an
underscore (`ts9cur` becomes `TS_9_CUR`). Snowflake stores the result in upper case.

The table and column rules below match every name seen so far in the real destination
(`MixedCase`, `ts9cur`, `coll-ide`); how an all-capitals prefix such as `XMLParser` is split is a
guess. The rules are an approximation of Fivetran's. Because of that, `fuzzy_key` gives a second way to
match a name (ignore case and underscores), and the comparison reports every name it had to match
that way, so a wrong rule shows up in the report instead of as a silent mismatch.
"""

import re

_NON_ALNUM = re.compile(r"[^0-9A-Za-z]+")
_LOWER_UPPER = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
_ACRONYM_WORD = re.compile(r"(?<=[A-Z])(?=[A-Z][a-z])")
_LETTER_DIGIT = re.compile(r"(?<=[A-Za-z])(?=[0-9])|(?<=[0-9])(?=[A-Za-z])")
_MANY_UNDERSCORES = re.compile(r"_+")


def fivetran_name(name: str) -> str:
    """Return the Snowflake (upper case) name Fivetran gives a source schema, table or column."""
    text = _NON_ALNUM.sub("_", name)
    text = _LOWER_UPPER.sub("_", text)
    text = _ACRONYM_WORD.sub("_", text)
    text = _LETTER_DIGIT.sub("_", text)
    text = _MANY_UNDERSCORES.sub("_", text)
    return text.upper()


def destination_schema(connection_schema: str, source_schema: str) -> str:
    """Schema name for a source schema of a connection, e.g. auto_h2 + FTTEST -> AUTO_H2_FTTEST.

    Observed in the real destination: schema names are not split on camelCase or letter/digit
    boundaries (`auto_h2` stays `AUTO_H2`, a source schema `FTTest` becomes `FTTEST`); only
    other characters become underscores.
    """
    text = _NON_ALNUM.sub("_", f"{connection_schema}_{source_schema}")
    return _MANY_UNDERSCORES.sub("_", text).upper()


def fuzzy_key(name: str) -> str:
    """Case and underscore insensitive form of a name, used only as a fallback match."""
    return name.replace("_", "").upper()
