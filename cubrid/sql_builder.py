# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Building the SQL text: identifier quoting, queries and keyset conditions."""

# For the constants shared by more than one module
from constants import (
    DATETIME_TZ_FORMAT,
    DATETIME_TZ_TYPES,
    DATE_TYPES,
    DECIMAL_TYPES,
    DOUBLE_TYPES,
    FLOAT_TYPES,
    STRING_TYPES,
    TIMESTAMP_TYPES,
    TIMESTAMP_TZ_FORMAT,
    TIMESTAMP_TZ_TYPES,
)

__TIME_TYPES = {"time"}
# CUBRID: column charsets (db_attribute.charset) and the Python codecs that give their bytes back
__CHARSET_CODECS = {"utf8": "utf-8", "iso88591": "latin-1", "euckr": "euc-kr"}


def quote_identifier(identifier: str) -> str:
    """
    Quote an identifier for SQL, doubling embedded closing brackets.
    CUBRID: double quotes delimit identifiers only when ansi_quotes=yes; brackets always do.
    Args:
        identifier: a schema, table or column name.
    Returns:
        The quoted identifier.
    """
    return "[" + identifier.replace("]", "]]") + "]"


def get_table_ref(spec: dict) -> str:
    """
    Build the quoted table reference for use in SQL.
    Args:
        spec: the table spec built by discover.
    Returns:
        schema.table when the server qualifies table names (11.2 or later), else the table alone,
        because CUBRID before 11.2 has global table names.
    """
    if spec["is_qualified"]:
        return f"{quote_identifier(spec['schema'])}.{quote_identifier(spec['table'])}"
    return quote_identifier(spec["table"])


def get_table_key(spec: dict) -> str:
    """
    Build the unquoted 'schema.table' name used for state and log messages.
    Args:
        spec: the table spec built by discover.
    Returns:
        The 'schema.table' name.
    """
    return f"{spec['schema']}.{spec['table']}"


def _build_select_expression(column: dict) -> str:
    """
    Build the select-list expression that reads one column.
    Args:
        column: the column spec.
    Returns:
        The quoted column, wrapped in TO_CHAR for zoned types so the offset is kept.
    """
    quoted = quote_identifier(column["name"])
    data_type = column["type"]
    if data_type in TIMESTAMP_TZ_TYPES:
        return f"TO_CHAR({quoted}, '{TIMESTAMP_TZ_FORMAT}')"
    if data_type in DATETIME_TZ_TYPES:
        return f"TO_CHAR({quoted}, '{DATETIME_TZ_FORMAT}')"
    return quoted


def _get_sql_cast_type(column: dict):
    """
    Choose the CUBRID type to cast a bound string to.
    Args:
        column: the column spec.
    Returns:
        The type name, or None to compare the string directly.
    """
    data_type = column["type"]
    if data_type in TIMESTAMP_TYPES | DATE_TYPES | __TIME_TYPES:
        return data_type.upper()
    if data_type in TIMESTAMP_TZ_TYPES:
        return "TIMESTAMPTZ"  # the bound text carries an offset; compared as an instant
    if data_type in DATETIME_TZ_TYPES:
        return "DATETIMETZ"
    if data_type in DECIMAL_TYPES and column.get("precision"):
        return f"NUMERIC({int(column['precision'])},{int(column['scale'] or 0)})"
    if data_type in FLOAT_TYPES | DOUBLE_TYPES:
        return "DOUBLE"
    return None


def _encode_characters(charset: str, value: str):
    """
    Split a string key value into the bytes of each character in the column's charset.
    Args:
        charset: the column's charset (db_attribute.charset, lower-cased).
        value: the key value; for a binary charset, the hex text of the bytes.
    Returns:
        A list with one bytes object per character, or None when the value can be bound as it is
        (ASCII, a charset without a codec, or a character the charset cannot hold).
    Raises:
        ValueError: if a binary value is not valid hex.
    """
    if charset == "binary":
        return [bytes([byte]) for byte in bytes.fromhex(value)]
    if value.isascii() or charset not in __CHARSET_CODECS:
        return None
    try:
        return [char.encode(__CHARSET_CODECS[charset]) for char in value]
    except UnicodeEncodeError:
        return None


def _build_string_literal(column: dict, value: str):
    """
    Build SQL that rebuilds a string key value from its bytes in the column's charset.
    CUBRID: the driver sends bound strings as the database charset, so a non-ASCII value does not
    compare equal to itself in a column with another charset (e.g. a utf8 column in an iso88591
    database), or in an iso88591 column holding UTF-8 bytes. CHR(n USING charset) builds each
    character from its exact bytes, and the comparison still uses the column's collation.
    Args:
        column: the column spec the value belongs to.
        value: the string key value.
    Returns:
        The SQL text, or None to bind the value as a parameter.
    """
    charset = column.get("charset")
    chars = _encode_characters(charset, value)
    if chars is None:
        return None
    if not chars:
        return "''"
    codes = ", ".join(f"CHR({int.from_bytes(char, 'big')} USING {charset})" for char in chars)
    return f"CONCAT({codes})"


def build_value_sql(column: dict, value, params: list) -> str:
    """
    Build the SQL for a value compared with a column: a literal or a placeholder.
    Args:
        column: the column spec.
        value: the keyset value.
        params: the bindings of the query; a (column, value) pair is appended for a placeholder.
    Returns:
        The SQL text: a CHR() literal, or '?' (cast to the column's type where needed).
    """
    if column["type"] in STRING_TYPES and isinstance(value, str):
        literal = _build_string_literal(column, value)
        if literal:
            return literal
    params.append((column, value))
    sql_type = _get_sql_cast_type(column)
    return f"CAST(? AS {sql_type})" if sql_type else "?"


def _build_keyset_condition(order_columns: list, after: list, params: list) -> str:
    """
    Build a condition for the rows strictly after a position in order_columns order. Written as an
    expanded OR of AND terms, because CUBRID has no row-value comparison.
    Args:
        order_columns: the column specs the rows are ordered by.
        after: the keyset values of those columns at the last row delivered.
        params: the bindings of the query; filled in for each placeholder.
    Returns:
        The SQL condition.
    """
    clauses = []
    for index, column in enumerate(order_columns):
        parts = [
            f"{quote_identifier(order_columns[earlier]['name'])} = "
            f"{build_value_sql(order_columns[earlier], after[earlier], params)}"
            for earlier in range(index)
        ]
        parts.append(
            f"{quote_identifier(column['name'])} > "
            f"{build_value_sql(column, after[index], params)}"
        )
        clauses.append("(" + " AND ".join(parts) + ")")
    return "(" + " OR ".join(clauses) + ")"


def build_select_sql(
    spec: dict, order_columns: list, conditions: list, params: list, after, chunk_rows
) -> tuple:
    """
    Build one SELECT of the table's columns, ordered, with an optional row limit. A table without a
    primary key has no unique order to continue from, so it gets no keyset condition and no row
    limit: one query reads all its rows, ordered only by the cursor column (if any).
    Args:
        spec: the table spec built by discover.
        order_columns: the column specs to order by.
        conditions: SQL conditions that always apply; their bindings are in params.
        params: the bindings of the conditions.
        after: the keyset position to continue after, or None to start at the beginning.
        chunk_rows: the most rows the query returns, or None for all of them.
    Returns:
        A (SQL text, bindings) tuple; the bindings are params plus those of the keyset condition.
    """
    query_params = list(params)
    where = list(conditions)
    is_keyless = not spec["primary_key"]
    if after is not None and not is_keyless:
        where.append(_build_keyset_condition(order_columns, after, query_params))
    select_list = ", ".join(_build_select_expression(column) for column in spec["columns"])
    sql = f"SELECT {select_list} FROM {get_table_ref(spec)}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if order_columns:
        order_by = ", ".join(quote_identifier(column["name"]) for column in order_columns)
        sql += f" ORDER BY {order_by}"
    if chunk_rows and not is_keyless:
        sql += f" LIMIT {int(chunk_rows)}"
    return sql, query_params
