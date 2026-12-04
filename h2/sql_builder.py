# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Building the SQL text: identifier quoting, queries and keyset conditions."""

# For the constants shared by more than one module
from constants import BINARY_TYPES, DECIMAL_TYPES, TIMESTAMP_TYPES, TIMESTAMP_TZ_TYPES

# Types whose bound parameter is not cast to the column type, because H2 cannot cast a string to it
__UNCASTABLE_TYPES = {"enum", "array", "row", "geometry"} | BINARY_TYPES


def quote_identifier(identifier: str) -> str:
    """
    Quote an identifier for SQL, doubling embedded double quotes.
    Args:
        identifier: a schema, table or column name.
    Returns:
        The quoted identifier.
    """
    return '"' + identifier.replace('"', '""') + '"'


def quote_column(column: dict) -> str:
    """
    Quote a column name for SQL; the row id _ROWID_ is a pseudo-column and is written as it is.
    Args:
        column: the column spec.
    Returns:
        The SQL text of the column.
    """
    return column["name"] if column.get("is_row_id") else quote_identifier(column["name"])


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


def _get_sql_type(column: dict):
    """
    Choose the SQL type a bound string is cast to, so comparisons use the column's own type and
    collation.
    Args:
        column: the column spec.
    Returns:
        The SQL type text, or None when the parameter is bound without a cast.
    """
    data_type = column["type"]
    if data_type in DECIMAL_TYPES:
        return _get_decimal_sql_type(column)
    if data_type == "character" and column["length"]:
        return f"CHARACTER({column['length']})"
    is_timestamp = data_type in TIMESTAMP_TYPES | TIMESTAMP_TZ_TYPES
    if is_timestamp and column["datetime_precision"] is not None:
        # The precision goes right after TIMESTAMP: 'TIMESTAMP(6) WITH TIME ZONE' is valid in H2,
        # 'TIMESTAMP WITH TIME ZONE(6)' is a syntax error.
        return data_type.upper().replace(
            "TIMESTAMP", f"TIMESTAMP({column['datetime_precision']})", 1
        )
    if data_type in __UNCASTABLE_TYPES:
        return None
    return data_type.upper()


def _get_decimal_sql_type(column: dict) -> str:
    """
    Build the NUMERIC type a bound string is cast to for a decimal column.
    Args:
        column: the column spec of a NUMERIC or DECIMAL column.
    Returns:
        'NUMERIC(precision,scale)', or 'NUMERIC' when the catalog gives no precision.
    """
    if column["precision"]:
        return f"NUMERIC({column['precision']},{column['scale'] or 0})"
    return "NUMERIC"


def build_param_expr(column: dict) -> str:
    """
    Build the SQL for a bound parameter compared with a column: a '?' cast to the column's type.
    Args:
        column: the column spec.
    Returns:
        The SQL text, 'CAST(? AS type)' or a bare '?'.
    """
    sql_type = _get_sql_type(column)
    return f"CAST(? AS {sql_type})" if sql_type else "?"


def build_param(column: dict, value) -> tuple:
    """
    Build the (value, kind) pair that _bind_params binds for a column value.
    Args:
        column: the column spec.
        value: the value, as text (hex for binary columns) or None.
    Returns:
        A (value, kind) tuple; kind is 'bytes' for binary columns and 'string' otherwise.
    """
    return (value, "bytes" if column["type"] in BINARY_TYPES else "string")


def _build_keyset_clause(order_columns: list, after: list, index: int) -> tuple:
    """
    Build one OR term of a keyset condition: the earlier columns equal their values and the column
    at `index` greater than its value.
    Args:
        order_columns: the column specs the rows are ordered by.
        after: the values of those columns at the last row delivered.
        index: the position in order_columns of the column that must be greater.
    Returns:
        A (SQL text, list of (value, kind) parameters in the order of the placeholders) tuple.
    """
    parts, clause_params = [], []
    for earlier, value in zip(order_columns[:index], after[:index]):
        parts.append(f"{quote_column(earlier)} = {build_param_expr(earlier)}")
        clause_params.append(build_param(earlier, value))
    column = order_columns[index]
    parts.append(f"{quote_column(column)} > {build_param_expr(column)}")
    clause_params.append(build_param(column, after[index]))
    return "(" + " AND ".join(parts) + ")", clause_params


def build_keyset_condition(order_columns: list, after: list, params: list) -> str:
    """
    Build a condition for the rows strictly after a position in order_columns order, expanded for
    databases without row-value comparison.
    H2: a leading `first >= value` term is added for multi-column keys so H2 can start the index
    scan at the right place instead of reading the index from the beginning and filtering.
    Args:
        order_columns: the column specs the rows are ordered by.
        after: the values of those columns at the last row delivered.
        params: the parameters of the query so far. The condition's parameters are appended,
        because the condition goes at the end of the WHERE clause.
    Returns:
        The SQL condition.
    """
    clauses, own_params = [], []
    for index in range(len(order_columns)):
        clause, clause_params = _build_keyset_clause(order_columns, after, index)
        clauses.append(clause)
        own_params.extend(clause_params)
    condition = "(" + " OR ".join(clauses) + ")"
    if len(order_columns) > 1:
        first = order_columns[0]
        own_params.insert(0, build_param(first, after[0]))
        condition = f"({quote_column(first)} >= {build_param_expr(first)} AND {condition})"
    params.extend(own_params)
    return condition
