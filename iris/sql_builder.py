# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Building the SQL text: identifier quoting, queries and keyset conditions."""

# For the constants shared by more than one module
from constants import DATE_TYPES, DECIMAL_TYPES, TIMESTAMP_TYPES, TIME_TYPES

__FLOAT_TYPES = {"double", "float", "real"}


def quote_identifier(identifier: str) -> str:
    """
    Quote an identifier for SQL, doubling embedded double quotes.
    Args:
        identifier: a schema, table or column name.
    Returns:
        The quoted identifier.
    """
    return '"' + identifier.replace('"', '""') + '"'


def _quote_column(column: dict) -> str:
    """
    Quote a column name for SQL; the row id %ID is a keyword and is written as it is.
    Args:
        column: the column spec.
    Returns:
        The SQL text of the column.
    """
    return column["name"] if column.get("is_row_id") else quote_identifier(column["name"])


def _get_table_ref(spec: dict) -> str:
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


def _build_select_expr(column: dict, is_ordered: bool) -> str:
    """
    Build the select-list expression of one column.
    IRIS: a column that is both selected and in ORDER BY comes back in its internal form (e.g.
    timestamps as '1154657064703846976', dates as day numbers, numerics as strings). Casting it
    to its own type returns the normal value. Integer and string columns are not affected.
    Args:
        column: the column spec.
        is_ordered: whether the query orders by this column.
    Returns:
        The quoted column name, or a CAST of it for an ordered column.
    """
    quoted = quote_identifier(column["name"])
    if not is_ordered:
        return quoted
    data_type = column["type"]
    if data_type in TIMESTAMP_TYPES:
        return f"CAST({quoted} AS TIMESTAMP)"
    if data_type in DATE_TYPES:
        return f"CAST({quoted} AS DATE)"
    if data_type in TIME_TYPES:
        return f"CAST({quoted} AS TIME)"
    if data_type in DECIMAL_TYPES and column.get("precision"):
        precision = int(column["precision"])
        scale = int(column["scale"] or 0)
        return f"CAST({quoted} AS NUMERIC({precision},{scale}))"
    if data_type in __FLOAT_TYPES:
        return f"CAST({quoted} AS DOUBLE)"
    return quoted


def build_param_expr(column: dict, param: str) -> str:
    """
    Build the expression for a bind parameter compared with a column.
    Args:
        column: the column spec.
        param: the bind parameter name.
    Returns:
        The parameter, cast to the column's own type for timestamps, dates and times.
    """
    data_type = column["type"]
    if data_type in TIMESTAMP_TYPES:
        return f"CAST(:{param} AS TIMESTAMP)"
    if data_type in DATE_TYPES:
        return f"CAST(:{param} AS DATE)"
    if data_type in TIME_TYPES:
        return f"CAST(:{param} AS TIME)"
    return f":{param}"


def _build_comparison(column: dict, operator: str, index: int) -> str:
    """
    Build one comparison of a column with the keyset parameter at an index.
    Args:
        column: the column spec.
        operator: the SQL comparison operator.
        index: the position of the keyset value, which names the parameter k<index>.
    Returns:
        The SQL comparison.
    """
    return f"{_quote_column(column)} {operator} {build_param_expr(column, f'k{index}')}"


def _build_keyset_condition(order_columns: list, after: list, params: dict) -> str:
    """
    Build a condition for the rows strictly after a position in order_columns order. Written as
    an expanded OR of AND terms, for databases without row-value comparison.
    Args:
        order_columns: the column specs the rows are ordered by.
        after: the values of those columns at the last row delivered.
        params: the bind parameters; the keyset values k0, k1, ... are added in place.
    Returns:
        The SQL condition.
    """
    clauses = []
    for index, column in enumerate(order_columns):
        parts = [
            _build_comparison(earlier, "=", earlier_index)
            for earlier_index, earlier in enumerate(order_columns[:index])
        ]
        parts.append(_build_comparison(column, ">", index))
        clauses.append("(" + " AND ".join(parts) + ")")
    for index, value in enumerate(after):
        params[f"k{index}"] = value
    return "(" + " OR ".join(clauses) + ")"


def build_select_sql(
    spec: dict, order_columns: list, conditions: list, params: dict, after
) -> tuple:
    """
    Build one batch SELECT: the table's columns, ordered, at most the table's batch size. When the
    order includes the row id %ID, it is selected after the columns.
    Args:
        spec: the table spec built by discover.
        order_columns: the column specs to order by.
        conditions: SQL conditions that always apply.
        params: the bind parameters of those conditions.
        after: the keyset position to continue after, or None to start at the beginning.
    Returns:
        A (SQL text, bind parameters) tuple. The parameters are a copy of params plus the keyset
        values.
    """
    ordered_names = {column["name"] for column in order_columns}
    select_items = [
        _build_select_expr(column, column["name"] in ordered_names) for column in spec["columns"]
    ]
    # The row id is not one of the table's columns: it is selected last, only to give the keyset
    # position, and is not delivered.
    select_items += [column["name"] for column in order_columns if column.get("is_row_id")]
    select_list = ", ".join(select_items)
    where = list(conditions)
    query_params = dict(params)
    if after is not None:
        where.append(_build_keyset_condition(order_columns, after, query_params))
    sql = f"SELECT TOP {spec['batch_size']} {select_list} FROM {_get_table_ref(spec)}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    order_by = ", ".join(_quote_column(column) for column in order_columns)
    return f"{sql} ORDER BY {order_by}", query_params
