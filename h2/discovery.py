# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Discovering the tables, columns and keys to sync, and choosing a strategy per table."""

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For opening sessions and running queries
from connection import H2Session, query

# For the constants shared by more than one module
from constants import DATE_TYPES, INTEGER_TYPES, TIMESTAMP_TYPES, TIMESTAMP_TZ_TYPES

# For reading and validating the configuration settings
from settings import parse_csv_list, parse_cursor_overrides

# For building SQL text and quoting identifiers
from sql_builder import get_table_key

# Rows per query for a table of up to __WIDE_TABLE_COLUMN_COUNT columns (scaled down for wider
# tables). Each batch is its own bounded query in primary-key order, which H2 answers by walking
# the primary-key index and stopping after `LIMIT` rows.
__BATCH_ROWS = 50_000
# Rows the H2 client fetches per network round trip (its default is 100)
__FETCH_ROWS = 2_000
__CHECKPOINT_ROW_CAP = 100_000
# Tables with more columns than this get proportionally smaller batches and row caps, down to the
# minimums below
__WIDE_TABLE_COLUMN_COUNT = 20
__MIN_BATCH_ROWS = 1_000
__MIN_CHECKPOINT_ROW_CAP = 10_000
# H2: tables with LOB columns (CLOB / BLOB / JSON / JAVA_OBJECT) can have very large rows, so they
# get the fixed small limits below
__LOB_BATCH_ROWS = 1_000
__LOB_CHECKPOINT_ROW_CAP = 10_000
__LOB_FETCH_ROWS = 100
# The most table names listed in one warning, so the message stays readable
__MAX_LISTED_TABLES = 20

__DEFAULT_CURSOR_COLUMNS = "updated_at"
# H2: 2.x has a single system schema. A schema named in the `schemas` setting is synced even if
# listed here.
__SYSTEM_SCHEMAS = {"information_schema"}
__LOB_TYPES = {"character large object", "binary large object", "json", "java_object"}
__CURSOR_TYPES = TIMESTAMP_TYPES | TIMESTAMP_TZ_TYPES | DATE_TYPES | INTEGER_TYPES


def _parse_optional_int(value):
    """
    Convert a catalog value to an int.
    Args:
        value: the text H2 returned, or None.
    Returns:
        The int, or None for NULL.
    """
    return int(value) if value is not None else None


def _is_system_schema(schema_name: str) -> bool:
    """
    Tell whether a schema belongs to the H2 system.
    Args:
        schema_name: the schema name.
    Returns:
        True for INFORMATION_SCHEMA.
    """
    return schema_name.lower() in __SYSTEM_SCHEMAS


def _is_table_listed(patterns: list, schema_name: str, table_name: str) -> bool:
    """
    Tell whether a pattern names a table. A pattern is 'schema.table' or a bare 'table' name,
    compared case-insensitively.
    Args:
        patterns: the patterns from include_tables or exclude_tables.
        schema_name: the schema of the table.
        table_name: the name of the table.
    Returns:
        True if any pattern names this table.
    """
    qualified = f"{schema_name}.{table_name}".lower()
    bare = table_name.lower()
    return any(pattern.lower() in (qualified, bare) for pattern in patterns)


def _is_table_selected(schema_name: str, table_name: str, filters: dict) -> bool:
    """
    Apply the schemas, include_tables and exclude_tables settings to one table.
    Args:
        schema_name: the schema of the table.
        table_name: the name of the table.
        filters: the lower-cased 'schemas' set and the 'include' and 'exclude' pattern lists.
    Returns:
        True if the table is to be synced.
    """
    if filters["schemas"]:
        if schema_name.lower() not in filters["schemas"]:
            return False
    elif _is_system_schema(schema_name):
        return False
    is_included = not filters["include"] or _is_table_listed(
        filters["include"], schema_name, table_name
    )
    is_excluded = bool(filters["exclude"]) and _is_table_listed(
        filters["exclude"], schema_name, table_name
    )
    return is_included and not is_excluded


def _select_tables(session: H2Session, configuration: dict) -> list:
    """
    List the tables to sync, as sorted (schema, table) pairs.
    H2: TABLE_TYPE is 'BASE TABLE', 'VIEW', 'GLOBAL TEMPORARY', 'LOCAL TEMPORARY', 'TABLE LINK' or
    'EXTERNAL'. Only base tables are synced.
    Args:
        session: the session that runs the catalog query.
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        A list of (schema name, table name) tuples.
    """
    filters = {
        "schemas": {name.lower() for name in parse_csv_list(configuration, "schemas")},
        "include": parse_csv_list(configuration, "include_tables"),
        "exclude": parse_csv_list(configuration, "exclude_tables"),
    }
    catalog_tables = query(
        session,
        "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
        "WHERE TABLE_TYPE = 'BASE TABLE'",
    )
    selected = [
        (schema_name, table_name)
        for schema_name, table_name in catalog_tables
        if _is_table_selected(schema_name, table_name, filters)
    ]
    selected.sort(key=lambda pair: (pair[0].lower(), pair[1].lower()))
    return selected


def _load_schema_columns(session: H2Session, schema_name: str, columns: dict):
    """
    Read the columns of every table in a schema from INFORMATION_SCHEMA.COLUMNS.
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema to read.
        columns: output dict from (schema, table) to the list of column specs; filled in place.
    """
    rows = query(
        session,
        "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, "
        "IS_NULLABLE, "
        "CHARACTER_MAXIMUM_LENGTH, DATETIME_PRECISION "
        "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? "
        "ORDER BY TABLE_NAME, ORDINAL_POSITION",
        [(schema_name, "string")],
    )
    for (
        table_name,
        column_name,
        data_type,
        precision,
        scale,
        nullable,
        length,
        dt_precision,
    ) in rows:
        columns.setdefault((schema_name, table_name), []).append(
            {
                "name": column_name,
                "type": (data_type or "").lower(),
                "precision": _parse_optional_int(precision),
                "scale": _parse_optional_int(scale),
                "length": _parse_optional_int(length),
                "datetime_precision": _parse_optional_int(dt_precision),
                "nullable": (nullable or "YES").upper() != "NO",
            }
        )


def _load_schema_primary_keys(session: H2Session, schema_name: str, primary_keys: dict):
    """
    Read the primary-key columns of every table in a schema, in key order.
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema to read.
        primary_keys: output dict from (schema, table) to its key column names; filled in place.
    """
    rows = query(
        session,
        "SELECT k.TABLE_NAME, k.COLUMN_NAME FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE k "
        "JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS c "
        "ON c.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA AND c.CONSTRAINT_NAME = k.CONSTRAINT_NAME "
        "WHERE k.TABLE_SCHEMA = ? AND c.CONSTRAINT_TYPE = 'PRIMARY KEY' "
        "ORDER BY k.TABLE_NAME, k.ORDINAL_POSITION",
        [(schema_name, "string")],
    )
    for table_name, column_name in rows:
        primary_keys.setdefault((schema_name, table_name), []).append(column_name)


def _load_schema_indexes(session: H2Session, schema_name: str, indexes: dict):
    """
    Read the leading column of each index of every table in a schema, and which index enforces the
    primary key.
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema to read.
        indexes: output dict from (schema, table) to {'primary': index name or absent, 'leading':
            {leading column name: index name}}; filled in place.
    """
    rows = query(
        session,
        "SELECT ic.TABLE_NAME, ic.INDEX_NAME, ic.COLUMN_NAME, i.INDEX_TYPE_NAME "
        "FROM INFORMATION_SCHEMA.INDEX_COLUMNS ic JOIN INFORMATION_SCHEMA.INDEXES i "
        "ON i.INDEX_SCHEMA = ic.INDEX_SCHEMA AND i.INDEX_NAME = ic.INDEX_NAME "
        "WHERE ic.TABLE_SCHEMA = ? AND ic.ORDINAL_POSITION = 1 ORDER BY ic.TABLE_NAME, "
        "ic.INDEX_NAME",
        [(schema_name, "string")],
    )
    for table_name, index_name, column_name, index_type in rows:
        table_indexes = indexes.setdefault((schema_name, table_name), {"leading": {}})
        if index_type == "PRIMARY KEY":
            table_indexes["primary"] = index_name
        table_indexes["leading"].setdefault(column_name, index_name)


def _load_catalog(session: H2Session, selected: list) -> dict:
    """
    Read the columns, primary keys and indexes of every schema that has a selected table.
    Args:
        session: the session that runs the catalog queries.
        selected: the (schema, table) pairs to sync.
    Returns:
        A dict with 'columns', 'primary_keys' and 'indexes', each keyed by (schema, table).
    """
    catalog = {"columns": {}, "primary_keys": {}, "indexes": {}}
    for schema_name in sorted({pair[0] for pair in selected}):
        _load_schema_columns(session, schema_name, catalog["columns"])
        _load_schema_primary_keys(session, schema_name, catalog["primary_keys"])
        _load_schema_indexes(session, schema_name, catalog["indexes"])
    return catalog


def _get_override_cursor(key: str, override: str, by_name: dict, is_verbose: bool):
    """
    Resolve a cursor_overrides entry for one table.
    Args:
        key: the 'schema.table' name.
        override: the lower-cased column from the setting; empty to force a full reload.
        by_name: the table's column specs by lower-cased name.
        is_verbose: whether to log (only the update() run does).
    Returns:
        The cursor column spec, or None for a full reload.
    Raises:
        ValueError: if the column does not exist or is not a usable cursor type.
    """
    if override == "":
        if is_verbose:
            log.info(f"{key}: cursor_overrides forces a full reload")
        return None
    column = by_name.get(override)
    if column is None:
        raise ValueError(f"cursor_overrides: column {override} not found in {key}")
    if column["type"] not in __CURSOR_TYPES:
        raise ValueError(
            f"cursor_overrides: {key}.{column['name']} has type {column['type']}; "
            "a cursor must be a timestamp, date or integer column"
        )
    return column


def _choose_cursor(spec: dict, candidates: list, overrides: dict, is_verbose: bool):
    """
    Choose the cursor column for an incremental sync.
    Args:
        spec: the table spec, with 'schema', 'table' and 'columns'.
        candidates: lower-cased candidate cursor names, in order of preference.
        overrides: the parsed cursor_overrides setting.
        is_verbose: whether to log (only the update() run does).
    Returns:
        The cursor column spec, or None for a full reload.
    Raises:
        ValueError: if an override names a column that cannot be used.
    """
    key = get_table_key(spec)
    by_name = {column["name"].lower(): column for column in spec["columns"]}
    override = overrides.get(key.lower())
    if override is not None:
        return _get_override_cursor(key, override, by_name, is_verbose)
    for name in candidates:
        column = by_name.get(name)
        if column and column["type"] in __CURSOR_TYPES:
            return column
    return None


def _get_batch_limits(columns: list) -> tuple:
    """
    Choose the rows per query, per checkpoint and per fetch; smaller for wide tables and for tables
    with LOB columns.
    Args:
        columns: the column specs of the table.
    Returns:
        A (batch rows, checkpoint row cap, fetch rows) tuple.
    """
    if any(column["type"] in __LOB_TYPES for column in columns):
        return __LOB_BATCH_ROWS, __LOB_CHECKPOINT_ROW_CAP, __LOB_FETCH_ROWS
    scale = min(1.0, __WIDE_TABLE_COLUMN_COUNT / max(1, len(columns)))
    return (
        max(__MIN_BATCH_ROWS, int(__BATCH_ROWS * scale)),
        max(__MIN_CHECKPOINT_ROW_CAP, int(__CHECKPOINT_ROW_CAP * scale)),
        __FETCH_ROWS,
    )


def _build_spec(key: tuple, catalog: dict, cursor_settings: dict, is_verbose: bool) -> dict:
    """
    Build the spec of one table that can be synced.
    H2: the spec also holds index names for USE INDEX hints. The primary-key index gives
    primary-key order without a sort.
    Args:
        key: the (schema, table) pair.
        catalog: the dict built by _load_catalog.
        cursor_settings: the lower-cased 'candidates' cursor names and the parsed 'overrides'.
        is_verbose: whether to log warnings and decisions.
    Returns:
        A table spec with 'schema', 'table', 'columns', 'primary_key', 'cursor', 'pk_index',
        'cursor_index', 'batch_size', 'row_cap' and 'fetch_size'.
    Raises:
        ValueError: if a cursor_overrides entry names a column that cannot be used.
    """
    columns = catalog["columns"][key]
    spec = {
        "schema": key[0],
        "table": key[1],
        "columns": columns,
        "primary_key": catalog["primary_keys"].get(key, []),
    }
    cursor = _choose_cursor(
        spec, cursor_settings["candidates"], cursor_settings["overrides"], is_verbose
    )
    table_indexes = catalog["indexes"].get(key, {})
    spec["cursor"] = cursor
    spec["pk_index"] = table_indexes.get("primary")
    spec["cursor_index"] = table_indexes.get("leading", {}).get(cursor["name"]) if cursor else None
    if is_verbose and cursor and not spec["cursor_index"]:
        log.info(
            f"{get_table_key(spec)}: cursor column {cursor['name']} is not the leading column of "
            "any index, so each incremental sync scans the whole table. An index on it makes "
            "syncs of small changes much faster."
        )
    spec["batch_size"], spec["row_cap"], spec["fetch_size"] = _get_batch_limits(columns)
    return spec


def _build_specs(selected: list, catalog: dict, cursor_settings: dict, is_verbose: bool) -> tuple:
    """
    Build the spec of every table that can be synced. Tables without columns are skipped.
    Args:
        selected: the (schema, table) pairs to sync.
        catalog: the dict built by _load_catalog.
        cursor_settings: the lower-cased 'candidates' cursor names and the parsed 'overrides'.
        is_verbose: whether to log warnings and decisions.
    Returns:
        A (specs, tables without a primary key) tuple; the second is a list of 'schema.table'
        names, and those tables are in specs too.
    """
    specs, no_primary_key = [], []
    for schema_name, table_name in selected:
        key = (schema_name, table_name)
        qualified = f"{schema_name}.{table_name}"
        if not catalog["columns"].get(key):
            if is_verbose:
                op.warning(f"{qualified}: no columns found in the catalog; table skipped")
            continue
        if not catalog["primary_keys"].get(key):
            # Synced without a key: Fivetran hashes every value into _fivetran_id, so the table
            # is insert-only. Reads are ordered by the row id _ROWID_. See _report_keyless_tables.
            no_primary_key.append(qualified)
        specs.append(_build_spec(key, catalog, cursor_settings, is_verbose))
    return specs, no_primary_key


def _warn_unmatched_overrides(selected: list, overrides: dict):
    """
    Warn about cursor_overrides entries that name a table that is not being synced.
    Args:
        selected: the (schema, table) pairs to sync.
        overrides: the parsed cursor_overrides setting.
    """
    selected_names = {
        f"{schema_name}.{table_name}".lower() for schema_name, table_name in selected
    }
    for name in overrides:
        if name not in selected_names:
            op.warning(
                f"cursor_overrides names {name}, which is not among the tables being synced"
            )


def _report_keyless_tables(no_primary_key: list):
    """
    Report tables synced without a primary key, with a dashboard warning.
    Args:
        no_primary_key: 'schema.table' names of the tables that have no primary key.
    """
    if not no_primary_key:
        return
    shown = ", ".join(no_primary_key[:__MAX_LISTED_TABLES])
    hidden_count = len(no_primary_key) - __MAX_LISTED_TABLES
    if hidden_count > 0:
        shown += f" and {hidden_count} more"
    op.warning(
        f"{len(no_primary_key)} tables have no primary key and are synced insert-only: {shown}. "
        "A changed row arrives as a new row, deleted rows are not removed, and Fivetran hashes "
        "every value of every row, which is slow on large tables."
    )
    log.info(f"Tables synced without a primary key: {', '.join(no_primary_key)}")


def discover(session: H2Session, configuration: dict, is_verbose: bool = True) -> list:
    """
    Build a spec dict for each table to sync, from the catalog and the configuration.
    Runs from both schema() and update(); only the update() run logs (is_verbose), to avoid
    duplicates.
    Args:
        session: the session that runs the catalog queries.
        configuration: a dictionary that holds the configuration settings for the connector.
        is_verbose: whether to log warnings and decisions.
    Returns:
        A list of table specs (see _build_spec).
    Raises:
        ValueError: if a cursor_overrides entry names a column that cannot be used.
    """
    cursor_settings = {
        "candidates": [
            name.lower()
            for name in parse_csv_list(configuration, "cursor_columns", __DEFAULT_CURSOR_COLUMNS)
        ],
        "overrides": parse_cursor_overrides(configuration),
    }
    selected = _select_tables(session, configuration)
    if is_verbose:
        _warn_unmatched_overrides(selected, cursor_settings["overrides"])
    catalog = _load_catalog(session, selected)
    specs, no_primary_key = _build_specs(selected, catalog, cursor_settings, is_verbose)
    if is_verbose:
        _report_keyless_tables(no_primary_key)
    return specs
