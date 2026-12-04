# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Discovering the tables, columns and keys to sync, and choosing a strategy per table."""

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For opening sessions and running queries
from connection import CubridSession, fetch_catalog_rows, get_server_version

# For the constants shared by more than one module
from constants import COLLECTION_TYPES, DATE_TYPES, INTEGER_TYPES, TIMESTAMP_TYPES, ZONED_TYPES

# For reading and validating the configuration settings
from settings import parse_csv_list, parse_cursor_overrides

# For building SQL text and quoting identifiers
from sql_builder import get_table_key

# Rows per JDBC fetch (one network round trip) for a table of up to __WIDE_TABLE_COLUMN_COUNT
# columns, scaled down for wider tables. The client holds one fetch; streaming 2M rows stayed at
# 287 MB RSS in a test.
__FETCH_SIZE_ROWS = 10_000
__CHECKPOINT_ROW_CAP = 100_000
# Tables with more columns than this get proportionally smaller fetch sizes and row caps, down to
# the minimums below
__WIDE_TABLE_COLUMN_COUNT = 20
__MIN_FETCH_SIZE_ROWS = 500
__MIN_CHECKPOINT_ROW_CAP = 10_000
# CUBRID: tables with LOB columns (BLOB / CLOB) can have very large rows, so they get the fixed
# small limits below
__LOB_FETCH_SIZE_ROWS = 100
__LOB_CHECKPOINT_ROW_CAP = 10_000
# The most table names listed in one warning, so the message stays readable
__MAX_LISTED_TABLES = 20
# CUBRID 11.2 is the first version whose table names are qualified by their owner
__OWNER_QUALIFIED_VERSION = (11, 2)
__DEFAULT_CURSOR_COLUMNS = "updated_at"
__LOB_TYPES = {"blob", "clob"}
__CURSOR_TYPES = TIMESTAMP_TYPES | ZONED_TYPES | DATE_TYPES | INTEGER_TYPES
# Columns that cannot be compared or bound back into a keyset condition. CUBRID: ENUM sorts by its
# declaration index but compares with strings as text, so a keyset on it would skip or repeat rows.
__UNKEYABLE_TYPES = __LOB_TYPES | COLLECTION_TYPES | {"json", "object", "enum"}


def _is_table_listed(patterns: list, schema_name: str, table_name: str) -> bool:
    """
    Tell whether a pattern names a table. A pattern is 'schema.table' or a bare 'table' name,
    compared case-insensitively.
    Args:
        patterns: the patterns from include_tables or exclude_tables.
        schema_name: the schema (owner) of the table.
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
        schema_name: the schema (owner) of the table.
        table_name: the name of the table.
        filters: the lower-cased 'schemas' set and the 'include' and 'exclude' pattern lists.
    Returns:
        True if the table is to be synced.
    """
    if filters["schemas"] and schema_name.lower() not in filters["schemas"]:
        return False
    is_included = not filters["include"] or _is_table_listed(
        filters["include"], schema_name, table_name
    )
    is_excluded = bool(filters["exclude"]) and _is_table_listed(
        filters["exclude"], schema_name, table_name
    )
    return is_included and not is_excluded


def _select_tables(session: CubridSession, configuration: dict) -> list:
    """
    List the tables to sync, as sorted (schema, table) pairs.
    CUBRID: class_type 'CLASS' is a table ('VCLASS' is a view). Partitions are classes of their
    own, listed in db_partition; they are read through their parent table.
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
    catalog_tables = fetch_catalog_rows(
        session,
        "SELECT owner_name, class_name FROM db_class "
        "WHERE class_type = 'CLASS' AND is_system_class = 'NO' "
        "AND class_name NOT IN (SELECT partition_class_name FROM db_partition)",
    )
    selected = [
        (schema_name, table_name)
        for schema_name, table_name in catalog_tables
        if _is_table_selected(schema_name, table_name, filters)
    ]
    selected.sort(key=lambda pair: (pair[0].lower(), pair[1].lower()))
    return selected


def _warn_unmatched_overrides(overrides: dict, selected: list):
    """
    Warn about cursor_overrides entries that name a table that is not being synced.
    Args:
        overrides: the parsed cursor_overrides setting.
        selected: the (schema, table) pairs to sync.
    """
    selected_names = {
        f"{schema_name}.{table_name}".lower() for schema_name, table_name in selected
    }
    for name in overrides:
        if name not in selected_names:
            op.warning(
                f"cursor_overrides names {name}, which is not among the tables being synced"
            )


def _load_schema_columns(session: CubridSession, schema_name: str, columns: dict):
    """
    Read the columns of every table of a schema.
    CUBRID: attr_type 'INSTANCE' are row columns ('CLASS' / 'SHARED' attributes are not per row).
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema (owner) to read.
        columns: output dict from (schema, table) to the list of column specs; filled in place.
    """
    rows = fetch_catalog_rows(
        session,
        "SELECT class_name, attr_name, data_type, prec, scale, is_nullable, charset FROM "
        "db_attribute "
        "WHERE owner_name = ? AND attr_type = 'INSTANCE' ORDER BY class_name, def_order",
        [schema_name],
    )
    for table_name, column_name, data_type, precision, scale, nullable, charset in rows:
        columns.setdefault((schema_name, table_name), []).append(
            {
                "name": column_name,
                "type": (data_type or "").lower(),
                "precision": int(precision) if precision is not None else None,
                "scale": int(scale) if scale is not None else None,
                "nullable": (nullable or "YES").upper() != "NO",
                "charset": (charset or "").lower(),
            }
        )


def _load_schema_primary_keys(session: CubridSession, schema_name: str, primary_keys: dict):
    """
    Read the primary-key columns of every table of a schema.
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema (owner) to read.
        primary_keys: output dict from (schema, table) to its key column names; filled in place.
    """
    rows = fetch_catalog_rows(
        session,
        "SELECT k.class_name, k.key_attr_name FROM db_index i JOIN db_index_key k "
        "ON k.index_name = i.index_name AND k.class_name = i.class_name "
        "AND k.owner_name = i.owner_name "
        "WHERE i.owner_name = ? AND i.is_primary_key = 'YES' ORDER BY k.class_name, k.key_order",
        [schema_name],
    )
    for table_name, column_name in rows:
        primary_keys.setdefault((schema_name, table_name), []).append(column_name)


def _load_schema_indexed_columns(session: CubridSession, schema_name: str, indexed: set):
    """
    Read the columns that lead an index (key_order 0), to warn about unindexed cursor columns.
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema (owner) to read.
        indexed: output set of (schema, table, column) tuples; filled in place.
    """
    rows = fetch_catalog_rows(
        session,
        "SELECT class_name, key_attr_name FROM db_index_key WHERE owner_name = ? AND "
        "key_order = 0",
        [schema_name],
    )
    for table_name, column_name in rows:
        indexed.add((schema_name, table_name, column_name))


def _load_catalog(session: CubridSession, selected: list) -> dict:
    """
    Read the columns, primary keys and index columns of every schema that has a selected table.
    Args:
        session: the session that runs the catalog queries.
        selected: the (schema, table) pairs to sync.
    Returns:
        A dict with 'columns' and 'primary_keys' (both keyed by (schema, table)) and 'indexed' (a
        set of (schema, table, column)).
    """
    catalog = {"columns": {}, "primary_keys": {}, "indexed": set()}
    for schema_name in sorted({pair[0] for pair in selected}):
        _load_schema_columns(session, schema_name, catalog["columns"])
        _load_schema_primary_keys(session, schema_name, catalog["primary_keys"])
        _load_schema_indexed_columns(session, schema_name, catalog["indexed"])
    return catalog


def _is_cursor_column_usable(column: dict) -> bool:
    """
    Tell whether a column can be a cursor: a timestamp, datetime, date or integer column.
    Args:
        column: the column spec.
    Returns:
        True if the column type can order an incremental sync.
    """
    return column["type"] in __CURSOR_TYPES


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
    if not _is_cursor_column_usable(column):
        raise ValueError(
            f"cursor_overrides: {key}.{column['name']} has type {column['type']}; "
            "a cursor must be a timestamp, datetime, date or integer column"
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
        if column and _is_cursor_column_usable(column):
            return column
    return None


def _get_batch_limits(columns: list) -> tuple:
    """
    Choose the rows per fetch and per checkpoint, smaller for wide tables and tables with LOB
    columns.
    Args:
        columns: the column specs of the table.
    Returns:
        A (fetch size in rows, checkpoint row cap) tuple.
    """
    if any(column["type"] in __LOB_TYPES for column in columns):
        return __LOB_FETCH_SIZE_ROWS, __LOB_CHECKPOINT_ROW_CAP
    scale = min(1.0, __WIDE_TABLE_COLUMN_COUNT / max(1, len(columns)))
    return (
        max(__MIN_FETCH_SIZE_ROWS, int(__FETCH_SIZE_ROWS * scale)),
        max(__MIN_CHECKPOINT_ROW_CAP, int(__CHECKPOINT_ROW_CAP * scale)),
    )


def _find_unkeyable_columns(spec: dict) -> list:
    """
    Find primary-key columns whose type cannot be compared or bound back into a keyset condition.
    Args:
        spec: the table spec, with 'columns' and 'primary_key'.
    Returns:
        The names of those columns, in column order.
    """
    key_names = set(spec["primary_key"])
    return [
        column["name"]
        for column in spec["columns"]
        if column["name"] in key_names and column["type"] in __UNKEYABLE_TYPES
    ]


def _complete_spec(spec: dict, indexed: set, settings: dict, is_verbose: bool):
    """
    Add the cursor column and the batch limits to a table spec, and warn when the cursor column has
    no index.
    Args:
        spec: the table spec; updated in place with 'cursor', 'fetch_size' and 'row_cap'.
        indexed: the (schema, table, column) tuples of index-leading columns.
        settings: the 'cursor_candidates' and 'overrides' of the configuration.
        is_verbose: whether to log (only the update() run does).
    Raises:
        ValueError: if a cursor_overrides entry names a column that cannot be used.
    """
    spec["cursor"] = _choose_cursor(
        spec, settings["cursor_candidates"], settings["overrides"], is_verbose
    )
    cursor = spec["cursor"]
    if is_verbose and cursor and (spec["schema"], spec["table"], cursor["name"]) not in indexed:
        log.warning(
            f"{get_table_key(spec)}: cursor column {cursor['name']} is not the leading column "
            "of any index, so every incremental sync scans the table. An index on it makes "
            "syncs much faster."
        )
    spec["fetch_size"], spec["row_cap"] = _get_batch_limits(spec["columns"])


def _build_specs(selected: list, catalog: dict, settings: dict, is_verbose: bool) -> tuple:
    """
    Build the spec of every table that can be synced.
    Args:
        selected: the (schema, table) pairs to sync.
        catalog: the dict built by _load_catalog.
        settings: the 'is_qualified', 'cursor_candidates' and 'overrides' of the configuration.
        is_verbose: whether to log (only the update() run does).
    Returns:
        A (specs, skipped, tables without a primary key) tuple. The last two are lists of text
        naming each skipped table.
    Raises:
        ValueError: if a cursor_overrides entry names a column that cannot be used.
    """
    specs, skipped, no_primary_key = [], [], []
    for schema_name, table_name in selected:
        key = (schema_name, table_name)
        table_columns = catalog["columns"].get(key, [])
        if not table_columns:
            skipped.append(f"{schema_name}.{table_name} (no columns in the catalog)")
            continue
        if not catalog["primary_keys"].get(key):
            # Synced without a key: Fivetran hashes every value into _fivetran_id, so the table
            # is insert-only. See _report_keyless_tables.
            no_primary_key.append(f"{schema_name}.{table_name}")
        spec = {
            "schema": schema_name,
            "table": table_name,
            "is_qualified": settings["is_qualified"],
            "columns": table_columns,
            "primary_key": catalog["primary_keys"].get(key, []),
        }
        unkeyable = _find_unkeyable_columns(spec)
        if unkeyable:
            skipped.append(
                f"{get_table_key(spec)} (primary key column {', '.join(unkeyable)} "
                "cannot be used for paging)"
            )
            continue
        _complete_spec(spec, catalog["indexed"], settings, is_verbose)
        specs.append(spec)
    return specs, skipped, no_primary_key


def _format_table_list(names: list) -> str:
    """
    List table names for a warning, cutting the list at __MAX_LISTED_TABLES names.
    Args:
        names: the names to list.
    Returns:
        The names joined by commas, with ' and N more' when some are left out.
    """
    shown = ", ".join(names[:__MAX_LISTED_TABLES])
    hidden_count = len(names) - __MAX_LISTED_TABLES
    if hidden_count > 0:
        shown += f" and {hidden_count} more"
    return shown


def _report_skipped_tables(skipped: list, no_primary_key: list):
    """
    Report skipped tables and tables without a primary key, one warning per kind (the dashboard
    keeps at most 10 per sync).
    Args:
        skipped: names of tables skipped for any reason.
        no_primary_key: names of the tables synced without a primary key.
    """
    if skipped:
        op.warning(f"{len(skipped)} tables skipped: {_format_table_list(skipped)}")
    if no_primary_key:
        op.warning(
            f"{len(no_primary_key)} tables have no primary key and are synced insert-only: "
            f"{_format_table_list(no_primary_key)}. A changed row arrives as a new row, deleted "
            "rows are not removed, and Fivetran hashes every value of every row, which is slow on "
            "large tables."
        )
        log.info(f"Tables synced without a primary key: {', '.join(no_primary_key)}")


def discover(session: CubridSession, configuration: dict, is_verbose: bool = True) -> list:
    """
    Build a spec dict for each table to sync, from the catalog and the configuration.
    Runs from both schema() and update(); only the update() run logs (is_verbose), to avoid
    duplicates.
    Args:
        session: the session that runs the catalog queries.
        configuration: a dictionary that holds the configuration settings for the connector.
        is_verbose: whether to log warnings and decisions.
    Returns:
        A list of table specs with 'schema', 'table', 'is_qualified', 'columns', 'primary_key',
        'cursor', 'fetch_size' and 'row_cap'.
    Raises:
        ValueError: if a cursor_overrides entry names a column that cannot be used.
    """
    settings = {
        "cursor_candidates": [
            name.lower()
            for name in parse_csv_list(configuration, "cursor_columns", __DEFAULT_CURSOR_COLUMNS)
        ],
        "overrides": parse_cursor_overrides(configuration),
        "is_qualified": get_server_version(session) >= __OWNER_QUALIFIED_VERSION,
    }
    selected = _select_tables(session, configuration)
    if is_verbose:
        _warn_unmatched_overrides(settings["overrides"], selected)
    catalog = _load_catalog(session, selected)
    specs, skipped, no_primary_key = _build_specs(selected, catalog, settings, is_verbose)
    if is_verbose:
        _report_skipped_tables(skipped, no_primary_key)
    return specs
