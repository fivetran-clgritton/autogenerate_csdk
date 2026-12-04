# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Discovering the tables, columns and keys to sync, and choosing a strategy per table."""

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For opening sessions and running queries
from connection import IrisSession, fetch_rows

# For the constants shared by more than one module
from constants import DATE_TYPES, TIMESTAMP_TYPES

# For reading and validating the configuration settings
from settings import parse_csv_list, parse_cursor_overrides

# For building SQL text and quoting identifiers
from sql_builder import get_table_key

# Rows per query for a table of up to __WIDE_TABLE_COLUMN_COUNT columns (scaled down for wider
# tables). Each batch is its own bounded query: one streamed query let the IRIS driver grow memory
# linearly (about 2.4 GB after 6M rows), which would hit the 4 GB limit on large tables.
__BATCH_SIZE_ROWS = 50_000
__CHECKPOINT_ROW_CAP = 100_000
# Tables with more columns than this get proportionally smaller batches and row caps, down to the
# minimums below
__WIDE_TABLE_COLUMN_COUNT = 20
__MIN_BATCH_SIZE_ROWS = 1_000
__MIN_CHECKPOINT_ROW_CAP = 10_000
# IRIS: tables with stream columns (LONGVARCHAR / LONGVARBINARY) can have very large rows, so they
# get the fixed small limits below
__LOB_BATCH_SIZE_ROWS = 1_000
__LOB_CHECKPOINT_ROW_CAP = 10_000
# The most table names listed in one warning, so the message stays readable
__MAX_LISTED_TABLES = 20
__DEFAULT_CURSOR_COLUMNS = "updated_at"
# IRIS: '%' schemas hold system classes, Ens* are interoperability (Ensemble) classes and HS* are
# HealthShare classes. A schema named explicitly in the `schemas` setting is synced even if listed
# here.
__SYSTEM_SCHEMAS = {"information_schema", "ens"}
__SYSTEM_SCHEMA_PREFIXES = ("%", "ens_", "enslib_", "ensportal_", "hs_", "hsfhir", "hsmod_")
__INTEGER_TYPES = {"tinyint", "smallint", "integer", "int", "bigint"}
__LOB_TYPES = {"longvarchar", "longvarbinary"}
__CURSOR_TYPES = TIMESTAMP_TYPES | DATE_TYPES | __INTEGER_TYPES


def _is_system_schema(schema_name: str) -> bool:
    """
    Tell whether a schema belongs to the IRIS system.
    Args:
        schema_name: the schema name.
    Returns:
        True for the system schemas and for schema names with a system prefix.
    """
    lowered = schema_name.lower()
    return lowered in __SYSTEM_SCHEMAS or lowered.startswith(__SYSTEM_SCHEMA_PREFIXES)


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


def _select_tables(session: IrisSession, configuration: dict) -> list:
    """
    List the tables to sync, as sorted (schema, table) pairs.
    IRIS: SYSTEM TABLE / SYSTEM VIEW rows are catalog tables; views are not synced.
    Avoid DISTINCT on catalog columns: IRIS collation upper-cases the returned values.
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
    catalog_tables = fetch_rows(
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


def _load_schema_columns(session: IrisSession, schema_name: str, columns: dict):
    """
    Read the columns of every table in a schema from INFORMATION_SCHEMA.COLUMNS.
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema to read.
        columns: output dict from (schema, table) to the list of column specs; filled in place.
    """
    rows = fetch_rows(
        session,
        "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE "
        "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = :schema "
        "ORDER BY TABLE_NAME, ORDINAL_POSITION",
        {"schema": schema_name},
    )
    for table_name, column_name, data_type, precision, scale, nullable in rows:
        columns.setdefault((schema_name, table_name), []).append(
            {
                "name": column_name,
                "type": (data_type or "").lower(),
                "precision": precision,
                "scale": scale,
                "nullable": (nullable or "YES").upper() != "NO",
            }
        )


def _load_schema_primary_keys(session: IrisSession, schema_name: str, primary_keys: dict):
    """
    Read the primary-key columns of every table in a schema.
    IRIS: KEY_COLUMN_USAGE carries CONSTRAINT_TYPE itself (no join to TABLE_CONSTRAINTS needed).
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema to read.
        primary_keys: output dict from (schema, table) to its key column names; filled in place.
    """
    rows = fetch_rows(
        session,
        "SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE "
        "WHERE TABLE_SCHEMA = :schema AND CONSTRAINT_TYPE = 'PRIMARY KEY' "
        "ORDER BY TABLE_NAME, ORDINAL_POSITION",
        {"schema": schema_name},
    )
    for table_name, column_name in rows:
        primary_keys.setdefault((schema_name, table_name), []).append(column_name)


def _load_schema_indexes(session: IrisSession, schema_name: str, indexed: set):
    """
    Read which columns lead an index, for every table in a schema.
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema to read.
        indexed: output set of (schema, table, column) that lead an index; filled in place.
    """
    rows = fetch_rows(
        session,
        "SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.INDEXES "
        "WHERE TABLE_SCHEMA = :schema AND ORDINAL_POSITION = 1",
        {"schema": schema_name},
    )
    for table_name, column_name in rows:
        indexed.add((schema_name, table_name, column_name))


def _load_catalog(session: IrisSession, selected: list) -> dict:
    """
    Read the columns, primary keys and leading index columns of every schema that has a selected
    table.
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
        _load_schema_indexes(session, schema_name, catalog["indexed"])
    return catalog


def _is_cursor_type(column: dict) -> bool:
    """
    Tell whether a column can be a cursor: a timestamp, a date or an integer.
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
    if not _is_cursor_type(column):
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
        if column and _is_cursor_type(column):
            return column
    return None


def _get_batch_limits(columns: list):
    """
    Choose the rows per query and per checkpoint, smaller for wide tables and for tables with
    stream columns.
    Args:
        columns: the column specs of the table.
    Returns:
        A (batch size, checkpoint row cap) tuple.
    """
    if any(column["type"] in __LOB_TYPES for column in columns):
        return __LOB_BATCH_SIZE_ROWS, __LOB_CHECKPOINT_ROW_CAP
    scale = min(1.0, __WIDE_TABLE_COLUMN_COUNT / max(1, len(columns)))
    return (
        max(__MIN_BATCH_SIZE_ROWS, int(__BATCH_SIZE_ROWS * scale)),
        max(__MIN_CHECKPOINT_ROW_CAP, int(__CHECKPOINT_ROW_CAP * scale)),
    )


def _warn_unselected_overrides(overrides: dict, selected: list):
    """
    Warn about cursor_overrides entries that name a table that is not being synced.
    Args:
        overrides: the parsed cursor_overrides setting.
        selected: the (schema, table) pairs to sync.
    """
    selected_keys = {f"{schema_name}.{table_name}".lower() for schema_name, table_name in selected}
    for name in overrides:
        if name not in selected_keys:
            op.warning(
                f"cursor_overrides names {name}, which is not among the tables being synced"
            )


def _warn_unindexed_cursor(spec: dict, indexed: set):
    """
    Warn when the cursor column of a table does not lead any index.
    Args:
        spec: the table spec, with its chosen 'cursor'.
        indexed: the (schema, table, column) set of columns that lead an index.
    """
    cursor = spec["cursor"]
    if cursor and (spec["schema"], spec["table"], cursor["name"]) not in indexed:
        log.warning(
            f"{get_table_key(spec)}: cursor column {cursor['name']} is not the leading column "
            "of any index, so every batch query scans the table. An index on it makes syncs "
            "much faster."
        )


def _build_specs(
    selected: list, catalog: dict, cursor_candidates: list, overrides: dict, is_verbose: bool
):
    """
    Build the spec of every table that can be synced.
    Args:
        selected: the (schema, table) pairs to sync.
        catalog: the dict built by _load_catalog.
        cursor_candidates: lower-cased candidate cursor names, in order of preference.
        overrides: the parsed cursor_overrides setting.
        is_verbose: whether to log warnings (only the update() run does).
    Returns:
        A (specs, tables without a primary key) tuple. The second is a list of 'schema.table'
        names; those tables are in specs too.
    """
    specs, no_primary_key = [], []
    for schema_name, table_name in selected:
        key = (schema_name, table_name)
        table_columns = catalog["columns"].get(key, [])
        if not table_columns:
            if is_verbose:
                op.warning(
                    f"{schema_name}.{table_name}: no columns found in the catalog; table skipped"
                )
            continue
        primary_key = catalog["primary_keys"].get(key, [])
        if not primary_key:
            # Synced without a key: Fivetran hashes every value into _fivetran_id, so the table
            # is insert-only. Reads are ordered by the row id %ID. See _report_keyless_tables.
            no_primary_key.append(f"{schema_name}.{table_name}")
        spec = {
            "schema": schema_name,
            "table": table_name,
            "columns": table_columns,
            "primary_key": primary_key,
        }
        spec["cursor"] = _choose_cursor(spec, cursor_candidates, overrides, is_verbose)
        if is_verbose:
            _warn_unindexed_cursor(spec, catalog["indexed"])
        spec["batch_size"], spec["row_cap"] = _get_batch_limits(table_columns)
        specs.append(spec)
    return specs, no_primary_key


def _report_keyless_tables(no_primary_key: list):
    """
    Report tables synced without a primary key.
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


def discover(session: IrisSession, configuration: dict, is_verbose: bool = True) -> list:
    """
    Build a spec dict for each table to sync, from the catalog and the configuration.
    Runs from both schema() and update(); only the update() run logs (is_verbose), to avoid
    duplicates.
    Args:
        session: the session that runs the catalog queries.
        configuration: a dictionary that holds the configuration settings for the connector.
        is_verbose: whether to log warnings and decisions.
    Returns:
        A list of table specs with 'schema', 'table', 'columns', 'primary_key', 'cursor',
        'batch_size' and 'row_cap'.
    Raises:
        ValueError: if a cursor_overrides entry names a column that cannot be used.
    """
    cursor_candidates = [
        name.lower()
        for name in parse_csv_list(configuration, "cursor_columns", __DEFAULT_CURSOR_COLUMNS)
    ]
    overrides = parse_cursor_overrides(configuration)
    selected = _select_tables(session, configuration)
    if is_verbose:
        _warn_unselected_overrides(overrides, selected)
    catalog = _load_catalog(session, selected)
    specs, no_primary_key = _build_specs(
        selected, catalog, cursor_candidates, overrides, is_verbose
    )
    if is_verbose:
        _report_keyless_tables(no_primary_key)
    return specs
