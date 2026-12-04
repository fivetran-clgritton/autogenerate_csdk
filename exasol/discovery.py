# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Discovering the tables, columns and keys to sync, and choosing a strategy per table."""

# For normalising column type text and table or column names
import re

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For opening sessions and running queries
from connection import ExasolSession, fetch_catalog_rows

# For the constants shared by more than one module
from constants import DATE_TYPES, DECIMAL_TYPES, TIMESTAMP_TYPES, TIMESTAMP_TZ_TYPES

# For reading and validating the configuration settings
from settings import parse_csv_list, parse_cursor_overrides

# For building SQL text and quoting identifiers
from sql_builder import get_table_key, quote_string

# Rows taken from the result-set stream at a time, and the byte size of each chunk pyexasol
# requests from the server
__FETCH_ROWS = 10_000
__CHECKPOINT_ROW_CAP = 100_000
# Tables with more columns than this get proportionally smaller fetch sizes and row caps, down to
# the minimums below
__WIDE_TABLE_COLUMN_COUNT = 20
__MIN_FETCH_ROWS = 500
__MIN_CHECKPOINT_ROW_CAP = 10_000
# Exasol: tables with very wide columns (VARCHAR up to 2M characters, GEOMETRY) can have very large
# rows, so they get the fixed small limits below
__LARGE_COLUMN_BYTES = 65_536
__LARGE_FETCH_ROWS = 100
__LARGE_CHECKPOINT_ROW_CAP = 10_000
# The most table names listed in one warning, so the message stays readable
__MAX_LISTED_TABLES = 20
__DEFAULT_CURSOR_COLUMNS = "updated_at"

# Exasol: SYS holds the system catalog and EXA_STATISTICS the statistics tables. Virtual schemas
# (EXA_ALL_VIRTUAL_SCHEMAS) are views over other systems and are skipped too. A schema named
# explicitly in the `schemas` setting is synced even if it is one of these.
__SYSTEM_SCHEMAS = {"sys", "exa_statistics"}
__CURSOR_TYPES = TIMESTAMP_TYPES | TIMESTAMP_TZ_TYPES | DATE_TYPES  # plus DECIMAL, scale 0


def _is_system_schema(schema_name: str) -> bool:
    """
    Tell whether a schema belongs to the Exasol system.
    Args:
        schema_name: the schema name.
    Returns:
        True for the system catalog and statistics schemas.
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
        filters: the lower-cased 'schemas' set, the 'virtual' schema set, and the 'include' and
            'exclude' pattern lists.
    Returns:
        True if the table is to be synced.
    """
    if filters["schemas"]:
        if schema_name.lower() not in filters["schemas"]:
            return False
    elif _is_system_schema(schema_name) or schema_name.lower() in filters["virtual"]:
        return False
    is_included = not filters["include"] or _is_table_listed(
        filters["include"], schema_name, table_name
    )
    is_excluded = bool(filters["exclude"]) and _is_table_listed(
        filters["exclude"], schema_name, table_name
    )
    return is_included and not is_excluded


def _select_tables(session: ExasolSession, configuration: dict) -> list:
    """
    List the tables to sync, as sorted (schema, table) pairs.
    Exasol: EXA_ALL_TABLES lists the tables the user can access (views are in EXA_ALL_VIEWS and are
    not synced). Virtual schemas are skipped unless named in `schemas`.
    Args:
        session: the session that runs the catalog queries.
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        A list of (schema name, table name) tuples.
    """
    virtual_rows = fetch_catalog_rows(session, "SELECT SCHEMA_NAME FROM EXA_ALL_VIRTUAL_SCHEMAS")
    filters = {
        "schemas": {name.lower() for name in parse_csv_list(configuration, "schemas")},
        "virtual": {row[0].lower() for row in virtual_rows},
        "include": parse_csv_list(configuration, "include_tables"),
        "exclude": parse_csv_list(configuration, "exclude_tables"),
    }
    catalog_tables = fetch_catalog_rows(
        session, "SELECT TABLE_SCHEMA, TABLE_NAME FROM EXA_ALL_TABLES"
    )
    selected = [
        (schema_name, table_name)
        for schema_name, table_name in catalog_tables
        if _is_table_selected(schema_name, table_name, filters)
    ]
    selected.sort(key=lambda pair: (pair[0].lower(), pair[1].lower()))
    return selected


def _get_base_type(column_type: str) -> str:
    """
    Reduce an Exasol catalog type to its lower-cased base name.
    Exasol: 'TIMESTAMP(3) WITH LOCAL TIME ZONE' -> 'timestamp with local time zone',
    'VARCHAR(100) UTF8' -> 'varchar', 'INTERVAL DAY(2) TO SECOND(3)' -> 'interval day to second'.
    Args:
        column_type: the COLUMN_TYPE value from EXA_ALL_COLUMNS.
    Returns:
        The base type name.
    """
    base = re.sub(r"\([^)]*\)", "", column_type)
    base = re.sub(r"\s+(UTF8|ASCII)$", "", base.strip(), flags=re.IGNORECASE)
    return " ".join(base.lower().split())


def _load_schema_columns(session: ExasolSession, schema_name: str, columns: dict):
    """
    Read the columns of every table in a schema from EXA_ALL_COLUMNS.
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema to read.
        columns: output dict from (schema, table) to the list of column specs; filled in place.
    """
    rows = fetch_catalog_rows(
        session,
        "SELECT COLUMN_TABLE, COLUMN_NAME, COLUMN_TYPE, COLUMN_NUM_PREC, COLUMN_NUM_SCALE, "
        "COLUMN_IS_NULLABLE, COLUMN_MAXSIZE FROM EXA_ALL_COLUMNS "
        f"WHERE COLUMN_SCHEMA = {quote_string(schema_name)} AND COLUMN_OBJECT_TYPE = 'TABLE' "
        "ORDER BY COLUMN_TABLE, COLUMN_ORDINAL_POSITION",
    )
    for table_name, column_name, column_type, precision, scale, nullable, max_size in rows:
        columns.setdefault((schema_name, table_name), []).append(
            {
                "name": column_name,
                "type": _get_base_type(column_type),
                # The full catalog type, e.g. 'TIMESTAMP(9)', used to cast keyset literals
                "sql_type": column_type,
                "precision": precision,
                "scale": scale,
                "nullable": nullable is not False,
                "max_size": max_size or 0,
            }
        )


def _load_schema_primary_keys(
    session: ExasolSession, schema_name: str, primary_keys: dict, disabled_keys: set
):
    """
    Read the primary-key columns of every table in a schema.
    Exasol: disabled primary-key constraints are listed too (CONSTRAINT_ENABLED = FALSE).
    Args:
        session: the session that runs the catalog query.
        schema_name: the schema to read.
        primary_keys: output dict from (schema, table) to its key column names; filled in place.
        disabled_keys: output set of (schema, table) whose key constraint is disabled; filled in
            place.
    """
    rows = fetch_catalog_rows(
        session,
        "SELECT c.CONSTRAINT_TABLE, c.COLUMN_NAME, k.CONSTRAINT_ENABLED "
        "FROM EXA_ALL_CONSTRAINT_COLUMNS c JOIN EXA_ALL_CONSTRAINTS k "
        "ON k.CONSTRAINT_SCHEMA = c.CONSTRAINT_SCHEMA AND k.CONSTRAINT_TABLE = c.CONSTRAINT_TABLE "
        "AND k.CONSTRAINT_NAME = c.CONSTRAINT_NAME "
        f"WHERE c.CONSTRAINT_SCHEMA = {quote_string(schema_name)} "
        "AND c.CONSTRAINT_TYPE = 'PRIMARY KEY' "
        "ORDER BY c.CONSTRAINT_TABLE, c.ORDINAL_POSITION",
    )
    for table_name, column_name, is_enabled in rows:
        primary_keys.setdefault((schema_name, table_name), []).append(column_name)
        if is_enabled is False:
            disabled_keys.add((schema_name, table_name))


def _load_catalog(session: ExasolSession, selected: list) -> dict:
    """
    Read the columns and primary keys of every schema that has a selected table.
    Args:
        session: the session that runs the catalog queries.
        selected: the (schema, table) pairs to sync.
    Returns:
        A dict with 'columns' and 'primary_keys' (both keyed by (schema, table)) and
        'disabled_keys' (a set of (schema, table)).
    """
    catalog = {"columns": {}, "primary_keys": {}, "disabled_keys": set()}
    for schema_name in sorted({pair[0] for pair in selected}):
        _load_schema_columns(session, schema_name, catalog["columns"])
        _load_schema_primary_keys(
            session, schema_name, catalog["primary_keys"], catalog["disabled_keys"]
        )
    return catalog


def _get_destination_name(name: str) -> str:
    """
    Approximate Fivetran's destination naming (lower snake_case, camelCase split, other characters
    replaced by '_'). Used only to detect names that would collide.
    Args:
        name: a source schema, table or column name.
    Returns:
        The approximate destination name.
    """
    name = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name)
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


def _find_colliding_tables(selected: list, columns: dict) -> set:
    """
    Find the tables to skip: tables whose destination names collide with another selected table,
    and tables with two columns whose destination names collide.
    Exasol: quoted identifiers are case-sensitive, so "Orders" and ORDERS can both exist.
    Args:
        selected: the (schema, table) pairs to sync.
        columns: the column specs by (schema, table).
    Returns:
        A set of 'schema.table' names.
    """
    groups = {}
    for schema_name, table_name in selected:
        destination = (_get_destination_name(schema_name), _get_destination_name(table_name))
        groups.setdefault(destination, []).append(f"{schema_name}.{table_name}")
    colliding = {name for names in groups.values() if len(names) > 1 for name in names}
    for schema_name, table_name in selected:
        destination_names = [
            _get_destination_name(column["name"])
            for column in columns.get((schema_name, table_name), [])
        ]
        if len(set(destination_names)) < len(destination_names):
            colliding.add(f"{schema_name}.{table_name}")
    return colliding


def _is_cursor_type(column: dict) -> bool:
    """
    Tell whether a column can be a cursor: a timestamp, a date or a whole-number DECIMAL.
    Args:
        column: the column spec.
    Returns:
        True if the column type can order an incremental sync.
    """
    if column["type"] in __CURSOR_TYPES:
        return True
    return column["type"] in DECIMAL_TYPES and not column["scale"]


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
            f"cursor_overrides: {key}.{column['name']} has type {column['sql_type']}; "
            "a cursor must be a timestamp, date or integer (DECIMAL with scale 0) column"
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
    Choose the rows per fetch and per checkpoint, smaller for wide tables and for tables with very
    wide columns.
    Args:
        columns: the column specs of the table.
    Returns:
        A (fetch rows, checkpoint row cap) tuple.
    """
    if any(column["max_size"] > __LARGE_COLUMN_BYTES for column in columns):
        return __LARGE_FETCH_ROWS, __LARGE_CHECKPOINT_ROW_CAP
    scale = min(1.0, __WIDE_TABLE_COLUMN_COUNT / max(1, len(columns)))
    return (
        max(__MIN_FETCH_ROWS, int(__FETCH_ROWS * scale)),
        max(__MIN_CHECKPOINT_ROW_CAP, int(__CHECKPOINT_ROW_CAP * scale)),
    )


def _build_specs(
    selected: list,
    colliding: set,
    catalog: dict,
    cursor_candidates: list,
    overrides: dict,
    is_verbose: bool,
):
    """
    Build the spec of every table that can be synced.
    Args:
        selected: the (schema, table) pairs to sync.
        colliding: the 'schema.table' names to skip because their destination names collide.
        catalog: the dict built by _load_catalog.
        cursor_candidates: lower-cased candidate cursor names, in order of preference.
        overrides: the parsed cursor_overrides setting.
        is_verbose: whether to log (only the update() run does).
    Returns:
        A (specs, tables without a primary key, tables with an unenforced key) tuple. The last two
        are lists of 'schema.table' names; tables without a primary key are in specs too.
    """
    specs, no_primary_key, unenforced = [], [], []
    for schema_name, table_name in selected:
        key = (schema_name, table_name)
        qualified = f"{schema_name}.{table_name}"
        if qualified in colliding:
            continue
        table_columns = catalog["columns"].get(key, [])
        if not table_columns:
            if is_verbose:
                op.warning(f"{qualified}: no columns found in the catalog; table skipped")
            continue
        primary_key = catalog["primary_keys"].get(key, [])
        if not primary_key:
            # Synced without a key: Fivetran hashes every value into _fivetran_id, so the table
            # is insert-only. See _report_keyless_tables.
            no_primary_key.append(qualified)
        if key in catalog["disabled_keys"]:
            unenforced.append(qualified)
        spec = {
            "schema": schema_name,
            "table": table_name,
            "columns": table_columns,
            "primary_key": primary_key,
        }
        spec["cursor"] = _choose_cursor(spec, cursor_candidates, overrides, is_verbose)
        spec["fetch_rows"], spec["row_cap"] = _get_batch_limits(table_columns)
        specs.append(spec)
    return specs, no_primary_key, unenforced


def _report_keyless_tables(no_primary_key: list, unenforced: list):
    """
    Report tables synced without a primary key, and tables whose key is not enforced.
    Args:
        no_primary_key: 'schema.table' names of the tables that have no primary key.
        unenforced: 'schema.table' names whose primary key comes from a disabled constraint.
    """
    if no_primary_key:
        shown = ", ".join(no_primary_key[:__MAX_LISTED_TABLES])
        hidden_count = len(no_primary_key) - __MAX_LISTED_TABLES
        if hidden_count > 0:
            shown += f" and {hidden_count} more"
        op.warning(
            f"{len(no_primary_key)} tables have no primary key and are synced insert-only: "
            f"{shown}. A changed row arrives as a new row, deleted rows are not removed, and "
            "Fivetran hashes every value of every row, which is slow on large tables."
        )
        log.info(f"Tables synced without a primary key: {', '.join(no_primary_key)}")
    if unenforced:
        log.info(
            "Primary keys taken from disabled (unenforced) constraints; duplicate key values "
            "in the "
            f"source would collapse into one destination row: {', '.join(unenforced)}"
        )


def discover(session: ExasolSession, configuration: dict, is_verbose: bool = True) -> list:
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
        'fetch_rows' and 'row_cap'.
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
        selected_names = {
            f"{schema_name}.{table_name}".lower() for schema_name, table_name in selected
        }
        for name in overrides:
            if name not in selected_names:
                op.warning(
                    f"cursor_overrides names {name}, which is not among the tables being synced"
                )

    catalog = _load_catalog(session, selected)
    colliding = _find_colliding_tables(selected, catalog["columns"])
    if is_verbose and colliding:
        names = ", ".join(sorted(colliding)[:__MAX_LISTED_TABLES])
        op.warning(
            f"{len(colliding)} tables skipped because their table or column names differ only in "
            f"case or punctuation and would be merged in the destination: {names}. "
            "Exclude one of each pair with exclude_tables, or rename the columns."
        )

    specs, no_primary_key, unenforced = _build_specs(
        selected, colliding, catalog, cursor_candidates, overrides, is_verbose
    )
    if is_verbose:
        _report_keyless_tables(no_primary_key, unenforced)
    return specs
