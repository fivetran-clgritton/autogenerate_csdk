"""Verify one connector: every table it syncs, source against Snowflake.

For each source table the runner finds the destination table, maps the columns, compares counts and
(for tables up to `max_rows`) every row, and records PASS / FAIL / WARN / SKIP with the evidence.

Cases that are not connector defects are reported as notes or WARN, not FAIL:
- an empty table (Fivetran creates no data columns for it),
- a column that is NULL in every source row (Fivetran creates no column for it),
- names that collide once Fivetran has converted them (only one value can be kept; not compared).

A table with no primary key is compared as a set of whole rows (compare.compare_keyless).
"""

from collections import defaultdict
from dataclasses import dataclass, field

from .compare import TableData, compare_keyless, compare_rows
from .naming import destination_schema, fivetran_name, fuzzy_key
from .typecheck import DELIVERED_AS_TEXT, MISMATCH, NOT_CHECKED, check_table

PASS, FAIL, WARN, SKIP = "PASS", "FAIL", "WARN", "SKIP"
DEFAULT_MAX_ROWS = 1_000_000

# Source column types stored in 4 bytes. Snowflake keeps them as 8-byte floats, so a value such as
# 3.1415927 comes back as 3.14159274101257; they are compared at single precision.
SINGLE_PRECISION_TYPES = {"real", "float4"}
SINGLE_PRECISION_BY_CONNECTOR = {"cubrid": {"float"}}


@dataclass
class TableResult:
    name: str
    destination: str = ""
    status: str = PASS
    source_count: int = None
    destination_count: int = None
    mode: str = ""
    notes: list = field(default_factory=list)
    differences: object = None

    def fail(self, note: str):
        self.status = FAIL
        self.notes.append(note)

    def warn(self, note: str):
        if self.status == PASS:
            self.status = WARN
        self.notes.append(note)


@dataclass
class ConnectorResult:
    connector: str
    tables: list = field(default_factory=list)
    notes: list = field(default_factory=list)
    error: str = ""  # set when the connector could not be verified at all

    @property
    def failed(self) -> int:
        return sum(1 for t in self.tables if t.status == FAIL) + (1 if self.error else 0)


def _find(wanted: str, candidates, notes: list, label: str):
    """Exact match first, then ignoring case and underscores. Returns the match or None."""
    candidates = list(candidates)
    if wanted in candidates:
        return wanted
    loose = [c for c in candidates if fuzzy_key(c) == fuzzy_key(wanted)]
    if len(loose) == 1:
        notes.append(
            f"{label} {wanted} matched {loose[0]} by loose name match (naming rule differs)"
        )
        return loose[0]
    return None


def _ignored(ignore: set, table_key: str, column: str = None) -> bool:
    key = f"{table_key}.{column}".lower() if column else table_key.lower()
    return key in ignore


def verify_connector(
    name, connection_schema, source, snowflake, schema_pattern, options=None
) -> ConnectorResult:
    """Compare every table `source` syncs with the Snowflake tables of `connection_schema`.

    `source` offers tables(), count(table), rows(table, columns), inventory() and optionally
    column_types(table); `snowflake` offers catalog(pattern), count(schema, table, has_deleted_flag)
    and read(schema, table, columns).
    """
    options = options or {}
    max_rows = options.get("max_rows", DEFAULT_MAX_ROWS)
    sample = options.get("sample", 10)
    ignore = {s.lower() for s in options.get("ignore", [])}
    declared = {s.lower() for s in options.get("single_precision", [])}
    accept_types = {k.lower(): v for k, v in options.get("accept_types", {}).items()}
    result = ConnectorResult(name)

    catalog = snowflake.catalog(schema_pattern)
    used = set()
    source_tables = source.tables()
    schemas = {s for s, _ in catalog}

    # Where does each source table land in Snowflake?
    placed = []  # (source table, outcome, destination (schema, table) or None)
    for table in source_tables:
        outcome = TableResult(table.key)
        result.tables.append(outcome)
        if _ignored(ignore, table.key):
            outcome.status, outcome.mode = SKIP, "ignored"
            outcome.notes.append("ignored by the config")
            continue
        wanted_schema = destination_schema(connection_schema, table.schema)
        schema = _find(wanted_schema, schemas, outcome.notes, "schema")
        in_schema = [t for s, t in catalog if s == schema] if schema else []
        dest_table = (
            _find(fivetran_name(table.table), in_schema, outcome.notes, "table")
            if schema
            else None
        )
        if dest_table is None:
            outcome.fail(f"no table {wanted_schema}.{fivetran_name(table.table)} in Snowflake")
            continue
        used.add((schema, dest_table))
        outcome.destination = f"{schema}.{dest_table}"
        placed.append((table, outcome, (schema, dest_table)))

    sharing = defaultdict(list)
    for table, _, target in placed:
        sharing[target].append(table.key)

    for table, outcome, target in placed:
        if len(sharing[target]) > 1:
            outcome.status, outcome.mode = WARN, "collision"
            outcome.notes.append(
                f"name collision: {', '.join(sharing[target])} all become {outcome.destination} "
                "in Snowflake, which can hold only one of them; not compared"
            )
            continue
        try:
            _verify_table(
                table,
                source,
                snowflake,
                target,
                catalog[target],
                outcome,
                ignore,
                max_rows,
                sample,
                name,
                declared,
                accept_types,
            )
        except Exception as error:  # one broken table must not hide the results of the others
            outcome.fail(f"error while comparing: {type(error).__name__}: {str(error)[:300]}")

    synced = {t.key for t in source_tables}
    for pair in source.inventory() or []:
        key = f"{pair[0]}.{pair[1]}"
        if key not in synced and not _ignored(ignore, key):
            outcome = TableResult(key, status=WARN, mode="not synced")
            outcome.notes.append(
                "exists in the source but the connector does not sync it "
                "(no primary key, a filter, or a skip)"
            )
            result.tables.append(outcome)
    for schema, table in sorted(set(catalog) - used):
        outcome = TableResult(
            f"(snowflake only) {schema}.{table}",
            destination=f"{schema}.{table}",
            status=WARN,
            mode="extra",
        )
        outcome.notes.append(
            "in Snowflake but no source table maps to it "
            "(leftover from an earlier load, or a naming mismatch)"
        )
        result.tables.append(outcome)
    return result


def _single_precision(connector: str, source, table) -> set:
    """Source columns whose catalog type is single precision (others come from the config)."""
    if not hasattr(source, "column_types"):
        return set()
    types = SINGLE_PRECISION_TYPES | SINGLE_PRECISION_BY_CONNECTOR.get(connector, set())
    return {c for c, t in source.column_types(table).items() if str(t).lower() in types}


def _map_columns(table, dest_names, outcome, ignore):
    """Source column -> destination column, the source columns with no destination, and collisions."""
    column_map, missing = {}, []
    for column in table.columns:
        if _ignored(ignore, table.key, column):
            continue
        found = _find(fivetran_name(column), dest_names, outcome.notes, f"column {column} ->")
        if found is None:
            missing.append(column)
        else:
            column_map[column] = found
    groups = defaultdict(list)
    for column, dest in column_map.items():
        groups[dest].append(column)
    for dest, columns in groups.items():
        if len(columns) > 1:
            outcome.warn(
                f"name collision: columns {', '.join(columns)} all become {dest} in Snowflake, "
                "which can hold only one of them; these columns were not compared"
            )
            for column in columns:
                del column_map[column]
    return column_map, missing


def _check_types(table, source, column_map, kinds, outcome, accept_types):
    """Compare each column's source type with the kind of the Snowflake column (typecheck.py)."""
    if not hasattr(source, "column_types"):
        return
    accepted = {
        c: accept_types[f"{table.key}.{c}".lower()]
        for c in column_map
        if f"{table.key}.{c}".lower() in accept_types
    }
    unchecked = []
    for column, source_type, kind, finding in check_table(
        source.column_types(table), column_map, kinds, accepted
    ):
        text = f"type: {column} is {source_type} in the source and {kind} in Snowflake"
        if finding == MISMATCH:
            outcome.fail(text)
        elif finding == DELIVERED_AS_TEXT:
            outcome.warn(text + " (delivered as text)")
        elif finding == NOT_CHECKED:
            unchecked.append(f"{column} ({source_type})")
    if unchecked:
        outcome.notes.append("type: not checked, type not recognised: " + ", ".join(unchecked))


def _verify_table(
    table,
    source,
    snowflake,
    target,
    dest_columns,
    outcome,
    ignore,
    max_rows,
    sample,
    connector,
    declared=frozenset(),
    accept_types=None,
):
    schema, dest_table = target
    dest_names = [c for c, _ in dest_columns]
    kinds = dict(dest_columns)
    has_flag = "_FIVETRAN_DELETED" in dest_names

    outcome.source_count = source.count(table)
    outcome.destination_count = snowflake.count(schema, dest_table, has_flag)
    keyless = not table.primary_key
    # A keyless table is insert-only and exact duplicates merge, so the counts differ legitimately;
    # its rows are compared as a set below.
    if not keyless and outcome.source_count != outcome.destination_count:
        outcome.fail(
            f"row count differs: source {outcome.source_count}, Snowflake {outcome.destination_count}"
        )
    if outcome.source_count == 0 and outcome.destination_count == 0:
        outcome.mode = "empty"
        outcome.notes.append("empty table: nothing to compare (Fivetran creates no data columns)")
        return

    column_map, missing = _map_columns(table, dest_names, outcome, ignore)
    pk_missing = [k for k in table.primary_key if k not in column_map]
    if pk_missing:
        outcome.fail(
            f"primary key column(s) {pk_missing} cannot be mapped; rows were not compared"
        )
        return

    _check_types(table, source, column_map, kinds, outcome, accept_types or {})

    if max(outcome.source_count, outcome.destination_count) > max_rows:
        outcome.mode = "counts"
        for column in missing:
            outcome.fail(f"column {column} is missing in Snowflake")
        outcome.warn(
            f"rows not compared: more than {max_rows} rows (raise max_rows to compare them)"
        )
        return
    selected = list(column_map) + missing
    source_rows = source.rows(table, selected)
    if source_rows is None:
        outcome.mode = "counts"
        for column in missing:
            outcome.fail(f"column {column} is missing in Snowflake")
        outcome.warn("rows not compared: the source dump holds no rows for this table")
        return
    outcome.mode = "rows"

    for column in missing:
        position = selected.index(column)
        if all(row[position] is None for row in source_rows):
            outcome.warn(
                f"column {column} is NULL in every source row; Fivetran creates no column for it"
            )
        else:
            outcome.fail(f"column {column} is missing in Snowflake")

    singles = _single_precision(connector, source, table)
    singles |= {c for c in table.columns if f"{table.key}.{c}".lower() in declared}
    for column in singles & set(column_map):
        if kinds.get(column_map[column]) == "float":
            kinds = {**kinds, column_map[column]: "float32"}
    positions = [selected.index(c) for c in column_map]
    projected = [tuple(row[p] for p in positions) for row in source_rows]

    dest_order = list(column_map.values()) + (["_FIVETRAN_DELETED"] if has_flag else [])
    source_data = TableData(list(column_map.values()), projected, kinds)
    destination_data = TableData(
        dest_order, snowflake.read(schema, dest_table, dest_order), kinds
    )
    if keyless:
        differences = compare_keyless(source_data, destination_data, sample)
        outcome.mode = "rows (no primary key)"
        outcome.notes.append(
            f"no primary key: compared as a set of rows; {differences.source_rows} source rows are "
            f"{differences.source_distinct} distinct (Fivetran merges exact duplicates), "
            f"{differences.destination_rows} rows in Snowflake"
        )
        if differences.extra_count:
            outcome.warn(
                f"{differences.extra_count} rows are in Snowflake but not in the source (insert-only "
                "tables keep the old version of a changed or deleted row)"
            )
        if differences.missing_count or differences.duplicate_count:
            outcome.fail(
                f"{differences.missing_count} source rows missing in Snowflake, "
                f"{differences.duplicate_count} rows duplicated in Snowflake"
            )
        outcome.differences = differences
        return
    differences = compare_rows(
        source_data,
        destination_data,
        [column_map[k] for k in table.primary_key],
        sample,
    )
    outcome.differences = differences
    if differences.deleted_in_destination:
        outcome.notes.append(
            f"{differences.deleted_in_destination} rows are flagged _FIVETRAN_DELETED in "
            "Snowflake and were not compared"
        )
    if not differences.ok:
        outcome.fail(
            f"{differences.missing_count} rows missing in Snowflake, {differences.extra_count} "
            f"extra, {differences.changed_count} with different values, "
            f"{differences.duplicate_count} duplicate keys"
        )
