"""Compare one source table with its Snowflake table, row by row.

Rows are matched on the primary key; a table without one is compared as a set of whole rows
(compare_keyless). Each value is turned into a canonical text (see canon.py) by the kind of the
Snowflake column, so only real differences are reported.
"""

from dataclasses import dataclass, field

from .canon import canon

DEFAULT_SAMPLE = 10
FIVETRAN_COLUMNS = {"_FIVETRAN_SYNCED", "_FIVETRAN_DELETED", "_FIVETRAN_ID"}


@dataclass
class TableData:
    """Rows of one table, in a fixed column order. `rows` is any iterable of tuples."""

    columns: list
    rows: object
    kinds: dict = field(default_factory=dict)


@dataclass
class RowDifferences:
    source_rows: int = 0
    destination_rows: int = 0
    deleted_in_destination: int = 0
    missing_in_destination: list = field(default_factory=list)
    extra_in_destination: list = field(default_factory=list)
    changed: list = field(default_factory=list)
    duplicate_keys_in_destination: list = field(default_factory=list)
    missing_count: int = 0
    extra_count: int = 0
    changed_count: int = 0
    duplicate_count: int = 0
    columns_compared: list = field(default_factory=list)
    column_difference_counts: dict = field(default_factory=dict)
    keyless: bool = False  # a table without a primary key, compared as a set of rows
    source_distinct: int = 0  # keyless only: source rows after exact duplicates are merged

    @property
    def ok(self) -> bool:
        if self.keyless:
            # An insert-only table keeps the old version of an updated or deleted row, so rows that
            # are only in Snowflake are reported (extra_count) but are not a failure.
            return not (self.missing_count or self.duplicate_count)
        return not (
            self.missing_count or self.extra_count or self.changed_count or self.duplicate_count
        )


def _key(values: tuple, positions: list, kinds: list) -> tuple:
    return tuple(canon(values[p], k) for p, k in zip(positions, kinds))


def compare_rows(
    source: TableData, destination: TableData, primary_key: list, sample: int = DEFAULT_SAMPLE
) -> RowDifferences:
    """Compare rows of a source table and a destination table.

    Both TableData objects use destination column names (upper case). `primary_key` names the key
    columns. Columns present on only one side are left out of the comparison (the caller reports
    them). Destination rows flagged _FIVETRAN_DELETED are counted but not compared.
    """
    result = RowDifferences()
    shared = [c for c in source.columns if c in destination.columns and c not in FIVETRAN_COLUMNS]
    result.columns_compared = shared
    kinds = {c: destination.kinds.get(c, "text") for c in shared}
    src_pos = {c: source.columns.index(c) for c in shared}
    dst_pos = {c: destination.columns.index(c) for c in shared}
    key_columns = [c for c in primary_key if c in shared]
    if not key_columns:
        raise ValueError("no primary key column is present on both sides")
    value_columns = [c for c in shared if c not in key_columns]
    deleted_pos = (
        destination.columns.index("_FIVETRAN_DELETED")
        if "_FIVETRAN_DELETED" in destination.columns
        else None
    )

    destination_rows = {}
    for row in destination.rows:
        if deleted_pos is not None and row[deleted_pos] in (True, "true", "TRUE", 1):
            result.deleted_in_destination += 1
            continue
        result.destination_rows += 1
        key = _key(row, [dst_pos[c] for c in key_columns], [kinds[c] for c in key_columns])
        if key in destination_rows:
            result.duplicate_count += 1
            if len(result.duplicate_keys_in_destination) < sample:
                result.duplicate_keys_in_destination.append(key)
            continue
        destination_rows[key] = tuple(canon(row[dst_pos[c]], kinds[c]) for c in value_columns)

    counts = {c: 0 for c in value_columns}
    for row in source.rows:
        result.source_rows += 1
        key = _key(row, [src_pos[c] for c in key_columns], [kinds[c] for c in key_columns])
        found = destination_rows.pop(key, None)
        if found is None:
            result.missing_count += 1
            if len(result.missing_in_destination) < sample:
                result.missing_in_destination.append(key)
            continue
        mine = tuple(canon(row[src_pos[c]], kinds[c]) for c in value_columns)
        if mine != found:
            result.changed_count += 1
            differing = [(c, a, b) for c, a, b in zip(value_columns, mine, found) if a != b]
            for column, _, _ in differing:
                counts[column] += 1
            if len(result.changed) < sample:
                result.changed.append((key, differing))

    result.extra_count = len(destination_rows)
    result.extra_in_destination = list(destination_rows)[:sample]
    result.column_difference_counts = {c: n for c, n in counts.items() if n}
    return result


def compare_keyless(
    source: TableData, destination: TableData, sample: int = DEFAULT_SAMPLE
) -> RowDifferences:
    """Compare a table that has no primary key, as a set of rows.

    Fivetran adds `_fivetran_id`, a hash of all the values, so exact duplicate source rows become one
    destination row and a changed row arrives as a new row. So the check is: every distinct source
    row is in Snowflake (else `missing`), no row is in Snowflake twice (else `duplicate`). Rows only
    in Snowflake are counted as `extra` but do not fail the table (old versions of changed or deleted
    rows stay there). Rows flagged _FIVETRAN_DELETED are counted but not compared.
    """
    result = RowDifferences(keyless=True)
    shared = [c for c in source.columns if c in destination.columns and c not in FIVETRAN_COLUMNS]
    result.columns_compared = shared
    kinds = [destination.kinds.get(c, "text") for c in shared]
    src_pos = [source.columns.index(c) for c in shared]
    dst_pos = [destination.columns.index(c) for c in shared]
    deleted_pos = (
        destination.columns.index("_FIVETRAN_DELETED")
        if "_FIVETRAN_DELETED" in destination.columns
        else None
    )

    def whole_row(row, positions):
        return tuple(canon(row[p], k) for p, k in zip(positions, kinds))

    in_destination = {}
    for row in destination.rows:
        if deleted_pos is not None and row[deleted_pos] in (True, "true", "TRUE", 1):
            result.deleted_in_destination += 1
            continue
        result.destination_rows += 1
        key = whole_row(row, dst_pos)
        if key in in_destination:
            result.duplicate_count += 1
            if len(result.duplicate_keys_in_destination) < sample:
                result.duplicate_keys_in_destination.append(key)
        in_destination[key] = True

    seen = set()
    for row in source.rows:
        result.source_rows += 1
        key = whole_row(row, src_pos)
        if key in seen:
            continue
        seen.add(key)
        if key not in in_destination:
            result.missing_count += 1
            if len(result.missing_in_destination) < sample:
                result.missing_in_destination.append(key)
    result.source_distinct = len(seen)
    extra = [k for k in in_destination if k not in seen]
    result.extra_count = len(extra)
    result.extra_in_destination = extra[:sample]
    return result
