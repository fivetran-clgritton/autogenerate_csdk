# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Reading tables in keyset batches, and the incremental and full-reload sync strategies."""

# For the checkpoint interval
import time

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For opening sessions and running queries
from connection import H2Session, close_statement, query, start_query

# For the constants shared by more than one module
from constants import BINARY_TYPES, JDBC_FIRST_INDEX, ROW_ID_COLUMN

# For building SQL text and quoting identifiers
from sql_builder import (
    build_keyset_condition,
    build_param,
    build_param_expr,
    get_table_key,
    get_table_ref,
    quote_column,
    quote_identifier,
)

# For mapping column types and converting values
from type_conversion import convert_row, get_converter

# The SDK buffers upserted rows in memory until the next checkpoint flushes them, so checkpoint on
# whichever comes first: __CHECKPOINT_INTERVAL_SECONDS or the row cap. Measured with a test
# connector (2M rows): one checkpoint at the end peaked at 3.5 GB, every 60 s at 1.4 GB, every 10k
# rows at 290 MB.
__CHECKPOINT_INTERVAL_SECONDS = 60
__PROGRESS_LOG_EVERY_ROWS = 250_000


def _find_column(spec: dict, name: str) -> dict:
    """
    Look up a column spec by its exact name.
    Args:
        spec: the table spec built by discover.
        name: the column name.
    Returns:
        The column spec.
    """
    return next(column for column in spec["columns"] if column["name"] == name)


def _build_row_layout(spec: dict) -> dict:
    """
    Work out, once per read, what is needed to select, fetch and convert the rows of a table.
    Args:
        spec: the table spec built by discover.
    Returns:
        A dict with 'order_columns' (the primary-key column specs, or the row id _ROWID_ when the
        table has no primary key), 'names', 'converters', 'is_binary' (per selected value),
        'key_positions' and 'key_is_binary' (per order column).
    """
    columns = spec["columns"]
    if spec["primary_key"]:
        order_columns = [_find_column(spec, name) for name in spec["primary_key"]]
    else:
        order_columns = [ROW_ID_COLUMN]
    names = [column["name"] for column in columns]
    is_binary = [column["type"] in BINARY_TYPES for column in columns]
    # The row id is not one of the columns: it is selected after them, only for the keyset
    # position, and convert_row ignores it.
    key_positions = [
        len(names) if column.get("is_row_id") else names.index(column["name"])
        for column in order_columns
    ]
    return {
        "order_columns": order_columns,
        "names": names,
        "converters": [get_converter(column) for column in columns],
        "is_binary": is_binary + [False] * sum(1 for c in order_columns if c.get("is_row_id")),
        "key_positions": key_positions,
        "key_is_binary": [column["type"] in BINARY_TYPES for column in order_columns],
    }


def _build_batch_query(
    spec: dict, layout: dict, conditions: list, params: list, after, hint: str
) -> tuple:
    """
    Build the query of one batch: the table's columns in primary-key order, at most batch_size
        rows.
    Args:
        spec: the table spec built by discover.
        layout: the dict built by _build_row_layout.
        conditions: SQL conditions that always apply.
        params: the parameters of those conditions.
        after: the keyset position to continue after, or None to start at the beginning.
        hint: the USE INDEX hint text, or an empty string.
    Returns:
        A (SQL text, list of parameters) tuple.
    """
    where = list(conditions)
    query_params = list(params)
    if after is not None:
        where.append(build_keyset_condition(layout["order_columns"], after, query_params))
    select_items = [quote_identifier(name) for name in layout["names"]]
    select_items += [
        column["name"] for column in layout["order_columns"] if column.get("is_row_id")
    ]
    select_list = ", ".join(select_items)
    sql = f"SELECT {select_list} FROM {get_table_ref(spec)}{hint}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    order_by = ", ".join(quote_column(column) for column in layout["order_columns"])
    return f"{sql} ORDER BY {order_by} LIMIT {spec['batch_size']}", query_params


def _fetch_rows(result, is_binary: list) -> list:
    """
    Read every row of a result set.
    H2: one getString per value (or getBytes for binary columns). getString returns the
    SQL-standard text of every type and None for NULL, so no wasNull() calls are needed.
    Args:
        result: a java.sql.ResultSet.
        is_binary: per column, whether to read it with getBytes.
    Returns:
        A list of rows, each a list of str, bytes or None values.
    """
    get_string, get_bytes, next_row = result.getString, result.getBytes, result.next
    rows = []
    while next_row():
        row = []
        for index, is_binary_column in enumerate(is_binary, JDBC_FIRST_INDEX):
            if is_binary_column:
                value = get_bytes(index)
                row.append(None if value is None else bytes(value))
            else:
                row.append(get_string(index))
        rows.append(row)
    return rows


def _read_batch(session: H2Session, sql: str, params: list, fetch_size: int, layout: dict):
    """
    Run one batch query and convert its rows.
    Keyset values are kept as H2's own text (hex for binary), which is exact (e.g. nanosecond
    timestamps) and JSON-serialisable for the state.
    Args:
        session: the session that runs the query. Starting the query is retried (see start_query);
            fetching is not, so a batch is never delivered twice.
        sql: the batch query.
        params: its parameters.
        fetch_size: rows per network round trip.
        layout: the dict built by _build_row_layout.
    Returns:
        A list of (record dict, keyset position list) tuples.
    """
    statement, result = start_query(session, sql, params, fetch_size)
    try:
        rows = _fetch_rows(result, layout["is_binary"])
    finally:
        close_statement(statement)
    batch = []
    for row in rows:
        record = convert_row(layout["names"], layout["converters"], row)
        position = [
            row[key_position].hex() if is_binary else row[key_position]
            for key_position, is_binary in zip(layout["key_positions"], layout["key_is_binary"])
        ]
        batch.append((record, position))
    return batch


def _read_rows(
    session: H2Session, spec: dict, conditions: list, params: list, after, index: str = None
):
    """
    Yield (record, primary-key position) in primary-key order, one bounded query per batch.
    H2: `index` names the index H2 must use (USE INDEX). The default is the primary-key index,
    which H2 reads in order and stops after LIMIT rows. Left to itself, H2 picks an index on a
    filtered column whenever one exists, however many rows match, and then sorts every match on
    each batch.
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        conditions: SQL conditions that always apply.
        params: the parameters of those conditions.
        after: the primary-key position to start after, or None to start at the beginning.
        index: the name of the index to use, or None for the primary-key index.
    Yields:
        (record dict, list of primary-key values as text) tuples.
    Raises:
        RuntimeError: if a query cannot be started, or the position does not advance between
            batches.
    """
    index = index or spec["pk_index"]
    hint = f" USE INDEX ({quote_identifier(index)})" if index else ""
    layout = _build_row_layout(spec)
    while True:
        sql, query_params = _build_batch_query(spec, layout, conditions, params, after, hint)
        batch = _read_batch(session, sql, query_params, spec["fetch_size"], layout)
        yield from batch
        if len(batch) < spec["batch_size"]:
            return
        # The next batch starts after the last row of this one. Fail rather than loop if it would
        # not move.
        position = batch[-1][1]
        if position == after:
            raise RuntimeError(
                f"{get_table_key(spec)}: keyset position did not advance between batches; "
                "stopping to avoid re-reading the same rows"
            )
        after = position


def _is_checkpoint_due(rows_since_checkpoint: int, row_cap: int, last_checkpoint_time: float):
    """
    Tell whether to checkpoint: the row cap is reached or the time interval has elapsed.
    Args:
        rows_since_checkpoint: rows upserted since the last checkpoint.
        row_cap: the most rows between checkpoints for this table.
        last_checkpoint_time: time.monotonic() at the last checkpoint.
    Returns:
        True if a checkpoint is due.
    """
    is_row_cap_reached = rows_since_checkpoint >= row_cap
    is_interval_elapsed = time.monotonic() - last_checkpoint_time >= __CHECKPOINT_INTERVAL_SECONDS
    return is_row_cap_reached or is_interval_elapsed


def _upsert_rows(
    rows,
    spec: dict,
    state: dict,
    table_state: dict = None,
    null_cursor_name: str = None,
    progress_suffix: str = "",
) -> tuple:
    """
    Upsert rows from _read_rows, checkpointing on a row cap or a time interval, whichever comes
    first, and logging progress every __PROGRESS_LOG_EVERY_ROWS rows. The caller makes the final
    checkpoint, after it has updated the table state.
    Args:
        rows: an iterator of (record, primary-key position) tuples.
        spec: the table spec built by discover.
        state: the connector state, saved by each checkpoint.
        table_state: the table's state; its 'after' position is kept up to date when given.
        null_cursor_name: the cursor column whose NULL values are counted, or None.
        progress_suffix: text added to the progress log message.
    Returns:
        A (rows upserted, rows whose cursor is NULL) tuple.
    """
    rows_since_checkpoint = 0
    last_checkpoint_time = time.monotonic()
    total = null_cursor_count = 0
    for record, position in rows:
        # Upsert: insert the row, or update it when its primary key already exists
        op.upsert(table=spec["table"], data=record, schema=spec["schema"])
        if null_cursor_name is not None and record[null_cursor_name] is None:
            null_cursor_count += 1
        if table_state is not None:
            table_state["after"] = position
        total += 1
        rows_since_checkpoint += 1
        if total % __PROGRESS_LOG_EVERY_ROWS == 0:
            log.info(f"{get_table_key(spec)}: {total:,} rows synced{progress_suffix}")
        if _is_checkpoint_due(rows_since_checkpoint, spec["row_cap"], last_checkpoint_time):
            # Checkpoint: save the state so a failed sync resumes here, and flush buffered rows
            op.checkpoint(state=state)
            rows_since_checkpoint = 0
            last_checkpoint_time = time.monotonic()
    return total, null_cursor_count


def _has_strategy_changed(previous: dict, mode: str, cursor_name) -> bool:
    """
    Tell whether a table's sync mode or cursor column differs from the saved state.
    Args:
        previous: the saved table state.
        mode: 'incremental' or 'full'.
        cursor_name: the cursor column name, or None.
    Returns:
        True if the saved state belongs to another strategy.
    """
    return previous.get("mode") != mode or previous.get("cursor_column") != cursor_name


def _report_column_changes(key: str, mode: str, known_columns: list, column_names: list):
    """
    Log columns that were added to or dropped from the source since the last sync.
    Args:
        key: the 'schema.table' name.
        mode: 'incremental' or 'full'.
        known_columns: the column names saved in state.
        column_names: the current column names.
    """
    known = set(known_columns)
    added = [name for name in column_names if name not in known]
    dropped = sorted(known - set(column_names))
    if added and known:
        if mode == "incremental":
            op.warning(
                f"{key}: new columns {', '.join(added)}. Existing rows get values for them only "
                "when they next change; re-sync the table to backfill."
            )
        else:
            log.info(f"{key}: new columns {', '.join(added)}")
    if dropped:
        log.info(
            f"{key}: columns no longer in the source: {', '.join(dropped)} "
            "(kept in the destination; NULL in rows synced from now on)"
        )


def _prepare_table_state(spec: dict, previous):
    """
    Build the state for one table, reset when its strategy or cursor column changes, and report
    column drift.
    Args:
        spec: the table spec built by discover.
        previous: the table state saved by the last sync, or None.
    Returns:
        The table state dict to use for this sync.
    """
    key = get_table_key(spec)
    mode = "incremental" if spec["cursor"] else "full"
    cursor_name = spec["cursor"]["name"] if spec["cursor"] else None
    column_names = sorted(column["name"] for column in spec["columns"])

    if previous and _has_strategy_changed(previous, mode, cursor_name):
        log.warning(
            f"{key}: sync strategy changed from {previous.get('mode')} "
            f"({previous.get('cursor_column')}) to {mode} ({cursor_name}); "
            "syncing this table from the beginning"
        )
        previous = None

    if previous:
        _report_column_changes(key, mode, previous.get("columns", []), column_names)
        table_state = previous
    else:
        table_state = {"mode": mode}
        if cursor_name:
            table_state["cursor_column"] = cursor_name
    table_state["columns"] = column_names
    return table_state


def _read_high_water(session: H2Session, spec: dict, lower):
    """
    Read the cursor's current maximum, the high-water mark of the pass that is starting.
    Args:
        session: the session that runs the query.
        spec: the table spec built by discover.
        lower: the previous high-water mark, or None on the first sync.
    Returns:
        The maximum as text, or None if no row qualifies.
    """
    cursor = spec["cursor"]
    quoted_cursor = quote_identifier(cursor["name"])
    sql = f"SELECT MAX({quoted_cursor}) FROM {get_table_ref(spec)}"
    params = []
    if lower is not None:
        sql += f" WHERE {quoted_cursor} >= {build_param_expr(cursor)}"
        params.append(build_param(cursor, lower))
    return query(session, sql, params)[0][0]


def _start_incremental_pass(session: H2Session, spec: dict, table_state: dict):
    """
    Start an incremental pass, or pick one up that was interrupted.
    State during a pass: `cursor` is the lower bound (the previous pass's high-water mark, absent
    on the first sync), `high_water` the cursor's maximum taken when this pass started, and `after`
    the last primary key delivered. A resumed pass keeps `cursor` and `high_water` and continues
    after `after`.
    Args:
        session: the session that runs the query.
        spec: the table spec built by discover.
        table_state: the table's state; updated in place.
    Returns:
        The primary-key position to resume after, or None to start at the beginning.
    """
    key = get_table_key(spec)
    cursor_name = spec["cursor"]["name"]
    lower = table_state.get("cursor")
    after = table_state.get("after")
    if after is not None and "high_water" in table_state:
        # Log only the cursor values: primary-key values can be personal data.
        bound = f"{cursor_name} >= {lower}" if lower is not None else "initial sync"
        log.info(
            f"{key}: resuming incremental sync ({bound}, high-water mark "
            f"{table_state['high_water']})"
        )
        return after
    table_state.pop("after", None)
    table_state["high_water"] = _read_high_water(session, spec, lower)
    origin = f" from {lower}" if lower is not None else " (initial)"
    log.info(
        f"{key}: incremental sync on {cursor_name}{origin}; "
        f"high-water mark {table_state['high_water']}"
    )
    return None


def _plan_incremental_read(session: H2Session, spec: dict, lower) -> tuple:
    """
    Decide how to select the rows of an incremental pass: the conditions, the index and whether
    rows with a NULL cursor need a pass of their own.
    Args:
        session: the session that runs the COUNT query that picks the index.
        spec: the table spec built by discover.
        lower: the previous high-water mark, or None on the first sync.
    Returns:
        A (conditions, params, index name or None, is_null_pass) tuple.
    """
    if lower is None:
        # On the first sync there is no condition: every row is read, including NULL cursors.
        return [], [], None, False
    cursor = spec["cursor"]
    quoted_cursor = quote_identifier(cursor["name"])
    index, is_null_pass = None, False
    # >= (not >) so rows at the previous high-water mark are read again, including rows written at
    # that value after it was taken. Re-reads are harmless: upserts are keyed on the primary key.
    condition = f"{quoted_cursor} >= {build_param_expr(cursor)}"
    params = [build_param(cursor, lower)]
    if spec["cursor_index"]:
        index = _choose_index(session, spec, condition, params, f"{cursor['name']} >= {lower}")
        # Rows with a NULL cursor are read in their own pass, which can also use the index
        is_null_pass = cursor["nullable"]
    elif cursor["nullable"]:
        # Rows with a NULL cursor can never be selected by the cursor, so they are re-sent every
        # sync. Without a cursor index this pass scans the whole table anyway, so read them here.
        condition = f"({condition} OR {quoted_cursor} IS NULL)"
    return [condition], params, index, is_null_pass


def _finish_incremental_pass(table_state: dict):
    """
    Finish an incremental pass: the high-water mark becomes the lower bound of the next sync.
    Args:
        table_state: the table's state; updated in place.
    """
    table_state.pop("after", None)
    high_water = table_state.pop("high_water", None)
    if high_water is not None:
        table_state["cursor"] = high_water


def _sync_incremental(session: H2Session, spec: dict, table_state: dict, state: dict):
    """
    Sync a table that has a cursor column: one pass in primary-key order over rows with
    cursor >= the previous high-water mark, then the rows with a NULL cursor.
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        table_state: the table's state; updated in place.
        state: the connector state, saved by each checkpoint.
    """
    cursor_name = spec["cursor"]["name"]
    after = _start_incremental_pass(session, spec, table_state)
    conditions, params, index, is_null_pass = _plan_incremental_read(
        session, spec, table_state.get("cursor")
    )
    rows = _read_rows(session, spec, conditions, params, after, index)
    total, null_cursor_count = _upsert_rows(
        rows, spec, state, table_state, null_cursor_name=cursor_name
    )
    _finish_incremental_pass(table_state)
    # Save the state so a failed or interrupted sync resumes from this point, not from the start.
    # Learn more about checkpointing: https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets
    op.checkpoint(state=state)
    detail = (
        f" ({null_cursor_count:,} with NULL {cursor_name}, re-sent every sync)"
        if null_cursor_count
        else ""
    )
    log.info(
        f"{get_table_key(spec)}: {total:,} rows synced{detail}; "
        f"next sync reads {cursor_name} >= {table_state.get('cursor')}"
    )
    if is_null_pass:
        _sync_null_cursor_rows(session, spec, state)


def _choose_index(session: H2Session, spec: dict, condition: str, params: list, label: str):
    """
    Choose the index for a filtered read: the cursor index if the matching rows fit in one batch,
    else the primary key.
    H2: through the cursor index H2 finds the matching rows quickly but must sort them by primary
    key on every batch, which is cheap for a few rows and very slow for millions. Through the
    primary-key index it reads in order and never sorts, at the cost of scanning the table.
    Args:
        session: the session that runs the COUNT query.
        spec: the table spec built by discover.
        condition: the SQL condition of the read.
        params: the parameters of that condition.
        label: what the condition selects, for the log message.
    Returns:
        The name of the index to use.
    """
    cursor_index = quote_identifier(spec["cursor_index"])
    matching = int(
        query(
            session,
            f"SELECT COUNT(*) FROM {get_table_ref(spec)} USE INDEX ({cursor_index}) "
            f"WHERE {condition}",
            params,
        )[0][0]
    )
    use_cursor_index = matching <= spec["batch_size"]
    read_path = (
        f"through index {spec['cursor_index']}" if use_cursor_index else "in primary-key order"
    )
    log.info(f"{get_table_key(spec)}: {matching:,} rows with {label}; reading them {read_path}")
    return spec["cursor_index"] if use_cursor_index else spec["pk_index"]


def _sync_null_cursor_rows(session: H2Session, spec: dict, state: dict):
    """
    Re-send rows whose cursor is NULL. The cursor can never select them, so read them every sync.
    Not resumable within the pass: an interrupted pass is simply repeated by the next sync.
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        state: the connector state, saved by each checkpoint.
    """
    cursor_name = spec["cursor"]["name"]
    condition = f"{quote_identifier(cursor_name)} IS NULL"
    index = _choose_index(session, spec, condition, [], f"NULL {cursor_name}")
    rows = _read_rows(session, spec, [condition], [], None, index)
    total, _ = _upsert_rows(rows, spec, state, progress_suffix=f" with NULL {cursor_name}")
    if total:
        # Save the state so an interrupted sync resumes from here, not from the start.
        # Learn more about checkpointing: https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets
        op.checkpoint(state=state)
        log.info(
            f"{get_table_key(spec)}: {total:,} rows with NULL {cursor_name} re-sent "
            "(they are re-sent every sync)"
        )


def _sync_full(session: H2Session, spec: dict, table_state: dict, state: dict):
    """
    Sync a table that has no cursor column: a deferred truncate, then every row by primary key.
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        table_state: the table's state; updated in place.
        state: the connector state, saved by each checkpoint.
    """
    key = get_table_key(spec)
    after = table_state.get("after")
    if after is None:
        # Applied only after update() returns successfully, so a failed sync deletes nothing. Rows
        # upserted after this call are kept; rows not sent again are marked deleted.
        op.truncate(table=spec["table"], schema=spec["schema"], deferred=True)
        log.info(f"{key}: full reload")
    else:
        # The SDK keeps the interrupted sync's deferred truncate and applies it when this sync ends
        # well, so do not call it again. Rows deleted in the source after the interrupted pass
        # delivered them stay until this table's next full reload.
        log.info(f"{key}: resuming full reload from its last checkpoint")

    rows = _read_rows(session, spec, [], [], after)
    total, _ = _upsert_rows(rows, spec, state, table_state)
    table_state.pop("after", None)
    # Save the state so a failed or interrupted sync resumes from this point, not from the start.
    # Learn more about checkpointing: https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets
    op.checkpoint(state=state)
    log.info(f"{key}: full reload done, {total:,} rows")


def sync_tables(session: H2Session, specs: list, state: dict):
    """
    Sync every table with its strategy, recording each table's progress in state.
    Args:
        session: the session that runs the queries.
        specs: the table specs built by discover.
        state: the connector state; its 'tables' entry (set by update) is updated in place.
    """
    tables_state = state["tables"]
    incremental_count = sum(1 for spec in specs if spec["cursor"])
    log.info(
        f"Syncing {len(specs)} tables: {incremental_count} incremental, "
        f"{len(specs) - incremental_count} full reload"
    )
    for number, spec in enumerate(specs, 1):
        key = get_table_key(spec)
        table_state = _prepare_table_state(spec, tables_state.get(key))
        tables_state[key] = table_state
        log.info(f"{key}: table {number} of {len(specs)}")
        if spec["cursor"]:
            _sync_incremental(session, spec, table_state, state)
        else:
            _sync_full(session, spec, table_state, state)
