# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Reading tables in keyset batches, and the incremental and full-reload sync strategies."""

# For collecting and freezing Python objects after each checkpoint
import gc

# For the checkpoint interval
import time

# For binding query parameters into the statement
from functools import partial

# For catching Java errors raised by the JDBC driver
import jpype

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For opening sessions and running queries
from connection import (
    CubridSession,
    bind_parameters,
    close_quietly,
    fetch_catalog_rows,
    get_error_message,
    start_query,
)

# For the constants shared by more than one module
from constants import (
    DATETIME_TZ_FORMAT,
    DATETIME_TZ_TYPES,
    TIMESTAMP_TZ_FORMAT,
    TIMESTAMP_TZ_TYPES,
)

# For building SQL text and quoting identifiers
from sql_builder import (
    build_select_sql,
    build_value_sql,
    get_table_key,
    get_table_ref,
    quote_identifier,
)

# For mapping column types and converting values
from type_conversion import convert_row, get_converter, get_result_getter, to_key_value

# Rows per query for reads in primary-key order. The CUBRID server materializes a query's whole
# result before returning the first row (13 s for 10M rows), so chunks keep each query and its temp
# space bounded. Chunks continue after the last key delivered.
__ROWS_PER_QUERY = 500_000
# The SDK buffers upserted rows in memory until the next checkpoint flushes them, so checkpoint on
# whichever comes first: __CHECKPOINT_INTERVAL_SECONDS or the row cap. Measured with a test
# connector (2M rows): one checkpoint at the end peaked at 3.5 GB, every 60 s at 1.4 GB, every 10k
# rows at 290 MB.
__CHECKPOINT_INTERVAL_SECONDS = 60
# Rows read from the driver before converting them. The raw rows are released before the converted
# group is handed on, so a group of large rows is never held twice.
__READ_BATCH_ROWS = 1_000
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


def _get_key_columns(spec: dict) -> list:
    """
    Look up the primary-key column specs of a table, in key order.
    Args:
        spec: the table spec built by discover.
    Returns:
        A list of column specs.
    """
    return [_find_column(spec, name) for name in spec["primary_key"]]


def _get_position(order_columns: list, key_indexes: list, row: list) -> list:
    """
    Read the keyset position of a raw row.
    Args:
        order_columns: the column specs the rows are ordered by.
        key_indexes: where each of those columns sits in the row.
        row: the raw values, in select order.
    Returns:
        The keyset values of the row, in order_columns order.
    """
    return [to_key_value(column, row[index]) for column, index in zip(order_columns, key_indexes)]


def _read_raw_batch(next_row, getters: list, column_numbers: list) -> list:
    """
    Read up to __READ_BATCH_ROWS raw rows from a result set.
    Args:
        next_row: the result set's next() method.
        getters: the bound ResultSet getter of each column.
        column_numbers: the 1-based JDBC column numbers.
    Returns:
        A list of rows (lists of raw values); empty when the result set is exhausted.
    """
    raw_rows = []
    while len(raw_rows) < __READ_BATCH_ROWS and next_row():
        raw_rows.append([get(number) for get, number in zip(getters, column_numbers)])
    return raw_rows


def _stream_batches(result, layout: dict):
    """
    Read a result set in groups of rows and convert each group.
    Args:
        result: the java.sql.ResultSet.
        layout: the 'names', 'converters', 'getters', 'key_indexes' and 'order_columns' of the
            read.
    Yields:
        Lists of (record dict, keyset position) tuples.
    """
    getters = [getattr(result, name) for name in layout["getters"]]
    column_numbers = list(range(1, len(getters) + 1))
    while True:
        raw_rows = _read_raw_batch(result.next, getters, column_numbers)
        if not raw_rows:
            return
        batch = [
            (
                convert_row(layout["names"], layout["converters"], raw),
                _get_position(layout["order_columns"], layout["key_indexes"], raw),
            )
            for raw in raw_rows
        ]
        del raw_rows  # release the raw values before the converted rows are handed on
        yield batch


def _build_row_layout(spec: dict, order_columns: list) -> dict:
    """
    Describe how the rows of a table are read and converted.
    Args:
        spec: the table spec built by discover.
        order_columns: the column specs the rows are ordered by.
    Returns:
        A dict with the 'names', 'converters' and result-set 'getters' of every column, the
        'key_indexes' of the order columns within the row, and the 'order_columns' themselves.
    """
    names = [column["name"] for column in spec["columns"]]
    return {
        "names": names,
        "converters": [get_converter(column) for column in spec["columns"]],
        "getters": [get_result_getter(column) for column in spec["columns"]],
        # Where each keyset value sits in the row (keyset columns are delivered columns)
        "key_indexes": [names.index(column["name"]) for column in order_columns],
        "order_columns": order_columns,
    }


def _read_chunk(session: CubridSession, sql: str, params: list, layout: dict, fetch_size: int):
    """
    Run one query and stream its rows. Starting the query is retried (see start_query); fetching
    is not, so a row is never read twice.
    Args:
        session: the session that runs the query.
        sql: the SQL text.
        params: the (column spec, value) bindings of the query.
        layout: the row layout, see _stream_batches.
        fetch_size: rows per JDBC fetch.
    Yields:
        Lists of (record dict, keyset position) tuples.
    """
    statement, result = start_query(
        session, sql, partial(bind_parameters, params=params), fetch_size
    )
    try:
        yield from _stream_batches(result, layout)
        close_quietly(result)
    finally:
        close_quietly(statement)


def _read_rows(
    session: CubridSession,
    spec: dict,
    order_columns: list,
    conditions: list,
    params: list,
    after,
    chunk_rows=None,
):
    """
    Yield (record, keyset position) in order_columns order.
    Each query is streamed through the JDBC fetch size. With chunk_rows, each query reads at most
    that many rows and the next continues after the last position delivered; without it, one query
    reads everything (used where every chunk would repeat a sort).
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        order_columns: the column specs to order by; the keyset position follows this order.
        conditions: SQL conditions that always apply.
        params: the bindings of those conditions.
        after: the keyset position to start after, or None to start at the beginning.
        chunk_rows: the most rows per query, or None for a single query.
    Yields:
        (record dict, list of keyset values) tuples.
    Raises:
        RuntimeError: if a query cannot be started, or the position does not advance between
            queries.
    """
    layout = _build_row_layout(spec, order_columns)
    is_keyless = not spec["primary_key"]
    while True:
        sql, query_params = build_select_sql(
            spec, order_columns, conditions, params, after, chunk_rows
        )
        row_count = 0
        position = None
        for batch in _read_chunk(session, sql, query_params, layout, spec["fetch_size"]):
            row_count += len(batch)
            position = batch[-1][1]
            yield from batch

        if is_keyless or not chunk_rows or row_count < chunk_rows:
            return
        if position == after:
            raise RuntimeError(
                f"{get_table_key(spec)}: keyset position did not advance between chunks; "
                "stopping to avoid re-reading the same rows"
            )
        after = position


def _freeze_garbage_collector():
    """
    Collect once, then freeze the surviving objects so later collections skip them.
    CUBRID: JPype installs gc callbacks that keep forcing full Python collections while rows are
    fetched (about 190 per 250k rows), and each one walks every long-lived object in the process
    (in fivetran debug, a set of every upserted key). In a test full sync of a large table about
    80% of the run time went into them. Collecting once and then freezing the survivors after each
    checkpoint keeps them out of later collections (94.6 s -> 0.0 s per 250k rows in isolation).
    Frozen objects are still freed by reference counting; only cycles that form later are kept.
    """
    gc.collect()
    gc.freeze()


def _checkpoint(state: dict):
    """
    Save the state and flush the buffered rows, then freeze the garbage collector's survivors.
    Args:
        state: the connector state, saved by the checkpoint.
    """
    # Save the state so an interrupted sync resumes from here, not from the start.
    # Learn more about checkpointing: https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets
    op.checkpoint(state=state)
    _freeze_garbage_collector()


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


def _upsert_rows(rows, spec: dict, state: dict, table_state: dict = None, describe_position=None):
    """
    Upsert rows from _read_rows, checkpointing on a row cap or a time interval, whichever comes
    first, and logging progress every __PROGRESS_LOG_EVERY_ROWS rows. The caller makes the final
    checkpoint, after it has updated the table state.
    Args:
        rows: an iterator of (record, keyset position) tuples.
        spec: the table spec built by discover.
        state: the connector state, saved by each checkpoint.
        table_state: the table's state; its 'after' position is kept up to date when given.
        describe_position: a function from a keyset position to extra progress log text.
    Returns:
        The number of rows upserted.
    """
    rows_since_checkpoint = 0
    last_checkpoint_time = time.monotonic()
    total = 0
    for record, position in rows:
        # The 'upsert' operation inserts or updates one row in the destination table.
        # The table name, the record and the column types come from the discovered table spec;
        # the primary key decides which existing row an upsert replaces.
        op.upsert(table=spec["table"], data=record, schema=spec["schema"])
        if table_state is not None:
            table_state["after"] = position
        total += 1
        rows_since_checkpoint += 1
        if total % __PROGRESS_LOG_EVERY_ROWS == 0:
            detail = describe_position(position) if describe_position else ""
            log.info(f"{get_table_key(spec)}: {total:,} rows synced{detail}")
        if _is_checkpoint_due(rows_since_checkpoint, spec["row_cap"], last_checkpoint_time):
            _checkpoint(state)
            rows_since_checkpoint = 0
            last_checkpoint_time = time.monotonic()
    return total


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


def _build_cursor_max_expression(cursor: dict) -> str:
    """
    Build the select-list expression for the cursor column's maximum.
    Args:
        cursor: the cursor column spec.
    Returns:
        MAX(column), wrapped in TO_CHAR for zoned types so the offset is kept.
    """
    expression = f"MAX({quote_identifier(cursor['name'])})"
    if cursor["type"] in TIMESTAMP_TZ_TYPES:
        return f"TO_CHAR({expression}, '{TIMESTAMP_TZ_FORMAT}')"
    if cursor["type"] in DATETIME_TZ_TYPES:
        return f"TO_CHAR({expression}, '{DATETIME_TZ_FORMAT}')"
    return expression


def _get_cursor_max(session: CubridSession, spec: dict):
    """
    Read the cursor column's current maximum in its keyset text form.
    Args:
        session: the session that runs the query.
        spec: the table spec built by discover.
    Returns:
        The maximum as a keyset value, or None if the table has no values.
    """
    cursor = spec["cursor"]
    sql = f"SELECT {_build_cursor_max_expression(cursor)} FROM {get_table_ref(spec)}"
    return to_key_value(cursor, fetch_catalog_rows(session, sql)[0][0])


def _sync_incremental(session: CubridSession, spec: dict, table_state: dict, state: dict):
    """
    Sync a table that has a cursor column, then re-send its rows with a NULL cursor. The first
    sync of a table (no stored cursor) goes through _sync_incremental_initial instead.
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        table_state: the table's state; updated in place.
        state: the connector state, saved by each checkpoint.
    """
    if table_state.get("cursor") is None:
        _sync_incremental_initial(session, spec, table_state, state)
        return

    key = get_table_key(spec)
    cursor = spec["cursor"]
    order_columns = [cursor] + _get_key_columns(spec)
    # >= (not >) so rows sharing the cursor value are never skipped, including rows written at that
    # value after the previous sync. Re-reads are harmless: upserts are keyed on the primary key.
    params = []
    after = table_state.get("after")
    cursor_value = table_state["cursor"]
    if after is not None and not spec["primary_key"]:
        # No key to continue after: restart at the cursor value reached before the interruption.
        # Rows read again get the same _fivetran_id, so they do not duplicate.
        cursor_value = after[0]
    cursor_sql = build_value_sql(cursor, cursor_value, params)
    conditions = [f"{quote_identifier(cursor['name'])} >= {cursor_sql}"]
    if after is not None:
        # Resume exactly after the last (cursor, primary key) delivered before the interruption.
        # Log only the cursor value: primary-key values can be personal data.
        log.info(f"{key}: resuming incremental sync after {cursor['name']}={after[0]}")
    else:
        log.info(f"{key}: incremental sync from {cursor['name']} >= {table_state['cursor']}")

    # One query: chunks would each repeat the sort of the remaining changed rows
    rows = _read_rows(session, spec, order_columns, conditions, params, after)
    total = _upsert_rows(
        rows,
        spec,
        state,
        table_state,
        describe_position=lambda position: f", at {cursor['name']}={position[0]}",
    )

    if "after" in table_state:
        # Table finished: keep the cursor value, drop the key so the next sync starts at >= cursor
        table_state["cursor"] = table_state.pop("after")[0]
    _checkpoint(state)
    log.info(f"{key}: {total:,} rows synced, {cursor['name']}={table_state.get('cursor')}")

    if cursor["nullable"]:
        _sync_null_cursor_rows(session, spec, state)


def _prepare_initial_sync(session: CubridSession, spec: dict, table_state: dict):
    """
    Decide where the first sync of an incremental table starts: after a saved position when it was
    interrupted, else at the beginning with the cursor maximum read now.
    Args:
        session: the session that runs the query.
        spec: the table spec built by discover.
        table_state: the table's state; updated in place.
    Returns:
        The keyset position to start after, or None to start at the beginning.
    """
    key = get_table_key(spec)
    cursor = spec["cursor"]
    after = table_state.get("after")
    if after is not None and "high_water" in table_state:
        log.info(
            f"{key}: resuming initial sync in primary-key order "
            f"(cursor will be {cursor['name']}={table_state['high_water']})"
        )
        return after
    table_state.pop("after", None)
    table_state["high_water"] = _get_cursor_max(session, spec)
    log.info(
        f"{key}: initial sync in primary-key order; "
        f"{cursor['name']} maximum at start is {table_state['high_water']}"
    )
    return None


def _sync_incremental_initial(session: CubridSession, spec: dict, table_state: dict, state: dict):
    """
    First sync of an incremental table: every row in primary-key order, then cursor = maximum at
    start.
    CUBRID: ordering the whole table by an unindexed cursor column needs a full sort on the server
    (no first row after 25 minutes for 10M rows with the default 2 MB sort buffer). The primary-key
    index returns rows in key order without one. The cursor's maximum is captured before the read,
    so a row changed during the read gets a cursor value at or above it and is read again next
    sync. Rows with a NULL cursor are included here.
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        table_state: the table's state; updated in place.
        state: the connector state, saved by each checkpoint.
    """
    key = get_table_key(spec)
    cursor = spec["cursor"]
    after = _prepare_initial_sync(session, spec, table_state)
    rows = _read_rows(session, spec, _get_key_columns(spec), [], [], after, __ROWS_PER_QUERY)
    total = _upsert_rows(rows, spec, state, table_state)

    table_state.pop("after", None)
    table_state["cursor"] = table_state.pop("high_water")
    _checkpoint(state)
    log.info(f"{key}: initial sync done, {total:,} rows, {cursor['name']}={table_state['cursor']}")


def _sync_null_cursor_rows(session: CubridSession, spec: dict, state: dict):
    """
    Re-send rows whose cursor is NULL. The cursor can never select them, so they are read by
    primary key on every sync.
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        state: the connector state, saved by each checkpoint.
    """
    cursor = spec["cursor"]
    conditions = [f"{quote_identifier(cursor['name'])} IS NULL"]
    rows = _read_rows(
        session, spec, _get_key_columns(spec), conditions, [], None, __ROWS_PER_QUERY
    )
    total = _upsert_rows(
        rows,
        spec,
        state,
        describe_position=lambda position: f" with NULL {cursor['name']}",
    )
    if total:
        _checkpoint(state)
        log.info(
            f"{get_table_key(spec)}: {total:,} rows with NULL {cursor['name']} re-sent "
            "(they are re-sent every sync)"
        )


def _sync_full(session: CubridSession, spec: dict, table_state: dict, state: dict):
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

    rows = _read_rows(session, spec, _get_key_columns(spec), [], [], after, __ROWS_PER_QUERY)
    total = _upsert_rows(rows, spec, state, table_state)
    table_state.pop("after", None)
    _checkpoint(state)
    log.info(f"{key}: full reload done, {total:,} rows")


def sync_tables(session: CubridSession, specs: list, state: dict):
    """
    Sync every table with its strategy, recording each table's progress in state.
    Args:
        session: the session that runs the queries.
        specs: the table specs built by discover.
        state: the connector state; its 'tables' entry is updated in place.
    Raises:
        RuntimeError: if CUBRID reports an error; the next sync resumes the table from its last
            checkpoint.
    """
    tables_state = state.setdefault("tables", {})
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
        try:
            if spec["cursor"]:
                _sync_incremental(session, spec, table_state, state)
            else:
                _sync_full(session, spec, table_state, state)
        except jpype.JException as error:
            # The next sync resumes this table from its last checkpoint
            raise RuntimeError(f"{key}: CUBRID error: {get_error_message(error)}") from error
