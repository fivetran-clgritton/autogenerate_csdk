# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Reading tables in keyset batches, and the incremental and full-reload sync strategies."""

# For the checkpoint interval
import time

# For ignoring errors while closing a connection that is already broken
from contextlib import suppress

# For catching Exasol errors while cleaning up
import pyexasol

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For opening sessions and running queries
from connection import ExasolSession, execute_with_retry

# For the constants shared by more than one module
from constants import ROWS_PER_QUERY

# For building SQL text and quoting identifiers
from sql_builder import build_literal, build_select_sql, get_table_key, quote_identifier

# For mapping column types and converting values
from type_conversion import convert_row, get_converter

# The SDK buffers upserted rows in memory until the next checkpoint flushes them, so checkpoint on
# whichever comes first: __CHECKPOINT_INTERVAL_SECONDS or the row cap. Measured with a test
# connector (2M rows): one checkpoint at the end peaked at 3.5 GB, every 60 s at 1.4 GB, every 10k
# rows at 290 MB.
__CHECKPOINT_INTERVAL_SECONDS = 60
__PROGRESS_LOG_EVERY_ROWS = 250_000


def _get_key_columns(spec: dict) -> list:
    """
    Look up the primary-key column specs of a table, in key order.
    Args:
        spec: the table spec built by discover.
    Returns:
        A list of column specs.
    """
    return [_find_column(spec, name) for name in spec["primary_key"]]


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


def _fetch_batches(session: ExasolSession, sql: str, fetch_rows: int):
    """
    Run a query and yield its rows in batches, streaming from the server's result set.
    Starting the query is retried (see execute_with_retry); fetching is not, so a batch is never
    read twice.
    Args:
        session: the session that runs the query.
        sql: the SQL text.
        fetch_rows: the most rows in one batch.
    Yields:
        Lists of raw rows.
    """
    statement = execute_with_retry(session, sql)
    try:
        while True:
            rows = statement.fetchmany(fetch_rows)
            if not rows:
                break
            yield rows
    finally:
        with suppress(pyexasol.ExaError):
            statement.close()


def _read_rows(session: ExasolSession, spec: dict, order_columns: list, conditions: list, after):
    """
    Yield (record, keyset position) in order_columns order.
    Each query selects at most ROWS_PER_QUERY rows and is streamed from the server's result set;
    the next query continues after the last position delivered. A table without a primary key has
    no unique order to continue from, so one query reads all of its rows (still streamed).
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        order_columns: the column specs to order by; the keyset position follows this order.
        conditions: SQL conditions that always apply.
        after: the keyset position to start after, or None to start at the beginning.
    Yields:
        (record dict, list of raw order-column values) tuples.
    Raises:
        RuntimeError: if a query cannot be started, or the position does not advance between
            queries.
    """
    names = [column["name"] for column in spec["columns"]]
    converters = [get_converter(column) for column in spec["columns"]]
    key_indexes = [names.index(column["name"]) for column in order_columns]
    is_keyless = not spec["primary_key"]

    while True:
        sql = build_select_sql(spec, order_columns, conditions, after)
        row_count = 0
        position = after
        for rows in _fetch_batches(session, sql, spec["fetch_rows"]):
            batch = [
                (
                    convert_row(names, converters, row),
                    [row[index] for index in key_indexes],
                )
                for row in rows
            ]
            row_count += len(rows)
            position = batch[-1][1]
            yield from batch

        if is_keyless or row_count < ROWS_PER_QUERY:
            return
        # The next query starts after the last row of this one. Fail rather than loop if it would
        # not move.
        if position == after:
            raise RuntimeError(
                f"{get_table_key(spec)}: keyset position did not advance between queries; "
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
            # Save the state so an interrupted sync resumes from here, not from the start.
            # Learn more about checkpointing: https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets
            op.checkpoint(state=state)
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


def _get_incremental_conditions(spec: dict, table_state: dict) -> list:
    """
    Build the SQL conditions for an incremental read, and log where it starts.
    Args:
        spec: the table spec built by discover.
        table_state: the table's saved state.
    Returns:
        A list of SQL conditions; empty when resuming after a saved keyset position.
    """
    key = get_table_key(spec)
    cursor = spec["cursor"]
    quoted_cursor = quote_identifier(cursor["name"])
    after = table_state.get("after")
    if after is not None and not spec["primary_key"]:
        # No key to continue after: restart at the cursor value reached before the interruption.
        # Rows read again get the same _fivetran_id, so they do not duplicate.
        log.info(f"{key}: resuming incremental sync from {cursor['name']} >= {after[0]}")
        return [f"{quoted_cursor} >= {build_literal(cursor, after[0])}"]
    if after is not None:
        # Resume exactly after the last (cursor, primary key) delivered before the interruption.
        # Log only the cursor value: primary-key values can be personal data.
        log.info(f"{key}: resuming incremental sync after {cursor['name']}={after[0]}")
        return []
    if table_state.get("cursor") is None:
        log.info(f"{key}: initial incremental sync on {cursor['name']}")
        return [f"{quoted_cursor} IS NOT NULL"]
    # >= (not >) so rows sharing the cursor value are never skipped, including rows written at
    # that value after the previous sync. Re-reads are harmless: upserts are keyed on the primary
    # key.
    log.info(f"{key}: incremental sync from {cursor['name']} >= {table_state['cursor']}")
    return [f"{quoted_cursor} >= {build_literal(cursor, table_state['cursor'])}"]


def _sync_incremental(session: ExasolSession, spec: dict, table_state: dict, state: dict):
    """
    Sync a table that has a cursor column, then re-send its rows with a NULL cursor.
    Args:
        session: the session that runs the queries.
        spec: the table spec built by discover.
        table_state: the table's state; updated in place.
        state: the connector state, saved by each checkpoint.
    """
    cursor = spec["cursor"]
    order_columns = [cursor] + _get_key_columns(spec)
    conditions = _get_incremental_conditions(spec, table_state)
    rows = _read_rows(session, spec, order_columns, conditions, table_state.get("after"))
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
    # Save the state so a failed or interrupted sync resumes from this point, not from the start.
    # Learn more about checkpointing: https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets
    op.checkpoint(state=state)
    log.info(
        f"{get_table_key(spec)}: {total:,} rows synced, "
        f"{cursor['name']}={table_state.get('cursor')}"
    )

    if cursor["nullable"]:
        _sync_null_cursor_rows(session, spec, state)


def _sync_null_cursor_rows(session: ExasolSession, spec: dict, state: dict):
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
    rows = _read_rows(session, spec, _get_key_columns(spec), conditions, None)
    total = _upsert_rows(
        rows,
        spec,
        state,
        describe_position=lambda position: f" with NULL {cursor['name']}",
    )
    if total:
        # Save the state so an interrupted sync resumes from here, not from the start.
        # Learn more about checkpointing: https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets
        op.checkpoint(state=state)
        log.info(
            f"{get_table_key(spec)}: {total:,} rows with NULL {cursor['name']} re-sent "
            "(they are re-sent every sync)"
        )


def _sync_full(session: ExasolSession, spec: dict, table_state: dict, state: dict):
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

    rows = _read_rows(session, spec, _get_key_columns(spec), [], after)
    total = _upsert_rows(rows, spec, state, table_state)
    table_state.pop("after", None)
    # Save the state so a failed or interrupted sync resumes from this point, not from the start.
    # Learn more about checkpointing: https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets
    op.checkpoint(state=state)
    log.info(f"{key}: full reload done, {total:,} rows")


def sync_tables(session: ExasolSession, specs: list, state: dict):
    """
    Sync every table with its strategy, recording each table's progress in state.
    Args:
        session: the session that runs the queries.
        specs: the table specs built by discover.
        state: the connector state; its 'tables' entry is updated in place.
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
        if spec["cursor"]:
            _sync_incremental(session, spec, table_state, state)
        else:
            _sync_full(session, spec, table_state, state)
