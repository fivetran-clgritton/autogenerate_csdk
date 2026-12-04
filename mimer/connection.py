# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Connecting to Mimer SQL: the session class and retries on transient errors."""

# For checking that the server is reachable before the Mimer client tries to connect
import socket

# For the SQLHOSTS file directory
import tempfile

# For calling the native Mimer library to set the fetch array size
import ctypes

# For the file system paths around the Mimer library and SQLHOSTS file
import os

# For waiting between retries
import time

# For ignoring errors while closing a connection or cursor that is already broken
from contextlib import suppress

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For reading and validating the configuration settings
from settings import get_database, get_port

# Rows taken by the first fetch of a query. It waits for the database to produce the first row (the
# sort, if any), so a failure there is still before any row is delivered.
__FIRST_FETCH_ROWS = 1

# Seconds to wait for a TCP connection to the server before giving up on one attempt
__CONNECT_TIMEOUT_SECONDS = 30
# Retry with exponential backoff: the delay before retry n is __RETRY_BASE_DELAY_SECONDS * 2^(n-1)
__MAX_RETRY_ATTEMPTS = 3
__RETRY_BASE_DELAY_SECONDS = 5
__DEFAULT_USER = "SYSADM"
# Mimer: mimerpy's own error number for a failed login (OperationalError). Wrong credentials never
# clear up by themselves, so they are not retried.
__LOGIN_FAILURE_ERRNO = -25031
# Words that mark an error as a credential problem, which is never retried
__CREDENTIAL_WORDS = ("login", "password", "authentication")
# Mimer: the native API returns 0 for success
__MIMER_SUCCESS_CODE = 0
# Mimer client state shared by the functions below: the imported mimerpy module, the bound
# MimerSetArraySize function, whether the array-size warning was already shown, and the directory
# of the SQLHOSTS file
_client_state = {
    "module": None,
    "set_array_size": None,
    "has_warned_array_size": False,
    "sqlhosts_dir": None,
}


def _import_mimerpy():
    """
    Import mimerpy, pointing it at a libmimerapi.so shipped next to this file if there is one.
    mimerpy loads the native library when it is imported, so MIMERAPI_PATH must be set first.
    Returns:
        The mimerpy module.
    Raises:
        RuntimeError: if the Mimer client library cannot be loaded.
    """
    if _client_state["module"] is None:
        bundled = os.path.join(os.path.dirname(os.path.abspath(__file__)), "libmimerapi.so")
        if not os.environ.get("MIMERAPI_PATH") and os.path.exists(bundled):
            os.environ["MIMERAPI_PATH"] = bundled
        try:
            import mimerpy
        except (ImportError, OSError) as error:
            raise RuntimeError(
                "Could not load the Mimer SQL client library (libmimerapi.so). Set MIMERAPI_PATH, "
                "put libmimerapi.so next to connector.py, or install it on the loader path."
            ) from error
        _client_state["module"] = mimerpy
    return _client_state["module"]


def _write_sqlhosts(configuration: dict) -> str:
    """
    Write an SQLHOSTS file mapping the database name to host:port and return the name.
    Mimer: the client takes a database name, not host:port, and looks it up in the file named by
    MIMER_SQLHOSTS. The name must be the server's database name. The file is re-read for each new
    session, so rewriting it is safe.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        The database name to pass to mimerpy as the DSN.
    """
    database = get_database(configuration)
    if _client_state["sqlhosts_dir"] is None:
        _client_state["sqlhosts_dir"] = tempfile.mkdtemp(prefix="mimer_sqlhosts_")
    path = os.path.join(_client_state["sqlhosts_dir"], "sqlhosts")
    port = get_port(configuration)
    with open(path, "w") as handle:
        handle.write(f"REMOTE:\n   {database}    {configuration['host']}    ''    ''    {port}\n")
    os.environ["MIMER_SQLHOSTS"] = path
    return database


def _get_transient_errors() -> tuple:
    """
    List the errors that can clear up by themselves: the server is unreachable (OSError) or the
    connection dropped (mimerpy's OperationalError).
    Returns:
        A tuple of exception classes for an except clause.
    """
    return (OSError, _import_mimerpy().OperationalError)


def _is_login_failure(error: Exception) -> bool:
    """
    Tell whether an error means that Mimer rejected the username or password.
    Args:
        error: the exception raised while connecting.
    Returns:
        True for mimerpy's login failure error, or any error whose text mentions the login, the
        password or authentication. This is deliberately broad: a wrong credential must never be
        retried.
    """
    if getattr(error, "errno", None) == __LOGIN_FAILURE_ERRNO:
        return True
    text = str(error).lower()
    return any(word in text for word in __CREDENTIAL_WORDS)


def _wait_before_retry(description: str, attempt: int, error_message: str):
    """
    Log a warning and sleep for the exponential backoff delay of this attempt.
    Args:
        description: what could not be done, for the log message.
        attempt: the number of the attempt that just failed, starting at 1.
        error_message: the driver's error text.
    """
    delay = __RETRY_BASE_DELAY_SECONDS * 2 ** (attempt - 1)
    log.warning(
        f"Could not {description} (attempt {attempt} of {__MAX_RETRY_ATTEMPTS}), "
        f"retrying in {delay}s: {error_message}"
    )
    time.sleep(delay)


def _call_with_retry(description: str, operation, before_retry=None):
    """
    Run an operation, retrying transient errors with exponential backoff. Wrong credentials and
    errors that cannot clear up by themselves are raised at once, without a retry.
    Args:
        description: what the operation does, for log and error messages.
        operation: a function without arguments that does the work and returns its result.
        before_retry: a function without arguments called before each retry, or None.
    Returns:
        Whatever the operation returns.
    Raises:
        RuntimeError: if Mimer rejects the credentials, or the operation still fails with a
            transient error after the last attempt.
    """
    transient_errors = _get_transient_errors()
    for attempt in range(1, __MAX_RETRY_ATTEMPTS + 1):
        try:
            return operation()
        except transient_errors as error:
            if _is_login_failure(error):
                raise RuntimeError(
                    f"Mimer SQL rejected the username or password: {error}"
                ) from None
            if attempt == __MAX_RETRY_ATTEMPTS:
                raise RuntimeError(
                    f"Could not {description} after {__MAX_RETRY_ATTEMPTS} attempts: {error}"
                ) from error
            _wait_before_retry(description, attempt, str(error))
            if before_retry:
                before_retry()


def _open_connection(configuration: dict):
    """
    Open one connection to Mimer SQL.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        An open mimerpy connection in read-only mode.
    Raises:
        OSError: if the server cannot be reached (retried by _connect).
    """
    mimerpy = _import_mimerpy()
    # Fail fast with a clear message: the Mimer client waits for the OS connect timeout (about two
    # minutes) on an unreachable host and then reports a generic error.
    host, port = configuration["host"], get_port(configuration)
    socket.create_connection((host, port), timeout=__CONNECT_TIMEOUT_SECONDS).close()
    database = _write_sqlhosts(configuration)
    # Read-only transactions never conflict with writers and see a consistent snapshot. mimerpy
    # starts one at the first statement; the connector commits after each table pass to end it.
    return mimerpy.connect(
        dsn=database,
        user=configuration.get("username") or __DEFAULT_USER,
        password=configuration["password"],
        readonly=True,
    )


def _connect(configuration: dict):
    """
    Open a connection, retrying transient network failures with exponential backoff.
    Bad credentials fail at once, without a retry.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        An open mimerpy connection.
    Raises:
        RuntimeError: if Mimer rejects the credentials, or the server cannot be reached after the
            last attempt.
    """
    target = f"{configuration['host']}:{get_port(configuration)}"
    return _call_with_retry(
        f"connect to Mimer SQL at {target}", lambda: _open_connection(configuration)
    )


class MimerSession:
    """Holds the open Mimer connection and what is needed to open a new one after it drops."""

    def __init__(self, configuration: dict):
        """
        Open the connection.
        Args:
            configuration: a dictionary that holds the configuration settings for the connector.
        Raises:
            RuntimeError: if the connection cannot be opened (see _connect).
        """
        self.configuration = configuration
        self.connection = _connect(configuration)

    def reconnect(self):
        """
        Replace the connection with a new one, so a query can be tried again after a drop.
        Raises:
            RuntimeError: if the new connection cannot be opened (see _connect).
        """
        self.close()
        self.connection = _connect(self.configuration)

    def commit(self):
        """End the read-only transaction so the server can release the snapshot."""
        self.connection.commit()

    def close(self):
        """Close the connection, ignoring errors from one that is already broken."""
        with suppress(_import_mimerpy().Error):
            self.connection.close()


def close_cursor(cursor):
    """
    Close a cursor, ignoring errors from one that is already broken.
    Args:
        cursor: a mimerpy cursor.
    """
    with suppress(_import_mimerpy().Error):
        cursor.close()


def _open_cursor(connection, sql: str, params: list):
    """
    Run a statement on a new cursor. The cursor is closed again if the statement fails.
    Args:
        connection: an open mimerpy connection.
        sql: the SQL text. It is never logged, because it can hold key values.
        params: the values for the `?` markers in the SQL.
    Returns:
        The cursor, with the statement executed.
    """
    cursor = connection.cursor()
    try:
        if params:
            cursor.execute(sql, list(params))
        else:
            cursor.execute(sql)
    except Exception:
        # Whatever the error is, do not leave the cursor open; the caller decides about a retry
        close_cursor(cursor)
        raise
    return cursor


def _open_result(connection, sql: str, params: list, array_rows: int):
    """
    Run a query, set its fetch array size and take its first row, so that all the steps that can
    fail before a row is delivered happen here.
    Args:
        connection: an open mimerpy connection.
        sql: the SQL text.
        params: the values for the `?` markers in the SQL.
        array_rows: rows per network round trip.
    Returns:
        A (cursor, first rows) tuple; the list is empty when the query returns nothing.
    """
    cursor = _open_cursor(connection, sql, params)
    try:
        _set_array_size(cursor, array_rows)
        # The first fetch waits for the database to produce the first row (the sort, if any)
        return cursor, cursor.fetchmany(__FIRST_FETCH_ROWS)
    except Exception:
        # Whatever the error is, do not leave the cursor open; the caller decides about a retry
        close_cursor(cursor)
        raise


def start_query(session: MimerSession, sql: str, params: list, array_rows: int):
    """
    Start a data query, retrying on a transient error with exponential backoff. This only covers
    the steps before the first row is delivered, so a retry (on a new connection) can never skip
    or repeat a row. A failure while later rows are fetched is not retried.
    Args:
        session: the session whose connection runs the query. It is reconnected before a retry.
        sql: the SQL text.
        params: the values for the `?` markers in the SQL.
        array_rows: rows per network round trip.
    Returns:
        A (cursor, first rows) tuple, see _open_result.
    Raises:
        RuntimeError: if the query still cannot be started after the last attempt.
    """
    return _call_with_retry(
        "start a Mimer SQL query",
        lambda: _open_result(session.connection, sql, params, array_rows),
        before_retry=session.reconnect,
    )


def fetch_catalog_rows(session: MimerSession, sql: str, params: list = ()) -> list:
    """
    Run a catalog query and return all its rows. Starting the query is retried like any other.
    Args:
        session: the session that runs the query.
        sql: the catalog query.
        params: the values for the `?` markers in the SQL.
    Returns:
        A list of rows.
    Raises:
        RuntimeError: if the query still cannot be started after the last attempt.
    """
    cursor = _call_with_retry(
        "run a Mimer SQL catalog query",
        lambda: _open_cursor(session.connection, sql, params),
        before_retry=session.reconnect,
    )
    try:
        # Bounded: a catalog query returns one row per table, column or key, not table data.
        return cursor.fetchall()
    finally:
        close_cursor(cursor)


def _get_statement_handle(cursor):
    """
    Return the native statement handle of a mimerpy cursor.
    Mimer: mimerpy keeps it in a private attribute (Cursor.__statement, name-mangled to
    _Cursor__statement) and offers no public access. This is the only place that reads it;
    requirements.txt pins the mimerpy version it was tested with.
    Args:
        cursor: a mimerpy cursor with an executed statement.
    Returns:
        The statement handle, for the ctypes call in _set_array_size.
    Raises:
        AttributeError: if a mimerpy version does not have the attribute.
    """
    return cursor._Cursor__statement


def _load_set_array_size():
    """
    Bind the native MimerSetArraySize function once and keep it in the client state.
    Returns:
        A (ctypes function, statement handle type) tuple.
    Raises:
        AttributeError: if the loaded library does not export MimerSetArraySize.
    """
    if _client_state["set_array_size"] is None:
        from mimerpy import mimerapi

        function = mimerapi._lib.MimerSetArraySize
        function.argtypes = [mimerapi.MimerStatement, ctypes.c_int32]
        function.restype = ctypes.c_int32
        _client_state["set_array_size"] = (function, mimerapi.MimerStatement)
    return _client_state["set_array_size"]


def _warn_array_size_once(reason: str):
    """
    Warn on the dashboard, once per sync, that rows are fetched one per round trip.
    Args:
        reason: why the array size could not be set.
    """
    if not _client_state["has_warned_array_size"]:
        _client_state["has_warned_array_size"] = True
        op.warning(
            f"Could not set the Mimer fetch array size ({reason}); rows are fetched one per "
            "round trip"
        )


def _set_array_size(cursor, rows: int):
    """
    Fetch `rows` rows per network round trip instead of one.
    Mimer: mimerpy does not expose MimerSetArraySize, so this calls the C API on the cursor's
    statement handle. If that fails, the sync still works, only slower.
    Args:
        cursor: a mimerpy cursor with an executed statement.
        rows: rows per network round trip.
    """
    try:
        function, statement_type = _load_set_array_size()
        result = function(statement_type(_get_statement_handle(cursor)), rows)
    except (AttributeError, ImportError, TypeError, OSError, ctypes.ArgumentError) as error:
        # The only failures possible here: a mimerpy or library version without the attribute or
        # function, a handle of the wrong type, or a failed native call. None of them costs data.
        _warn_array_size_once(str(error))
        return
    if result != __MIMER_SUCCESS_CODE:
        _warn_array_size_once(f"MimerSetArraySize returned {result}")
