# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Connecting to InterSystems IRIS: the session class and retries on transient errors."""

# For waiting between retries
import time

# For ignoring errors while closing a connection that is already broken
from contextlib import suppress

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For connecting to IRIS and running SQL
from sqlalchemy import create_engine, text

# For building the IRIS connection URL
from sqlalchemy.engine import URL

# For catching database errors and telling transient ones from the rest
from sqlalchemy.exc import InterfaceError, OperationalError, SQLAlchemyError

# For reading and validating the configuration settings
from settings import get_port

__DEFAULT_USERNAME = "_SYSTEM"
__DEFAULT_NAMESPACE = "USER"
# Retry with exponential backoff: the delay before retry n is __RETRY_BASE_DELAY_SECONDS * 2^(n-1)
__MAX_RETRY_ATTEMPTS = 3
__RETRY_BASE_DELAY_SECONDS = 5
# Errors that can clear up by themselves: the server is unreachable or the connection dropped
__TRANSIENT_ERRORS = (OperationalError, InterfaceError)
# Text (lower-cased) in a driver error that means the credentials were rejected. Retrying cannot
# fix that, and repeated attempts could lock the account.
__AUTH_ERROR_MARKERS = ("access denied", "authentication", "invalid user", "invalid password")


def _create_engine(configuration: dict):
    """
    Create the SQLAlchemy engine for IRIS. No connection is made until it is used.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        A SQLAlchemy engine.
    """
    # URL.create keeps characters like '@' in the password intact; an f-string URL breaks on them.
    url = URL.create(
        "iris",
        username=configuration.get("username") or __DEFAULT_USERNAME,
        password=configuration["password"],
        host=configuration["host"],
        port=int(get_port(configuration)),
        database=configuration.get("namespace") or __DEFAULT_NAMESPACE,
    )
    # sqlalchemy-iris 0.19.1 and 0.20.0 read "hostname" (not "host") from the connect arguments and
    # otherwise connect to localhost without an error, so the host is passed explicitly.
    # hide_parameters keeps bind values (primary-key and cursor values) out of SQLAlchemy errors.
    return create_engine(
        url, connect_args={"hostname": configuration["host"]}, hide_parameters=True
    )


def _get_error_message(error: SQLAlchemyError) -> str:
    """
    Get the driver's message for a database error. The SQLAlchemy text is not used, because it
    includes the SQL and its parameters, which can hold primary-key values.
    Args:
        error: the SQLAlchemy error.
    Returns:
        The message of the underlying driver error, or the error class name when there is none.
    """
    original = getattr(error, "orig", None)
    return str(original) if original is not None else type(error).__name__


def _is_authentication_error(message: str) -> bool:
    """
    Tell whether a driver error message says the credentials were rejected.
    Args:
        message: the driver's error text.
    Returns:
        True if the message matches one of __AUTH_ERROR_MARKERS.
    """
    lowered = message.lower()
    return any(marker in lowered for marker in __AUTH_ERROR_MARKERS)


def _wait_before_retry(action: str, attempt: int, error_message: str):
    """
    Log a warning and sleep for the exponential backoff delay of this attempt.
    Args:
        action: what failed, for the log message.
        attempt: the number of the attempt that just failed, starting at 1.
        error_message: the driver's error text.
    """
    delay = __RETRY_BASE_DELAY_SECONDS * 2 ** (attempt - 1)
    log.warning(
        f"{action} failed (attempt {attempt} of {__MAX_RETRY_ATTEMPTS}), "
        f"retrying in {delay}s: {error_message}"
    )
    time.sleep(delay)


def _connect(engine, configuration: dict):
    """
    Open a connection, retrying transient network failures with exponential backoff.
    Rejected credentials fail at once, without a retry.
    Args:
        engine: the SQLAlchemy engine to connect with.
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        An open SQLAlchemy connection.
    Raises:
        RuntimeError: if IRIS rejects the credentials, or the server cannot be reached after the
            last attempt.
    """
    for attempt in range(1, __MAX_RETRY_ATTEMPTS + 1):
        try:
            return engine.connect()
        except __TRANSIENT_ERRORS as error:
            message = _get_error_message(error)
            if _is_authentication_error(message):
                raise RuntimeError(f"IRIS rejected the username or password: {message}") from None
            if attempt == __MAX_RETRY_ATTEMPTS:
                raise RuntimeError(
                    f"Could not connect to IRIS at {configuration['host']}:"
                    f"{get_port(configuration)} after {__MAX_RETRY_ATTEMPTS} attempts: {message}"
                ) from None
            _wait_before_retry("Connecting to IRIS", attempt, message)


class IrisSession:
    """Holds the engine and the open connection, and can replace the connection after it drops."""

    def __init__(self, configuration: dict):
        """
        Create the engine. The connection is opened by open().
        Args:
            configuration: a dictionary that holds the configuration settings for the connector.
        """
        self.configuration = configuration
        self.engine = _create_engine(configuration)
        self.connection = None

    def open(self):
        """
        Open the connection.
        Raises:
            RuntimeError: if the connection cannot be opened (see _connect).
        """
        self.connection = _connect(self.engine, self.configuration)

    def reconnect(self):
        """
        Replace the connection with a new one. A connection that failed in the middle of a query
        cannot be used again, so a query can only be tried again on a new connection.
        Raises:
            RuntimeError: if the new connection cannot be opened (see _connect).
        """
        self._close_connection()
        self.open()

    def close(self):
        """Close the connection and release the engine's pool."""
        self._close_connection()
        self.engine.dispose()

    def _close_connection(self):
        """Close the connection, ignoring errors from one that is already broken."""
        if self.connection is not None:
            with suppress(SQLAlchemyError):
                self.connection.close()
            self.connection = None


def fetch_rows(session: IrisSession, sql: str, params: dict = None) -> list:
    """
    Run a query and fetch all its rows, retrying on a transient connection error with exponential
    backoff. The rows are handed to the caller only after the fetch has completed, so a retry can
    never skip or repeat a row. The SQL is never logged, because it can hold key values.
    Args:
        session: the session whose connection runs the query. It is reconnected before a retry.
        sql: the SQL text to run.
        params: the bind parameters of the query.
    Returns:
        A list of rows.
    Raises:
        RuntimeError: if the query still fails after the last attempt.
    """
    for attempt in range(1, __MAX_RETRY_ATTEMPTS + 1):
        try:
            # Bounded: a data query is limited by SELECT TOP (one batch) and a catalog query
            # returns one row per table or column, so the whole result fits in memory.
            return session.connection.execute(text(sql), params).fetchall()
        except __TRANSIENT_ERRORS as error:
            message = _get_error_message(error)
            if attempt == __MAX_RETRY_ATTEMPTS:
                raise RuntimeError(
                    f"Could not read from IRIS after {__MAX_RETRY_ATTEMPTS} attempts: {message}"
                ) from None
            _wait_before_retry("Reading from IRIS", attempt, message)
            session.reconnect()
        except SQLAlchemyError as error:
            # Not transient (for example a bad query): fail with the driver's message only.
            raise RuntimeError(f"IRIS query failed: {_get_error_message(error)}") from None
