# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Connecting to Exasol: the session class and retries on transient errors."""

# For turning off certificate checks when validate_certificate is false
import ssl

# For waiting between retries
import time

# For ignoring errors while closing a connection that is already broken
from contextlib import suppress

# For connecting to Exasol and reading its result sets
import pyexasol

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For reading and validating the configuration settings
from settings import get_port, is_certificate_validated

__FETCH_SIZE_BYTES = 10 * 1024 * 1024
# Exasol: seconds to wait for a server response. An ORDER BY over a large table runs before the
# first rows come back, so this is far above pyexasol's 30 s default.
__SOCKET_TIMEOUT_SECONDS = 3600
# Retry with exponential backoff: the delay before retry n is __RETRY_BASE_DELAY_SECONDS * 2^(n-1)
__MAX_RETRY_ATTEMPTS = 3
__RETRY_BASE_DELAY_SECONDS = 5
# Errors that can clear up by themselves: the server is unreachable or the connection dropped
__TRANSIENT_ERRORS = (pyexasol.ExaConnectionError, pyexasol.ExaCommunicationError)
# Exasol: every session renders and parses timestamps and dates in these formats (full nanosecond
# precision, so keyset values round-trip exactly) and in UTC, so TIMESTAMP WITH LOCAL TIME ZONE
# values come back as UTC.
__SESSION_SETTINGS = (
    "ALTER SESSION SET TIME_ZONE = 'UTC'",
    "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9'",
    "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD'",
    "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'",
)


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


def _open_connection(configuration: dict):
    """
    Open one connection to Exasol and apply the session settings.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        An open pyexasol connection.
    """
    kwargs = {}
    if not is_certificate_validated(configuration):
        # For servers with a self-signed certificate. The connection is still encrypted.
        kwargs["websocket_sslopt"] = {"cert_reqs": ssl.CERT_NONE}
    connection = pyexasol.connect(
        dsn=f"{configuration['host']}:{get_port(configuration)}",
        user=configuration["username"],
        password=configuration["password"],
        encryption=True,
        autocommit=True,
        fetch_size_bytes=__FETCH_SIZE_BYTES,
        socket_timeout=__SOCKET_TIMEOUT_SECONDS,
        client_name="fivetran-connector-sdk",
        # Without verbose_error, a failed query's error text leaves out the SQL, which holds key
        # values as literals.
        verbose_error=False,
        # Exasol: no fetch_mapper. Values arrive as JSON (int, float, bool, str); the connector
        # converts them itself and keeps the raw strings as keyset values, because a Python
        # datetime would truncate TIMESTAMP(9) values to microseconds and break the keyset
        # comparison.
        **kwargs,
    )
    for statement in __SESSION_SETTINGS:
        connection.execute(statement)
    return connection


def _connect(configuration: dict):
    """
    Open a connection, retrying transient network failures with exponential backoff.
    Bad credentials fail at once, without a retry.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        An open pyexasol connection.
    Raises:
        RuntimeError: if Exasol rejects the credentials, or the server cannot be reached after
            the last attempt.
    """
    for attempt in range(1, __MAX_RETRY_ATTEMPTS + 1):
        try:
            return _open_connection(configuration)
        except pyexasol.ExaAuthError as error:
            raise RuntimeError(
                f"Exasol rejected the username or password: {error.message}"
            ) from None
        except pyexasol.ExaConnectionDsnError as error:
            # A malformed host or port cannot clear up by itself, so fail at once.
            raise RuntimeError(
                f"The host or port is not a valid Exasol address: {error.message}"
            ) from None
        except __TRANSIENT_ERRORS as error:
            if attempt == __MAX_RETRY_ATTEMPTS:
                raise RuntimeError(
                    f"Could not connect to Exasol at {configuration['host']}:"
                    f"{get_port(configuration)} after {__MAX_RETRY_ATTEMPTS} attempts: "
                    f"{error.message}"
                ) from None
            _wait_before_retry("Connecting to Exasol", attempt, error.message)


class ExasolSession:
    """Holds the open Exasol connection and what is needed to open a new one after it drops."""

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
        Replace the connection with a new one. pyexasol closes a connection after a
        communication error, so a query can only be tried again on a new connection.
        Raises:
            RuntimeError: if the new connection cannot be opened (see _connect).
        """
        self.close()
        self.connection = _connect(self.configuration)

    def close(self):
        """Close the connection, ignoring errors from one that is already broken."""
        with suppress(pyexasol.ExaError):
            self.connection.close()


def execute_with_retry(session: ExasolSession, sql: str):
    """
    Start a query, retrying on a transient connection error with exponential backoff.
    This only covers starting the query, before any of its rows has been read, so a retry can never
    skip or repeat a row. A failure while rows are being fetched is not retried.
    Args:
        session: the session whose connection runs the query. It is reconnected before a retry.
        sql: the SQL text to run. It is never logged, because it can hold key values.
    Returns:
        The pyexasol statement, with its result set ready to be read.
    Raises:
        RuntimeError: if the query still cannot be started after the last attempt.
    """
    for attempt in range(1, __MAX_RETRY_ATTEMPTS + 1):
        try:
            return session.connection.execute(sql)
        except __TRANSIENT_ERRORS as error:
            if attempt == __MAX_RETRY_ATTEMPTS:
                raise RuntimeError(
                    f"Could not start an Exasol query after {__MAX_RETRY_ATTEMPTS} attempts: "
                    f"{error.message}"
                ) from None
            _wait_before_retry("Starting an Exasol query", attempt, error.message)
            session.reconnect()
        except pyexasol.ExaError as error:
            # Not transient (for example a bad query): fail with the server's message only.
            raise RuntimeError(f"Exasol query failed: {error.message}") from None


def fetch_catalog_rows(session: ExasolSession, sql: str) -> list:
    """
    Run a catalog query and return all its rows. Never passes query parameters: pyexasol formats
    parameters with str.format, which would misread braces in quoted identifiers or literals.
    Args:
        session: the session that runs the query.
        sql: the catalog query.
    Returns:
        A list of rows.
    """
    statement = execute_with_retry(session, sql)
    try:
        # Bounded: a catalog query returns one row per table, column or key, not table data.
        return statement.fetchall()
    finally:
        with suppress(pyexasol.ExaError):
            statement.close()
