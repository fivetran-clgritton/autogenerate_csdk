# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Connecting to CUBRID: the session class and retries on transient errors."""

# For finding the default JDBC jar next to this file and reading the CUBRID_JDBC_JAR variable
import os

# For waiting between retries
import time

# For binding query parameters into the statement
from functools import partial

# For ignoring errors while closing a connection that is already broken
from contextlib import suppress

# For connecting to CUBRID through its JDBC driver
import jpype

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For the constants shared by more than one module
from constants import BINARY_TYPES, INTEGER_TYPES

# For reading and validating the configuration settings
from settings import get_port

# Retry with exponential backoff: the delay before retry n is __RETRY_BASE_DELAY_SECONDS * 2^(n-1)
__MAX_RETRY_ATTEMPTS = 3
__RETRY_BASE_DELAY_SECONDS = 5
# CUBRID: the JDBC driver reports every failure as a SQLException, so the kind of failure is read
# from the message (lower-cased) and from the SQL state. Connection problems that can clear up by
# themselves: the broker or database is unreachable, restarting, or the connection dropped.
__TRANSIENT_ERROR_MARKERS = (
    "cannot connect",
    "failed to connect",
    "communicat",
    "connection refused",
    "connection reset",
    "timed out",
    "broken pipe",
    "no route to host",
    "network is unreachable",
)
# SQL state class 08 is "connection exception"
__CONNECTION_SQL_STATE_PREFIX = "08"
# Errors that retrying cannot fix: the user or password is wrong or not allowed in
__AUTH_ERROR_MARKERS = ("password", "authoriz", "authenticat", "access denied")
__DEFAULT_JDBC_JAR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "drivers", "cubrid_jdbc.jar"
)
# Where drivers/installation.sh puts the jar when the connector runs in Fivetran
__INSTALLED_JDBC_JAR = "/opt/cubrid/cubrid_jdbc.jar"
__JDBC_DRIVER_CLASS = "cubrid.jdbc.driver.CUBRIDDriver"
__JVM_MAX_HEAP_MB = 512


def _find_jdbc_jar(configuration: dict) -> str:
    """
    Find the CUBRID JDBC jar: the `jdbc_jar` setting, then CUBRID_JDBC_JAR, then drivers/ next to
    this file, then the location drivers/installation.sh installs it to in Fivetran.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        The path of the jar.
    Raises:
        ValueError: if there is no file at that path.
    """
    explicit = configuration.get("jdbc_jar") or os.environ.get("CUBRID_JDBC_JAR")
    if explicit:
        if not os.path.isfile(explicit):
            raise ValueError(f"CUBRID JDBC jar not found at {explicit}; check jdbc_jar")
        return explicit
    for path in (__DEFAULT_JDBC_JAR, __INSTALLED_JDBC_JAR):
        if os.path.isfile(path):
            return path
    raise ValueError(
        f"CUBRID JDBC jar not found at {__DEFAULT_JDBC_JAR} or {__INSTALLED_JDBC_JAR}; "
        "set jdbc_jar in the configuration"
    )


def _start_jvm(jar: str):
    """
    Start the Java virtual machine with the CUBRID jar on its class path, once per process.
    Args:
        jar: the path of the CUBRID JDBC jar.
    """
    if jpype.isJVMStarted():
        return  # schema() and update() can run in one process; a JVM cannot be restarted
    # convertStrings: java.lang.String values arrive as Python str (NULL as None)
    jpype.startJVM(f"-Xmx{__JVM_MAX_HEAP_MB}m", classpath=[jar], convertStrings=True)


def _build_jdbc_url(configuration: dict) -> str:
    """
    Build the JDBC URL of the database.
    CUBRID: zero dates ('0000-00-00') otherwise make the driver throw while fetching a whole batch.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        The URL. It holds no user name or password.
    """
    return (
        f"jdbc:cubrid:{configuration['host']}:{int(get_port(configuration))}:"
        f"{configuration['database']}:::?zeroDateTimeBehavior=convertToNull"
    )


def get_error_message(error) -> str:
    """
    Read the message of a Java exception.
    Args:
        error: a jpype.JException.
    Returns:
        The message, or an empty string when there is none.
    """
    return str(error.getMessage() or "")


def _contains_marker(error, markers: tuple) -> bool:
    """
    Tell whether a Java exception's message contains any of the markers.
    Args:
        error: a jpype.JException.
        markers: lower-case text fragments.
    Returns:
        True if the lower-cased message contains one of them.
    """
    message = get_error_message(error).lower()
    return any(marker in message for marker in markers)


def _is_auth_error(error) -> bool:
    """
    Tell whether a Java exception means the user or password was rejected.
    Args:
        error: a jpype.JException.
    Returns:
        True for bad credentials, which no retry can fix.
    """
    return _contains_marker(error, __AUTH_ERROR_MARKERS)


def _is_transient_error(error) -> bool:
    """
    Tell whether a Java exception is a connection problem that can clear up by itself.
    Args:
        error: a jpype.JException.
    Returns:
        True if the message names a connection problem or the SQL state is in class 08.
    """
    if _contains_marker(error, __TRANSIENT_ERROR_MARKERS):
        return True
    get_sql_state = getattr(error, "getSQLState", None)
    sql_state = str(get_sql_state() or "") if callable(get_sql_state) else ""
    return sql_state.startswith(__CONNECTION_SQL_STATE_PREFIX)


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
    Open one read-only JDBC connection to CUBRID.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        An open java.sql.Connection.
    """
    driver_manager = jpype.JClass("java.sql.DriverManager")
    properties = jpype.JClass("java.util.Properties")()
    # User and password go in properties, not the URL, whose fields are ':'-separated
    properties.setProperty("user", configuration["username"])
    properties.setProperty("password", configuration.get("password") or "")
    connection = driver_manager.getConnection(_build_jdbc_url(configuration), properties)
    connection.setReadOnly(True)
    return connection


def _handle_connect_failure(configuration: dict, attempt: int, error):
    """
    Decide what a failed connection attempt leads to: a retry (this function returns after the
    backoff delay) or an error.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
        attempt: the number of the attempt that just failed, starting at 1.
        error: the jpype.JException the attempt raised.
    Raises:
        RuntimeError: if CUBRID rejected the credentials, the error is not a transient connection
            problem, or this was the last attempt.
    """
    message = get_error_message(error)
    host = configuration["host"]
    if _is_auth_error(error):
        raise RuntimeError(f"CUBRID rejected the username or password: {message}") from None
    if not _is_transient_error(error):
        raise RuntimeError(f"Could not connect to CUBRID at {host}: {message}") from None
    if attempt == __MAX_RETRY_ATTEMPTS:
        raise RuntimeError(
            f"Could not connect to CUBRID at {host}:{get_port(configuration)} after "
            f"{__MAX_RETRY_ATTEMPTS} attempts: {message}"
        ) from None
    _wait_before_retry("Connecting to CUBRID", attempt, message)


def _connect(configuration: dict):
    """
    Start the JVM and open a connection, retrying transient network failures with exponential
    backoff. Bad credentials fail at once, without a retry.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        An open java.sql.Connection.
    Raises:
        ValueError: if the JDBC jar is not found.
        RuntimeError: if CUBRID rejects the credentials, or cannot be reached after the last
            attempt.
    """
    _start_jvm(_find_jdbc_jar(configuration))
    jpype.JClass(__JDBC_DRIVER_CLASS)  # registers the driver with DriverManager
    for attempt in range(1, __MAX_RETRY_ATTEMPTS + 1):
        try:
            return _open_connection(configuration)
        except jpype.JException as error:
            _handle_connect_failure(configuration, attempt, error)


class CubridSession:
    """Holds the open CUBRID connection and what is needed to open a new one after it drops."""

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
        Replace the connection with a new one, because a connection that failed while a query was
        starting cannot be trusted for the retry.
        Raises:
            RuntimeError: if the new connection cannot be opened (see _connect).
        """
        self.close()
        self.connection = _connect(self.configuration)

    def close(self):
        """Close the connection, ignoring errors from one that is already broken."""
        with suppress(jpype.JException):
            self.connection.close()


def close_quietly(resource):
    """
    Close a JDBC statement, ignoring errors from one that is already broken.
    Args:
        resource: a java.sql.Statement, or None.
    """
    if resource is not None:
        with suppress(jpype.JException):
            resource.close()


def _bind_strings(statement, params: list):
    """
    Bind plain string parameters (catalog queries).
    Args:
        statement: the java.sql.PreparedStatement.
        params: the values, in placeholder order.
    """
    for index, value in enumerate(params, 1):
        statement.setString(index, value)


def bind_parameters(statement, params: list):
    """
    Bind keyset parameters with the Java type that matches each column.
    Args:
        statement: the java.sql.PreparedStatement.
        params: (column spec, value) pairs, in placeholder order. Values come from state: an int
            for integer columns, a hex string for binary columns, text for the rest.
    """
    for index, (column, value) in enumerate(params, 1):
        if column["type"] in INTEGER_TYPES:
            statement.setLong(index, int(value))
        elif column["type"] in BINARY_TYPES:
            statement.setBytes(index, bytes.fromhex(value))
        else:
            statement.setString(index, str(value))


def start_query(session: CubridSession, sql: str, bind_values, fetch_size=None):
    """
    Prepare and execute a query, retrying on a transient connection error with exponential
    backoff. This only covers starting the query, before any of its rows has been read, so a retry
    can never skip or repeat a row. A failure while rows are being fetched is not retried.
    Args:
        session: the session whose connection runs the query. It is reconnected before a retry.
        sql: the SQL text to run. It is never logged, because it can hold key values.
        bind_values: a function that binds the query's parameters into the prepared statement.
        fetch_size: rows per JDBC fetch, or None for the driver default.
    Returns:
        A (statement, result set) tuple. The caller closes both.
    Raises:
        RuntimeError: if the query still cannot be started after the last attempt.
        jpype.JException: for errors that are not transient connection problems.
    """
    for attempt in range(1, __MAX_RETRY_ATTEMPTS + 1):
        statement = None
        try:
            statement = session.connection.prepareStatement(sql)
            if fetch_size:
                statement.setFetchSize(fetch_size)
            bind_values(statement)
            return statement, statement.executeQuery()
        except jpype.JException as error:
            close_quietly(statement)
            if not _is_transient_error(error):
                raise
            if attempt == __MAX_RETRY_ATTEMPTS:
                raise RuntimeError(
                    f"Could not start a CUBRID query after {__MAX_RETRY_ATTEMPTS} attempts: "
                    f"{get_error_message(error)}"
                ) from None
            _wait_before_retry("Starting a CUBRID query", attempt, get_error_message(error))
            session.reconnect()


def fetch_catalog_rows(session: CubridSession, sql: str, params: list = ()) -> list:
    """
    Run a small query and return all its rows.
    Args:
        session: the session that runs the query.
        sql: the query, with '?' placeholders for params.
        params: string values for the placeholders.
    Returns:
        A list of tuples of strings (NULL as None).
    """
    statement, result = start_query(session, sql, partial(_bind_strings, params=params))
    try:
        count = result.getMetaData().getColumnCount()
        rows = []
        while result.next():
            rows.append(tuple(result.getString(index) for index in range(1, count + 1)))
        close_quietly(result)
        return rows
    finally:
        close_quietly(statement)


def get_server_version(session: CubridSession) -> tuple:
    """
    Read the CUBRID server version.
    Args:
        session: the session that runs the query.
    Returns:
        The (major, minor) version as integers.
    """
    version = fetch_catalog_rows(session, "SELECT VERSION()")[0][0]
    return tuple(int(part) for part in version.split(".")[:2])
