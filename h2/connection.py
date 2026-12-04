# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Connecting to H2 Database: the session class and retries on transient errors."""

# For reading the JDBC driver location from the environment and the connector's own folder
import os

# For waiting between retries
import time

# For ignoring errors while closing a connection or statement that is already broken
from contextlib import suppress

# For calling the H2 JDBC driver (a Java library) from Python
import jpype

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For the constants shared by more than one module
from constants import JDBC_FIRST_INDEX

# For reading and validating the configuration settings
from settings import get_port

__DEFAULT_USERNAME = "sa"
# H2: the JDBC driver jar, unless jar_path or the H2_JAR environment variable names one. The client
# must speak the server's protocol; matching the server version is safest.
__DEFAULT_JAR_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "drivers", "h2.jar")
# Where drivers/installation.sh puts the jar when the connector runs in Fivetran
__INSTALLED_JAR_PATH = "/opt/h2/h2.jar"
# Heap for the in-process JVM that runs the JDBC driver. It holds one fetch of rows at a time.
__JVM_MAX_HEAP_OPTION = "-Xmx512m"
# Retry with exponential backoff: the delay before retry n is __RETRY_BASE_DELAY_SECONDS * 2^(n-1)
__MAX_RETRY_ATTEMPTS = 4
__RETRY_BASE_DELAY_SECONDS = 5
# H2: ErrorCode.CONNECTION_BROKEN_1. H2 reports network failures (refused, timed out, reset) with
# this code, and only these are retried: a wrong database name or password fails at once.
__H2_CONNECTION_BROKEN = 90067


def _find_jar_path(configuration: dict) -> str:
    """
    Find the H2 JDBC driver jar: the `jar_path` setting, then the H2_JAR environment variable, then
    drivers/ next to this file, then the location drivers/installation.sh installs it to in
    Fivetran.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        The path of the jar.
    Raises:
        ValueError: if none of the candidates is a file.
    """
    candidates = [
        configuration.get("jar_path"),
        os.environ.get("H2_JAR"),
        __DEFAULT_JAR_PATH,
        __INSTALLED_JAR_PATH,
    ]
    for path in candidates:
        if path and os.path.isfile(path):
            return path
    raise ValueError(
        "H2 JDBC driver jar not found. Set jar_path in the configuration or the H2_JAR "
        "environment variable, or place the jar at "
        f"{__DEFAULT_JAR_PATH} or {__INSTALLED_JAR_PATH}"
    )


def _start_jvm(jar: str):
    """
    Start the in-process JVM with the H2 jar on its classpath, unless it is already running.
    Args:
        jar: the path of the H2 JDBC jar.
    """
    if jpype.isJVMStarted():
        return
    # convertStrings=True returns Java strings as Python str, converted in JPype's C++ layer
    jpype.startJVM(__JVM_MAX_HEAP_OPTION, classpath=[jar], convertStrings=True)


def _build_jdbc_url(configuration: dict) -> str:
    """
    Build the JDBC URL of the H2 TCP server.
    H2: IFEXISTS=TRUE never creates an empty database if the name is wrong (servers started with
    -ifNotExists would otherwise create one).
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        The JDBC URL. It holds no credentials.
    """
    return (
        f"jdbc:h2:tcp://{configuration['host']}:{get_port(configuration)}/"
        f"{configuration['database']};IFEXISTS=TRUE"
    )


def _is_transient_error(error) -> bool:
    """
    Tell whether an H2 error is a network failure that can clear up by itself.
    Args:
        error: a java.sql.SQLException raised through JPype.
    Returns:
        True for H2 error 90067 (connection broken).
    """
    return error.getErrorCode() == __H2_CONNECTION_BROKEN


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


def _open_connection(configuration: dict, url: str):
    """
    Open one read-only JDBC connection to the H2 TCP server.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
        url: the JDBC URL built by _build_jdbc_url.
    Returns:
        An open java.sql.Connection.
    """
    driver_manager = jpype.JClass("java.sql.DriverManager")
    properties = jpype.JClass("java.util.Properties")()
    properties.setProperty("user", configuration.get("username") or __DEFAULT_USERNAME)
    properties.setProperty("password", configuration.get("password") or "")
    connection = driver_manager.getConnection(url, properties)
    connection.setReadOnly(True)
    return connection


def _connect(configuration: dict):
    """
    Open a connection, retrying network failures (H2 error 90067) with exponential backoff.
    Any other failure, such as a wrong database name or password, fails at once without a retry.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        An open java.sql.Connection.
    Raises:
        RuntimeError: if H2 rejects the connection for a reason that a retry cannot fix, or the
            server cannot be reached after the last attempt.
    """
    _start_jvm(_find_jar_path(configuration))
    sql_exception = jpype.JClass("java.sql.SQLException")
    url = _build_jdbc_url(configuration)
    for attempt in range(1, __MAX_RETRY_ATTEMPTS + 1):
        try:
            return _open_connection(configuration, url)
        except sql_exception as error:
            # JPype raises the Java exception; its message names the cause.
            if not _is_transient_error(error):
                raise RuntimeError(f"Could not connect to H2 at {url}: {error}") from None
            if attempt == __MAX_RETRY_ATTEMPTS:
                raise RuntimeError(
                    f"Could not connect to H2 at {url} after {__MAX_RETRY_ATTEMPTS} attempts: "
                    f"{error}"
                ) from None
            _wait_before_retry("Connecting to H2", attempt, str(error))


class H2Session:
    """Holds the open H2 connection and what is needed to open a new one after it breaks."""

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
        Replace the connection with a new one. A connection that H2 reported as broken cannot be
        used again, so a query can only be tried again on a new connection.
        Raises:
            RuntimeError: if the new connection cannot be opened (see _connect).
        """
        self.close()
        self.connection = _connect(self.configuration)

    def close(self):
        """Close the connection, ignoring errors from one that is already broken."""
        with suppress(jpype.JClass("java.sql.SQLException")):
            self.connection.close()


def close_statement(statement):
    """
    Close a JDBC statement, ignoring errors from one whose connection is already broken.
    Args:
        statement: a java.sql.PreparedStatement, or None if it was never created.
    """
    if statement is None:
        return
    with suppress(jpype.JClass("java.sql.SQLException")):
        statement.close()


def _bind_params(statement, params: list):
    """
    Bind query parameters. Strings are bound as text and cast by the SQL (see build_param_expr);
    binary values are given as hex text and bound as bytes.
    Args:
        statement: a java.sql.PreparedStatement.
        params: a list of (value, kind) pairs, where kind is 'bytes' or 'string'.
    """
    for index, (value, kind) in enumerate(params, JDBC_FIRST_INDEX):
        if kind == "bytes":
            statement.setBytes(index, jpype.JArray(jpype.JByte)(bytes.fromhex(value)))
        else:
            statement.setString(index, None if value is None else str(value))


def start_query(session: H2Session, sql: str, params: list, fetch_size: int = None):
    """
    Prepare and execute a query, retrying a broken connection with exponential backoff.
    This only covers starting the query, before any of its rows has been read, so a retry can never
    skip or repeat a row. A failure while rows are being read is not retried.
    Args:
        session: the session whose connection runs the query. It is reconnected before a retry.
        sql: the SQL text to run. It is never logged, because it can hold key values.
        params: a list of (value, kind) pairs to bind (see _bind_params).
        fetch_size: rows per network round trip, or None for the driver's default.
    Returns:
        A (statement, result set) tuple. The caller closes the statement.
    Raises:
        RuntimeError: if the query still cannot be started after the last attempt.
    """
    sql_exception = jpype.JClass("java.sql.SQLException")
    for attempt in range(1, __MAX_RETRY_ATTEMPTS + 1):
        statement = None
        try:
            statement = session.connection.prepareStatement(sql)
            if fetch_size:
                statement.setFetchSize(fetch_size)
            _bind_params(statement, params)
            return statement, statement.executeQuery()
        except sql_exception as error:
            close_statement(statement)
            if not _is_transient_error(error):
                raise
            if attempt == __MAX_RETRY_ATTEMPTS:
                raise RuntimeError(
                    f"Could not start an H2 query after {__MAX_RETRY_ATTEMPTS} attempts: {error}"
                ) from None
            _wait_before_retry("Starting an H2 query", attempt, str(error))
            session.reconnect()


def query(session: H2Session, sql: str, params=()) -> list:
    """
    Run a small query (catalog, MAX, COUNT) and return every value as a string.
    Args:
        session: the session that runs the query.
        sql: the SQL text, with '?' placeholders for params.
        params: a sequence of (value, kind) pairs to bind (see _bind_params).
    Returns:
        A list of row tuples.
    """
    statement, result = start_query(session, sql, list(params))
    try:
        column_count = result.getMetaData().getColumnCount()
        column_indexes = range(JDBC_FIRST_INDEX, column_count + JDBC_FIRST_INDEX)
        rows = []
        while result.next():
            rows.append(tuple(result.getString(index) for index in column_indexes))
        return rows
    finally:
        close_statement(statement)
