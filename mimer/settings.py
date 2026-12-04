# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Reading the connector configuration: parsing the settings into usable values."""

# For checking the values written to the SQLHOSTS file
import re

__DEFAULT_PORT = 1360
__DEFAULT_DATABASE = "mimerdb"
# Mimer: values written into the SQLHOSTS file, so they must be single tokens
__SQLHOSTS_TOKEN_PATTERN = re.compile(r"^[A-Za-z0-9_.:\-]+\Z")


def parse_csv_list(configuration: dict, key: str, default: str = "") -> list:
    """
    Split a comma-separated configuration value into its non-empty, trimmed items.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
        key: the configuration key to read.
        default: the value used when the key is missing or empty.
    Returns:
        A list of the items, in order.
    """
    raw = configuration.get(key) or default
    return [item.strip() for item in raw.split(",") if item.strip()]


def parse_cursor_overrides(configuration: dict) -> dict:
    """
    Read the `cursor_overrides` setting (`schema.table=column` entries).
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        A dict from lower-cased 'schema.table' to the lower-cased cursor column; the column is an
        empty string when the table is forced to a full reload.
    """
    overrides = {}
    for entry in parse_csv_list(configuration, "cursor_overrides"):
        name, _, column = entry.partition("=")
        overrides[name.strip().lower()] = column.strip().lower()
    return overrides


def get_port_text(configuration: dict) -> str:
    """
    Return the configured port as text, or the Mimer default when it is empty.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        The port as a string.
    """
    return str(configuration.get("port") or __DEFAULT_PORT)


def get_port(configuration: dict) -> int:
    """
    Return the configured port as a number, or the Mimer default when it is empty.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        The port number.
    """
    return int(configuration.get("port") or __DEFAULT_PORT)


def get_database(configuration: dict) -> str:
    """
    Return the configured database name, or the Mimer default when it is empty.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        The database name.
    """
    return configuration.get("database") or __DEFAULT_DATABASE


def validate_sqlhosts_tokens(configuration: dict):
    """
    Check that the host and database names can be written into the SQLHOSTS file as single tokens.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Raises:
        ValueError: if the host or database holds anything but letters, digits and . _ - :
    """
    for key in ("host", "database"):
        value = configuration.get(key) or (__DEFAULT_DATABASE if key == "database" else "")
        if not __SQLHOSTS_TOKEN_PATTERN.match(value):
            raise ValueError(f"{key} may contain only letters, digits and . _ - :")


def validate_cursor_overrides(configuration: dict):
    """
    Check that every `cursor_overrides` entry has the form schema.table=column.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Raises:
        ValueError: if an entry has no '=' or no 'schema.' prefix in the table name.
    """
    for entry in parse_csv_list(configuration, "cursor_overrides"):
        name, separator, _ = entry.partition("=")
        if not separator or "." not in name:
            raise ValueError(
                f"Invalid cursor_overrides entry '{entry}': use schema.table=column, "
                "or schema.table= to force a full reload"
            )
