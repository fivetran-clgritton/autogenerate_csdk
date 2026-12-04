# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Reading the connector configuration: parsing the settings into usable values."""

__DEFAULT_PORT = 8563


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


def get_port(configuration: dict) -> str:
    """
    Return the configured port, or the Exasol default when it is empty.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        The port as a string.
    """
    return str(configuration.get("port") or __DEFAULT_PORT)


def is_certificate_validated(configuration: dict) -> bool:
    """
    Tell whether the server certificate must be validated (the default).
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        False only when `validate_certificate` is set to false.
    """
    return str(configuration.get("validate_certificate") or "true").lower() != "false"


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
