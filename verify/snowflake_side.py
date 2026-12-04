"""Read the Snowflake destination.

Authentication is chosen in the config: `externalbrowser` (SSO; opens a browser window, and with
`cache_sso_token` the token is cached in the OS keychain so later runs skip it), `key_pair`, or
`password`. Secrets come from environment variables or a local config file, never from the repo.
"""

import os
import re

import snowflake.connector

from .canon import kind_for_snowflake_type


def _private_key_der(path: str, passphrase: str = None) -> bytes:
    from cryptography.hazmat.primitives import serialization

    with open(path, "rb") as handle:
        key = serialization.load_pem_private_key(
            handle.read(), password=passphrase.encode() if passphrase else None
        )
    return key.private_bytes(
        serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )


def connection_parameters(config: dict) -> dict:
    """Keyword arguments for snowflake.connector.connect, built from the `snowflake` config block."""
    params = {
        "account": config["account"],
        "user": config["user"],
        "role": config.get("role"),
        "warehouse": config.get("warehouse"),
        "database": config["database"],
        "login_timeout": 120,
    }
    method = config.get("authenticator", "externalbrowser")
    if method == "externalbrowser":
        params["authenticator"] = "externalbrowser"
        params["external_browser_timeout"] = 120
        params["client_store_temporary_credential"] = bool(config.get("cache_sso_token", True))
    elif method == "key_pair":
        passphrase = os.environ.get(config.get("private_key_passphrase_env", "")) or config.get(
            "private_key_passphrase"
        )
        params["private_key"] = _private_key_der(config["private_key_path"], passphrase)
    elif method == "password":
        params["password"] = os.environ.get(config.get("password_env", "")) or config["password"]
    else:
        raise ValueError(
            f"unknown authenticator {method!r}: use externalbrowser, key_pair or password"
        )
    return {k: v for k, v in params.items() if v is not None}


def connect(config: dict):
    return snowflake.connector.connect(**connection_parameters(config))


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


class SnowflakeSide:
    """Catalog, counts and rows of the destination tables."""

    def __init__(self, connection, database: str):
        self.cursor = connection.cursor()
        self.database = database
        self._catalog = None

    def catalog(self, schema_pattern: str) -> dict:
        """{(SCHEMA, TABLE): [(COLUMN, kind), ...]} for base tables in schemas matching a regex."""
        self.cursor.execute(
            "SELECT c.table_schema, c.table_name, c.column_name, c.data_type, c.numeric_scale "
            "FROM information_schema.columns c JOIN information_schema.tables t "
            "ON t.table_schema = c.table_schema AND t.table_name = c.table_name "
            "WHERE t.table_type = 'BASE TABLE' AND REGEXP_LIKE(c.table_schema, %s) "
            "ORDER BY c.table_schema, c.table_name, c.ordinal_position",
            (schema_pattern,),
        )
        found = {}
        for schema, table, column, data_type, scale in self.cursor.fetchall():
            found.setdefault((schema, table), []).append(
                (column, kind_for_snowflake_type(data_type, scale))
            )
        return found

    def _ref(self, schema: str, table: str) -> str:
        return f"{_quote(self.database)}.{_quote(schema)}.{_quote(table)}"

    def count(self, schema: str, table: str, has_deleted_flag: bool) -> int:
        """Rows in a table, not counting rows Fivetran flagged as deleted."""
        where = ' WHERE COALESCE("_FIVETRAN_DELETED", FALSE) = FALSE' if has_deleted_flag else ""
        self.cursor.execute(f"SELECT COUNT(*) FROM {self._ref(schema, table)}{where}")
        return int(self.cursor.fetchone()[0])

    def read(self, schema: str, table: str, columns: list, batch: int = 20_000):
        selected = ", ".join(_quote(c) for c in columns)
        self.cursor.execute(f"SELECT {selected} FROM {self._ref(schema, table)}")
        while True:
            chunk = self.cursor.fetchmany(batch)
            if not chunk:
                return
            yield from chunk


def schema_pattern(connection_schema: str) -> str:
    """Regex for every destination schema of a connection, e.g. auto_h2 -> ^AUTO_H2_.*"""
    return "^" + re.escape(connection_schema.upper()) + "_.*"
