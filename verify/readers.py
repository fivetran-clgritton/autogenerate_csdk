"""Read source databases directly, without the connectors' private code.

The harness gets *which* tables to check (and their primary keys) from the deployed connector's
public `schema()` function. The data it compares against Snowflake is read here, with the
database's own driver, so a bug in a connector's reading code cannot also hide in the check.

Every reader offers:
    open(), close()
    columns(schema, table) -> [(column name, lower-case type), ...] in table order
    count(schema, table) -> int
    rows(schema, table, columns, types) -> [tuple, ...]   (types: {column: type} from columns())
    inventory() -> [(schema, table), ...]   every base table the catalog lists, for the schemas the
                                             connector syncs plus any named in its `schemas` setting

The catalog queries are the ones the deployed connectors use.
"""

import os
import re
import socket
import ssl
import tempfile


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _ref(schema: str, table: str) -> str:
    return f"{_quote(schema)}.{_quote(table)}"


def _schema_filter(config: dict) -> set:
    return {s.strip().lower() for s in (config.get("schemas") or "").split(",") if s.strip()}


class Reader:
    """Common behaviour; subclasses supply the connection and the catalog SQL."""

    inventory_sql = ""  # SELECT schema, table for every base table
    columns_sql = ""  # parameters: (schema, table); returns name, type
    system_schemas = frozenset()

    def __init__(self, config: dict):
        self.config = config

    def open(self):
        raise NotImplementedError

    def close(self):
        raise NotImplementedError

    def _fetch(self, sql: str, params=()) -> list:
        raise NotImplementedError

    def columns(self, schema: str, table: str) -> list:
        rows = self._fetch(self.columns_sql, (schema, table))
        return [(name, self._base_type(kind)) for name, kind in rows]

    @staticmethod
    def _base_type(kind) -> str:
        return str(kind or "").lower()

    def count(self, schema: str, table: str) -> int:
        return int(self._fetch(f"SELECT COUNT(*) FROM {_ref(schema, table)}")[0][0])

    def rows(self, schema: str, table: str, columns: list, types: dict) -> list:
        selected = ", ".join(_quote(c) for c in columns)
        return [tuple(r) for r in self._fetch(f"SELECT {selected} FROM {_ref(schema, table)}")]

    def inventory(self) -> list:
        wanted = _schema_filter(self.config)
        found = [(s, t) for s, t in self._fetch(self.inventory_sql)]
        return sorted(
            (s, t)
            for s, t in found
            if (s.lower() in wanted if wanted else s.lower() not in self.system_schemas)
        )


class JdbcReader(Reader):
    """Shared JDBC (through JPype) behaviour for H2 and CUBRID. The JVM must already be running
    with the driver jar on its classpath (see sources.prestart_jvm)."""

    binary_types = frozenset()
    collection_types = frozenset()
    read_only = True  # writers.py turns this off

    def _url(self) -> str:
        raise NotImplementedError

    def open(self):
        import jpype

        manager = jpype.JClass("java.sql.DriverManager")
        properties = jpype.JClass("java.util.Properties")()
        properties.setProperty("user", self.config.get("username") or "")
        properties.setProperty("password", self.config.get("password") or "")
        self.conn = manager.getConnection(self._url(), properties)
        self.conn.setReadOnly(self.read_only)

    def close(self):
        self.conn.close()

    def _fetch(self, sql: str, params=()) -> list:
        statement = self.conn.prepareStatement(sql)
        try:
            for index, value in enumerate(params, 1):
                statement.setString(index, value)
            result = statement.executeQuery()
            width = result.getMetaData().getColumnCount()
            rows = []
            while result.next():
                rows.append(tuple(result.getString(i) for i in range(1, width + 1)))
            return rows
        finally:
            statement.close()

    def _getter(self, kind: str) -> str:
        if kind in self.binary_types:
            return "getBytes"
        if kind in self.collection_types:
            return "getObject"
        return "getString"

    @staticmethod
    def _collection(value) -> list:
        items = []
        for item in value:
            if item is None or isinstance(item, (str, bool)):
                items.append(item)
            elif isinstance(item, int):
                items.append(int(item))
            elif isinstance(item, float):
                items.append(float(item))
            elif hasattr(item, "toPlainString"):
                items.append(str(item.toPlainString()))
            else:
                items.append(str(item))
        return items

    def rows(self, schema: str, table: str, columns: list, types: dict) -> list:
        getters = [self._getter(types.get(c, "")) for c in columns]
        sql = f"SELECT {', '.join(_quote(c) for c in columns)} FROM {_ref(schema, table)}"
        statement = self.conn.prepareStatement(sql)
        try:
            result = statement.executeQuery()
            rows = []
            while result.next():
                row = []
                for index, getter in enumerate(getters, 1):
                    value = getattr(result, getter)(index)
                    if value is None:
                        row.append(None)
                    elif getter == "getBytes":
                        row.append(bytes(value))
                    elif getter == "getObject":
                        row.append(self._collection(value))
                    else:
                        row.append(value)
                rows.append(tuple(row))
            return rows
        finally:
            statement.close()


class H2Reader(JdbcReader):
    inventory_sql = (
        "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
        "WHERE TABLE_TYPE = 'BASE TABLE'"
    )
    columns_sql = (
        "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION"
    )
    system_schemas = frozenset({"information_schema"})
    binary_types = frozenset({"binary", "binary varying", "binary large object", "java_object"})

    def _url(self) -> str:
        port = self.config.get("port") or "9092"
        return (
            f"jdbc:h2:tcp://{self.config['host']}:{port}/{self.config['database']};IFEXISTS=TRUE"
        )


class CubridReader(JdbcReader):
    inventory_sql = (
        "SELECT owner_name, class_name FROM db_class "
        "WHERE class_type = 'CLASS' AND is_system_class = 'NO' "
        "AND class_name NOT IN (SELECT partition_class_name FROM db_partition)"
    )
    columns_sql = (
        "SELECT attr_name, data_type FROM db_attribute "
        "WHERE owner_name = ? AND class_name = ? AND attr_type = 'INSTANCE' ORDER BY def_order"
    )
    binary_types = frozenset({"bit", "varbit", "blob"})
    collection_types = frozenset({"set", "multiset", "sequence"})

    def _url(self) -> str:
        port = int(self.config.get("port") or 33000)
        return (
            f"jdbc:cubrid:{self.config['host']}:{port}:{self.config['database']}:::"
            "?zeroDateTimeBehavior=convertToNull"
        )


class ExasolReader(Reader):
    inventory_sql = "SELECT TABLE_SCHEMA, TABLE_NAME FROM EXA_ALL_TABLES"
    columns_sql = (
        "SELECT COLUMN_NAME, COLUMN_TYPE FROM EXA_ALL_COLUMNS "
        "WHERE COLUMN_SCHEMA = '{schema}' AND COLUMN_TABLE = '{table}' "
        "AND COLUMN_OBJECT_TYPE = 'TABLE' ORDER BY COLUMN_ORDINAL_POSITION"
    )

    def open(self):
        import pyexasol

        kwargs = {}
        if str(self.config.get("validate_certificate", "true")).lower() == "false":
            kwargs["websocket_sslopt"] = {"cert_reqs": ssl.CERT_NONE}  # self-signed certificate
        port = self.config.get("port") or "8563"
        self.conn = pyexasol.connect(
            dsn=f"{self.config['host']}:{port}",
            user=self.config["username"],
            password=self.config["password"],
            encryption=True,
            autocommit=True,
            client_name="verify-harness",
            verbose_error=False,
            **kwargs,
        )
        # Same as the connector: TIMESTAMP WITH LOCAL TIME ZONE values come back in the session
        # time zone, so without this they are read in the server's local time, not UTC.
        self.conn.execute("ALTER SESSION SET TIME_ZONE = 'UTC'")

    def close(self):
        self.conn.close()

    def _fetch(self, sql: str, params=()) -> list:
        return [tuple(r) for r in self.conn.execute(sql).fetchall()]

    def columns(self, schema: str, table: str) -> list:
        sql = self.columns_sql.format(
            schema=schema.replace("'", "''"), table=table.replace("'", "''")
        )
        return [(name, self._base_type(kind)) for name, kind in self._fetch(sql)]

    @staticmethod
    def _base_type(kind) -> str:
        """'TIMESTAMP(3) WITH LOCAL TIME ZONE' -> 'timestamp with local time zone' (the zone words
        matter to the type check, so only the parenthesised sizes are dropped)."""
        return " ".join(re.sub(r"\(.*?\)", "", str(kind or "")).lower().split())


class MimerReader(Reader):
    inventory_sql = (
        "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
        "WHERE TABLE_TYPE = 'BASE TABLE'"
    )
    columns_sql = (
        "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION"
    )
    system_schemas = frozenset({"information_schema", "system", "definition_schema", "mimer"})
    read_only = True  # writers.py turns this off

    def open(self):
        import mimerpy

        port = self.config.get("port") or "1360"
        socket.create_connection((self.config["host"], int(port)), timeout=15).close()
        database = self.config["database"]
        folder = tempfile.mkdtemp(prefix="verify_sqlhosts_")
        path = os.path.join(folder, "sqlhosts")
        with open(path, "w") as handle:
            handle.write(
                f"REMOTE:\n   {database}    {self.config['host']}    ''    ''    {port}\n"
            )
        os.environ["MIMER_SQLHOSTS"] = path
        self.conn = mimerpy.connect(
            dsn=database,
            user=self.config.get("username") or "SYSADM",
            password=self.config["password"],
            readonly=self.read_only,
        )

    def close(self):
        self.conn.close()

    def _fetch(self, sql: str, params=()) -> list:
        cursor = self.conn.cursor()
        try:
            cursor.execute(sql, list(params)) if params else cursor.execute(sql)
            return [tuple(r) for r in cursor.fetchall()]
        finally:
            cursor.close()
            self.conn.commit()  # end the read-only transaction


class IrisReader(Reader):
    inventory_sql = (
        "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
        "WHERE TABLE_TYPE = 'BASE TABLE'"
    )
    columns_sql = (
        "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :table ORDER BY ORDINAL_POSITION"
    )
    system_schemas = frozenset({"information_schema", "sqlsys", "ens", "hs", "ensportal"})

    def open(self):
        from sqlalchemy import create_engine
        from sqlalchemy.engine import URL

        url = URL.create(
            "iris",
            username=self.config.get("username") or "_SYSTEM",
            password=self.config["password"],
            host=self.config["host"],
            port=int(self.config.get("port") or 1972),
            database=self.config.get("namespace") or "USER",
        )
        # sqlalchemy-iris 0.19.1 / 0.20.0 read "hostname", not "host", from the connect arguments
        engine = create_engine(
            url, connect_args={"hostname": self.config["host"]}, hide_parameters=True
        )
        self.conn = engine.connect()

    def close(self):
        self.conn.close()

    def _fetch(self, sql: str, params=()) -> list:
        from sqlalchemy import text

        return [tuple(r) for r in self.conn.execute(text(sql), params or None).fetchall()]

    def columns(self, schema: str, table: str) -> list:
        rows = self._fetch(self.columns_sql, {"schema": schema, "table": table})
        return [(name, self._base_type(kind)) for name, kind in rows]


READERS = {
    "h2": H2Reader,
    "cubrid": CubridReader,
    "exasol": ExasolReader,
    "mimer": MimerReader,
    "iris": IrisReader,
}
