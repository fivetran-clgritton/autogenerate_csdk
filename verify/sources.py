"""Read source tables.

LiveSource asks the deployed connector's public `schema()` function which tables it syncs and what
their primary keys are, then reads the data itself with the database's own driver (readers.py).
So the harness follows the deployed connector code through its public contract only, and a bug in
the connector's own reading code cannot hide in the check. DumpSource replays a file written by
`dump_source`, so a source can be read on one machine (the test VM has every driver) and compared
on another (a laptop can reach Snowflake with SSO).
"""

import gzip
import importlib.util
import json
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass
class SourceTable:
    schema: str
    table: str
    columns: list
    primary_key: list

    @property
    def key(self) -> str:
        return f"{self.schema}.{self.table}"


def primary_key_of(definition: dict) -> list:
    """The primary key columns of a table definition from the connector's schema().

    A table the connector syncs without a key (insert-only) has no "primary_key" entry at all.
    """
    return list(definition.get("primary_key") or [])


def prestart_jvm(config_paths: list):
    """Start one JVM whose classpath holds every JDBC jar the given source configs name.

    H2 and CUBRID both run their JDBC driver through JPype, and a JVM can be started only once per
    process, so a run that reads both needs all jars on the classpath from the start. The
    connectors skip their own startup when a JVM is already running.
    """
    jars = []
    for path in config_paths:
        with open(path) as handle:
            config = json.load(handle)
        for key in ("jar_path", "jdbc_jar"):
            jar = config.get(key)
            if jar and os.path.isfile(jar) and jar not in jars:
                jars.append(jar)
    if not jars:
        return
    import jpype

    if not jpype.isJVMStarted():
        jpype.startJVM("-Xmx1g", classpath=jars, convertStrings=True)


def _load_module(path: str):
    """Load a deployed connector.py. The connector may import sibling modules (settings, sync, ...)
    by bare name, and every connector has siblings of the same names, so the folder goes on
    sys.path only while loading and those names are dropped from sys.modules before and after."""
    folder = os.path.dirname(os.path.abspath(path))
    siblings = {
        os.path.splitext(f)[0] for f in os.listdir(folder) if f.endswith(".py") and f != "connector.py"
    }

    def forget():
        for sibling in siblings:
            sys.modules.pop(sibling, None)

    name = "verify_connector_" + re.sub(r"\W", "_", path)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    forget()
    sys.path.insert(0, folder)
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(folder)
        forget()
    return module


class LiveSource:
    """A source database: table list and keys from the connector's schema(), data from a reader."""

    def __init__(self, name: str, module_path: str, config_path: str):
        self.name = name
        self.module_path = module_path
        self.config_path = config_path
        self.reader = None
        self._tables = []
        self._types = {}

    def open(self):
        from .readers import READERS

        with open(self.config_path) as handle:
            config = json.load(handle)
        self.config = config
        definitions = _load_module(self.module_path).schema(config)
        self.reader = READERS[self.name](config)
        self.reader.open()
        for definition in definitions:
            schema, table = definition["schema"], definition["table"]
            columns = self.reader.columns(schema, table)
            self._types[f"{schema}.{table}"] = dict(columns)
            self._tables.append(
                SourceTable(schema, table, [c for c, _ in columns], primary_key_of(definition))
            )

    def close(self):
        if self.reader is not None:
            self.reader.close()

    def tables(self) -> list:
        return self._tables

    def count(self, table: SourceTable) -> int:
        return self.reader.count(table.schema, table.table)

    def rows(self, table: SourceTable, columns: list):
        return self.reader.rows(table.schema, table.table, columns, self._types[table.key])

    def column_types(self, table: SourceTable) -> dict:
        """Source type of each column, lower case, as the database's catalog reports it."""
        return dict(self._types[table.key])

    def inventory(self):
        """(schema, table) pairs the database catalog lists in the schemas the connector syncs
        (plus any named in its `schemas` setting), so a table the connector left out shows up."""
        wanted = {t.schema.lower() for t in self._tables}
        wanted |= {
            s.strip().lower() for s in (self.config.get("schemas") or "").split(",") if s.strip()
        }
        return sorted((s, t) for s, t in self.reader.inventory() if s.lower() in wanted)


def _json_default(value):
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    return str(value)


def dump_source(source, path: str, max_rows: int = None) -> dict:
    """Write every table the connector syncs, plus the inventory, to a gzip JSON file."""
    tables = []
    for table in source.tables():
        count = source.count(table)
        entry = {
            "schema": table.schema,
            "table": table.table,
            "columns": table.columns,
            "primary_key": table.primary_key,
            "types": source.column_types(table),
            "count": count,
            "rows": None,
        }
        if max_rows is None or count <= max_rows:
            entry["rows"] = [list(r) for r in source.rows(table, table.columns)]
        tables.append(entry)
    inventory = source.inventory()
    payload = {
        "connector": source.name,
        "taken_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "inventory": [list(p) for p in inventory] if inventory is not None else None,
        "tables": tables,
    }
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        json.dump(payload, handle, default=_json_default)
    return {"tables": len(tables), "rows": sum(len(t["rows"] or []) for t in tables)}


class DumpSource:
    """A source replayed from a dump file."""

    def __init__(self, path: str):
        with gzip.open(path, "rt", encoding="utf-8") as handle:
            self._data = json.load(handle)
        self.name = self._data["connector"]
        self.taken_at = self._data["taken_at"]
        self._tables = {f"{t['schema']}.{t['table']}": t for t in self._data["tables"]}

    def open(self):
        pass

    def close(self):
        pass

    def tables(self) -> list:
        return [
            SourceTable(t["schema"], t["table"], t["columns"], t["primary_key"])
            for t in self._data["tables"]
        ]

    def count(self, table: SourceTable) -> int:
        return self._tables[table.key]["count"]

    def rows(self, table: SourceTable, columns: list):
        entry = self._tables[table.key]
        if entry["rows"] is None:
            return None
        positions = [entry["columns"].index(c) for c in columns]
        return [tuple(r[p] for p in positions) for r in entry["rows"]]

    def column_types(self, table: SourceTable) -> dict:
        return self._tables[table.key].get("types", {})

    def inventory(self):
        inventory = self._data.get("inventory")
        return None if inventory is None else [tuple(p) for p in inventory]
