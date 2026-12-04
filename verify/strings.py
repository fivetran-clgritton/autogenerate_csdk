"""Do text columns stay text? A small table of strings that look like other types.

The SDK infers the type of a column it was not told about from the values it delivers, so a text
column holding only 'true' / 'false', digits or dates can become BOOLEAN, NUMBER or DATE in
Snowflake. This module creates one table, FTSTR, in a source database and checks every column came
out as text with the exact characters (leading zeros, signs and trailing zeros included):

    setup   create the table and insert the rows that are missing
    (sync)
    check   every column is text in Snowflake and every value is the same string
    drop    remove the table (it is the only object this module writes to)

`setup` and `drop` print their SQL and change nothing without --apply. Every statement is built
from the fixed values below; no input from the config reaches the SQL except the names in
mutation.DIALECTS.
"""

import re
from dataclasses import dataclass

from .mutation import DIALECTS, Dialect, _quote
from .naming import destination_schema, fivetran_name

COLUMNS = ("s_bool", "s_int", "s_code", "s_date", "s_dec")
ROWS = {
    1: ("true", "123", "00123", "2024-01-01", "1.50"),
    2: ("false", "-0045", "01234", "2024-12-31", "2.25"),
    3: ("t", "7", "90210", "1999-12-31", "10.00"),
}
_SAFE = re.compile(r"^[A-Za-z0-9.-]+$")


@dataclass
class Finding:
    column: str
    ok: bool
    detail: str = ""


def table_name(dialect: Dialect) -> str:
    return "FTSTR" if dialect.upper else "ftstr"


class Table:
    """SQL for the FTSTR table of one database."""

    def __init__(self, dialect: Dialect):
        self.d = dialect
        self.name = table_name(dialect)

    def ref(self) -> str:
        return f"{_quote(self.d.schema)}.{_quote(self.name)}"

    def col(self, name: str) -> str:
        return _quote(self.d.column(name))

    def create(self) -> str:
        columns = [f"{self.col('id')} INTEGER PRIMARY KEY"]
        columns += [f"{self.col(c)} VARCHAR(50)" for c in COLUMNS]
        return f"CREATE TABLE {self.ref()} ({', '.join(columns)})"

    def exists(self, row_id: int) -> str:
        return f"SELECT COUNT(*) FROM {self.ref()} WHERE {self.col('id')} = {int(row_id)}"

    def insert(self, row_id: int) -> str:
        values = ROWS[row_id]
        assert all(_SAFE.match(v) for v in values), values
        names = ", ".join([self.col("id")] + [self.col(c) for c in COLUMNS])
        literals = ", ".join([str(int(row_id))] + [f"'{v}'" for v in values])
        return f"INSERT INTO {self.ref()} ({names}) VALUES ({literals})"

    def drop(self) -> str:
        return f"DROP TABLE {self.ref()}"


def run(action: str, writer, dialect: Dialect, dry_run: bool) -> list:
    """Apply setup or drop through a writer; returns the SQL statements, run or not."""
    table, log = Table(dialect), []

    def execute(sql):
        log.append(sql)
        if not dry_run:
            writer.execute(sql)

    present = {(s.lower(), t.lower()) for s, t in writer.inventory()}
    exists = (dialect.schema.lower(), table.name.lower()) in present
    if action == "drop":
        if exists:
            execute(table.drop())
        return log
    if not exists:
        execute(table.create())
    for row_id in ROWS:
        if exists and not int(writer._fetch(table.exists(row_id))[0][0]):
            execute(table.insert(row_id))
        elif not exists:
            execute(table.insert(row_id))
    return log


def check(side, connection_schema: str, dialect: Dialect) -> list:
    """Findings for the FTSTR table in Snowflake; None when it is not there yet."""
    schema = destination_schema(connection_schema, dialect.schema)
    name = fivetran_name(table_name(dialect))
    columns = side.catalog("^" + re.escape(schema) + "$").get((schema, name))
    if columns is None:
        return None
    kinds = dict(columns)
    wanted = [fivetran_name(c) for c in COLUMNS]
    rows = {int(r[0]): r[1:] for r in side.read(schema, name, ["ID"] + wanted)}
    findings = []
    for position, column in enumerate(COLUMNS):
        destination = fivetran_name(column)
        kind = kinds.get(destination)
        if kind is None:
            findings.append(Finding(column, False, "column is missing in Snowflake"))
            continue
        if kind != "text":
            findings.append(Finding(column, False, f"typed {kind} in Snowflake, not text"))
            continue
        wrong = [
            f"id {i}: {ROWS[i][position]!r} -> {rows.get(i, (None,) * len(COLUMNS))[position]!r}"
            for i in ROWS
            if rows.get(i, (None,) * len(COLUMNS))[position] != ROWS[i][position]
        ]
        findings.append(Finding(column, not wrong, "; ".join(wrong)))
    return findings


__all__ = ["COLUMNS", "DIALECTS", "ROWS", "Table", "check", "run", "table_name"]
