"""Insert / update / delete test for the sync strategies (incremental and full reload).

Two small tables are created in each source database, next to the existing FTTest tables, and are
the only objects this module ever writes to:

    FTMUT_INC   id (primary key), val, updated_at   -> incremental sync on updated_at
    FTMUT_FULL  id (primary key), val               -> no cursor column, so full reload

A run has steps, with one Fivetran sync after each (the syncs are triggered outside this code):

    setup    create the tables if missing and add the baseline rows that are missing
    (sync)   check-baseline   Snowflake holds the baseline
    mutate   insert, update and delete rows in the source
    (sync)   check-mutated    each expectation is reported PASS, FAIL or KNOWN
    reset    put the baseline back
    (sync)   check-reset      Snowflake is back to the baseline

KNOWN means the result is what the connector documents, not what a full copy would give: an
update that does not change `updated_at` is missed, and a row deleted from an incremental table
stays in the destination. If one of those turns out to be captured after all, the check says PASS
and notes it.

Every statement is built here from fixed values; no input from the config reaches the SQL except
the schema and the table names in DIALECTS.
"""

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from .naming import destination_schema, fivetran_name

PASS, FAIL, KNOWN = "PASS", "FAIL", "KNOWN"

INC_BASELINE = {i: (f"base-{i}", datetime(2024, 1, i, 12, 0, 0)) for i in range(1, 10)}
INC_BASELINE[10] = ("base-10", None)  # a row whose cursor is NULL
FULL_BASELINE = {i: (f"base-{i}", None) for i in range(1, 6)}

_SAFE_TEXT = re.compile(r"^[A-Za-z0-9_-]+$")


@dataclass(frozen=True)
class Dialect:
    """How one database spells the test tables."""

    schema: str
    inc: str
    full: str
    upper: bool  # column names in upper case (H2, Exasol) or lower case
    ts_type: str
    ts_prefix: str  # text before the quoted timestamp in a literal
    ts_suffix: str = ""
    ts_fraction: str = ""  # appended to 'YYYY-MM-DD HH:MM:SS'

    def column(self, name: str) -> str:
        return name.upper() if self.upper else name.lower()


DIALECTS = {
    "h2": Dialect("FTTEST", "FTMUT_INC", "FTMUT_FULL", True, "TIMESTAMP", "TIMESTAMP "),
    "exasol": Dialect("FTTEST", "FTMUT_INC", "FTMUT_FULL", True, "TIMESTAMP", "TIMESTAMP "),
    "cubrid": Dialect(
        "FTTEST", "ftmut_inc", "ftmut_full", False, "DATETIME", "DATETIME ", ts_fraction=".000"
    ),
    "mimer": Dialect("FTTest", "ftmut_inc", "ftmut_full", False, "TIMESTAMP(6)", "TIMESTAMP "),
    "iris": Dialect("FTTest", "ftmut_inc", "ftmut_full", False, "TIMESTAMP", "{ts ", "}"),
}

_KEEP = object()  # leave a column as it is


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class Statements:
    """Builds the SQL for one database."""

    def __init__(self, dialect: Dialect):
        self.d = dialect

    def ref(self, table: str) -> str:
        return f"{_quote(self.d.schema)}.{_quote(table)}"

    def col(self, name: str) -> str:
        return _quote(self.d.column(name))

    def literal(self, moment: datetime) -> str:
        text = moment.strftime("%Y-%m-%d %H:%M:%S") + self.d.ts_fraction
        return f"{self.d.ts_prefix}'{text}'{self.d.ts_suffix}"

    def create(self, table: str, with_cursor: bool) -> str:
        columns = [f"{self.col('id')} INTEGER PRIMARY KEY", f"{self.col('val')} VARCHAR(100)"]
        if with_cursor:
            columns.append(f"{self.col('updated_at')} {self.d.ts_type}")
        return f"CREATE TABLE {self.ref(table)} ({', '.join(columns)})"

    def exists(self, table: str, row_id: int) -> str:
        return f"SELECT COUNT(*) FROM {self.ref(table)} WHERE {self.col('id')} = {int(row_id)}"

    def insert(self, table: str, row_id: int, val: str, ts=_KEEP) -> str:
        assert _SAFE_TEXT.match(val), val
        names = [self.col("id"), self.col("val")]
        values = [str(int(row_id)), f"'{val}'"]
        if ts is not _KEEP:
            names.append(self.col("updated_at"))
            values.append("NULL" if ts is None else self.literal(ts))
        return f"INSERT INTO {self.ref(table)} ({', '.join(names)}) VALUES ({', '.join(values)})"

    def update(self, table: str, row_id: int, val: str, ts=_KEEP) -> str:
        assert _SAFE_TEXT.match(val), val
        sets = [f"{self.col('val')} = '{val}'"]
        if ts is not _KEEP:
            sets.append(
                f"{self.col('updated_at')} = {'NULL' if ts is None else self.literal(ts)}"
            )
        return (
            f"UPDATE {self.ref(table)} SET {', '.join(sets)} "
            f"WHERE {self.col('id')} = {int(row_id)}"
        )

    def delete(self, table: str, row_id: int) -> str:
        return f"DELETE FROM {self.ref(table)} WHERE {self.col('id')} = {int(row_id)}"

    def max_cursor(self, table: str) -> str:
        return f"SELECT MAX({self.col('updated_at')}) FROM {self.ref(table)}"


def _as_datetime(value) -> datetime:
    """A timestamp from any driver (datetime or text like '2024-01-09 12:00:00.0')."""
    return datetime.strptime(str(value)[:19].replace("T", " "), "%Y-%m-%d %H:%M:%S")


class Scenario:
    """The steps, run against one writer (a verify.writers class, opened)."""

    def __init__(self, writer, dialect: Dialect, now=None, dry_run: bool = False):
        self.writer = writer
        self.dry_run = dry_run
        self._pending = set()  # tables a dry run would have created
        self.sql = Statements(dialect)
        self.d = dialect
        self.now = (now or datetime.now(timezone.utc).replace(tzinfo=None)).replace(
            microsecond=0
        )
        self.tag = self.now.strftime("%m%d%H%M%S")  # makes this run's values unique
        self.log = []

    def _run(self, sql: str):
        self.log.append(sql)
        if not self.dry_run:
            self.writer.execute(sql)

    def _count(self, table: str, row_id: int) -> int:
        if table in self._pending:
            return 0
        return int(self.writer._fetch(self.sql.exists(table, row_id))[0][0])

    def _max_cursor(self):
        return self.writer._fetch(self.sql.max_cursor(self.d.inc))[0][0]

    def _put(self, table: str, row_id: int, val: str, ts=_KEEP):
        """Insert the row, or update it if it exists."""
        if self._count(table, row_id):
            self._run(self.sql.update(table, row_id, val, ts))
        else:
            self._run(self.sql.insert(table, row_id, val, ts))

    def _tables_present(self) -> set:
        return {(s.lower(), t.lower()) for s, t in self.writer.inventory()}

    # setup ------------------------------------------------------------------------------

    def setup(self):
        present = self._tables_present()
        for table, with_cursor in ((self.d.inc, True), (self.d.full, False)):
            if (self.d.schema.lower(), table.lower()) not in present:
                self._run(self.sql.create(table, with_cursor))
                if self.dry_run:
                    self._pending.add(table)
        for row_id, (val, ts) in INC_BASELINE.items():
            if not self._count(self.d.inc, row_id):
                self._run(self.sql.insert(self.d.inc, row_id, val, ts))
        for row_id, (val, _) in FULL_BASELINE.items():
            if not self._count(self.d.full, row_id):
                self._run(self.sql.insert(self.d.full, row_id, val))

    # mutate -----------------------------------------------------------------------------

    def mutate(self) -> str:
        """Apply the changes; returns the tag the checks need (it is part of every new value)."""
        inc, full, tag = self.d.inc, self.d.full, self.tag
        newest = self._max_cursor()
        cursor_now = _as_datetime(newest)  # what the last sync stored as the cursor
        later = max(self.now, cursor_now + timedelta(seconds=60))
        self._put(inc, 11, f"new-11-{tag}", later)
        self._put(inc, 12, f"new-12-{tag}", later + timedelta(seconds=1))
        self._put(inc, 13, f"edge-13-{tag}", cursor_now)  # exactly at the stored cursor
        self._put(inc, 2, f"upd-2-{tag}", later + timedelta(seconds=2))
        self._put(inc, 3, f"silent-3-{tag}")  # no change to updated_at
        self._put(inc, 10, f"null-upd-10-{tag}", None)  # the NULL-cursor row
        if self._count(inc, 4):
            self._run(self.sql.delete(inc, 4))
        self._put(full, 6, f"new-6-{tag}")
        self._put(full, 2, f"upd-2-{tag}")
        if self._count(full, 5):
            self._run(self.sql.delete(full, 5))
        return tag

    # reset ------------------------------------------------------------------------------

    def reset(self):
        """Back to the baseline values. Rows whose `updated_at` changed get a time later than any
        cursor stored so far: an incremental sync never goes back to an older cursor, so an old
        value would not reach the destination."""
        inc, full = self.d.inc, self.d.full
        newest = _as_datetime(self._max_cursor())
        stamp = max(self.now, newest + timedelta(seconds=60))
        for row_id in (11, 12, 13):
            if self._count(inc, row_id):
                self._run(self.sql.delete(inc, row_id))
        for row_id in (2, 3, 4):
            self._put(inc, row_id, INC_BASELINE[row_id][0], stamp)
        self._put(inc, 10, INC_BASELINE[10][0], None)
        if self._count(full, 6):
            self._run(self.sql.delete(full, 6))
        for row_id, (val, _) in FULL_BASELINE.items():
            self._put(full, row_id, val)


# checks ---------------------------------------------------------------------------------


@dataclass
class Expectation:
    table: str
    name: str
    status: str
    detail: str = ""


def snowflake_rows(side, connection_schema: str, dialect: Dialect, table: str) -> dict:
    """{id: (val, deleted)} for a destination table; {} when the table is not there."""
    schema = destination_schema(connection_schema, dialect.schema)
    name = fivetran_name(table)
    columns = side.catalog("^" + re.escape(schema) + "$").get((schema, name))
    if columns is None:
        return None
    names = [c for c, _ in columns]
    wanted = ["ID", "VAL"] + (["_FIVETRAN_DELETED"] if "_FIVETRAN_DELETED" in names else [])
    rows = {}
    for row in side.read(schema, name, wanted):
        rows[int(row[0])] = (row[1], bool(row[2]) if len(row) > 2 else False)
    return rows


def _live(rows: dict, row_id: int):
    found = rows.get(row_id)
    return None if found is None or found[1] else found[0]


def _equals(table: str, rows: dict, row_id: int, want: str, label: str = None) -> Expectation:
    got = _live(rows, row_id)
    name = label or f"id {row_id} is {want!r}"
    if got == want:
        return Expectation(table, name, PASS)
    return Expectation(table, name, FAIL, f"Snowflake has {got!r}")


def _gone(table: str, rows: dict, row_id: int, label: str) -> Expectation:
    got = _live(rows, row_id)
    if got is None:
        return Expectation(table, label, PASS)
    return Expectation(table, label, FAIL, f"still live in Snowflake with {got!r}")


def _documented(table, rows, row_id, stale, fresh, label, why) -> Expectation:
    """A result the connector documents as a limitation: `stale` is the documented outcome."""
    got = _live(rows, row_id)
    if got == stale:
        return Expectation(table, label, KNOWN, why)
    if got == fresh:
        return Expectation(table, label, PASS, "captured, which is better than documented")
    return Expectation(table, label, FAIL, f"Snowflake has {got!r}")


def _untouched(table: str, rows: dict, ids) -> list:
    return [_equals(table, rows, i, f"base-{i}", f"id {i} unchanged") for i in ids]


def check_baseline(inc: dict, full: dict, inc_table: str, full_table: str, tag: str = "") -> list:
    results = []
    for row_id in INC_BASELINE:
        results.append(_equals(inc_table, inc, row_id, f"base-{row_id}"))
    for row_id in FULL_BASELINE:
        results.append(_equals(full_table, full, row_id, f"base-{row_id}"))
    return results


def check_mutated(inc: dict, full: dict, inc_table: str, full_table: str, tag: str) -> list:
    t = inc_table
    results = [
        _equals(t, inc, 11, f"new-11-{tag}", "inserted row 11 arrives"),
        _equals(t, inc, 12, f"new-12-{tag}", "inserted row 12 arrives"),
        _equals(t, inc, 13, f"edge-13-{tag}", "row inserted at exactly the stored cursor arrives (>=)"),
        _equals(t, inc, 2, f"upd-2-{tag}", "update with a newer updated_at arrives"),
        _equals(t, inc, 10, f"null-upd-10-{tag}", "update of the NULL-cursor row arrives"),
        _documented(
            t, inc, 3, "base-3", f"silent-3-{tag}", "update without a new updated_at",
            "documented: an incremental sync cannot see it",
        ),
        _documented(
            t, inc, 4, "base-4", None, "row deleted from an incremental table",
            "documented: deletes reach the destination only with a full reload",
        ),
    ]
    results += _untouched(t, inc, (1, 5, 6, 7, 8, 9))
    t = full_table
    results += [
        _equals(t, full, 6, f"new-6-{tag}", "inserted row 6 arrives"),
        _equals(t, full, 2, f"upd-2-{tag}", "update arrives"),
        _gone(t, full, 5, "deleted row 5 is deleted or flagged _FIVETRAN_DELETED"),
    ]
    results += _untouched(t, full, (1, 3, 4))
    return results


def check_reset(inc: dict, full: dict, inc_table: str, full_table: str, tag: str = "") -> list:
    results = check_baseline(inc, full, inc_table, full_table)
    for row_id in (11, 12, 13):
        got = _live(inc, row_id)
        label = f"row {row_id} deleted from the source after the mutation"
        if got is None:
            results.append(Expectation(inc_table, label, PASS))
        else:
            results.append(
                Expectation(inc_table, label, KNOWN, "documented: it stays in the destination")
            )
    results.append(_gone(full_table, full, 6, "row 6 deleted from the full-reload table"))
    return results


CHECKS = {"baseline": check_baseline, "mutated": check_mutated, "reset": check_reset}


def summarize(results: list) -> dict:
    counts = {PASS: 0, FAIL: 0, KNOWN: 0}
    for item in results:
        counts[item.status] += 1
    return counts
