import sqlite3

from verify import strings
from verify.mutation import DIALECTS


class FakeWriter:
    def __init__(self):
        self.db = sqlite3.connect(":memory:")
        self.executed = []

    def execute(self, sql):
        self.executed.append(sql)
        self.db.execute(sql.replace('"FTTEST".', "").replace('"FTTest".', ""))

    def _fetch(self, sql):
        return self.db.execute(sql.replace('"FTTEST".', "").replace('"FTTest".', "")).fetchall()

    def inventory(self):
        rows = self.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        return [("FTTest", r[0]) for r in rows]


def test_dry_run_prints_the_sql_and_changes_nothing():
    writer = FakeWriter()
    log = strings.run("setup", writer, DIALECTS["mimer"], dry_run=True)
    assert log[0].startswith('CREATE TABLE "FTTest"."ftstr"') and len(log) == 1 + len(strings.ROWS)
    assert writer.executed == []


def test_setup_creates_then_is_a_no_op_and_drop_removes_it():
    writer = FakeWriter()
    assert strings.run("setup", writer, DIALECTS["mimer"], dry_run=False)
    assert strings.run("setup", writer, DIALECTS["mimer"], dry_run=False) == []
    assert writer._fetch('SELECT COUNT(*) FROM "FTTest"."ftstr"')[0][0] == len(strings.ROWS)
    assert len(strings.run("drop", writer, DIALECTS["mimer"], dry_run=False)) == 1
    assert strings.run("drop", writer, DIALECTS["mimer"], dry_run=False) == []


def test_names_follow_the_database_case():
    assert strings.table_name(DIALECTS["h2"]) == "FTSTR"
    assert strings.table_name(DIALECTS["cubrid"]) == "ftstr"


class FakeSide:
    def __init__(self, kinds, rows):
        self.kinds, self.rows = kinds, rows

    def catalog(self, pattern):
        return {("AUTO_X_FTTEST", "FTSTR"): [(c, k) for c, k in self.kinds.items()]}

    def read(self, schema, table, columns):
        return [tuple(r[c] for c in columns) for r in self.rows]


def _rows(**override):
    rows = []
    for row_id, values in strings.ROWS.items():
        row = {"ID": row_id}
        row.update({c.upper(): v for c, v in zip(strings.COLUMNS, values)})
        rows.append(row)
    for r in rows:
        r.update(override)
    return rows


def _kinds(**override):
    kinds = {c.upper(): "text" for c in strings.COLUMNS}
    kinds.update({"ID": "int"})
    kinds.update(override)
    return kinds


def test_check_passes_when_every_column_is_text_with_the_same_characters():
    found = strings.check(FakeSide(_kinds(), _rows()), "auto_x", DIALECTS["cubrid"])
    assert all(f.ok for f in found)


def test_check_fails_a_column_typed_as_something_else():
    found = strings.check(FakeSide(_kinds(S_BOOL="bool"), _rows()), "auto_x", DIALECTS["cubrid"])
    bad = [f for f in found if not f.ok]
    assert [f.column for f in bad] == ["s_bool"] and "bool" in bad[0].detail


def test_check_fails_when_a_text_value_lost_its_characters():
    rows = _rows()
    rows[1]["S_INT"] = "-45"  # '-0045' arrived as -45 and was written back as text
    found = strings.check(FakeSide(_kinds(), rows), "auto_x", DIALECTS["cubrid"])
    assert [f.column for f in found if not f.ok] == ["s_int"]


def test_check_reports_a_missing_table_as_none():
    class Empty(FakeSide):
        def catalog(self, pattern):
            return {}

    assert strings.check(Empty({}, []), "auto_x", DIALECTS["cubrid"]) is None
