import sqlite3
from datetime import datetime

import pytest

from verify import mutation as m

NOW = datetime(2026, 12, 3, 9, 0, 0)

# a dialect sqlite can run: timestamps are plain text literals
TEST_DIALECT = m.Dialect("FTTEST", "FTMUT_INC", "FTMUT_FULL", True, "TEXT", "")


class SqliteWriter:
    """Just enough of a verify.writers class to run the scenario against sqlite."""

    def __init__(self):
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.db.execute("ATTACH ':memory:' AS FTTEST")
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)
        self.db.execute(sql)

    def _fetch(self, sql, params=()):
        return self.db.execute(sql).fetchall()

    def inventory(self):
        rows = self.db.execute("SELECT name FROM FTTEST.sqlite_master WHERE type = 'table'")
        return [("FTTEST", name) for (name,) in rows.fetchall()]

    def rows(self, table):
        return {
            r[0]: r[1:]
            for r in self.db.execute(f'SELECT "ID", "VAL", "UPDATED_AT" FROM FTTEST."{table}"')
        } if table == "FTMUT_INC" else {
            r[0]: r[1:] for r in self.db.execute(f'SELECT "ID", "VAL" FROM FTTEST."{table}"')
        }


@pytest.fixture
def scenario():
    writer = SqliteWriter()
    return m.Scenario(writer, TEST_DIALECT, now=NOW), writer


def test_setup_creates_both_tables_and_the_baseline(scenario):
    run, writer = scenario
    run.setup()
    inc = writer.rows("FTMUT_INC")
    assert sorted(inc) == list(range(1, 11))
    assert inc[10] == ("base-10", None)
    assert inc[9] == ("base-9", "2024-01-09 12:00:00")
    assert sorted(writer.rows("FTMUT_FULL")) == [1, 2, 3, 4, 5]


def test_setup_twice_changes_nothing(scenario):
    run, writer = scenario
    run.setup()
    before = (writer.rows("FTMUT_INC"), writer.rows("FTMUT_FULL"))
    again = m.Scenario(writer, TEST_DIALECT, now=NOW)
    again.setup()
    assert (writer.rows("FTMUT_INC"), writer.rows("FTMUT_FULL")) == before
    assert again.log == []


def test_setup_after_a_mutation_does_not_rewind_changed_rows(scenario):
    run, writer = scenario
    run.setup()
    run.mutate()
    before = writer.rows("FTMUT_INC")
    m.Scenario(writer, TEST_DIALECT, now=NOW).setup()
    after = writer.rows("FTMUT_INC")
    assert {k: v for k, v in after.items() if k != 4} == before  # only the deleted row 4 returns


def test_mutate_changes_exactly_the_planned_rows(scenario):
    run, writer = scenario
    run.setup()
    tag = run.mutate()
    inc, full = writer.rows("FTMUT_INC"), writer.rows("FTMUT_FULL")
    assert inc[11][0] == f"new-11-{tag}" and inc[12][0] == f"new-12-{tag}"
    assert inc[13] == (f"edge-13-{tag}", "2024-01-09 12:00:00")  # equal to the stored cursor
    assert inc[2][0] == f"upd-2-{tag}" and inc[2][1] > "2024-01-09 12:00:00"
    assert inc[3] == (f"silent-3-{tag}", "2024-01-03 12:00:00")  # updated_at untouched
    assert inc[10] == (f"null-upd-10-{tag}", None)
    assert 4 not in inc
    assert sorted(full) == [1, 2, 3, 4, 6]
    assert full[6][0] == f"new-6-{tag}" and full[2][0] == f"upd-2-{tag}"


def test_new_rows_come_after_the_stored_cursor(scenario):
    run, writer = scenario
    run.setup()
    run.mutate()
    inc = writer.rows("FTMUT_INC")
    assert inc[11][1] > "2024-01-09 12:00:00" and inc[12][1] > inc[11][1]


def test_reset_restores_the_baseline_values_with_a_newer_cursor(scenario):
    run, writer = scenario
    run.setup()
    run.mutate()
    later = m.Scenario(writer, TEST_DIALECT, now=NOW)
    later.reset()
    inc, full = writer.rows("FTMUT_INC"), writer.rows("FTMUT_FULL")
    assert sorted(inc) == list(range(1, 11))
    assert {i: inc[i][0] for i in inc} == {i: f"base-{i}" for i in range(1, 11)}
    assert inc[2][1] > "2024-01-09 12:00:00" and inc[4][1] > "2024-01-09 12:00:00"
    assert inc[10][1] is None
    assert full == {i: (f"base-{i}",) for i in range(1, 6)}


def test_a_second_run_uses_later_timestamps_than_the_reset(scenario):
    run, writer = scenario
    run.setup()
    run.mutate()
    run.reset()
    stamp = writer.rows("FTMUT_INC")[2][1]
    again = m.Scenario(writer, TEST_DIALECT, now=datetime(2026, 12, 3, 9, 0, 5))
    again.mutate()
    assert writer.rows("FTMUT_INC")[11][1] > stamp  # newer than what the last sync stored
    assert writer.rows("FTMUT_INC")[13][1] == stamp  # and 13 sits exactly at it


def test_dry_run_only_logs(scenario):
    writer = SqliteWriter()
    run = m.Scenario(writer, TEST_DIALECT, now=NOW, dry_run=True)
    run.setup()
    assert writer.statements == []
    assert run.log[0].startswith("CREATE TABLE") and len(run.log) == 2 + 10 + 5


@pytest.mark.parametrize("name", sorted(m.DIALECTS))
def test_every_dialect_builds_its_own_timestamp_literal(name):
    sql = m.Statements(m.DIALECTS[name])
    literal = sql.literal(datetime(2024, 1, 9, 12, 0, 0))
    assert "2024-01-09 12:00:00" in literal
    assert sql.create("T", True).count("PRIMARY KEY") == 1
    assert m.DIALECTS[name].ts_type in sql.create("T", True)
    assert "updated_at" not in sql.create("T", False).lower()


def test_cubrid_literal_and_iris_literal():
    when = datetime(2024, 1, 9, 12, 0, 0)
    assert m.Statements(m.DIALECTS["cubrid"]).literal(when) == "DATETIME '2024-01-09 12:00:00.000'"
    assert m.Statements(m.DIALECTS["iris"]).literal(when) == "{ts '2024-01-09 12:00:00'}"


def test_values_are_restricted_to_safe_text():
    sql = m.Statements(m.DIALECTS["h2"])
    with pytest.raises(AssertionError):
        sql.insert("FTMUT_INC", 1, "x'; DROP TABLE y; --")


# the checks -----------------------------------------------------------------------------------


def live(**vals):
    return {int(k[1:]): (v, False) for k, v in vals.items()}


def baseline_inc():
    return {i: (f"base-{i}", False) for i in range(1, 11)}


def baseline_full():
    return {i: (f"base-{i}", False) for i in range(1, 6)}


def mutated_snowflake(tag):
    """Snowflake after a sync that behaves exactly as documented."""
    inc = baseline_inc()
    inc.update({11: (f"new-11-{tag}", False), 12: (f"new-12-{tag}", False)})
    inc.update({13: (f"edge-13-{tag}", False), 2: (f"upd-2-{tag}", False)})
    inc[10] = (f"null-upd-10-{tag}", False)
    full = baseline_full()
    full.update({6: (f"new-6-{tag}", False), 2: (f"upd-2-{tag}", False)})
    full[5] = ("base-5", True)  # soft-deleted
    return inc, full


def statuses(results):
    return {(r.table, r.name): r.status for r in results}


def test_baseline_check_passes_and_detects_a_wrong_value():
    assert m.summarize(m.check_baseline(baseline_inc(), baseline_full(), "I", "F"))[m.FAIL] == 0
    bad = baseline_inc()
    bad[3] = ("wrong", False)
    assert m.summarize(m.check_baseline(bad, baseline_full(), "I", "F"))[m.FAIL] == 1


def test_documented_behaviour_gives_known_not_fail():
    inc, full = mutated_snowflake("T")
    counts = m.summarize(m.check_mutated(inc, full, "I", "F", "T"))
    assert counts == {m.PASS: counts[m.PASS], m.FAIL: 0, m.KNOWN: 2}


def test_a_missing_insert_fails():
    inc, full = mutated_snowflake("T")
    del inc[11]
    results = m.check_mutated(inc, full, "I", "F", "T")
    assert [r.name for r in results if r.status == m.FAIL] == ["inserted row 11 arrives"]


def test_boundary_row_missing_fails():
    inc, full = mutated_snowflake("T")
    del inc[13]
    failed = [r.name for r in m.check_mutated(inc, full, "I", "F", "T") if r.status == m.FAIL]
    assert failed == ["row inserted at exactly the stored cursor arrives (>=)"]


def test_a_full_reload_delete_that_is_not_flagged_fails():
    inc, full = mutated_snowflake("T")
    full[5] = ("base-5", False)
    failed = [r.name for r in m.check_mutated(inc, full, "I", "F", "T") if r.status == m.FAIL]
    assert failed == ["deleted row 5 is deleted or flagged _FIVETRAN_DELETED"]


def test_a_removed_row_also_counts_as_deleted():
    inc, full = mutated_snowflake("T")
    del full[5]
    assert m.summarize(m.check_mutated(inc, full, "I", "F", "T"))[m.FAIL] == 0


def test_a_captured_silent_update_or_delete_is_a_pass_with_a_note():
    inc, full = mutated_snowflake("T")
    inc[3] = ("silent-3-T", False)
    del inc[4]
    results = m.check_mutated(inc, full, "I", "F", "T")
    assert m.summarize(results)[m.KNOWN] == 0
    assert any(r.detail.startswith("captured") for r in results)


def test_a_previous_runs_value_does_not_satisfy_this_run():
    inc, full = mutated_snowflake("OLD")
    assert m.summarize(m.check_mutated(inc, full, "I", "F", "NEW"))[m.FAIL] > 0


def test_collateral_change_fails():
    inc, full = mutated_snowflake("T")
    inc[7] = ("changed", False)
    failed = [r.name for r in m.check_mutated(inc, full, "I", "F", "T") if r.status == m.FAIL]
    assert failed == ["id 7 unchanged"]


def test_reset_check_accepts_leftover_inserts_as_known():
    inc, full = baseline_inc(), baseline_full()
    inc.update({11: ("new-11-T", False), 12: ("new-12-T", False), 13: ("edge-13-T", False)})
    counts = m.summarize(m.check_reset(inc, full, "I", "F"))
    assert counts[m.FAIL] == 0 and counts[m.KNOWN] == 3
    full[6] = ("new-6-T", False)
    assert m.summarize(m.check_reset(inc, full, "I", "F"))[m.FAIL] == 1
