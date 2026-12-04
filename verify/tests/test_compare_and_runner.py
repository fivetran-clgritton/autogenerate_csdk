from verify.compare import TableData, compare_keyless, compare_rows
from verify.runner import FAIL, PASS, WARN, verify_connector
from verify.sources import SourceTable

KINDS = {"ID": "int", "NAME": "text", "AMOUNT": "decimal", "_FIVETRAN_DELETED": "bool"}


def _data(rows, columns=("ID", "NAME", "AMOUNT")):
    return TableData(list(columns), rows, KINDS)


def test_identical_rows_pass_even_when_types_differ():
    source = _data([("1", "a", "1.50"), ("2", "b", "2.00")])
    destination = _data([(1, "a", 1.5), (2, "b", 2)])
    assert compare_rows(source, destination, ["ID"]).ok


def test_missing_extra_changed_and_duplicates_are_found():
    source = _data([("1", "a", "1"), ("2", "b", "2"), ("3", "c", "3")])
    destination = _data([(1, "a", 1), (2, "CHANGED", 2), (4, "d", 4), (4, "d", 4)])
    result = compare_rows(source, destination, ["ID"])
    assert (
        result.missing_count,
        result.extra_count,
        result.changed_count,
        result.duplicate_count,
    ) == (1, 1, 1, 1)
    assert result.changed[0][1][0][0] == "NAME"
    assert result.column_difference_counts == {"NAME": 1}


def test_rows_flagged_deleted_are_not_compared():
    source = _data([("1", "a", "1")])
    destination = TableData(
        ["ID", "NAME", "AMOUNT", "_FIVETRAN_DELETED"],
        [(1, "a", 1, False), (2, "x", 9, True)],
        KINDS,
    )
    result = compare_rows(source, destination, ["ID"])
    assert result.ok and result.deleted_in_destination == 1


def test_null_is_not_empty_string():
    result = compare_rows(_data([("1", None, "1")]), _data([(1, "", 1)]), ["ID"])
    assert result.changed_count == 1


class FakeSource:
    def __init__(self, tables, rows, inventory=None):
        self._tables, self._rows, self._inventory = tables, rows, inventory

    def tables(self):
        return self._tables

    def count(self, table):
        return len(self._rows[table.key])

    def rows(self, table, columns):
        names = self._tables[0].columns
        return [tuple(r[names.index(c)] for c in columns) for r in self._rows[table.key]]

    def inventory(self):
        return self._inventory

    def column_types(self, table):
        return getattr(self, "types", {})


class FakeSnowflake:
    def __init__(self, catalog, data):
        self._catalog, self._data = catalog, data

    def catalog(self, pattern):
        return self._catalog

    def count(self, schema, table, has_flag):
        return len(self._data[(schema, table)])

    def read(self, schema, table, columns):
        order = [c for c, _ in self._catalog[(schema, table)]]
        return [tuple(r[order.index(c)] for c in columns) for r in self._data[(schema, table)]]


CATALOG = {
    ("AUTO_X_FTTEST", "MIXED_CASE"): [
        ("ID", "int"),
        ("NAME", "text"),
        ("_FIVETRAN_DELETED", "bool"),
    ],
    ("AUTO_X_FTTEST", "LEFTOVER"): [("ID", "int")],
}


def _source(rows):
    table = SourceTable("FTTEST", "MixedCase", ["ID", "NAME"], ["ID"])
    return FakeSource(
        [table],
        {"FTTEST.MixedCase": rows},
        inventory=[("FTTEST", "MixedCase"), ("FTTEST", "nopk")],
    )


def test_runner_passes_matching_table_and_warns_about_extras():
    snowflake = FakeSnowflake(
        CATALOG,
        {
            ("AUTO_X_FTTEST", "MIXED_CASE"): [(1, "a", False)],
            ("AUTO_X_FTTEST", "LEFTOVER"): [(1,)],
        },
    )
    result = verify_connector("x", "auto_x", _source([("1", "a")]), snowflake, "^AUTO_X_.*")
    by_name = {t.name: t for t in result.tables}
    assert by_name["FTTEST.MixedCase"].status == PASS
    assert by_name["FTTEST.nopk"].status == WARN  # in the source, not synced
    assert by_name["(snowflake only) AUTO_X_FTTEST.LEFTOVER"].status == WARN
    assert result.failed == 0


def test_runner_fails_on_count_and_value_differences():
    snowflake = FakeSnowflake(
        CATALOG,
        {
            ("AUTO_X_FTTEST", "MIXED_CASE"): [(1, "WRONG", False)],
            ("AUTO_X_FTTEST", "LEFTOVER"): [],
        },
    )
    result = verify_connector(
        "x", "auto_x", _source([("1", "a"), ("2", "b")]), snowflake, "^AUTO_X_.*"
    )
    table = next(t for t in result.tables if t.name == "FTTEST.MixedCase")
    assert table.status == FAIL
    assert any("row count differs" in n for n in table.notes)
    assert table.differences.missing_count == 1 and table.differences.changed_count == 1


def test_runner_fails_when_destination_table_is_missing():
    result = verify_connector(
        "x", "auto_x", _source([("1", "a")]), FakeSnowflake({}, {}), "^AUTO_X_.*"
    )
    assert result.tables[0].status == FAIL
    assert "no table AUTO_X_FTTEST.MIXED_CASE" in result.tables[0].notes[0]


def test_runner_skips_rows_above_max_rows_and_ignores_listed_tables():
    snowflake = FakeSnowflake(
        CATALOG,
        {("AUTO_X_FTTEST", "MIXED_CASE"): [(1, "a", False)], ("AUTO_X_FTTEST", "LEFTOVER"): []},
    )
    result = verify_connector(
        "x", "auto_x", _source([("1", "a")]), snowflake, "^AUTO_X_.*", {"max_rows": 0}
    )
    table = next(t for t in result.tables if t.name == "FTTEST.MixedCase")
    assert table.mode == "counts" and table.status == WARN
    ignored = verify_connector(
        "x",
        "auto_x",
        _source([("1", "a")]),
        snowflake,
        "^AUTO_X_.*",
        {"ignore": ["fttest.mixedcase"]},
    )
    assert ignored.tables[0].status == "SKIP"


def test_connector_that_cannot_be_opened_counts_as_failed():
    from verify.report import exit_code, to_console, to_markdown
    from verify.runner import ConnectorResult

    broken = ConnectorResult("cubrid", error="TypeError: driver class not found")
    assert broken.failed == 1 and exit_code([broken]) == 1
    assert "could not verify this connector" in to_console([broken])
    assert "could not be verified" in to_markdown([broken])


def _snowflake(rows, extra=()):
    catalog = {
        ("AUTO_X_FTTEST", "MIXED_CASE"): [
            ("ID", "int"),
            ("NAME", "text"),
            ("_FIVETRAN_DELETED", "bool"),
        ]
        + list(extra)
    }
    return FakeSnowflake(catalog, {("AUTO_X_FTTEST", "MIXED_CASE"): rows})


def test_empty_table_passes_with_a_note_even_without_data_columns():
    table = SourceTable("FTTEST", "MixedCase", ["ID", "NAME"], ["ID"])
    source = FakeSource([table], {"FTTEST.MixedCase": []})
    snowflake = FakeSnowflake(
        {("AUTO_X_FTTEST", "MIXED_CASE"): [("_FIVETRAN_SYNCED", "ts_tz")]},
        {("AUTO_X_FTTEST", "MIXED_CASE"): []},
    )
    result = verify_connector("x", "auto_x", source, snowflake, "^AUTO_X_.*")
    assert result.tables[0].status == PASS and result.tables[0].mode == "empty"


def test_column_that_is_null_everywhere_is_a_warning_but_a_real_missing_column_fails():
    table = SourceTable("FTTEST", "MixedCase", ["ID", "NAME", "G_ALLNULL", "OTHER"], ["ID"])
    source = FakeSource([table], {"FTTEST.MixedCase": [("1", "a", None, "x")]})
    result = verify_connector("x", "auto_x", source, _snowflake([(1, "a", False)]), "^AUTO_X_.*")
    outcome = result.tables[0]
    assert outcome.status == FAIL
    assert any("G_ALLNULL is NULL in every source row" in n for n in outcome.notes)
    assert any("column OTHER is missing" in n for n in outcome.notes)
    assert not any("column G_ALLNULL is missing" in n for n in outcome.notes)


def test_columns_that_collide_are_reported_once_and_not_compared():
    table = SourceTable("FTTEST", "MixedCase", ["ID", "NAME", "Name"], ["ID"])
    source = FakeSource([table], {"FTTEST.MixedCase": [("1", "a", "b")]})
    result = verify_connector("x", "auto_x", source, _snowflake([(1, "b", False)]), "^AUTO_X_.*")
    outcome = result.tables[0]
    assert outcome.status == WARN
    assert sum("name collision" in n for n in outcome.notes) == 1


def test_tables_that_collide_are_warned_not_failed():
    tables = [
        SourceTable("FTTEST", "coll_ide", ["ID"], ["ID"]),
        SourceTable("FTTEST", "coll-ide", ["ID"], ["ID"]),
    ]
    source = FakeSource(tables, {"FTTEST.coll_ide": [("1",)], "FTTEST.coll-ide": [("1",)]})
    snowflake = FakeSnowflake(
        {("AUTO_X_FTTEST", "COLL_IDE"): [("ID", "int")]}, {("AUTO_X_FTTEST", "COLL_IDE"): [(1,)]}
    )
    result = verify_connector("x", "auto_x", source, snowflake, "^AUTO_X_.*")
    assert [t.status for t in result.tables] == [WARN, WARN] and result.failed == 0


def test_single_precision_columns_compare_at_single_precision_only():
    table = SourceTable("FTTEST", "MixedCase", ["ID", "R", "D"], ["ID"])
    source = FakeSource([table], {"FTTEST.MixedCase": [("1", "3.1415927", "3.14159265358979")]})
    source.types = {"R": "real", "D": "double"}
    snowflake = FakeSnowflake(
        {("AUTO_X_FTTEST", "MIXED_CASE"): [("ID", "int"), ("R", "float"), ("D", "float")]},
        {("AUTO_X_FTTEST", "MIXED_CASE"): [(1, 3.14159274101257, 3.14159274101257)]},
    )
    outcome = verify_connector("x", "auto_x", source, snowflake, "^AUTO_X_.*").tables[0]
    assert outcome.status == FAIL
    assert list(outcome.differences.column_difference_counts) == ["D"]  # the double lost precision


def test_single_precision_columns_can_be_named_in_the_config():
    table = SourceTable("FTTEST", "MixedCase", ["ID", "R"], ["ID"])
    source = FakeSource([table], {"FTTEST.MixedCase": [("1", "3.1415927")]})
    snowflake = FakeSnowflake(
        {("AUTO_X_FTTEST", "MIXED_CASE"): [("ID", "int"), ("R", "float")]},
        {("AUTO_X_FTTEST", "MIXED_CASE"): [(1, 3.14159274101257)]},
    )
    plain = verify_connector("x", "auto_x", source, snowflake, "^AUTO_X_.*").tables[0]
    named = verify_connector(
        "x",
        "auto_x",
        source,
        snowflake,
        "^AUTO_X_.*",
        {"single_precision": ["fttest.mixedcase.r"]},
    ).tables[0]
    assert plain.status == FAIL and named.status == PASS


def _typed_source_and_snowflake(snowflake_kind, source_type="varchar"):
    source = _source([("1", "t")])
    source.types = {"ID": "integer", "NAME": source_type}
    catalog = {
        ("AUTO_X_FTTEST", "MIXED_CASE"): [
            ("ID", "int"),
            ("NAME", snowflake_kind),
            ("_FIVETRAN_DELETED", "bool"),
        ]
    }
    value = True if snowflake_kind == "bool" else "t"
    snowflake = FakeSnowflake(catalog, {("AUTO_X_FTTEST", "MIXED_CASE"): [(1, value, False)]})
    return source, snowflake


def _table(result):
    return next(t for t in result.tables if t.name == "FTTEST.MixedCase")


def test_a_text_column_that_snowflake_typed_boolean_fails_even_though_the_values_match():
    source, snowflake = _typed_source_and_snowflake("bool")
    table = _table(verify_connector("x", "auto_x", source, snowflake, "^AUTO_X_.*"))
    assert table.differences.ok  # 't' and TRUE are the same value once both sides are canonical
    assert table.status == FAIL
    assert any("NAME is varchar in the source and bool in Snowflake" in n for n in table.notes)


def test_a_text_column_that_stays_text_passes_the_type_check():
    source, snowflake = _typed_source_and_snowflake("text")
    assert _table(verify_connector("x", "auto_x", source, snowflake, "^AUTO_X_.*")).status == PASS


def test_the_config_can_accept_a_known_type_difference():
    source, snowflake = _typed_source_and_snowflake("bool")
    options = {"accept_types": {"FTTEST.MixedCase.NAME": ["bool"]}}
    table = _table(verify_connector("x", "auto_x", source, snowflake, "^AUTO_X_.*", options))
    assert table.status == PASS


# --- tables without a primary key: compared as a set of whole rows --------------------------------


def _keyless(rows):
    return TableData(["ID", "NAME"], rows, {"ID": "int", "NAME": "text"})


def test_keyless_exact_duplicates_merge_and_null_rows_compare():
    source = _keyless([(1, "dup"), (1, "dup"), (2, None), (None, "x")])
    destination = _keyless([(1, "dup"), (2, None), (None, "x")])
    result = compare_keyless(source, destination)
    assert result.ok and result.source_rows == 4 and result.source_distinct == 3
    assert result.destination_rows == 3 and result.extra_count == 0


def test_keyless_a_row_that_is_all_null_compares():
    result = compare_keyless(_keyless([(None, None)]), _keyless([(None, None)]))
    assert result.ok and result.source_distinct == 1


def test_keyless_missing_row_and_duplicate_in_snowflake_fail():
    source = _keyless([(1, "a"), (2, "b")])
    destination = _keyless([(1, "a"), (1, "a")])
    result = compare_keyless(source, destination)
    assert not result.ok
    assert result.missing_count == 1 and result.duplicate_count == 1
    assert result.missing_in_destination == [("2", "b")]


def test_keyless_rows_only_in_snowflake_are_counted_but_do_not_fail():
    source = _keyless([(1, "a")])
    destination = _keyless([(1, "a"), (1, "old"), (3, "gone")])
    result = compare_keyless(source, destination)
    assert result.ok and result.extra_count == 2


def test_keyless_rows_flagged_deleted_are_not_compared():
    source = _keyless([(1, "a")])
    destination = TableData(
        ["ID", "NAME", "_FIVETRAN_DELETED"],
        [(1, "a", False), (2, "b", True)],
        {"ID": "int", "NAME": "text"},
    )
    result = compare_keyless(source, destination)
    assert result.ok and result.deleted_in_destination == 1 and result.extra_count == 0


def _keyless_run(source_rows, snowflake_rows):
    table = SourceTable("FTTEST", "MixedCase", ["ID", "NAME"], [])
    source = FakeSource([table], {"FTTEST.MixedCase": source_rows})
    return verify_connector(
        "x", "auto_x", source, _snowflake(snowflake_rows), "^AUTO_X_.*"
    ).tables[0]


def test_runner_passes_a_keyless_table_whose_duplicates_merged():
    outcome = _keyless_run(
        [("1", "dup"), ("1", "dup"), ("2", "b")],
        [(1, "dup", False), (2, "b", False)],
    )
    assert outcome.status == PASS and outcome.mode == "rows (no primary key)"
    assert outcome.source_count == 3 and outcome.destination_count == 2
    assert any("3 source rows are 2 distinct" in n for n in outcome.notes)


def test_runner_fails_a_keyless_table_with_a_missing_or_duplicated_row():
    missing = _keyless_run([("1", "a"), ("2", "b")], [(1, "a", False)])
    assert missing.status == FAIL and any("1 source rows missing" in n for n in missing.notes)
    duplicated = _keyless_run([("1", "a")], [(1, "a", False), (1, "a", False)])
    assert duplicated.status == FAIL and any("1 rows duplicated" in n for n in duplicated.notes)


def test_runner_warns_when_an_insert_only_table_kept_an_old_row():
    outcome = _keyless_run([("1", "new")], [(1, "new", False), (1, "old", False)])
    assert outcome.status == WARN
    assert any("1 rows are in Snowflake but not in the source" in n for n in outcome.notes)
