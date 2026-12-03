import pytest

from verify.canon import BINARY, BOOL, DATE, DECIMAL, FLOAT, INT, TEXT, TS_NTZ, TS_TZ, VARIANT
from verify.typecheck import (
    DELIVERED_AS_TEXT,
    MISMATCH,
    NOT_CHECKED,
    OK,
    check_column,
    check_table,
    expected_kinds,
)


@pytest.mark.parametrize(
    "source_type, kind",
    [
        ("varchar", TEXT),
        ("VARCHAR(100)", TEXT),
        ("character varying", TEXT),
        ("character large object", TEXT),
        ("nvarchar", TEXT),
        ("clob", TEXT),
        ("enum", TEXT),
        ("interval day to second", TEXT),  # not an integer type
        ("integer", INT),
        ("bigint", INT),
        ("decimal(10,2)", DECIMAL),
        ("numeric", DECIMAL),
        ("double precision", FLOAT),
        ("real", FLOAT),
        ("boolean", BOOL),
        ("date", DATE),
        ("timestamp", TS_NTZ),
        ("datetime", TS_NTZ),
        ("timestamp with time zone", TS_TZ),
        ("timestamp(6) with local time zone", TS_TZ),
        ("binary large object", BINARY),
        ("varbinary", BINARY),
        ("bit varying", BINARY),
        ("json", VARIANT),
    ],
)
def test_the_class_of_a_source_type_allows_its_natural_snowflake_kind(source_type, kind):
    assert kind in expected_kinds(source_type)


def test_a_string_column_must_stay_text():
    for wrong in (BOOL, INT, DECIMAL, FLOAT, DATE, TS_NTZ, VARIANT):
        assert check_column("varchar", wrong) == MISMATCH
    assert check_column("varchar", TEXT) == OK


def test_a_number_delivered_as_text_is_a_warning_not_an_error():
    assert check_column("decimal(45,5)", TEXT) == OK  # wide decimals are delivered as text
    assert check_column("double precision", TEXT) == DELIVERED_AS_TEXT
    assert check_column("double precision", INT) == MISMATCH


def test_a_bit_may_be_a_flag_or_a_bit_string():
    assert check_column("bit", BOOL) == OK
    assert check_column("bit", BINARY) == OK
    assert check_column("bit", TEXT) == DELIVERED_AS_TEXT


def test_an_unrecognised_type_is_reported_not_guessed():
    assert expected_kinds("geometry") is None
    assert check_column("geometry", TEXT) == NOT_CHECKED


def test_a_known_exception_can_be_accepted_by_the_config():
    assert check_column("double precision", TEXT, accepted=(TEXT,)) == OK
    assert check_column("double precision", BOOL, accepted=(TEXT,)) == MISMATCH


def test_check_table_lists_only_columns_that_are_not_fine():
    findings = check_table(
        {"ID": "integer", "FLAG": "varchar", "NOTE": "varchar", "GONE": "date"},
        {"ID": "ID", "FLAG": "FLAG", "NOTE": "NOTE"},
        {"ID": INT, "FLAG": BOOL, "NOTE": TEXT},
    )
    assert findings == [("FLAG", "varchar", BOOL, MISMATCH)]
