from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from verify.canon import canon, kind_for_snowflake_type


@pytest.mark.parametrize(
    "source,destination,kind",
    [
        ("5", 5, "int"),
        ("5.00", Decimal("5"), "decimal"),
        ("12.500", Decimal("12.5"), "decimal"),
        ("0.1", 0.1, "float"),
        ("NaN", float("nan"), "float"),
        ("true", True, "bool"),
        ("t", True, "bool"),
        ("0", False, "bool"),
        ("2024-01-31", date(2024, 1, 31), "date"),
        ("2024-01-31 10:20:30.5", datetime(2024, 1, 31, 10, 20, 30, 500000), "ts_ntz"),
        ("2024-01-31 10:20:30.123456789", datetime(2024, 1, 31, 10, 20, 30, 123456), "ts_ntz"),
        ("2024-06-01 12:00:00+02", datetime(2024, 6, 1, 10, 0, tzinfo=timezone.utc), "ts_tz"),
        ("DEADBEEF", bytearray.fromhex("deadbeef"), "binary"),
        ("0xdeadbeef", bytearray.fromhex("deadbeef"), "binary"),
        ('{"b": 1, "a": [1, 2]}', '{"a":[1,2],"b":1}', "variant"),
        ("héllo", "héllo", "text"),
    ],
)
def test_equal_values_become_equal(source, destination, kind):
    assert canon(source, kind) == canon(destination, kind)


@pytest.mark.parametrize(
    "source,destination,kind",
    [
        ("5", 6, "int"),
        ("5.01", Decimal("5.02"), "decimal"),
        ("true", False, "bool"),
        ("2024-01-31", date(2024, 2, 1), "date"),
        ("abc", "abd", "text"),
        ("abc", "abc ", "text"),
    ],
)
def test_different_values_stay_different(source, destination, kind):
    assert canon(source, kind) != canon(destination, kind)


def test_null_stays_null_and_unparseable_never_matches():
    assert canon(None, "int") is None
    assert canon("abc", "int") != canon(5, "int")
    assert canon("abc", "int").startswith("<unparsed:")


def test_large_integers_keep_every_digit():
    assert canon("9223372036854775807", "int") == "9223372036854775807"
    assert canon("9223372036854775807", "int") != canon("9223372036854775808", "int")


def test_snowflake_type_kinds():
    assert kind_for_snowflake_type("NUMBER", 0) == "int"
    assert kind_for_snowflake_type("NUMBER", 2) == "decimal"
    assert kind_for_snowflake_type("FLOAT") == "float"
    assert kind_for_snowflake_type("TIMESTAMP_NTZ") == "ts_ntz"
    assert kind_for_snowflake_type("TIMESTAMP_TZ") == "ts_tz"
    assert kind_for_snowflake_type("TEXT") == "text"
    assert kind_for_snowflake_type("VARIANT") == "variant"


def test_hex_with_spaces_equals_plain_hex_and_bytes():
    assert canon("de ad be ef", "binary") == canon("deadbeef", "binary")
    assert canon("de ad be ef", "binary") == canon(bytes.fromhex("deadbeef"), "binary")


def test_single_precision_compares_at_seven_digits_but_double_does_not():
    assert canon("3.1415927", "float32") == canon(3.14159274101257, "float32")
    assert canon("-1e+30", "float32") == canon(-1.00000001504747e30, "float32")
    assert canon("1.797e308", "float32") == "inf"  # out of single range, as Snowflake stores it
    assert canon("3.14159265358979", "float") != canon(3.14159274101257, "float")


def test_cubrid_zoned_timestamps_parse_to_the_same_instant_as_snowflake():
    from datetime import datetime, timezone

    cases = {
        "2024-06-15 12:00:00.0 +05:30": datetime(2024, 6, 15, 6, 30, tzinfo=timezone.utc),
        "2024-06-15 15:00:00.0 UTC UTC": datetime(2024, 6, 15, 15, 0, tzinfo=timezone.utc),
        "2024-07-01 08:00:00.0 Asia/Kolkata IST": datetime(2024, 7, 1, 2, 30, tzinfo=timezone.utc),
        "2024-07-01 08:00:00.123 America/New_York EDT": datetime(
            2024, 7, 1, 12, 0, 0, 123000, tzinfo=timezone.utc
        ),
        "2024-01-01 00:00:00.01 -09:30": datetime(
            2024, 1, 1, 9, 30, 0, 10000, tzinfo=timezone.utc
        ),
    }
    for text, instant in cases.items():
        assert canon(text, "ts_tz") == canon(instant, "ts_tz"), text
    assert canon("2024-06-15 12:00:00.0 Mars/Base", "ts_tz").startswith("<unparsed:")


def test_json_null_literal_and_sql_null_are_the_same():
    assert canon("null", "variant") is None
    assert canon('{"a": null}', "variant") == canon({"a": None}, "variant")
