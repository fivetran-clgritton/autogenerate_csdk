import pytest

from verify.naming import destination_schema, fivetran_name, fuzzy_key


# Pairs seen in the real destination (AUTO_* schemas in Snowflake)
@pytest.mark.parametrize(
    "source,expected",
    [
        ("customers", "CUSTOMERS"),
        ("CUSTOMERS", "CUSTOMERS"),
        ("MixedCase", "MIXED_CASE"),
        ("CamelCase", "CAMEL_CASE"),
        ("ts9cur", "TS_9_CUR"),
        ("t9", "T_9"),
        ("coll-ide", "COLL_IDE"),
        ("coll_ide", "COLL_IDE"),
        ("order id", "ORDER_ID"),
    ],
)
def test_fivetran_name(source, expected):
    assert fivetran_name(source) == expected


# Observed: AUTO_H2_FTTEST, AUTO_MIMER_FTTEST (source schema FTTest), AUTO_EXASOL_TESTDB
def test_destination_schema_joins_connection_and_source_schema():
    assert destination_schema("auto_h2", "FTTEST") == "AUTO_H2_FTTEST"
    assert destination_schema("auto_mimer", "FTTest") == "AUTO_MIMER_FTTEST"
    assert destination_schema("auto_mimer", "SYSADM") == "AUTO_MIMER_SYSADM"


def test_fuzzy_key_ignores_case_and_underscores():
    assert fuzzy_key("Ts_9_Cur") == fuzzy_key("TS9CUR")
