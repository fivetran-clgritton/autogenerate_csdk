#!/usr/bin/env python3
"""Build the IRIS edge-case tables in schema FTTest (reproducible and idempotent).

Run it where the IRIS port is reachable (on the test VM, host localhost), with the project venv:

    /opt/sdk-test-dbs/venv/bin/python build_edge_tables.py --config <connector config json>
    /opt/sdk-test-dbs/venv/bin/python build_edge_tables.py --config <config> --drop-only
    /opt/sdk-test-dbs/venv/bin/python build_edge_tables.py --config <config> --list

--config is the connector's own config file (keys host, port, username, password, namespace); the
password is read from it and never printed. The environment variables IRIS_HOST, IRIS_PORT,
IRIS_USER, IRIS_PASSWORD and IRIS_NAMESPACE override the file.

Safety: it only touches the tables named in EDGE_TABLES, all in schema FTTest. Each is dropped
(DROP TABLE IF EXISTS) and recreated, so a rerun gives the same state. The seeded SQLUser tables and
FTTest.customers / FTTest.orders (the scenario fixture) are never touched; the script refuses to run
if one of those names ever appears in EDGE_TABLES.
"""

import argparse
import json
import os
import sys
from datetime import date, datetime, time

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

SCHEMA = "FTTest"
PROTECTED = {"customers", "orders"}

# Table names, in creation order. Quoted names are used in SQL as written here.
EDGE_TABLES = [
    "typesdemo",
    "typeguess",
    "strguess",
    "compositepk",
    "nopk",
    "coll_ide",
    "coll-ide",
    "colcoll",
    "CamelCase",
    "camel_case",
]

# Rows whose updated_at ties (rows 1 and 2) test keyset paging on (cursor, primary key).
TS_TIE = datetime(2024, 3, 1, 10, 0, 0, 123456)

TYPESDEMO_DDL = """
CREATE TABLE {t} (
    id              INTEGER NOT NULL,
    c_bigint        BIGINT,
    c_integer       INTEGER,
    c_smallint      SMALLINT,
    c_tinyint       TINYINT,
    c_bit           BIT,
    c_char          CHAR(10),
    c_varchar       VARCHAR(200),
    c_longvarchar   LONGVARCHAR,
    c_numeric       NUMERIC(10,2),
    c_decimal_wide  DECIMAL(38,10),
    c_decimal_int   NUMERIC(19,0),
    c_money         MONEY,
    c_double        DOUBLE,
    c_real          REAL,
    c_date          DATE,
    c_time          TIME,
    c_timestamp     TIMESTAMP,
    c_posixtime     POSIXTIME,
    c_binary        BINARY(16),
    c_varbinary     VARBINARY(100),
    c_longvarbinary LONGVARBINARY,
    c_guid          UNIQUEIDENTIFIER,
    updated_at      TIMESTAMP,
    PRIMARY KEY (id)
)
"""

TYPESDEMO_COLUMNS = [
    "id", "c_bigint", "c_integer", "c_smallint", "c_tinyint", "c_bit", "c_char", "c_varchar",
    "c_longvarchar", "c_numeric", "c_decimal_wide", "c_decimal_int", "c_money", "c_double", "c_real",
    "c_date", "c_time", "c_timestamp", "c_posixtime", "c_binary", "c_varbinary", "c_longvarbinary",
    "c_guid", "updated_at",
]

LONG_TEXT = ("long text é中文 line\n" * 1000)  # about 25 KB, with a newline and unicode
LONG_BYTES = bytes(range(256)) * 40  # 10,240 bytes with every byte value

# One tuple per row, in TYPESDEMO_COLUMNS order. Rows 8 and 9 have a NULL updated_at.
TYPESDEMO_ROWS = [
    # 1: type minimums
    (1, -9223372036854775808, -2147483648, -32768, -128, 0, "", "", "",
     "-99999999.99", "-1234567890123456789.0123456789", "-9223372036854775808", "-99999999999999.9999",
     -1.7976931348623157e308, -3.4028235e38, date(1, 1, 1), time(0, 0, 0),
     datetime(1, 1, 1, 0, 0, 0), datetime(1970, 1, 1, 0, 0, 0), b"\x00" * 16, b"", b"",
     "00000000-0000-0000-0000-000000000000", TS_TIE),
    # 2: type maximums (ties with row 1 on updated_at)
    (2, 9223372036854775807, 2147483647, 32767, 127, 1, "abcdefghij", "x" * 200, LONG_TEXT,
     "99999999.99", "1234567890123456789.0123456789", "9223372036854775807", "99999999999999.9999",
     1.7976931348623157e308, 3.4028235e38, date(9999, 12, 31), time(23, 59, 59),
     datetime(9999, 12, 31, 23, 59, 59, 999999), datetime(2262, 4, 11, 23, 47, 16, 854775),
     b"\xff" * 16, b"\xff" * 100, LONG_BYTES,
     "ffffffff-ffff-ffff-ffff-ffffffffffff", TS_TIE),
    # 3: zeros, tiny values, empty-ish strings, fractional seconds
    (3, 0, 0, 0, 0, 0, " ", " ", " ", "0.00", "0.0000000001", "0", "0.0001",
     0.0, 1e-30, date(1970, 1, 1), time(0, 0, 1),
     datetime(1970, 1, 1, 0, 0, 0, 1), datetime(1999, 12, 31, 23, 59, 59, 500000),
     b"\x00\x01" * 8, b"\x00", b"\x00",
     "12345678-1234-1234-1234-123456789abc", datetime(2024, 3, 1, 10, 0, 0, 123457)),
    # 4: unicode, quotes, backslash, braces, percent, SQL-ish text, 4-byte characters
    (4, 4, 4, 4, 4, 1, "O'Brien", 'quote " apostrophe \' backslash \\ {braces} 100% ; DROP TABLE x; --',
     "tab\there\r\nnewline üé中文\U0001F600",
     "1.10", "-0.5000000000", "-1", "1.5000",
     3.14159265358979, 2.5, date(2024, 2, 29), time(12, 34, 56),
     datetime(2024, 2, 29, 12, 34, 56, 789123), datetime(2024, 2, 29, 12, 34, 56, 789123),
     bytes(range(16)), bytes(range(100)), bytes(range(256)),
     "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", datetime(2024, 3, 2, 8, 0, 0)),
    # 5: typical values, a negative double and 38-digit-ish decimal
    (5, 123456789012, 42, 7, 5, 1, "typical", "typical value", "typical long text",
     "12345.67", "123456789.1234567891", "1234567890", "12.3456",
     -2.718281828459045, -0.1, date(2023, 6, 15), time(8, 15, 30),
     datetime(2023, 6, 15, 8, 15, 30, 250000), datetime(2023, 6, 15, 8, 15, 30, 250000),
     b"0123456789abcdef", b"hello", b"hello world",
     "6ba7b810-9dad-11d1-80b4-00c04fd430c8", datetime(2024, 3, 3, 9, 30, 0)),
    # 6: every nullable column NULL (updated_at is set)
    (6, None, None, None, None, None, None, None, None, None, None, None, None, None, None,
     None, None, None, None, None, None, None, None, datetime(2024, 3, 4, 0, 0, 0)),
    # 7: strings that look like other types, large double exponent
    (7, 1, 1, 1, 1, 1, "123", "true", "2024-01-01", "1.50", "100000", "1",
     "1", 1e100, 1e-10, date(2000, 1, 1), time(1, 2, 3),
     datetime(2000, 1, 1, 1, 2, 3), datetime(2000, 1, 1, 1, 2, 3),
     b"1234567890123456", b"{}", b"[]",
     "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", datetime(2024, 3, 5, 23, 59, 59, 999999)),
    # 8: NULL cursor, with values (re-sent on every sync)
    (8, 8, 8, 8, 8, 1, "nullcur1", "NULL cursor row 1", "nc1", "8.80", "8.8000000008", "8",
     "8.8000", 8.8, 8.8, date(2024, 8, 8), time(8, 8, 8),
     datetime(2024, 8, 8, 8, 8, 8), datetime(2024, 8, 8, 8, 8, 8), b"8" * 16, b"8", b"8",
     "88888888-8888-8888-8888-888888888888", None),
    # 9: NULL cursor, everything else NULL too
    (9, None, None, None, None, None, None, None, None, None, None, None, None, None, None,
     None, None, None, None, None, None, None, None, None),
]

TYPEGUESS_DDL = """
CREATE TABLE {t} (
    id         INTEGER NOT NULL,
    g_bigint   BIGINT,
    g_integer  INTEGER,
    g_smallint SMALLINT,
    g_tinyint  TINYINT,
    g_double   DOUBLE,
    g_real     REAL,
    g_time     TIME,
    g_varchar  VARCHAR(100),
    g_text     LONGVARCHAR,
    g_allnull  VARCHAR(20),
    g_nullfirst BIGINT,
    g_i64min   BIGINT,
    g_2p53     BIGINT,
    PRIMARY KEY (id)
)
"""
TYPEGUESS_COLUMNS = [
    "id", "g_bigint", "g_integer", "g_smallint", "g_tinyint", "g_double", "g_real", "g_time",
    "g_varchar", "g_text", "g_allnull", "g_nullfirst", "g_i64min", "g_2p53",
]
# Columns the connector does not declare (it leaves BIGINT, INTEGER, SMALLINT, TINYINT, DOUBLE,
# REAL, TIME, VARCHAR and LONGVARCHAR to the SDK's inference). Small values first and large or
# fractional values later, so a type guessed from the first rows would be too narrow. A column that
# is all NULL and one that starts with NULLs have no value to guess from. g_i64min holds the lowest
# BIGINT only in the last row, g_2p53 the first integer a 64-bit float cannot hold (2^53 + 1).
TYPEGUESS_ROWS = [
    (1, 1, 1, 1, 1, 1.0, 1.0, time(1, 2, 3), "1", "short", None, None, 1, 1),
    (2, 2, 2, 2, 2, 2.5, 2.5, time(23, 59, 59), "2.5", "x" * 500, None, None, 2, 2),
    (3, 4294967296, 2147483647, 32767, 127, 3.14159265358979, 3.1415927, time(0, 0, 0),
     "2024-01-01", "2024-01-01 10:00:00", None, 9007199254740993, 3, 9007199254740993),
    (4, 9223372036854775807, -2147483648, -32768, -128, -1e300, -1e30, time(12, 0, 0), "abc",
     "true", None, -9223372036854775808, -9223372036854775808, 4),
]

STRGUESS_DDL = """
CREATE TABLE {t} (
    id        INTEGER NOT NULL,
    s_bool    VARCHAR(20),
    s_int     VARCHAR(20),
    s_decimal VARCHAR(20),
    s_date    VARCHAR(20),
    s_ts      VARCHAR(40),
    s_zip     VARCHAR(20),
    s_mixed   VARCHAR(20),
    s_json    VARCHAR(100),
    s_nan     VARCHAR(20),
    s_null    VARCHAR(20),
    PRIMARY KEY (id)
)
"""
STRGUESS_COLUMNS = [
    "id", "s_bool", "s_int", "s_decimal", "s_date", "s_ts", "s_zip", "s_mixed", "s_json", "s_nan",
    "s_null",
]
# VARCHAR columns whose text looks like a boolean, integer, decimal, date or timestamp. They must
# arrive as text; an SDK that guesses a type from the content would turn them into other types.
STRGUESS_ROWS = [
    (1, "t", "123", "1.50", "2024-01-01", "2024-01-01T10:00:00Z", "00123", "123", '{"a": 1}',
     "NaN", "null"),
    (2, "false", "-0045", "2.25", "2024-12-31", "2024-12-31 23:59:59.123456", "90210", "abc",
     "[1, 2, 3]", "Infinity", None),
]

COMPOSITEPK_DDL = """
CREATE TABLE {t} (
    region VARCHAR(10) NOT NULL,
    code   INTEGER NOT NULL,
    sub    VARCHAR(30) NOT NULL,
    amount NUMERIC(10,2),
    note   VARCHAR(100),
    PRIMARY KEY (region, code, sub)
)
"""
COMPOSITEPK_COLUMNS = ["region", "code", "sub", "amount", "note"]
# Three-column key: a string, an integer and a string with quotes, spaces, unicode and the empty
# string. IRIS compares the default string collation (SQLUPPER) case-insensitively, so keys that
# differ only by case cannot coexist; none are used. No updated_at column: full reload.
COMPOSITEPK_ROWS = [
    ("EU", 1, "a", "10.00", "first"),
    ("EU", 1, "b", "11.00", "same region and code"),
    ("EU", 2, "a", "12.50", "second code"),
    ("US", 1, "a", "20.00", "other region"),
    ("US", 10, "it's", "-5.25", "quote in key"),
    ("US", 2, "with space ", "0.00", "trailing space in the key is kept"),
    ("Asia", 3, "üé中文", "99999999.99", "unicode key"),
    ("Asia", 3, " ", None, "single-space sub"),
    ("", 0, "empty-region", "1.00", "empty string region"),
]

NOPK_DDL = """
CREATE TABLE {t} (
    a INTEGER,
    b VARCHAR(20)
)
"""
NOPK_COLUMNS = ["a", "b"]
# No primary key. Rows 1-2 are exact duplicates: without a key they would collapse into one.
NOPK_ROWS = [(1, "dup"), (1, "dup"), (2, "two"), (3, None), (None, "no a")]

# Table-name collisions: coll_ide and "coll-ide" differ only by punctuation (one normalises to the
# other under Fivetran naming). colcoll holds column names that differ only by punctuation or case.
COLL_DDL = """
CREATE TABLE {t} (
    id    INTEGER NOT NULL,
    label VARCHAR(50),
    PRIMARY KEY (id)
)
"""
COLL_COLUMNS = ["id", "label"]
COLL_ROWS = {
    "coll_ide": [(1, "underscore table")],
    "coll-ide": [(1, "hyphen table")],
}

COLCOLL_DDL = """
CREATE TABLE {t} (
    id        INTEGER NOT NULL,
    col_a     VARCHAR(50),
    "col-a"   VARCHAR(50),
    "Col A"   VARCHAR(50),
    ColA      VARCHAR(50),
    PRIMARY KEY (id)
)
"""
COLCOLL_COLUMNS = ["id", "col_a", "col-a", "Col A", "ColA"]
COLCOLL_ROWS = [(1, "underscore", "hyphen", "space", "camel")]

# Case collision: CamelCase becomes camel_case under Fivetran's default naming. Both are empty.
CASE_DDL = """
CREATE TABLE {t} (
    id   INTEGER NOT NULL,
    name VARCHAR(50),
    PRIMARY KEY (id)
)
"""


def load_settings(path):
    settings = {}
    if path:
        with open(path) as handle:
            settings = json.load(handle)
    env = os.environ
    return {
        "host": env.get("IRIS_HOST") or settings.get("host") or "localhost",
        "port": int(env.get("IRIS_PORT") or settings.get("port") or 1972),
        "username": env.get("IRIS_USER") or settings.get("username") or "_SYSTEM",
        "password": env.get("IRIS_PASSWORD") or settings.get("password"),
        "namespace": env.get("IRIS_NAMESPACE") or settings.get("namespace") or "USER",
    }


def make_engine(settings):
    if not settings["password"]:
        sys.exit("No password: pass --config or set IRIS_PASSWORD")
    url = URL.create(
        "iris", username=settings["username"], password=settings["password"],
        host=settings["host"], port=settings["port"], database=settings["namespace"],
    )
    # sqlalchemy-iris reads "hostname", not "host", from the connect arguments
    return create_engine(url, connect_args={"hostname": settings["host"]}, hide_parameters=True)


def ref(table):
    return f'{SCHEMA}."{table}"'


def drop_table(conn, table):
    if table.lower() in PROTECTED or table not in EDGE_TABLES:
        sys.exit(f"refusing to drop {table}")
    conn.execute(text(f"DROP TABLE IF EXISTS {ref(table)}"))
    conn.commit()


def create_and_fill(conn, table, ddl, columns, rows):
    conn.execute(text(ddl.format(t=ref(table))))
    conn.commit()
    if not rows:
        return
    names = ", ".join(f'"{c}"' for c in columns)
    marks = ", ".join(f":p{i}" for i in range(len(columns)))
    sql = text(f"INSERT INTO {ref(table)} ({names}) VALUES ({marks})")
    for row in rows:
        conn.execute(sql, {f"p{i}": value for i, value in enumerate(row)})
    conn.commit()


def build(engine):
    plan = [
        ("typesdemo", TYPESDEMO_DDL, TYPESDEMO_COLUMNS, TYPESDEMO_ROWS),
        ("typeguess", TYPEGUESS_DDL, TYPEGUESS_COLUMNS, TYPEGUESS_ROWS),
        ("strguess", STRGUESS_DDL, STRGUESS_COLUMNS, STRGUESS_ROWS),
        ("compositepk", COMPOSITEPK_DDL, COMPOSITEPK_COLUMNS, COMPOSITEPK_ROWS),
        ("nopk", NOPK_DDL, NOPK_COLUMNS, NOPK_ROWS),
        ("coll_ide", COLL_DDL, COLL_COLUMNS, COLL_ROWS["coll_ide"]),
        ("coll-ide", COLL_DDL, COLL_COLUMNS, COLL_ROWS["coll-ide"]),
        ("colcoll", COLCOLL_DDL, COLCOLL_COLUMNS, COLCOLL_ROWS),
        ("CamelCase", CASE_DDL, ["id", "name"], []),
        ("camel_case", CASE_DDL, ["id", "name"], []),
    ]
    assert [p[0] for p in plan] == EDGE_TABLES
    with engine.connect() as conn:
        for table, *_ in plan:
            drop_table(conn, table)
        for table, ddl, columns, rows in plan:
            create_and_fill(conn, table, ddl, columns, rows)
            print(f"created {SCHEMA}.{table}: {len(rows)} rows")


def list_tables(engine):
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
            "WHERE UPPER(TABLE_SCHEMA) = UPPER(:s) AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME"
        ), {"s": SCHEMA}).fetchall()
        for (name,) in rows:
            count = conn.execute(text(f'SELECT COUNT(*) FROM {SCHEMA}."{name}"')).scalar()
            print(f"{SCHEMA}.{name}: {count}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", help="connector config json (host, port, username, password, namespace)")
    parser.add_argument("--drop-only", action="store_true", help="drop the edge tables and stop")
    parser.add_argument("--list", action="store_true", help="list the tables in FTTest with row counts and stop")
    args = parser.parse_args()
    if PROTECTED & {t.lower() for t in EDGE_TABLES}:
        sys.exit("EDGE_TABLES must not include the fixture tables")
    engine = make_engine(load_settings(args.config))
    if args.list:
        list_tables(engine)
    elif args.drop_only:
        with engine.connect() as conn:
            for table in EDGE_TABLES:
                drop_table(conn, table)
                print(f"dropped {SCHEMA}.{table}")
    else:
        build(engine)
        list_tables(engine)


if __name__ == "__main__":
    main()
