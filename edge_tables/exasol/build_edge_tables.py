"""Build the Exasol edge-case tables in schema FTTEST (idempotent: drop and recreate).

Usage (on the VM, with a mode-600 JSON file holding host, port, username, password and optionally
validate_certificate; the password is never printed):

    PATH=/opt/sdk-test-dbs/venv/bin:$PATH python build_edge_tables.py --config <config.json>

Tables created (all in FTTEST, nothing else is touched; FTTEST.CUSTOMERS / FTTEST.ORDERS and the seeded
TESTDB tables are left alone):

    TYPESDEMO    every Exasol column type with edge values, a row of NULLs, a row with a NULL cursor
    STRPK        VARCHAR primary key with quotes, braces, backslashes and unicode; TIMESTAMP(9) cursor with ties
    COMPOSITEPK  composite primary key (disabled constraint), no cursor column -> full reload
    NOPK         no primary key -> synced insert-only with one warning
    odd "name" {x}   quotes and braces in the table name, lower-case quoted columns, TIMESTAMP WITH LOCAL TIME ZONE cursor
    Collide / COLLIDE  two tables whose destination names collide
    COLCOLLIDE   one table with two columns whose destination names collide (NAME / "Name")

Every statement is built without query parameters (pyexasol formats parameters with str.format, which would
choke on the braces in the data) and every object name is schema-qualified with FTTEST.
"""
import argparse
import json
import os
import ssl
import sys

import pyexasol

SCHEMA = "FTTEST"

# Quoted names of every table this script owns. Dropped before each build.
TABLES = ["TYPESDEMO", "STRPK", "COMPOSITEPK", "NOPK", 'odd "name" {x}', "Collide", "COLLIDE", "COLCOLLIDE"]


def q(identifier):
    return '"' + identifier.replace('"', '""') + '"'


def lit(value):
    """SQL string literal (None -> NULL)."""
    if value is None:
        return "NULL"
    return "'" + value.replace("'", "''") + "'"


def ts(text, digits=3):
    """Timestamp literal parsed with an explicit format, so every fractional digit is kept."""
    if text is None:
        return "NULL"
    return f"TO_TIMESTAMP('{text}', 'YYYY-MM-DD HH24:MI:SS.FF9')"


def connect(config_path):
    cfg = json.load(open(config_path))
    sslopt = None
    if str(cfg.get("validate_certificate", "true")).lower() == "false":
        sslopt = {"cert_reqs": ssl.CERT_NONE}
    conn = pyexasol.connect(dsn=f"{cfg['host']}:{cfg.get('port') or 8563}", user=cfg["username"],
                            password=cfg["password"], websocket_sslopt=sslopt, autocommit=True)
    # Fixed session settings so the LOCAL TIME ZONE values below mean the same thing on every run.
    conn.execute("ALTER SESSION SET TIME_ZONE = 'EUROPE/BERLIN'")
    return conn


def run(conn, sql):
    # Safety net: nothing outside FTTEST may be touched.
    assert SCHEMA + "." in sql or sql.startswith("CREATE SCHEMA IF NOT EXISTS " + SCHEMA), sql[:80]
    conn.execute(sql)


def ref(table):
    return f"{SCHEMA}.{q(table)}"


# ---------------------------------------------------------------------------------------------


# quote, double quote, braces, a format placeholder, a backslash, accents, CJK and a non-BMP character
NASTY = lit("'" + '"' + " {x} {0} %s " + chr(92) + " ünï 日本語 😀")


def build_typesdemo(conn):
    t = ref("TYPESDEMO")
    run(conn, f"""CREATE TABLE {t} (
        ID DECIMAL(18,0) NOT NULL,
        C_BOOL BOOLEAN,
        C_CHAR CHAR(10) UTF8,
        C_CHAR_ASCII CHAR(5) ASCII,
        C_VARCHAR VARCHAR(200) UTF8,
        C_VARCHAR_ASCII VARCHAR(50) ASCII,
        C_STRGUESS VARCHAR(20) UTF8,
        C_INT DECIMAL(9,0),
        C_BIGINT DECIMAL(18,0),
        C_DEC_10_2 DECIMAL(10,2),
        C_DEC_36_0 DECIMAL(36,0),
        C_DEC_36_18 DECIMAL(36,18),
        C_DOUBLE DOUBLE,
        C_DATE DATE,
        C_TS3 TIMESTAMP(3),
        C_TS9 TIMESTAMP(9),
        C_TSLTZ TIMESTAMP(6) WITH LOCAL TIME ZONE,
        C_IVAL_YM INTERVAL YEAR(4) TO MONTH,
        C_IVAL_DS INTERVAL DAY(4) TO SECOND(3),
        C_GEOM GEOMETRY,
        C_HASH HASHTYPE(16 BYTE),
        UPDATED_AT TIMESTAMP(3),
        CONSTRAINT TYPESDEMO_PK PRIMARY KEY (ID) ENABLE)""")
    rows = [
        # 1: typical values. C_TSLTZ is 12:00 Berlin summer time = 10:00 UTC.
        f"(1, TRUE, 'abc', 'xy', 'plain text', 'ascii', 't', 42, 9000000000, 12345678.90, 12345678901234567890123456789012345, "
        f"123456789012345678.123456789012345678, 3.14159265358979, DATE '2024-02-29', {ts('2024-03-01 12:34:56.789')}, "
        f"{ts('2024-03-01 12:34:56.123456789')}, {ts('2024-07-01 12:00:00.123456')}, INTERVAL '5-3' YEAR(4) TO MONTH, "
        "INTERVAL '2 12:50:10.123' DAY(4) TO SECOND(3), 'POINT(2 5)', '550e8400-e29b-11d4-a716-446655440000', "
        f"{ts('2024-06-01 00:00:00.000')})",
        # 2: extreme values. String columns hold quotes, braces and non-BMP unicode.
        f"(999999999999999999, FALSE, 'é€日本', 'z', {NASTY}, 'AB', '123', "
        f"-999999999, -999999999999999999, -99999999.99, 999999999999999999999999999999999999, "
        f"-0.000000000000000001, -1e300, DATE '0001-01-01', {ts('9999-12-31 23:59:59.999')}, "
        f"{ts('0001-01-01 00:00:00.000000001')}, {ts('2024-12-31 23:59:59.999999')}, INTERVAL '-9999-11' YEAR(4) TO MONTH, "
        "INTERVAL '-9999 23:59:59.999' DAY(4) TO SECOND(3), 'POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))', 'ffffffff-ffff-ffff-ffff-ffffffffffff', "
        f"{ts('2024-06-01 00:00:00.000')})",
        # 3: every column NULL except the key and the cursor
        f"(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
        f"{ts('2024-06-02 00:00:00.000')})",
        # 4: NULL cursor with data (re-sent on every sync). DOUBLE edge values, a zero, DATE max.
        f"(4, TRUE, 'nullcur', NULL, 'row with NULL updated_at', NULL, '2024-01-01', 0, 0, 0.00, 0, 0, 1e-300, DATE '9999-12-31', "
        f"NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
        # 5: strings that look like other types, empty string (stored as NULL), padding, leading and trailing spaces
        f"(5, NULL, '', 'q', '  padded  ', '', '1.50', 7, NULL, 1.10, NULL, NULL, 2.5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
        f"{ts('2024-06-03 00:00:00.000')})",
        # 6: DOUBLE near float32 limits (a 32-bit float inference would lose digits) and a timestamp just past a DST change
        f"(6, TRUE, 'dst', NULL, '3.4028235e38', NULL, 'true', 1, 1, 0.01, 1, 0.000000000000000001, 1.7e308, DATE '2024-03-31', "
        f"{ts('2024-03-31 02:30:00.000')}, {ts('2024-03-31 02:30:00.000000001')}, {ts('2024-10-27 02:30:00.000000')}, INTERVAL '0-0' YEAR(4) TO MONTH, "
        f"INTERVAL '0 00:00:00.001' DAY(4) TO SECOND(3), 'POINT(-1.5 2.25)', '00000000-0000-0000-0000-000000000000', {ts('2024-06-04 00:00:00.000')})",
    ]
    run(conn, f"INSERT INTO {t} VALUES " + ", ".join(rows))


def build_strpk(conn):
    t = ref("STRPK")
    run(conn, f"""CREATE TABLE {t} (
        K VARCHAR(100) UTF8 NOT NULL,
        V VARCHAR(100) UTF8,
        UPDATED_AT TIMESTAMP(9),
        CONSTRAINT STRPK_PK PRIMARY KEY (K) ENABLE)""")
    tie = "2024-01-01 00:00:00.000000002"
    rows = [
        ("it's", "single quote", tie),
        ('say "hi"', "double quotes", tie),
        ("{x}", "braces", tie),
        ("{0}", "positional braces", tie),
        ("100%", "percent", "2024-01-01 00:00:00.000000001"),
        ("back\\slash", "backslash", "2024-01-01 00:00:00.000000001"),
        ("ünï 日本語 😀", "unicode", tie),
        (" lead and trail ", "spaces", "2024-01-01 00:00:00.000000003"),
        ("semi;colon -- not a comment", "sql-ish", "2024-01-01 00:00:00.000000003"),
        ("a", "a", "2024-01-01 00:00:00.000000003"),
        ("B", "case: B sorts before a", "2024-01-01 00:00:00.000000003"),
        ("plain", "later row", "2024-01-02 00:00:00.000000000"),
    ]
    values = ", ".join(f"({lit(k)}, {lit(v)}, {ts(u)})" for k, v, u in rows)
    run(conn, f"INSERT INTO {t} VALUES {values}")


def build_compositepk(conn):
    t = ref("COMPOSITEPK")
    # No UPDATED_AT: nothing to use as a cursor, so the connector does a full reload. The key is a disabled
    # constraint, like the seeded TESTDB tables.
    run(conn, f"""CREATE TABLE {t} (
        A DECIMAL(9,0) NOT NULL,
        B VARCHAR(20) UTF8 NOT NULL,
        PAYLOAD VARCHAR(100) UTF8,
        CHANGED_ON DATE,
        CONSTRAINT COMPOSITEPK_PK PRIMARY KEY (A, B) DISABLE)""")
    rows = [(1, "x", "first", "2024-01-01"), (1, "y", "same A, other B", "2024-01-02"),
            (2, "x", "same B, other A", "2024-01-03"), (2, "it's", "quote in key", None),
            (10, "{b}", "braces in key", "2024-01-05"), (3, "Z", "last", "2024-01-06")]
    values = ", ".join(f"({a}, {lit(b)}, {lit(p)}, {'NULL' if d is None else 'DATE ' + lit(d)})" for a, b, p, d in rows)
    run(conn, f"INSERT INTO {t} VALUES {values}")


def build_nopk(conn):
    t = ref("NOPK")
    run(conn, f"CREATE TABLE {t} (ID DECIMAL(9,0), V VARCHAR(20), UPDATED_AT TIMESTAMP(3))")
    run(conn, f"INSERT INTO {t} VALUES (1, 'dup', {ts('2024-01-01 00:00:00.000')}), (1, 'dup', {ts('2024-01-01 00:00:00.000')}), "
              f"(2, 'other', {ts('2024-01-02 00:00:00.000')})")


def build_odd(conn):
    t = ref('odd "name" {x}')
    run(conn, f"""CREATE TABLE {t} (
        "id" DECIMAL(18,0) NOT NULL,
        "lower col" VARCHAR(50) UTF8,
        "{{brace}}" VARCHAR(50) UTF8,
        "quote""col" DECIMAL(5,2),
        "updated_at" TIMESTAMP(3) WITH LOCAL TIME ZONE,
        CONSTRAINT ODD_PK PRIMARY KEY ("id") ENABLE)""")
    rows = [
        # Berlin summer time 14:00 = 12:00 UTC; Berlin winter time 14:00 = 13:00 UTC
        (1, "one", "{1}", "1.50", "2024-07-01 14:00:00.000"),
        (2, "two", "it's", "-2.25", "2024-01-15 14:00:00.000"),
        (3, "three", None, None, "2024-01-15 14:00:00.000"),
        (4, "four", '"quoted"', "0.00", "2024-10-27 02:30:00.000"),
    ]
    values = ", ".join(f"({i}, {lit(a)}, {lit(b)}, {c if c else 'NULL'}, {ts(u)})" for i, a, b, c, u in rows)
    run(conn, f"INSERT INTO {t} VALUES {values}")


def build_collisions(conn):
    for name, rows in (("Collide", [(1, "mixed-case table")]), ("COLLIDE", [(1, "upper-case table")])):
        t = ref(name)
        run(conn, f"CREATE TABLE {t} (ID DECIMAL(9,0) NOT NULL, V VARCHAR(30), UPDATED_AT TIMESTAMP(3), "
                  f"CONSTRAINT {q('PK_' + name.upper() + ('_MIXED' if name != name.upper() else ''))} PRIMARY KEY (ID) ENABLE)")
        values = ", ".join(f"({i}, {lit(v)}, {ts('2024-01-01 00:00:00.000')})" for i, v in rows)
        run(conn, f"INSERT INTO {t} VALUES {values}")
    t = ref("COLCOLLIDE")
    run(conn, f"""CREATE TABLE {t} (
        ID DECIMAL(9,0) NOT NULL,
        NAME VARCHAR(30),
        "Name" VARCHAR(30),
        UPDATED_AT TIMESTAMP(3),
        CONSTRAINT COLCOLLIDE_PK PRIMARY KEY (ID) ENABLE)""")
    run(conn, f"INSERT INTO {t} VALUES (1, 'upper', 'mixed', {ts('2024-01-01 00:00:00.000')})")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", required=True, help="JSON file with host, port, username, password, validate_certificate")
    args = parser.parse_args()
    if os.stat(args.config).st_mode & 0o077:
        print("warning: the config file is readable by others; chmod 600 it", file=sys.stderr)
    conn = connect(args.config)
    try:
        run(conn, f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
        for table in TABLES:
            run(conn, f"DROP TABLE IF EXISTS {ref(table)} CASCADE CONSTRAINTS")
        build_typesdemo(conn)
        build_strpk(conn)
        build_compositepk(conn)
        build_nopk(conn)
        build_odd(conn)
        build_collisions(conn)
        names = [r[0] for r in conn.execute(
            f"SELECT TABLE_NAME FROM EXA_ALL_TABLES WHERE TABLE_SCHEMA = '{SCHEMA}' ORDER BY 1").fetchall()]
        for name in names:
            count = conn.execute(f"SELECT COUNT(*) FROM {ref(name)}").fetchone()[0]
            print(f"{SCHEMA}.{name}: {count} rows")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
