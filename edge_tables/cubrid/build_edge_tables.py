"""Build the CUBRID edge-case tables in schema FTTEST, and optionally verify the connector against them.

Usage (on the test VM, with the venv that has jpype1, duckdb and the `fivetran` CLI):

    python build_edge_tables.py --config <scn.config.json>                 # drop and recreate the 10 tables
    python build_edge_tables.py --config <scn.config.json> --verify <connector.py> --work <scratch dir>

The config is the runner's JSON (host, port, database, username, password, jdbc_jar). The script only touches
the ten tables below in schema FTTEST (DROP TABLE IF EXISTS, CREATE, INSERT), so it is idempotent. It never
touches FTTEST.customers / FTTEST.orders or any table owned by DBA.

Tables: typesdemo, strpk, compositepk, nopk, fullreload, batchtest, unicodepk, binkey, charsets, enumpk.

--verify runs the given connector.py once with `fivetran debug --naming SOURCE` (schemas=FTTEST, include_tables =
the ten tables, empty state, scratch work dir) and checks the destination (see verify()).

Non-ASCII text is always built server-side with CHR(n USING <charset>) from the exact bytes, because SQL text sent
by the driver is encoded in the database charset (iso88591), which cannot carry most of these characters.
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import date, datetime
from decimal import Decimal

import jpype

SCHEMA = "FTTEST"
TABLES = ["typesdemo", "strpk", "compositepk", "nopk", "fullreload", "batchtest", "unicodepk", "binkey",
          "charsets", "enumpk"]
CODECS = {"utf8": "utf-8", "iso88591": "latin-1", "euckr": "euc-kr"}


# ---------------------------------------------------------------------------------------------
# SQL helpers
# ---------------------------------------------------------------------------------------------


def chars(charset, text):
    """SQL for a string built from the exact bytes of each character in the charset (binary: text is a bytes object)."""
    if charset == "binary":
        parts = [bytes([b]) for b in text]
    elif text.isascii():
        return "'" + text.replace("'", "''") + "'"
    else:
        parts = [c.encode(CODECS[charset]) for c in text]
    if not parts:
        return "''"
    codes = [f"CHR({int.from_bytes(p, 'big')} USING {charset})" for p in parts]
    return codes[0] if len(codes) == 1 else "CONCAT(" + ", ".join(codes) + ")"


def lit(text):
    return "'" + text.replace("'", "''") + "'"


def insert(table, **columns):
    names = ", ".join(columns)
    values = ", ".join(str(v) for v in columns.values())
    return f"INSERT INTO {SCHEMA}.{table} ({names}) VALUES ({values})"


def dt(text):
    return f"DATETIME'{text}'"


def build_statements():
    """{table: [ddl, insert, ...]} in creation order."""
    s = {}

    # typesdemo: every CUBRID type the connector maps, NULLs, 38-digit NUMERIC, zero NUMERIC, year 0001,
    # milliseconds below 100, zoned types with offsets and with region names.
    s["typesdemo"] = [
        "CREATE TABLE {S}.typesdemo (id INT PRIMARY KEY, "
        "c_short SHORT, c_int INT, c_bigint BIGINT, "
        "c_num_big NUMERIC(38,0), c_num_scale NUMERIC(38,10), c_num_zero NUMERIC(10,2), "
        "c_float FLOAT, c_double DOUBLE, c_monetary MONETARY, "
        "c_date DATE, c_time TIME, c_timestamp TIMESTAMP, c_datetime DATETIME, "
        "c_timestamptz TIMESTAMPTZ, c_timestampltz TIMESTAMPLTZ, c_datetimetz DATETIMETZ, c_datetimeltz DATETIMELTZ, "
        "c_bit BIT(16), c_varbit BIT VARYING(64), c_blob BLOB, "
        "c_char CHAR(10), c_varchar VARCHAR(200), c_enum ENUM('red','green','blue'), c_json JSON, c_clob CLOB, "
        "c_set SET(INT), c_multiset MULTISET(VARCHAR(10)), c_sequence SEQUENCE(INT), "
        "updated_at DATETIME)",
        # 1: typical values, one per type; zoned values with fixed offsets
        insert("typesdemo", id=1, c_short=123, c_int=2147483647, c_bigint=9223372036854775807,
               c_num_big="99999999999999999999999999999999999999",
               c_num_scale="1234567890123456789012345678.1234567890", c_num_zero="0.00",
               c_float="1.5", c_double="2.718281828459045", c_monetary="12.5",
               c_date="DATE'2024-02-29'", c_time="TIME'23:59:59'", c_timestamp="TIMESTAMP'2024-06-15 12:00:00'",
               c_datetime=dt("2024-06-15 12:00:00.123"),
               c_timestamptz="TIMESTAMPTZ'2024-06-15 12:00:00 +05:30'",
               c_timestampltz="TIMESTAMPLTZ'2024-06-15 12:00:00 -03:00'",
               c_datetimetz="DATETIMETZ'2024-03-05 10:20:30.005 +05:30'",
               c_datetimeltz="DATETIMELTZ'2024-06-15 12:00:00.007 +05:30'",
               c_bit="X'ABCD'", c_varbit="X'0102030405'", c_blob="BIT_TO_BLOB(X'DEADBEEF')",
               c_char="'abc'", c_varchar=lit("it's text"), c_enum="'green'",
               c_json="CAST('{\"a\": [1, 2], \"b\": null}' AS JSON)", c_clob="CAST('hello clob' AS CLOB)",
               c_set="{3,1,2}", c_multiset="{'x','y','x'}", c_sequence="{3,1,2,1}",
               updated_at=dt("2025-03-01 00:00:01")),
        # 2: every column NULL
        insert("typesdemo", id=2, updated_at=dt("2025-03-01 00:00:02")),
        # 3: negative extremes, zero-ish NUMERIC, year 0001 with 5 ms, zones given as region names
        insert("typesdemo", id=3, c_short=-32768, c_int=-2147483648, c_bigint="-9223372036854775808",
               c_num_big="-99999999999999999999999999999999999999", c_num_scale="0.0000000001", c_num_zero="0.00",
               c_float="-0.25", c_double="-1.0E-10", c_monetary="-3.75",
               c_date="DATE'0001-01-01'", c_time="TIME'00:00:00'", c_timestamp="TIMESTAMP'1970-01-01 00:00:01'",
               c_datetime=dt("0001-01-01 00:00:00.005"),
               c_timestamptz="TIMESTAMPTZ'2024-07-01 08:00:00 Asia/Kolkata'",
               c_datetimetz="DATETIMETZ'2024-07-01 08:00:00.123 America/New_York EDT'",
               c_char="''", c_varchar="''", c_enum="'red'",
               c_set="{}", c_multiset="{}", c_sequence="{}",
               updated_at=dt("2025-03-01 00:00:03")),
        # 4: zero NUMERIC everywhere, milliseconds 1 / 10 / 99, a negative half-hour offset
        insert("typesdemo", id=4, c_num_big=0, c_num_scale="0.0000000000", c_num_zero=0,
               c_datetime=dt("2024-01-01 00:00:00.099"),
               c_datetimetz="DATETIMETZ'2024-01-01 00:00:00.010 -09:30'",
               c_datetimeltz="DATETIMELTZ'2024-01-01 00:00:00.001 +00:00'",
               c_blob="BIT_TO_BLOB(X'00')", c_varchar=lit("tab\there  trailing  "),
               updated_at=dt("2025-03-01 00:00:04")),
        # 5: upper limits
        insert("typesdemo", id=5, c_date="DATE'9999-12-31'", c_timestamp="TIMESTAMP'2038-01-19 03:14:07'",
               c_datetime=dt("9999-12-31 23:59:59.999"), c_double="1.7976931348623157E308",
               updated_at=dt("2025-03-01 00:00:05")),
    ]

    # strpk: VARCHAR key with a case-insensitive collation, mixed case, 'ü', empty string, NULL cursors, tied cursors
    keys = [("Alpha", "2025-01-01 00:00:00"), ("bravo", "2025-01-01 00:00:00"), ("Charlie", "2025-01-02 00:00:00"),
            ("delta", "2025-01-02 00:00:00"), ("Echo", None), ("mike", "2025-01-01 00:00:00"),
            ("ü", "2025-01-03 00:00:00"), ("zebra", "2025-01-03 00:00:00"), ("Zulu", None),
            ("O'Brien", "2025-01-02 00:00:00"), ("", "2025-01-01 00:00:00")]
    s["strpk"] = ["CREATE TABLE {S}.strpk (id VARCHAR(30) COLLATE utf8_en_ci PRIMARY KEY, val INT, updated_at DATETIME)"]
    for number, (key, ts) in enumerate(keys, 1):
        s["strpk"].append(insert("strpk", id=chars("utf8", key), val=number, updated_at=dt(ts) if ts else "NULL"))

    # compositepk: INT + VARCHAR (iso88591_bin: case-sensitive), same first column, ties on the cursor
    s["compositepk"] = ["CREATE TABLE {S}.compositepk (a INT, b VARCHAR(20), val VARCHAR(50), updated_at DATETIME, "
                        "PRIMARY KEY (a, b))"]
    for a, b, ts in [(1, "a", "2025-01-01 00:00:00"), (1, "B", "2025-01-01 00:00:00"), (1, "b", "2025-01-02 00:00:00"),
                     (2, "a", "2025-01-02 00:00:00"), (2, "", "2025-01-02 00:00:00"), (3, "x y", "2025-01-03 00:00:00"),
                     (10, "a", "2025-01-03 00:00:00"), (10, "z", None), (-5, "neg", "2025-01-01 00:00:00")]:
        s["compositepk"].append(insert("compositepk", a=a, b=lit(b), val=lit(f"{a}/{b}"),
                                       updated_at=dt(ts) if ts else "NULL"))

    # nopk: no primary key, including an exact duplicate row; synced insert-only with a warning, the duplicate merges
    s["nopk"] = ["CREATE TABLE {S}.nopk (id INT, name VARCHAR(30), updated_at DATETIME)"]
    for i, name in [(1, "one"), (2, "two"), (2, "two"), (3, "three")]:
        s["nopk"].append(insert("nopk", id=i, name=lit(name), updated_at=dt("2025-01-01 00:00:00")))

    # fullreload: primary key, no cursor column (no updated_at; created_at is not a candidate)
    s["fullreload"] = ["CREATE TABLE {S}.fullreload (id INT PRIMARY KEY, name VARCHAR(50), "
                       "created_at DATETIME, amount NUMERIC(10,2))"]
    for i in range(1, 13):
        s["fullreload"].append(insert("fullreload", id=i, name=lit(f"row {i}"),
                                      created_at=dt(f"2025-01-{i:02d} 10:00:00"), amount=f"{i * 100 + 0.05:.2f}"))

    # batchtest: 25 rows, 4 distinct cursor values, 3 NULL cursors
    s["batchtest"] = ["CREATE TABLE {S}.batchtest (id INT PRIMARY KEY, label VARCHAR(20), updated_at DATETIME)"]
    for i in range(1, 26):
        ts = ("2025-01-01 00:00:00" if i <= 7 else "2025-01-02 00:00:00" if i <= 14 else
              "2025-01-03 00:00:00" if i <= 20 else "2025-01-04 00:00:00" if i <= 22 else None)
        s["batchtest"].append(insert("batchtest", id=i, label=lit(f"batch {i}"), updated_at=dt(ts) if ts else "NULL"))

    # unicodepk: composite key, first column iso88591 with non-ASCII, second utf8 with 2-, 3- and 4-byte characters
    s["unicodepk"] = ["CREATE TABLE {S}.unicodepk (k1 VARCHAR(20) CHARSET iso88591, k2 VARCHAR(20) CHARSET utf8, "
                      "val INT, updated_at DATETIME, PRIMARY KEY (k1, k2))"]
    for number, (k1, k2, ts) in enumerate([
            ("é", "x", "2025-01-01 00:00:00"), ("é", "\U0001F600", "2025-01-01 00:00:00"),
            ("ü", "€", "2025-01-02 00:00:00"), ("ñ", "ü", "2025-01-02 00:00:00"),
            ("abc", "\U0001F600\U0001F600", "2025-01-03 00:00:00"), ("abc", "한", "2025-01-03 00:00:00"),
            ("abc", "\U00010348", None), ("plain", "ascii", "2025-01-01 00:00:00")], 1):
        s["unicodepk"].append(insert("unicodepk", k1=chars("iso88591", k1), k2=chars("utf8", k2), val=number,
                                     updated_at=dt(ts) if ts else "NULL"))

    # binkey: key in the binary charset (raw bytes, including non-UTF-8 bytes and a NUL)
    s["binkey"] = ["CREATE TABLE {S}.binkey (k VARCHAR(20) CHARSET binary PRIMARY KEY, val INT, updated_at DATETIME)"]
    for number, (raw, ts) in enumerate([(b"\xc3\xbcA\xff", "2025-01-01 00:00:00"), (b"\x00\x01", "2025-01-01 00:00:00"),
                                        (b"A", "2025-01-02 00:00:00"), (b"\xff", "2025-01-02 00:00:00"),
                                        (b"\xfe\xff", "2025-01-03 00:00:00"), (b"AB", None)], 1):
        s["binkey"].append(insert("binkey", k=chars("binary", raw), val=number, updated_at=dt(ts) if ts else "NULL"))

    # charsets: euckr and binary data columns (plus utf8 and iso88591 for contrast), integer key
    s["charsets"] = ["CREATE TABLE {S}.charsets (id INT PRIMARY KEY, c_euckr VARCHAR(50) CHARSET euckr, "
                     "c_bin VARCHAR(50) CHARSET binary, c_utf8 VARCHAR(50) CHARSET utf8, "
                     "c_iso VARCHAR(50) CHARSET iso88591, updated_at DATETIME)"]
    s["charsets"].append(insert("charsets", id=1, c_euckr=chars("euckr", "한글 text"),
                                c_bin=chars("binary", b"\xde\xad\xbe\xef"), c_utf8=chars("utf8", "€ \U0001F600"),
                                c_iso=chars("iso88591", "café"), updated_at=dt("2025-01-01 00:00:00")))
    s["charsets"].append(insert("charsets", id=2, updated_at=dt("2025-01-01 00:00:00")))
    s["charsets"].append(insert("charsets", id=3, c_euckr=chars("euckr", "ABC"), c_bin=chars("binary", b"plain"),
                                updated_at=dt("2025-01-02 00:00:00")))

    # enumpk: the primary key includes an ENUM; the connector must skip the table with a warning
    s["enumpk"] = ["CREATE TABLE {S}.enumpk (e ENUM('red','green','blue') NOT NULL, id INT NOT NULL, "
                   "label VARCHAR(20), updated_at DATETIME, PRIMARY KEY (e, id))"]
    for e, i in [("red", 1), ("green", 1), ("blue", 2), ("green", 3)]:
        s["enumpk"].append(insert("enumpk", e=lit(e), id=i, label=lit(f"{e}{i}"), updated_at=dt("2025-01-01 00:00:00")))
    return s


# ---------------------------------------------------------------------------------------------
# Database access
# ---------------------------------------------------------------------------------------------


def jdbc_url(cfg):
    return f"jdbc:cubrid:{cfg['host']}:{cfg['port']}:{cfg['database']}:::?zeroDateTimeBehavior=convertToNull"


def connect(cfg):
    jpype.startJVM("-Xmx256m", classpath=[cfg["jdbc_jar"]], convertStrings=True)
    jpype.JClass("cubrid.jdbc.driver.CUBRIDDriver")
    props = jpype.JClass("java.util.Properties")()
    props.setProperty("user", cfg["username"])
    props.setProperty("password", cfg["password"])
    conn = jpype.JClass("java.sql.DriverManager").getConnection(jdbc_url(cfg), props)
    conn.setAutoCommit(True)
    return conn


def execute(conn, sql):
    statement = conn.createStatement()
    try:
        statement.execute(sql)
    finally:
        statement.close()


def query(conn, sql):
    statement = conn.createStatement()
    try:
        result = statement.executeQuery(sql)
        n = result.getMetaData().getColumnCount()
        rows = []
        while result.next():
            rows.append(tuple(result.getString(i) for i in range(1, n + 1)))
        return rows
    finally:
        statement.close()


def build(conn):
    statements = build_statements()
    for table in TABLES:
        execute(conn, f"DROP TABLE IF EXISTS {SCHEMA}.{table}")
        for sql in statements[table]:
            try:
                execute(conn, sql.replace("{S}", SCHEMA))
            except Exception as error:
                raise RuntimeError(f"{table}: {sql[:160]!r}: {str(error)[:300]}") from None
        count = query(conn, f"SELECT COUNT(*) FROM {SCHEMA}.{table}")[0][0]
        print(f"{SCHEMA}.{table}: {count} rows")


# ---------------------------------------------------------------------------------------------
# Verification with the connector
# ---------------------------------------------------------------------------------------------


class Checks:
    def __init__(self):
        self.failed = 0

    def check(self, label, ok, detail=""):
        print(f"[{'PASS' if ok else 'FAIL'}] {label}" + (f": {detail}" if detail and not ok else ""), flush=True)
        self.failed += 0 if ok else 1


def same_number(a, b):
    return a is not None and b is not None and Decimal(str(a)) == Decimal(str(b))


def verify(cfg, connector, work):
    import duckdb

    work = os.path.abspath(work)
    shutil.rmtree(work, ignore_errors=True)
    project = os.path.join(work, "project")
    os.makedirs(project)
    source_dir = os.path.dirname(os.path.abspath(connector))
    for name in sorted(os.listdir(source_dir)):  # every module, requirements.txt and drivers/
        path = os.path.join(source_dir, name)
        if (name.endswith(".py") and not name.startswith(".") and name != "scenarios.py") or name == "requirements.txt":
            shutil.copy(path, project)
        elif name == "drivers" and os.path.isdir(path):
            shutil.copytree(path, os.path.join(project, name), dirs_exist_ok=True)
    with open(os.path.join(project, "state.json"), "w") as f:
        f.write("{}")
    config_path = os.path.join(work, "config.json")
    with open(config_path, "w") as f:
        json.dump(dict(cfg, schemas=SCHEMA, include_tables=",".join(TABLES), exclude_tables="",
                       cursor_columns="updated_at", cursor_overrides=""), f)
    os.chmod(config_path, 0o600)
    log_path = os.path.join(work, "sync.log")
    env = dict(os.environ, PYTHONUNBUFFERED="1",
               PATH=os.path.dirname(sys.executable) + os.pathsep + os.environ.get("PATH", ""))
    with open(log_path, "w") as log:
        proc = subprocess.run(["fivetran", "debug", "--configuration", config_path, "--state",
                               os.path.join(project, "state.json"), "--naming", "SOURCE", "--non-interactive"],
                              cwd=project, stdout=log, stderr=subprocess.STDOUT, env=env, timeout=900)
    text = open(log_path).read()
    c = Checks()
    c.check("sync succeeded", "SYNC SUCCEEDED" in text and proc.returncode == 0, f"rc {proc.returncode}, see {log_path}")
    warnings = [line.strip() for line in text.splitlines()
                if "WARNING" in line.upper() and ("skipped" in line or "no primary key" in line)]
    print("skip and keyless warnings in the log:")
    for line in warnings:
        print("   ", line[:300])
    c.check("nopk synced insert-only with a warning",
            any("no primary key" in w and "insert-only" in w and "nopk" in w for w in warnings))
    c.check("enumpk skipped with a warning", any("enumpk" in w and "cannot be used for paging" in w for w in warnings))

    dst = duckdb.connect(os.path.join(project, "files", "warehouse.db"), read_only=True)
    try:
        dst.execute("SET TimeZone = 'UTC'")
    except Exception as error:  # ICU extension missing: zoned columns are then compared in local time
        print("could not set DuckDB time zone:", error)
    present = {r[0].lower() for r in dst.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = ?", [SCHEMA]).fetchall()}
    for table in TABLES:
        expected_present = table != "enumpk"
        c.check(f"table {table} {'present' if expected_present else 'absent'} in the destination",
                (table in present) == expected_present, f"present: {sorted(present)}")

    n = lambda table: dst.execute(f'SELECT COUNT(*) FROM "{SCHEMA}"."{table}"').fetchone()[0]
    for table, expected in [("typesdemo", 5), ("strpk", 11), ("compositepk", 9), ("fullreload", 12), ("batchtest", 25),
                            ("unicodepk", 8), ("binkey", 6), ("charsets", 3),
                            ("nopk", 3)]:
        c.check(f"{table}: {expected} rows", n(table) == expected, f"got {n(table)}")

    # typesdemo: declared types and values
    types = dict(dst.execute("SELECT column_name, data_type FROM information_schema.columns "
                             "WHERE table_schema = ? AND table_name = 'typesdemo'", [SCHEMA]).fetchall())
    print("typesdemo destination types:", json.dumps(types, sort_keys=True))
    cur = dst.execute(f'SELECT * FROM "{SCHEMA}"."typesdemo"')
    names = [d[0] for d in cur.description]
    id_index = names.index("id")
    rows = {r[id_index]: dict(zip(names, r)) for r in cur.fetchall()}

    def tz(column, row):
        """A zoned value as a naive datetime in UTC (DuckDB prints it as 'YYYY-MM-DD HH:MM:SS[.ffffff]+00')."""
        text = dst.execute(f'SELECT CAST("{column}" AS VARCHAR) FROM "{SCHEMA}"."typesdemo" WHERE id = ?', [row]).fetchone()[0]
        if text is None or not text.endswith("+00"):
            return text
        return datetime.fromisoformat(text[:-3])

    def jeq(value, expected, sort=False):
        got = json.loads(value) if isinstance(value, str) else value
        return (sorted(got, key=str) if sort else got) == expected

    r1, r2, r3, r4, r5 = (rows.get(i, {}) for i in (1, 2, 3, 4, 5))
    t = lambda label, ok, detail="": c.check(f"typesdemo {label}", ok, detail)
    t("1 SHORT / INTEGER", (r1.get("c_short"), r1.get("c_int")) == (123, 2147483647))
    t("1/3 BIGINT at +-2**63 exact, column typed integer",
      (r1.get("c_bigint"), r3.get("c_bigint")) == (9223372036854775807, -9223372036854775808) and types.get("c_bigint") == "BIGINT",
      f"column typed {types.get('c_bigint')}, values {r1.get('c_bigint')!r} / {r3.get('c_bigint')!r}")
    t("1 38-digit NUMERIC", r1.get("c_num_big") == Decimal("9" * 38), repr(r1.get("c_num_big")))
    t("1 NUMERIC(38,10)", r1.get("c_num_scale") == Decimal("1234567890123456789012345678.1234567890"), repr(r1.get("c_num_scale")))
    t("1 zero NUMERIC(10,2)", same_number(r1.get("c_num_zero"), 0), repr(r1.get("c_num_zero")))
    t("1 float/double/monetary", (r1.get("c_float"), r1.get("c_double"), r1.get("c_monetary")) == (1.5, 2.718281828459045, 12.5),
      repr((r1.get("c_float"), r1.get("c_double"), r1.get("c_monetary"))))
    t("1 date/time/timestamp/datetime (123 ms)",
      (r1.get("c_date"), r1.get("c_time"), r1.get("c_timestamp"), r1.get("c_datetime")) ==
      (date(2024, 2, 29), "23:59:59", datetime(2024, 6, 15, 12), datetime(2024, 6, 15, 12, 0, 0, 123000)),
      repr((r1.get("c_date"), r1.get("c_time"), r1.get("c_timestamp"), r1.get("c_datetime"))))
    t("1 TIMESTAMPTZ 12:00 +05:30 -> 06:30Z", tz("c_timestamptz", 1) == datetime(2024, 6, 15, 6, 30), tz("c_timestamptz", 1))
    t("1 TIMESTAMPLTZ 12:00 -03:00 -> 15:00Z", tz("c_timestampltz", 1) == datetime(2024, 6, 15, 15, 0), tz("c_timestampltz", 1))
    t("1 DATETIMETZ 10:20:30.005 +05:30 -> 04:50:30.005Z", tz("c_datetimetz", 1) == datetime(2024, 3, 5, 4, 50, 30, 5000), tz("c_datetimetz", 1))
    t("1 DATETIMELTZ 12:00:00.007 +05:30 -> 06:30:00.007Z", tz("c_datetimeltz", 1) == datetime(2024, 6, 15, 6, 30, 0, 7000), tz("c_datetimeltz", 1))
    t("1 BIT / BIT VARYING / BLOB", (bytes(r1.get("c_bit") or b""), bytes(r1.get("c_varbit") or b""), bytes(r1.get("c_blob") or b"")) ==
      (b"\xab\xcd", b"\x01\x02\x03\x04\x05", b"\xde\xad\xbe\xef"))
    t("1 CHAR keeps padding / VARCHAR / ENUM / CLOB",
      (r1.get("c_char"), r1.get("c_varchar"), r1.get("c_enum"), r1.get("c_clob")) == ("abc       ", "it's text", "green", "hello clob"),
      repr((r1.get("c_char"), r1.get("c_varchar"), r1.get("c_enum"), r1.get("c_clob"))))
    t("1 JSON", jeq(r1.get("c_json"), {"a": [1, 2], "b": None}), repr(r1.get("c_json")))
    t("1 SET / MULTISET / SEQUENCE", jeq(r1.get("c_set"), [1, 2, 3], True) and jeq(r1.get("c_multiset"), ["x", "x", "y"], True)
      and jeq(r1.get("c_sequence"), [3, 1, 2, 1]), repr((r1.get("c_set"), r1.get("c_multiset"), r1.get("c_sequence"))))
    t("2 every data column NULL", all(v is None for k, v in r2.items() if k not in ("id", "updated_at") and not k.startswith("_fivetran")),
      repr({k: v for k, v in r2.items() if v is not None}))
    t("3 negative extremes", (r3.get("c_short"), r3.get("c_int"), r3.get("c_bigint")) == (-32768, -2147483648, -9223372036854775808))
    t("3 -38-digit NUMERIC / 1E-10", r3.get("c_num_big") == Decimal("-" + "9" * 38) and r3.get("c_num_scale") == Decimal("0.0000000001"),
      repr((r3.get("c_num_big"), r3.get("c_num_scale"))))
    t("3 year 0001 date and datetime (5 ms)", (r3.get("c_date"), r3.get("c_datetime")) == (date(1, 1, 1), datetime(1, 1, 1, 0, 0, 0, 5000)),
      repr((r3.get("c_date"), r3.get("c_datetime"))))
    t("3 DATETIMETZ America/New_York EDT 08:00:00.123 -> 12:00:00.123Z", tz("c_datetimetz", 3) == datetime(2024, 7, 1, 12, 0, 0, 123000), tz("c_datetimetz", 3))
    t("3 TIMESTAMPTZ Asia/Kolkata 08:00 -> 02:30Z", tz("c_timestamptz", 3) == datetime(2024, 7, 1, 2, 30), tz("c_timestamptz", 3))
    t("3 empty CHAR / VARCHAR / empty collections", (r3.get("c_char"), r3.get("c_varchar")) in [("", ""), ("          ", "")] and
      jeq(r3.get("c_set"), []) and jeq(r3.get("c_sequence"), []), repr((r3.get("c_char"), r3.get("c_varchar"), r3.get("c_set"))))
    t("4 zero NUMERICs", all(same_number(r4.get(k), 0) for k in ("c_num_big", "c_num_scale", "c_num_zero")),
      repr((r4.get("c_num_big"), r4.get("c_num_scale"), r4.get("c_num_zero"))))
    t("4 milliseconds 99 / 10 (-09:30 -> 09:30:00.010Z) / 1",
      r4.get("c_datetime") == datetime(2024, 1, 1, 0, 0, 0, 99000) and tz("c_datetimetz", 4) == datetime(2024, 1, 1, 9, 30, 0, 10000)
      and tz("c_datetimeltz", 4) == datetime(2024, 1, 1, 0, 0, 0, 1000), repr((r4.get("c_datetime"), tz("c_datetimetz", 4), tz("c_datetimeltz", 4))))
    t("4 BLOB 0x00 and tab/trailing-space VARCHAR", bytes(r4.get("c_blob") or b"") == b"\x00" and r4.get("c_varchar") == "tab\there  trailing  ",
      repr((r4.get("c_blob"), r4.get("c_varchar"))))
    t("5 year 9999 datetime (999 ms), 2038 timestamp, max double",
      r5.get("c_datetime") == datetime(9999, 12, 31, 23, 59, 59, 999000) and r5.get("c_timestamp") == datetime(2038, 1, 19, 3, 14, 7)
      and r5.get("c_date") == date(9999, 12, 31) and r5.get("c_double") == 1.7976931348623157e308,
      repr((r5.get("c_datetime"), r5.get("c_timestamp"), r5.get("c_double"))))

    # string and composite keys
    keys = sorted(r[0] for r in dst.execute(f'SELECT "id" FROM "{SCHEMA}"."strpk"').fetchall())
    c.check("strpk: all 11 keys incl. 'ü', '' and O'Brien", keys == sorted(["Alpha", "bravo", "Charlie", "delta", "Echo", "mike", "ü", "zebra", "Zulu", "O'Brien", ""]), repr(keys))
    nulls = dst.execute(f'SELECT COUNT(*) FROM "{SCHEMA}"."strpk" WHERE "updated_at" IS NULL').fetchone()[0]
    c.check("strpk: 2 NULL cursors delivered", nulls == 2, str(nulls))
    keys = sorted(dst.execute(f'SELECT "a", "b" FROM "{SCHEMA}"."compositepk"').fetchall())
    c.check("compositepk: 9 keys incl. 'B' / 'b' / ''", keys == sorted([(1, "a"), (1, "B"), (1, "b"), (2, "a"), (2, ""), (3, "x y"), (10, "a"), (10, "z"), (-5, "neg")]), repr(keys))
    c.check("fullreload: ids 1..12, amount 100.05 for id 1",
            sorted(r[0] for r in dst.execute(f'SELECT "id" FROM "{SCHEMA}"."fullreload"').fetchall()) == list(range(1, 13))
            and same_number(dst.execute(f'SELECT "amount" FROM "{SCHEMA}"."fullreload" WHERE "id" = 1').fetchone()[0], "100.05"))
    c.check("batchtest: ids 1..25, 3 NULL cursors",
            sorted(r[0] for r in dst.execute(f'SELECT "id" FROM "{SCHEMA}"."batchtest"').fetchall()) == list(range(1, 26))
            and dst.execute(f'SELECT COUNT(*) FROM "{SCHEMA}"."batchtest" WHERE "updated_at" IS NULL').fetchone()[0] == 3)
    keys = sorted(dst.execute(f'SELECT "k1", "k2" FROM "{SCHEMA}"."unicodepk"').fetchall())
    expected = sorted([("é", "x"), ("é", "\U0001F600"), ("ü", "€"), ("ñ", "ü"), ("abc", "\U0001F600\U0001F600"),
                       ("abc", "한"), ("abc", "\U00010348"), ("plain", "ascii")])
    c.check("unicodepk: 8 composite keys, 4-byte characters intact", keys == expected, repr(keys))
    keys = sorted(bytes(r[0]) for r in dst.execute(f'SELECT "k" FROM "{SCHEMA}"."binkey"').fetchall())
    c.check("binkey: 6 raw-byte keys", keys == sorted([b"\xc3\xbcA\xff", b"\x00\x01", b"A", b"\xff", b"\xfe\xff", b"AB"]), repr(keys))
    row = dst.execute(f'SELECT "c_euckr", "c_bin", "c_utf8", "c_iso" FROM "{SCHEMA}"."charsets" WHERE "id" = 1').fetchone()
    c.check("charsets: euckr '한글 text', binary DEADBEEF, utf8 and iso88591 columns",
            row[0] == "한글 text" and bytes(row[1] or b"") == b"\xde\xad\xbe\xef" and row[2] == "€ \U0001F600" and row[3] == "café", repr(row))
    dst.close()
    print(f"{c.failed} check(s) failed; log {log_path}")
    return c.failed


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", required=True, help="JSON with host, port, database, username, password, jdbc_jar")
    parser.add_argument("--verify", metavar="CONNECTOR_PY", help="after building, sync the tables with this connector.py and check the result")
    parser.add_argument("--work", default="verify-work", help="scratch directory for --verify (recreated)")
    parser.add_argument("--no-build", action="store_true", help="with --verify: skip the (re)build and verify the existing tables")
    args = parser.parse_args()
    cfg = json.load(open(args.config))
    conn = connect(cfg)
    if not args.no_build:
        build(conn)
    if args.verify:
        sys.exit(1 if verify(cfg, args.verify, args.work) else 0)


if __name__ == "__main__":
    main()
