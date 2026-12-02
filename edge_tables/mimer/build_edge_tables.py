"""Build the Mimer SQL connector's edge-case tables in schema FTTest (databank FTTESTDB).

Usage (on the VM, with a config JSON that has host, port, database, username, password; only those keys are read):

    export PATH=/opt/sdk-test-dbs/venv/bin:$PATH
    python build_edge_tables.py --config ~/scn-run/scn/mimer/scn.config.json

Idempotent: each table is dropped (if it exists) and recreated with the same rows. It touches only the ten tables
named in TABLES, in schema FTTest. FTTest.customers / FTTest.orders (the scenario fixture) and everything in SYSADM
(the seeded tables) are never read or written. Mimer's client finds the database through an SQLHOSTS file, so the
script writes one (from host / port / database) to a temp directory and points MIMER_SQLHOSTS at it, the way the
connector does. Passwords are never printed.

Mimer notes that shape the DDL: no IF NOT EXISTS, no multi-row INSERT VALUES, no TIMESTAMP WITH TIME ZONE, no
CREATE TABLE ... AS SELECT; tables are created `IN FTTESTDB`; identifiers keep their case but compare
case-insensitively; mimerpy cannot write CLOB / NCLOB parameters over about 64k characters unless its setter is
replaced (see set_lob_text_chunked).
"""
import argparse
import ctypes
import json
import os
import random
import sys
import tempfile
from datetime import datetime

import mimerpy
from mimerpy import cursorPy, mimerapi

SCHEMA = "FTTest"
DATABANK = "FTTESTDB"
TABLES = ["typesdemo", "strpk", "compositepk", "nopk", "t9", "ts9cur", "uuidpk", "uq", "lobtest", "ties"]

# LOB sizes of lobtest (characters for the CLOB / NCLOB, bytes for the BLOB)
CLOB_ASCII_CHARS = 1_000_000
CLOB_LATIN1_CHARS = 1_000_000
NCLOB_CHARS = 1_000_000
BLOB_BYTES = 1_500_000


# ---------------------------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------------------------


def set_lob_text_chunked(statement_ptr, parameter_number, text):
    """Replacement for mimerpy 1.3.11's CLOB / NCLOB parameter setter.

    mimerpy passes the UTF-8 byte length to MimerSetLob, but Mimer expects the length in characters, and it sends the
    value in one call, so values above about 64k characters (and any non-ASCII CLOB) fail with -19118 "Client and
    server disagreed on LOB length". This sends the character count and the text in 20,000-character chunks. It only
    affects writing LOB parameters; reading is unaffected."""
    sp = int(statement_ptr)
    handle = mimerapi._cached_stmt_handle(sp)
    if text is None:
        return int(mimerapi._MimerSetNull(handle, mimerapi._arg_i16(parameter_number)))
    lob = mimerapi.MimerLob()
    rc = mimerapi._MimerSetLob(handle, mimerapi._arg_i16(parameter_number), ctypes.c_size_t(len(text)), ctypes.byref(lob))
    for start in range(0, len(text), 20000):
        if rc < 0:
            break
        raw = text[start:start + 20000].encode("utf-8")
        rc = mimerapi._MimerSetNclobData8(ctypes.byref(lob), mimerapi._set_utf8_cstring_keep(sp, raw), ctypes.c_size_t(len(raw)))
    return int(rc)


def connect(config):
    database = config.get("database") or "mimerdb"
    sqlhosts_dir = tempfile.mkdtemp(prefix="mimer_sqlhosts_")
    path = os.path.join(sqlhosts_dir, "sqlhosts")
    with open(path, "w") as f:
        f.write(f"REMOTE:\n   {database}    {config.get('host') or 'localhost'}    ''    ''    {config.get('port') or 1360}\n")
    os.environ["MIMER_SQLHOSTS"] = path
    conn = mimerpy.connect(dsn=database, user=config.get("username") or "SYSADM", password=config["password"])
    conn.autocommit = True
    cursorPy.set_funcs[mimerapi.MIMER_TYPE_CLOB] = set_lob_text_chunked
    cursorPy.set_funcs[mimerapi.MIMER_TYPE_NCLOB] = set_lob_text_chunked
    return conn


class Db:
    def __init__(self, conn):
        self.conn = conn

    def x(self, sql, params=None):
        cursor = self.conn.cursor()
        try:
            cursor.execute(sql, params) if params else cursor.execute(sql)
            return cursor.fetchall() if cursor.description else None
        finally:
            cursor.close()

    def drop_if_exists(self, table):
        assert table in TABLES, f"refusing to touch {table}"
        found = self.x("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?", [SCHEMA, table])
        if found:
            self.x(f"DROP TABLE {SCHEMA}.{table} CASCADE")

    def create(self, table, ddl):
        self.drop_if_exists(table)
        self.x(f"CREATE TABLE {SCHEMA}.{table} ({ddl}) IN {DATABANK}")

    def insert(self, table, row):
        """row: {column: value}. A plain Python value is bound as a parameter; Raw(sql) is put into the statement
        as is (numbers, dates, intervals ...); Expr(sql_with_?, value) binds the value inside a function call."""
        assert table in TABLES
        names, markers, params = [], [], []
        for column, value in row.items():
            names.append(column)
            if isinstance(value, Raw):
                markers.append(value.sql)
            elif isinstance(value, Expr):
                markers.append(value.sql)
                params.append(value.value)
            else:
                markers.append("?")
                params.append(value)
        self.x(f"INSERT INTO {SCHEMA}.{table} ({', '.join(names)}) VALUES ({', '.join(markers)})", params or None)


class Raw:
    def __init__(self, sql):
        self.sql = sql


class Expr:
    def __init__(self, sql, value):
        self.sql, self.value = sql, value


def uuid_text(text):
    return Expr("BUILTIN.UUID_FROM_TEXT(?)", text)


# ---------------------------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------------------------


def build_typesdemo(db):
    """Every column type the connector handles; two rows whose cursor (updated_at) is NULL, so both are re-sent every
    sync through the NULL-cursor pass. Row 1 holds ordinary values, row 2 extremes and NULLs."""
    db.create("typesdemo", """
        id INTEGER NOT NULL PRIMARY KEY,
        c_smallint SMALLINT, c_integer INTEGER, c_bigint BIGINT,
        c_dec10_2 DECIMAL(10,2), c_dec38_10 DECIMAL(38,10), c_dec45_5 DECIMAL(45,5), c_numeric NUMERIC(12,3),
        c_double DOUBLE PRECISION, c_real REAL, c_float10 FLOAT(10), c_float30 FLOAT(30),
        c_char CHAR(8), c_varchar VARCHAR(50), c_nchar NCHAR(8), c_nvarchar NVARCHAR(50),
        c_clob CLOB(1M), c_nclob NCLOB(1M),
        c_binary BINARY(4), c_varbinary VARBINARY(20), c_blob BLOB(2M),
        c_date DATE, c_time0 TIME, c_time3 TIME(3), c_time9 TIME(9),
        c_ts3 TIMESTAMP(3), c_ts6 TIMESTAMP(6), c_ts9 TIMESTAMP(9),
        c_boolean BOOLEAN, c_interval_ym INTERVAL YEAR TO MONTH, c_interval_ds INTERVAL DAY TO SECOND,
        c_uuid BUILTIN.UUID, updated_at TIMESTAMP(6)""")
    db.insert("typesdemo", {
        "id": 1,
        "c_smallint": Raw("123"), "c_integer": Raw("123456789"), "c_bigint": Raw("1234567890123"),
        "c_dec10_2": Raw("12345678.90"), "c_dec38_10": Raw("1234567890123456789012345678.1234567890"),
        "c_dec45_5": Raw("1234567890123456789012345678901234567890.12345"), "c_numeric": Raw("123456789.123"),
        "c_double": Raw("3.141592653589793E0"), "c_real": Raw("2.5E0"),
        "c_float10": Raw("123456.789"), "c_float30": Raw("1234567890.12345678901234567890"),
        "c_char": "abc", "c_varchar": "plain text", "c_nchar": "äbc", "c_nvarchar": "unicode é€\U0001F600",
        "c_clob": "clob text " * 5, "c_nclob": "nclob é€\U0001F600 " * 5,
        "c_binary": b"\x00\x01\xfe\xff", "c_varbinary": b"var\x00binary", "c_blob": bytes(range(256)) * 8,
        "c_date": Raw("DATE '2024-03-01'"), "c_time0": Raw("TIME '12:34:56'"), "c_time3": Raw("TIME '12:34:56.789'"),
        "c_time9": Raw("TIME '12:34:56.123456789'"),
        "c_ts3": Raw("TIMESTAMP '2024-03-01 12:34:56.789'"), "c_ts6": Raw("TIMESTAMP '2024-03-01 12:34:56.123456'"),
        "c_ts9": Raw("TIMESTAMP '2024-03-01 12:34:56.123456789'"),
        "c_boolean": Raw("TRUE"), "c_interval_ym": Raw("INTERVAL '2-03' YEAR TO MONTH"),
        "c_interval_ds": Raw("INTERVAL '3 04:05:06.123456' DAY TO SECOND"),
        "c_uuid": uuid_text("123e4567-e89b-12d3-a456-426614174000"), "updated_at": Raw("NULL"),
    })
    db.insert("typesdemo", {
        "id": 2,
        "c_smallint": Raw("-32768"), "c_integer": Raw("-2147483648"), "c_bigint": Raw("9223372036854775807"),
        "c_dec10_2": Raw("-99999999.99"), "c_dec38_10": Raw("-9999999999999999999999999999.9999999999"),
        "c_dec45_5": Raw("9999999999999999999999999999999999999999.99999"), "c_numeric": Raw("-0.001"),
        "c_double": Raw("1.5E300"), "c_real": Raw("-1.5E30"),
        "c_float10": Raw("-0.000123456"), "c_float30": Raw("-9999999999999999999999.99999999"),
        # NULLs for the rest
        "c_char": None, "c_varchar": "", "c_nchar": None, "c_nvarchar": None, "c_clob": None, "c_nclob": None,
        "c_binary": None, "c_varbinary": b"", "c_blob": None,
        "c_date": Raw("DATE '9999-12-31'"), "c_time0": Raw("TIME '00:00:00'"), "c_time3": Raw("NULL"),
        "c_time9": Raw("NULL"), "c_ts3": Raw("TIMESTAMP '1970-01-01 00:00:00.001'"), "c_ts6": Raw("NULL"),
        "c_ts9": Raw("TIMESTAMP '2024-12-31 23:59:59.999999999'"),
        "c_boolean": Raw("FALSE"), "c_interval_ym": Raw("NULL"), "c_interval_ds": Raw("NULL"),
        "c_uuid": Raw("NULL"), "updated_at": Raw("NULL"),
    })


STRPK_KEYS = ["Alpha", "alpha", "ALPHA", "Bravo Charlie", " leading space", "inner  double  space", "ünïcödé",
              "日本語", "Ω mega", "emoji \U0001F600 key", "with 'quote'", "semi;colon,comma"]


def build_strpk(db):
    """NVARCHAR primary key with mixed case, unicode, spaces and quotes (keys that differ only in case are distinct
    data values; Mimer compares data case-sensitively). Cursor updated_at has ties."""
    db.create("strpk", "id NVARCHAR(100) NOT NULL PRIMARY KEY, label VARCHAR(50), updated_at TIMESTAMP(6)")
    for i, key in enumerate(STRPK_KEYS):
        db.insert("strpk", {"id": key, "label": f"row {i}", "updated_at": Raw(f"TIMESTAMP '2024-05-0{1 + i % 3} 10:00:00'")})


def build_compositepk(db):
    db.create("compositepk", "region VARCHAR(20) NOT NULL, seq INTEGER NOT NULL, amount DECIMAL(10,2), "
                             "updated_at TIMESTAMP(6), PRIMARY KEY (region, seq)")
    n = 0
    for region in ("north", "North", "south", "east west"):
        for seq in (1, 2, 10):
            n += 1
            db.insert("compositepk", {"region": region, "seq": seq, "amount": Raw(f"{n}.25"),
                                      "updated_at": Raw(f"TIMESTAMP '2024-06-0{1 + n % 2} 08:00:00'")})


def build_nopk(db):
    """No primary key (must be skipped by the connector with one op.warning), with exact duplicate rows."""
    db.create("nopk", "id INTEGER, val VARCHAR(20), updated_at TIMESTAMP(6)")
    for row_id, val in ((1, "a"), (1, "a"), (2, "b"), (3, None)):
        db.insert("nopk", {"id": row_id, "val": val, "updated_at": Raw("TIMESTAMP '2024-01-01 00:00:00'")})


def build_t9(db):
    """TIMESTAMP(9), UUID and DATE with no cursor column named updated_at: a full reload (deferred truncate)."""
    db.create("t9", "id INTEGER NOT NULL PRIMARY KEY, ts9 TIMESTAMP(9), u BUILTIN.UUID, d DATE")
    rows = [(1, "2024-01-01 00:00:00.123456789", "11111111-1111-1111-1111-111111111111", "2024-01-01"),
            (2, "2024-01-01 00:00:00.123456001", "22222222-2222-2222-2222-222222222222", "2024-02-29"),
            (3, "2023-12-31 23:59:59.999999999", "33333333-3333-3333-3333-333333333333", "2000-01-01")]
    for row_id, ts, u, d in rows:
        db.insert("t9", {"id": row_id, "ts9": Raw(f"TIMESTAMP '{ts}'"), "u": uuid_text(u), "d": Raw(f"DATE '{d}'")})


# Rows 1-3 share the microsecond .123456 and differ only below it; rows 4-6 share the second 01 with 1, 2 and 3 ns.
TS9_VALUES = [(1, "2024-01-01 00:00:00.123456100"), (2, "2024-01-01 00:00:00.123456200"), (3, "2024-01-01 00:00:00.123456300"),
              (4, "2024-01-01 00:00:01.000000001"), (5, "2024-01-01 00:00:01.000000002"), (6, "2024-01-01 00:00:01.000000003")]


def build_ts9cur(db):
    """TIMESTAMP(9) cursor (named updated_at, so it is chosen) with ties below 1 microsecond: the connector must keep
    the exact nanosecond text as its position, because the delivered datetime is truncated to microseconds."""
    db.create("ts9cur", "id INTEGER NOT NULL PRIMARY KEY, updated_at TIMESTAMP(9), label VARCHAR(20)")
    for row_id, ts in TS9_VALUES:
        db.insert("ts9cur", {"id": row_id, "updated_at": Raw(f"TIMESTAMP '{ts}'"), "label": f"ns row {row_id}"})


def build_uuidpk(db):
    """UUID primary key, no cursor: full reload; keys are bound with BUILTIN.UUID_FROM_TEXT(?) when resuming."""
    db.create("uuidpk", "id BUILTIN.UUID NOT NULL PRIMARY KEY, name VARCHAR(30)")
    for i in range(1, 6):
        db.insert("uuidpk", {"id": uuid_text(f"{i:08x}-0000-4000-8000-{i * 1111:012x}"), "name": f"uuid row {i}"})


def build_uq(db):
    """Empty table with a primary key and a UNIQUE constraint on another column: the unique constraint must not be
    taken for the key, and a table with no rows must sync without error."""
    db.create("uq", "id INTEGER NOT NULL PRIMARY KEY, code VARCHAR(20) NOT NULL, updated_at TIMESTAMP(6), "
                    "CONSTRAINT uq_code UNIQUE (code)")


def lob_values():
    """Deterministic LOB values of lobtest. Returns {id: (clob, nclob, blob)}."""
    rng = random.Random(20261202)
    ascii_clob = ("lorem ipsum dolor sit amet " * 40000)[:CLOB_ASCII_CHARS]
    latin1_clob = ("café crème über " * 100000)[:CLOB_LATIN1_CHARS]
    nclob = ("payload é€\U0001F600 " * 100000)[:NCLOB_CHARS]
    blob = rng.randbytes(BLOB_BYTES)
    return {1: ("small clob", "small nclob é", b"\x00\x01\x02"),
            2: (ascii_clob, nclob, blob),
            3: (latin1_clob, None, bytes(range(256)) * 4000),
            4: (None, None, None),
            5: ("", "", b"")}


def build_lobtest(db):
    """CLOB / NCLOB up to 1,000,000 characters and BLOB up to 1,500,000 bytes per row (a connector row of about 4 MB)."""
    db.create("lobtest", "id INTEGER NOT NULL PRIMARY KEY, c_clob CLOB(2M), c_nclob NCLOB(2M), c_blob BLOB(2M), "
                         "updated_at TIMESTAMP(6)")
    for row_id, (clob, nclob, blob) in lob_values().items():
        db.insert("lobtest", {"id": row_id, "c_clob": clob, "c_nclob": nclob, "c_blob": blob,
                              "updated_at": Raw(f"TIMESTAMP '2024-08-0{row_id} 00:00:00'")})


def build_ties(db):
    """25 rows, 3 distinct cursor values, string key: keyset paging on (cursor, key) with many ties per cursor value."""
    db.create("ties", "id VARCHAR(10) NOT NULL PRIMARY KEY, grp INTEGER, updated_at TIMESTAMP(6)")
    for i in range(1, 26):
        group = i % 3
        db.insert("ties", {"id": f"k{i:02d}", "grp": group, "updated_at": Raw(f"TIMESTAMP '2024-07-0{1 + group} 00:00:00'")})


BUILDERS = [("typesdemo", build_typesdemo), ("strpk", build_strpk), ("compositepk", build_compositepk), ("nopk", build_nopk),
            ("t9", build_t9), ("ts9cur", build_ts9cur), ("uuidpk", build_uuidpk), ("uq", build_uq),
            ("lobtest", build_lobtest), ("ties", build_ties)]
assert [name for name, _ in BUILDERS] == TABLES


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", required=True, help="JSON with host, port, database, username, password")
    args = parser.parse_args()
    config = json.load(open(args.config))
    db = Db(connect(config))
    for name, builder in BUILDERS:
        builder(db)
        count = db.x(f"SELECT COUNT(*) FROM {SCHEMA}.{name}")[0][0]
        print(f"{SCHEMA}.{name}: {count} rows", flush=True)
    print("done at", datetime.now().isoformat(timespec="seconds"))


if __name__ == "__main__":
    sys.exit(main())
