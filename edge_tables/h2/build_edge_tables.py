"""Build the H2 edge-case tables in schema FTTEST (idempotent: drops and recreates its own tables).

Usage (on the test VM, with the venv that has JPype1):

    PATH=/opt/sdk-test-dbs/venv/bin:$PATH python build_edge_tables.py --config scn.config.json

The config is the connector's configuration.json shape: host, port, database, username, password, jar_path.
Only schema FTTEST is written, and only these tables: TYPESDEMO, COMPOSITEPK, NOPK, "MixedCase", NUMTEST,
TIES, CUSTIDX. FTTEST.CUSTOMERS / FTTEST.ORDERS (the scenario fixture) are never touched, and PUBLIC is only
read (CUSTIDX copies PUBLIC.CUSTOMERS ids <= 100,000).
"""
import argparse
import json

import jpype

SCHEMA = "FTTEST"
SEEDED = "PUBLIC"
CUSTIDX_ROWS = 100_000
# Never dropped or modified by this script
PROTECTED = {"CUSTOMERS", "ORDERS"}


class Db:
    def __init__(self, config_path):
        cfg = json.load(open(config_path))
        if not jpype.isJVMStarted():
            jpype.startJVM("-Xmx512m", classpath=[cfg["jar_path"]], convertStrings=True)
        url = f"jdbc:h2:tcp://{cfg['host']}:{cfg.get('port') or 9092}/{cfg['database']};IFEXISTS=TRUE"
        self.conn = jpype.JClass("java.sql.DriverManager").getConnection(
            url, cfg.get("username") or "sa", cfg.get("password") or "")
        self.conn.setAutoCommit(True)

    def x(self, sql):
        statement = self.conn.createStatement()
        try:
            statement.execute(sql)
        finally:
            statement.close()

    def rows(self, sql):
        statement = self.conn.createStatement()
        try:
            result = statement.executeQuery(sql)
            n = result.getMetaData().getColumnCount()
            out = []
            while result.next():
                out.append(tuple(result.getString(i) for i in range(1, n + 1)))
            return out
        finally:
            statement.close()


def drop(db, name):
    """name is the SQL form (quoted if needed). Only touches FTTEST and never the scenario fixture."""
    assert name.strip('"').upper() not in PROTECTED, name
    db.x(f"DROP TABLE IF EXISTS {SCHEMA}.{name}")


def insert(db, table, rows):
    """rows: list of {column: SQL literal}; a column missing from a row is NULL."""
    for row in rows:
        columns = ", ".join(row)
        values = ", ".join(row.values())
        db.x(f"INSERT INTO {SCHEMA}.{table} ({columns}) VALUES ({values})")


def s(text):
    """SQL string literal."""
    return "'" + text.replace("'", "''") + "'"


# ---------------------------------------------------------------------------------------------
# TYPESDEMO: every H2 column type with edge values, nullable cursor UPDATED_AT with NULLs
# ---------------------------------------------------------------------------------------------

def typesdemo(db):
    drop(db, "TYPESDEMO")
    db.x(f"""CREATE TABLE {SCHEMA}.TYPESDEMO (
        ID INTEGER NOT NULL PRIMARY KEY,
        C_TINYINT TINYINT, C_SMALLINT SMALLINT, C_INTEGER INTEGER, C_BIGINT BIGINT, C_BIGINT_MIN BIGINT,
        C_NUMERIC NUMERIC(20,10), C_NUMERIC_WIDE NUMERIC(40,2), C_DECFLOAT DECFLOAT,
        C_REAL REAL, C_DOUBLE DOUBLE PRECISION, C_BOOLEAN BOOLEAN,
        C_CHAR CHAR(10), C_VARCHAR VARCHAR(100), C_VARCHAR_IC VARCHAR_IGNORECASE(50), C_CLOB CLOB,
        C_BINARY BINARY(4), C_VARBINARY VARBINARY(20), C_BLOB BLOB, C_JAVA_OBJECT JAVA_OBJECT,
        C_DATE DATE, C_TIME TIME(6), C_TIME_TZ TIME(3) WITH TIME ZONE,
        C_TIMESTAMP TIMESTAMP(9), C_TIMESTAMP_TZ TIMESTAMP(6) WITH TIME ZONE,
        C_INTERVAL INTERVAL DAY TO SECOND, C_UUID UUID, C_ENUM ENUM('red', 'green', 'blue'),
        C_ARRAY INTEGER ARRAY, C_ROW ROW(A INTEGER, B VARCHAR(10)), C_GEOMETRY GEOMETRY, C_JSON JSON,
        UPDATED_AT TIMESTAMP)""")
    rows = [
        # 1: ordinary values
        dict(ID="1", C_TINYINT="1", C_SMALLINT="2", C_INTEGER="3", C_BIGINT="4", C_NUMERIC="12.5",
             C_NUMERIC_WIDE="1234.56", C_DECFLOAT="3.14159", C_REAL="1.5", C_DOUBLE="3.141592653589793",
             C_BOOLEAN="TRUE", C_CHAR=s("ab"), C_VARCHAR=s("plain text"), C_VARCHAR_IC=s("Mixed Case"),
             C_CLOB=s("a clob value"), C_BINARY="X'01020304'", C_VARBINARY="X'00ff10'", C_BLOB="X'cafebabe'",
             C_JAVA_OBJECT="X'0102ff'", C_DATE="DATE '2024-05-17'", C_TIME="TIME '23:59:59.123456'",
             C_TIME_TZ="TIME WITH TIME ZONE '12:30:00.123+02'", C_TIMESTAMP="TIMESTAMP '2024-05-17 08:09:10.5'",
             C_TIMESTAMP_TZ="TIMESTAMP WITH TIME ZONE '2024-05-17 08:09:10.5+00'",
             C_INTERVAL="INTERVAL '1 02:03:04' DAY TO SECOND", C_UUID="UUID 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
             C_ENUM=s("green"), C_ARRAY="ARRAY[1, 2, 3]", C_ROW="ROW(1, 'x')",
             C_GEOMETRY="'POINT (1 2)'", C_JSON="JSON '{\"a\": 1, \"b\": [1, 2, {\"c\": null}]}'",
             UPDATED_AT="TIMESTAMP '2024-01-01 00:00:00'"),
        # 2: maximum integers, 40-digit numeric, DECFLOAT 1.5E+300, DST-gap timestamp, +02:00 zone
        dict(ID="2", C_TINYINT="127", C_SMALLINT="32767", C_INTEGER="2147483647", C_BIGINT="9223372036854775807",
             C_NUMERIC="9999999999.9999999999", C_NUMERIC_WIDE="99999999999999999999999999999999999999.99",  # 40 digits
             C_DECFLOAT="1.5E+300", C_REAL="3.4028235E38", C_DOUBLE="1.7976931348623157E308",
             C_BOOLEAN="FALSE", C_CHAR=s("0123456789"), C_VARCHAR=s("x" * 100), C_VARCHAR_IC=s("UPPER lower"),
             C_BINARY="X'ffffffff'", C_VARBINARY="X'" + "ab" * 20 + "'",
             C_DATE="DATE '2024-03-10'", C_TIME="TIME '00:00:00'", C_TIME_TZ="TIME WITH TIME ZONE '23:59:59.999-05'",
             C_TIMESTAMP="TIMESTAMP '2024-03-10 02:30:00.123456'",
             C_TIMESTAMP_TZ="TIMESTAMP WITH TIME ZONE '2024-06-01 12:00:00+02'",
             C_INTERVAL="INTERVAL '-3 04:05:06.789' DAY TO SECOND", C_ENUM=s("blue"),
             C_ARRAY="ARRAY[2147483647, -2147483648, NULL]", C_ROW="ROW(NULL, 'only b')",
             C_JSON="JSON '[1, \"two\", null, true, 1.5]'", UPDATED_AT="TIMESTAMP '2024-03-10 02:30:00.123456'"),
        # 3: minimum integers (C_BIGINT_MIN alone holds -2^63: the SDK's inference turns a column with that value into FLOAT),
        #    small decimals, year 0001
        dict(ID="3", C_TINYINT="-128", C_SMALLINT="-32768", C_INTEGER="-2147483648", C_BIGINT="-9223372036854775807", C_BIGINT_MIN="-9223372036854775808",
             C_NUMERIC="-0.0001", C_NUMERIC_WIDE="-99999999999999999999999999999999999999.99",
             C_DECFLOAT="-1.5E-300", C_REAL="-1.4E-45", C_DOUBLE="4.9E-324", C_CHAR=s(""),
             C_VARCHAR=s(""), C_VARCHAR_IC=s(""), C_CLOB=s(""), C_BINARY="X'00000000'", C_VARBINARY="X''",
             C_DATE="DATE '0001-01-01'", C_TIMESTAMP="TIMESTAMP '0001-01-01 00:00:00'",
             C_TIMESTAMP_TZ="TIMESTAMP WITH TIME ZONE '0001-01-01 00:00:00+00'",
             C_INTERVAL="INTERVAL '0 00:00:00' DAY TO SECOND", C_ARRAY="ARRAY[]", C_JSON="JSON '{}'",
             UPDATED_AT="TIMESTAMP '2024-01-02 00:00:00'"),
        # 4: 0.0000001, 9999-12-31, nanosecond fraction (truncated to microseconds by the connector)
        dict(ID="4", C_NUMERIC="0.0000001", C_NUMERIC_WIDE="0.01", C_DECFLOAT="0.0000001",
             C_DOUBLE="0.1", C_DATE="DATE '9999-12-31'", C_TIMESTAMP="TIMESTAMP '9999-12-31 23:59:59.999999999'",
             C_TIMESTAMP_TZ="TIMESTAMP WITH TIME ZONE '9999-12-31 23:59:59.999999+00'",
             C_JSON="JSON 'null'", UPDATED_AT="TIMESTAMP '2024-01-03 00:00:00'"),
        # 5-7: Infinity, NaN, -Infinity
        dict(ID="5", C_REAL="CAST('Infinity' AS REAL)", C_DOUBLE="CAST('Infinity' AS DOUBLE PRECISION)",
             UPDATED_AT="TIMESTAMP '2024-01-04 00:00:00'"),
        dict(ID="6", C_REAL="CAST('NaN' AS REAL)", C_DOUBLE="CAST('NaN' AS DOUBLE PRECISION)"),  # NULL cursor
        dict(ID="7", C_REAL="CAST('-Infinity' AS REAL)", C_DOUBLE="CAST('-Infinity' AS DOUBLE PRECISION)",
             UPDATED_AT="TIMESTAMP '2024-01-05 00:00:00'"),
        # 8: multibyte UTF-8 (2, 3 and 4 byte sequences, combining mark), newline, quote, backslash
        dict(ID="8", C_CHAR=s("é€"), C_VARCHAR=s("日本語 ünï ñ 😀 é \"q\" 'a' \\ \n tab\t"),
             C_VARCHAR_IC=s("ÄÖÜ äöü"), C_CLOB=s("€" * 1000 + "😀" * 100),
             UPDATED_AT="TIMESTAMP '2024-01-06 00:00:00'"),
        # 9: every column NULL except the key and a NULL cursor
        dict(ID="9"),
        # 10: second NULL-cursor row with values
        dict(ID="10", C_INTEGER="10", C_VARCHAR=s("null cursor row"), C_BOOLEAN="TRUE"),
    ]
    insert(db, "TYPESDEMO", rows)


# ---------------------------------------------------------------------------------------------
# COMPOSITEPK: 3-column string/int key, mixed-case and non-ASCII values
# ---------------------------------------------------------------------------------------------

def compositepk(db):
    drop(db, "COMPOSITEPK")
    db.x(f"""CREATE TABLE {SCHEMA}.COMPOSITEPK (
        REGION VARCHAR(10) NOT NULL, CODE VARCHAR(20) NOT NULL, SEQ INTEGER NOT NULL,
        VAL VARCHAR(50), UPDATED_AT TIMESTAMP, PRIMARY KEY (REGION, CODE, SEQ))""")
    keys = [("EU", "a", 1), ("EU", "a", 2), ("EU", "A", 1), ("EU", "b", 3), ("eu", "a", 1), ("Eu", "a", 1),
            ("US", "é", 1), ("US", "e", 1), ("US", "日本", 7), ("US", "日本", 8), ("APAC", "z", 10), ("APAC", "Z", 9)]
    rows = []
    for number, (region, code, seq) in enumerate(keys, 1):
        rows.append(dict(REGION=s(region), CODE=s(code), SEQ=str(seq), VAL=s(f"row {number}: {region}/{code}/{seq}"),
                         UPDATED_AT=f"TIMESTAMP '2024-02-01 00:00:{number:02d}'"))
    insert(db, "COMPOSITEPK", rows)


# ---------------------------------------------------------------------------------------------
# NOPK: no primary key, synced insert-only with one warning (the exact duplicate merges)
# ---------------------------------------------------------------------------------------------

def nopk(db):
    drop(db, "NOPK")
    db.x(f"CREATE TABLE {SCHEMA}.NOPK (ID INTEGER, NAME VARCHAR(20), UPDATED_AT TIMESTAMP)")
    insert(db, "NOPK", [dict(ID="1", NAME=s("a"), UPDATED_AT="TIMESTAMP '2024-01-01 00:00:00'"),
                        dict(ID="1", NAME=s("a"), UPDATED_AT="TIMESTAMP '2024-01-01 00:00:00'"),  # exact duplicate
                        dict(ID="2", NAME=s("b"))])


# ---------------------------------------------------------------------------------------------
# "MixedCase": quoted mixed-case table and column names, case-sensitive string PK (k1 / K1)
# ---------------------------------------------------------------------------------------------

def mixedcase(db):
    drop(db, '"MixedCase"')
    db.x(f"""CREATE TABLE {SCHEMA}."MixedCase" (
        "Key" VARCHAR(20) NOT NULL PRIMARY KEY, "Some Col" TIMESTAMP, "Value" VARCHAR(50), "Updated_At" TIMESTAMP)""")
    rows = [
        {'"Key"': s("k1"), '"Some Col"': "TIMESTAMP '2024-03-01 00:00:00'", '"Value"': s("lower k1"),
         '"Updated_At"': "TIMESTAMP '2024-03-01 00:00:00'"},
        {'"Key"': s("K1"), '"Some Col"': "TIMESTAMP '2024-03-02 00:00:00'", '"Value"': s("upper K1"),
         '"Updated_At"': "TIMESTAMP '2024-03-02 00:00:00'"},
        {'"Key"': s("k2"), '"Some Col"': "TIMESTAMP '2024-03-03 00:00:00'", '"Value"': s("k2"),
         '"Updated_At"': "TIMESTAMP '2024-03-03 00:00:00'"},
        {'"Key"': s("Ünï"), '"Some Col"': "TIMESTAMP '2024-03-04 00:00:00'", '"Value"': s("non-ASCII key"),
         '"Updated_At"': "TIMESTAMP '2024-03-04 00:00:00'"},
    ]
    for row in rows:
        db.x(f'INSERT INTO {SCHEMA}."MixedCase" ({", ".join(row)}) VALUES ({", ".join(row.values())})')


# ---------------------------------------------------------------------------------------------
# NUMTEST: numeric precision / scale variants (declared DECIMAL up to 38, STRING above)
# ---------------------------------------------------------------------------------------------

def numtest(db):
    drop(db, "NUMTEST")
    db.x(f"""CREATE TABLE {SCHEMA}.NUMTEST (
        ID INTEGER NOT NULL PRIMARY KEY, N_10_2 NUMERIC(10,2), N_18_0 NUMERIC(18,0), N_38_10 DECIMAL(38,10),
        N_38_38 NUMERIC(38,38), N_39_0 NUMERIC(39,0), N_50_10 NUMERIC(50,10), N_DEFAULT NUMERIC, D_FLOAT FLOAT,
        UPDATED_AT TIMESTAMP)""")
    insert(db, "NUMTEST", [
        dict(ID="1", N_10_2="12345678.90", N_18_0="123456789012345678", N_38_10="1234567890123456789012345678.1234567890",
             N_38_38="0.12345678901234567890123456789012345678", N_39_0="123456789012345678901234567890123456789",
             N_50_10="1234567890123456789012345678901234567890.1234567890", N_DEFAULT="123456789012345678901234567890.5",
             D_FLOAT="0.1", UPDATED_AT="TIMESTAMP '2024-04-01 00:00:00'"),
        dict(ID="2", N_10_2="-0.01", N_18_0="-1", N_38_10="-0.0000000001", N_38_38="-0.00000000000000000000000000000000000001",
             N_39_0="-1", N_50_10="-0.0000000001", N_DEFAULT="0", D_FLOAT="-1E-10",
             UPDATED_AT="TIMESTAMP '2024-04-02 00:00:00'"),
        dict(ID="3", N_10_2="0.00", N_18_0="0", N_38_10="0.0000000000", N_50_10="0.0000000000",
             N_DEFAULT="100000000000000000000", UPDATED_AT="TIMESTAMP '2024-04-03 00:00:00'"),
        dict(ID="4"),
    ])


# ---------------------------------------------------------------------------------------------
# TIES: 11 rows, cursor values tied in groups of 3
# ---------------------------------------------------------------------------------------------

def ties(db):
    drop(db, "TIES")
    db.x(f"CREATE TABLE {SCHEMA}.TIES (ID INTEGER NOT NULL PRIMARY KEY, VAL VARCHAR(20), UPDATED_AT TIMESTAMP)")
    rows = []
    for i in range(1, 12):
        group = (i - 1) // 3  # ids 1-3, 4-6, 7-9, 10-11 share a cursor value
        rows.append(dict(ID=str(i), VAL=s(f"tie {i}"), UPDATED_AT=f"TIMESTAMP '2024-05-0{group + 1} 00:00:00'"))
    insert(db, "TIES", rows)


# ---------------------------------------------------------------------------------------------
# CUSTIDX: copy of PUBLIC.CUSTOMERS limited to 100,000 rows with an index on UPDATED_AT (plus 2 NULL-cursor rows)
# ---------------------------------------------------------------------------------------------

def custidx(db):
    drop(db, "CUSTIDX")
    db.x(f"CREATE TABLE {SCHEMA}.CUSTIDX AS SELECT * FROM {SEEDED}.CUSTOMERS WHERE ID <= {CUSTIDX_ROWS}")
    db.x(f"ALTER TABLE {SCHEMA}.CUSTIDX ALTER COLUMN ID SET NOT NULL")  # H2: CTAS keeps no NOT NULL
    db.x(f"ALTER TABLE {SCHEMA}.CUSTIDX ADD CONSTRAINT FX_CUSTIDX_PK PRIMARY KEY (ID)")
    # Two NULL-cursor rows (first-ish and last), so the NULL-cursor pass through the index has rows to read.
    # (The seeded PUBLIC.CUSTOMERS currently holds only 10,000 rows, so the copy is the whole table.)
    db.x(f"UPDATE {SCHEMA}.CUSTIDX SET UPDATED_AT = NULL WHERE ID IN (7, (SELECT MAX(ID) FROM {SCHEMA}.CUSTIDX))")
    db.x(f"CREATE INDEX FX_CUSTIDX_UPDATED_AT ON {SCHEMA}.CUSTIDX (UPDATED_AT)")


BUILDERS = [typesdemo, compositepk, nopk, mixedcase, numtest, ties, custidx]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", required=True, help="json with host, port, database, username, password, jar_path")
    args = parser.parse_args()
    db = Db(args.config)
    db.x(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
    for build in BUILDERS:
        build(db)
        print(f"built {build.__name__}", flush=True)
    for (name,) in db.rows(f"SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '{SCHEMA}' ORDER BY 1"):
        count = db.rows(f'SELECT COUNT(*) FROM {SCHEMA}."{name}"')[0][0]
        print(f"  {SCHEMA}.{name}: {count} rows")


if __name__ == "__main__":
    main()
