# verify: source vs Snowflake

Checks that what a database connector read from its source is what reached Snowflake. For every
table the connector syncs it compares row counts and then every row, matched on the primary key,
value by value.

```
python -m verify run   --config <config.json> [--connector h2 ...] [--out <report dir>]
python -m verify dump  --config <config.json> --connector h2 --out <dump dir>
python -m verify run   --config <config.json> --dump-dir <dump dir> --out <report dir>
python -m verify check-snowflake --config <config.json>
```

`run` exits 1 if any table FAILS, so it can gate a pipeline.

## How it works

1. **Source side.** The harness imports the connector (`<name>/connector.py`) and uses its own
   `_connect`, `_discover`, `_table_ref` and `_query`. So it checks exactly the tables, primary keys
   and columns the connector syncs, and needs no second set of drivers. An independent catalog query
   (`inventory_sql`) finds tables the connector leaves out (reported as WARN; only H2 has one so far).
2. **Snowflake side.** One connection per run. Authentication is `externalbrowser` (SSO),
   `key_pair` or `password`, chosen in the config.
3. **Name mapping.** Source names become Snowflake names with Fivetran's snake-case rules
   (`verify/naming.py`). A name that only matches ignoring case and underscores is matched, and
   noted in the report, so a wrong rule is visible.
4. **Comparison.** Each value is converted to a canonical text by the type of the Snowflake column
   (`verify/canon.py`): `5.00` equals `5`, `2024-06-01 12:00:00+02` equals the UTC timestamp,
   `NULL` is not an empty string. Rows flagged `_FIVETRAN_DELETED` are counted but not compared.

Not reported as failures, because they are not connector defects: an empty table (Fivetran creates
no data columns for it), a column that is NULL in every source row (Fivetran creates no column),
and names that collide once Fivetran has converted them (`coll_ide` and `coll-ide` both become
`COLL_IDE`; one destination table or column can hold only one of them, so they are WARN and not
compared). A JSON `null` literal and SQL NULL are treated as equal, because Fivetran stores both as
NULL.

**Tables without a primary key.** When the connector syncs a table with no declared key
(insert-only), Fivetran adds `_fivetran_id`, a hash of all the values. The harness then compares the
table as a set of whole rows (`compare_keyless`) instead of by key, and reports `rows (no primary
key)` as the mode. Exact duplicate source rows are expected to become one Snowflake row. FAIL: a
distinct source row is missing in Snowflake, or a row is in Snowflake twice. WARN: Snowflake holds
rows that are not in the source, which is what an insert-only table does after a source row is
updated or deleted (the old version stays); the count is reported. Count differences are not a
failure for these tables. Without a keyless table in the deployed connector, nothing changes.
(A table the connector syncs without a key has no `primary_key` entry in its `schema()` output;
`sources.primary_key_of` treats that as an empty key.)

Results per table: **PASS**, **FAIL** (missing table or column, count differs, missing, extra,
changed or duplicate rows), **WARN** (compared by count only because the table is larger than
`max_rows`; table in the source that is not synced; Snowflake table with no source), **SKIP**
(listed in `ignore`). A report is written as `report.md` and `report.json`.

## Reading a source on the VM, comparing on a laptop

Some sources can only be read where their driver is: Mimer needs its native client library, and H2
and CUBRID need a JDBC jar. Read them where the drivers are, copy the file, and compare anywhere:

```
# on the test VM
python -m verify dump --config verify.json --connector mimer --out dumps/
# on a machine that can log in to Snowflake
python -m verify run  --config verify.json --connector mimer --dump-dir dumps/ --out reports/
```

## Config

Copy `config.example.json` to a file **outside the repo** (this repo is public). It holds the
Snowflake account and login, and for each connector its Snowflake schema prefix
(`connection_schema`, e.g. `auto_h2`) and the path to the connector's own configuration file. Real
passwords stay in those files, in environment variables, or in the SSO session; never here.

`options` (set globally, or per connector under its own `options`): `max_rows` (largest table
compared row by row, default 1,000,000), `sample` (how many example differences to show), `ignore`
(`SCHEMA.TABLE` or `SCHEMA.TABLE.COLUMN`, case-insensitive, for differences you have decided to
accept), and `single_precision` (columns of 4-byte REAL type, named `SCHEMA.TABLE.COLUMN`, that are
compared at 7 digits). The harness finds single-precision columns itself when the source catalog
says `real`, but IRIS reports REAL as `double`, so its REAL columns must be listed here.

**Type check.** Values are compared after both sides are converted by the kind of the Snowflake
column, so a text column that Snowflake typed BOOLEAN or NUMBER would still compare equal. The
type check (`typecheck.py`) closes that gap: it classifies each source column's catalog type by
name (text, integer, decimal, float, boolean, date, timestamp, binary, ...) and fails the table when
Snowflake gave the column another kind. A column delivered as text that is not text in the source
(a wide DECIMAL, a TIME) is a WARN, not a FAIL, because no information is lost. Types it does not
recognise are listed as "not checked". A known, explained difference is accepted with the option
`accept_types`: `{"SCHEMA.TABLE.COLUMN": ["binary"]}`, case-insensitive, naming the Snowflake
kinds that are fine for that column (kinds: int, decimal, float, bool, date, ts_ntz, ts_tz, time,
binary, variant, text).

## Install and test

```
pip install -r verify/requirements.txt
python -m pytest verify/tests
```

The tests need no database or Snowflake account.

## Limits of this version

- Tables above `max_rows` are checked by count only.
- Type checks (the Snowflake type each source type produced) and the change-and-resync test
  (insert, update, delete in the source, sync, compare) are not built yet.
- Deleted source rows never reach Snowflake (the connectors do not propagate deletes), so a row
  deleted after the last full load shows up as an extra row in Snowflake. This is expected.
- Only H2 has an independent table inventory.
- Floats are compared to 15 significant digits.

## Insert / update / delete test (`mutation`)

`python -m verify mutation <action> --config <config>` tests change capture with two small tables
that it creates next to the FTTest tables in each source: `FTMUT_INC` (incremental, on
`updated_at`) and `FTMUT_FULL` (no cursor column, so full reload). Run one Fivetran sync after
every action that changes the source.

| Action | What it does |
|---|---|
| `setup` | creates the tables and adds the baseline rows that are missing |
| `check-baseline` | Snowflake holds the baseline |
| `mutate` | inserts (one at exactly the stored cursor), updates (with and without a new `updated_at`, and of the NULL-cursor row) and deletes |
| `check-mutated` | each expectation is PASS, FAIL or KNOWN |
| `reset` | puts the baseline back (changed rows get a newer `updated_at`, because an incremental sync never goes back to an older cursor) |
| `check-reset` | Snowflake is back to the baseline |

`setup`, `mutate` and `reset` print their SQL and change nothing unless `--apply` is given. KNOWN
is a documented limitation of an incremental sync: an update that does not change `updated_at` is
missed, and a row deleted from an incremental table stays in the destination. `mutate` saves a
tag in `mutation-state.json` (`--state`) that is part of every new value, so a leftover from an
earlier run cannot satisfy a later check.
