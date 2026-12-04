# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Constants shared by more than one module of the Exasol connector."""

# Rows per query. Only the server holds the result set (the client streams it in
# __FETCH_SIZE_BYTES chunks), so this bounds the server-side result size and how long its handle
# stays open, not client memory. Each query re-sorts the remaining rows (about 2-4 s on 10M rows),
# so 500k costs roughly 20 queries per 10M rows, small next to upsert time.
ROWS_PER_QUERY = 500_000
# Exasol: base type names, parsed from EXA_ALL_COLUMNS.COLUMN_TYPE (e.g. 'DECIMAL(18,0)',
# 'VARCHAR(100) UTF8', 'TIMESTAMP(3) WITH LOCAL TIME ZONE') and compared lower-cased
TIMESTAMP_TYPES = {"timestamp"}
TIMESTAMP_TZ_TYPES = {"timestamp with local time zone"}
DATE_TYPES = {"date"}
DECIMAL_TYPES = {"decimal"}
