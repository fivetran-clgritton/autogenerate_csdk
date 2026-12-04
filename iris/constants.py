# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Constants shared by more than one module of the InterSystems IRIS connector."""

# IRIS: INFORMATION_SCHEMA.COLUMNS.DATA_TYPE values (compared lower-cased)
TIMESTAMP_TYPES = {"timestamp", "datetime"}
DATE_TYPES = {"date"}
TIME_TYPES = {"time"}
DECIMAL_TYPES = {"numeric", "decimal"}

# IRIS: every SQL table has a unique row id, %ID. A table without a primary key is read in %ID
# order with keyset paging, but %ID is never delivered or declared as a key.
ROW_ID_COLUMN = {"name": "%ID", "type": "bigint", "nullable": False, "is_row_id": True}
