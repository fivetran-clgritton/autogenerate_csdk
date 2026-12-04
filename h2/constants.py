# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Constants shared by more than one module of the H2 Database connector."""

# JDBC counts result-set columns and statement parameters from 1
JDBC_FIRST_INDEX = 1
# H2: INFORMATION_SCHEMA.COLUMNS.DATA_TYPE values in 2.x (compared lower-cased)
TIMESTAMP_TYPES = {"timestamp"}
TIMESTAMP_TZ_TYPES = {"timestamp with time zone"}
DATE_TYPES = {"date"}
INTEGER_TYPES = {"tinyint", "smallint", "integer", "bigint"}
DECIMAL_TYPES = {"numeric", "decimal"}
BINARY_TYPES = {"binary", "binary varying", "binary large object", "java_object"}
