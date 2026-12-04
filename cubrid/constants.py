# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (autogenerate_csdk) | Version: 2026.9.18.1
"""Constants shared by more than one module of the CUBRID connector."""

# CUBRID: system catalog tables are flagged is_system_class = 'YES' and are excluded by the catalog
# query, so no schema (owner) is excluded by name. A schema named in the `schemas` setting is
# synced.

# CUBRID: db_attribute.data_type values (compared lower-cased)
TIMESTAMP_TYPES = {"timestamp", "datetime"}
TIMESTAMP_TZ_TYPES = {"timestamptz", "timestampltz"}
DATETIME_TZ_TYPES = {"datetimetz", "datetimeltz"}
ZONED_TYPES = TIMESTAMP_TZ_TYPES | DATETIME_TZ_TYPES
DATE_TYPES = {"date"}
INTEGER_TYPES = {"short", "smallint", "integer", "int", "bigint"}
DECIMAL_TYPES = {"numeric", "decimal"}
FLOAT_TYPES = {"float", "real"}
DOUBLE_TYPES = {"double", "monetary"}
__BIT_TYPES = {"bit", "varbit"}
__BLOB_TYPES = {"blob"}
BINARY_TYPES = __BIT_TYPES | __BLOB_TYPES
COLLECTION_TYPES = {"set", "multiset", "sequence"}
STRING_TYPES = {"char", "varchar", "string", "nchar", "nchar varying"}
# CUBRID: TO_CHAR with an offset is the only lossless way to read zoned values over JDBC.
# getTimestamp drops the zone (12:00 +05:30 came back as 12:00 UTC) and getString appends zone
# names.
TIMESTAMP_TZ_FORMAT = "YYYY-MM-DD HH24:MI:SS TZH:TZM"
DATETIME_TZ_FORMAT = "YYYY-MM-DD HH24:MI:SS.FF TZH:TZM"
