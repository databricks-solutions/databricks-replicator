"""
global constants
"""

from typing import Tuple

DICT_FOR_CREATION_CATALOG = {
    "name": None,
    "comment": None,
    "connection_name": None,
    "options": None,
    "properties": None,
    "provider_name": None,
    "share_name": None,
    "storage_root": None,
}

DICT_FOR_UPDATE_CATALOG = {
    "name": None,
    "comment": None,
    "enable_predictive_optimization": None,
    "isolation_mode": None,
    "options": None,
    "properties": None,
}

DICT_FOR_CREATION_SCHEMA = {
    "catalog_name": None,
    "name": None,
    "comment": None,
    "properties": None,
    "storage_root": None,
}

DICT_FOR_UPDATE_SCHEMA = {
    "full_name": None,
    "comment": None,
    "enable_predictive_optimization": None,
    "properties": None,
}

DICT_FOR_CREATION_STORAGE_CREDENTIAL = {
    "name": None,
    "comment": None,
    "read_only": None,
    "skip_validation": None,
}

DICT_FOR_UPDATE_STORAGE_CREDENTIAL = {
    "name": None,
    "comment": None,
    "force": None,
    "isolation_mode": None,
    "read_only": None,
    "skip_validation": None,
}

DICT_FOR_CREATION_TAG_POLICY = {
    "tag_key": None,
    "description": None,
    "values": None,
}

DICT_FOR_UPDATE_TAG_POLICY = {
    "tag_key": None,
    "description": None,
    "values": None,
}

DICT_FOR_CREATION_EXTERNAL_LOCATION = {
    "name": None,
    "comment": None,
    "credential_name": None,
    "url": None,
    "fallback": None,
    "read_only": None,
    "skip_validation": None,
}

DICT_FOR_UPDATE_EXTERNAL_LOCATION = {
    "name": None,
    "comment": None,
    "credential_name": None,
    "url": None,
    "fallback": None,
    "force": None,
    "isolation_mode": None,
    "read_only": None,
    "skip_validation": None,
}

DICT_FOR_CREATION_VOLUME = {
    "catalog_name": None,
    "schema_name": None,
    "name": None,
    "volume_type": None,
    "storage_location": None,
    "comment": None,
}

DICT_FOR_UPDATE_VOLUME = {
    "full_name": None,
    "comment": None,
}

SKIP_PROCESSED_TABLES = True

# RunResult error codes (stored in the audit table's error_code column). Codes
# are derived from error messages by error_classification.classify_error_code.
# RunResult error code for a table skipped because predictive optimization is
# ENABLED on the existing managed target table (predictive_optimization_check=fail).
PO_ENABLED_ON_TARGET = "PO_ENABLED_ON_TARGET"
TABLE_OR_VIEW_NOT_FOUND = "TABLE_OR_VIEW_NOT_FOUND"
SCHEMA_NOT_FOUND = "SCHEMA_NOT_FOUND"
CATALOG_NOT_FOUND = "CATALOG_NOT_FOUND"
PERMISSION_DENIED = "PERMISSION_DENIED"
UNSUPPORTED_TYPE = "UNSUPPORTED_TYPE"
CONCURRENT_MODIFICATION = "CONCURRENT_MODIFICATION"
THROTTLED = "THROTTLED"
TIMEOUT = "TIMEOUT"
UNKNOWN_ERROR = "UNKNOWN"

# Failures that will not succeed on retry without a change to the source or
# target. Skipped on --retry-failed-only unless --include-permanent is set, and
# never retried in-run by retry_with_logging.
PERMANENT_ERROR_CODES: frozenset = frozenset(
    {
        TABLE_OR_VIEW_NOT_FOUND,
        SCHEMA_NOT_FOUND,
        CATALOG_NOT_FOUND,
        PERMISSION_DENIED,
        UNSUPPORTED_TYPE,
    }
)

# RunResult status for a failed object skipped on retry because its error is
# permanent.
SKIPPED_PERMANENT_STATUS = "skipped_permanent"

# Table properties that are derived by the Delta engine and cannot (or should
# not) be replayed in a CREATE statement. Matching is case-insensitive. Entries
# ending in "*" match any key with that prefix.
UNREPLAYABLE_TBLPROPERTIES: Tuple[str, ...] = (
    # Protocol versions are derived from the enabled table features.
    "delta.minReaderVersion",
    "delta.minWriterVersion",
    # Row tracking: the materialized column names are assigned by the engine.
    "delta.rowTracking.materializedRowIdColumnName",
    "delta.rowTracking.materializedRowCommitVersionColumnName",
    # Column mapping: the max column id is maintained by the engine.
    "delta.columnMapping.maxColumnId",
    # Liquid clustering columns are expressed via CLUSTER BY instead.
    "clusteringColumns",
    # Commit metadata surfaced on some (e.g. shared) tables.
    "delta.lastCommitTimestamp",
    "delta.lastUpdateVersion",
)

# Delta history of a deep clone: the operation name and the operationParameters
# keys (map<string, string>) that record the source table and the source version
# the clone read.
DELTA_CLONE_OPERATION = "CLONE"
DELTA_CLONE_SOURCE_PARAM = "source"
DELTA_CLONE_SOURCE_VERSION_PARAM = "sourceVersion"

# How many recent commits the clone-version lookup reads. DESCRIBE HISTORY cost
# grows with history length; bounding it keeps the lookup near constant. The
# window must cover the commits written after the clone (comments, properties,
# maintenance), otherwise the clone is not found and reconciliation runs live.
DELTA_HISTORY_LOOKBACK_COMMITS = 50

# Commits that change table data. Metadata-only commits (properties, comments,
# tags) are deliberately absent: replication produces those after the clone.
DELTA_DATA_CHANGE_OPERATIONS: Tuple[str, ...] = (
    "WRITE",
    "STREAMING UPDATE",
    "MERGE",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "COPY INTO",
    "RESTORE",
    "REPLACE TABLE AS SELECT",
    "CREATE OR REPLACE TABLE AS SELECT",
)

# Table types whose replicated state cannot be pinned to a clone version: DLT
# outputs are fed by a backing table and external tables are cloned by location.
NON_PINNABLE_TABLE_TYPES: Tuple[str, ...] = (
    "external",
    "streaming_table",
    "materialized_view",
)
