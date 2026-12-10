"""
Retry-failed-only support: select the failed objects of a previous run.

``--retry-failed-only <run_id>`` reads the failed rows of that run from the audit
table and limits processing to those objects. Permanent failures (see
constants.PERMANENT_ERROR_CODES) are recorded as ``skipped_permanent`` instead of
being retried, unless ``--include-permanent`` is set.

Scope keys (the "family" of a key):
- ``object``: one table, view, volume, function, or per-object UC step.
- ``catalog`` / ``schema``: a UC catalog-level or schema-level step (incl. tags
  and grants), retried as a unit.
- ``schema_all`` / ``catalog_all``: a container failure that is not a UC step
  (setup, listing, an exception escaping processing, a per-catalog failure).
  Everything under that container is in scope on retry.
- a metastore object type (``storage_credential``, ...): replicated by name.
"""

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Set, Tuple

from .config.models import RunResult
from .constants import SKIPPED_PERMANENT_STATUS
from .error_classification import classify_error_code, is_permanent_error_code

# Operation types written by each provider (audit operation_type values).
REPLICATION_OPERATION_TYPES = frozenset({"replication", "uc_replication"})

# object_type families. UC catalog/schema steps are keyed at the container level.
_CATALOG_FAMILY = frozenset({"catalog", "catalog_tag", "catalog_grant"})
_SCHEMA_FAMILY = frozenset({"schema", "schema_tag", "schema_grant"})
# Metastore-level object types, replicated by name once per run.
METASTORE_TYPES = frozenset({"storage_credential", "external_location", "tag_policy"})
# Object-level types. Any other type without an object name is a container failure.
OBJECT_TYPES = frozenset(
    {
        "table",
        "view",
        "materialized_view",
        "streaming_table",
        "volume",
        "function",
        "table_comment",
        "table_tag",
        "table_grant",
        "column_comment",
        "column_tag",
        "volume_tag",
        "volume_grant",
        "function_grant",
    }
)
# Codes that name a missing object. Only these are rescued by a retried parent.
_NOT_FOUND_CODES = frozenset(
    {"TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND"}
)

# Run ids are plain identifiers; dots and colons are allowed (e.g. nightly.2026-12-10).
RUN_ID_PATTERN = re.compile(r"[A-Za-z0-9_.:-]+")

# Scope key: (family, catalog, schema, name), all lower case.
Key = Tuple[str, str, str, str]
_CONTAINER_FAMILIES = frozenset({"catalog", "schema", "schema_all", "catalog_all"})


def load_failed_audit_rows(
    spark, audit_table: str, run_id: str
) -> List[Dict[str, Any]]:
    """Return the failed audit rows of ``run_id`` as dicts (all columns)."""
    if not run_id or not RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError(f"Invalid run_id for --retry-failed-only: {run_id!r}")
    rows = spark.sql(
        f"SELECT * FROM {audit_table} WHERE run_id = '{run_id}' AND status = 'failed'"
    ).collect()
    return [row.asDict() for row in rows]


def _key_for(row: Dict[str, Any]) -> Key:
    operation = row.get("operation_type") or ""
    object_type = (row.get("object_type") or "").lower()
    catalog = (row.get("catalog_name") or "").lower()
    schema = (row.get("schema_name") or "").lower()
    name = (row.get("object_name") or "").lower()
    if object_type in METASTORE_TYPES:
        return (object_type, "", "", name)
    if operation == "uc_replication" and object_type in _CATALOG_FAMILY:
        return ("catalog", catalog, "", "")
    if operation == "uc_replication" and object_type in _SCHEMA_FAMILY:
        return ("schema", catalog, schema, "")
    if object_type in OBJECT_TYPES and name:
        return ("object", catalog, schema, name)
    if schema:
        return ("schema_all", catalog, schema, "")
    # Catalog-level (or run-wide when catalog is empty) container failure.
    return ("catalog_all", catalog, "", "")


def _code_for(row: Dict[str, Any]) -> str:
    # Audit rows written before the error_code column existed have no code.
    return row.get("error_code") or classify_error_code(row.get("error_message"))


@dataclass
class RetryPlan:
    """Objects selected for a retry run, plus the permanent failures skipped."""

    source_run_id: str
    include_permanent: bool
    active: Set[Key] = field(default_factory=set)
    skipped_results: List[RunResult] = field(default_factory=list)

    def _any(self, *keys: Key) -> bool:
        return any(key in self.active for key in keys)

    def includes_catalog(self, catalog: str) -> bool:
        c = catalog.lower()
        return self._any(
            ("catalog", c, "", ""),
            ("catalog_all", c, "", ""),
            ("catalog_all", "", "", ""),
        )

    def includes_schema(self, catalog: str, schema: str) -> bool:
        c, s = catalog.lower(), schema.lower()
        return self._any(
            ("schema", c, s, ""),
            ("schema_all", c, s, ""),
            ("catalog_all", c, "", ""),
            ("catalog_all", "", "", ""),
        )

    def includes_object(self, catalog: str, schema: str, name: str) -> bool:
        c, s, n = catalog.lower(), schema.lower(), name.lower()
        return self._any(
            ("object", c, s, n),
            ("schema_all", c, s, ""),
            ("catalog_all", c, "", ""),
            ("catalog_all", "", "", ""),
        )

    def schema_has_scope(self, catalog: str, schema: str) -> bool:
        """True when a schema needs listing on retry (its objects or its UC steps)."""
        c, s = catalog.lower(), schema.lower()
        return self.includes_schema(c, s) or any(
            key[0] == "object" and key[1] == c and key[2] == s for key in self.active
        )

    def run_wide(self) -> bool:
        """True when an operation abort (not tied to a catalog) is being retried."""
        return ("catalog_all", "", "", "") in self.active

    def has_metastore_type(self, object_type: str) -> bool:
        return self.run_wide() or any(key[0] == object_type for key in self.active)

    def includes_metastore(self, object_type: str, name: str) -> bool:
        # An empty name (type-level failure, or a run-wide abort) covers every name.
        return (
            self.run_wide()
            or (object_type, "", "", "") in self.active
            or (object_type, "", "", name.lower()) in self.active
        )


def _catalog_active(active: Set[Key], catalog: str) -> bool:
    """True when a catalog (or the whole run) is being retried."""
    return (
        ("catalog", catalog, "", "") in active
        or ("catalog_all", catalog, "", "") in active
        or ("catalog_all", "", "", "") in active
    )


def _parent_active(active: Set[Key], catalog: str, schema: str) -> bool:
    """True when the object's parent schema or catalog is being retried."""
    return (
        ("schema", catalog, schema, "") in active
        or ("schema_all", catalog, schema, "") in active
        or _catalog_active(active, catalog)
    )


def build_retry_plan(
    rows: Iterable[Dict[str, Any]],
    *,
    source_run_id: str,
    operation_types: Iterable[str],
    include_permanent: bool,
) -> RetryPlan:
    """Build the retry plan from failed audit rows of one run.

    An object is skipped as permanent only when every failure recorded for it
    is permanent. Two exceptions keep it retryable:
    - a not-found error on a schema or object whose parent catalog or schema is
      being retried (the retry recreates the parent first);
    - a target-side not-found (classified UNKNOWN, see error_classification).
    Containers are decided top-down (catalogs, schemas, objects) so each rescue
    sees its parent's final state.
    """
    ops = set(operation_types)
    codes_by_key: Dict[Key, Set[str]] = {}
    rows_by_key: Dict[Key, List[Dict[str, Any]]] = {}
    for row in rows:
        if (row.get("operation_type") or "") not in ops:
            continue
        key = _key_for(row)
        codes_by_key.setdefault(key, set()).add(_code_for(row))
        rows_by_key.setdefault(key, []).append(row)

    def permanent(key: Key) -> bool:
        return all(is_permanent_error_code(c) for c in codes_by_key[key])

    active: Set[Key] = set()
    for key in codes_by_key:
        if key[0] in ("catalog", "catalog_all") and (
            not permanent(key) or include_permanent
        ):
            active.add(key)
    for key in codes_by_key:
        if key[0] not in ("schema", "schema_all"):
            continue
        codes = codes_by_key[key]
        if permanent(key) and not include_permanent:
            rescued = codes <= _NOT_FOUND_CODES and _catalog_active(active, key[1])
            if not rescued:
                continue
        active.add(key)
    for key in codes_by_key:
        if key[0] in _CONTAINER_FAMILIES or key[0] in METASTORE_TYPES:
            continue
        codes = codes_by_key[key]
        if permanent(key) and not include_permanent:
            rescued = codes <= _NOT_FOUND_CODES and _parent_active(
                active, key[1], key[2]
            )
            if not rescued:
                continue
        active.add(key)
    for key in codes_by_key:
        if key[0] in METASTORE_TYPES and (not permanent(key) or include_permanent):
            active.add(key)

    plan = RetryPlan(
        source_run_id=source_run_id,
        include_permanent=include_permanent,
        active=active,
    )
    now = datetime.now(timezone.utc).isoformat()
    for key, codes in codes_by_key.items():
        if key in active or include_permanent:
            continue
        code = sorted(codes)[0]
        seen: Set[tuple] = set()
        for row in rows_by_key[key]:
            ident = (
                row.get("operation_type"),
                row.get("catalog_name"),
                row.get("schema_name"),
                row.get("object_name"),
                row.get("object_type"),
            )
            if ident in seen:
                continue
            seen.add(ident)
            plan.skipped_results.append(
                RunResult(
                    operation_type=row.get("operation_type") or "replication",
                    catalog_name=row.get("catalog_name") or None,
                    schema_name=row.get("schema_name") or None,
                    object_name=row.get("object_name") or None,
                    object_type=row.get("object_type") or None,
                    status=SKIPPED_PERMANENT_STATUS,
                    start_time=now,
                    end_time=now,
                    duration_seconds=0.0,
                    error_message=(
                        f"Skipped on retry: permanent error {code} in run "
                        f"{source_run_id}. Use --include-permanent to retry."
                    ),
                    error_code=code,
                    details={"source_run_id": source_run_id},
                )
            )
    return plan
