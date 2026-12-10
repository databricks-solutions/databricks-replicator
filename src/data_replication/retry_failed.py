"""
Retry-failed-only support: select the failed objects of a previous run.

``--retry-failed-only <run_id>`` reads the failed rows of that run from the audit
table and limits processing to those objects. Permanent failures (see
constants.PERMANENT_ERROR_CODES) are recorded as ``skipped_permanent`` instead of
being retried, unless ``--include-permanent`` is set.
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

# object_type families. Rows in a family are keyed at the container level
# (catalog or schema), so tags/grants of a container are retried together.
_CATALOG_FAMILY = frozenset({"catalog", "catalog_tag", "catalog_grant"})
_SCHEMA_FAMILY = frozenset({"schema", "schema_tag", "schema_grant"})
# Metastore-level object types, replicated once per run (not per catalog).
METASTORE_TYPES = frozenset({"storage_credential", "external_location", "tag_policy"})

RUN_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]+")

# Scope key: (family, catalog, schema, name). Family is "catalog", "schema",
# "object" (tables, volumes, functions, ...) or a metastore object type.
Key = Tuple[str, str, str, str]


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
    object_type = (row.get("object_type") or "").lower()
    catalog = (row.get("catalog_name") or "").lower()
    schema = (row.get("schema_name") or "").lower()
    name = (row.get("object_name") or "").lower()
    if object_type in METASTORE_TYPES or not catalog:
        return (object_type, "", "", name)
    if object_type in _CATALOG_FAMILY:
        return ("catalog", catalog, "", "")
    if object_type in _SCHEMA_FAMILY:
        return ("schema", catalog, schema, "")
    return ("object", catalog, schema, name)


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

    def includes_catalog(self, catalog: str) -> bool:
        return ("catalog", catalog.lower(), "", "") in self.active

    def includes_schema(self, catalog: str, schema: str) -> bool:
        return ("schema", catalog.lower(), schema.lower(), "") in self.active

    def includes_object(self, catalog: str, schema: str, name: str) -> bool:
        return ("object", catalog.lower(), schema.lower(), name.lower()) in self.active

    def has_metastore_type(self, object_type: str) -> bool:
        return any(key[0] == object_type for key in self.active)


def build_retry_plan(
    rows: Iterable[Dict[str, Any]],
    *,
    source_run_id: str,
    operation_types: Iterable[str],
    include_permanent: bool,
) -> RetryPlan:
    """Build the retry plan from failed audit rows of one run.

    An object is skipped as permanent only when every failure recorded for it
    is permanent; otherwise it is retried (a transient failure may be hidden
    behind a permanent one).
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

    plan = RetryPlan(source_run_id=source_run_id, include_permanent=include_permanent)
    now = datetime.now(timezone.utc).isoformat()
    for key, codes in codes_by_key.items():
        permanent = all(is_permanent_error_code(c) for c in codes)
        if permanent and not include_permanent:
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
        else:
            plan.active.add(key)
    return plan
