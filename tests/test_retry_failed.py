"""Tests for retry_failed.py: selecting the failed objects of a previous run."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from data_replication.constants import (
    PERMISSION_DENIED,
    TABLE_OR_VIEW_NOT_FOUND,
    THROTTLED,
)
from data_replication.retry_failed import (
    REPLICATION_OPERATION_TYPES,
    build_retry_plan,
    load_failed_audit_rows,
)

REPL_OPS = {"replication", "uc_replication"}


def _row(
    operation_type="replication",
    catalog_name="tgt",
    schema_name="s",
    object_name="t",
    object_type="table",
    error_message="boom",
    error_code=None,
    **extra,
):
    row = dict(
        operation_type=operation_type,
        catalog_name=catalog_name,
        schema_name=schema_name,
        object_name=object_name,
        object_type=object_type,
        status="failed",
        error_message=error_message,
        error_code=error_code,
    )
    row.update(extra)
    return row


def _plan(rows, ops=REPL_OPS, include_permanent=False):
    return build_retry_plan(
        rows,
        source_run_id="run-1",
        operation_types=ops,
        include_permanent=include_permanent,
    )


# ---------- load_failed_audit_rows ----------


def test_load_queries_failed_rows_for_run():
    spark = MagicMock()
    r = MagicMock()
    r.asDict.return_value = {"object_name": "t"}
    spark.sql.return_value.collect.return_value = [r]

    rows = load_failed_audit_rows(spark, "cat.sch.audit", "run-1")

    sql = spark.sql.call_args[0][0]
    assert "FROM cat.sch.audit" in sql
    assert "run_id = 'run-1'" in sql
    assert "status = 'failed'" in sql
    assert rows == [{"object_name": "t"}]


@pytest.mark.parametrize("bad", ["x' OR '1'='1", "run 1", ""])
def test_load_rejects_unsafe_run_id(bad):
    with pytest.raises(ValueError, match="run_id"):
        load_failed_audit_rows(MagicMock(), "cat.sch.audit", bad)


# ---------- build_retry_plan: scoping ----------


def test_only_failed_objects_of_the_provider_operations_are_active():
    rows = [
        _row(object_name="bad"),
        _row(operation_type="backup", object_name="other_op"),
        _row(
            operation_type="replication_summary", catalog_name="ALL", object_name="ALL"
        ),
    ]
    plan = _plan(rows)
    assert plan.includes_object("tgt", "s", "bad")
    assert not plan.includes_object("tgt", "s", "other_op")
    assert not plan.includes_object("ALL", "ALL", "ALL")


def test_lookups_are_case_insensitive():
    plan = _plan([_row(catalog_name="Tgt", schema_name="S", object_name="T")])
    assert plan.includes_object("TGT", "s", "t")


def test_object_not_in_failed_rows_is_excluded():
    plan = _plan([_row(object_name="bad")])
    assert not plan.includes_object("tgt", "s", "good")


def test_catalog_and_schema_family_rows_map_to_container_scope():
    rows = [
        _row(object_type="catalog_tag", schema_name="", object_name=""),
        _row(object_type="schema_grant", schema_name="s2", object_name="s2"),
    ]
    plan = _plan(rows)
    assert plan.includes_catalog("tgt")
    assert plan.includes_schema("tgt", "s2")
    assert not plan.includes_schema("tgt", "s")
    # A container failure does not put a table of the same schema in scope.
    assert not plan.includes_object("tgt", "s2", "anything")


def test_no_catalog_failures_means_no_catalog_scope():
    plan = _plan([_row()])
    assert not plan.includes_catalog("tgt")
    assert not plan.includes_schema("tgt", "s")


def test_metastore_types_are_scoped_by_type():
    rows = [
        _row(
            operation_type="uc_replication",
            catalog_name=None,
            schema_name=None,
            object_name="cred1",
            object_type="storage_credential",
        )
    ]
    plan = _plan(rows)
    assert plan.has_metastore_type("storage_credential")
    assert not plan.has_metastore_type("external_location")


def test_empty_rows_give_empty_plan():
    plan = _plan([])
    assert not plan.active
    assert plan.skipped_results == []
    assert not plan.includes_object("tgt", "s", "t")


# ---------- build_retry_plan: error codes ----------


def test_row_without_error_code_column_is_classified_from_message():
    rows = [_row(object_name="gone", error_message="[TABLE_OR_VIEW_NOT_FOUND] x")]
    plan = _plan(rows)
    assert not plan.includes_object("tgt", "s", "gone")
    [skipped] = plan.skipped_results
    assert skipped.status == "skipped_permanent"
    assert skipped.error_code == TABLE_OR_VIEW_NOT_FOUND


def test_transient_failure_is_retried():
    rows = [_row(object_name="flaky", error_code=THROTTLED)]
    plan = _plan(rows)
    assert plan.includes_object("tgt", "s", "flaky")
    assert plan.skipped_results == []


def test_permanent_failure_is_skipped_by_default():
    rows = [_row(object_name="nope", error_code=PERMISSION_DENIED)]
    plan = _plan(rows)
    assert not plan.includes_object("tgt", "s", "nope")
    [skipped] = plan.skipped_results
    assert skipped.status == "skipped_permanent"
    assert skipped.error_code == PERMISSION_DENIED
    assert skipped.object_name == "nope"
    assert skipped.catalog_name == "tgt"
    assert skipped.details == {"source_run_id": "run-1"}


def test_include_permanent_retries_permanent_failures():
    rows = [_row(object_name="nope", error_code=PERMISSION_DENIED)]
    plan = _plan(rows, include_permanent=True)
    assert plan.includes_object("tgt", "s", "nope")
    assert plan.skipped_results == []


def test_object_with_mixed_codes_is_retried():
    rows = [
        _row(object_name="t", error_code=PERMISSION_DENIED),
        _row(object_name="t", object_type="table_tag", error_code=THROTTLED),
    ]
    plan = _plan(rows)
    assert plan.includes_object("tgt", "s", "t")
    assert plan.skipped_results == []


def test_skipped_results_are_one_per_failed_row_not_duplicated():
    row = _row(object_name="nope", error_code=PERMISSION_DENIED)
    plan = _plan([row, dict(row)])
    assert len(plan.skipped_results) == 1


def test_container_permanent_failure_is_skipped():
    rows = [
        _row(
            object_type="catalog",
            schema_name=None,
            object_name="tgt",
            error_code=PERMISSION_DENIED,
        )
    ]
    plan = _plan(rows)
    assert not plan.includes_catalog("tgt")
    assert plan.skipped_results[0].object_type == "catalog"


def test_replication_operation_types_constant():
    assert REPLICATION_OPERATION_TYPES == {"replication", "uc_replication"}
