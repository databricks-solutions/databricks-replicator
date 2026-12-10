"""Tests for retry_failed.py: selecting the failed objects of a previous run."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from data_replication.constants import (
    CATALOG_NOT_FOUND,
    PERMISSION_DENIED,
    SCHEMA_NOT_FOUND,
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


@pytest.mark.parametrize("bad", ["x' OR '1'='1", "run 1", "", "a;b", "r\n1", 'a"b'])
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
        _row(
            operation_type="uc_replication",
            object_type="catalog_tag",
            schema_name="",
            object_name="",
        ),
        _row(
            operation_type="uc_replication",
            object_type="schema_grant",
            schema_name="s2",
            object_name="s2",
        ),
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


# ---------- containers, dependencies, target-side wording (review #2, #3) ----------


def _uc(**kw):
    kw.setdefault("operation_type", "uc_replication")
    return _row(**kw)


def test_data_op_catalog_failure_puts_whole_catalog_in_scope():
    # Per-catalog failure from the factory: no schema, no object, no object_type.
    row = _row(
        operation_type="replication",
        schema_name=None,
        object_name=None,
        object_type=None,
        error_message="boom",
    )
    plan = _plan([row])
    assert plan.includes_catalog("tgt")
    assert plan.includes_schema("tgt", "any")
    assert plan.includes_object("tgt", "any", "t")
    assert not plan.includes_object("other", "s", "t")


def test_data_op_schema_failure_puts_whole_schema_in_scope():
    row = _row(
        operation_type="backup",
        schema_name="s",
        object_name="",
        object_type="schema",
        error_message="processing schema failed",
    )
    plan = _plan([row], ops={"backup"})
    assert plan.includes_object("tgt", "s", "anything")
    assert plan.includes_schema("tgt", "s")
    assert not plan.includes_object("tgt", "s2", "anything")


def test_unknown_object_type_is_treated_as_container():
    row = _row(object_type="something_new", object_name="x", error_message="boom")
    plan = _plan([row])
    assert plan.includes_object("tgt", "s", "other")


def test_known_object_failure_stays_per_object():
    plan = _plan([_row(object_name="bad", error_code=THROTTLED)])
    assert plan.includes_object("tgt", "s", "bad")
    assert not plan.includes_object("tgt", "s", "good")


def test_transient_parent_schema_makes_permanent_child_retryable():
    rows = [
        _uc(
            object_type="schema", schema_name="s", object_name="s", error_code=THROTTLED
        ),
        _uc(object_name="t", error_code=SCHEMA_NOT_FOUND),
    ]
    plan = _plan(rows)
    assert plan.includes_object("tgt", "s", "t")
    assert plan.skipped_results == []


def test_transient_parent_catalog_makes_permanent_child_retryable():
    rows = [
        _uc(
            object_type="catalog",
            schema_name=None,
            object_name="tgt",
            error_code=THROTTLED,
        ),
        _uc(object_name="t", error_code=CATALOG_NOT_FOUND),
    ]
    plan = _plan(rows)
    assert plan.includes_object("tgt", "s", "t")
    assert plan.skipped_results == []


def test_permanent_parent_does_not_rescue_child():
    rows = [
        _uc(
            object_type="schema",
            schema_name="s",
            object_name="s",
            error_code=PERMISSION_DENIED,
        ),
        _uc(object_name="t", error_code=SCHEMA_NOT_FOUND),
    ]
    plan = _plan(rows)
    assert not plan.includes_object("tgt", "s", "t")
    assert {r.object_name for r in plan.skipped_results} == {"s", "t"}


def test_not_found_without_transient_parent_is_still_skipped():
    plan = _plan([_uc(object_name="t", error_code=TABLE_OR_VIEW_NOT_FOUND)])
    assert not plan.includes_object("tgt", "s", "t")


def test_target_side_not_found_is_retried():
    row = _uc(object_name="t", error_message="Source or Target table does not exist")
    plan = _plan([row])
    assert plan.includes_object("tgt", "s", "t")
    assert plan.skipped_results == []


def test_skipped_metastore_names_are_scoped_by_name():
    rows = [
        _uc(
            catalog_name=None,
            schema_name=None,
            object_name="cred1",
            object_type="storage_credential",
            error_code=THROTTLED,
        )
    ]
    plan = _plan(rows)
    assert plan.includes_metastore("storage_credential", "cred1")
    assert not plan.includes_metastore("storage_credential", "cred2")
    assert not plan.includes_metastore("external_location", "cred1")


# ---------- run_id pattern (review #8) ----------


@pytest.mark.parametrize("ok", ["nightly.2026-12-10", "run:1", "a_b-c.d:e"])
def test_load_accepts_dotted_and_colon_run_ids(ok):
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = []
    assert load_failed_audit_rows(spark, "cat.sch.audit", ok) == []


def test_schema_has_scope_only_when_something_in_it_is_retried():
    plan = _plan([_row(object_name="bad", error_code=THROTTLED)])
    assert plan.schema_has_scope("tgt", "s")
    assert not plan.schema_has_scope("tgt", "other")
    permanent_only = _plan(
        [
            _uc(
                object_type="schema",
                schema_name="s",
                object_name="s",
                error_code=PERMISSION_DENIED,
            )
        ]
    )
    assert not permanent_only.schema_has_scope("tgt", "s")


# ---------- container rescue and type-level metastore failures ----------


class TestSchemaRescueByCatalog:
    def test_schema_not_found_is_rescued_when_its_catalog_is_retried(self):
        plan = _plan(
            [
                _row(
                    operation_type="uc_replication",
                    schema_name="",
                    object_name="",
                    object_type="catalog",
                    error_code=THROTTLED,
                ),
                _row(
                    operation_type="uc_replication",
                    object_name="",
                    object_type="schema",
                    error_code=CATALOG_NOT_FOUND,
                ),
                _row(object_name="t", error_code=SCHEMA_NOT_FOUND),
            ]
        )
        assert ("catalog", "tgt", "", "") in plan.active
        assert ("schema", "tgt", "s", "") in plan.active
        assert ("object", "tgt", "s", "t") in plan.active
        assert plan.skipped_results == []

    def test_schema_not_found_without_retried_catalog_stays_skipped(self):
        plan = _plan(
            [
                _row(
                    operation_type="uc_replication",
                    object_name="",
                    object_type="schema",
                    error_code=CATALOG_NOT_FOUND,
                )
            ]
        )
        assert plan.active == set()
        assert [r.status for r in plan.skipped_results] == ["skipped_permanent"]


class TestMetastoreTypeLevelFailure:
    def test_type_level_failure_covers_every_name_of_the_type(self):
        plan = _plan(
            [
                _row(
                    operation_type="uc_replication",
                    catalog_name=None,
                    schema_name=None,
                    object_name=None,
                    object_type="external_location",
                    error_code=THROTTLED,
                )
            ]
        )
        assert plan.includes_metastore("external_location", "loc1")
        assert plan.includes_metastore("external_location", "loc2")
        assert not plan.includes_metastore("storage_credential", "loc1")

    def test_run_wide_failure_keeps_every_metastore_type_in_scope(self):
        plan = _plan(
            [
                _row(
                    operation_type="replication",
                    catalog_name=None,
                    schema_name=None,
                    object_name=None,
                    object_type=None,
                    error_code=THROTTLED,
                )
            ]
        )
        assert plan.has_metastore_type("storage_credential")
        assert plan.includes_metastore("storage_credential", "cred1")
