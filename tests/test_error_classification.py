"""Tests for error_classification.py and the RunResult.error_code derivation."""

from __future__ import annotations

import pytest

from data_replication.config.models import RunResult
from data_replication.constants import (
    CATALOG_NOT_FOUND,
    CONCURRENT_MODIFICATION,
    PERMANENT_ERROR_CODES,
    PERMISSION_DENIED,
    PO_ENABLED_ON_TARGET,
    SCHEMA_NOT_FOUND,
    TABLE_OR_VIEW_NOT_FOUND,
    THROTTLED,
    TIMEOUT,
    UNKNOWN_ERROR,
    UNSUPPORTED_TYPE,
)
from data_replication.error_classification import (
    classify_error_code,
    classify_exception,
    is_permanent_error_code,
    is_permanent_exception,
)


@pytest.mark.parametrize(
    "message, code",
    [
        (
            "Failed to processing table c.s.t: [TABLE_OR_VIEW_NOT_FOUND] The table "
            "or view `c`.`s`.`t` cannot be found.",
            TABLE_OR_VIEW_NOT_FOUND,
        ),
        ("Source table does not exist: `c`.`s`.`t`", TABLE_OR_VIEW_NOT_FOUND),
        (
            "Unexpected error processing schema c.s.: Table `c`.`s`.`t` does not exist",
            TABLE_OR_VIEW_NOT_FOUND,
        ),
        ("[SCHEMA_NOT_FOUND] The schema `s` cannot be found.", SCHEMA_NOT_FOUND),
        ("[CATALOG_NOT_FOUND] The catalog `c` cannot be found.", CATALOG_NOT_FOUND),
        ("PERMISSION_DENIED: User does not have USE SCHEMA", PERMISSION_DENIED),
        ("[INSUFFICIENT_PERMISSIONS] Insufficient privileges", PERMISSION_DENIED),
        ("[UNSUPPORTED_FEATURE.X] not available", UNSUPPORTED_TYPE),
        ("Unsupported table type: STREAMING_TABLE", UNSUPPORTED_TYPE),
        (
            f"{PO_ENABLED_ON_TARGET}: predictive optimization is enabled",
            PO_ENABLED_ON_TARGET,
        ),
        ("Timeout processing table c.s.t after 3600s", TIMEOUT),
        ("[DELTA_CONCURRENT_APPEND] files were added", CONCURRENT_MODIFICATION),
        ("ConcurrentAppendException: files were added", CONCURRENT_MODIFICATION),
        ("TOO_MANY_REQUESTS: slow down", THROTTLED),
        ("something unexpected happened", UNKNOWN_ERROR),
        ("", UNKNOWN_ERROR),
        (None, UNKNOWN_ERROR),
    ],
)
def test_classify_error_code_from_message(message, code):
    assert classify_error_code(message) == code


@pytest.mark.parametrize(
    "message, code",
    [
        # Transient wording wins over a not-found phrase in the same message.
        (
            "[DELTA_CONCURRENT_APPEND] Files were added. The table version 5 does not exist",
            CONCURRENT_MODIFICATION,
        ),
        (
            "[TEMPORARILY_UNAVAILABLE] table `c`.`s`.`t` does not exist yet, please retry",
            THROTTLED,
        ),
        (
            "[TABLE_OR_VIEW_NOT_FOUND] table missing (Timeout waiting for lock)",
            TIMEOUT,
        ),
    ],
)
def test_transient_wording_is_checked_before_permanent(message, code):
    assert classify_error_code(message) == code


@pytest.mark.parametrize(
    "message",
    [
        # Not a table: a storage file that is missing (transient or unknown).
        "FileNotFoundException: File s3://bucket/part.parquet does not exist",
        "java.io.FileNotFoundException: File abfss://c@s/x/part-0001.parquet does not exist",
        # Target-side not-found wording from this repo: recreated on retry.
        "Source or target schema aaron_dr.repl_test_i43 does not exist.",
        "Source or Target table does not exist",
        "Source or target table does not exist for table_grant replication: `c`.`s`.`t`",
        "Target table does not exist: aaron_dr.s.t",
        "Target function does not exist for function_grant replication: c.s.f",
        "Source or target catalog cat does not exist. Skipping catalog tag replication.",
    ],
)
def test_negative_not_found_messages_are_not_permanent(message):
    assert not is_permanent_error_code(classify_error_code(message))


@pytest.mark.parametrize(
    "message, code",
    [
        # Real Databricks / Spark error strings.
        (
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view `c`.`s`.`t` cannot be found. "
            "Verify the spelling and correctness of the schema and catalog.",
            TABLE_OR_VIEW_NOT_FOUND,
        ),
        (
            "Table `aaron_dr`.`repl_test_i43`.`i43_gone` does not exist",
            TABLE_OR_VIEW_NOT_FOUND,
        ),
        (
            "Source table does not exist: `c`.`s`.`t`",
            TABLE_OR_VIEW_NOT_FOUND,
        ),
        (
            "[SCHEMA_NOT_FOUND] The schema `c`.`s` cannot be found.",
            SCHEMA_NOT_FOUND,
        ),
        (
            "[CATALOG_NOT_FOUND] The catalog `c` cannot be found.",
            CATALOG_NOT_FOUND,
        ),
        (
            "[UNRESOLVED_ROUTINE] Cannot resolve routine `c`.`s`.`f` on search path",
            UNKNOWN_ERROR,
        ),
        (
            "[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have USE SCHEMA on Schema 'c.s'.",
            PERMISSION_DENIED,
        ),
        (
            "[DELTA_CONCURRENT_DELETE_READ] ConcurrentDeleteReadException: file removed",
            CONCURRENT_MODIFICATION,
        ),
        (
            "[RESOURCE_EXHAUSTED] Quota exceeded, please retry later",
            THROTTLED,
        ),
    ],
)
def test_real_databricks_error_strings(message, code):
    assert classify_error_code(message) == code


def test_permanent_codes_are_the_issue_list():
    assert PERMANENT_ERROR_CODES == frozenset(
        {
            TABLE_OR_VIEW_NOT_FOUND,
            SCHEMA_NOT_FOUND,
            CATALOG_NOT_FOUND,
            PERMISSION_DENIED,
            UNSUPPORTED_TYPE,
        }
    )


@pytest.mark.parametrize("code", sorted(PERMANENT_ERROR_CODES))
def test_permanent_codes_are_permanent(code):
    assert is_permanent_error_code(code)


@pytest.mark.parametrize(
    "code", [TIMEOUT, THROTTLED, CONCURRENT_MODIFICATION, UNKNOWN_ERROR, None]
)
def test_transient_or_missing_codes_are_not_permanent(code):
    assert not is_permanent_error_code(code)


class PermissionDenied(Exception):
    """Stand-in with the same class name as databricks.sdk.errors.PermissionDenied."""


def test_classify_exception_uses_exception_class_for_permission_denied():
    assert classify_exception(PermissionDenied("no message code")) == PERMISSION_DENIED
    assert is_permanent_exception(PermissionDenied("x"))


def test_classify_exception_falls_back_to_message():
    exc = RuntimeError("[SCHEMA_NOT_FOUND] The schema `s` cannot be found.")
    assert classify_exception(exc) == SCHEMA_NOT_FOUND
    assert is_permanent_exception(exc)
    assert not is_permanent_exception(RuntimeError("connection reset"))


# ---------- RunResult.error_code derivation ----------


def _rr(**kw):
    base = dict(
        operation_type="replication",
        catalog_name="c",
        schema_name="s",
        object_name="t",
        object_type="table",
        status="success",
        start_time="2026-01-01T00:00:00+00:00",
        end_time="2026-01-01T00:00:01+00:00",
    )
    base.update(kw)
    return RunResult(**base)


def test_success_has_no_error_code():
    assert _rr().error_code is None


def test_failed_result_derives_code_from_message():
    r = _rr(
        status="failed",
        error_message="[TABLE_OR_VIEW_NOT_FOUND] The table `c`.`s`.`t` cannot be found.",
    )
    assert r.error_code == TABLE_OR_VIEW_NOT_FOUND


def test_failed_result_without_message_is_unknown():
    assert _rr(status="failed").error_code == UNKNOWN_ERROR


def test_explicit_error_code_is_kept():
    r = _rr(status="failed", error_message="boom", error_code=THROTTLED)
    assert r.error_code == THROTTLED


def test_skipped_permanent_status_keeps_explicit_code():
    r = _rr(
        status="skipped_permanent",
        error_message="skipped",
        error_code=PERMISSION_DENIED,
    )
    assert r.status == "skipped_permanent"
    assert r.error_code == PERMISSION_DENIED


def test_skipped_status_has_no_code():
    assert _rr(status="skipped", error_message="not supported").error_code is None
