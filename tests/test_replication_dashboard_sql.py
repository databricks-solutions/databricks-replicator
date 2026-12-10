"""Behavior tests for the dashboard's "latest", "still failing" and container SQL.

The SQL text is the one in dashboards/replication_monitoring.lvdash.json. Local Spark is
not available offline (no Java runtime), so the text is run on sqlite3 (stdlib, window
functions) with Python shims for the Spark-only functions it calls. The shims are
deliberately simple; the fixtures cover the semantics that matter here.
"""

import json
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest

DASHBOARD = (
    Path(__file__).resolve().parent.parent
    / "dashboards"
    / "replication_monitoring.lvdash.json"
)

pytestmark = pytest.mark.skipif(
    sqlite3.sqlite_version_info < (3, 25, 0), reason="sqlite window functions required"
)

COLUMNS = [
    "run_id",
    "logging_time",
    "operation_type",
    "catalog_name",
    "schema_name",
    "object_name",
    "object_type",
    "status",
    "start_time",
    "end_time",
    "duration_seconds",
    "attempt_number",
    "max_attempts",
    "error_message",
    "error_code",
    "details",
]


# ---- Spark function shims ------------------------------------------------------
def _concat_ws(sep, *args):
    return sep.join(str(a) for a in args if a is not None)


def _concat(*args):
    return None if any(a is None for a in args) else "".join(str(a) for a in args)


def _left(s, n):
    return None if s is None else s[:n]


def _right(s, n):
    return None if s is None else s[-n:]


def _regexp_replace(s, pattern, repl):
    return None if s is None else re.sub(pattern, repl, s)


def _get_json(s, path):
    if s is None:
        return None
    node = json.loads(s)
    for key in path[2:].split("."):  # path is "$.a.b"
        if not isinstance(node, dict) or key not in node:
            return None
        node = node[key]
    if node is None:
        return None
    if isinstance(node, (dict, list)):
        return json.dumps(node)
    return str(node).lower() if isinstance(node, bool) else str(node)


def _unix(ts):
    if ts is None:
        return None
    return datetime.fromisoformat(ts).replace(tzinfo=timezone.utc).timestamp()


def _translate(sql: str) -> str:
    sql = sql.replace("IDENTIFIER(:audit_table)", "audit_fixture")
    for spark_name, shim in [
        ("CONCAT_WS", "udf_concat_ws"),
        ("CONCAT", "udf_concat"),
        ("LEFT", "udf_left"),
        ("RIGHT", "udf_right"),
        ("REGEXP_REPLACE", "udf_regexp_replace"),
        ("get_json_object", "udf_get_json"),
        ("unix_timestamp", "udf_unix"),
    ]:
        sql = re.sub(rf"\b{spark_name}\(", f"{shim}(", sql)
    return re.sub(r"\bTRY_CAST\(", "CAST(", sql)


def _connect(rows):
    conn = sqlite3.connect(":memory:")
    conn.create_function("udf_concat_ws", -1, _concat_ws)
    conn.create_function("udf_concat", -1, _concat)
    conn.create_function("udf_left", 2, _left)
    conn.create_function("udf_right", 2, _right)
    conn.create_function("udf_regexp_replace", 3, _regexp_replace)
    conn.create_function("udf_get_json", 2, _get_json)
    conn.create_function("udf_unix", 1, _unix)
    conn.execute(f"CREATE TABLE audit_fixture ({', '.join(COLUMNS)})")
    conn.executemany(
        f"INSERT INTO audit_fixture VALUES ({', '.join('?' * len(COLUMNS))})",
        [tuple(r.get(c) for c in COLUMNS) for r in rows],
    )
    return conn


def _run(conn, dataset_sql):
    cur = conn.execute(_translate(dataset_sql))
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r)) for r in cur.fetchall()]


def _row(run, when, end, op, cat, sch, obj, otype, status, **extra):
    base = {
        "run_id": run,
        "logging_time": when,
        "operation_type": op,
        "catalog_name": cat,
        "schema_name": sch,
        "object_name": obj,
        "object_type": otype,
        "status": status,
        "start_time": when,
        "end_time": end,
        "duration_seconds": 1.0,
        "attempt_number": 1,
        "max_attempts": 1,
        "error_message": None,
        "error_code": None,
        "details": None,
    }
    base.update(extra)
    return base


T1, T2, T3 = "2026-01-01 10:00:00", "2026-01-01 11:00:00", "2026-01-01 12:00:00"
E1, E2 = "2026-01-01 10:00:01", "2026-01-01 11:00:01"


def _fixture_rows():
    rows = [
        # fail then success: resolved
        _row(
            "r1",
            T1,
            E1,
            "replication",
            "c1",
            "s",
            "a",
            "table",
            "failed",
            error_code="TABLE_OR_VIEW_NOT_FOUND",
        ),
        _row("r2", T2, E2, "replication", "c1", "s", "a", "table", "success"),
        # fail then skipped_permanent: still failing
        _row(
            "r1",
            T1,
            E1,
            "replication",
            "c1",
            "s",
            "b",
            "table",
            "failed",
            error_code="UNKNOWN",
        ),
        _row(
            "r2",
            T2,
            E2,
            "replication",
            "c1",
            "s",
            "b",
            "table",
            "skipped_permanent",
            error_code="TABLE_OR_VIEW_NOT_FOUND",
        ),
        # catalog container failure, then a success under the same catalog: cleared
        _row(
            "r1",
            T1,
            E1,
            "replication",
            "c2",
            "",
            "",
            "",
            "failed",
            error_message="Replication failed for catalog c2: boom",
        ),
        _row("r2", T2, E2, "replication", "c2", "s", "x", "table", "success"),
        # catalog container failure with no later row: open
        _row(
            "r1",
            T1,
            E1,
            "replication",
            "c3",
            "",
            "",
            "",
            "failed",
            error_message="Catalog c3 failed",
        ),
        # run-wide failure (no catalog): open; a later row under another catalog does not clear it
        _row(
            "r0",
            "2026-01-01 09:00:00",
            "2026-01-01 09:00:01",
            "uc_replication",
            None,
            None,
            None,
            "",
            "failed",
            error_message="Operation failed: aborted",
        ),
        _row(
            "r2",
            "2026-01-01 10:30:00",
            "2026-01-01 10:30:01",
            "uc_replication",
            "c3",
            "s",
            "z",
            "table",
            "success",
        ),
        # tie on logging_time: the failure wins a full tie
        _row(
            "r1",
            T3,
            "2026-01-01 12:00:01",
            "replication",
            "c4",
            "s",
            "f",
            "table",
            "failed",
        ),
        _row(
            "r2",
            T3,
            "2026-01-01 12:00:01",
            "replication",
            "c4",
            "s",
            "f",
            "table",
            "success",
        ),
        # tie on logging_time: the later end_time is the latest (the success), so not still failing
        _row(
            "r1",
            T3,
            "2026-01-01 12:00:01",
            "replication",
            "c4",
            "s",
            "g",
            "table",
            "failed",
        ),
        _row(
            "r2",
            T3,
            "2026-01-01 12:00:05",
            "replication",
            "c4",
            "s",
            "g",
            "table",
            "success",
        ),
    ]
    recon_details_fail = json.dumps(
        {
            "reconciliation_mode": "live",
            "version_fallback_reason": "no table history",
            "pinned_versions": None,
            "reconciliation_results": {
                "row_count_check": {
                    "passed": False,
                    "source_count": 12,
                    "target_count": 10,
                    "difference": 2,
                },
                "missing_data_check": {"passed": False, "total_missing_rows": 2},
                "schema_check": {"passed": True, "mismatch_count": 0},
            },
            "failed_checks": ["row_count_check", "missing_data_check"],
        }
    )
    recon_details_ok = json.dumps(
        {
            "reconciliation_mode": "version_pinned",
            "pinned_versions": {"source_version": 7, "target_version": 3},
            "reconciliation_results": {
                "row_count_check": {
                    "passed": True,
                    "source_count": 5,
                    "target_count": 5,
                    "difference": 0,
                },
                "missing_data_check": {"passed": True, "total_missing_rows": 0},
                "schema_check": {"passed": True, "mismatch_count": 0},
            },
            "failed_checks": [],
        }
    )
    # rt1: failed, then success -> not failing now. rt2: success, then failed -> failing now.
    rows += [
        _row(
            "q1",
            T1,
            E1,
            "reconciliation",
            "aaron_dr",
            "sch",
            "rt1",
            "table",
            "failed",
            details=recon_details_fail,
        ),
        _row(
            "q2",
            T2,
            E2,
            "reconciliation",
            "aaron_dr",
            "sch",
            "rt1",
            "table",
            "success",
            details=recon_details_ok,
        ),
        _row(
            "q1",
            T1,
            E1,
            "reconciliation",
            "aaron_dr",
            "sch",
            "rt2",
            "table",
            "success",
            details=recon_details_ok,
        ),
        _row(
            "q2",
            T2,
            E2,
            "reconciliation",
            "aaron_dr",
            "sch",
            "rt2",
            "table",
            "failed",
            details=recon_details_fail,
        ),
    ]
    return rows


@pytest.fixture(scope="module")
def datasets():
    lv = json.loads(DASHBOARD.read_text())
    return {d["name"]: "".join(d["queryLines"]) for d in lv["datasets"]}


@pytest.fixture(scope="module")
def conn():
    return _connect(_fixture_rows())


def test_all_datasets_run_on_fixture(datasets, conn):
    for name, sql in datasets.items():
        _run(conn, sql)  # must not raise


def test_fail_then_success_is_not_still_failing(datasets, conn):
    still = {r["object_name"] for r in _run(conn, datasets["ds_still_failing"])}
    assert "a" not in still
    latest = {
        r["object_name"]: r["status"]
        for r in _run(conn, datasets["ds_latest"])
        if r["catalog_name"] == "c1"
    }
    assert latest["a"] == "success"


def test_fail_then_skipped_permanent_is_still_failing(datasets, conn):
    still = {
        r["object_name"]: r["status"] for r in _run(conn, datasets["ds_still_failing"])
    }
    assert still["b"] == "skipped_permanent"


def test_tie_on_logging_time_prefers_failure(datasets, conn):
    still = {
        r["object_name"]: r["status"] for r in _run(conn, datasets["ds_still_failing"])
    }
    assert still["f"] == "failed"


def test_tie_on_logging_time_uses_later_end_time(datasets, conn):
    still = {
        r["object_name"]: r["status"] for r in _run(conn, datasets["ds_still_failing"])
    }
    assert "g" not in still
    latest = {
        r["object_name"]: r["status"]
        for r in _run(conn, datasets["ds_latest"])
        if r["catalog_name"] == "c4"
    }
    assert latest["g"] == "success"


def test_container_failure_cleared_by_later_row_under_catalog(datasets, conn):
    open_ = {
        (r["operation_type"], r["catalog_name"])
        for r in _run(conn, datasets["ds_container_open"])
    }
    assert ("replication", "c2") not in open_
    assert ("replication", "c3") in open_


def test_run_wide_failure_is_open_and_not_cleared_by_other_catalog_rows(datasets, conn):
    open_ = {
        (r["operation_type"], r["catalog_name"])
        for r in _run(conn, datasets["ds_container_open"])
    }
    assert ("uc_replication", None) in open_


def test_container_rows_are_not_object_rows(datasets, conn):
    latest = _run(conn, datasets["ds_latest"])
    assert all(r["object_name"] not in (None, "") for r in latest)
    still = _run(conn, datasets["ds_still_failing"])
    assert all(r["object_name"] not in (None, "") for r in still)


def test_reconciliation_failing_lists_latest_result_per_table(datasets, conn):
    failing = _run(conn, datasets["ds_reconciliation_failing"])
    assert [r["object_name"] for r in failing] == ["rt2"]
    row = failing[0]
    assert row["source_row_count"] == 12
    assert row["target_row_count"] == 10
    assert row["row_count_difference"] == 2
    assert row["missing_rows"] == 2
    assert json.loads(row["failed_checks"]) == ["row_count_check", "missing_data_check"]


def test_reconciliation_pinned_versions_extracted(datasets, conn):
    rows = _run(conn, datasets["ds_reconciliation"])
    success = [
        r for r in rows if r["object_name"] == "rt1" and r["status"] == "success"
    ]
    assert len(success) == 1
    assert success[0]["pinned_source_version"] == 7
    assert success[0]["pinned_target_version"] == 3


def _top_level(sql: str) -> str:
    """SQL text with everything inside parentheses blanked out (keeps the outermost level)."""
    out, depth, quote = [], 0, False
    for ch in sql:
        if ch == "'":
            quote = not quote
        if not quote:
            if ch == "(":
                depth += 1
                out.append(" ")
                continue
            if ch == ")":
                depth -= 1
                out.append(" ")
                continue
        out.append(ch if depth == 0 else " ")
    return "".join(out)


def test_where_does_not_reference_a_projection_alias_of_the_same_select(datasets):
    # Spark rejects WHERE on an alias defined in the same SELECT (sqlite accepts it, so the
    # sqlite runs above cannot catch this). Check the outer level of every dataset.
    for name, sql in datasets.items():
        top = _top_level(sql)
        where = re.search(r"\bWHERE\b", top)
        if where is None:
            continue
        projection, predicate = top[: where.start()], top[where.end() :]
        aliases = set(re.findall(r"\bAS\s+(\w+)", projection))
        referenced = set(re.findall(r"\b\w+\b", predicate))
        assert not (aliases & referenced), (name, aliases & referenced)
