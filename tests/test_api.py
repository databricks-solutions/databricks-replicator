"""Tests for the programmatic API (data_replication.run / build_cli_args)."""

from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

import data_replication
from data_replication import api
from data_replication.api import (
    ReplicationRunError,
    build_cli_args,
    run,
    status_counts,
)
from data_replication.config.models import TableType, UCObjectType
from data_replication.exceptions import DataReplicationError
from data_replication.main import RunOutcome


class Row(dict):
    """Minimal stand-in for a pyspark Row (attribute access)."""

    def __init__(self, **kw):
        super().__init__(**kw)
        self.__dict__.update(kw)


# ---------- build_cli_args ----------


def test_build_cli_args_config_only():
    assert build_cli_args("c.yaml") == ["c.yaml"]


def test_build_cli_args_accepts_path_and_skips_unset_values():
    assert build_cli_args(Path("configs/c.yaml"), target_catalogs=None) == [
        "configs/c.yaml"
    ]
    assert build_cli_args("c.yaml", target_catalogs="", uc_object_types=[]) == [
        "c.yaml"
    ]


def test_build_cli_args_full_mapping():
    argv = build_cli_args(
        "c.yaml",
        operations=["replication", "reconciliation"],
        target_catalogs=["c1", "c2"],
        target_schemas="s1",
        target_tables=["t1", "t2"],
        uc_object_types=[UCObjectType.TABLE, "view"],
        table_types=[TableType.MANAGED],
        concurrency=4,
        run_id="r1",
        environment="dev",
        env_path="/env.yaml",
        profile="AZURE",
        extra_args=["--logging-level", "DEBUG"],
    )
    assert argv == [
        "c.yaml",
        "--operation=replication,reconciliation",
        "--target-catalogs=c1,c2",
        "--target-schemas=s1",
        "--target-tables=t1,t2",
        "--uc-object-types=table,view",
        "--table-types=managed",
        "--concurrency=4",
        "--run-id=r1",
        "--environment=dev",
        "--env-path=/env.yaml",
        "--profile=AZURE",
        "--logging-level",
        "DEBUG",
    ]


def test_build_cli_args_values_starting_with_dash_are_not_options():
    argv = build_cli_args("c.yaml", run_id="-weird", profile="-p", target_schemas="-s")
    assert "--run-id=-weird" in argv
    assert "--profile=-p" in argv
    assert "--target-schemas=-s" in argv


def test_build_cli_args_concurrency_zero_is_passed_through_in_equals_form():
    assert build_cli_args("c.yaml", concurrency=0) == ["c.yaml", "--concurrency=0"]


# ---------- run(): argument building and outcome ----------


def _fake_main(rc=0, failed=(), audit_table="cat.sch.audit", exc=None):
    """Stand-in for main(argv, outcome=...) that fills the outcome like main does."""

    def _main(argv, outcome=None):
        if exc is not None:
            raise exc
        outcome.audit_table = audit_table
        outcome.failed_phases.extend(failed)
        return rc

    return _main


@pytest.fixture
def main_mock():
    with patch("data_replication.main.main") as mocked:
        yield mocked


def test_run_builds_argv_and_generates_run_id(main_mock):
    main_mock.side_effect = _fake_main()
    outcome = run("c.yaml", operations=["replication"], target_catalogs=["c1"])
    argv = main_mock.call_args.args[0]
    assert argv[:3] == ["c.yaml", "--operation=replication", "--target-catalogs=c1"]
    run_id_arg = [a for a in argv if a.startswith("--run-id=")][0]
    generated = run_id_arg.split("=", 1)[1]
    uuid.UUID(generated)  # a generated run id is passed through to main
    assert outcome.run_id == generated
    assert outcome.exit_code == 0
    assert outcome.audit_table == "cat.sch.audit"
    assert outcome.failed_phases == []
    assert not outcome.failed


def test_run_uses_given_run_id(main_mock):
    main_mock.side_effect = _fake_main()
    outcome = run("c.yaml", run_id="my-run")
    assert main_mock.call_args.args[0][-1] == "--run-id=my-run"
    assert outcome.run_id == "my-run"


def test_run_never_reads_or_modifies_sys_argv(main_mock):
    main_mock.side_effect = _fake_main()
    with patch.object(sys, "argv", ["kernel", "--foo"]):
        run("c.yaml", target_catalogs="c1")
        assert sys.argv == ["kernel", "--foo"]
    # main receives an explicit list, so argparse never falls back to sys.argv
    assert isinstance(main_mock.call_args.args[0], list)


def test_run_success_returns_outcome_without_raising(main_mock):
    main_mock.side_effect = _fake_main()
    outcome = run("c.yaml", raise_on_failure=True)
    assert isinstance(outcome, RunOutcome)
    assert outcome.exit_code == 0 and not outcome.failed


def test_run_raises_when_objects_failed(main_mock):
    main_mock.side_effect = _fake_main(failed=["replication"])
    with pytest.raises(ReplicationRunError) as info:
        run("c.yaml", run_id="r-1")
    err = info.value
    assert err.run_id == "r-1"
    assert err.audit_table == "cat.sch.audit"
    assert err.failed_phases == ["replication"]
    assert err.exit_code == 0
    assert "r-1" in str(err) and "cat.sch.audit" in str(err)
    assert "replication" in str(err)


def test_run_raises_when_main_returns_nonzero(main_mock):
    main_mock.side_effect = _fake_main(rc=1, audit_table=None)
    with pytest.raises(ReplicationRunError) as info:
        run("c.yaml", run_id="r-2")
    assert info.value.exit_code == 1
    assert info.value.run_id == "r-2"
    assert info.value.audit_table is None
    assert "not determined" in str(info.value)


def test_run_raises_when_main_raises_unexpected(main_mock):
    main_mock.side_effect = RuntimeError("boom")
    with pytest.raises(RuntimeError, match="boom"):
        run("c.yaml")


def test_run_converts_argparse_error_into_replication_run_error(main_mock):
    main_mock.side_effect = SystemExit(2)
    with pytest.raises(ReplicationRunError) as info:
        run("c.yaml", extra_args=["--bogus"])
    assert info.value.exit_code == 2


def test_run_raise_on_failure_false_returns_failures(main_mock):
    main_mock.side_effect = _fake_main(failed=["backup", "reconciliation"])
    outcome = run("c.yaml", raise_on_failure=False)
    assert outcome.failed
    assert outcome.failed_phases == ["backup", "reconciliation"]
    assert outcome.exit_code == 0


def test_run_raise_on_failure_false_returns_exit_code(main_mock):
    main_mock.side_effect = SystemExit(2)
    outcome = run("c.yaml", raise_on_failure=False)
    assert outcome.exit_code == 2
    assert outcome.failed


@pytest.mark.parametrize(
    "code,expected,failed", [(0, 0, False), (None, 0, False), (3, 3, True)]
)
def test_run_keeps_system_exit_code_when_it_is_a_real_code(
    main_mock, code, expected, failed
):
    main_mock.side_effect = SystemExit(code)
    outcome = run("c.yaml", raise_on_failure=False)
    assert outcome.exit_code == expected
    assert outcome.failed is failed


def test_run_help_flag_does_not_raise_or_exit_the_process(main_mock):
    main_mock.side_effect = SystemExit(0)  # argparse --help
    outcome = run("c.yaml", extra_args=["--help"])
    assert outcome.exit_code == 0
    assert not outcome.failed


def test_run_validate_only_success(main_mock):
    main_mock.side_effect = _fake_main(audit_table=None)
    outcome = run("c.yaml", extra_args=["--validate-only"])
    assert "--validate-only" in main_mock.call_args.args[0]
    assert outcome.exit_code == 0


def test_replication_run_error_is_a_data_replication_error():
    assert issubclass(ReplicationRunError, DataReplicationError)


def test_package_exports_run_api():
    assert data_replication.run is api.run
    assert data_replication.ReplicationRunError is ReplicationRunError
    assert {"run", "ReplicationRunError", "RunOutcome"} <= set(data_replication.__all__)


# ---------- import side effects ----------


def test_importing_package_does_not_run_main_or_touch_sys_path():
    import os
    import subprocess

    code = (
        "import sys, json; before = list(sys.path); "
        "import data_replication; "
        "print(json.dumps({'same_path': sys.path == before, "
        "'main_loaded': 'data_replication.main' in sys.modules}))"
    )
    src = os.path.dirname(os.path.dirname(data_replication.__file__))
    env = dict(os.environ, PYTHONPATH=src)
    out = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    ).stdout
    assert json.loads(out.strip().splitlines()[-1]) == {
        "same_path": True,
        "main_loaded": False,
    }


def test_package_attribute_runoutcome_is_lazy_and_correct():
    assert data_replication.RunOutcome is RunOutcome
    with pytest.raises(AttributeError):
        data_replication.does_not_exist  # noqa: B018


# ---------- status counts for the notebook summary ----------


def test_status_counts_excludes_summary_rows_and_groups_by_status():
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = [
        Row(status="success", n=5),
        Row(status="failed", n=1),
    ]
    counts = status_counts(spark, "cat.sch.audit", "r-1")
    assert counts == {"success": 5, "failed": 1}
    (query,) = spark.sql.call_args.args
    assert "run_id = :run_id" in query
    assert "_summary" in query
    assert spark.sql.call_args.kwargs["args"] == {"run_id": "r-1"}


def test_status_counts_returns_none_when_query_fails():
    spark = MagicMock()
    spark.sql.side_effect = RuntimeError("table not found")
    assert status_counts(spark, "cat.sch.audit", "r-1") is None
