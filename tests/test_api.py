"""Tests for the programmatic API (data_replication.run / build_cli_args)."""

from __future__ import annotations

import sys
import uuid
from pathlib import Path
from unittest.mock import patch

import pytest

import data_replication
from data_replication import api
from data_replication.api import ReplicationRunError, build_cli_args, run
from data_replication.config.models import TableType, UCObjectType
from data_replication.exceptions import DataReplicationError
from data_replication.main import RunOutcome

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
        "-o",
        "replication,reconciliation",
        "-tc",
        "c1,c2",
        "-ts",
        "s1",
        "-tb",
        "t1,t2",
        "-uc",
        "table,view",
        "-tt",
        "managed",
        "-con",
        "4",
        "--run-id",
        "r1",
        "-env",
        "dev",
        "--env-path",
        "/env.yaml",
        "--profile",
        "AZURE",
        "--logging-level",
        "DEBUG",
    ]


def test_build_cli_args_concurrency_zero_is_passed_through():
    assert build_cli_args("c.yaml", concurrency=0)[-1] == "0"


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
    with patch.object(api, "main") as mocked:
        yield mocked


def test_run_builds_argv_and_generates_run_id(main_mock):
    main_mock.side_effect = _fake_main()
    outcome = run("c.yaml", operations=["replication"], target_catalogs=["c1"])
    argv = main_mock.call_args.args[0]
    assert argv[:5] == ["c.yaml", "-o", "replication", "-tc", "c1"]
    assert argv[5] == "--run-id"
    uuid.UUID(argv[6])  # a generated run id is passed through to main
    assert outcome.run_id == argv[6]
    assert outcome.exit_code == 0
    assert outcome.audit_table == "cat.sch.audit"
    assert outcome.failed_phases == []
    assert not outcome.failed


def test_run_uses_given_run_id(main_mock):
    main_mock.side_effect = _fake_main()
    outcome = run("c.yaml", run_id="my-run")
    assert main_mock.call_args.args[0][-2:] == ["--run-id", "my-run"]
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
