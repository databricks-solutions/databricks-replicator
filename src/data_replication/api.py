"""
Programmatic entry point for running the replicator without the CLI.

``run()`` builds the same arguments the ``data-replicator`` CLI would receive and
calls ``main(argv)`` in-process. It never reads or changes ``sys.argv``, so it is
safe to call from a Databricks notebook, a job, or another Python program.

Failure semantics (``raise_on_failure=True``, the default): ``run()`` raises
``ReplicationRunError`` when either
  * the run did not complete (argument, configuration or connection error, or an
    unexpected exception; ``exit_code`` is non-zero), or
  * any object failed in any operation (``failed_phases`` is not empty).
The CLI deliberately still exits 0 in the second case; per-object failures are
recorded in the audit table. Use ``raise_on_failure=False`` to get the
``RunOutcome`` back and decide yourself.
"""

from __future__ import annotations

import uuid
from enum import Enum
from pathlib import Path
from typing import Any, Iterable, List, Optional, Sequence, Union

from data_replication.exceptions import DataReplicationError
from data_replication.main import RunOutcome, main


class ReplicationRunError(DataReplicationError):
    """Raised by ``run()`` when a replication run failed.

    Attributes:
        run_id: The run id used for the audit rows.
        audit_table: Audit table that holds the per-object results, or None if
            the configuration was not loaded yet.
        exit_code: Non-zero when the run itself did not complete, else 0.
        failed_phases: Operations with failed objects (backup, replication,
            reconciliation).
    """

    def __init__(
        self,
        message: str,
        *,
        run_id: Optional[str],
        audit_table: Optional[str],
        exit_code: int,
        failed_phases: Sequence[str] = (),
    ) -> None:
        super().__init__(message)
        self.run_id = run_id
        self.audit_table = audit_table
        self.exit_code = exit_code
        self.failed_phases = list(failed_phases)


def _as_cli_value(value: Any) -> str:
    if isinstance(value, Enum):
        return str(value.value)
    return str(value)


def _joined(value: Union[None, str, Iterable[Any]]) -> Optional[str]:
    """Turn a comma string or an iterable into the comma string the CLI expects."""
    if value is None:
        return None
    if isinstance(value, str):
        return value or None
    items = [_as_cli_value(v) for v in value]
    return ",".join(items) if items else None


def build_cli_args(
    config_path: Union[str, Path],
    *,
    operations: Optional[Iterable[str]] = None,
    target_catalogs: Union[None, str, Iterable[str]] = None,
    target_schemas: Union[None, str, Iterable[str]] = None,
    target_tables: Union[None, str, Iterable[str]] = None,
    uc_object_types: Union[None, str, Iterable[Any]] = None,
    table_types: Union[None, str, Iterable[Any]] = None,
    concurrency: Optional[int] = None,
    run_id: Optional[str] = None,
    environment: Optional[str] = None,
    env_path: Optional[str] = None,
    profile: Optional[str] = None,
    extra_args: Sequence[str] = (),
) -> List[str]:
    """Build the argv list that ``main`` expects.

    Unset values (None, empty string, empty list) are omitted, so the CLI defaults
    apply. Enum members are accepted and converted to their values. ``extra_args``
    is appended verbatim for CLI options that have no keyword here.
    """
    argv: List[str] = [str(config_path)]

    def add(flag: str, value: Optional[str]) -> None:
        if value is not None:
            argv.extend([flag, value])

    add("-o", _joined(operations))
    add("-tc", _joined(target_catalogs))
    add("-ts", _joined(target_schemas))
    add("-tb", _joined(target_tables))
    add("-uc", _joined(uc_object_types))
    add("-tt", _joined(table_types))
    add("-con", None if concurrency is None else str(concurrency))
    add("--run-id", run_id or None)
    add("-env", environment or None)
    add("--env-path", env_path or None)
    add("--profile", profile or None)
    argv.extend(extra_args)
    return argv


def _failure_message(outcome: RunOutcome) -> str:
    reasons = []
    if outcome.exit_code != 0:
        reasons.append(f"exit code {outcome.exit_code}")
    if outcome.failed_phases:
        reasons.append("failed objects in " + ", ".join(outcome.failed_phases))
    audit = outcome.audit_table or "not determined (failed before configuration loaded)"
    return (
        f"Replication run {outcome.run_id} failed ({'; '.join(reasons)}). "
        f"Audit table: {audit}."
    )


def run(
    config_path: Union[str, Path],
    *,
    operations: Optional[Iterable[str]] = None,
    target_catalogs: Union[None, str, Iterable[str]] = None,
    target_schemas: Union[None, str, Iterable[str]] = None,
    target_tables: Union[None, str, Iterable[str]] = None,
    uc_object_types: Union[None, str, Iterable[Any]] = None,
    table_types: Union[None, str, Iterable[Any]] = None,
    concurrency: Optional[int] = None,
    run_id: Optional[str] = None,
    environment: Optional[str] = None,
    env_path: Optional[str] = None,
    profile: Optional[str] = None,
    extra_args: Sequence[str] = (),
    raise_on_failure: bool = True,
) -> RunOutcome:
    """Run the replicator in-process with the same options as the CLI.

    Args:
        config_path: Replication group YAML (same as the CLI's first argument).
        operations: e.g. ``["replication"]``. Default: all (CLI default).
        target_catalogs, target_schemas, target_tables: Comma string or list.
        uc_object_types, table_types: Comma string, list of strings or enums.
        concurrency: Maximum concurrent tasks.
        run_id: Run id for the audit rows. Generated if omitted.
        environment: Environment name in environments.yaml (CLI ``--environment``).
        env_path: Path to environments.yaml (CLI ``--env-path``).
        profile: Databricks CLI profile for the default WorkspaceClient.
        extra_args: Any other CLI tokens, e.g. ``["--logging-level", "DEBUG"]``.
        raise_on_failure: Raise ``ReplicationRunError`` on failure (see module
            docstring). If False, return the ``RunOutcome`` and let the caller
            check ``outcome.failed``.

    Returns:
        RunOutcome with the run id, audit table, exit code and failed phases.

    Raises:
        ReplicationRunError: If ``raise_on_failure`` and the run failed.
    """
    effective_run_id = run_id or str(uuid.uuid4())
    argv = build_cli_args(
        config_path,
        operations=operations,
        target_catalogs=target_catalogs,
        target_schemas=target_schemas,
        target_tables=target_tables,
        uc_object_types=uc_object_types,
        table_types=table_types,
        concurrency=concurrency,
        run_id=effective_run_id,
        environment=environment,
        env_path=env_path,
        profile=profile,
        extra_args=extra_args,
    )

    outcome = RunOutcome(run_id=effective_run_id)
    try:
        exit_code = main(argv, outcome=outcome)
    except SystemExit as exc:
        # argparse rejected an argument and called sys.exit(2); report it as a
        # run error instead of exiting the caller's process.
        exit_code = exc.code if isinstance(exc.code, int) and exc.code else 2
    outcome.exit_code = exit_code

    if raise_on_failure and outcome.failed:
        raise ReplicationRunError(
            _failure_message(outcome),
            run_id=outcome.run_id,
            audit_table=outcome.audit_table,
            exit_code=outcome.exit_code,
            failed_phases=outcome.failed_phases,
        )
    return outcome
