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
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Optional, Sequence, Union

from data_replication.exceptions import DataReplicationError

if (
    TYPE_CHECKING
):  # main.py is imported lazily (see run) to keep `import data_replication` light
    from data_replication.main import RunOutcome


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
        # Always the --long=value form: a value that starts with "-" (e.g. a
        # run id) is then never parsed as an option. Every option we emit has a
        # long name (see setup_argument_parser).
        if value is not None:
            argv.append(f"{flag}={value}")

    add("--operation", _joined(operations))
    add("--target-catalogs", _joined(target_catalogs))
    add("--target-schemas", _joined(target_schemas))
    add("--target-tables", _joined(target_tables))
    add("--uc-object-types", _joined(uc_object_types))
    add("--table-types", _joined(table_types))
    add("--concurrency", None if concurrency is None else str(concurrency))
    add("--run-id", run_id or None)
    add("--environment", environment or None)
    add("--env-path", env_path or None)
    add("--profile", profile or None)
    argv.extend(extra_args)
    return argv


def _failure_message(outcome: "RunOutcome") -> str:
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
    from data_replication.main import RunOutcome, main  # lazy: see module note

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
        # argparse calls sys.exit(2) on a bad argument, and --help exits 0. Keep
        # real integer codes; map a non-integer message (sys.exit("msg")) to 1.
        if exc.code is None:
            exit_code = 0
        elif isinstance(exc.code, int):
            exit_code = exc.code
        else:
            exit_code = 1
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


def status_counts(
    spark: Any, audit_table: str, run_id: str
) -> Optional[Dict[str, int]]:
    """Per-status object counts for one run, read from the audit table.

    Counts object rows only (the ``*_summary`` rows are excluded). Best effort:
    returns None if the query fails, e.g. when ``spark`` is not connected to the
    workspace that holds the audit table. ``audit_table`` comes from the run's
    configuration; only ``run_id`` is a bound parameter.
    """
    try:
        rows = spark.sql(
            f"SELECT status, count(*) AS n FROM {audit_table} "
            "WHERE run_id = :run_id AND right(operation_type, 8) <> '_summary' "
            "GROUP BY status",
            args={"run_id": run_id},
        ).collect()
        return {str(r["status"]): int(r["n"]) for r in rows}
    except Exception:
        return None
