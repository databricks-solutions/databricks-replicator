"""``data-replicator generate-config``: profile the source and write one validated
replication config per group, plus a Markdown/CSV summary.

Dispatched from ``cli/main.py`` before the main argparse parser, so the existing
``data-replicator <config.yaml> ...`` interface is unchanged.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import yaml

from data_replication.cli.args import parse_comma_delimited_enums
from data_replication.config.loader import ConfigLoader, ConfigurationError
from data_replication.config.models import TableType
from data_replication.generate_config.plan import (
    DEFAULT_THRESHOLDS_GB,
    GB,
    PlannedGroup,
    PlanOptions,
    make_size_buckets,
    plan_catalog,
)
from data_replication.generate_config.profile import (
    profile_catalog,
    source_catalog_name,
)
from data_replication.generate_config.render import (
    SummaryReport,
    build_group_document,
    dump_group_yaml,
    render_job_yaml,
    render_summary_csv,
    render_summary_markdown,
    template_catalog,
    validate_group_document,
)

DEFAULT_OUTPUT_DIR = "configs/generated"
JOB_FILE_NAME = "data_replication_generated.job.yml"
SUMMARY_MD = "generate_config_summary.md"
SUMMARY_CSV = "generate_config_summary.csv"
_logger = logging.getLogger("data_replication.generate_config")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="data-replicator generate-config",
        description=(
            "Profile the source tables in scope and write one replication config per "
            "group, sized by table size and count. The template supplies auth, "
            "audit, cloud mapping and other non-sized settings."
        ),
    )
    parser.add_argument(
        "template",
        help="Template config YAML to copy settings from (its environment supplies connections)",
    )
    parser.add_argument(
        "--target-catalogs", "-tc", type=str, help="comma-separated target catalogs"
    )
    parser.add_argument(
        "--target-schemas", "-ts", type=str, help="comma-separated schemas"
    )
    parser.add_argument(
        "--target-tables", "-tb", type=str, help="comma-separated tables"
    )
    parser.add_argument(
        "--schema-table-filter-expression",
        "-tfe",
        type=str,
        help="information_schema WHERE clause, as for data-replicator",
    )
    parser.add_argument(
        "--table-types",
        "-tt",
        type=str,
        help="comma-separated: managed,external,streaming_table",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=DEFAULT_OUTPUT_DIR,
        help=f"directory for generated files (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--max-group-size-gb",
        type=float,
        default=2000.0,
        help="maximum total table size per group, in GiB (default: 2000)",
    )
    parser.add_argument(
        "--max-group-tables",
        type=int,
        default=500,
        help="maximum tables per group (default: 500)",
    )
    parser.add_argument(
        "--max-workers-cap",
        type=int,
        default=32,
        help="upper bound for derived concurrency.max_workers (1-64, default: 32)",
    )
    parser.add_argument(
        "--size-thresholds-gb",
        type=str,
        default=",".join(str(x) for x in DEFAULT_THRESHOLDS_GB),
        help="S,M,L upper bounds in GiB; tables above the third are XL (default: 10,100,1024)",
    )
    parser.add_argument(
        "--probe-workers",
        type=int,
        default=8,
        help="parallel DESCRIBE DETAIL reads (default: 8)",
    )
    parser.add_argument(
        "--skip-size-probe",
        action="store_true",
        help="no DESCRIBE DETAIL: group by table count and type only",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the plan and summary to stdout; write nothing",
    )
    parser.add_argument(
        "--emit-job-yaml",
        action="store_true",
        help=f"also write {JOB_FILE_NAME}: a DAB job with one task per group",
    )
    parser.add_argument(
        "--job-sequential",
        action="store_true",
        help="chain the job tasks in run order instead of running them in parallel",
    )
    parser.add_argument(
        "--environment",
        "-env",
        type=str,
        help="environment name from environments.yaml",
    )
    parser.add_argument(
        "--env-path",
        type=str,
        help="path to environments.yaml (default: search from the template)",
    )
    parser.add_argument(
        "--profile",
        "-p",
        type=str,
        help="Databricks CLI profile for the source workspace",
    )
    return parser


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    args = build_parser().parse_args(list(argv))
    if args.max_group_size_gb <= 0:
        raise ValueError("--max-group-size-gb must be positive")
    if args.max_group_tables < 1:
        raise ValueError("--max-group-tables must be at least 1")
    if not 2 <= args.max_workers_cap <= 64:
        raise ValueError("--max-workers-cap must be between 2 and 64")
    if not 1 <= args.probe_workers <= 64:
        raise ValueError("--probe-workers must be between 1 and 64")
    return args


def _thresholds(text: str) -> List[float]:
    try:
        values = [float(x) for x in text.split(",")]
    except ValueError as e:
        raise ValueError(f"--size-thresholds-gb must be numbers: {e}") from e
    make_size_buckets(values)  # validates count and ordering
    return values


def _connect_source(args, loaded):
    """Source Spark session, the same way a run creates one."""
    from databricks.sdk import WorkspaceClient

    from data_replication.utils import (
        create_spark_session,
        get_workspace_url_from_host,
        validate_spark_session,
    )

    cfg = loaded.source_databricks_connect_config
    workspace_client = (
        WorkspaceClient(profile=args.profile) if args.profile else WorkspaceClient()
    )
    spark = create_spark_session(
        cfg.host, cfg.token, cfg.cluster_id, workspace_client, cfg.auth_type
    )
    if not validate_spark_session(spark, get_workspace_url_from_host(cfg.host)):
        raise ConfigurationError(
            f"Spark session is not connected to the configured source workspace {cfg.host}"
        )
    return spark


def _say(message: str) -> None:
    print(message, file=sys.stderr)


def _relative(path: Path) -> str:
    try:
        return Path(os.path.relpath(path, Path.cwd())).as_posix()
    except ValueError:  # different drive on Windows
        return path.as_posix()


def _stale_group_files(out: Path, expected: Sequence[str]) -> List[str]:
    if not out.is_dir():
        return []
    current = set(expected)
    return sorted(p.name for p in out.glob("*__group_*.yaml") if p.name not in current)


def _run(args: argparse.Namespace, connect=_connect_source) -> int:
    thresholds = _thresholds(args.size_thresholds_gb)
    table_types = (
        parse_comma_delimited_enums(args.table_types, TableType, "--table-types")
        if args.table_types
        else None
    )
    template_path = Path(args.template)
    loaded = ConfigLoader.load_from_file(
        config_path=template_path,
        target_catalog_override=args.target_catalogs,
        target_schemas_override=args.target_schemas,
        target_tables_override=args.target_tables,
        schema_table_filter_expression_override=args.schema_table_filter_expression,
        table_types_override=table_types,
        environment_name=args.environment,
        env_path=args.env_path,
    )
    if not loaded.target_catalogs:
        raise ConfigurationError(
            "no target catalogs: pass --target-catalogs or set target_catalogs in the template"
        )

    raw = yaml.safe_load(template_path.read_text(encoding="utf-8")) or {}
    if table_types is not None:
        raw["table_types"] = [t.value for t in table_types]

    options = PlanOptions(
        max_group_bytes=int(args.max_group_size_gb * GB),
        max_group_tables=args.max_group_tables,
        buckets=tuple(make_size_buckets(thresholds)),
        max_workers_cap=args.max_workers_cap,
        skip_size_probe=args.skip_size_probe,
    )
    probe = not args.skip_size_probe

    spark = connect(args, loaded)
    groups: List[PlannedGroup] = []
    unsized: List[str] = []
    for catalog in loaded.target_catalogs:
        tmpl_catalog = template_catalog(raw, catalog.catalog_name)
        explicit_source = (tmpl_catalog.get("replication_config") or {}).get(
            "source_catalog"
        ) or (raw.get("replication_config") or {}).get("source_catalog")
        source = source_catalog_name(catalog.catalog_name, explicit_source)
        _say(f"profiling {source} (target catalog {catalog.catalog_name}) ...")
        tables = profile_catalog(
            spark,
            source,
            catalog,
            probe=probe,
            probe_workers=args.probe_workers,
            logger=_logger,
        )
        _say(f"  {len(tables)} table(s) in scope")
        if probe:
            unsized += [
                f"{t.catalog}.{t.schema}.{t.table}"
                for t in tables
                if t.size_bytes is None and not t.is_view
            ]
        base_timeout = (
            catalog.concurrency.timeout_seconds if catalog.concurrency else 1800
        )
        groups += plan_catalog(tables, options, base_timeout_seconds=base_timeout)

    # Validate every group before writing anything: one bad group writes nothing.
    documents: Dict[str, Tuple[PlannedGroup, str]] = {}
    for group in groups:
        doc = build_group_document(raw, group)
        try:
            validate_group_document(doc, template_path, args.environment, args.env_path)
        except ConfigurationError as e:
            raise ConfigurationError(
                f"generated group {group.file_name} is invalid: {e}"
            ) from e
        documents[group.file_name] = (group, dump_group_yaml(doc))

    report = SummaryReport(
        template=str(template_path),
        generated_at=datetime.now(timezone.utc),
        probe_enabled=probe,
        groups=groups,
        caps={
            "max_group_size_gb": args.max_group_size_gb,
            "max_group_tables": args.max_group_tables,
            "max_workers_cap": args.max_workers_cap,
            "size_thresholds_gb": ",".join(str(x) for x in thresholds),
        },
        unsized=unsized,
        dry_run=args.dry_run,
    )
    markdown = render_summary_markdown(report)

    if args.dry_run:
        print(markdown)
        _say(f"dry run: {len(groups)} group(s) planned, nothing written")
        return 0

    out = Path(args.output_dir)
    stale = _stale_group_files(out, list(documents))
    if stale:
        _say(
            f"warning: {len(stale)} group file(s) in {out} were not produced by this run: {', '.join(stale)}"
        )
    out.mkdir(parents=True, exist_ok=True)
    for file_name, (_, text) in documents.items():
        (out / file_name).write_text(text, encoding="utf-8")
    (out / SUMMARY_MD).write_text(markdown, encoding="utf-8")
    (out / SUMMARY_CSV).write_text(render_summary_csv(report), encoding="utf-8")
    written = [out / f for f in documents] + [out / SUMMARY_MD, out / SUMMARY_CSV]
    if args.emit_job_yaml:
        job_groups = [(g, _relative(out / g.file_name)) for g in groups]
        (out / JOB_FILE_NAME).write_text(
            render_job_yaml(
                "data_replication_generated", job_groups, sequential=args.job_sequential
            ),
            encoding="utf-8",
        )
        written.append(out / JOB_FILE_NAME)

    print(markdown)
    _say(f"wrote {len(written)} file(s) to {out}")
    return 0


def run(argv: Optional[Sequence[str]] = None, connect=_connect_source) -> int:
    """Entry point for ``data-replicator generate-config ...``. Returns an exit code."""
    argv = sys.argv[2:] if argv is None else list(argv)
    try:
        args = parse_args(argv)
    except SystemExit as e:  # argparse already printed usage
        return int(e.code or 0)
    except ValueError as e:
        print(f"Argument validation error: {e}", file=sys.stderr)
        return 1
    try:
        return _run(args, connect=connect)
    except ConfigurationError as e:
        print(f"Configuration error: {e}", file=sys.stderr)
        return 1
    except ValueError as e:
        print(f"Argument validation error: {e}", file=sys.stderr)
        return 1
