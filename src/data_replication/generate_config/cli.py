"""``data-replicator generate-config``: profile the source and write one validated
replication config per group, plus a Markdown/CSV summary.

Dispatched from ``cli/main.py`` before the main argparse parser, so the existing
``data-replicator <config.yaml> ...`` interface is unchanged.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import shutil
import sys
import tempfile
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
    schema_settings_from,
    table_narrowing,
    template_catalog,
    validate_group_document,
)

DEFAULT_OUTPUT_DIR = "configs/generated"
# Catalog names become file-name prefixes, so only characters safe in file names.
CATALOG_NAME_RE = re.compile(r"[A-Za-z0-9_-]+")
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
        "--clean",
        action="store_true",
        help=(
            "remove previous generated group files (<catalog>__group_NN_<kind>.yaml) for the "
            f"catalogs in this run, and a previous {JOB_FILE_NAME} when not emitting one"
        ),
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


def _bundle_path(path: Path) -> str:
    """A path relative to the bundle root (the working directory), for DAB job
    parameters. Warns when the path escapes the root, because the job task
    would not find the file from the bundle."""
    root = Path.cwd()
    try:
        rel = Path(os.path.relpath(path, root)).as_posix()
    except ValueError:  # different drive on Windows
        rel = path.as_posix()
    if rel == ".." or rel.startswith("../"):
        _say(
            f"warning: {path} is outside the bundle root ({root}); "
            f"job parameter '{rel}' will not resolve from the bundle"
        )
    return rel


def _write_text(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")


def _stale_group_files(
    out: Path, catalogs: Sequence[str], expected: Sequence[str]
) -> List[str]:
    """Previous group files of these catalogs that this run did not produce.

    Matched per catalog, so another catalog's files in the same directory are left
    alone, and any group index width is recognised.
    """
    if not out.is_dir():
        return []
    current = set(expected)
    patterns = [
        re.compile(rf"{re.escape(c)}__group_\d{{2,}}_(standard|streaming|xl)\.yaml")
        for c in catalogs
    ]
    return sorted(
        p.name
        for p in out.iterdir()
        if p.is_file()
        and p.name not in current
        and any(pat.fullmatch(p.name) for pat in patterns)
    )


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
    for catalog in loaded.target_catalogs:
        if not CATALOG_NAME_RE.fullmatch(catalog.catalog_name):
            raise ConfigurationError(
                f"catalog name {catalog.catalog_name!r} cannot be used in generated file "
                "names; use only letters, digits, '_' and '-'"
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
    narrowing = {}
    settings = {}
    for catalog in loaded.target_catalogs:
        narrowing[catalog.catalog_name] = table_narrowing(catalog)
        settings[catalog.catalog_name] = schema_settings_from(catalog)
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
        doc = build_group_document(
            raw,
            group,
            narrowing=narrowing[group.catalog],
            schema_settings=settings[group.catalog],
        )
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
    catalog_names = [c.catalog_name for c in loaded.target_catalogs]
    stale = _stale_group_files(out, catalog_names, list(documents))
    stale_job = (
        args.clean and not args.emit_job_yaml and (out / JOB_FILE_NAME).is_file()
    )

    extra: List[str] = []
    if args.environment:
        extra += ["--environment", args.environment]
    if args.env_path:
        extra += [
            "--env-path",
            f"${{workspace.file_path}}/{_bundle_path(Path(args.env_path).resolve())}",
        ]

    # Stage every file inside the output directory (same filesystem, so os.replace
    # is an atomic rename), then move them in. A failure while staging or moving
    # leaves the previous set's files in place; stale files are removed last.
    out.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".generate-config-", dir=out))
    try:
        written: List[str] = []
        for file_name, (_, text) in documents.items():
            _write_text(staging / file_name, text)
            written.append(file_name)
        _write_text(staging / SUMMARY_MD, markdown)
        _write_text(staging / SUMMARY_CSV, render_summary_csv(report))
        written += [SUMMARY_MD, SUMMARY_CSV]
        if args.emit_job_yaml:
            job_groups = [(g, _bundle_path(out / g.file_name)) for g in groups]
            _write_text(
                staging / JOB_FILE_NAME,
                render_job_yaml(
                    "data_replication_generated",
                    job_groups,
                    sequential=args.job_sequential,
                    extra_args=extra,
                ),
            )
            written.append(JOB_FILE_NAME)

        for name in written:
            os.replace(staging / name, out / name)
    finally:
        shutil.rmtree(staging, ignore_errors=True)

    if args.clean:
        for name in stale:
            (out / name).unlink(missing_ok=True)
        if stale_job:
            (out / JOB_FILE_NAME).unlink(missing_ok=True)

    if stale and not args.clean:
        _say(
            f"warning: {len(stale)} group file(s) in {out} were not produced by this run "
            f"(kept; pass --clean to remove): {', '.join(stale)}"
        )
    print(markdown)
    _say(f"wrote {len(written)} file(s) to {out}")
    if args.clean and stale:
        _say(f"removed {len(stale)} previous group file(s)")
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
