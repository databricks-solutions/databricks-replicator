"""Read-only source profiling for generate-config.

Scope comes from the same catalog-level expression the replicator uses
(``data_replication.scope``), evaluated once against ``information_schema.tables``.
Sizes come from the reusable #42 probe (``size_probe.probe_table_sizes``), which
runs DESCRIBE DETAIL per table in parallel. Views have no data, so they are not
probed.
"""

from __future__ import annotations

import logging
from typing import List, Optional, Tuple

from data_replication.config.models import TargetCatalogConfig, UCObjectType
from data_replication.generate_config.plan import VIEW_TYPE, ProfiledTable
from data_replication.scope import (
    build_schema_table_filter_expression,
    table_type_filter_expression,
)
from data_replication.size_probe import probe_table_sizes
from data_replication.sql_utils import quote_identifier

# Operation name for scope SQL. Only "replication"/"reconciliation" map external
# tables onto shared-catalog MANAGED; profiling the source needs the exact types.
PROFILE_OPERATION = "profile"

# Internal tables, excluded the same way as DatabricksOperations.get_schema_tables_by_filter.
_INTERNAL_TABLE_FILTER = (
    "table_name not like '__materialization_mat%' and table_name not like 'event_log_%'"
)


def source_catalog_name(
    catalog_name: str, template_source: Optional[str] = None
) -> str:
    """The source-workspace catalog a target catalog replicates from.

    Shares are named from the source catalog (``<catalog>_to_<target>_share``), so
    the default is the catalog's own name. Only an explicit ``source_catalog`` in
    the template overrides it. The model's derived ``source_catalog`` names the
    target-side shared catalog, so it is not used here.
    """
    return template_source or catalog_name


# Table types a catalog-level uc_object_types list selects, as in
# BaseProvider._get_tables. Grant and tag types apply to every table kind.
_UC_TABLE_TYPES = {
    UCObjectType.TABLE_COMMENT: {"managed", "external", "view"},
    UCObjectType.TABLE: {"managed", "external"},
    UCObjectType.VIEW: {"view"},
    UCObjectType.MATERIALIZED_VIEW: {"materialized_view"},
    UCObjectType.STREAMING_TABLE: {"streaming_table"},
}
_ALL_TABLE_KINDS = {
    "managed",
    "external",
    "view",
    "materialized_view",
    "streaming_table",
}
_UC_TABLE_WIDENERS = {
    UCObjectType.TABLE_GRANT,
    UCObjectType.TABLE_TAG,
    UCObjectType.COLUMN_TAG,
    UCObjectType.COLUMN_COMMENT,
}


def uc_table_types(uc_object_types) -> Optional[set]:
    """Table kinds selected by a catalog's uc_object_types, or None for no narrowing."""
    if not uc_object_types:
        return None
    selected = set()
    for uc_type in uc_object_types:
        selected |= _UC_TABLE_TYPES.get(uc_type, set())
        if uc_type in _UC_TABLE_WIDENERS:
            selected |= _ALL_TABLE_KINDS
    return selected or None


def _without_table_types(catalog_config: TargetCatalogConfig) -> TargetCatalogConfig:
    """A copy whose catalog and schema table_types are cleared (uc_object_types wins)."""
    effective = catalog_config.model_copy(deep=True)
    effective.table_types = None
    for schema in effective.target_schemas or []:
        schema.table_types = None
    return effective


def scope_expression(catalog_config: TargetCatalogConfig) -> Optional[str]:
    """WHERE expression (without the WHERE keyword) for the catalog's scope.

    Mirrors BaseProvider._get_tables: a non-empty uc_object_types replaces
    table_types. The exception is the catalog-level schema_table_filter_expression
    route, where the replicator builds the table list with table_types first and
    then applies uc_object_types, so both apply (intersection).
    """
    uc_kinds = uc_table_types(catalog_config.uc_object_types)
    route = bool(catalog_config.schema_table_filter_expression)
    config = catalog_config
    if uc_kinds is not None and not route:
        config = _without_table_types(catalog_config)
    expression = build_schema_table_filter_expression(config, PROFILE_OPERATION)
    if expression is None and config.table_types:
        # No schema-level expression: filter the catalog table types here.
        expression = table_type_filter_expression(config.table_types, PROFILE_OPERATION)
    if uc_kinds is not None:
        quoted = ", ".join(f"'{k.upper()}'" for k in sorted(uc_kinds))
        uc_filter = f"table_type IN ({quoted})"
        expression = f"({expression}) and {uc_filter}" if expression else uc_filter
    return expression


def list_catalog_tables(
    spark, source_catalog: str, catalog_config: TargetCatalogConfig
) -> List[Tuple[str, str, str]]:
    """(schema, table, table_type) for every table in scope on the source.

    One information_schema query per catalog. Table types are lower-cased.
    """
    clauses = ["table_schema <> 'information_schema'", _INTERNAL_TABLE_FILTER]
    expression = scope_expression(catalog_config)
    if expression:
        clauses.append(f"({expression})")
    where = " and ".join(clauses)
    query = (
        "SELECT table_schema, table_name, table_type "
        f"FROM {quote_identifier(source_catalog)}.information_schema.tables "
        f"WHERE {where}"
    )
    rows = spark.sql(query).collect()
    return [(row[0], row[1], str(row[2]).lower()) for row in rows]


def profile_catalog(
    spark,
    source_catalog: str,
    catalog_config: TargetCatalogConfig,
    *,
    probe: bool = True,
    probe_workers: int = 8,
    logger: Optional[logging.Logger] = None,
) -> List[ProfiledTable]:
    """Profile the tables in scope for one target catalog.

    With ``probe`` False, no DESCRIBE DETAIL runs and every size is unknown.
    """
    target = catalog_config.catalog_name
    listed = list_catalog_tables(spark, source_catalog, catalog_config)
    sizes = {}
    if probe:
        names = [
            f"{source_catalog}.{schema}.{table}"
            for schema, table, ttype in listed
            if ttype != VIEW_TYPE
        ]
        sizes = probe_table_sizes(
            spark,
            names,
            max_workers=probe_workers,
            logger=logger,
        )

    profiled = []
    for schema, table, ttype in listed:
        info = sizes.get(f"{source_catalog}.{schema}.{table}")
        size = info.size_bytes if info is not None and info.ok else None
        files = info.num_files if info is not None and info.ok else None
        profiled.append(
            ProfiledTable(
                catalog=target,
                schema=schema,
                table=table,
                table_type=ttype,
                size_bytes=size,
                num_files=files,
            )
        )
    return profiled
