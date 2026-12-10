"""Catalog-level table scoping as SQL, shared by replication and profiling.

Pure functions over a ``TargetCatalogConfig``. ``BaseProvider`` delegates to
them, and ``generate-config`` uses the same expression to decide which tables a
catalog covers, so a generated group and a real run agree on scope.
"""

from typing import List, Optional

from data_replication.config.models import TableType, TargetCatalogConfig
from data_replication.utils import recursive_substitute

# Operation names that map table types onto shared-catalog table types.
_SHARED_CATALOG_OPERATIONS = ("replication", "reconciliation")


def adjust_table_types(table_types: List[TableType], operation: str) -> List[TableType]:
    """Adjust table types for replication/reconciliation operations."""
    adjusted_table_types = table_types.copy()
    # Add MANAGED table type when EXTERNAL is specified for replication/reconciliation as external tables are shown as MANAGED in shared catalogs
    if (
        adjusted_table_types
        and operation in _SHARED_CATALOG_OPERATIONS
        and TableType.EXTERNAL in adjusted_table_types
        and TableType.MANAGED not in adjusted_table_types
    ):
        adjusted_table_types.append(TableType.MANAGED)

    return adjusted_table_types


def table_type_filter_expression(
    table_types: List[TableType], operation: str
) -> Optional[str]:
    """Construct table type filter expression from table types."""
    if table_types and len(table_types) > 0:
        table_types = adjust_table_types(table_types, operation)
        table_type_filters = [
            f"table_type = '{table_type.value.upper()}'" for table_type in table_types
        ]
        table_type_filter_expr = " or ".join(table_type_filters)
        return table_type_filter_expr
    return None


def build_schema_table_filter_expression(
    catalog_config: TargetCatalogConfig, operation: str
) -> Optional[str]:
    """Build the information_schema.tables WHERE expression for a catalog.

    Covers ``target_schemas`` (with per-schema tables, exclude_tables,
    table_filter_expression and table_types), ``exclude_schemas``, and the
    catalog-level ``schema_table_filter_expression``. Returns None when nothing
    is configured.
    """
    if catalog_config.target_schemas:
        schema_table_filters = []
        for schema in catalog_config.target_schemas:
            schema_name = schema.schema_name
            schema = recursive_substitute(schema, schema_name, "{{schema_name}}")
            if schema.tables:
                table_names = [
                    f"table_name = '{table.table_name}'" for table in schema.tables
                ]
                table_filter_expr = " or ".join(table_names)
                schema_table_filter = (
                    f"(table_schema = '{schema_name}' and ({table_filter_expr}))"
                )
            elif schema.exclude_tables:
                table_names = [
                    f"table_name != '{table.table_name}'"
                    for table in schema.exclude_tables
                ]
                table_filter_expr = " and ".join(table_names)
                schema_table_filter = (
                    f"(table_schema = '{schema_name}' and ({table_filter_expr}))"
                )
            elif schema.table_filter_expression:
                schema_table_filter = f"(table_schema = '{schema_name}' and ({schema.table_filter_expression}))"
            else:
                schema_table_filter = f"(table_schema = '{schema_name}')"

            table_type_filter_expr = None
            table_types = []

            if schema.table_types and len(schema.table_types) > 0:
                table_types = schema.table_types
            elif catalog_config.table_types and len(catalog_config.table_types) > 0:
                table_types = catalog_config.table_types
            # Add MANAGED table type when EXTERNAL is specified for replication/reconciliation as external tables are shown as MANAGED in shared catalogs
            table_type_filter_expr = table_type_filter_expression(
                table_types, operation
            )
            if table_type_filter_expr:
                schema_table_filter = (
                    f"({schema_table_filter} and ({table_type_filter_expr}))"
                )
            schema_table_filters.append(schema_table_filter)
        schema_table_filter_expression = " or ".join(schema_table_filters)
        return schema_table_filter_expression

    if catalog_config.exclude_schemas:
        schema_names = [
            f"table_schema != '{schema.schema_name}'"
            for schema in catalog_config.exclude_schemas
        ]
        schema_table_filter_expression = " and ".join(schema_names)
        return schema_table_filter_expression

    # Nothing configured (e.g. reconciliation sampling alone): no filter.
    schema_table_filter_expression = None
    if catalog_config.schema_table_filter_expression:
        # add table type filters to schema_table_filter_expression
        table_types = []
        table_type_filter_expr = None
        if catalog_config.table_types and len(catalog_config.table_types) > 0:
            table_types = catalog_config.table_types

        # Add MANAGED table type when EXTERNAL is specified for replication/reconciliation as external tables are shown as MANAGED in shared catalogs
        schema_table_filter_expression = catalog_config.schema_table_filter_expression
        table_type_filter_expr = table_type_filter_expression(table_types, operation)
        if table_type_filter_expr:
            schema_table_filter_expression = f"({catalog_config.schema_table_filter_expression} and ({table_type_filter_expr}))"
    return schema_table_filter_expression
