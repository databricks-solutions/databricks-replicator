"""
Replication provider implementation for data replication system.

This module handles replication operations with support for deep clone,
streaming tables, materialized views, and intermediate catalogs.
"""

import re
from copy import deepcopy
from datetime import datetime, timezone
from time import sleep
from typing import Dict, List, Optional, Tuple

from databricks.sdk.service.catalog import VolumeType
from databricks.sdk.service.sql import (
    Disposition,
    ExecuteStatementRequestOnWaitTimeout,
    StatementState,
)

from data_replication.databricks_operations import DatabricksOperations
from data_replication.function_ddl import (
    UnsupportedFunctionError,
    build_create_function_ddl,
)

# from delta.tables import DeltaTable
from ..config.models import (
    PredictiveOptimizationCheck,
    ReplicationConfig,
    RetryConfig,
    RunResult,
    SchemaConfig,
    StreamingTableDmlConfig,
    StreamingTableDmlSource,
    StreamingTableReplicationMode,
    TableConfig,
    TableType,
    UCObjectType,
    VolumeConfig,
)
from ..constants import (
    DICT_FOR_CREATION_VOLUME,
    DICT_FOR_UPDATE_VOLUME,
    PO_ENABLED_ON_TARGET,
    SKIP_PROCESSED_TABLES,
)
from ..exceptions import ReplicationError, TableNotFoundError
from ..sql_utils import (
    quote_identifier,
    quote_string,
    rewrite_catalog_references,
    strip_inline_masks_and_row_filters,
    strip_unreplayable_tblproperties,
)
from ..streaming_table_dml import (
    build_delete_sql,
    build_insert_sql,
    build_nonempty_probe_sql,
    build_probe_sql,
    build_stage_sql,
    column_type_problems,
    columns_match,
)
from ..utils import (
    create_spark_session,
    create_workspace_client,
    filter_common_maps,
    get_workspace_url_from_host,
    map_cloud_url,
    merge_maps,
    merge_models_recursive,
    recursive_substitute,
    replace_cloud_url,
    retry_with_logging,
    validate_spark_session,
)
from .base_provider import BaseProvider


class ReplicationProvider(BaseProvider):
    """Provider for uc and data replication operations using deep clone and autoloader."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.source_spark = None
        self.source_dbops = None
        self.target_spark = None
        self.target_dbops = None
        self.target_workspace_client = create_workspace_client(
            host=self.target_databricks_config.host,
            secret_config=self.target_databricks_config.token,
            workspace_client=self.workspace_client,
            auth_type=self.target_databricks_config.auth_type,
        )
        # set target spark and dbops to current spark and dbops
        self.target_spark = self.spark
        self.target_dbops = DatabricksOperations(
            self.target_spark, self.logger, self.target_workspace_client
        )
        self.db_ops = self.target_dbops
        # default driving spark is target spark. Create source spark for uc replication or if create_shared_catalog is True but provider_name and source_databricks_connect_config.sharing_identifier is not provided
        if (
            self.catalog_config.uc_object_types
            and len(self.catalog_config.uc_object_types) > 0
        ) or (
            self.catalog_config.replication_config
            and (
                self.catalog_config.replication_config.create_shared_catalog
                or self.catalog_config.replication_config.create_dpm_backing_table_shared_catalog
                or self.catalog_config.replication_config.create_backup_shared_catalog
            )
            and not self.catalog_config.replication_config.provider_name
            and not self.source_databricks_config.sharing_identifier
        ):
            source_host = self.source_databricks_config.host
            source_auth_type = self.source_databricks_config.auth_type
            source_secret_config = self.source_databricks_config.token
            source_cluster_id = self.source_databricks_config.cluster_id
            self.logger.info(
                f"Creating source spark session for replication from host: {source_host}"
            )
            self.source_spark = create_spark_session(
                host=source_host,
                secret_config=source_secret_config,
                cluster_id=source_cluster_id,
                workspace_client=self.workspace_client,
                auth_type=source_auth_type,
            )
            validate_spark_session(
                self.source_spark, get_workspace_url_from_host(source_host)
            )
            self.source_workspace_client = create_workspace_client(
                host=self.source_databricks_config.host,
                secret_config=self.source_databricks_config.token,
                workspace_client=self.workspace_client,
                auth_type=self.source_databricks_config.auth_type,
            )
            self.source_dbops = DatabricksOperations(
                self.source_spark, self.logger, self.source_workspace_client
            )

        # for uc replication, set default driving spark to source spark and dbops to source dbops. Create separate target spark and dbops.
        if (
            self.catalog_config.uc_object_types
            and len(self.catalog_config.uc_object_types) > 0
        ):
            # set target spark and dbops to current spark and dbops
            self.spark = self.source_spark
            self.db_ops = self.source_dbops

    def get_operation_name(self) -> str:
        """Get the name of the operation for logging purposes."""
        return "replication"

    def is_operation_enabled(self) -> bool:
        """Check if the replication operation is enabled in the configuration."""
        return (
            self.catalog_config.replication_config
            and self.catalog_config.replication_config.enabled
        )

    def setup_operation_catalogs(self) -> str:
        """Setup replication-specific catalogs."""
        replication_config = self.catalog_config.replication_config
        if not self.catalog_config.uc_object_types:
            # Create target catalog if needed
            if replication_config.create_target_catalog:
                self.logger.info(
                    f"""Creating target catalog: {self.catalog_config.catalog_name} at location: {replication_config.target_catalog_location}"""
                )
                self.db_ops.create_catalog_if_not_exists(
                    self.catalog_config.catalog_name,
                    replication_config.target_catalog_location,
                )
            # Create intermediate catalog if needed
            if (
                replication_config.create_intermediate_catalog
                and replication_config.intermediate_catalog
            ):
                self.logger.info(
                    f"""Creating intermediate catalog: {replication_config.intermediate_catalog} at location: {replication_config.intermediate_catalog_location}"""
                )
                self.db_ops.create_catalog_if_not_exists(
                    replication_config.intermediate_catalog,
                    replication_config.intermediate_catalog_location,
                )

            # Create shared catalog from share if needed
            if (
                replication_config.create_shared_catalog
                or replication_config.create_dpm_backing_table_shared_catalog
                or replication_config.create_backup_shared_catalog
            ):
                if replication_config.provider_name:
                    provider_name = replication_config.provider_name
                else:
                    sharing_identifier = (
                        self.source_databricks_config.sharing_identifier
                    )
                    if not sharing_identifier:
                        sharing_identifier = self.source_dbops.get_metastore_id()
                    provider_name = self.db_ops.get_provider_name(sharing_identifier)
                if replication_config.create_shared_catalog:
                    self.logger.info(
                        f"""Creating source catalog from: {replication_config.source_catalog} using share name: {replication_config.share_name}"""
                    )
                    self.db_ops.create_catalog_using_share_if_not_exists(
                        replication_config.source_catalog,
                        provider_name,
                        replication_config.share_name,
                    )
                if replication_config.create_backup_shared_catalog:
                    self.logger.info(
                        f"""Creating backup catalog from share: {replication_config.backup_catalog} using share name: {replication_config.backup_share_name}"""
                    )
                    if replication_config.backup_catalog:
                        self.db_ops.create_catalog_using_share_if_not_exists(
                            replication_config.backup_catalog,
                            provider_name,
                            replication_config.backup_share_name,
                        )
                if replication_config.create_dpm_backing_table_shared_catalog:
                    self.logger.info(
                        f"""Creating DPM backing table catalog from: {replication_config.dpm_backing_table_catalog} using share name: {replication_config.dpm_backing_table_share_name}"""
                    )
                    self.db_ops.create_catalog_using_share_if_not_exists(
                        replication_config.dpm_backing_table_catalog,
                        provider_name,
                        replication_config.dpm_backing_table_share_name,
                    )

            if replication_config.volume_config:
                # create file ingestion logging table if not exists
                self._create_file_ingestion_logging_table(
                    replication_config.volume_config
                )

        return replication_config.source_catalog

    def process_schema(
        self,
        schema_config: SchemaConfig,
    ):
        """Override to add replication-specific schema setup."""
        replication_config = schema_config.replication_config
        if not self.catalog_config.uc_object_types:
            # Create intermediate schema if needed
            if replication_config.intermediate_catalog:
                self.db_ops.create_schema_if_not_exists(
                    replication_config.intermediate_catalog, schema_config.schema_name
                )

            # Create target schema if needed
            self.db_ops.create_schema_if_not_exists(
                self.catalog_config.catalog_name, schema_config.schema_name
            )

        return super().process_schema(schema_config)

    def process_table(
        self,
        schema_config: SchemaConfig,
        table_config: TableConfig,
    ) -> List[RunResult]:
        """Process a single table for replication."""
        results = []
        schema_name = schema_config.schema_name
        # Substitute table name in table config
        table_config = recursive_substitute(
            table_config, table_config.table_name, "{{table_name}}"
        )
        if schema_config.table_types and len(schema_config.table_types) > 0:
            result = self._replicate_table(schema_name, table_config)
            results.extend(result)

        if self.catalog_config.uc_object_types:
            table_name = table_config.table_name
            replication_config = table_config.replication_config
            source_catalog = replication_config.source_catalog
            source_table = f"`{source_catalog}`.`{schema_name}`.`{table_name}`"

            # Check if source table exists
            if not self.spark.catalog.tableExists(source_table):
                raise TableNotFoundError(f"Source table does not exist: {source_table}")
            # Get source table type to determine replication strategy
            source_table_type = self.db_ops.get_table_type(source_table)
            if (
                UCObjectType.TABLE in self.catalog_config.uc_object_types
                or UCObjectType.VIEW in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            ) and source_table_type.upper() in ["MANAGED", "EXTERNAL", "VIEW"]:
                result = self._uc_replicate_ddl(
                    schema_name,
                    table_config,
                )
                results.extend(result)
            if (
                UCObjectType.MATERIALIZED_VIEW in self.catalog_config.uc_object_types
                or UCObjectType.STREAMING_TABLE in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            ) and source_table_type.upper() in ["STREAMING_TABLE", "MATERIALIZED_VIEW"]:
                result = self._uc_replicate_sql_st_mv(
                    schema_name,
                    table_config,
                )
                results.extend(result)
            if (
                UCObjectType.TABLE_COMMENT in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            ):
                result = self._uc_replicate_table_comments(
                    schema_name,
                    table_config,
                )
                results.extend(result)
            if (
                UCObjectType.TABLE_TAG in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            ):
                result = self._uc_replicate_table_tags(
                    schema_name,
                    table_config,
                )
                results.extend(result)
            if (
                UCObjectType.TABLE_GRANT in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            ):
                result = self._uc_replicate_table_grants(
                    schema_name,
                    table_config,
                )
                results.extend(result)
            if (
                UCObjectType.COLUMN_COMMENT in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            ):
                result = self._uc_replicate_column_comments(
                    schema_name,
                    table_config,
                )
                results.extend(result)
            if (
                UCObjectType.COLUMN_TAG in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            ):
                result = self._uc_replicate_column_tags(
                    schema_name,
                    table_config,
                )
                results.extend(result)

        if results:
            self.audit_logger.log_results(results)
        return results

    def process_volume(
        self, schema_config: SchemaConfig, volume_config: str
    ) -> List[RunResult]:
        """Process a single volume for replication."""
        results = []
        schema_name = schema_config.schema_name
        # Check for volume metadata replication
        if (
            self.catalog_config.uc_object_types
            and len(self.catalog_config.uc_object_types) > 0
            and (
                UCObjectType.VOLUME in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            )
        ):
            result = self._uc_replicate_volume(schema_name, volume_config)
            results.extend(result)
        # Check for volume tag replication
        if (
            self.catalog_config.uc_object_types
            and len(self.catalog_config.uc_object_types) > 0
            and (
                UCObjectType.VOLUME_TAG in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            )
        ):
            result = self._uc_replicate_volume_tags(
                schema_name,
                volume_config,
            )
            results.extend(result)
        # Check for volume grant replication
        if (
            self.catalog_config.uc_object_types
            and len(self.catalog_config.uc_object_types) > 0
            and (
                UCObjectType.VOLUME_GRANT in self.catalog_config.uc_object_types
                or UCObjectType.ALL in self.catalog_config.uc_object_types
            )
        ):
            result = self._uc_replicate_volume_grants(
                schema_name,
                volume_config,
            )
            results.extend(result)
        # Check for volume replication first
        if (
            self.catalog_config.volume_types
            and len(self.catalog_config.volume_types) > 0
        ):
            result = self._replicate_volume_files(schema_name, volume_config)
            results.extend(result)
        if results:
            self.audit_logger.log_results(results)
        return results

    def _target_is_streaming_table(self, target_table: str) -> bool:
        """True when the target exists and is a streaming table (target side only)."""
        if not self.spark.catalog.tableExists(target_table):
            return False
        return (
            str(self.db_ops.get_table_type(target_table)).upper() == "STREAMING_TABLE"
        )

    def _effective_replication_config(self, schema_config, table_config=None):
        """Replication config after catalog, schema and (optionally) table merges."""
        merged = merge_models_recursive(deepcopy(self.catalog_config), schema_config)
        if table_config is not None:
            merged = merge_models_recursive(deepcopy(schema_config), table_config)
        return merged.replication_config

    def _is_handled(self, schema_name: str, table_name: str) -> bool:
        """Tables already processed in this run or shared are skipped, as in discovery."""
        catalog = self.catalog_config.catalog_name
        if SKIP_PROCESSED_TABLES and (
            f"{schema_name}.{table_name}" in self.processed_objects
            or f"{catalog}.{schema_name}.{table_name}" in self.completed_objects
        ):
            return True
        return f"{self.catalog_name}.{schema_name}.{table_name}" in self.shared_tables

    def _get_tables(self, schema_config, table_list):
        """
        Discover tables; replayed (source: intermediate) streaming tables skip the shared catalog.

        A replay reads only the intermediate copy, so a configured replayed table whose
        target is a streaming table is kept without the shared-catalog type filter. Other
        replayed tables go through normal discovery, but a source that is not visible
        raises (loud failure of the schema) instead of being dropped silently. Metadata
        (uc_object_types) runs keep the base discovery unchanged.
        """
        if not table_list or self.catalog_config.uc_object_types:
            return super()._get_tables(schema_config, table_list)
        schema_name = schema_config.schema_name
        excluded = {t.table_name for t in (schema_config.exclude_tables or [])}
        replay, shared = [], []
        for table_config in table_list:
            cfg = self._effective_replication_config(schema_config, table_config)
            if cfg is not None and self._replays_from_intermediate(cfg):
                replay.append((table_config, cfg))
            else:
                shared.append(table_config)
        if not replay:
            return super()._get_tables(schema_config, table_list)

        kept_replay = []
        for table_config, cfg in replay:
            name = table_config.table_name
            if name in excluded or self._is_handled(schema_name, name):
                continue
            target = f"`{self.catalog_config.catalog_name}`.`{schema_name}`.`{name}`"
            if self._target_is_streaming_table(target):
                kept_replay.append(table_config)
                continue
            # Not a streaming table target: normal path, which needs the source.
            source = f"`{cfg.source_catalog}`.`{schema_name}`.`{name}`"
            if not self.spark.catalog.tableExists(source):
                raise TableNotFoundError(
                    f"Replay source {source} is not visible and target {target} is not "
                    "a streaming table, so the table cannot be replicated"
                )
            shared.append(table_config)

        kept = super()._get_tables(schema_config, shared) if shared else []
        return kept + kept_replay

    def _get_schemas(self):
        """
        Explicit schemas whose effective config replays from the intermediate copy are
        kept without a shared-catalog check, so a missing or revoked share cannot drop
        them silently. Their tables are then reported per table.
        """
        schemas = self.catalog_config.target_schemas
        if not schemas:
            return super()._get_schemas()
        excluded = {s.schema_name for s in (self.catalog_config.exclude_schemas or [])}
        replay_names = {
            s.schema_name
            for s in schemas
            if self._replays_from_intermediate(self._effective_replication_config(s))
        }
        if not replay_names:
            return super()._get_schemas()
        others = [s for s in schemas if s.schema_name not in replay_names]
        checked = {}
        if others:
            saved = self.catalog_config.target_schemas
            try:
                self.catalog_config.target_schemas = others
                checked = {c.schema_name: c for c in super()._get_schemas()}
            finally:
                self.catalog_config.target_schemas = saved
        result = []
        for schema in schemas:
            if schema.schema_name in excluded:
                continue
            if schema.schema_name in replay_names:
                result.append(schema)
            elif schema.schema_name in checked:
                result.append(checked[schema.schema_name])
        return result

    def _replicate_table(
        self,
        schema_name: str,
        table_config: TableConfig,
    ) -> RunResult:
        """
        Replicate a single table using deep clone.

        Args:
            schema_config: SchemaConfig object for the schema
            table_config: TableConfig object for the table to replicate

        Returns:
            RunResult object for the replication operation
        """
        start_time = datetime.now(timezone.utc)
        table_name = table_config.table_name
        replication_config = table_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        source_table = f"`{source_catalog}`.`{schema_name}`.`{table_name}`"
        target_table = f"`{target_catalog}`.`{schema_name}`.`{table_name}`"

        step1_query = None
        step2_query = None
        dlt_flag = None
        dlt_type = None
        attempt = 1
        max_attempts = table_config.retry.max_attempts
        retry = table_config.retry
        actual_target_table = target_table
        source_table_type = None
        po_details = None

        try:
            # Replay from the intermediate copy never reads the shared source, so it is
            # routed before any check on the shared table (the source may be gone).
            if self._replays_from_intermediate(
                replication_config
            ) and self._target_is_streaming_table(target_table):
                return self._replicate_streaming_table_dml(
                    schema_name, table_config, source_table, target_table, start_time
                )
            # Check if source table exists
            if not self.spark.catalog.tableExists(source_table):
                raise TableNotFoundError(f"Source table does not exist: {source_table}")

            # Get source table type to determine replication strategy
            source_table_type = self.db_ops.get_table_type(source_table)
            if self._uses_streaming_table_dml(source_table_type, replication_config):
                return self._replicate_streaming_table_dml(
                    schema_name, table_config, source_table, target_table, start_time
                )
            if source_table_type.upper() == "STREAMING_TABLE":
                table_exists = False
                # For streaming tables, check if DPM backing table catalog is specified and use it as source if the table exists there
                if replication_config.dpm_backing_table_catalog:
                    source_table = f"`{replication_config.dpm_backing_table_catalog}`.`{schema_name}`.`{table_name}`"
                    self.db_ops.refresh_table_metadata(source_table)
                    table_exists = self.spark.catalog.tableExists(source_table)
                # If not found in DPM backing table catalog, check backup catalog as fallback
                if not table_exists:
                    if replication_config.backup_catalog:
                        backup_catalog = replication_config.backup_catalog
                        source_table = (
                            f"`{backup_catalog}`.`{schema_name}`.`{table_name}`"
                        )
                        self.db_ops.refresh_table_metadata(source_table)
                        if not self.spark.catalog.tableExists(source_table):
                            raise TableNotFoundError(
                                f"{source_table} not found in dpm or backup catalog"
                            )
                    else:
                        raise TableNotFoundError(
                            "Backup catalog not specified for streaming table"
                        )

            self.logger.info(
                f"Starting replication: {source_table} -> {target_table}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )

            is_external = source_table_type.upper() == TableType.EXTERNAL.upper()

            try:
                table_details = self.db_ops.get_table_details(target_table)
                actual_target_table = table_details["table_name"]
                dlt_flag = table_details["is_dlt"]
                pipeline_id = table_details["pipeline_id"]
                dlt_type = table_details["dlt_type"]
                parent_table_id = table_details.get("parent_table_id")
                # Prequisite: the executing user must be metastore admin or owner of the pipeline
                # Commented code block below: Explicitly grant access to dpm backing table not required, as metastore admin by default has MODIFY access to backing table
                # if dlt_type == "dpm":
                #     current_user = self.db_ops.get_current_user()
                #     sql = f"GRANT MODIFY ON TABLE {actual_target_table} TO `{current_user}`"
                #     self.logger.debug(
                #         f"Granting MODIFY on DPM backing table {actual_target_table} to user {current_user}",
                #         extra={"run_id": self.run_id, "operation": "replication"},
                #     )
                #     self.spark.sql(sql)
            except TableNotFoundError as exc:
                table_details = self.db_ops.get_table_details(source_table)
                if table_details["is_dlt"]:
                    msg = f"Target DLT table {target_table} must exist before replicating."
                    self.logger.error(
                        msg,
                        extra={"run_id": self.run_id, "operation": "replication"},
                    )
                    raise TableNotFoundError(msg) from exc
                dlt_flag = False
                pipeline_id = None
                parent_table_id = None
                actual_target_table = target_table

            if self.spark.catalog.tableExists(actual_target_table):
                # Validate schema match between source and target
                if self.db_ops.get_table_fields(
                    source_table
                ) != self.db_ops.get_table_fields(actual_target_table):
                    if replication_config.enforce_schema:
                        raise ReplicationError(
                            f"Schema mismatch between table {source_table} "
                            f"and target table {target_table}"
                        )
                    self.logger.warning(
                        f"Schema mismatch detected between table {source_table} "
                        f"and target table {target_table}, but proceeding due to "
                        f"enforce_schema=False",
                        extra={"run_id": self.run_id, "operation": "replication"},
                    )

                # Predictive optimization on an existing target can rewrite its files
                # and versions under the clone (see _check_target_predictive_optimization)
                po_error, po_details = self._check_target_predictive_optimization(
                    actual_target_table, replication_config
                )
                if po_error:
                    po_end_time = datetime.now(timezone.utc)
                    return [
                        RunResult(
                            operation_type="replication",
                            catalog_name=target_catalog,
                            schema_name=schema_name,
                            object_name=table_name,
                            object_type="table",
                            status="failed",
                            start_time=start_time.isoformat(),
                            end_time=po_end_time.isoformat(),
                            duration_seconds=(po_end_time - start_time).total_seconds(),
                            error_message=po_error,
                            details={
                                "target_table": actual_target_table,
                                "source_table": source_table,
                                "table_type": source_table_type,
                                "dlt_flag": dlt_flag,
                                "dlt_type": dlt_type,
                                "intermediate_catalog": replication_config.intermediate_catalog,
                                "predictive_optimization": po_details,
                            },
                        )
                    ]

            # Use custom retry decorator with logging
            @retry_with_logging(retry, self.logger)
            def replication_operation(query: str):
                self.logger.debug(
                    f"Executing replication query: {query}",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                if dlt_flag:
                    # For DLT tables, catch and ignore specific parent table property error
                    try:
                        self.spark.sql(query)
                    except Exception as e:
                        if "PARENT TABLE WITH ID" in str(e).upper():
                            self.logger.info(
                                "Parent table with id error, can be ignored for DLT table replication.",
                                extra={
                                    "run_id": self.run_id,
                                    "operation": "replication",
                                },
                            )
                else:
                    self.spark.sql(query)

                return True

            # Determine replication strategy based on table type and config
            if is_external and not replication_config.replicate_as_managed:
                # External tables: always use direct replication (ignore intermediate catalog)
                if replication_config.intermediate_catalog:
                    self.logger.info(
                        "External table detected, intermediate catalog will be ignored.",
                        extra={"run_id": self.run_id, "operation": "replication"},
                    )
                (
                    result,
                    last_exception,
                    attempt,
                    max_attempts,
                    step1_query,
                    step2_query,
                ) = self._replicate_external_table(
                    source_table,
                    actual_target_table,
                    replication_operation,
                    replication_config,
                )
            elif replication_config.intermediate_catalog:
                # Two-step replication via intermediate catalog
                (
                    result,
                    last_exception,
                    attempt,
                    max_attempts,
                    step1_query,
                    step2_query,
                ) = self._replicate_via_intermediate(
                    source_table,
                    actual_target_table,
                    schema_name,
                    table_name,
                    pipeline_id,
                    parent_table_id,
                    replication_operation,
                    replication_config,
                )
            else:
                # Direct replication
                (
                    result,
                    last_exception,
                    attempt,
                    max_attempts,
                    step1_query,
                    step2_query,
                ) = self._replicate_direct(
                    source_table,
                    actual_target_table,
                    pipeline_id,
                    parent_table_id,
                    replication_operation,
                    replication_config,
                )

            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            if result:
                self.logger.info(
                    f"Replication completed successfully: {source_table} -> {target_table} "
                    f"({duration:.2f}s)",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )

                return [
                    RunResult(
                        operation_type="replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type="table",
                        status="success",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        details={
                            "target_table": actual_target_table,
                            "source_table": source_table,
                            "table_type": source_table_type,
                            "dlt_flag": dlt_flag,
                            "dlt_type": dlt_type,
                            "intermediate_catalog": replication_config.intermediate_catalog,
                            "step1_query": step1_query,
                            "step2_query": step2_query,
                            "replicated_versions": (
                                None
                                if is_external
                                else self._get_replicated_versions(actual_target_table)
                            ),
                            "predictive_optimization": po_details,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                ]

            error_msg = (
                f"Replication failed after {max_attempts} attempts: "
                f"{source_table} -> {target_table}"
            )
            if last_exception:
                error_msg += f" | Last error: {str(last_exception)}"

            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "replication"},
            )

            return [
                RunResult(
                    operation_type="replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type="table",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    error_message=error_msg,
                    details={
                        "target_table": actual_target_table,
                        "source_table": source_table,
                        "table_type": source_table_type,
                        "dlt_flag": dlt_flag,
                        "dlt_type": dlt_type,
                        "intermediate_catalog": replication_config.intermediate_catalog,
                        "step1_query": step1_query,
                        "step2_query": step2_query,
                        "predictive_optimization": po_details,
                    },
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]

        except Exception as e:
            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            # Wrap in ReplicationError for better error categorization
            if not isinstance(e, ReplicationError):
                e = ReplicationError(f"Replication operation failed: {str(e)}")

            error_msg = f"Failed to replicate table {source_table}: {str(e)}"
            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "replication"},
            )

            return [
                RunResult(
                    operation_type="replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type="table",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=error_msg,
                    details={
                        "target_table": actual_target_table,
                        "source_table": source_table,
                        "table_type": source_table_type,
                        "dlt_flag": dlt_flag,
                        "dlt_type": dlt_type,
                        "intermediate_catalog": replication_config.intermediate_catalog,
                        "step1_query": step1_query,
                        "step2_query": step2_query,
                    },
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]

    @staticmethod
    def _uses_streaming_table_dml(source_table_type, replication_config) -> bool:
        """DML mode applies to streaming tables only; other types keep deep clone."""
        return (
            str(source_table_type).upper() == "STREAMING_TABLE"
            and replication_config.streaming_table_replication_mode
            == StreamingTableReplicationMode.DML
        )

    @staticmethod
    def _replays_from_intermediate(replication_config) -> bool:
        """True when config resolves to dml with source: intermediate (no shared read)."""
        dml = replication_config.streaming_table_dml
        return (
            replication_config.streaming_table_replication_mode
            == StreamingTableReplicationMode.DML
            and dml is not None
            and dml.source == StreamingTableDmlSource.INTERMEDIATE
        )

    def _probe_streaming_table_dml(
        self, table: str, filter_expression: Optional[str]
    ) -> None:
        """Resolve the table, then the filter, without reading rows (plan analysis only)."""
        try:
            self.spark.sql(build_probe_sql(table, None)).schema
        except Exception as e:
            raise ReplicationError(f"{table} is not readable: {e}") from e
        if filter_expression:
            try:
                self.spark.sql(build_probe_sql(table, filter_expression)).schema
            except Exception as e:
                raise ReplicationError(
                    f"filter_expression is not valid on {table}: {e}"
                ) from e

    def _check_streaming_table_dml(
        self,
        source_table: str,
        target_table: str,
        intermediate_table: Optional[str],
        from_intermediate: bool,
        use_intermediate: bool,
        filter_expression: Optional[str],
    ) -> Tuple[str, List[str]]:
        """Every check that must pass before the first DML statement.

        Returns the table the INSERT reads from and the source column names.
        """
        if from_intermediate:
            if not intermediate_table:
                raise ReplicationError(
                    "streaming_table_dml source: intermediate requires intermediate_catalog"
                )
            if not self.spark.catalog.tableExists(intermediate_table):
                raise ReplicationError(
                    f"Intermediate table {intermediate_table} does not exist; "
                    "a replay needs an earlier run with use_intermediate: true"
                )
            read_table = intermediate_table
        else:
            if use_intermediate and not intermediate_table:
                raise ReplicationError(
                    "streaming_table_dml use_intermediate requires intermediate_catalog"
                )
            read_table = source_table

        self._probe_streaming_table_dml(read_table, filter_expression)

        if not self.spark.catalog.tableExists(target_table):
            raise ReplicationError(
                f"Target {target_table} must exist as a streaming table before "
                "dml replication (it is never created by this mode)"
            )
        target_type = self.db_ops.get_table_type(target_table)
        if str(target_type).upper() != "STREAMING_TABLE":
            raise ReplicationError(
                f"Target {target_table} is {target_type}, not a streaming table; "
                "dml mode only writes into an existing streaming table"
            )

        source_columns = self.db_ops.get_table_fields(read_table)
        target_columns = self.db_ops.get_table_fields(target_table)
        if not columns_match(source_columns, target_columns):
            raise ReplicationError(
                f"Column mismatch between {read_table} {source_columns} and "
                f"{target_table} {target_columns}; dml mode requires identical column lists"
            )
        type_problems = column_type_problems(
            self.db_ops.get_table_columns(read_table),
            self.db_ops.get_table_columns(target_table),
            check_nullability=not from_intermediate,
        )
        if type_problems:
            raise ReplicationError(
                f"Column types or nullability differ between {read_table} and "
                f"{target_table} ({'; '.join(type_problems)}); dml mode needs identical "
                "types, and it cannot write a nullable source into a NOT NULL target"
            )

        # Delta rejects explicit values for GENERATED ALWAYS identity columns. Checked
        # here because DELETE commits before INSERT: a failing INSERT would leave the
        # target empty.
        identity_columns = self.db_ops.get_identity_columns_without_explicit_insert(
            target_table
        )
        if identity_columns:
            raise ReplicationError(
                f"Target {target_table} has GENERATED ALWAYS identity column(s) "
                f"{identity_columns}; explicit INSERT values are rejected by Delta, "
                "so dml mode cannot copy them"
            )

        self._probe_streaming_table_dml(target_table, filter_expression)
        return read_table, source_columns

    def _execute_streaming_table_dml(self, statements: List[str], retry, results: list):
        """Run statements in order as one retried unit; record each result in ``results``.

        ``results[i]`` holds statement i's rows once it returns, so after a failure the
        caller can tell whether the DELETE committed. Returns (ok, last_exception,
        attempt, max_attempts). Retrying the DELETE+INSERT pair converges (a full or
        filtered replace is idempotent), and INSERT is always last.
        """

        @retry_with_logging(retry, self.logger)
        def operation():
            for i, statement in enumerate(statements):
                self.logger.debug(
                    f"Executing streaming table dml statement: {statement}",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                results[i] = self.spark.sql(statement).collect()
            return True

        return operation()

    def _latest_commit_or_empty(self, table: str) -> dict:
        """Latest commit of a table for the audit record; never fails a committed run."""
        try:
            return self.db_ops.get_latest_commit(table) or {}
        except Exception as e:
            self.logger.warning(
                f"Could not read the latest commit of {table}: {e}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            return {}

    def _delete_outcome(self, pre_commit: dict, target_table: str):
        """
        Whether a DELETE whose client call raised committed: True, False, or "unknown".

        A later latest commit than the pre-DELETE one means the DELETE committed. If either
        commit cannot be read, the outcome is "unknown", never claimed as unchanged.
        """
        post_commit = self._latest_commit_or_empty(target_table)
        before = pre_commit.get("version")
        after = post_commit.get("version")
        if before is None or after is None:
            return "unknown"
        return after != before

    def _ensure_source_not_empty(self, read_table: str) -> None:
        """Refuse a full replace from an empty source (it would delete every target row)."""
        try:
            rows = self.spark.sql(build_nonempty_probe_sql(read_table)).collect()
        except Exception as e:
            raise ReplicationError(
                f"Could not check that {read_table} is non-empty before a full replace: {e}"
            ) from e
        if not rows:
            raise ReplicationError(
                f"{read_table} is empty: refusing a full replace, which would delete "
                "every target row. Set streaming_table_dml.allow_empty_source: true to "
                "replace the target with an empty source, or add a filter_expression"
            )

    @staticmethod
    def _first_row_count(outputs, *names) -> Optional[int]:
        """First integer metric from the first result row (None when not reported)."""
        if not outputs:
            return None
        row = outputs[0][0] if outputs[0] else None
        if row is None:
            return None
        for name in names:
            try:
                value = row[name]
            except Exception:
                continue
            if isinstance(value, int) and not isinstance(value, bool):
                return value
        return None

    def _replicate_streaming_table_dml(
        self,
        schema_name: str,
        table_config: TableConfig,
        source_table: str,
        target_table: str,
        start_time: datetime,
    ) -> List[RunResult]:
        """Replicate a streaming table into the existing target ST with DELETE + INSERT.

        Checks run first (no DML if any fails). With use_intermediate the shared rows are
        staged in the intermediate catalog; source: intermediate replays from that copy and
        never touches the shared table. Each run records statements, row counts, Delta
        versions and the phase reached in details.
        """
        replication_config = table_config.replication_config
        dml = replication_config.streaming_table_dml or StreamingTableDmlConfig()
        table_name = table_config.table_name
        target_catalog = self.catalog_config.catalog_name
        retry = table_config.retry
        max_attempts = retry.max_attempts
        filter_expression = dml.filter_expression
        from_intermediate = dml.source == StreamingTableDmlSource.INTERMEDIATE
        use_intermediate = dml.use_intermediate is True
        # None means "not set": keep the default (delete on), never silently skip it.
        delete_before_insert = dml.delete_before_insert is not False
        allow_empty_source = dml.allow_empty_source is True
        full_replace = delete_before_insert and filter_expression is None
        intermediate_table = (
            f"`{replication_config.intermediate_catalog}`.`{schema_name}`.`{table_name}`"
            if replication_config.intermediate_catalog
            else None
        )
        # Insert-only runs are not retried: a committed INSERT whose client-side collect()
        # raised would be inserted again. With the DELETE, a retry converges.
        dml_retry = (
            retry
            if delete_before_insert
            else RetryConfig(
                max_attempts=1, retry_delay_seconds=retry.retry_delay_seconds
            )
        )
        details = {
            "target_table": target_table,
            "source_table": source_table,
            "table_type": "STREAMING_TABLE",
            "replication_mode": StreamingTableReplicationMode.DML.value,
            "delete_before_insert": delete_before_insert,
            "delete_committed": False,
            "deleted_rows": None,
            "inserted_rows": None,
            "filter_expression": filter_expression,
            "use_intermediate": use_intermediate,
            "source": (dml.source or StreamingTableDmlSource.SHARED).value,
            "allow_empty_source": allow_empty_source,
            "intermediate_table": (
                intermediate_table if (use_intermediate or from_intermediate) else None
            ),
            "intermediate_catalog": replication_config.intermediate_catalog,
            "phase": "precheck",
            "statements": [],
        }
        attempt = 1
        try:
            read_table, columns = self._check_streaming_table_dml(
                source_table,
                target_table,
                intermediate_table,
                from_intermediate,
                use_intermediate,
                filter_expression,
            )
            if (
                full_replace
                and not allow_empty_source
                and use_intermediate
                and not from_intermediate
            ):
                # Before staging: an empty staged copy would overwrite a good one.
                self._ensure_source_not_empty(read_table)

            if use_intermediate and not from_intermediate:
                details["phase"] = "stage"
                stage_sql = build_stage_sql(
                    intermediate_table, source_table, columns, filter_expression
                )
                details["statements"].append(stage_sql)
                stage_results = [None]
                ok, last_exception, attempt, max_attempts = (
                    self._execute_streaming_table_dml([stage_sql], retry, stage_results)
                )
                if not ok:
                    raise ReplicationError(
                        f"Staging into {intermediate_table} failed after {max_attempts} "
                        f"attempts: {last_exception}"
                    )

            if use_intermediate or from_intermediate:
                commit = self._latest_commit_or_empty(intermediate_table)
                details["intermediate_version"] = commit.get("version")
                details["intermediate_rows"] = commit.get("num_output_rows")

            # Staged rows are the source of the INSERT; otherwise read_table is the shared
            # ST, or the intermediate table on replay.
            read_for_insert = (
                intermediate_table
                if use_intermediate and not from_intermediate
                else read_table
            )
            if full_replace and not allow_empty_source:
                # The table the INSERT reads, probed right before the DELETE.
                self._ensure_source_not_empty(read_for_insert)
            statements = []
            if delete_before_insert:
                statements.append(build_delete_sql(target_table, filter_expression))
            statements.append(
                build_insert_sql(
                    target_table, read_for_insert, columns, filter_expression
                )
            )
            details["phase"] = "dml"
            details["statements"].extend(statements)
            pre_delete_commit = (
                self._latest_commit_or_empty(target_table)
                if delete_before_insert
                else {}
            )
            results = [None] * len(statements)
            ok, last_exception, attempt, max_attempts = (
                self._execute_streaming_table_dml(statements, dml_retry, results)
            )
            if delete_before_insert and results[0] is not None:
                details["delete_committed"] = True
                details["deleted_rows"] = self._first_row_count(
                    results[:1], "num_deleted_rows", "num_affected_rows"
                )
            elif delete_before_insert and not ok:
                # The DELETE raised client-side: ask the table whether it committed.
                details["delete_committed"] = self._delete_outcome(
                    pre_delete_commit, target_table
                )
            if not ok:
                message = (
                    f"DML replication failed after {max_attempts} attempts on "
                    f"{target_table}: {last_exception}"
                )
                if details["delete_committed"] is True:
                    details["target_state"] = (
                        "The target may be missing the replaced rows: the DELETE "
                        "committed and the INSERT did not. Re-run the replication to "
                        "restore them"
                    )
                    message += f". {details['target_state']}"
                elif details["delete_committed"] == "unknown":
                    details["target_state"] = (
                        "The DELETE outcome could not be verified, so the target may be "
                        "missing the replaced rows. Re-run the replication to restore them"
                    )
                    message += f". {details['target_state']}"
                raise ReplicationError(message)
            # DELETE and INSERT report counts as num_affected_rows on DBSQL / Spark Connect;
            # num_deleted_rows / num_inserted_rows are accepted if present.
            details["inserted_rows"] = self._first_row_count(
                results[-1:], "num_inserted_rows", "num_affected_rows"
            )

            commit = self._latest_commit_or_empty(target_table)
            details["target_version"] = commit.get("version")
            details["target_operation"] = commit.get("operation")
            details["target_rows"] = self._count_target_rows(target_table)
            details["count_check"] = None
            if (
                full_replace
                and details["target_rows"] is not None
                and details["inserted_rows"] is not None
            ):
                matches = details["target_rows"] == details["inserted_rows"]
                details["count_check"] = "match" if matches else "mismatch"
                if not matches:
                    self.logger.warning(
                        f"Row count mismatch after dml replication of {target_table}: "
                        f"inserted {details['inserted_rows']}, target has "
                        f"{details['target_rows']} (the pipeline may have written "
                        "to the target concurrently)",
                        extra={"run_id": self.run_id, "operation": "replication"},
                    )
            details["phase"] = "done"

            end_time = datetime.now(timezone.utc)
            self.logger.info(
                f"DML replication completed: {source_table} -> {target_table} "
                f"(deleted={details['deleted_rows']}, inserted={details['inserted_rows']})",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            return [
                RunResult(
                    operation_type="replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type="table",
                    status="success",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=(end_time - start_time).total_seconds(),
                    details=details,
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]
        except Exception as e:
            end_time = datetime.now(timezone.utc)
            if not isinstance(e, ReplicationError):
                e = ReplicationError(f"Replication operation failed: {str(e)}")
            error_msg = (
                f"Failed to replicate streaming table {source_table} -> {target_table} "
                f"in dml mode (phase {details['phase']}): {str(e)}"
            )
            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            return [
                RunResult(
                    operation_type="replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type="table",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=(end_time - start_time).total_seconds(),
                    error_message=error_msg,
                    details=details,
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]

    def _count_target_rows(self, target_table: str) -> Optional[int]:
        """Row count of the target ST for the count check (None if unreadable)."""
        try:
            rows = self.spark.sql(f"SELECT count(*) AS n FROM {target_table}").collect()
            value = rows[0]["n"]
        except Exception as e:
            self.logger.warning(
                f"Could not count rows of {target_table}: {e}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            return None
        return value if isinstance(value, int) and not isinstance(value, bool) else None

    def _get_replicated_versions(self, target_table: str) -> Optional[dict]:
        """Source and target versions of the deep clone that produced ``target_table``.

        Read from the target's most recent CLONE commit (the same lookup
        reconciliation uses). Returns None when no CLONE commit can be read, so a
        history problem never fails an otherwise successful replication.
        """
        try:
            clone = self.db_ops.get_latest_clone_commit(target_table)
        except Exception as e:
            self.logger.warning(
                f"Could not read clone versions for {target_table}: {e}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            return None
        if clone is None:
            return None
        return {
            "target_table": target_table,
            "target_version": clone["target_version"],
            "source_table": clone["source_table"],
            "source_version": clone["source_version"],
        }

    def _create_file_ingestion_logging_table(self, volume_replication_config) -> None:
        """Create file ingestion logging table if not exists."""
        # create detail ingestion logging catalog and schema if not exists
        if volume_replication_config.create_file_ingestion_logging_catalog:
            self.db_ops.create_catalog_if_not_exists(
                volume_replication_config.file_ingestion_logging_catalog,
                volume_replication_config.file_ingestion_logging_catalog_location,
            )

        self.db_ops.create_schema_if_not_exists(
            volume_replication_config.file_ingestion_logging_catalog,
            volume_replication_config.file_ingestion_logging_schema,
        )
        detail_ingestion_logging_table = f"`{volume_replication_config.file_ingestion_logging_catalog}`.`{volume_replication_config.file_ingestion_logging_schema}`.`{volume_replication_config.file_ingestion_logging_table}`"

        # create detail ingestion logging table if not exists
        self.logger.info(
            f"Creating detail ingestion logging table: {detail_ingestion_logging_table}"
        )
        # create detail ingestion logging table if not exists
        self.spark.sql(f"""
            create table if not exists {detail_ingestion_logging_table} (
            run_id string,
            source_path String,
            target_path string,
            ingestion_time timestamp,
            length bigint,
            file_modification_time timestamp,
            status string,
            error_msg string,
            batch_id string
        )
        """)
        self.logger.info(
            f"File ingestion details are logged in: {detail_ingestion_logging_table}"
        )

    def _replicate_volume_files(
        self, schema_name: str, volume_config: VolumeConfig
    ) -> List[RunResult]:
        """
        Replicate a single volume.

        Args:
            schema_name: Schema name
            volume_config: Volume configuration

        Returns:
            RunResult object for the replication operation
        """

        start_time = datetime.now(timezone.utc)
        volume_name = volume_config.volume_name
        replication_config = volume_config.replication_config
        volume_replication_config = replication_config.volume_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        source_volume = f"`{source_catalog}`.`{schema_name}`.`{volume_name}`"
        target_volume = f"`{target_catalog}`.`{schema_name}`.`{volume_name}`"
        source_path = f"/Volumes/{source_catalog}/{schema_name}/{volume_name}"
        target_path = f"/Volumes/{target_catalog}/{schema_name}/{volume_name}"
        checkpoint_path = f"{target_path}/_checkpoints"
        detail_ingestion_logging_table = f"`{volume_replication_config.file_ingestion_logging_catalog}`.`{volume_replication_config.file_ingestion_logging_schema}`.`{volume_replication_config.file_ingestion_logging_table}`"

        checkpoint_subfolder = (
            volume_replication_config.folder_path.strip("/")
            if volume_replication_config.folder_path
            else "root"
        )
        if volume_replication_config.folder_path:
            source_path = (
                f"{source_path}/{volume_replication_config.folder_path.strip('/')}/"
            )
            target_path = (
                f"{target_path}/{volume_replication_config.folder_path.strip('/')}/"
            )
            checkpoint_path = f"{checkpoint_path}/{checkpoint_subfolder}/"

        # Prepare autoloader read options
        read_options_always = {
            "cloudFiles.format": "binaryFile",
        }
        read_options = read_options_always
        if volume_replication_config.autoloader_options:
            read_options = {
                **volume_replication_config.autoloader_options,
                **read_options_always,
            }

        # Extract variables that will be used in the foreachBatch function to avoid serialization issues
        run_id = self.run_id

        attempt = 1
        max_attempts = volume_config.retry.max_attempts
        retry = volume_config.retry
        volume_type = None
        error_count = 0

        details = {
            "source_path": source_path,
            "target_path": target_path,
            "checkpoint_path": checkpoint_path,
            "delete_and_reload": volume_replication_config.delete_and_reload,
            "error_count": error_count,
            "autoloader_options": read_options,
        }
        try:
            # Check if source table exists
            if not self.db_ops.if_volume_exists(source_volume):
                raise TableNotFoundError(
                    f"Source volume does not exist: {source_volume}"
                )

            # Get volume type
            volume_type = self.db_ops.get_volume_type(source_volume)
            details["volume_type"] = volume_type

            self.logger.info(
                f"Starting replication: {source_path} -> {target_path} at checkpoint: {checkpoint_path}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )

            if (
                volume_replication_config.delete_checkpoint
                or volume_replication_config.delete_and_reload
            ):
                try:
                    self.logger.info(
                        f"Deleting checkpoint directory: {checkpoint_path}"
                    )
                    self.target_workspace_client.dbutils.fs.rm(checkpoint_path, True)
                    self.logger.info(
                        f"Directory {checkpoint_path} removed successfully"
                    )
                except Exception as e:
                    self.logger.warning(
                        f"An error occurred when trying to remove directory: {checkpoint_path}: {str(e)}"
                    )
            if volume_replication_config.delete_and_reload:
                try:
                    self.logger.info(f"Deleting target directory: {target_path}")
                    self.target_workspace_client.dbutils.fs.rm(target_path, True)
                    self.logger.info(f"Directory {target_path} removed successfully")
                except Exception as e:
                    self.logger.warning(
                        f"An error occurred when trying to remove directory: {target_path}: {str(e)}"
                    )

            if volume_replication_config.streaming_timeout_seconds:
                self.spark.conf.set(
                    "spark.databricks.execution.timeout",
                    volume_replication_config.streaming_timeout_seconds,
                )

            # Use custom retry decorator with logging
            @retry_with_logging(retry, self.logger)
            def replication_operation(
                source_path: str,
                target_path: str,
                run_id: str,
                checkpoint_path: str,
                logging_table: str,
                max_concurrent_copies: int,
                read_options: dict,
            ):
                try:
                    df = (
                        self.spark.readStream.format("cloudFiles")
                        .options(**read_options)
                        .load(source_path)
                        .select("path", "length", "modificationTime")
                    )

                    def copy_files(batch_df, batch_id):
                        import os
                        from concurrent.futures import ThreadPoolExecutor, as_completed

                        def process_file(file_row):
                            try:
                                result = 0
                                error_msg = ""
                                status = "success"
                                src_file_path = file_row["path"]
                                if src_file_path.startswith("dbfs:"):
                                    src_file_path = src_file_path.replace(
                                        "dbfs:", "", 1
                                    )

                                rel_path = os.path.relpath(
                                    src_file_path, source_path
                                ).lstrip("/")
                                dst_file_path = f"{target_path}/{rel_path}"

                                dst_dir = os.path.dirname(dst_file_path)
                                os.makedirs(dst_dir, exist_ok=True)

                                cmd = f'cp "{src_file_path}" "{dst_file_path}"'
                                result = os.system(cmd)
                                if result != 0:
                                    status = "error"
                                    error_msg = f"Copy failed with exit code {result}"

                            except Exception as e:
                                status = "error"
                                error_msg = str(e).replace("'", "''")

                            return (
                                src_file_path,
                                dst_file_path,
                                status,
                                error_msg,
                                file_row["length"],
                                file_row["modificationTime"],
                            )

                        # Use threading to process files
                        with ThreadPoolExecutor(
                            max_workers=max_concurrent_copies
                        ) as executor:
                            futures = [
                                executor.submit(process_file, row)
                                for row in batch_df.collect()
                            ]

                            for future in as_completed(futures):
                                try:
                                    (
                                        src_file,
                                        dst_file,
                                        status,
                                        error,
                                        length,
                                        mod_time,
                                    ) = future.result()

                                    # Log each result
                                    sql = f"""INSERT INTO {logging_table}
                                        VALUES ('{run_id}', '{src_file}', '{dst_file}',
                                               current_timestamp, {length}, '{mod_time}',
                                               '{status}', '{error}', '{batch_id}')"""
                                    batch_df.sparkSession.sql(sql)
                                except Exception:
                                    pass

                    query = (
                        df.writeStream.foreachBatch(copy_files)
                        .option("checkpointLocation", checkpoint_path)
                        .trigger(availableNow=True)
                        .start()
                    )
                except Exception as e:
                    raise ReplicationError(
                        f"Volume replication failed: {str(e)}"
                    ) from e

                query_result = None
                query_result = query.awaitTermination(
                    volume_replication_config.streaming_timeout_seconds
                )
                if not query_result:
                    raise ReplicationError(
                        f"Volume replication streaming query timed out after {volume_replication_config.streaming_timeout_seconds} seconds"
                    )
                return True

            # Direct replication
            (
                result,
                last_exception,
                attempt,
                max_attempts,
            ) = replication_operation(
                source_path=source_path,
                target_path=target_path,
                run_id=run_id,
                checkpoint_path=checkpoint_path,
                logging_table=detail_ingestion_logging_table,
                max_concurrent_copies=volume_replication_config.max_concurrent_copies,
                read_options=read_options,
            )

            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            # get error count from detail ingestion logging table
            details["error_count"] = (
                self.spark.sql(
                    f"select count(1) from {detail_ingestion_logging_table} where status = 'error' and run_id = '{self.run_id}'"
                ).collect()[0][0]
                or 0
            )
            details["total_count"] = (
                self.spark.sql(
                    f"select count(1) from {detail_ingestion_logging_table} where run_id = '{self.run_id}'"
                ).collect()[0][0]
                or 0
            )

            if result:
                success_rate = (
                    (details["total_count"] - details["error_count"])
                    / details["total_count"]
                    if details["total_count"] > 0
                    else 0
                )
                self.logger.info(
                    f"Replication completed successfully: {source_path} -> {target_path} "
                    f"(success: {details['total_count'] - details['error_count']}/{details['total_count']}) "
                    f"success_rate: {success_rate:.2%} "
                    f"({duration:.2f}s)",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )

                return [
                    RunResult(
                        operation_type="replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=volume_name,
                        object_type="volume",
                        status="success",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        details=details,
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                ]

            error_msg = (
                f"Replication failed after {max_attempts} attempts: "
                f"{source_volume} -> {target_volume}"
            )
            if last_exception:
                error_msg += f" | Last error: {str(last_exception)}"

            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "replication"},
            )

            return [
                RunResult(
                    operation_type="replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=volume_name,
                    object_type="volume",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    error_message=error_msg,
                    details=details,
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]

        except Exception as e:
            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            # Wrap in ReplicationError for better error categorization
            if not isinstance(e, ReplicationError):
                e = ReplicationError(f"Replication operation failed: {str(e)}")

            error_msg = f"Failed to replicate volume {source_volume}: {str(e)}"
            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "replication"},
            )

            return [
                RunResult(
                    operation_type="replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=volume_name,
                    object_type="volume",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=error_msg,
                    details=details,
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]

    def _check_target_predictive_optimization(
        self,
        target_table: str,
        replication_config: ReplicationConfig,
    ) -> tuple[str | None, dict | None]:
        """
        Check predictive optimization (PO) on an existing target table before deep clone.

        PO runs background OPTIMIZE / VACUUM, which rewrites the target's files and Delta
        versions underneath the clone. The effective flag is read from the target workspace
        (resolved through catalog -> schema -> table inheritance). Only a confirmed ENABLE on
        a MANAGED target is acted on. Any other case, including an API error, fails open:
        replication continues and a debug message is logged.

        Args:
            target_table: Existing target table (backtick-quoted full name)
            replication_config: Effective replication config for the table
        Returns:
            (error_message, details). error_message is set only when the table must be
            skipped (predictive_optimization_check=fail). details is recorded in the
            RunResult, or None when the check is off.
        """
        mode = (
            replication_config.predictive_optimization_check
            or PredictiveOptimizationCheck.OFF
        )
        if mode == PredictiveOptimizationCheck.OFF:
            return None, None

        log_extra = {"run_id": self.run_id, "operation": "replication"}
        details: dict = {"check": mode.value}
        try:
            po = self.target_dbops.get_table_predictive_optimization(target_table)
        except Exception as e:
            self.logger.debug(
                f"Could not read predictive optimization for target {target_table}, "
                f"continuing: {e}",
                extra=log_extra,
            )
            return None, {**details, "action": "none", "error": str(e)}

        details.update(
            table_type=po["table_type"],
            effective_flag=po["effective_flag"],
            inherited_from_name=po["inherited_from_name"],
            inherited_from_type=po["inherited_from_type"],
        )
        if po["table_type"] != "MANAGED" or po["effective_flag"] != "ENABLE":
            details["action"] = "none"
            self.logger.debug(
                f"Predictive optimization check on {target_table}: table_type="
                f"{po['table_type']}, effective_flag={po['effective_flag']}; no action",
                extra=log_extra,
            )
            return None, details

        message = f"Predictive optimization is ENABLED on existing target table {target_table}"
        if po["inherited_from_name"]:
            message += (
                f" (inherited from {po['inherited_from_type'] or 'parent'} "
                f"{po['inherited_from_name']})"
            )
        if mode == PredictiveOptimizationCheck.FAIL:
            details["action"] = "blocked"
            error = (
                f"{PO_ENABLED_ON_TARGET}: {message}. Skipping table to avoid background "
                "OPTIMIZE/VACUUM conflicts with deep clone. Disable predictive optimization "
                "on the target or set predictive_optimization_check to warn."
            )
            self.logger.error(error, extra=log_extra)
            return error, details

        details["action"] = "warned"
        self.logger.warning(
            f"{message}; background OPTIMIZE/VACUUM may conflict with deep clone. "
            "Continuing because predictive_optimization_check=warn.",
            extra=log_extra,
        )
        return None, details

    def _replicate_via_intermediate(
        self,
        source_table: str,
        target_table: str,
        schema_name: str,
        table_name: str,
        pipeline_id: str,
        parent_table_id: str,
        replication_operation,
        replication_config,
    ) -> tuple:
        """Replicate table via intermediate catalog.

        Step 1 deep clones the source into the intermediate table; step 2 deep
        clones the intermediate table (not the source) into the target, so the
        source is read once and the target is built from the retained copy.
        """
        intermediate_table = (
            f"`{replication_config.intermediate_catalog}`"
            f".`{schema_name}`.`{table_name}`"
        )

        # Step 1: Deep clone to intermediate
        step1_query = self._build_deep_clone_query(
            source_table, intermediate_table, None, None, replication_config
        )

        result1, last_exception, attempt, max_attempts = replication_operation(
            step1_query
        )
        if not result1:
            return (
                result1,
                last_exception,
                attempt,
                max_attempts,
                step1_query,
                None,
            )

        # Step 2: Deep clone intermediate to target
        step2_query = self._build_deep_clone_query(
            intermediate_table,
            target_table,
            pipeline_id,
            parent_table_id,
            replication_config,
        )

        return (
            *replication_operation(step2_query),
            step1_query,
            step2_query,
        )

    def _replicate_direct(
        self,
        source_table: str,
        target_table: str,
        pipeline_id: str,
        parent_table_id: str,
        replication_operation,
        replication_config,
    ) -> tuple:
        """Replicate table directly to target."""

        # Use deep clone
        step1_query = self._build_deep_clone_query(
            source_table, target_table, pipeline_id, parent_table_id, replication_config
        )

        return *replication_operation(step1_query), step1_query, None

    def _replicate_external_table(
        self,
        source_table: str,
        target_table: str,
        replication_operation,
        replication_config,
    ) -> tuple:
        """
        Replicate external table using external location mapping and file copy.

        Steps:
        1. Get source table storage location
        2. Map source external location to target external location
        3. Construct target storage location
        4. If copy_files is enabled, deep clone source table to target location as delta.`{target_location}`
        5. Drop target table if exists and create from target location
        """

        # Step 1: Get source table storage location
        source_table_details = self.db_ops.describe_table_detail(source_table)
        source_location = source_table_details.get("location")

        if not source_location:
            raise ReplicationError(
                f"Source table {source_table} does not have a storage location"
            )

        # Step 2: Determine external location mapping
        if not self.cloud_url_mapping:
            raise ReplicationError(
                "cloud_url_mapping is required for external table replication"
            )

        # Step 3: Map external location using utility function
        target_location = map_cloud_url(source_location, self.cloud_url_mapping)

        if not target_location:
            raise ReplicationError(
                f"No external location mapping found for source location: {source_location}"
            )

        self.logger.debug(
            f"External table replication: {source_table} -> {target_location}",
            extra={"run_id": self.run_id, "operation": "replication"},
        )

        step1_query = None
        step2_query = None

        # Step 4: Deep clone to target location if copy_files is enabled
        if replication_config.copy_files:
            step1_query = self._build_deep_clone_query(
                source_table,
                f"delta.`{target_location}`",
                None,
                None,
                replication_config,
            )

            # Execute the deep clone
            result1, last_exception, attempt, max_attempts = replication_operation(
                step1_query
            )
            if not result1:
                return (
                    result1,
                    last_exception,
                    attempt,
                    max_attempts,
                    step1_query,
                    None,
                )

        # Step 5: Drop target table if exists and create from target location
        drop_table_query = f"DROP TABLE IF EXISTS {target_table}"
        result2, last_exception, attempt, max_attempts = replication_operation(
            drop_table_query
        )
        if not result2:
            return (
                result2,
                last_exception,
                attempt,
                max_attempts,
                step1_query,
                step2_query,
            )

        # Create target table from target location
        step2_query = f"""
        CREATE TABLE {target_table}
        USING DELTA
        LOCATION '{target_location}'
        """

        return (
            *replication_operation(step2_query),
            step1_query,
            step2_query,
        )

    def _build_deep_clone_query(
        self,
        source_table: str,
        target_table: str,
        pipeline_id: str = None,
        parent_table_id: str = None,
        replication_config=None,
    ) -> str:
        """Build deep clone query."""

        sql = f"CREATE OR REPLACE TABLE {target_table} DEEP CLONE {source_table} "

        if pipeline_id:
            if parent_table_id:
                # For dlt streaming tables/materialized views, use CREATE OR REPLACE TABLE with pipelineId and parentTableId properties
                return f"{sql} TBLPROPERTIES ('pipelines.pipelineId'='{pipeline_id}', 'spark.sql.internal.pipelines.parentTableId'='{parent_table_id}')"
            # For dlt streaming tables/materialized views, use CREATE OR REPLACE TABLE with pipelineId property
            return f"{sql} TBLPROPERTIES ('pipelines.pipelineId'='{pipeline_id}')"

        # For regular tables, just return the deep clone query
        return sql

    def _uc_replicate_table_comments(
        self,
        schema_name: str,
        table_config: TableConfig,
    ) -> List[RunResult]:
        """
        Replicate table comments from source to target table.

        Args:
            schema_name: Schema name
            table_config: TableConfig object containing table details

        Returns:
            RunResult object for the table comment replication operation
        """
        start_time = datetime.now(timezone.utc)
        run_results = []
        table_name = table_config.table_name
        replication_config = table_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        object_type = "table_comment"
        source_table = f"`{source_catalog}`.`{schema_name}`.`{table_name}`"
        target_table = f"`{target_catalog}`.`{schema_name}`.`{table_name}`"
        max_attempts = table_config.retry.max_attempts
        attempt = 1

        # Use custom retry decorator with logging
        @retry_with_logging(table_config.retry, self.logger)
        def replication_operation(query: str):
            self.logger.debug(
                f"Executing table comment replication query: {query}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            self.target_spark.sql(query)
            return True

        try:
            table_type = self.source_dbops.get_table_type(source_table)
            if table_type.upper() not in ["VIEW", "MANAGED", "EXTERNAL"]:
                self.logger.info(
                    f"{object_type} is not supported for {table_type} and are skipped for {source_table} -> {target_table}.Declare {object_type} in DLT pipeline instead",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                end_time = datetime.now(timezone.utc)
                duration = (end_time - start_time).total_seconds()
                run_results.append(
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type=object_type,
                        status="skipped",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        error_message=f"{object_type} is not supported for {table_type}",
                        details={
                            "source_object": source_table,
                            "target_object": target_table,
                            "overwrite_comments": replication_config.overwrite_comments,
                            "table_type": table_type,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                )
                return run_results
            if not replication_config.overwrite_comments:
                self.logger.info(
                    f"overwrite_comments is false for {source_table} -> {target_table} ",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                end_time = datetime.now(timezone.utc)
                duration = (end_time - start_time).total_seconds()
                run_results.append(
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type=object_type,
                        status="success",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        details={
                            "source_object": source_table,
                            "target_object": target_table,
                            "overwrite_comments": replication_config.overwrite_comments,
                            "table_type": table_type,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                )
                return run_results
            if self.source_spark.catalog.tableExists(
                source_table
            ) and self.target_spark.catalog.tableExists(target_table):
                # Get target and source table comments
                target_comment = self.target_dbops.get_table_comments(
                    target_catalog, schema_name, table_name
                )
                source_comment = self.source_dbops.get_table_comments(
                    source_catalog, schema_name, table_name
                )

                if (not source_comment and not target_comment) or (
                    source_comment == target_comment
                ):
                    self.logger.info(
                        f"No comment change found for: {source_table} -> {target_table}",
                        extra={"run_id": self.run_id, "operation": "replication"},
                    )
                    end_time = datetime.now(timezone.utc)
                    duration = (end_time - start_time).total_seconds()
                    run_results.append(
                        RunResult(
                            operation_type="uc_replication",
                            catalog_name=target_catalog,
                            schema_name=schema_name,
                            object_name=table_name,
                            object_type=object_type,
                            status="success",
                            start_time=start_time.isoformat(),
                            end_time=end_time.isoformat(),
                            duration_seconds=duration,
                            details={
                                "source_object": source_table,
                                "target_object": target_table,
                                "overwrite_comments": replication_config.overwrite_comments,
                                "table_type": table_type,
                            },
                            attempt_number=attempt,
                            max_attempts=max_attempts,
                        )
                    )
                    return run_results

                query = ""
                comment_literal = quote_string(source_comment)
                if table_type.upper() == "VIEW":
                    query = f"""
                    COMMENT ON VIEW {target_table} IS {comment_literal}
                    """
                if table_type.lower() in ["managed", "external"]:
                    query = f"""
                    COMMENT ON TABLE {target_table} IS {comment_literal}
                    """

                # Execute the replication
                result, last_exception, attempt, max_attempts = replication_operation(
                    query
                )

                end_time = datetime.now(timezone.utc)
                duration = (end_time - start_time).total_seconds()

                if result:
                    self.logger.info(
                        f"{object_type} replication completed successfully: {source_table} -> {target_table} "
                        f"({duration:.2f}s)",
                        extra={"run_id": self.run_id, "operation": "replication"},
                    )

                    run_results.append(
                        RunResult(
                            operation_type="uc_replication",
                            catalog_name=target_catalog,
                            schema_name=schema_name,
                            object_name=table_name,
                            object_type=object_type,
                            status="success",
                            start_time=start_time.isoformat(),
                            end_time=end_time.isoformat(),
                            duration_seconds=duration,
                            details={
                                "source_object": source_table,
                                "target_object": target_table,
                                "overwrite_comments": replication_config.overwrite_comments,
                                "table_type": table_type,
                            },
                            attempt_number=attempt,
                            max_attempts=max_attempts,
                        )
                    )
                    return run_results
            else:
                self.logger.warning(
                    f"Source or target table does not exist for {object_type} replication: `{target_catalog}`.`{schema_name}`.`{table_name}`",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                end_time = datetime.now(timezone.utc)
                duration = (end_time - start_time).total_seconds()
                run_results.append(
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type="table_comment",
                        status="failed",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        error_message="Source or Target table does not exist",
                        details={
                            "source_object": source_table,
                            "target_object": target_table,
                        },
                        attempt_number=1,
                        max_attempts=max_attempts,
                    )
                )
                return run_results
        except Exception as e:
            last_exception = e

        # Handle failure case
        end_time = datetime.now(timezone.utc)
        duration = (end_time - start_time).total_seconds()

        error_msg = f"Table comment replication failed {source_table} -> {target_table}"
        if last_exception:
            error_msg += f" | Last error: {str(last_exception)}"

        self.logger.error(
            error_msg,
            extra={"run_id": self.run_id, "operation": "replication"},
        )

        run_results.append(
            RunResult(
                operation_type="uc_replication",
                catalog_name=target_catalog,
                schema_name=schema_name,
                object_name=table_name,
                object_type="table_comment",
                status="failed",
                start_time=start_time.isoformat(),
                end_time=end_time.isoformat(),
                duration_seconds=duration,
                error_message=str(last_exception)
                if last_exception
                else "Unknown error",
                details={
                    "source_object": source_table,
                    "target_object": target_table,
                    "overwrite_comments": replication_config.overwrite_comments,
                },
                attempt_number=1,
                max_attempts=max_attempts,
            )
        )
        return run_results

    def _uc_replicate_table_tags(
        self,
        schema_name: str,
        table_config: TableConfig,
    ) -> List[RunResult]:
        """
        Replicate table tags from source to target table.

        Args:
            schema_name: Schema name
            table_config: TableConfig object containing table details

        Returns:
            RunResult object for the tag replication operation
        """
        start_time = datetime.now(timezone.utc)
        run_results = []
        table_name = table_config.table_name
        replication_config = table_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        object_type = "table_tag"
        source_table = f"`{source_catalog}`.`{schema_name}`.`{table_name}`"
        target_table = f"`{target_catalog}`.`{schema_name}`.`{table_name}`"
        max_attempts = table_config.retry.max_attempts

        if self.source_spark.catalog.tableExists(
            source_table
        ) and self.target_spark.catalog.tableExists(target_table):
            # Get target and source table tags
            target_tag_names, target_tag_maps = self.target_dbops.get_table_tags(
                target_catalog, schema_name, table_name
            )
            _, source_tag_maps = self.source_dbops.get_table_tags(
                source_catalog, schema_name, table_name
            )

            # Execute tag replication using helper method
            run_result = self._replicate_tags(
                object_type=object_type,
                source_tag_maps_list=source_tag_maps,
                target_tag_names_list=target_tag_names,
                target_tag_maps_list=target_tag_maps,
                overwrite_tags=replication_config.overwrite_tags,
                source_catalog=source_catalog,
                target_catalog=target_catalog,
                schema_name=schema_name,
                table_name=table_name,
                retry=table_config.retry,
            )
            run_results.append(run_result)
        else:
            self.logger.warning(
                f"Source or target table does not exist for {object_type} replication: `{target_catalog}`.`{schema_name}`.`{table_name}`",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()
            run_results.append(
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type="table_tag",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message="Source or Target table does not exist",
                    details={
                        "source_object": source_table,
                        "target_object": target_table,
                    },
                    attempt_number=1,
                    max_attempts=max_attempts,
                )
            )
        return run_results

    def _uc_replicate_table_grants(
        self,
        schema_name: str,
        table_config: TableConfig,
    ) -> List[RunResult]:
        """
        Replicate grants for a single table-like securable (table, view,
        materialized view, or streaming table) from source to target.
        """
        start_time = datetime.now(timezone.utc)
        table_name = table_config.table_name
        replication_config = table_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        source_table = f"`{source_catalog}`.`{schema_name}`.`{table_name}`"
        target_table = f"`{target_catalog}`.`{schema_name}`.`{table_name}`"
        max_attempts = table_config.retry.max_attempts

        if self.source_spark.catalog.tableExists(
            source_table
        ) and self.target_spark.catalog.tableExists(target_table):
            return [
                self._replicate_grants(
                    object_type="table_grant",
                    securable_type="TABLE",
                    source_full_name=f"{source_catalog}.{schema_name}.{table_name}",
                    target_full_name=f"{target_catalog}.{schema_name}.{table_name}",
                    target_catalog=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    retry=table_config.retry,
                    overwrite_grants=bool(
                        getattr(replication_config, "overwrite_grants", False)
                    ),
                )
            ]

        self.logger.warning(
            f"Source or target table does not exist for table_grant replication: "
            f"`{target_catalog}`.`{schema_name}`.`{table_name}`",
            extra={"run_id": self.run_id, "operation": "replication"},
        )
        end_time = datetime.now(timezone.utc)
        duration = (end_time - start_time).total_seconds()
        return [
            RunResult(
                operation_type="uc_replication",
                catalog_name=target_catalog,
                schema_name=schema_name,
                object_name=table_name,
                object_type="table_grant",
                status="failed",
                start_time=start_time.isoformat(),
                end_time=end_time.isoformat(),
                duration_seconds=duration,
                error_message="Source or Target table does not exist",
                details={
                    "source_object": source_table,
                    "target_object": target_table,
                },
                attempt_number=1,
                max_attempts=max_attempts,
            )
        ]

    def _uc_replicate_volume_grants(
        self,
        schema_name: str,
        volume_config,
    ) -> List[RunResult]:
        """
        Replicate grants for a single volume from source to target.
        """
        start_time = datetime.now(timezone.utc)
        volume_name = volume_config.volume_name
        replication_config = volume_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        source_volume_full = f"{source_catalog}.{schema_name}.{volume_name}"
        target_volume_full = f"{target_catalog}.{schema_name}.{volume_name}"
        max_attempts = volume_config.retry.max_attempts

        if self.source_dbops.if_volume_exists(
            source_volume_full
        ) and self.target_dbops.if_volume_exists(target_volume_full):
            return [
                self._replicate_grants(
                    object_type="volume_grant",
                    securable_type="VOLUME",
                    source_full_name=source_volume_full,
                    target_full_name=target_volume_full,
                    target_catalog=target_catalog,
                    schema_name=schema_name,
                    object_name=volume_name,
                    retry=volume_config.retry,
                    overwrite_grants=bool(
                        getattr(replication_config, "overwrite_grants", False)
                    ),
                )
            ]

        self.logger.warning(
            f"Source or target volume does not exist for volume_grant replication: "
            f"{target_volume_full}",
            extra={"run_id": self.run_id, "operation": "replication"},
        )
        end_time = datetime.now(timezone.utc)
        duration = (end_time - start_time).total_seconds()
        return [
            RunResult(
                operation_type="uc_replication",
                catalog_name=target_catalog,
                schema_name=schema_name,
                object_name=volume_name,
                object_type="volume_grant",
                status="failed",
                start_time=start_time.isoformat(),
                end_time=end_time.isoformat(),
                duration_seconds=duration,
                error_message="Source or Target volume does not exist",
                details={
                    "source_object": source_volume_full,
                    "target_object": target_volume_full,
                },
                attempt_number=1,
                max_attempts=max_attempts,
            )
        ]

    def _uc_replicate_column_tags(
        self,
        schema_name: str,
        table_config: TableConfig,
    ) -> List[RunResult]:
        """
        Replicate column tags from source to target table.

        Args:
            schema_name: Schema name
            table_config: TableConfig object containing table details
        """
        start_time = datetime.now(timezone.utc)
        table_name = table_config.table_name
        replication_config = table_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        source_table = f"`{source_catalog}`.`{schema_name}`.`{table_name}`"
        target_table = f"`{target_catalog}`.`{schema_name}`.`{table_name}`"
        object_type = "column_tag"

        attempt = 1
        max_attempts = table_config.retry.max_attempts
        last_exception = None
        # Initialised before the try so the failure path can report them even
        # when the tag lookup itself raises.
        column_with_tags_in_source = 0
        column_with_tags_in_target = 0

        run_results = []

        try:
            if not self.source_spark.catalog.tableExists(
                source_table
            ) or not self.target_spark.catalog.tableExists(target_table):
                self.logger.warning(
                    f"Source or target table does not exist for {object_type} replication: {source_table} -> {target_table}",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                end_time = datetime.now(timezone.utc)
                duration = (end_time - start_time).total_seconds()
                run_results.append(
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type="column_tag",
                        status="failed",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        error_message="Source or Target table does not exist",
                        details={
                            "source_object": source_table,
                            "target_object": target_table,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                )
                return run_results
            # Get source and target column tags
            source_df = self.source_dbops.get_column_tags_df(
                source_catalog, schema_name, table_name
            ).selectExpr(
                "column_name",
                "tag_names_list as source_tag_names_list",
                "tag_maps_list as source_tag_maps_list",
            )
            target_df = self.target_dbops.get_column_tags_df(
                target_catalog, schema_name, table_name
            ).selectExpr(
                "column_name",
                "tag_names_list as target_tag_names_list",
                "tag_maps_list as target_tag_maps_list",
            )
            column_with_tags_in_source = 0
            column_with_tags_in_target = 0
            df = None
            if not source_df.isEmpty() and not target_df.isEmpty():
                column_with_tags_in_source = source_df.count()
                column_with_tags_in_target = target_df.count()
                # Copy source dataframe to target using list comprehension
                source_df_new = self.target_spark.createDataFrame(
                    [
                        (
                            row["column_name"],
                            row["source_tag_names_list"],
                            row["source_tag_maps_list"],
                        )
                        for row in source_df.collect()
                    ],
                    [
                        "column_name",
                        "source_tag_names_list",
                        "source_tag_maps_list",
                    ],
                )
                df = source_df_new.join(
                    target_df, on=["column_name"], how="fullouter"
                ).selectExpr(
                    "column_name",
                    "source_tag_names_list",
                    "source_tag_maps_list",
                    "target_tag_names_list",
                    "target_tag_maps_list",
                )
            elif not source_df.isEmpty() and target_df.isEmpty():
                column_with_tags_in_source = source_df.count()
                df = source_df.selectExpr(
                    "column_name",
                    "source_tag_names_list",
                    "source_tag_maps_list",
                    "array() as target_tag_names_list",
                    "array() as target_tag_maps_list",
                )
            elif source_df.isEmpty() and not target_df.isEmpty():
                column_with_tags_in_target = target_df.count()
                df = target_df.selectExpr(
                    "column_name",
                    "array() as source_tag_names_list",
                    "array() as source_tag_maps_list",
                    "target_tag_names_list",
                    "target_tag_maps_list",
                )

            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()
            if not df:
                self.logger.info(
                    f"No columns with tags found for table: {source_table} -> {target_table} "
                    f"({duration:.2f}s)",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                run_results.append(
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type="column_tag",
                        status="success",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        details={
                            "source_object": source_table,
                            "target_object": target_table,
                            "overwrite_tags": replication_config.overwrite_tags,
                            "columns_with_tags_in_source": column_with_tags_in_source,
                            "columns_with_tags_in_target": column_with_tags_in_target,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                )
                return run_results
            if (
                column_with_tags_in_source == 0
                and not replication_config.overwrite_tags
            ):
                self.logger.info(
                    f"No columns with tags found in source for table: {source_table} -> {target_table} "
                    f"and overwrite_tags is disabled, skipping column tag replication "
                    f"({duration:.2f}s)",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                run_results.append(
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type="column_tag",
                        status="success",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        details={
                            "source_object": source_table,
                            "target_object": target_table,
                            "overwrite_tags": replication_config.overwrite_tags,
                            "columns_with_tags_in_source": column_with_tags_in_source,
                            "columns_with_tags_in_target": column_with_tags_in_target,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                )
                return run_results

            for row in df.collect():
                column_name = row["column_name"]
                source_tag_maps_list = row["source_tag_maps_list"]
                target_tag_names_list = row["target_tag_names_list"]
                target_tag_maps_list = row["target_tag_maps_list"]

                run_result = self._replicate_tags(
                    object_type=object_type,
                    source_tag_maps_list=source_tag_maps_list,
                    target_tag_names_list=target_tag_names_list,
                    target_tag_maps_list=target_tag_maps_list,
                    overwrite_tags=replication_config.overwrite_tags,
                    source_catalog=source_catalog,
                    target_catalog=target_catalog,
                    schema_name=schema_name,
                    table_name=table_name,
                    column_name=column_name,
                    retry=table_config.retry,
                )
                run_results.append(run_result)

            return run_results
        except Exception as e:
            last_exception = e

        # Handle failure case
        end_time = datetime.now(timezone.utc)
        duration = (end_time - start_time).total_seconds()

        error_msg = f"Column tag replication failed {source_table} -> {target_table}"
        if last_exception:
            error_msg += f" | Last error: {str(last_exception)}"

        self.logger.error(
            error_msg,
            extra={"run_id": self.run_id, "operation": "replication"},
        )

        run_results.append(
            RunResult(
                operation_type="uc_replication",
                catalog_name=target_catalog,
                schema_name=schema_name,
                object_name=table_name,
                object_type="column_tag",
                status="failed",
                start_time=start_time.isoformat(),
                end_time=end_time.isoformat(),
                duration_seconds=duration,
                error_message=str(last_exception)
                if last_exception
                else "Unknown error",
                details={
                    "source_object": source_table,
                    "target_object": target_table,
                    "overwrite_tags": replication_config.overwrite_tags,
                    "columns_with_tags_in_source": column_with_tags_in_source,
                    "columns_with_tags_in_target": column_with_tags_in_target,
                },
                attempt_number=attempt,
                max_attempts=max_attempts,
            )
        )
        return run_results

    def _uc_replicate_volume_tags(
        self,
        schema_name: str,
        volume_config: VolumeConfig,
    ) -> list[RunResult]:
        """
        Replicate volume tags from source to target volume.

        Args:
            schema_name: Schema name
            volume_config: VolumeConfig object containing volume details

        Returns:
            RunResult object for the tag replication operation
        """
        start_time = datetime.now(timezone.utc)
        run_results = []
        volume_name = volume_config.volume_name
        replication_config = volume_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        object_type = "volume_tag"
        source_volume = f"`{source_catalog}`.`{schema_name}`.`{volume_name}`"
        target_volume = f"`{target_catalog}`.`{schema_name}`.`{volume_name}`"
        max_attempts = volume_config.retry.max_attempts

        if not self.source_dbops.if_volume_exists(
            source_volume
        ) or not self.target_dbops.if_volume_exists(target_volume):
            self.logger.warning(
                f"Source or target volume does not exist for tag replication: {source_volume} -> {target_volume}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()
            run_results.append(
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=volume_name,
                    object_type="volume_tag",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message="Source or Target volume does not exist",
                    details={
                        "source_object": source_volume,
                        "target_object": target_volume,
                    },
                    attempt_number=1,
                    max_attempts=max_attempts,
                )
            )
            return run_results

        # Get target and source table tags
        target_tag_names, target_tag_maps = self.target_dbops.get_volume_tags(
            target_catalog, schema_name, volume_name
        )
        _, source_tag_maps = self.source_dbops.get_volume_tags(
            source_catalog, schema_name, volume_name
        )

        # Execute tag replication using helper method
        run_result = self._replicate_tags(
            object_type=object_type,
            source_tag_maps_list=source_tag_maps,
            target_tag_names_list=target_tag_names,
            target_tag_maps_list=target_tag_maps,
            overwrite_tags=replication_config.overwrite_tags,
            source_catalog=source_catalog,
            target_catalog=target_catalog,
            schema_name=schema_name,
            volume_name=volume_name,
            retry=volume_config.retry,
        )
        run_results.append(run_result)
        return run_results

    def _uc_replicate_volume(
        self, schema_name: str, volume_config: VolumeConfig
    ) -> List[RunResult]:
        """
        Replicate volume from source to target using workspace client.

        Args:
            schema_name: Schema name
            volume_config: VolumeConfig object for the volume to replicate

        Returns:
            List[RunResult]: Results for the volume replication operation
        """
        start_time = datetime.now(timezone.utc)
        run_results = []
        replication_config = volume_config.replication_config
        volume_name = volume_config.volume_name
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        source_volume_full_name = f"{source_catalog}.{schema_name}.{volume_name}"
        target_volume_full_name = f"{target_catalog}.{schema_name}.{volume_name}"
        attempt = 1
        max_attempts = volume_config.retry.max_attempts
        last_exception = None

        dict_for_creation = DICT_FOR_CREATION_VOLUME.copy()
        dict_for_update = DICT_FOR_UPDATE_VOLUME.copy()

        try:
            self.logger.info(
                f"Starting volume metadata replication: {source_volume_full_name} -> {target_volume_full_name}",
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )

            # Get source volume info using source dbops
            source_volume_info = self.source_dbops.get_volume(source_volume_full_name)

            dict_for_creation = {
                k: getattr(source_volume_info, k, None)
                for k, v in source_volume_info.as_dict().items()
                if k in dict_for_creation.keys()
            }

            # Ensure catalog_name, schema_name and name are set correctly for target
            dict_for_creation["catalog_name"] = target_catalog
            dict_for_creation["schema_name"] = schema_name
            dict_for_creation["name"] = volume_name

            dict_for_update = {
                k: getattr(source_volume_info, k, None)
                for k, v in source_volume_info.as_dict().items()
                if k in dict_for_update.keys()
            }
            # Ensure full_name is set correctly for target
            dict_for_update["full_name"] = target_volume_full_name

            # Handle storage location for external volumes
            source_storage_location = getattr(
                source_volume_info, "storage_location", None
            )
            target_storage_location = None

            # Check if replicate_as_managed is enabled
            if getattr(replication_config, "replicate_as_managed", False):
                self.logger.info(
                    "Creating volume as managed due to replicate_as_managed=true.",
                    extra={
                        "run_id": self.run_id,
                        "operation": "uc_replication",
                    },
                )

                dict_for_creation["volume_type"] = VolumeType.MANAGED
            else:
                if (
                    source_storage_location
                    and source_volume_info.volume_type == VolumeType.EXTERNAL
                ):
                    if self.cloud_url_mapping:
                        # Map external location using utility function
                        target_storage_location = map_cloud_url(
                            source_storage_location, self.cloud_url_mapping
                        )
                        if target_storage_location is None:
                            raise ReplicationError(
                                f"No external location mapping found for source volume storage location: {source_storage_location}. "
                                f"Cannot replicate external volume without proper mapping. "
                                f"Set replicate_as_managed=true to create as managed volume instead."
                            )
                    else:
                        raise ReplicationError(
                            f"Source volume {source_volume_full_name} has storage location: {source_storage_location} "
                            f"but cloud_url_mapping is not configured. "
                            f"Cannot replicate external volume without proper mapping. "
                            f"Set replicate_as_managed=true to create as managed volume instead."
                        )

            dict_for_creation["storage_location"] = target_storage_location

            # Check if target volume already exists
            volume_exists = False
            target_volume_info = None
            try:
                target_volume_info = self.target_dbops.get_volume(
                    target_volume_full_name
                )
                volume_exists = True
                self.logger.info(
                    f"Target volume {target_volume_full_name} already exists, will update properties",
                    extra={"run_id": self.run_id, "operation": "uc_replication"},
                )
            except Exception:
                # Volume doesn't exist, will create it
                pass

            if not volume_exists:
                # Create the volume
                _ = self.target_dbops.create_volume(dict_for_creation)
                self.logger.info(
                    f"Successfully created volume {target_volume_full_name}",
                    extra={"run_id": self.run_id, "operation": "uc_replication"},
                )
            else:
                # Update existing volume properties if needed
                target_volume_for_update = {
                    k: getattr(target_volume_info, k, None)
                    for k, v in target_volume_info.as_dict().items()
                    if k in dict_for_update.keys()
                }

                if dict_for_update != target_volume_for_update:
                    _ = self.target_dbops.update_volume(dict_for_update)
                    self.logger.info(
                        f"Successfully updated volume {target_volume_full_name}",
                        extra={"run_id": self.run_id, "operation": "uc_replication"},
                    )

            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            self.logger.info(
                f"Volume metadata replication completed successfully: {source_volume_full_name} -> {target_volume_full_name} ({duration:.2f}s)",
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )

            run_results.append(
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=volume_name,
                    object_type="volume",
                    status="success",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    details={
                        "source_volume": source_volume_full_name,
                        "target_volume": target_volume_full_name,
                        "source_volume_type": source_volume_info.volume_type.value,
                        "source_storage_location": source_storage_location,
                        "target_storage_location": target_storage_location,
                        "volume_existed": volume_exists,
                    },
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            )

        except Exception as e:
            last_exception = e
            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            if not isinstance(e, ReplicationError):
                e = ReplicationError(
                    f"Volume metadata replication operation failed: {str(e)}"
                )

            error_msg = f"Failed to replicate volume metadata {source_volume_full_name} -> {target_volume_full_name}: {str(e)}"
            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )
            if last_exception:
                error_msg += f" | Last error: {str(last_exception)}"

            run_results.append(
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=volume_name,
                    object_type="volume",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=error_msg,
                    details={
                        "source_volume": source_volume_full_name,
                        "target_volume": target_volume_full_name,
                    },
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            )

        return run_results

    def _uc_replicate_column_comments(
        self,
        schema_name: str,
        table_config: TableConfig,
    ) -> List[RunResult]:
        """
        Replicate column comments from source to target table.

        Args:
            schema_name: Schema name
            table_config: TableConfig object containing table details
        """

        run_results = []
        start_time = datetime.now(timezone.utc)
        query = ""
        attempt = 1
        max_attempts = table_config.retry.max_attempts
        retry = table_config.retry
        last_exception = None
        result = True

        # Use custom retry decorator with logging
        @retry_with_logging(retry, self.logger)
        def column_comment_replication_operation(query: str):
            self.logger.debug(
                f"Executing column comment replication query: {query}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            self.target_spark.sql(query)
            return True

        try:
            table_name = table_config.table_name
            replication_config = table_config.replication_config
            source_catalog = replication_config.source_catalog
            target_catalog = self.catalog_config.catalog_name
            source_table = f"`{source_catalog}`.`{schema_name}`.`{table_name}`"
            target_table = f"`{target_catalog}`.`{schema_name}`.`{table_name}`"
            object_type = "column_comment"

            if not self.source_spark.catalog.tableExists(
                source_table
            ) or not self.target_spark.catalog.tableExists(target_table):
                self.logger.warning(
                    f"Source or target table does not exist for {object_type} replication: `{target_catalog}`.`{schema_name}`.`{table_name}`",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                end_time = datetime.now(timezone.utc)
                duration = (end_time - start_time).total_seconds()

                run_results.append(
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type="column_comment",
                        status="failed",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        error_message="Source or Target table does not exist",
                        details={
                            "source_object": source_table,
                            "target_object": target_table,
                        },
                        attempt_number=1,
                        max_attempts=max_attempts,
                    )
                )
                return run_results

            # Get source and target column comments
            source_comment_maps_list = self.source_dbops.get_column_comments(
                source_catalog, schema_name, table_name
            )
            target_comment_maps_list = self.target_dbops.get_column_comments(
                target_catalog, schema_name, table_name
            )

            (
                uncommon_source_comment_maps_list,
                uncommon_target_comment_maps_list,
            ) = filter_common_maps(source_comment_maps_list, target_comment_maps_list)

            if (
                not uncommon_source_comment_maps_list
                and not uncommon_target_comment_maps_list
            ):
                self.logger.info(
                    f"No uncommon comment found for: {source_table} -> {target_table} "
                    f"Skipping comment replication for this {object_type}",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )
                end_time = datetime.now(timezone.utc)
                duration = (end_time - start_time).total_seconds()
                run_results.append(
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type=object_type,
                        status="success",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        details={
                            "source_object": source_table,
                            "target_object": target_table,
                            "overwrite_comments": replication_config.overwrite_comments,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                )
                return run_results

            merged_comment_maps = merge_maps(
                uncommon_source_comment_maps_list,
                uncommon_target_comment_maps_list,
                replication_config.overwrite_comments,
            )

            table_type = self.source_dbops.get_table_type(source_table)

            comment_list = [
                f"{quote_identifier(k)} COMMENT {quote_string(v)}"
                for k, v in merged_comment_maps.items()
                if v is not None
            ]
            comment_str = ",".join(comment_list)

            if len(comment_list) > 0:
                if (
                    table_type.lower() == "view"
                    or table_type.lower() == "streaming_table"
                ):
                    filtered_comment_maps = {
                        k: v for k, v in merged_comment_maps.items() if v is not None
                    }
                    for name, comment in filtered_comment_maps.items():
                        column = quote_identifier(name)
                        comment_literal = quote_string(comment)
                        query = f"""
                        COMMENT ON COLUMN {target_table}.{column} IS {comment_literal}
                        """
                        if table_type.lower() == "streaming_table":
                            query = f"""
                            ALTER STREAMING TABLE {target_table} ALTER COLUMN {column} COMMENT {comment_literal}
                            """
                        # Execute the replication
                        result, last_exception, attempt, max_attempts = (
                            column_comment_replication_operation(query)
                        )
                elif table_type.lower() in ["managed", "external"]:
                    query = f"""
                    ALTER TABLE {target_table} ALTER COLUMN {comment_str}
                    """

                    # Execute the replication
                    result, last_exception, attempt, max_attempts = (
                        column_comment_replication_operation(query)
                    )
                else:
                    self.logger.warning(
                        f"{object_type} is not supported for {table_type} and are skipped for {source_table} -> {target_table}.Declare {object_type} in DLT pipeline instead",
                        extra={"run_id": self.run_id, "operation": "replication"},
                    )
                    end_time = datetime.now(timezone.utc)
                    duration = (end_time - start_time).total_seconds()
                    return [
                        RunResult(
                            operation_type="uc_replication",
                            catalog_name=target_catalog,
                            schema_name=schema_name,
                            object_name=table_name,
                            object_type=object_type,
                            status="skipped",
                            start_time=start_time.isoformat(),
                            end_time=end_time.isoformat(),
                            duration_seconds=duration,
                            error_message=f"{object_type} is not supported for {table_type}",
                            details={
                                "source_object": source_table,
                                "target_object": target_table,
                                "overwrite_comments": replication_config.overwrite_comments,
                            },
                            attempt_number=attempt,
                            max_attempts=max_attempts,
                        )
                    ]

            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            if result:
                self.logger.info(
                    f"{object_type} replication completed successfully: {source_table} -> {target_table} "
                    f"({duration:.2f}s)",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )

                run_results.append(
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type=object_type,
                        status="success",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        details={
                            "source_object": source_table,
                            "target_object": target_table,
                            "overwrite_comments": replication_config.overwrite_comments,
                            "columns_with_comments": len(comment_list)
                            if comment_list
                            else 0,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                )
                return run_results
        except Exception as e:
            last_exception = e

        # Handle failure case
        end_time = datetime.now(timezone.utc)
        duration = (end_time - start_time).total_seconds()

        error_msg = (
            f"Column comment replication failed {source_table} -> {target_table}"
        )
        if last_exception:
            error_msg += f" | Last error: {str(last_exception)}"

        self.logger.error(
            error_msg,
            extra={"run_id": self.run_id, "operation": "replication"},
        )

        run_results.append(
            RunResult(
                operation_type="uc_replication",
                catalog_name=target_catalog,
                schema_name=schema_name,
                object_name=table_name,
                object_type="column_comment",
                status="failed",
                start_time=start_time.isoformat(),
                end_time=end_time.isoformat(),
                duration_seconds=duration,
                error_message=str(last_exception)
                if last_exception
                else "Unknown error",
                details={
                    "source_object": source_table,
                    "target_object": target_table,
                    "overwrite_comments": replication_config.overwrite_comments,
                },
                attempt_number=1,
                max_attempts=max_attempts,
            )
        )
        return run_results

    def _uc_replicate_ddl(
        self,
        schema_name: str,
        table_config: TableConfig,
    ) -> List[RunResult]:
        """
        Replicate a single object ddl.

        Args:
            schema_config: SchemaConfig object for the schema
            table_config: TableConfig object for the table to replicate
        Returns:
            RunResult object for the replication operation
        """
        start_time = datetime.now(timezone.utc)
        table_name = table_config.table_name
        replication_config = table_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        source_table = f"`{source_catalog}`.`{schema_name}`.`{table_name}`"
        target_table = f"`{target_catalog}`.`{schema_name}`.`{table_name}`"
        max_attempts = table_config.retry.max_attempts
        object_type = "table"

        # Use custom retry decorator with logging
        @retry_with_logging(table_config.retry, self.logger)
        def replication_operation(query: str):
            self.logger.debug(
                f"Executing replication query: {query}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            self.target_spark.sql(query)
            return True

        # Check if source table exists
        if not self.spark.catalog.tableExists(source_table):
            raise TableNotFoundError(f"Source table does not exist: {source_table}")
        # Get source table type to determine replication strategy
        source_table_type = self.db_ops.get_table_type(source_table)

        # Initialised before the try so the failure path can report it even
        # when the error happens before any replication attempt.
        attempt = 1
        try:
            self.logger.info(
                f"Starting replication: {source_table} -> {target_table}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )

            if source_table_type.upper() == "VIEW":
                object_type = "view"
                result, last_exception, attempt, max_attempts, step1_query = (
                    self._uc_replicate_view(
                        source_table,
                        target_table,
                        max_attempts,
                        replication_operation,
                        replication_config,
                    )
                )
            elif source_table_type.upper() in ["MANAGED", "EXTERNAL"]:
                object_type = "table"
                result, last_exception, attempt, max_attempts, step1_query = (
                    self._uc_replicate_table(
                        source_table,
                        target_table,
                        max_attempts,
                        source_table_type.upper(),
                        replication_operation,
                        replication_config,
                    )
                )
            else:
                self.logger.warning(
                    f"Create DDL is not supported for {source_table_type} and are skipped for {source_table} -> {target_table}.",
                    extra={"run_id": self.run_id, "operation": "uc_replication"},
                )
                end_time = datetime.now(timezone.utc)
                duration = (end_time - start_time).total_seconds()
                return [
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type=object_type,
                        status="skipped",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        error_message=f"Create DDL is not supported for {source_table_type}",
                        details={
                            "target_table": target_table,
                            "source_table": source_table,
                            "table_type": source_table_type.lower(),
                        },
                        attempt_number=1,
                        max_attempts=max_attempts,
                    )
                ]

            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            if result:
                self.logger.info(
                    f"Replication completed successfully: {source_table} -> {target_table} "
                    f"({duration:.2f}s)",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )

                return [
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type=object_type,
                        status="success",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        details={
                            "target_table": target_table,
                            "source_table": source_table,
                            "table_type": source_table_type.lower(),
                            "step1_query": step1_query,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                ]

            error_msg = (
                f"Replication failed after {max_attempts} attempts: "
                f"{source_table} -> {target_table}"
            )
            if last_exception:
                error_msg += f" | Last error: {str(last_exception)}"

            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )

            return [
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type=object_type,
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    error_message=error_msg,
                    details={
                        "target_table": target_table,
                        "source_table": source_table,
                        "table_type": source_table_type.lower(),
                        "step1_query": step1_query,
                    },
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]

        except Exception as e:
            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            # Wrap in ReplicationError for better error categorization
            if not isinstance(e, ReplicationError):
                e = ReplicationError(f"Replication operation failed: {str(e)}")

            error_msg = f"Failed to replicate {object_type} {source_table}: {str(e)}"
            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )

            return [
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type=object_type,
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=error_msg,
                    details={
                        "target_table": target_table,
                        "source_table": source_table,
                    },
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]

    def _catalog_reference_map(self, replication_config) -> Dict[str, str]:
        """
        Build the source -> target catalog mapping used to rewrite fully
        qualified references inside replayed view / MV / ST bodies.

        Includes source_catalog -> target catalog_name (when they differ) plus
        any entries from replication_config.catalog_reference_mapping.
        """
        mapping: Dict[str, str] = {}
        extra = getattr(replication_config, "catalog_reference_mapping", None)
        if extra:
            mapping.update(extra)
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        if source_catalog and target_catalog:
            mapping[source_catalog] = target_catalog
        return mapping

    def _uc_replicate_view(
        self,
        source_table: str,
        target_table: str,
        max_attempts: int,
        replication_operation,
        replication_config,
    ) -> List[RunResult]:
        """
        Replicate a single view using create or replace.

        Args:
            source_table: Full source table name
            target_table: Full target table name
            max_attempts: Maximum number of retry attempts
            replication_operation: Function to execute the replication operation

        Returns:
            Tuple containing:
                - result: Boolean indicating success or failure
                - last_exception: Last exception encountered, if any
                - attempt: Number of attempts made
                - max_attempts: Maximum number of attempts allowed
                - step1_query: The query used for replication
        """

        step1_query = None
        attempt = 1

        view_stmt = self.source_dbops.show_create_table_ddl(source_table)
        view_stmt = rewrite_catalog_references(
            view_stmt, self._catalog_reference_map(replication_config)
        )

        if replication_config.create_or_replace_view:
            step1_query = view_stmt.replace(
                view_stmt.split("(", maxsplit=1)[0],
                f"CREATE OR REPLACE VIEW {target_table} ",
            )
        else:
            step1_query = view_stmt.replace(
                view_stmt.split("(", maxsplit=1)[0],
                f"CREATE VIEW IF NOT EXISTS {target_table} ",
            )

        (
            result,
            last_exception,
            attempt,
            max_attempts,
        ) = replication_operation(step1_query)

        return result, last_exception, attempt, max_attempts, step1_query

    def _uc_replicate_table(
        self,
        source_table: str,
        target_table: str,
        max_attempts: int,
        table_type: str,
        replication_operation,
        replication_config,
    ) -> List[RunResult]:
        """
        Replicate a single table using create or replace.

        Args:
            source_table: Full source table name
            target_table: Full target table name
            max_attempts: Maximum number of retry attempts
            replication_operation: Function to execute the replication operation
        Returns:
            Tuple containing:
                - result: Boolean indicating success or failure
                - last_exception: Last exception encountered, if any
                - attempt: Number of attempts made
                - max_attempts: Maximum number of attempts allowed
                - step1_query: The query used for replication
        """

        step1_query = None
        attempt = 1
        table_stmt = self.source_dbops.show_create_table_ddl(source_table)

        if replication_config.create_or_replace_table:
            step1_query = table_stmt.replace(
                table_stmt.split("(", maxsplit=1)[0],
                f"CREATE OR REPLACE TABLE {target_table} ",
            )
        else:
            step1_query = table_stmt.replace(
                table_stmt.split("(", maxsplit=1)[0],
                f"CREATE TABLE IF NOT EXISTS {target_table} ",
            )
        step1_query = self._clean_table_ddl(
            step1_query, source_table, target_table, replication_config
        )
        if table_type == "EXTERNAL":
            if replication_config.replicate_as_managed:
                self.logger.info(
                    f"Replicating {source_table} as managed. Removing LOCATION clause from DDL. Set replicate_as_managed to false to retain external table.",
                )
                # Remove LOCATION clause from DDL
                pattern = r"""\bLOCATION\s*(['"])[^'"]*\1"""

                step1_query = re.sub(pattern, "", step1_query, flags=re.IGNORECASE)
            else:
                # Map external location if needed
                step1_query = replace_cloud_url(
                    step1_query, self.cloud_url_mapping, first_only=True
                )
        (
            result,
            last_exception,
            attempt,
            max_attempts,
        ) = replication_operation(step1_query)

        return result, last_exception, attempt, max_attempts, step1_query

    def _clean_table_ddl(
        self,
        ddl: str,
        source_table: str,
        target_table: str,
        replication_config,
    ) -> str:
        """
        Remove content from source table DDL that cannot be replayed on target:
        engine-derived TBLPROPERTIES and, if configured, inline column masks and
        row filters.
        """
        ddl, removed_props = strip_unreplayable_tblproperties(ddl)
        if removed_props:
            self.logger.debug(
                f"Removed un-replayable table properties from DDL of {source_table}: "
                f"{', '.join(removed_props)}",
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )

        if getattr(replication_config, "strip_inline_masks_and_row_filters", True):
            ddl, removed_clauses = strip_inline_masks_and_row_filters(ddl)
            if removed_clauses:
                self.logger.warning(
                    f"Target table {target_table} will be created WITHOUT the column "
                    f"masks / row filters defined on source {source_table}: "
                    f"{'; '.join(removed_clauses)}. Set "
                    f"strip_inline_masks_and_row_filters to false to keep them "
                    f"(the referenced functions must exist on target).",
                    extra={"run_id": self.run_id, "operation": "uc_replication"},
                )
        return ddl

    def _uc_replicate_sql_st_mv(
        self,
        schema_name: str,
        table_config: TableConfig,
    ) -> List[RunResult]:
        """
        Replicate a single sql streaming table or materialized view.

        Args:
            schema_name: Name of the schema
            table_config: TableConfig object for the table to replicate
        Returns:
            RunResult object for the replication operation
        """
        start_time = datetime.now(timezone.utc)
        table_name = table_config.table_name
        replication_config = table_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        source_table = f"`{source_catalog}`.`{schema_name}`.`{table_name}`"
        target_table = f"`{target_catalog}`.`{schema_name}`.`{table_name}`"
        max_attempts = table_config.retry.max_attempts
        response_backoff = 10

        # Use custom retry decorator with logging
        @retry_with_logging(table_config.retry, self.logger)
        def replication_operation(query: str):
            self.logger.debug(
                f"Executing replication query: {query}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )
            resp = self.target_workspace_client.statement_execution.execute_statement(
                warehouse_id=self.target_databricks_config.warehouse_id,
                wait_timeout="0s",
                on_wait_timeout=ExecuteStatementRequestOnWaitTimeout("CONTINUE"),
                disposition=Disposition("EXTERNAL_LINKS"),
                statement=query,
            )

            while resp.status.state in {StatementState.PENDING, StatementState.RUNNING}:
                resp = self.target_workspace_client.statement_execution.get_statement(
                    resp.statement_id
                )
                sleep(response_backoff)

            if resp.status.state != StatementState.SUCCEEDED:
                raise ReplicationError(f"{resp.status.error.message}")
            return True

        source_table_type = self.db_ops.get_table_type(source_table)
        object_type = source_table_type.lower()
        if source_table_type.upper() not in ["MATERIALIZED_VIEW", "STREAMING_TABLE"]:
            self.logger.warning(
                f"Create DDL is not supported for {source_table_type} and are skipped for {source_table} -> {target_table}.",
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )
            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()
            return [
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type=object_type,
                    status="skipped",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=f"Create DDL is not supported for {source_table_type}",
                    details={
                        "target_table": target_table,
                        "source_table": source_table,
                        "table_type": source_table_type.lower(),
                    },
                    attempt_number=1,
                    max_attempts=max_attempts,
                )
            ]

        # Check if source view definition
        view_definition = self.db_ops.get_view_definition(source_table)

        if view_definition is None:
            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()
            return [
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type=object_type,
                    status="skipped",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=f"SQL definition not found. Only SQL {source_table_type.lower()} supported. Use DLT pipeline to create non-sql {source_table_type.lower()} instead.",
                    details={
                        "target_table": target_table,
                        "source_table": source_table,
                        "table_type": source_table_type.lower(),
                    },
                    attempt_number=1,
                    max_attempts=max_attempts,
                )
            ]

        # Initialised before the try so the failure path can report it even
        # when the error happens before any replication attempt.
        attempt = 1
        try:
            self.logger.info(
                f"Starting replication: {source_table} -> {target_table} with SQL warehouse {self.target_databricks_config.warehouse_id}",
                extra={"run_id": self.run_id, "operation": "replication"},
            )

            if source_table_type.upper() == "MATERIALIZED_VIEW":
                result, last_exception, attempt, max_attempts, step1_query = (
                    self._uc_replicate_sql_materialized_view(
                        source_table,
                        target_table,
                        max_attempts,
                        replication_operation,
                        replication_config,
                    )
                )
            else:
                result, last_exception, attempt, max_attempts, step1_query = (
                    self._uc_replicate_sql_streaming_table(
                        source_table,
                        target_table,
                        max_attempts,
                        replication_operation,
                        replication_config,
                    )
                )

            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            if result:
                self.logger.info(
                    f"Replication completed successfully: {source_table} -> {target_table} "
                    f"({duration:.2f}s)",
                    extra={"run_id": self.run_id, "operation": "replication"},
                )

                return [
                    RunResult(
                        operation_type="uc_replication",
                        catalog_name=target_catalog,
                        schema_name=schema_name,
                        object_name=table_name,
                        object_type=object_type,
                        status="success",
                        start_time=start_time.isoformat(),
                        end_time=end_time.isoformat(),
                        duration_seconds=duration,
                        details={
                            "target_table": target_table,
                            "source_table": source_table,
                            "table_type": source_table_type.lower(),
                            "step1_query": step1_query,
                        },
                        attempt_number=attempt,
                        max_attempts=max_attempts,
                    )
                ]

            error_msg = (
                f"Replication failed after {max_attempts} attempts: "
                f"{source_table} -> {target_table}"
            )
            if last_exception:
                error_msg += f" | Last error: {str(last_exception)}"

            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )

            return [
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type=object_type,
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    error_message=error_msg,
                    details={
                        "target_table": target_table,
                        "source_table": source_table,
                        "table_type": source_table_type.lower(),
                        "step1_query": step1_query,
                    },
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]

        except Exception as e:
            end_time = datetime.now(timezone.utc)
            duration = (end_time - start_time).total_seconds()

            # Wrap in ReplicationError for better error categorization
            if not isinstance(e, ReplicationError):
                e = ReplicationError(f"Replication operation failed: {str(e)}")

            error_msg = f"Failed to replicate {object_type} {source_table}: {str(e)}"
            self.logger.error(
                error_msg,
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )

            return [
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=target_catalog,
                    schema_name=schema_name,
                    object_name=table_name,
                    object_type=object_type,
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=error_msg,
                    details={
                        "target_table": target_table,
                        "source_table": source_table,
                    },
                    attempt_number=attempt,
                    max_attempts=max_attempts,
                )
            ]

    def _uc_replicate_sql_materialized_view(
        self,
        source_table: str,
        target_table: str,
        max_attempts: int,
        replication_operation,
        replication_config,
    ) -> List[RunResult]:
        """
        Replicate a single materialized view using create or replace.

        Args:
            source_table: Full source table name
            target_table: Full target table name
            max_attempts: Maximum number of retry attempts
            replication_operation: Function to execute the replication operation

        Returns:
            Tuple containing:
                - result: Boolean indicating success or failure
                - last_exception: Last exception encountered, if any
                - attempt: Number of attempts made
                - max_attempts: Maximum number of attempts allowed
                - step1_query: The query used for replication
        """

        step1_query = None
        attempt = 1
        table_stmt = self.source_dbops.show_create_table_ddl(source_table)
        table_stmt = rewrite_catalog_references(
            table_stmt, self._catalog_reference_map(replication_config)
        )

        if replication_config.create_or_replace_materialized_view:
            step1_query = table_stmt.replace(
                table_stmt.split("(", maxsplit=1)[0],
                f"CREATE OR REPLACE MATERIALIZED VIEW {target_table} ",
            )
        else:
            step1_query = table_stmt.replace(
                table_stmt.split("(", maxsplit=1)[0],
                f"CREATE MATERIALIZED VIEW IF NOT EXISTS {target_table} ",
            )
        (
            result,
            last_exception,
            attempt,
            max_attempts,
        ) = replication_operation(step1_query)

        return result, last_exception, attempt, max_attempts, step1_query

    def _uc_replicate_sql_streaming_table(
        self,
        source_table: str,
        target_table: str,
        max_attempts: int,
        replication_operation,
        replication_config,
    ) -> List[RunResult]:
        """
        Replicate a single streaming table using create or replace.

        Args:
            source_table: Full source table name
            target_table: Full target table name
            max_attempts: Maximum number of retry attempts
            replication_operation: Function to execute the replication operation
        Returns:
            Tuple containing:
                - result: Boolean indicating success or failure
                - last_exception: Last exception encountered, if any
                - attempt: Number of attempts made
                - max_attempts: Maximum number of attempts allowed
                - step1_query: The query used for replication
        """

        step1_query = None
        attempt = 1
        table_stmt = self.source_dbops.show_create_table_ddl(source_table)
        table_stmt = rewrite_catalog_references(
            table_stmt, self._catalog_reference_map(replication_config)
        )

        if replication_config.create_or_replace_streaming_table:
            step1_query = table_stmt.replace(
                table_stmt.split("(", maxsplit=1)[0],
                f"CREATE OR REPLACE STREAMING TABLE {target_table} ",
            )
        else:
            step1_query = table_stmt.replace(
                table_stmt.split("(", maxsplit=1)[0],
                f"CREATE STREAMING TABLE IF NOT EXISTS {target_table} ",
            )
        # Map external location if needed
        step1_query = replace_cloud_url(
            step1_query, self.cloud_url_mapping, first_only=False
        )
        (
            result,
            last_exception,
            attempt,
            max_attempts,
        ) = replication_operation(step1_query)

        return result, last_exception, attempt, max_attempts, step1_query

    def _function_run_result(
        self,
        schema_name: str,
        object_name: str,
        object_type: str,
        status: str,
        start_time: datetime,
        details: dict,
        max_attempts: int,
        error_message: str = None,
        attempt: int = 1,
    ) -> RunResult:
        end_time = datetime.now(timezone.utc)
        return RunResult(
            operation_type="uc_replication",
            catalog_name=self.catalog_config.catalog_name,
            schema_name=schema_name,
            object_name=object_name,
            object_type=object_type,
            status=status,
            start_time=start_time.isoformat(),
            end_time=end_time.isoformat(),
            duration_seconds=(end_time - start_time).total_seconds(),
            error_message=error_message,
            details=details,
            attempt_number=attempt,
            max_attempts=max_attempts,
        )

    def _list_source_functions(
        self, schema_config: SchemaConfig, object_type: str
    ) -> tuple:
        """List functions in the source schema.

        Returns (function_names, failed_results); failed_results holds one
        failed RunResult when listing fails, else it is empty.
        """
        start_time = datetime.now(timezone.utc)
        schema_name = schema_config.schema_name
        source_catalog = schema_config.replication_config.source_catalog
        try:
            return (
                self.source_dbops.get_functions_in_schema(source_catalog, schema_name),
                [],
            )
        except Exception as e:
            error_msg = (
                f"Failed to list functions in {source_catalog}.{schema_name}: {str(e)}"
            )
            self.logger.error(
                error_msg, extra={"run_id": self.run_id, "operation": "uc_replication"}
            )
            return [], [
                self._function_run_result(
                    schema_name=schema_name,
                    object_name=schema_name,
                    object_type=object_type,
                    status="failed",
                    start_time=start_time,
                    details={"source_schema": f"{source_catalog}.{schema_name}"},
                    max_attempts=schema_config.retry.max_attempts,
                    error_message=error_msg,
                )
            ]

    def _uc_replicate_functions(self, schema_config: SchemaConfig) -> List[RunResult]:
        """Replicate all UC functions in a schema by rebuilding their
        CREATE FUNCTION DDL from source metadata (Databricks SDK)."""
        function_names, results = self._list_source_functions(schema_config, "function")
        if function_names:
            self.logger.info(
                f"Replicating {len(function_names)} functions in schema "
                f"{self.catalog_config.catalog_name}.{schema_config.schema_name}",
                extra={"run_id": self.run_id, "operation": "uc_replication"},
            )
        for function_name in function_names:
            results.append(self._uc_replicate_function(schema_config, function_name))
        return results

    def _uc_replicate_function(
        self, schema_config: SchemaConfig, function_name: str
    ) -> RunResult:
        """Replicate a single UC function (SQL scalar, SQL table-valued or
        Python UDF)."""
        start_time = datetime.now(timezone.utc)
        schema_name = schema_config.schema_name
        replication_config = schema_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        source_function = ".".join(
            quote_identifier(n) for n in (source_catalog, schema_name, function_name)
        )
        target_function = ".".join(
            quote_identifier(n) for n in (target_catalog, schema_name, function_name)
        )
        max_attempts = schema_config.retry.max_attempts
        details = {
            "source_function": source_function,
            "target_function": target_function,
        }

        def _result(status, error_message=None, attempt=1):
            return self._function_run_result(
                schema_name,
                function_name,
                "function",
                status,
                start_time,
                details,
                max_attempts,
                error_message=error_message,
                attempt=attempt,
            )

        try:
            function_info = self.source_dbops.get_function_info(
                source_catalog, schema_name, function_name
            )
            if function_info is None:
                return _result(
                    "failed", f"Source function not found: {source_function}"
                )
            try:
                ddl = build_create_function_ddl(
                    function=function_info,
                    target_full_name=target_function,
                    create_or_replace=bool(
                        getattr(replication_config, "create_or_replace_function", True)
                    ),
                    # Rewrite fully qualified references in SQL bodies when the
                    # target catalog is renamed (same mapping as views/MV/ST).
                    catalog_map=self._catalog_reference_map(replication_config),
                )
            except UnsupportedFunctionError as e:
                self.logger.warning(
                    f"Skipping function {source_function}: {str(e)}",
                    extra={"run_id": self.run_id, "operation": "uc_replication"},
                )
                return _result("skipped", str(e))
            details["step1_query"] = ddl

            @retry_with_logging(schema_config.retry, self.logger)
            def replication_operation(query: str):
                self.logger.debug(
                    f"Executing function DDL: {query}",
                    extra={"run_id": self.run_id, "operation": "uc_replication"},
                )
                self.target_spark.sql(query)
                return True

            result, last_exception, attempt, max_attempts = replication_operation(ddl)
            if result:
                self.logger.info(
                    f"Function replicated: {source_function} -> {target_function}",
                    extra={"run_id": self.run_id, "operation": "uc_replication"},
                )
                return _result("success", attempt=attempt)
            error_msg = (
                f"Function replication failed after {max_attempts} attempts: "
                f"{source_function} -> {target_function}"
            )
            if last_exception:
                error_msg += f" | Last error: {str(last_exception)}"
            self.logger.error(
                error_msg, extra={"run_id": self.run_id, "operation": "uc_replication"}
            )
            return _result("failed", error_msg, attempt=attempt)
        except Exception as e:
            error_msg = f"Failed to replicate function {source_function}: {str(e)}"
            self.logger.error(
                error_msg, extra={"run_id": self.run_id, "operation": "uc_replication"}
            )
            return _result("failed", error_msg)

    def _uc_replicate_function_grants(
        self, schema_config: SchemaConfig
    ) -> List[RunResult]:
        """Replicate grants (e.g. EXECUTE) on all UC functions in a schema."""
        function_names, results = self._list_source_functions(
            schema_config, "function_grant"
        )
        schema_name = schema_config.schema_name
        replication_config = schema_config.replication_config
        source_catalog = replication_config.source_catalog
        target_catalog = self.catalog_config.catalog_name
        for function_name in function_names:
            start_time = datetime.now(timezone.utc)
            source_full = f"{source_catalog}.{schema_name}.{function_name}"
            target_full = f"{target_catalog}.{schema_name}.{function_name}"
            if not self.target_dbops.if_function_exists(
                ".".join(
                    quote_identifier(n)
                    for n in (target_catalog, schema_name, function_name)
                )
            ):
                self.logger.warning(
                    f"Target function does not exist for function_grant replication: {target_full}",
                    extra={"run_id": self.run_id, "operation": "uc_replication"},
                )
                results.append(
                    self._function_run_result(
                        schema_name,
                        function_name,
                        "function_grant",
                        "failed",
                        start_time,
                        {"source_object": source_full, "target_object": target_full},
                        schema_config.retry.max_attempts,
                        error_message="Target function does not exist",
                    )
                )
                continue
            results.append(
                self._replicate_grants(
                    object_type="function_grant",
                    securable_type="FUNCTION",
                    source_full_name=source_full,
                    target_full_name=target_full,
                    target_catalog=target_catalog,
                    schema_name=schema_name,
                    object_name=function_name,
                    retry=schema_config.retry,
                    overwrite_grants=bool(
                        getattr(replication_config, "overwrite_grants", False)
                    ),
                )
            )
        return results
