"""
Provider factory for creating and managing data replication operations.

This module provides a factory class that creates provider instances and manages
the execution of backup, replication, and reconciliation operations.
"""

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Callable, List, Optional, Set, Type

from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import (
    AwsIamRoleRequest,
    AzureManagedIdentityRequest,
    DatabricksGcpServiceAccountRequest,
)

from ..audit.audit_logger import AuditLogger
from ..audit.logger import DataReplicationLogger
from ..config.models import (
    ReplicationSystemConfig,
    RunResult,
    RunSummary,
    TargetCatalogConfig,
    UCObjectType,
)
from ..constants import (
    DICT_FOR_CREATION_EXTERNAL_LOCATION,
    DICT_FOR_CREATION_STORAGE_CREDENTIAL,
    DICT_FOR_CREATION_TAG_POLICY,
    DICT_FOR_UPDATE_EXTERNAL_LOCATION,
    DICT_FOR_UPDATE_STORAGE_CREDENTIAL,
)
from ..databricks_operations import DatabricksOperations
from ..utils import (
    create_workspace_client,
    map_cloud_url,
    unwrap_retry_error,
)

if TYPE_CHECKING:
    from .base_provider import BaseProvider


@dataclass
class TagPolicyPlan:
    """Outcome of merging a source tag policy into an existing target policy."""

    new_description: Optional[str]  # None: leave the target description alone
    new_values: List[str]  # full allowed-value list to send to the target
    added: List[str]
    removed: List[str]
    kept: List[str]  # target-only values retained (add-only, or assigned)
    update_mask: Optional[str]  # None: target already matches, no update
    in_use_check: str  # "not_needed" | "ok" | "failed"
    in_use_error: Optional[str] = None
    warnings: List[str] = field(default_factory=list)
    # True when the target allows no values at all (every assignment is
    # rejected). Add-only then opens the policy to the source values.
    target_had_no_values: bool = False


def _plan_tag_policy_update(
    *,
    source_description: Optional[str],
    source_values: Optional[List[str]],
    target_description: Optional[str],
    target_values: Optional[List[str]],
    overwrite: bool,
    get_assigned_values: Callable[[], Set[str]],
) -> TagPolicyPlan:
    """
    Decide how to bring an existing target tag policy in line with the source.

    Add-only (overwrite=False): values are only added, never removed; the
    description is only filled when the target's is empty.

    Overwrite (overwrite=True): the description follows the source and target-only
    values are removed, except values assigned on the target. If the assignment
    lookup fails, every target-only value is kept (fail closed) and the failure is
    reported in the plan.

    get_assigned_values is only invoked when overwrite is set and the target has
    values the source lacks.
    """
    src = list(dict.fromkeys(source_values or []))
    tgt = list(dict.fromkeys(target_values or []))
    src_set, tgt_set = set(src), set(tgt)
    added = [v for v in src if v not in tgt_set]
    target_only = [v for v in tgt if v not in src_set]

    in_use_check = "not_needed"
    in_use_error = None
    warnings: List[str] = []

    target_had_no_values = not tgt
    if target_had_no_values and added and not overwrite:
        warnings.append(
            f"target allows no values, so adding {added} makes them the only "
            "allowed values on target"
        )

    if overwrite:
        if target_only:
            try:
                assigned = set(get_assigned_values())
                in_use_check = "ok"
            except Exception as e:
                assigned = set(target_only)
                in_use_check = "failed"
                in_use_error = str(e)
                warnings.append(
                    f"Could not read assigned values ({in_use_error}); keeping "
                    f"target-only values {target_only} instead of removing them"
                )
        else:
            assigned = set()
        kept = [v for v in target_only if v in assigned]
        removed = [v for v in target_only if v not in assigned]
        new_values = src + kept
        new_description = (
            source_description
            if source_description and source_description != target_description
            else None
        )
    else:
        kept = target_only
        removed = []
        new_values = tgt + added
        new_description = (
            source_description
            if not target_description and source_description
            else None
        )

    values_changed = set(new_values) != tgt_set
    fields = []
    if new_description is not None:
        fields.append("description")
    if values_changed:
        fields.append("values")

    return TagPolicyPlan(
        new_description=new_description,
        new_values=new_values,
        added=added,
        removed=removed,
        kept=kept,
        update_mask=",".join(fields) or None,
        in_use_check=in_use_check,
        in_use_error=in_use_error,
        warnings=warnings,
        target_had_no_values=target_had_no_values,
    )


def _tag_value_names(values) -> List[str]:
    """Extract allowed value names from SDK Value objects."""
    return [v.name for v in (values or []) if getattr(v, "name", None)]


class ProviderFactory:
    """
    Factory class for creating and managing data replication operations.

    Creates provider instances for different operation types (backup, replication,
    reconciliation) and manages their execution with audit logging capabilities.
    """

    # Valid operation types
    VALID_OPERATIONS = {"backup", "replication", "reconciliation"}

    def __init__(
        self,
        operation_type: str,
        config: ReplicationSystemConfig,
        spark: DatabricksSession,
        logging_spark: DatabricksSession,
        workspace_client: WorkspaceClient,
        logger: DataReplicationLogger,
        run_id: Optional[str] = None,
    ):
        """
        Initialize the provider factory.

        Args:
            operation_type: Type of operation ("backup", "replication", "reconciliation")
            config: System configuration
            spark: Spark session for database operations
            logging_spark: Spark session for logging
            logger: Logger instance
            run_id: Optional run identifier
        """
        if operation_type not in self.VALID_OPERATIONS:
            raise ValueError(
                f"Invalid operation type: {operation_type}. "
                f"Must be one of: {list(self.VALID_OPERATIONS)}"
            )

        self._operation_type = operation_type
        self.config = config
        self.spark = spark
        self.logging_spark = logging_spark
        self.workspace_client = workspace_client
        self.logger = logger
        self.run_id = run_id or str(uuid.uuid4())
        self.db_ops = DatabricksOperations(spark, logger)
        self.db_ops_logging = DatabricksOperations(logging_spark, logger)
        self.completed_run_results: List[RunResult] = []
        self.target_db_ops = None

        # Initialize AuditLogger if audit table is configured
        self.audit_logger: Optional[AuditLogger] = None
        if self.config.audit_config and self.config.audit_config.audit_table:
            # Convert config to dict for logging
            config_dict = (
                self.config.model_dump()
                if hasattr(self.config, "model_dump")
                else self.config.dict()
            )
            self.audit_logger = AuditLogger(
                spark=self.logging_spark,
                db_ops=self.db_ops_logging,
                logger=self.logger,
                run_id=self.run_id,
                create_audit_catalog=self.config.audit_config.create_audit_catalog,
                audit_table=self.config.audit_config.audit_table,
                audit_catalog_location=self.config.audit_config.audit_catalog_location,
                config_details=config_dict,
            )

        # Create source and target workspace client for metastore-level replication
        # (storage credential, external location, tag policy).
        if self._operation_type == "replication" and (
            self.config.uc_object_types
            and (
                UCObjectType.STORAGE_CREDENTIAL in self.config.uc_object_types
                or UCObjectType.EXTERNAL_LOCATION in self.config.uc_object_types
                or UCObjectType.TAG_POLICY in self.config.uc_object_types
                or UCObjectType.ALL in self.config.uc_object_types
            )
        ):
            self.source_workspace_client = create_workspace_client(
                host=self.config.source_databricks_connect_config.host,
                secret_config=self.config.source_databricks_connect_config.token,
                workspace_client=self.workspace_client,
                auth_type=self.config.source_databricks_connect_config.auth_type,
            )
            self.source_db_ops = DatabricksOperations(
                spark=None,
                logger=self.logger,
                workspace_client=self.source_workspace_client,
            )
            self.target_workspace_client = create_workspace_client(
                host=self.config.target_databricks_connect_config.host,
                secret_config=self.config.target_databricks_connect_config.token,
                workspace_client=self.workspace_client,
                auth_type=self.config.target_databricks_connect_config.auth_type,
            )
            # Target Spark session is needed for information_schema reads
            # (tag policy assignment check).
            self.target_db_ops = DatabricksOperations(
                spark=self.spark,
                logger=self.logger,
                workspace_client=self.target_workspace_client,
            )

        # Create or get target sql warehouse id for sql materialized view replication
        if self._operation_type == "replication" and (
            self.config.uc_object_types
            and (
                UCObjectType.MATERIALIZED_VIEW in self.config.uc_object_types
                or UCObjectType.STREAMING_TABLE in self.config.uc_object_types
                or UCObjectType.ALL in self.config.uc_object_types
            )
            and self.config.target_databricks_connect_config.warehouse_id is None
            and self.config.target_databricks_connect_config.warehouse_config
        ):
            if self.target_db_ops is None:
                self.target_workspace_client = create_workspace_client(
                    host=self.config.target_databricks_connect_config.host,
                    secret_config=self.config.target_databricks_connect_config.token,
                    workspace_client=self.workspace_client,
                    auth_type=self.config.target_databricks_connect_config.auth_type,
                )
                self.target_db_ops = DatabricksOperations(
                    spark=None,
                    logger=self.logger,
                    workspace_client=self.target_workspace_client,
                )
            self.logger.info("Creating or getting target SQL warehouse...")
            (
                self.config.target_databricks_connect_config.warehouse_id,
                self.config.target_databricks_connect_config.warehouse_config.name,
            ) = self.target_db_ops.create_or_get_sql_warehouse(
                self.config.target_databricks_connect_config.warehouse_config.model_dump()
            )
            self.logger.info(
                f"SQL warehouse {self.config.target_databricks_connect_config.warehouse_id} ({self.config.target_databricks_connect_config.warehouse_config.name}) ready for use."
            )

    def get_operation_name(self) -> str:
        """Get the name of the operation for logging purposes."""
        return self._operation_type

    def is_catalog_enabled(self, catalog: TargetCatalogConfig) -> bool:
        """Check if the operation is enabled for the given catalog."""
        if self._operation_type == "backup":
            return bool(catalog.backup_config and catalog.backup_config.enabled)
        elif self._operation_type == "replication":
            return bool(
                catalog.replication_config and catalog.replication_config.enabled
            )
        elif self._operation_type == "reconciliation":
            return bool(
                catalog.reconciliation_config and catalog.reconciliation_config.enabled
            )
        return False

    def create_provider(self, catalog: TargetCatalogConfig) -> "BaseProvider":
        """Create a provider instance for the given catalog."""
        # Lazy import to avoid circular imports
        from .base_provider import BaseProvider

        provider_class: Type[BaseProvider]
        if self._operation_type == "backup":
            from .backup_provider import BackupProvider

            provider_class = BackupProvider
        elif self._operation_type == "replication":
            from .replication_provider import ReplicationProvider

            provider_class = ReplicationProvider
        elif self._operation_type == "reconciliation":
            from .reconciliation_provider import ReconciliationProvider

            provider_class = ReconciliationProvider
        else:
            raise ValueError(f"Unknown operation type: {self._operation_type}")

        return provider_class(
            self.spark,
            self.logger,
            self.db_ops,
            self.workspace_client,
            self.run_id,
            catalog,
            self.config.source_databricks_connect_config,
            self.config.target_databricks_connect_config,
            self.config.cloud_url_mapping,
            self.audit_logger,
            self.completed_run_results,
            self.config.principal_mapping,
        )

    def create_summary(
        self,
        start_time: datetime,
        results: List[RunResult],
        operation_type: str = "operation",
        error_message: Optional[str] = None,
    ) -> RunSummary:
        """
        Create a run summary object.

        Args:
            start_time: Operation start time
            results: List of operation results
            operation_type: Type of operation (backup, replication, etc.)
            error_message: Optional error message
        """
        end_time = datetime.now(timezone.utc)
        duration = (end_time - start_time).total_seconds()

        # Calculate summary statistics
        successful_operations = sum(
            1 for r in results if results and r.status == "success"
        )
        failed_operations = sum(1 for r in results if results and r.status == "failed")
        skipped_operations = sum(
            1 for r in results if results and r.status == "skipped"
        )
        total_operations = len(results) if results else 0

        if error_message:
            # The operation itself aborted (not just individual objects).
            status = "failed"
        elif failed_operations == 0:
            status = "completed"
        else:
            status = "completed_with_failures"

        # Count unique catalogs, schemas, and tables
        catalogs = set(r.catalog_name for r in results if results and r.catalog_name)
        schemas = set(
            f"{r.catalog_name}.{r.schema_name}"
            for r in results
            if results and r.schema_name
        )
        objects = set(
            f"{r.catalog_name}.{r.schema_name}.{r.object_name}"
            for r in results
            if results and r.object_name
        )

        success_rate = (
            (successful_operations / total_operations * 100)
            if total_operations > 0
            else 0
        )
        summary_text = (
            f"{operation_type.title()} operation completed in {duration:.1f}s. "
            f"Processed {len(catalogs)} catalogs, {len(schemas)} schemas, {len(objects)} objects, "
            f"{total_operations} operations:{successful_operations} successful, {failed_operations} failed,{skipped_operations} skipped. Success rate: {successful_operations}/"
            f"{total_operations} ({success_rate:.1f}%)"
        )
        if error_message:
            summary_text += f" Error: {error_message}"

        return RunSummary(
            run_id=self.run_id,
            start_time=start_time.isoformat(),
            end_time=end_time.isoformat(),
            duration=duration,
            status=status,
            total_catalogs=len(catalogs),
            total_schemas=len(schemas),
            total_tables=len(objects),
            successful_operations=successful_operations,
            failed_operations=failed_operations,
            summary=summary_text,
        )

    def log_run_summary(
        self, summary: RunSummary, operation_type: str = "operation"
    ) -> None:
        """
        Log run summary to audit tables.

        Args:
            summary: Run summary to log
            operation_type: Type of operation for audit logging
        """
        try:
            # Log to standard logger
            self.logger.info(f"{operation_type.title()} summary: {summary.summary}")

            # Log to audit table if AuditLogger is available
            if self.audit_logger:
                try:
                    # Parse timestamps
                    start_dt = datetime.fromisoformat(
                        summary.start_time.replace("Z", "+00:00")
                    )
                    end_dt = None
                    if summary.end_time:
                        end_dt = datetime.fromisoformat(
                            summary.end_time.replace("Z", "+00:00")
                        )
                    else:
                        end_dt = datetime.now(timezone.utc)

                    # Create summary details as JSON
                    summary_details = {
                        "total_catalogs": summary.total_catalogs,
                        "total_schemas": summary.total_schemas,
                        "total_objects": summary.total_tables,
                        "successful_operations": summary.successful_operations,
                        "failed_operations": summary.failed_operations,
                        "summary_text": summary.summary,
                    }

                    self.audit_logger.log_operation(
                        operation_type=f"{operation_type}_summary",
                        catalog_name="ALL",
                        schema_name="ALL",
                        object_name="ALL",
                        object_type="ALL",
                        status=summary.status,
                        start_time=start_dt,
                        end_time=end_dt,
                        duration_seconds=summary.duration or 0.0,
                        error_message=None,
                        details=json.dumps(summary_details),
                        attempt_number=1,
                        max_attempts=1,
                    )
                except Exception as audit_error:
                    self.logger.warning(
                        f"Failed to write audit log for {operation_type} summary: {str(audit_error)}"
                    )

        except Exception as e:
            self.logger.error(f"Failed to log run summary: {str(e)}")

    def run_operations(self) -> RunSummary:
        """
        Run operations for all configured catalogs.

        Returns:
            RunSummary with operation results
        """
        start_time = datetime.now(timezone.utc)
        operation_name = self.get_operation_name()

        self.logger.info(
            f"Starting {operation_name} operations (run_id: {self.run_id})"
        )

        try:
            # Check if storage credential replication is needed (only for replication operations)
            # Only check system-level uc_object_types
            if (
                self._operation_type == "replication"
                and self.config.uc_object_types
                and (
                    UCObjectType.STORAGE_CREDENTIAL in self.config.uc_object_types
                    or UCObjectType.ALL in self.config.uc_object_types
                )
            ):
                storage_credential_results = self._replicate_storage_credentials()
                self.completed_run_results.extend(storage_credential_results)
                if storage_credential_results:
                    self.audit_logger.log_results(storage_credential_results)
                if UCObjectType.ALL not in self.config.uc_object_types:
                    self.config.uc_object_types.remove(UCObjectType.STORAGE_CREDENTIAL)
                # immediately return if no other object types to process
                if len(self.config.uc_object_types) == 0:
                    summary = self.create_summary(
                        start_time, self.completed_run_results, operation_name
                    )
                    # Log final summary
                    self.log_run_summary(summary, operation_name)
                    return summary

            # Check if external location replication is needed (only for replication operations)
            # Only check system-level uc_object_types
            if (
                self._operation_type == "replication"
                and self.config.uc_object_types
                and (
                    UCObjectType.EXTERNAL_LOCATION in self.config.uc_object_types
                    or UCObjectType.ALL in self.config.uc_object_types
                )
            ):
                external_location_results = self._replicate_external_locations()
                self.completed_run_results.extend(external_location_results)
                if external_location_results:
                    self.audit_logger.log_results(external_location_results)
                if UCObjectType.ALL not in self.config.uc_object_types:
                    self.config.uc_object_types.remove(UCObjectType.EXTERNAL_LOCATION)
                # immediately return if no other object types to process
                if len(self.config.uc_object_types) == 0:
                    summary = self.create_summary(
                        start_time, self.completed_run_results, operation_name
                    )
                    # Log final summary
                    self.log_run_summary(summary, operation_name)
                    return summary

            # Check if tag policy replication is needed (only for replication operations)
            # Only check system-level uc_object_types
            if (
                self._operation_type == "replication"
                and self.config.uc_object_types
                and (
                    UCObjectType.TAG_POLICY in self.config.uc_object_types
                    or UCObjectType.ALL in self.config.uc_object_types
                )
            ):
                tag_policy_results = self._replicate_tag_policies()
                self.completed_run_results.extend(tag_policy_results)
                if tag_policy_results:
                    self.audit_logger.log_results(tag_policy_results)
                if UCObjectType.ALL not in self.config.uc_object_types:
                    self.config.uc_object_types.remove(UCObjectType.TAG_POLICY)
                # immediately return if no other object types to process
                if len(self.config.uc_object_types) == 0:
                    summary = self.create_summary(
                        start_time, self.completed_run_results, operation_name
                    )
                    # Log final summary
                    self.log_run_summary(summary, operation_name)
                    return summary

            # Get catalogs that need this operation
            enabled_catalogs = [
                catalog
                for catalog in self.config.target_catalogs
                if self.is_catalog_enabled(catalog)
            ]

            if not enabled_catalogs:
                self.logger.info(f"No catalogs configured for {operation_name}")
                return self.create_summary(
                    start_time, self.completed_run_results, operation_name
                )

            self._run_catalog_operations(enabled_catalogs)

            summary = self.create_summary(
                start_time, self.completed_run_results, operation_name
            )

            # Log final summary
            self.log_run_summary(summary, operation_name)

            return summary

        except Exception as e:
            error_msg = f"{operation_name.title()} operation failed: {str(e)}"
            self.logger.error(error_msg)

            # Keep results already collected so they are reflected in the
            # summary, and mark the operation itself as failed.
            summary = self.create_summary(
                start_time, self.completed_run_results, operation_name, error_msg
            )
            self.log_run_summary(summary, operation_name)

            return summary

    def _replicate_storage_credentials(self) -> List[RunResult]:
        """
        Replicate storage credentials before catalog operations.

        Returns:
            List of RunResult objects for storage credential operations
        """
        results = []

        # Check if storage credential config is provided
        if (
            not self.config.storage_credential_config
            or not self.config.storage_credential_config.mapping
        ):
            self.logger.info(
                "No storage credential configuration provided. Skipping storage credential replication."
            )
            return results

        try:
            self.logger.info(
                f"Replicating {len(self.config.storage_credential_config.mapping.keys())} storage credentials"
            )

            # Replicate each storage credential
            for (
                source_credential_name,
                target_principal_id,
            ) in self.config.storage_credential_config.mapping.items():
                start_time = datetime.now(timezone.utc)

                try:
                    target_credential_name = (
                        source_credential_name  # Use same name for target
                    )

                    self.logger.info(
                        f"Starting storage credential replication: {source_credential_name} -> {target_credential_name}"
                    )

                    # Get source storage credential info
                    source_credential_info = self.source_db_ops.get_storage_credential(
                        source_credential_name
                    )

                    # Build creation dict from source credential following same pattern as catalog replication
                    dict_for_creation = {
                        k: getattr(source_credential_info, k, None)
                        for k, v in source_credential_info.as_dict().items()
                        if k in DICT_FOR_CREATION_STORAGE_CREDENTIAL.keys()
                    }
                    dict_for_creation["name"] = target_credential_name
                    dict_for_creation["skip_validation"] = (
                        False  # Always validate on target
                    )

                    # Build update dict from source credential
                    dict_for_update = {
                        k: getattr(source_credential_info, k, None)
                        for k, v in source_credential_info.as_dict().items()
                        if k in DICT_FOR_UPDATE_STORAGE_CREDENTIAL.keys()
                    }
                    dict_for_update["name"] = target_credential_name

                    # Set the appropriate credential field based on target cloud type
                    if (
                        self.config.storage_credential_config.target_credential_type
                        == "aws"
                    ):
                        credential_request = AwsIamRoleRequest(
                            role_arn=target_principal_id
                        )
                        dict_for_creation["aws_iam_role"] = credential_request
                        dict_for_update["aws_iam_role"] = credential_request

                    if self.config.storage_credential_config.target_credential_type in (
                        "azure_access_connector",
                        "azure_managed_identity",
                    ):
                        credential_request = AzureManagedIdentityRequest(
                            access_connector_id=target_principal_id
                        )
                        dict_for_creation["azure_managed_identity"] = credential_request
                        dict_for_update["azure_managed_identity"] = credential_request

                    if (
                        self.config.storage_credential_config.target_credential_type
                        == "gcp_service_account"
                    ):
                        credential_request = DatabricksGcpServiceAccountRequest()
                        dict_for_creation["databricks_gcp_service_account"] = (
                            credential_request
                        )
                        dict_for_update["databricks_gcp_service_account"] = (
                            credential_request
                        )
                        # GCP: Databricks auto-provisions the service account on
                        # create and returns its email. The SA has no GCS access
                        # until the user grants it on the bucket out-of-band, so
                        # skip validation to let create/update succeed.
                        dict_for_creation["skip_validation"] = True

                    # Check if target storage credential already exists
                    credential_exists = False
                    target_credential_info = None
                    try:
                        target_credential_info = (
                            self.target_db_ops.get_storage_credential(
                                target_credential_name
                            )
                        )
                        credential_exists = True
                        self.logger.info(
                            f"Target storage credential {target_credential_name} already exists, will update properties"
                        )
                    except Exception:
                        # Credential doesn't exist, we'll create it
                        pass

                    if not credential_exists:
                        # Create storage credential
                        created_credential_info = (
                            self.target_db_ops.create_storage_credential(
                                dict_for_creation
                            )
                        )
                        self.logger.info(
                            f"Created storage credential {target_credential_name}"
                        )
                        if (
                            self.config.storage_credential_config.target_credential_type
                            == "gcp_service_account"
                        ):
                            gcp_sa = getattr(
                                created_credential_info,
                                "databricks_gcp_service_account",
                                None,
                            )
                            gcp_sa_email = getattr(gcp_sa, "email", None)
                            self.logger.warning(
                                "GCP storage credential %s created with validation skipped. "
                                "Databricks-managed service account: %s. "
                                "Before this credential can access GCS, grant the service account "
                                "the required role on each target bucket, e.g.:\n"
                                "  gcloud storage buckets add-iam-policy-binding gs://<bucket> "
                                '--member="serviceAccount:%s" --role="roles/storage.objectAdmin"',
                                target_credential_name,
                                gcp_sa_email or "<unknown>",
                                gcp_sa_email or "<unknown>",
                            )
                    else:
                        # Update existing storage credential - compare target and source dicts like catalog pattern
                        dict_for_update_target = {
                            k: getattr(target_credential_info, k, None)
                            for k, v in target_credential_info.as_dict().items()
                            if k in DICT_FOR_UPDATE_STORAGE_CREDENTIAL.keys()
                        }

                        if dict_for_update != dict_for_update_target:
                            _ = self.target_db_ops.update_storage_credential(
                                dict_for_update
                            )
                            self.logger.info(
                                f"Updated storage credential {target_credential_name}"
                            )
                        else:
                            self.logger.info(
                                f"Storage credential {target_credential_name} already up to date"
                            )

                    end_time = datetime.now(timezone.utc)
                    duration = (end_time - start_time).total_seconds()

                    self.logger.info(
                        f"Storage credential replication completed successfully: {source_credential_name} -> {target_credential_name} ({duration:.2f}s)"
                    )

                    results.append(
                        RunResult(
                            operation_type="uc_replication",
                            catalog_name=None,  # Storage credentials are not catalog-specific
                            schema_name=None,
                            object_name=target_credential_name,
                            object_type="storage_credential",
                            status="success",
                            start_time=start_time.isoformat(),
                            end_time=end_time.isoformat(),
                            duration_seconds=duration,
                            details={
                                "source_credential": source_credential_name,
                                "target_credential": target_credential_name,
                                "target_credential_type": self.config.storage_credential_config.target_credential_type,
                                "target_principal_id": target_principal_id,
                                "credential_existed": credential_exists,
                            },
                        )
                    )

                except Exception as e:
                    end_time = datetime.now(timezone.utc)
                    duration = (end_time - start_time).total_seconds()

                    error_msg = f"Failed to replicate storage credential {source_credential_name}: {str(e)}"
                    self.logger.error(error_msg)

                    results.append(
                        RunResult(
                            operation_type="uc_replication",
                            catalog_name=None,
                            schema_name=None,
                            object_name=source_credential_name,
                            object_type="storage_credential",
                            status="failed",
                            start_time=start_time.isoformat(),
                            end_time=end_time.isoformat(),
                            duration_seconds=duration,
                            error_message=error_msg,
                            details={
                                "source_credential": source_credential_name,
                                "target_credential": target_credential_name,
                                "target_credential_type": self.config.storage_credential_config.target_credential_type,
                                "target_principal_id": target_principal_id,
                            },
                        )
                    )

        except Exception as e:
            error_msg = f"Storage credential replication failed: {str(e)}"
            duration = (end_time - start_time).total_seconds()
            last_exception = e

            self.logger.error(
                error_msg, extra={"run_id": self.run_id, "operation": "uc_replication"}
            )
            if last_exception:
                error_msg += f" | Last error: {str(last_exception)}"

            results.append(
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=None,
                    schema_name=None,
                    object_name=None,
                    object_type="storage_credential",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=error_msg,
                )
            )
        return results

    def _replicate_external_locations(self) -> List[RunResult]:
        """
        Replicate external locations before catalog operations.

        Returns:
            List of RunResult objects for external location operations
        """
        results = []
        start_time = datetime.now(timezone.utc)
        end_time = start_time
        last_exception = None

        # Check if cloud_url_mapping is provided
        if not self.config.cloud_url_mapping:
            self.logger.info(
                "No cloud_url_mapping provided. Skipping external location replication."
            )
            return results

        try:
            # Get all external locations from source if specific locations aren't configured
            if (
                self.config.external_location_config
                and self.config.external_location_config.external_locations
            ):
                external_locations_to_replicate = (
                    self.config.external_location_config.external_locations
                )
                self.logger.info(
                    f"Replicating {len(external_locations_to_replicate)} configured external locations"
                )
            else:
                # Get all external locations from source and filter by cloud_url_mapping
                all_source_locations = self.source_db_ops.list_external_locations()
                external_locations_to_replicate = []

                for location in all_source_locations:
                    location_url = getattr(location, "url", None)
                    target_url = map_cloud_url(
                        location_url, self.config.cloud_url_mapping
                    )
                    if target_url:
                        external_locations_to_replicate.append(location.name)

                self.logger.info(
                    f"Found {len(external_locations_to_replicate)} external locations matching cloud_url_mapping"
                )

            # Replicate each external location
            for source_location_name in external_locations_to_replicate:
                start_time = datetime.now(timezone.utc)

                try:
                    target_location_name = (
                        source_location_name  # Use same name for target
                    )

                    self.logger.info(
                        f"Starting external location replication: {source_location_name} -> {target_location_name}"
                    )

                    # Get source external location info
                    source_location_info = self.source_db_ops.get_external_location(
                        source_location_name
                    )

                    # Build creation dict from source location following same pattern as catalog replication
                    dict_for_creation = {
                        k: getattr(source_location_info, k, None)
                        for k, v in source_location_info.as_dict().items()
                        if k in DICT_FOR_CREATION_EXTERNAL_LOCATION.keys()
                    }

                    # Build update dict from source location
                    dict_for_update = {
                        k: getattr(source_location_info, k, None)
                        for k, v in source_location_info.as_dict().items()
                        if k in DICT_FOR_UPDATE_EXTERNAL_LOCATION.keys()
                    }

                    # Map the URL using cloud_url_mapping
                    source_url = getattr(source_location_info, "url", None)
                    if source_url:
                        target_url = map_cloud_url(
                            source_url, self.config.cloud_url_mapping
                        )
                        if not target_url:
                            raise ValueError(
                                f"No URL mapping found for external location {source_location_name} with URL {source_url}"
                            )
                    else:
                        raise ValueError(
                            f"Source external location {source_location_name} has no URL"
                        )

                    dict_for_creation["name"] = target_location_name
                    dict_for_creation["url"] = target_url
                    # Default: validate on target. Exception: GCP storage
                    # credentials depend on out-of-band bucket-level IAM being
                    # granted to the Databricks-managed service account, which
                    # cannot happen before this call. Skip validation so the
                    # location is created; customer must grant GCS access and
                    # re-run validation afterwards.
                    is_gcp_target = (
                        self.config.storage_credential_config is not None
                        and self.config.storage_credential_config.target_credential_type
                        == "gcp_service_account"
                    )
                    dict_for_creation["skip_validation"] = is_gcp_target

                    dict_for_update["name"] = target_location_name
                    dict_for_update["url"] = target_url

                    # Check if target external location already exists
                    location_exists = False
                    target_location_info = None
                    try:
                        target_location_info = self.target_db_ops.get_external_location(
                            target_location_name
                        )
                        location_exists = True
                        self.logger.info(
                            f"Target external location {target_location_name} already exists, will update properties"
                        )
                    except Exception:
                        # Location doesn't exist, we'll create it
                        pass

                    if not location_exists:
                        # Create external location
                        _ = self.target_db_ops.create_external_location(
                            dict_for_creation
                        )
                        self.logger.info(
                            f"Created external location {target_location_name}"
                        )
                        if is_gcp_target:
                            self.logger.warning(
                                "External location %s created with validation skipped "
                                "(GCP target). Access will fail until the Databricks-managed "
                                "service account for the backing storage credential is granted "
                                "GCS access, e.g.: "
                                "gcloud storage buckets add-iam-policy-binding %s "
                                '--member="serviceAccount:<sa-email>" '
                                '--role="roles/storage.objectAdmin"',
                                target_location_name,
                                target_url,
                            )
                    else:
                        # Update existing external location - compare target and source dicts like catalog pattern
                        dict_for_update_target = {
                            k: getattr(target_location_info, k, None)
                            for k, v in target_location_info.as_dict().items()
                            if k in DICT_FOR_UPDATE_EXTERNAL_LOCATION.keys()
                        }

                        if dict_for_update != dict_for_update_target:
                            _ = self.target_db_ops.update_external_location(
                                dict_for_update
                            )
                            self.logger.info(
                                f"Updated external location {target_location_name}"
                            )
                        else:
                            self.logger.info(
                                f"External location {target_location_name} already up to date"
                            )

                    end_time = datetime.now(timezone.utc)
                    duration = (end_time - start_time).total_seconds()

                    self.logger.info(
                        f"External location replication completed successfully: {source_location_name} -> {target_location_name} ({duration:.2f}s)"
                    )

                    results.append(
                        RunResult(
                            operation_type="uc_replication",
                            catalog_name=None,  # External locations are not catalog-specific
                            schema_name=None,
                            object_name=target_location_name,
                            object_type="external_location",
                            status="success",
                            start_time=start_time.isoformat(),
                            end_time=end_time.isoformat(),
                            duration_seconds=duration,
                            details={
                                "source_location": source_location_name,
                                "target_location": target_location_name,
                                "source_url": source_url,
                                "target_url": target_url,
                                "location_existed": location_exists,
                            },
                        )
                    )

                except Exception as e:
                    end_time = datetime.now(timezone.utc)
                    duration = (end_time - start_time).total_seconds()

                    error_msg = f"Failed to replicate external location {source_location_name}: {str(e)}"
                    self.logger.error(error_msg)

                    results.append(
                        RunResult(
                            operation_type="uc_replication",
                            catalog_name=None,
                            schema_name=None,
                            object_name=source_location_name,
                            object_type="external_location",
                            status="failed",
                            start_time=start_time.isoformat(),
                            end_time=end_time.isoformat(),
                            duration_seconds=duration,
                            error_message=error_msg,
                            details={
                                "source_location": source_location_name,
                                "target_location": source_location_name,
                            },
                        )
                    )

        except Exception as e:
            error_msg = f"External location replication failed: {str(e)}"
            duration = (end_time - start_time).total_seconds()
            last_exception = e

            self.logger.error(
                error_msg, extra={"run_id": self.run_id, "operation": "uc_replication"}
            )
            if last_exception:
                error_msg += f" | Last error: {str(last_exception)}"

            results.append(
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=None,
                    schema_name=None,
                    object_name=None,
                    object_type="external_location",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=error_msg,
                )
            )
        return results

    def _replicate_tag_policies(self) -> List[RunResult]:
        """
        Replicate tag policies before catalog operations.

        Follows the same shape as _replicate_external_locations: discover the
        set of tag policies to copy, then for each one, build create/update
        dicts from the source TagPolicy, create on target if missing, or
        update only when the update dict differs from the target.

        Returns:
            List of RunResult objects for tag policy operations
        """
        results = []
        start_time = datetime.now(timezone.utc)
        end_time = start_time
        last_exception = None

        try:
            # Determine which tag policies to replicate: explicit list, or all on source.
            if (
                self.config.tag_policy_config
                and self.config.tag_policy_config.tag_policies
            ):
                tag_policies_to_replicate = self.config.tag_policy_config.tag_policies
                self.logger.info(
                    f"Replicating {len(tag_policies_to_replicate)} configured tag policies"
                )
            else:
                all_source_tag_policies = self.source_db_ops.list_tag_policies()
                tag_policies_to_replicate = [
                    getattr(tp, "tag_key", None)
                    for tp in all_source_tag_policies
                    if getattr(tp, "tag_key", None)
                ]
                self.logger.info(
                    f"Found {len(tag_policies_to_replicate)} tag policies on source"
                )

            tag_policy_cfg = self.config.tag_policy_config
            overwrite = bool(tag_policy_cfg and tag_policy_cfg.overwrite_tag_policies)

            for source_tag_key in tag_policies_to_replicate:
                start_time = datetime.now(timezone.utc)
                result_warning: Optional[str] = None

                try:
                    target_tag_key = source_tag_key  # Use same key on target

                    self.logger.info(
                        f"Starting tag policy replication: {source_tag_key} -> {target_tag_key}"
                    )

                    source_tag_policy_info = self.source_db_ops.get_tag_policy(
                        source_tag_key
                    )

                    # Build creation dict from source tag policy
                    dict_for_creation = {
                        k: getattr(source_tag_policy_info, k, None)
                        for k, v in source_tag_policy_info.as_dict().items()
                        if k in DICT_FOR_CREATION_TAG_POLICY.keys()
                    }

                    dict_for_creation["tag_key"] = target_tag_key

                    # Check if target tag policy already exists
                    policy_exists = False
                    target_tag_policy_info = None
                    try:
                        target_tag_policy_info = self.target_db_ops.get_tag_policy(
                            target_tag_key
                        )
                        policy_exists = True
                    except Exception:
                        # Policy doesn't exist, we'll create it
                        pass

                    source_names = _tag_value_names(source_tag_policy_info.values)
                    if not policy_exists:
                        _ = self.target_db_ops.create_tag_policy(dict_for_creation)
                        self.logger.info(f"Created tag policy {target_tag_key}")
                        details = {
                            "source_tag_key": source_tag_key,
                            "target_tag_key": target_tag_key,
                            "policy_existed": False,
                            "mode": "create",
                            "description_before": None,
                            "description_after": source_tag_policy_info.description,
                            "values_before": None,
                            "values_after": source_names,
                        }
                    else:
                        target_desc = target_tag_policy_info.description
                        target_names = _tag_value_names(target_tag_policy_info.values)
                        plan = _plan_tag_policy_update(
                            source_description=source_tag_policy_info.description,
                            source_values=source_names,
                            target_description=target_desc,
                            target_values=target_names,
                            overwrite=overwrite,
                            get_assigned_values=lambda: (
                                self.target_db_ops.get_tag_policy_assigned_values(
                                    target_tag_key
                                )
                            ),
                        )
                        for warning in plan.warnings:
                            self.logger.warning(
                                f"Tag policy {target_tag_key}: {warning}"
                            )
                        if plan.update_mask:
                            dict_for_update = {
                                "tag_key": target_tag_key,
                                "description": (
                                    plan.new_description
                                    if plan.new_description is not None
                                    else target_desc
                                ),
                                "values": [{"name": n} for n in plan.new_values],
                            }
                            _ = self.target_db_ops.update_tag_policy(
                                dict_for_update, update_mask=plan.update_mask
                            )
                            self.logger.info(
                                f"Updated tag policy {target_tag_key} "
                                f"(mode={'overwrite' if overwrite else 'add_only'}, "
                                f"mask={plan.update_mask}, added={plan.added}, "
                                f"removed={plan.removed}, kept={plan.kept})"
                            )
                        else:
                            self.logger.info(
                                f"Tag policy {target_tag_key} already up to date"
                            )
                        result_warning = (
                            "WARNING: " + "; ".join(plan.warnings)
                            if plan.warnings
                            else None
                        )
                        details = {
                            "source_tag_key": source_tag_key,
                            "target_tag_key": target_tag_key,
                            "policy_existed": True,
                            "mode": "overwrite" if overwrite else "add_only",
                            "updated": bool(plan.update_mask),
                            "update_mask": plan.update_mask,
                            "description_before": target_desc,
                            "description_after": (
                                plan.new_description
                                if plan.new_description is not None
                                else target_desc
                            ),
                            "values_before": target_names,
                            "values_after": plan.new_values,
                            "values_added": plan.added,
                            "values_removed": plan.removed,
                            "values_kept_target_only": (
                                plan.kept if not overwrite else []
                            ),
                            "values_kept_in_use": plan.kept if overwrite else [],
                            "in_use_check": plan.in_use_check,
                            "target_had_no_values": plan.target_had_no_values,
                            "warnings": plan.warnings,
                        }
                        if plan.in_use_error:
                            details["in_use_check_error"] = plan.in_use_error

                    end_time = datetime.now(timezone.utc)
                    duration = (end_time - start_time).total_seconds()

                    self.logger.info(
                        f"Tag policy replication completed successfully: {source_tag_key} -> {target_tag_key} ({duration:.2f}s)"
                    )

                    results.append(
                        RunResult(
                            operation_type="uc_replication",
                            catalog_name=None,
                            schema_name=None,
                            object_name=target_tag_key,
                            object_type="tag_policy",
                            status="success",
                            start_time=start_time.isoformat(),
                            end_time=end_time.isoformat(),
                            duration_seconds=duration,
                            details=details,
                            # Warnings (e.g. failed assignment check) stay visible in
                            # the per-object audit row while status is success; the
                            # "WARNING: " prefix separates them from real errors.
                            error_message=result_warning,
                        )
                    )

                except Exception as e:
                    end_time = datetime.now(timezone.utc)
                    duration = (end_time - start_time).total_seconds()

                    error_msg = (
                        f"Failed to replicate tag policy {source_tag_key}: {str(e)}"
                    )
                    self.logger.error(error_msg)

                    results.append(
                        RunResult(
                            operation_type="uc_replication",
                            catalog_name=None,
                            schema_name=None,
                            object_name=source_tag_key,
                            object_type="tag_policy",
                            status="failed",
                            start_time=start_time.isoformat(),
                            end_time=end_time.isoformat(),
                            duration_seconds=duration,
                            error_message=error_msg,
                            details={
                                "source_tag_key": source_tag_key,
                                "target_tag_key": source_tag_key,
                            },
                        )
                    )

        except Exception as e:
            error_msg = f"Tag policy replication failed: {str(e)}"
            duration = (end_time - start_time).total_seconds()
            last_exception = e

            self.logger.error(
                error_msg, extra={"run_id": self.run_id, "operation": "uc_replication"}
            )
            if last_exception:
                error_msg += f" | Last error: {str(last_exception)}"

            results.append(
                RunResult(
                    operation_type="uc_replication",
                    catalog_name=None,
                    schema_name=None,
                    object_name=None,
                    object_type="tag_policy",
                    status="failed",
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat(),
                    duration_seconds=duration,
                    error_message=error_msg,
                )
            )
        return results

    def _run_catalog_operations(
        self, catalogs: List[TargetCatalogConfig]
    ) -> List[RunResult]:
        """
        Run operations for the given catalogs.

        Args:
            catalogs: List of catalogs to process

        Returns:
            List of RunResult objects for all operations
        """
        results = []
        operation_name = self.get_operation_name()

        # Process catalogs sequentially
        for catalog in catalogs:
            try:
                provider = self.create_provider(catalog)
                catalog_results = provider.process_catalog()
                results.extend(catalog_results)
                self.completed_run_results.extend(catalog_results)

                successful = sum(
                    1
                    for r in catalog_results
                    if catalog_results and r.status == "success"
                )
                skipped = sum(
                    1
                    for r in catalog_results
                    if catalog_results and r.status == "skipped"
                )
                failed = sum(
                    1
                    for r in catalog_results
                    if catalog_results and r.status == "failed"
                )
                total = len(catalog_results) if catalog_results else 0

                self.logger.info(
                    f"Completed {operation_name} for catalog {catalog.catalog_name}: "
                    f"{successful}/{total} operations successful, {skipped}/{total} operations skipped, {failed}/{total} operations failed"
                )

            except Exception as e:
                error_msg = f"{operation_name.title()} failed for catalog {catalog.catalog_name}: {unwrap_retry_error(e)}"
                self.logger.error(error_msg)

                # Create failure result
                now = datetime.now(timezone.utc)
                result = RunResult(
                    operation_type=operation_name,
                    catalog_name=catalog.catalog_name,
                    status="failed",
                    start_time=now.isoformat(),
                    end_time=now.isoformat(),
                    error_message=error_msg,
                )
                results.append(result)

        return results

    # Convenience methods for specific operations
    def run_backup_operations(self) -> RunSummary:
        """Run backup operations for all configured catalogs."""
        if self._operation_type != "backup":
            raise ValueError("This factory is not configured for backup operations")
        return self.run_operations()

    def run_replication_operations(self) -> RunSummary:
        """Run replication operations for all configured catalogs."""
        if self._operation_type != "replication":
            raise ValueError(
                "This factory is not configured for replication operations"
            )
        return self.run_operations()

    def run_reconciliation_operations(self) -> RunSummary:
        """Run reconciliation operations for all configured catalogs."""
        if self._operation_type != "reconciliation":
            raise ValueError(
                "This factory is not configured for reconciliation operations"
            )
        return self.run_operations()

    # Factory methods for creating specific operation factories
    @classmethod
    def create_backup_factory(cls, *args, **kwargs) -> "ProviderFactory":
        """Factory method to create a backup provider factory."""
        return cls("backup", *args, **kwargs)

    @classmethod
    def create_replication_factory(cls, *args, **kwargs) -> "ProviderFactory":
        """Factory method to create a replication provider factory."""
        return cls("replication", *args, **kwargs)

    @classmethod
    def create_reconciliation_factory(cls, *args, **kwargs) -> "ProviderFactory":
        """Factory method to create a reconciliation provider factory."""
        return cls("reconciliation", *args, **kwargs)
