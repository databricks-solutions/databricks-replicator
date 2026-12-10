"""
Provider factory for creating and managing data replication operations.

This module provides a factory class that creates provider instances and manages
the execution of backup, replication, and reconciliation operations.
"""

import json
import uuid
from datetime import datetime, timezone
from typing import TYPE_CHECKING, List, Optional, Type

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
    DICT_FOR_UPDATE_TAG_POLICY,
    SKIPPED_PERMANENT_STATUS,
)
from ..databricks_operations import DatabricksOperations
from ..retry_failed import (
    REPLICATION_OPERATION_TYPES,
    RetryPlan,
    build_retry_plan,
    load_failed_audit_rows,
)
from ..utils import (
    create_workspace_client,
    map_cloud_url,
    unwrap_retry_error,
)

if TYPE_CHECKING:
    from .base_provider import BaseProvider


class ProviderFactory:
    """
    Factory class for creating and managing data replication operations.

    Creates provider instances for different operation types (backup, replication,
    reconciliation) and manages their execution with audit logging capabilities.
    """

    # Valid operation types
    VALID_OPERATIONS = {"backup", "replication", "reconciliation"}

    # Class-level defaults so factories built without __init__ (tests) work.
    retry_plan: Optional[RetryPlan] = None
    retry_failed_run_id: Optional[str] = None
    include_permanent: bool = False

    # Audit operation_type values produced by each operation (for --retry-failed-only).
    RETRY_OPERATION_TYPES = {
        "backup": {"backup"},
        "replication": REPLICATION_OPERATION_TYPES,
        "reconciliation": {"reconciliation"},
    }

    def __init__(
        self,
        operation_type: str,
        config: ReplicationSystemConfig,
        spark: DatabricksSession,
        logging_spark: DatabricksSession,
        workspace_client: WorkspaceClient,
        logger: DataReplicationLogger,
        run_id: Optional[str] = None,
        retry_failed_run_id: Optional[str] = None,
        include_permanent: bool = False,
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
            retry_failed_run_id: Run whose failed objects this run retries
            include_permanent: Also retry permanent failures on retry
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
        self.retry_failed_run_id = retry_failed_run_id
        self.include_permanent = include_permanent
        self.retry_plan: Optional[RetryPlan] = None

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
            self.target_db_ops = DatabricksOperations(
                spark=None,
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
            retry_plan=self.retry_plan,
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
            1
            for r in results
            if results and r.status in ("skipped", SKIPPED_PERMANENT_STATUS)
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
            if self.retry_failed_run_id:
                self._prepare_retry_plan()
                if self._skip_metastore_types_on_retry():
                    summary = self.create_summary(
                        start_time, self.completed_run_results, operation_name
                    )
                    self.log_run_summary(summary, operation_name)
                    return summary

            # Check if storage credential replication is needed (only for replication operations)
            # Only check system-level uc_object_types
            if (
                self._operation_type == "replication"
                and self._retry_includes_metastore("storage_credential")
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
                and self._retry_includes_metastore("external_location")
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
                and self._retry_includes_metastore("tag_policy")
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
            self._audit_run_wide_failure(start_time, error_msg)

            # Keep results already collected so they are reflected in the
            # summary, and mark the operation itself as failed.
            summary = self.create_summary(
                start_time, self.completed_run_results, operation_name, error_msg
            )
            self.log_run_summary(summary, operation_name)

            return summary

    def _prepare_retry_plan(self) -> None:
        """Load the failed objects of the retry source run and record permanent skips."""
        rows = load_failed_audit_rows(
            self.logging_spark,
            self.config.audit_config.audit_table,
            self.retry_failed_run_id,
        )
        if not rows:
            self.logger.warning(
                f"Run {self.retry_failed_run_id} has no failed rows in "
                f"{self.config.audit_config.audit_table}; nothing to retry. Check the run_id."
            )
        self.retry_plan = build_retry_plan(
            rows,
            source_run_id=self.retry_failed_run_id,
            operation_types=self.RETRY_OPERATION_TYPES[self._operation_type],
            include_permanent=self.include_permanent,
        )
        self.logger.info(
            f"Retrying failed objects of run {self.retry_failed_run_id}: "
            f"{len(self.retry_plan.active)} to process, "
            f"{len(self.retry_plan.skipped_results)} permanent failures skipped"
        )
        if self.retry_plan.skipped_results:
            self.completed_run_results.extend(self.retry_plan.skipped_results)
            self.audit_logger.log_results(self.retry_plan.skipped_results)

    def _retry_includes_metastore(self, object_type: str) -> bool:
        """Whether a metastore-level step runs (always, unless retrying)."""
        return self.retry_plan is None or self.retry_plan.has_metastore_type(
            object_type
        )

    def _retry_skips_metastore(self, object_type: str, name: str) -> bool:
        """True when a retry run should not process this metastore object."""
        return self.retry_plan is not None and not self.retry_plan.includes_metastore(
            object_type, name
        )

    def _skip_metastore_types_on_retry(self) -> bool:
        """On retry, drop metastore types with no failed objects from the run.

        Mirrors the normal path, which removes a type once it has run. Returns True
        when nothing else is left to process, so the run ends here.
        """
        if self.retry_plan is None or not self.config.uc_object_types:
            return False
        had_types = bool(self.config.uc_object_types)
        for object_type, uc_type in (
            ("storage_credential", UCObjectType.STORAGE_CREDENTIAL),
            ("external_location", UCObjectType.EXTERNAL_LOCATION),
            ("tag_policy", UCObjectType.TAG_POLICY),
        ):
            if (
                not self.retry_plan.has_metastore_type(object_type)
                and UCObjectType.ALL not in self.config.uc_object_types
                and uc_type in self.config.uc_object_types
            ):
                self.config.uc_object_types.remove(uc_type)
        return had_types and not self.config.uc_object_types

    def _audit_run_wide_failure(self, start_time: datetime, error_msg: str) -> None:
        """Audit an operation-level abort so a retry of this run covers everything."""
        now = datetime.now(timezone.utc)
        try:
            self.audit_logger.log_results(
                [
                    RunResult(
                        operation_type=self.get_operation_name(),
                        status="failed",
                        start_time=start_time.isoformat(),
                        end_time=now.isoformat(),
                        error_message=error_msg,
                    )
                ]
            )
        except Exception as audit_error:
            self.logger.warning(
                f"Failed to audit operation failure: {str(audit_error)}"
            )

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
                if self._retry_skips_metastore(
                    "storage_credential", source_credential_name
                ):
                    continue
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
                if self._retry_skips_metastore(
                    "external_location", source_location_name
                ):
                    continue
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

            for source_tag_key in tag_policies_to_replicate:
                if self._retry_skips_metastore("tag_policy", source_tag_key):
                    continue
                start_time = datetime.now(timezone.utc)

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

                    # Build update dict from source tag policy
                    dict_for_update = {
                        k: getattr(source_tag_policy_info, k, None)
                        for k, v in source_tag_policy_info.as_dict().items()
                        if k in DICT_FOR_UPDATE_TAG_POLICY.keys()
                    }

                    dict_for_creation["tag_key"] = target_tag_key
                    dict_for_update["tag_key"] = target_tag_key

                    # Check if target tag policy already exists
                    policy_exists = False
                    target_tag_policy_info = None
                    try:
                        target_tag_policy_info = self.target_db_ops.get_tag_policy(
                            target_tag_key
                        )
                        policy_exists = True
                        self.logger.info(
                            f"Target tag policy {target_tag_key} already exists, will update properties"
                        )
                    except Exception:
                        # Policy doesn't exist, we'll create it
                        pass

                    if not policy_exists:
                        _ = self.target_db_ops.create_tag_policy(dict_for_creation)
                        self.logger.info(f"Created tag policy {target_tag_key}")
                    else:
                        dict_for_update_target = {
                            k: getattr(target_tag_policy_info, k, None)
                            for k, v in target_tag_policy_info.as_dict().items()
                            if k in DICT_FOR_UPDATE_TAG_POLICY.keys()
                        }

                        if dict_for_update != dict_for_update_target:
                            _ = self.target_db_ops.update_tag_policy(dict_for_update)
                            self.logger.info(f"Updated tag policy {target_tag_key}")
                        else:
                            self.logger.info(
                                f"Tag policy {target_tag_key} already up to date"
                            )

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
                            details={
                                "source_tag_key": source_tag_key,
                                "target_tag_key": target_tag_key,
                                "policy_existed": policy_exists,
                            },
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
                # Container failure (no schema/object): audited so a retry covers the
                # catalog. A failed audit write must not abort the other catalogs.
                try:
                    self.audit_logger.log_results([result])
                except Exception as audit_error:
                    self.logger.warning(
                        f"Failed to audit failure for catalog {catalog.catalog_name}: {audit_error}"
                    )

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
