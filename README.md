# MultiCloud UC Replication System for Databricks

A Python plug-in solution to replicate UC data & metadata between Databricks envs. Support and accelerate workloads in multi-cloud migration, single-cloud migration, workspace migration, DR, backup and recovery, multi-cloud data mesh.

Cloud agnostic - cross metastore or same metastore replication

## Overview

This system provides incremental data and UC metadata replication capabilities between Databricks env or within same env with D2D Delta Share, Deep Clone and Autoloader, with specialized handling for Streaming Tables. It supports multiple operation types that can be run independently or together.

## UC Object Types

### UC Metadata

| Object Type | Status | Comments|
|-------------|--------|------------|
| Storage Credentials | Supported | aws, azure_access_connector, azure_managed_identity, gcp_service_account |
| External Locations | Supported |
| Tag Policies | Supported | Governed tag policies; replicate all from source or scope by list of tag keys |
| Catalogs | Supported |
| Schemas | Supported |
| Volumes | Supported |
| Tables | Supported |
| Views | Supported |
| Table/View Comments | Supported |
| SQL-based Materialized Views | Supported | Table/column COMMENTs and DEFAULTs come through the CREATE DDL on initial creation. DLT-based MV should be recreated by DLT in target |
| SQL-based Streaming Tables | Supported | Table/column COMMENTs and DEFAULTs come through the CREATE DDL on initial creation. DLT-based ST should be recreated by DLT in target |
| Tags | Supported | catalog, schema, table/view/SQL MV/SQL ST, columns, views, volume. Foreign tables and DLT-defined MV/ST are skipped (target does not exist) |
| Column Comments | Supported | Supported for managed/external tables, views, and SQL streaming tables. Materialized views are skipped — declare column comments in the MV CREATE DDL or DLT pipeline instead |
| Grants | Supported |  catalog, schema, table/view/SQL MV/SQL ST, volume, function. Per-securable, per-principal sync of UC privileges.  **Not replicated**: object ownership, row/column filters. Foreign tables and DLT-defined MV/ST are skipped (target does not exist). |
| Functions | Supported | SQL scalar, SQL table-valued and Python UDFs. There is no `SHOW CREATE FUNCTION`, so DDL is rebuilt from the function metadata returned by the Databricks SDK (`functions.get`) and created with SQL `CREATE [OR REPLACE] FUNCTION`. Replicated after schemas and before tables. Function grants via `function_grant`. Catalog references in SQL function bodies are rewritten when the target catalog name differs from the source (Python bodies are replayed verbatim) |
| Models | In Development |

### Data Replication

| Object Type | Status |Comments|
|-------------|--------|--------|
| Managed Tables | Supported |
| External Tables | Supported | Can be replicated as External or Managed
| Volume Files | Supported |
| DLT Streaming Tables (data only, no checkpoints) | Supported | checkpoints not replicated. state handling should be managed seperately.
| DLT Materialized Views | Not Supported | DLT MV should be recomputed by DLT in target

### Data Reconciliation

| Object Type | Status |Comments|
|-------------|--------|--------|
| Managed Tables | Supported |
| External Tables | Supported | 
| DLT Streaming Tables | Supported | 
| DLT Materialized Views | Supported | 
| Views | Not Supported | 
| Volume Files | Not Supported |

### Other Unsupported Objects
- Databricks Workspace Assets is not yet supported, but maybe considered in future roadmap
- Hive metastore

## How Does it Work
The tool follows a set of operations including backup/publish source tables to delta share, replicate uc metadata, replicate table and reconcile data. How each operation performs is fully configurable in yaml-based file. Below are high-level summary of what each operation does:

### Backup/Publish Operations
- (Optional if managed by Terraform) Create delta share recipient, create shares and add schemas to share
- For legacy DLT streaming table, deep clones backing tables from source to backup catalogs and add backup schema to backup share
- For Default Publishing Mode (DPM) streaming table, add backing table to dpm_backing_tables share directly
- Not required for UC metadata replication

### Data Replication Operations
- (Optional if managed by Terraform) Create shared catalog from shares
- Deep clone tables across workspaces from shared catalog with schema enforcement
- For DLT streaming table, it defaults to replicata from dmp_backing_table share and fallback to backup share
- Incremental copy volume files across workspaces from shared catalog using autoloader + file copy

### Metadata Replication Operations
- Replicate UC metadata from source uc to target uc using Databricks Connect and Databricks SDK

### Reconciliation Operations (Table only)
- Row count validation
- Schema structure comparison  
- Missing data detection

## Key Features

### Delta Sharing
Flexibility to let the tool setup Delta share infra automatically for you with default names, i.e. Recipient, Shares and Shared Catalogs. Alternatively, use existing Delta share infra

### Run Anywhere
- Run on both Serverless (recommended) and non-Serverless (DBR 16.4+).
- Run in source, target Databricks workspace, or outside Databricks
- Run in cli, or deployed via DAB as workflow job

### Flexible Configuration
- YAML-based configuration with Pydantic validation. 
- Hierarchical configuration with inheritance and CLI overrides
- Environments to manage env specific connection and configurations
- Substitute support to allow dynamic config string
- Oject types flexible selective replication
- Catalog, schema and table flexible selective replication
- Check <a href=./docs/config_features.md>this</a> for complete config features.
- Check <a href=./configs/README.yaml>this</a> for available configs with detail descriptions.

### Incremental Data Replication
The system leverages native Deep Clone and Autoloader for incrementality and replication performance
- Deep clone for delta table
- Autoloader + File copy for volume files replication with option to specify starting timestamp
- Option to replicate external table as managed table to support managed table migration

### Streaming Table Handling
The system automatically handles Streaming Tables complexities:
- Export legacy ST backing tables to share or add DPM ST backing tables to share
- Constructs backing table path using pipeline ID
- Deep clone ST backing tables rather than ST tables directly

### UC Metadata Replication
Replicate UC metadata
- Create or update target UC objects with Databricks SDK or SQL
- Incremental tag replication

### Parrallel Replication
- Configurable concurrency with multithreading
- Parrallel tables/volumes replication
- Concurrent volume file copy

### Robust Logging & Error Handling
- Configurable retry logic with exponential backoff
- Graceful degradation where operations continue if individual object fail
- Retry only the failed objects of a previous run (`--retry-failed-only <run_id>`); permanent failures (missing table/schema/catalog, permission denied, unsupported type) are skipped as `skipped_permanent` and not retried
- Comprehensive error logging with run id and full stack traces
- All operations tracked in audit tables for monitoring and alerting
- Print out all executed SQL in DEBUG mode for easy troubleshooting
- Check <a href=./docs/loggings.md>here</a> to learn more about loggings

## Prerequisites
- User or Service Principal in source and target workspace created with metastore admin right. If metastore admin permission is not available, check <a href=./docs/permissions.md>here</a> to apply more granular UC access control
- For cross-metastore replication, enable Delta Sharing (DS) including network connectivity https://docs.databricks.com/aws/en/delta-sharing/set-up#gsc.tab=0
- Table replication requires Delta Share with Cloud Token method instead Presigned URL

- PAT or OAuth Token for user or sp created and stored in Databricks Key Vault.
**Note**: if this tool is run in source workspace, only target workspace token secrets need to be created in source. Conversely, if run in target workspace, source token needs to be created in target.
- Network connectivity to source or target workspace. e.g. if tool runs in source workspace, source data plane (outbound) should be able to establish connect to target workspace control plane (inbound). And vica versa.
**Note**: UC replication requires connect to both source and target workspace using Databricks Connect.
- If tool is running outside of Databricks Workspace and Serverless is unavailable in source and/or target workspace, cluster id for all-purpose cluster in source or/and target workspace needs to be provided


## Getting Started

1. Install the Databricks CLI from https://docs.databricks.com/dev-tools/cli/databricks-cli.html

2. Configure a Databricks CLI profile for the default `WorkspaceClient` authentication. This profile can be passed to the tool via `--profile <profile-name>`. If not provided, default profile is used.
```bash
# Create or update ~/.databrickscfg with a named profile
databricks configure --profile my-profile --host https://<workspace-host>
```
See https://docs.databricks.com/dev-tools/cli/profiles.html for details.

1. Setup dev env:
```bash
git clone <repository-url>
cd <repository folder>
make setup
source .venv/bin/activate
pip install -e .
```

1. Configure <a href=./configs/environments.yaml>environments.yaml</a> file with connection details

2. **START REPLICATION**
- Clone and modify sample configs in <a href=./configs>configs</a> folder. Configs with _default suffix allows you to set up replication using system generated default names and settings with minimum configuration.
- High level replication steps are also descrbied in the sample config
- For more comprehensive understanding of available configs, check <a href=./configs/README.yaml>README.yaml</a>

```bash
# Check all available args
data-replicator --help

# Validate configuration without running
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --validate-only --target-catalog catalog1
data-replicator configs/cross_metastore/all_tables_defaults.yaml --validate-only --target-catalog catalog1
data-replicator configs/cross_metastore/volume_defaults.yaml --validate-only --target-catalog catalog1

# Replicate all uc metadata
# Set storage_credential_config if storage credentials need to be replicated
# Set cloud_url_mapping if external location or external table need to be replicated
# Objects will be replicated in the following logical order: Storage credentials -> External locations -> Tag policies -> Catalogs (+ tags, grants) -> Schemas (+ tags, grants) -> Functions (+ grants) -> Tables -> Views -> Volumes -> Table/Volume Tags -> Table/Volume Grants -> Column Tags -> Column Comments
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types all --target-catalogs catalog1,catalog2,catalog3


# Replicate delta tables for specific catalogs
# DLT streaming tables must already exist in target before replicate
data-replicator configs/cross_metastore/all_tables_defaults.yaml --target-catalogs catalog1,catalog2,catalog3

# Replicate volume files for specific catalogs
data-replicator configs/cross_metastore/volume_defaults.yaml --target-catalogs catalog1,catalog2,catalog3

# Use a specific Databricks CLI profile for the default WorkspaceClient authentication
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --target-catalogs catalog1 --profile my-profile

# Retry only the objects that failed in an earlier run (same operations and scope).
# Reads the failed rows of that run from the audit table. The run prints this command when objects fail.
data-replicator configs/cross_metastore/all_tables_defaults.yaml --target-catalogs catalog1,catalog2 --retry-failed-only <run_id>

# Also retry objects whose failure was permanent (not retried by default)
data-replicator configs/cross_metastore/all_tables_defaults.yaml --retry-failed-only <run_id> --include-permanent
```

Retry semantics:
- Each failed object gets an `error_code` in the audit table (`error_code` column). Codes: `TABLE_OR_VIEW_NOT_FOUND`, `SCHEMA_NOT_FOUND`, `CATALOG_NOT_FOUND`, `PERMISSION_DENIED`, `UNSUPPORTED_TYPE` (permanent); `PO_ENABLED_ON_TARGET`, `TIMEOUT`, `THROTTLED`, `CONCURRENT_MODIFICATION`, `UNKNOWN` (retryable). Audit rows written before this column existed have no code; their code is derived from `error_message` on retry.
- With `--retry-failed-only`, an object whose failures are all permanent is written with status `skipped_permanent` and is not processed, unless `--include-permanent` is set.
- Permanent errors are never retried in-run either: `retry_with_logging` makes one attempt for them.
- Catalog- and schema-level UC objects (including their tags and grants) are retried as a unit when any of their rows failed. Metastore-level objects (storage credentials, external locations, tag policies) are retried by name: only the names that failed are processed, and a metastore type with no failures is dropped from the run.
- Failures not tied to one object (a schema or catalog setup failure, an exception that escapes an object, or an aborted operation) put everything under that container in scope on retry. Container failures that are permanent are skipped as a whole.
- A not-found error on an object is rescued on retry when its parent schema or catalog is also being retried, because the retry recreates the parent first. "Source or target ... does not exist" messages are treated as retryable.
- Per-object retry granularity: a retried object is reprocessed as a whole (all its steps), not per step.
- `--include-permanent` requires `--retry-failed-only`. The retry run gets a new run_id unless `--run-id` is given. Run ids for `--retry-failed-only` may contain letters, digits, `_`, `-`, `.` and `:`.
- The retry command printed at the end of a run repeats the run's scope overrides (`-tc`, `-ts`, `-tb`, `-tv`, `-tfe`, `-uc`, `-tt`, `-vt`, ...), environment and profile.

The solution can be flexibly configured to replicate all or selected objects and data. Some objects such as storage credentials might be created centrally with Terraform instead
```bash
# Replicate Storage credentials, External locations and Tag policies
# Cloud identities setup (AWS role, Azure Managed Identity, or GCP Databricks-managed service account) with required access to cloud storage
# Configure uc_metadata_defaults.yaml
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types storage_credential,external_location,tag_policy

# Replicate catalogs and schemas
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types catalog,schema --target-catalogs catalog1,catalog2,catalog3 

# Replicate tables for specific catalogs
# If streaming tables are in the catalog, they must firstly be created in the target env using DLT
data-replicator configs/cross_metastore/all_tables_defaults.yaml --target-catalogs catalog1,catalog2,catalog3

# Alternatively replicate tables for specific schemas under a catalog
data-replicator configs/cross_metastore/all_tables_defaults.yaml --target-catalogs catalog1 --target-schemas bronze_1,silver_1

# Alternatively replicate streaming tables only - streaming tables must already exist in target
data-replicator configs/cross_metastore/streaming_tables_defaults.yaml --target-catalogs catalog1 --target-schemas bronze_1,silver_1

# Alternatively replicate delta tables only - streaming tables must already exist in target
data-replicator configs/cross_metastore/delta_tables_defaults.yaml --target-catalogs catalog1 --target-schemas bronze_1,silver_1

# Replicate volume for specific catalogs
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types volume --target-catalogs catalog1,catalog2,catalog3 

# Replicate sql streaming tables for specific catalogs
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types streaming_table --target-catalogs catalog1,catalog2,catalog3

# Replicate sql materialized views for specific catalogs
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types materialized_view --target-catalogs catalog1,catalog2,catalog3

# Replicate views for specific catalogs
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types view --target-catalogs catalog1,catalog2,catalog3

# Replicate UC functions (SQL scalar, SQL table-valued, Python UDFs) and their grants
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types function,function_grant --target-catalogs catalog1,catalog2,catalog3

# Replicate tags & comments
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types table_tag,column_tag,catalog_tag,schema_tag,volume_tag,column_comment --target-catalogs catalog1,catalog2,catalog3 

# Replicate permissions for specific catalogs (Not yet supported - WIP)
# Prerequisite: All user principals should be provisioned in the migrated workspace
data-replicator configs/cross_metastore/uc_metadata_defaults.yaml --uc-object-types permission --target-catalogs catalog1,catalog2,catalog3

# Replicate volume files for specific schemas
data-replicator configs/cross_metastore/volume_defaults.yaml --target-catalogs aaron_replication --target-schemas bronze_1,silver_1

# Alternatively replicate volume files for specific volume
data-replicator configs/cross_metastore/volume_defaults.yaml --target-catalogs aaron_replication --target-schemas bronze_1,silver_1 --target-volumes raw
```

6. Deploy - the tool can be deployed as Workflow Job using DAB. Check example job in <a href=./resources>resources</a> folder
```bash
databricks bundle validate
databricks bundle deploy
```

## Replication monitoring dashboard

`dashboards/replication_monitoring.lvdash.json` is an AI/BI (Lakeview) dashboard over the audit table (`audit_config.audit_table`). It has pages for Overview, Failures (still failing and open container failures), Performance, Coverage and Reconciliation, plus a Filters page (run ID, operation type, catalog, schema, object type, status, logged between) that applies to every page and every dataset.

**Deploy (opt-in).** The dashboard is not part of the default bundle, so existing job deploys are unchanged. To deploy it:

1. Add the resource to the include list in `databricks.yml`:
   ```yaml
   include:
     - resources/*.yml
     - dashboards/replication_monitoring.dashboard.yml
   ```
2. Deploy with the warehouse ID (validation fails with "dashboard warehouse_id is required" if it is missing):
   ```bash
   databricks bundle deploy -t dev --var warehouse_id=<sql-warehouse-id>
   ```

Variables (defined in `databricks.yml`, override with `--var`):

| Variable | Default | Meaning |
|---|---|---|
| `audit_catalog` | `data_replication` | Catalog of the audit table |
| `audit_schema` | `audit` | Schema of the audit table |
| `warehouse_id` | (empty; required with the dashboard include) | SQL warehouse the dashboard runs on |
| `dashboard_parent_path` | `/Workspace/Users/<you>/replication_dashboards` | Folder the dashboard is created in |

The dashboard reads `<audit_catalog>.<audit_schema>.audit_logging`. Bundle variables are not substituted inside dashboard JSON (a `${var...}` reference there fails deploy), so the catalog and schema are applied by `dataset_catalog` / `dataset_schema`, and the table name is fixed in the `audit_table` parameter default of all six datasets. A differently named audit table needs that default edited in the JSON before deploy.

**Permissions**: the deploying user needs `CAN USE` on the warehouse and `SELECT` on the audit table. Viewers need the dashboard shared with them plus the same table access.

**Audit table requirement**: the datasets select the `error_code` column. The audit logger tries to add it to an existing table on each run. If that `ALTER` is refused (it needs MODIFY on the table), an owner or a user with MODIFY must run it once, otherwise the dashboard queries fail:
```sql
ALTER TABLE <audit_catalog>.<audit_schema>.audit_logging ADD COLUMNS (error_code STRING)
```

**How the data is read**

- Every dataset scans the whole audit table: the window functions that decide "latest" run before the filters, so the filters only select which rows are shown.
- Run summary rows (`*_summary`, object type `ALL`) are excluded.
- A "failure" is status `failed` or `skipped_permanent`. The Overview's "Failed" counter and the Runs table's "Failed" column count only status `failed`, and are labelled that way; `skipped_permanent` is counted in "Skipped".
- Failure codes come from `error_code`. Rows written before `error_code` existed use a normalized message prefix (`UNCLASSIFIED: ...`), shown with `code_source = message_prefix`.
- **Still failing** = objects whose latest row across all runs is a failure (`failed` or `skipped_permanent`). Ties on `logging_time` are broken by `end_time`, then `attempt_number`; on a full tie a failure wins.
- **Open container failures** are failure rows with no object name. Each is scoped:
  - run-wide (no catalog): open until a later row of the same operation runs, of any catalog or object. If the operation never runs again, the row stays open.
  - catalog-level (catalog set, no schema or object): open until a later row of the same operation under that catalog, of any schema or object, runs. A partial run (`-ts` or `-tb`) under the catalog therefore clears the catalog's container row.
  - schema-level (schema set, no object): open until a later row of the same operation in that schema runs. A later row in another schema does not clear it.
  These are listed separately and are not part of "still failing".
- **Tables failing reconciliation now** = each table's latest reconciliation result, if it failed or was skipped as permanent. Container rows are not tables.
- Reconciliation counts come from `details.reconciliation_results.*` (`row_count_check.source_count`, `missing_data_check.total_missing_rows`, `schema_check.mismatch_count`) and `details.pinned_versions.*`.

## How to get help

Databricks support doesn't cover this content. For questions or bugs, please open a GitHub issue and the team will help on a best effort basis.


## License

&copy; 2025 Databricks, Inc. All rights reserved. The source in this notebook is provided subject to the Databricks License [https://databricks.com/db-license-source].  All included or referenced third party libraries are subject to the licenses set forth below.

