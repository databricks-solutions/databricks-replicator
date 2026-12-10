# Databricks notebook source
# MAGIC %md
# MAGIC # Data replicator
# MAGIC
# MAGIC Runs the replicator in this notebook's Spark runtime using `data_replication.run`.
# MAGIC Set the widgets above, then **Run all**. The cell fails (and a job run shows as failed)
# MAGIC if any object fails; the audit table holds the per-object results.
# MAGIC
# MAGIC Requires this repo's `src/` next to the `notebooks/` folder (Git folder or workspace copy),
# MAGIC and serverless environment version 5 (or another runtime with Databricks Connect).

# COMMAND ----------

import json
import os
import sys

dbutils.widgets.text("config_path", "", "Config YAML (absolute /Workspace path)")
dbutils.widgets.dropdown(
    "operation",
    "all",
    ["all", "backup", "replication", "reconciliation"],
    "Operation",
)
dbutils.widgets.text("target_catalogs", "", "Target catalogs (comma-separated)")
dbutils.widgets.text("target_schemas", "", "Target schemas (comma-separated)")
dbutils.widgets.text("target_tables", "", "Target tables (comma-separated)")
dbutils.widgets.text("uc_object_types", "", "UC object types (e.g. all or table,view)")
dbutils.widgets.text(
    "table_types", "", "Table types (managed,external,streaming_table)"
)
dbutils.widgets.text("concurrency", "", "Max concurrent tasks")
dbutils.widgets.text("run_id", "", "Run id (blank: generated)")
dbutils.widgets.text("environment", "", "Environment name in environments.yaml")
dbutils.widgets.text("profile", "", "Databricks CLI profile (blank on notebooks)")

# COMMAND ----------

# The repo root is two levels above this notebook (<repo>/notebooks/run_replicator).
# notebookPath() has no /Workspace prefix, so add it, as src/data_replication/main.py does.
_nb_path = (
    dbutils.notebook.entry_point.getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)
if not _nb_path.startswith("/Workspace"):
    _nb_path = "/Workspace" + _nb_path
_src = os.path.join(os.path.dirname(os.path.dirname(_nb_path)), "src")
if _src not in sys.path:
    sys.path.insert(0, _src)

from data_replication import ReplicationRunError, run  # noqa: E402
from data_replication.api import status_counts  # noqa: E402

# COMMAND ----------


def _widget(name: str):
    """Blank widgets mean 'not set' (CLI default)."""
    return dbutils.widgets.get(name).strip() or None


config_path = _widget("config_path")
if not config_path:
    raise ValueError("The config_path widget is required")

concurrency = _widget("concurrency")
try:
    outcome = run(
        config_path,
        operations=[_widget("operation") or "all"],
        target_catalogs=_widget("target_catalogs"),
        target_schemas=_widget("target_schemas"),
        target_tables=_widget("target_tables"),
        uc_object_types=_widget("uc_object_types"),
        table_types=_widget("table_types"),
        concurrency=int(concurrency) if concurrency else None,
        run_id=_widget("run_id"),
        environment=_widget("environment"),
        profile=_widget("profile"),
        raise_on_failure=True,
    )
except ReplicationRunError as err:
    # Re-raise so the cell and the job run show as failed. The message carries the
    # run id and audit table.
    print(err)
    raise

# COMMAND ----------

result = {
    "status": "success",
    "run_id": outcome.run_id,
    "audit_table": outcome.audit_table,
    "exit_code": outcome.exit_code,
    "failed_phases": outcome.failed_phases,
}
# Per-object status counts from the audit table (best effort). `spark` is this
# notebook's session, so this works when the audit table is in this workspace and
# is left out of the summary otherwise.
if outcome.audit_table:
    counts = status_counts(spark, outcome.audit_table, outcome.run_id)
    if counts is not None:
        result["object_status_counts"] = counts
print(json.dumps(result, indent=2))
dbutils.notebook.exit(json.dumps(result))
