"""Offline checks for the replication monitoring AI/BI dashboard and its bundle resource.

The live checks (queries run on a warehouse against the audit table) are in the PR
evidence, not here. These tests keep the checked-in lvdash.json and the bundle wiring
consistent with each other and with the audit log codes in constants.py.
"""

import json
import re
from pathlib import Path

import pytest
import yaml

from data_replication.constants import PERMANENT_ERROR_CODES, SKIPPED_PERMANENT_STATUS

REPO = Path(__file__).resolve().parent.parent
DASHBOARD = REPO / "dashboards" / "replication_monitoring.lvdash.json"
RESOURCE = REPO / "dashboards" / "replication_monitoring.dashboard.yml"
BUNDLE = REPO / "databricks.yml"

EXPECTED_PAGES = [
    "filters",
    "overview",
    "failures",
    "performance",
    "coverage",
    "reconciliation",
]
EXPECTED_DATASETS = {
    "ds_container_open",
    "ds_audit",
    "ds_failures",
    "ds_latest",
    "ds_still_failing",
    "ds_reconciliation",
    "ds_reconciliation_failing",
}
FILTER_FIELDS = [
    "run_id",
    "operation_type",
    "catalog_name",
    "schema_name",
    "object_type",
    "status",
    "logging_time",
]
ALLOWED_FROM_TARGETS = {"IDENTIFIER(:audit_table)", "base", "enriched", "("}


@pytest.fixture(scope="module")
def lv():
    return json.loads(DASHBOARD.read_text())


@pytest.fixture(scope="module")
def datasets(lv):
    return {d["name"]: d for d in lv["datasets"]}


def _sql(dataset) -> str:
    return "".join(dataset["queryLines"])


def _widgets(lv):
    for page in lv["pages"]:
        for item in page["layout"]:
            yield page, item


def test_dashboard_is_valid_json_with_expected_pages(lv):
    assert [p["name"] for p in lv["pages"]] == EXPECTED_PAGES
    assert lv["pages"][0]["pageType"] == "PAGE_TYPE_GLOBAL_FILTERS"
    assert all(p["pageType"] == "PAGE_TYPE_CANVAS" for p in lv["pages"][1:])


def test_expected_datasets_exist(datasets):
    assert set(datasets) == EXPECTED_DATASETS


def test_every_dataset_reads_audit_table_only_through_parameter(datasets):
    for name, ds in datasets.items():
        sql = _sql(ds)
        assert "data_replication" not in sql, name
        assert "audit_logging" not in sql, name
        assert sql.count("FROM IDENTIFIER(:audit_table)") == 1, name
        params = ds.get("parameters", [])
        assert [p["keyword"] for p in params] == ["audit_table"], name
        assert params[0]["dataType"] == "STRING", name
        # Every FROM target is the parameterized table, a CTE, or a subquery.
        targets = {m.group(1) for m in re.finditer(r"\bFROM\s+(\S+)", sql)}
        assert all(t in ALLOWED_FROM_TARGETS or t.startswith("(") for t in targets), (
            name,
            targets,
        )


def test_audit_table_parameter_default_is_bare_table_name(datasets):
    # Catalog and schema come from the bundle (dataset_catalog / dataset_schema).
    for ds in datasets.values():
        value = ds["parameters"][0]["defaultSelection"]["values"]["values"][0]["value"]
        assert value == "audit_logging"


def test_summary_rows_are_excluded_from_object_level_datasets(datasets):
    sql = _sql(datasets["ds_audit"])
    assert "RIGHT(operation_type, 8) <> '_summary'" in sql
    assert "object_type <> 'ALL'" in sql


def test_permanent_codes_match_constants(datasets):
    sql = _sql(datasets["ds_audit"])
    match = re.search(r"failure_code IN \(([^)]*)\)", sql)
    assert match, "permanent code list missing from ds_audit"
    codes = set(re.findall(r"'([A-Z_]+)'", match.group(1)))
    assert codes == set(PERMANENT_ERROR_CODES)


def test_skipped_permanent_status_is_counted_as_skipped(datasets):
    sql = _sql(datasets["ds_audit"])
    assert f"'skipped', '{SKIPPED_PERMANENT_STATUS}'" in sql
    assert f"status IN ('failed', '{SKIPPED_PERMANENT_STATUS}')" in sql


def test_failure_code_falls_back_to_message_prefix(datasets):
    sql = _sql(datasets["ds_audit"])
    assert "COALESCE(" in sql
    assert "error_code," in sql
    assert "'UNCLASSIFIED: '" in sql
    assert "'UNKNOWN'" in sql


def test_latest_row_uses_row_number_per_object(datasets):
    sql = _sql(datasets["ds_audit"])
    assert "ROW_NUMBER() OVER (" in sql
    assert (
        "PARTITION BY operation_type, catalog_name, schema_name, object_name, object_type"
        in sql
    )
    assert "ORDER BY logging_time DESC" in sql
    assert "WHERE is_latest = 1 AND is_failing = 1" in _sql(
        datasets["ds_still_failing"]
    )


def test_reconciliation_paths_match_keys_the_code_writes(datasets):
    sql = _sql(datasets["ds_reconciliation"])
    for path in [
        "$.reconciliation_results.row_count_check.source_count",
        "$.reconciliation_results.row_count_check.target_count",
        "$.reconciliation_results.row_count_check.difference",
        "$.reconciliation_results.missing_data_check.total_missing_rows",
        "$.reconciliation_results.schema_check.mismatch_count",
        "$.pinned_versions.source_version",
        "$.pinned_versions.target_version",
        "$.reconciliation_mode",
        "$.version_fallback_reason",
        "$.failed_checks",
    ]:
        assert path in sql, path
    assert "WHERE operation_type = 'reconciliation'" in sql


def test_every_filter_field_is_in_every_dataset(datasets):
    for name, ds in datasets.items():
        sql = _sql(ds)
        for col in FILTER_FIELDS:
            assert re.search(rf"\b{col}\b", sql), (name, col)


def test_global_filters_cover_every_dataset(lv):
    filter_page = lv["pages"][0]
    filters = [
        item["widget"]
        for item in filter_page["layout"]
        if item["widget"].get("spec", {}).get("widgetType", "").startswith("filter")
    ]
    assert len(filters) == len(FILTER_FIELDS)
    for widget in filters:
        queries = {q["name"]: q["query"]["datasetName"] for q in widget["queries"]}
        assert set(queries.values()) == EXPECTED_DATASETS
        for field in widget["spec"]["encodings"]["fields"]:
            assert field["queryName"] in queries
        assert {f["fieldName"] for f in widget["spec"]["encodings"]["fields"]} == {
            widget["queries"][0]["query"]["fields"][0]["name"]
        }


def test_widget_names_and_versions(lv):
    for page, item in _widgets(lv):
        widget = item["widget"]
        assert re.fullmatch(r"[A-Za-z0-9_-]+", widget["name"]), widget["name"]
        spec = widget.get("spec")
        if spec is None:
            assert "multilineTextboxSpec" in widget, widget["name"]
            continue
        expected = {"bar": 3, "line": 3}.get(spec["widgetType"], 2)
        assert spec["version"] == expected, widget["name"]


def test_widget_fields_match_dataset_queries(lv, datasets):
    for page, item in _widgets(lv):
        widget = item["widget"]
        for q in widget.get("queries", []):
            query = q["query"]
            assert query["datasetName"] in datasets, widget["name"]
            names = {f["name"] for f in query["fields"]}
            spec = widget.get("spec")
            if spec is None:
                continue
            enc = spec["encodings"]
            used = []
            for key in ("value", "x", "y", "color"):
                if key in enc:
                    used.append(enc[key]["fieldName"])
            used += [c["fieldName"] for c in enc.get("columns", [])]
            used += [
                f["fieldName"]
                for f in enc.get("fields", [])
                if f.get("queryName") == q["name"]
            ]
            for field in used:
                assert field in names, (page["name"], widget["name"], field)


def test_layout_rows_fill_six_columns(lv):
    for page in lv["pages"]:
        rows = {}
        for item in page["layout"]:
            pos = item["position"]
            assert 0 <= pos["x"] and pos["x"] + pos["width"] <= 6, (
                page["name"],
                item["widget"]["name"],
            )
            rows.setdefault(pos["y"], []).append(pos["width"])
        for y, widths in rows.items():
            assert sum(widths) == 6, (page["name"], y, widths)


def test_bundle_resource_is_consistent_with_databricks_yml():
    resource = yaml.safe_load(RESOURCE.read_text())["resources"]["dashboards"][
        "replication_monitoring"
    ]
    bundle = yaml.safe_load(BUNDLE.read_text())
    variables = bundle["variables"]
    assert (RESOURCE.parent / resource["file_path"]).resolve() == DASHBOARD.resolve()
    for key in (
        "warehouse_id",
        "dashboard_parent_path",
        "audit_catalog",
        "audit_schema",
    ):
        assert key in variables, key
    for field in ("warehouse_id", "parent_path", "dataset_catalog", "dataset_schema"):
        value = resource[field]
        match = re.fullmatch(r"\$\{var\.(\w+)\}", value)
        assert match and match.group(1) in variables, (field, value)
    # Variable defaults point at the audit table name the code creates by default.
    assert variables["audit_catalog"]["default"] == "data_replication"
    assert variables["audit_schema"]["default"] == "audit"


def test_dashboard_file_has_no_variable_placeholders():
    # DAB does not resolve ${var...} inside dashboard JSON (deploy fails), so none may remain.
    assert "${" not in DASHBOARD.read_text()


def test_dashboard_is_opt_in_and_job_deploys_need_no_warehouse():
    bundle = yaml.safe_load(BUNDLE.read_text())
    # The default include glob must not pick up the dashboard resource.
    assert bundle["include"] == ["resources/*.yml"]
    assert not list((REPO / "resources").glob("replication_monitoring*"))
    # warehouse_id has an empty default so validate/deploy of the job resources needs no --var.
    assert bundle["variables"]["warehouse_id"]["default"] == ""
