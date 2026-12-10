"""Offline tests for generate-config rendering: group documents, Pydantic
validation through ConfigLoader, Markdown/CSV summary and DAB job YAML."""

from __future__ import annotations

import csv
import io
from copy import deepcopy
from datetime import datetime, timezone

import pytest
import yaml

from data_replication.generate_config.plan import (
    GB,
    PlanOptions,
    ProfiledTable,
    make_size_buckets,
    plan_catalog,
)
from data_replication.generate_config.render import (
    SummaryReport,
    TableNarrowing,
    build_group_document,
    dump_group_yaml,
    render_job_yaml,
    render_summary_csv,
    render_summary_markdown,
    table_narrowing,
    validate_group_document,
)

ENV = {
    "version": "1.0",
    "environments": {
        "default_env": {
            "is_default": True,
            "source_databricks_connect_config": {
                "name": "src",
                "host": "https://src.example.com",
                "token": None,
            },
            "target_databricks_connect_config": {
                "name": "tgt",
                "host": "https://tgt.example.com",
                "token": None,
            },
        }
    },
}

TEMPLATE = {
    "version": "1.0",
    "replication_group": "i44_template",
    "table_types": ["managed", "external"],
    "audit_config": {"audit_table": "data_replication.audit.audit_logging"},
    "cloud_url_mapping": {"abfss://a/": "s3://b/"},
    "concurrency": {
        "max_workers": 4,
        "timeout_seconds": 1800,
        "parallel_table_filter": 4,
    },
    "retry": {"max_attempts": 1, "retry_delay_seconds": 5},
    "target_catalogs": [
        {
            "catalog_name": "cat",
            "replication_config": {"enabled": True},
            "target_schemas": [
                {
                    "schema_name": "s",
                    "table_types": ["managed", "external"],
                    "concurrency": {"max_workers": 99},
                }
            ],
        }
    ],
}


@pytest.fixture
def env_dir(tmp_path):
    (tmp_path / "environments.yaml").write_text(yaml.safe_dump(ENV))
    return tmp_path


def _t(schema, table, size=None, ttype="managed"):
    return ProfiledTable("cat", schema, table, ttype, size_bytes=size)


def _groups(tables, **opts):
    options = PlanOptions(
        max_group_bytes=opts.get("max_bytes", 2000 * GB),
        max_group_tables=opts.get("max_tables", 500),
        buckets=tuple(make_size_buckets((10, 100, 1024))),
    )
    return plan_catalog(tables, options)


class TestGroupDocument:
    def test_whole_standard_schema_with_xl_excluded_and_template_copied(self):
        groups = _groups(
            [
                _t("s", "a", 1),
                _t("s", "big", 2048 * GB),
                _t("s", "st", 1, "streaming_table"),
            ]
        )
        standard = next(g for g in groups if g.kind == "standard")
        settings = {"s": {"table_types": ["managed", "external"]}}
        doc = build_group_document(TEMPLATE, standard, schema_settings=settings)
        assert "target_catalogs" in doc and len(doc["target_catalogs"]) == 1
        entry = doc["target_catalogs"][0]
        assert entry["catalog_name"] == "cat"
        assert entry["replication_config"] == {"enabled": True}
        # schema entry takes the effective schema settings, never its concurrency
        (schema,) = entry["target_schemas"]
        assert schema["schema_name"] == "s"
        assert schema["table_types"] == ["managed", "external"]
        assert "concurrency" not in schema
        assert schema["exclude_tables"] == [{"table_name": "big"}, {"table_name": "st"}]
        assert "tables" not in schema
        # template system settings are copied
        assert doc["audit_config"] == TEMPLATE["audit_config"]
        assert doc["cloud_url_mapping"] == TEMPLATE["cloud_url_mapping"]
        assert doc["replication_group"].startswith("i44_template__cat__")

    def test_derived_concurrency_and_retry_replace_template_values(self):
        groups = _groups([_t("s", f"t{i}", 1) for i in range(8)])
        (group,) = groups
        doc = build_group_document(TEMPLATE, group)
        conc = doc["target_catalogs"][0]["concurrency"]
        assert conc["max_workers"] == group.settings.max_workers
        assert conc["timeout_seconds"] == group.settings.timeout_seconds
        assert conc["parallel_table_filter"] == 4  # template value kept
        assert conc["largest_first"] is True
        assert "size_buckets" not in conc
        assert doc["target_catalogs"][0]["retry"] == {
            "max_attempts": 3,
            "retry_delay_seconds": 5,
        }

    def test_explicit_table_list_when_effective_scope_narrows_tables(self):
        # The decision comes from the loaded (effective) config, so CLI overrides
        # such as -ts/-tb count even though the raw template has no table lists.
        groups = _groups([_t("s", "a", 1), _t("s", "b", 1)])
        narrowing = TableNarrowing(schemas=frozenset({"s"}))
        doc = build_group_document(TEMPLATE, groups[0], narrowing=narrowing)
        (schema,) = doc["target_catalogs"][0]["target_schemas"]
        assert schema["tables"] == [{"table_name": "a"}, {"table_name": "b"}]
        assert "exclude_tables" not in schema

    def test_catalog_expression_forces_explicit_lists_everywhere(self):
        groups = _groups([_t("s", "a", 1), _t("s", "b", 1)])
        doc = build_group_document(
            TEMPLATE, groups[0], narrowing=TableNarrowing(catalog=True)
        )
        (schema,) = doc["target_catalogs"][0]["target_schemas"]
        assert schema["tables"] == [{"table_name": "a"}, {"table_name": "b"}]

    def test_unnarrowed_whole_schema_stays_whole(self):
        groups = _groups([_t("s", "a", 1), _t("s", "b", 1)])
        settings = {"s": {"table_types": ["managed", "external"]}}
        doc = build_group_document(TEMPLATE, groups[0], schema_settings=settings)
        (schema,) = doc["target_catalogs"][0]["target_schemas"]
        assert schema == {"schema_name": "s", "table_types": ["managed", "external"]}

    def test_table_narrowing_reads_the_loaded_catalog(self):
        from data_replication.config.models import TargetCatalogConfig

        plain = TargetCatalogConfig(catalog_name="c")
        assert table_narrowing(plain) == TableNarrowing()
        tables = TargetCatalogConfig(
            catalog_name="c",
            target_schemas=[{"schema_name": "s", "tables": [{"table_name": "a"}]}],
        )
        assert table_narrowing(tables) == TableNarrowing(schemas=frozenset({"s"}))
        expr = TargetCatalogConfig(
            catalog_name="c", schema_table_filter_expression="table_name like 'a%'"
        )
        assert table_narrowing(expr) == TableNarrowing(catalog=True)

    def test_catalog_scope_keys_are_dropped_from_template(self):
        template = deepcopy(TEMPLATE)
        template["target_catalogs"][0]["schema_table_filter_expression"] = (
            "table_name like 'x%'"
        )
        template["target_catalogs"][0]["exclude_schemas"] = [{"schema_name": "zz"}]
        (group,) = _groups([_t("s", "a", 1)])
        entry = build_group_document(template, group)["target_catalogs"][0]
        assert "schema_table_filter_expression" not in entry
        assert "exclude_schemas" not in entry

    def test_catalog_not_in_template_gets_minimal_entry(self):
        template = deepcopy(TEMPLATE)
        template.pop("target_catalogs")
        (group,) = _groups([_t("s", "a", 1)])
        doc = build_group_document(template, group)
        assert doc["target_catalogs"][0]["catalog_name"] == "cat"

    def test_skip_probe_sets_flag_and_drops_size_options(self):
        options = PlanOptions(
            max_group_bytes=GB,
            max_group_tables=10,
            buckets=tuple(make_size_buckets((10, 100, 1024))),
            skip_size_probe=True,
        )
        (group,) = plan_catalog([_t("s", "a"), _t("s", "b")], options)
        conc = build_group_document(TEMPLATE, group)["target_catalogs"][0][
            "concurrency"
        ]
        assert conc["skip_size_probe"] is True
        assert conc["largest_first"] is False
        assert "size_buckets" not in conc


class TestValidation:
    def test_generated_document_passes_pydantic_models_via_loader(self, env_dir):
        groups = _groups(
            [
                _t("s", "a", 1),
                _t("s", "big", 2048 * GB),
                _t("s", "m", 50 * GB),
                _t("t", "x", 500 * GB),
            ]
        )
        for group in groups:
            doc = build_group_document(TEMPLATE, group)
            config = validate_group_document(doc, env_dir / "group.yaml")
            assert config.target_catalogs[0].catalog_name == "cat"
            assert (
                config.target_catalogs[0].concurrency.max_workers
                == group.settings.max_workers
            )
            assert (
                config.target_catalogs[0].concurrency.timeout_seconds
                == group.settings.timeout_seconds
            )

    def test_size_buckets_in_generated_group_validate(self, env_dir):
        (group,) = _groups([_t("s", "a", 1), _t("s", "b", 500 * GB)])
        assert group.settings.size_buckets is not None
        config = validate_group_document(
            build_group_document(TEMPLATE, group), env_dir / "g.yaml"
        )
        names = [b.name for b in config.target_catalogs[0].concurrency.size_buckets]
        assert names == ["S", "M", "L", "XL"]

    def test_invalid_document_raises_configuration_error(self, env_dir):
        bad = build_group_document(TEMPLATE, _groups([_t("s", "a", 1)])[0])
        bad["target_catalogs"][0]["concurrency"]["max_workers"] = 0
        from data_replication.config.loader import ConfigurationError

        with pytest.raises(ConfigurationError):
            validate_group_document(bad, env_dir / "g.yaml")


class TestYamlDump:
    def test_dump_round_trips_and_has_header(self):
        (group,) = _groups([_t("s", "a", 1)])
        doc = build_group_document(TEMPLATE, group)
        text = dump_group_yaml(doc, ["generated by test"])
        assert text.startswith("# generated by test\n")
        assert yaml.safe_load(text) == doc


class TestSummary:
    def _report(self, groups, **kw):
        return SummaryReport(
            template="configs/x.yaml",
            generated_at=datetime(2026, 12, 10, tzinfo=timezone.utc),
            probe_enabled=kw.get("probe_enabled", True),
            groups=groups,
            caps={"max_group_size_gb": 2000, "max_group_tables": 500},
            unsized=kw.get("unsized", []),
        )

    def test_markdown_lists_each_group_in_run_order_with_settings(self):
        groups = _groups(
            [
                _t("s", "big", 2048 * GB),
                _t("s", "a", 1),
                _t("s", "st", 1, "streaming_table"),
            ]
        )
        md = render_summary_markdown(self._report(groups, unsized=["s.u1"]))
        assert "# generate-config summary" in md
        assert groups[0].file_name in md
        assert "## Groups (suggested run order)" in md
        assert "| 1 |" in md
        assert "s.u1" in md
        assert "2048.00 GiB" in md

    def test_markdown_flags_dry_run_and_skipped_probe(self):
        md = render_summary_markdown(self._report([], probe_enabled=False))
        assert "skipped" in md.lower()

    def test_csv_has_one_row_per_group_with_numeric_settings(self):
        groups = _groups([_t("s", "big", 2048 * GB), _t("s", "a", 1)])
        text = render_summary_csv(self._report(groups))
        rows = list(csv.DictReader(io.StringIO(text)))
        assert len(rows) == len(groups)
        assert rows[0]["file"] == groups[0].file_name
        assert int(rows[0]["max_workers"]) == groups[0].settings.max_workers
        assert rows[0]["kind"] == "xl"


class TestJobYaml:
    def test_one_task_per_group_parallel_by_default(self):
        groups = _groups([_t("s", "big", 2048 * GB), _t("s", "a", 1)])
        paths = [f"configs/generated/{g.file_name}" for g in groups]
        doc = yaml.safe_load(
            render_job_yaml("gen_job", list(zip(groups, paths)), sequential=False)
        )
        job = doc["resources"]["jobs"]["gen_job"]
        assert len(job["tasks"]) == len(groups)
        assert all("depends_on" not in t for t in job["tasks"])
        params = job["tasks"][0]["spark_python_task"]["parameters"]
        assert params == ["${workspace.file_path}/" + paths[0]]
        assert job["tasks"][0]["spark_python_task"]["python_file"].endswith(
            "src/data_replication/main.py"
        )

    def test_sequential_chains_tasks(self):
        groups = _groups([_t("s", "big", 2048 * GB), _t("s", "a", 1)])
        paths = [f"configs/generated/{g.file_name}" for g in groups]
        doc = yaml.safe_load(
            render_job_yaml("gen_job", list(zip(groups, paths)), sequential=True)
        )
        tasks = doc["resources"]["jobs"]["gen_job"]["tasks"]
        assert "depends_on" not in tasks[0]
        assert tasks[1]["depends_on"] == [{"task_key": tasks[0]["task_key"]}]


class TestJobYamlExtraArgs:
    def test_environment_arguments_are_passed_to_every_task(self):
        groups = _groups([_t("s", "big", 2048 * GB), _t("s", "a", 1)])
        paths = [f"configs/generated/{g.file_name}" for g in groups]
        extra = ["--environment", "dev", "--env-path", "configs/environments.yaml"]
        doc = yaml.safe_load(
            render_job_yaml(
                "gen_job", list(zip(groups, paths)), sequential=False, extra_args=extra
            )
        )
        for task in doc["resources"]["jobs"]["gen_job"]["tasks"]:
            params = task["spark_python_task"]["parameters"]
            assert params[1:] == extra


class TestSchemaSettingsFromEffectiveConfig:
    def test_raw_template_schema_keys_are_not_copied(self):
        # Without effective settings for the schema (for example when -ts replaced
        # target_schemas), the template's table_types must not come back.
        (group,) = _groups([_t("s", "a", 1)])
        doc = build_group_document(TEMPLATE, group)
        (schema,) = doc["target_catalogs"][0]["target_schemas"]
        assert schema == {"schema_name": "s"}

    def test_effective_schema_settings_are_copied_minus_scope_and_derived(self):
        (group,) = _groups([_t("s", "a", 1)])
        settings = {
            "s": {
                "table_types": ["managed"],
                "tables": [{"table_name": "a"}],
                "concurrency": {"max_workers": 99},
                "retry": {"max_attempts": 9},
            }
        }
        doc = build_group_document(TEMPLATE, group, schema_settings=settings)
        (schema,) = doc["target_catalogs"][0]["target_schemas"]
        # tables and exclude_tables are scope keys: the group decides them, so the
        # single-table group here is a whole-schema entry with no tables key.
        assert schema == {"schema_name": "s", "table_types": ["managed"]}


class TestTemplateCatalogLookup:
    def test_catalog_names_match_case_insensitively(self):
        from data_replication.generate_config.render import template_catalog

        template = {
            "target_catalogs": [
                {"catalog_name": "CAT", "replication_config": {"enabled": True}}
            ]
        }
        assert template_catalog(template, "cat") == {
            "catalog_name": "CAT",
            "replication_config": {"enabled": True},
        }
        assert template_catalog(template, "other") == {}
