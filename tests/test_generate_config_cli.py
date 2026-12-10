"""End-to-end tests for ``data-replicator generate-config`` with a fake source Spark
session (information_schema rows and DESCRIBE DETAIL answers). Real
ConfigLoader, real Pydantic models, real files in tmp_path."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
import yaml

from data_replication.cli import main as cli_main
from data_replication.config.loader import ConfigLoader
from data_replication.generate_config import cli as gen

GB = 1024**3

ENV = {
    "version": "1.0",
    "environments": {
        "test_env": {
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
    "replication_group": "i44_test",
    "table_types": ["managed", "external", "streaming_table"],
    "audit_config": {"audit_table": "data_replication.audit.audit_logging"},
    "replication_config": {"enabled": True},
    "concurrency": {"max_workers": 4, "timeout_seconds": 1800},
    "retry": {"max_attempts": 1, "retry_delay_seconds": 5},
    "target_catalogs": [{"catalog_name": "cat"}],
}


def _rows(*tuples):
    return list(tuples)


class FakeSpark:
    """Answers the two query shapes generate-config issues."""

    def __init__(self, scope, sizes):
        self.scope = scope  # (schema, table, TYPE) tuples
        self.sizes = sizes  # "cat.s.t" -> bytes (missing -> probe error)
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)
        df = MagicMock()
        if "information_schema.tables" in statement:
            df.collect.return_value = self.scope
            return df
        name = statement[len("DESCRIBE DETAIL ") :].replace("`", "")
        if name not in self.sizes:
            df.collect.side_effect = RuntimeError("no access")
            return df
        row = MagicMock()
        row.asDict.return_value = {
            "sizeInBytes": self.sizes[name],
            "numFiles": 1,
            "format": "delta",
        }
        df.collect.return_value = [row]
        return df

    def describe_statements(self):
        return [s for s in self.statements if s.startswith("DESCRIBE")]


@pytest.fixture
def workspace(tmp_path):
    (tmp_path / "environments.yaml").write_text(yaml.safe_dump(ENV))
    template = tmp_path / "template.yaml"
    template.write_text(yaml.safe_dump(TEMPLATE, sort_keys=False))
    return tmp_path


SCOPE = [
    ("s", "small", "MANAGED"),
    ("s", "medium", "MANAGED"),
    ("s", "huge", "MANAGED"),
    ("s", "st", "STREAMING_TABLE"),
    ("s", "v", "VIEW"),
]
SIZES = {
    "cat.s.small": 1 * GB,
    "cat.s.medium": 50 * GB,
    "cat.s.huge": 2048 * GB,
    "cat.s.st": 2 * GB,
}


def _argv(workspace, *extra):
    return [
        str(workspace / "template.yaml"),
        "--env-path",
        str(workspace / "environments.yaml"),
        "--output-dir",
        str(workspace / "out"),
        "--max-group-tables",
        "10",
        *extra,
    ]


def _run(workspace, spark, *extra):
    return gen.run(_argv(workspace, *extra), connect=lambda args, loaded: spark)


class TestParseArgs:
    def test_defaults(self, workspace):
        args = gen.parse_args([str(workspace / "template.yaml")])
        assert args.max_group_size_gb == 2000.0
        assert args.max_group_tables == 500
        assert args.max_workers_cap == 32
        assert args.skip_size_probe is False
        assert args.dry_run is False

    @pytest.mark.parametrize(
        "extra",
        [
            ["--max-group-size-gb", "0"],
            ["--max-group-tables", "0"],
            ["--max-workers-cap", "1"],
            ["--probe-workers", "0"],
        ],
    )
    def test_out_of_range_values_rejected(self, extra):
        with pytest.raises(ValueError):
            gen.parse_args(["t.yaml", *extra])

    def test_bad_thresholds_rejected_by_run(self, workspace, capsys):
        code = gen.run(
            _argv(workspace, "--size-thresholds-gb", "100,10,5"),
            connect=lambda a, cfg: FakeSpark([], {}),
        )
        assert code == 1
        assert "strictly increasing" in capsys.readouterr().err


class TestDryRun:
    def test_writes_nothing_and_prints_plan(self, workspace, capsys):
        spark = FakeSpark(SCOPE, SIZES)
        code = _run(workspace, spark, "--dry-run")
        assert code == 0
        assert not (workspace / "out").exists()
        out = capsys.readouterr()
        assert "# generate-config summary" in out.out
        assert "dry run" in out.err


class TestRealRun:
    def test_writes_one_validated_yaml_per_group_plus_reports(self, workspace, capsys):
        spark = FakeSpark(SCOPE, SIZES)
        code = _run(workspace, spark)
        assert code == 0
        out = workspace / "out"
        files = sorted(p.name for p in out.glob("*.yaml"))
        assert files == [
            "cat__group_01_xl.yaml",
            "cat__group_02_standard.yaml",
            "cat__group_03_streaming.yaml",
        ]
        assert (
            (out / "generate_config_summary.md")
            .read_text()
            .startswith("# generate-config summary")
        )
        assert (
            (out / "generate_config_summary.csv")
            .read_text()
            .splitlines()[0]
            .startswith("run_order,file")
        )

        # every generated file loads through the real loader, as a run would
        for name in files:
            config = ConfigLoader.load_from_file(
                out / name, env_path=str(workspace / "environments.yaml")
            )
            assert config.target_catalogs[0].catalog_name == "cat"

        xl = yaml.safe_load((out / "cat__group_01_xl.yaml").read_text())
        assert xl["target_catalogs"][0]["target_schemas"] == [
            {"schema_name": "s", "tables": [{"table_name": "huge"}]}
        ]
        standard = yaml.safe_load((out / "cat__group_02_standard.yaml").read_text())
        (schema,) = standard["target_catalogs"][0]["target_schemas"]
        assert schema == {
            "schema_name": "s",
            "exclude_tables": [{"table_name": "huge"}, {"table_name": "st"}],
        }
        # medium and the view stay in the whole-schema standard entry (not excluded)
        assert "medium" not in standard_text(out)
        streaming = yaml.safe_load((out / "cat__group_03_streaming.yaml").read_text())
        assert streaming["target_catalogs"][0]["target_schemas"] == [
            {"schema_name": "s", "tables": [{"table_name": "st"}]}
        ]

    def test_skip_size_probe_issues_no_describe_and_sets_flag(self, workspace):
        spark = FakeSpark(SCOPE, SIZES)
        code = _run(workspace, spark, "--skip-size-probe")
        assert code == 0
        assert spark.describe_statements() == []
        out = workspace / "out"
        names = sorted(p.name for p in out.glob("*.yaml"))
        # no XL isolation without sizes: one standard group and one streaming group
        assert names == ["cat__group_01_standard.yaml", "cat__group_02_streaming.yaml"]
        for name in names:
            conc = yaml.safe_load((out / name).read_text())["target_catalogs"][0][
                "concurrency"
            ]
            assert conc["skip_size_probe"] is True
            assert "size_buckets" not in conc
        report = (out / "generate_config_summary.md").read_text()
        assert "skipped" in report

    def test_probe_failure_is_reported_as_unsized(self, workspace):
        spark = FakeSpark([("s", "a", "MANAGED")], {})
        assert _run(workspace, spark) == 0
        report = (workspace / "out" / "generate_config_summary.md").read_text()
        assert "cat.s.a" in report

    def test_emit_job_yaml_writes_one_task_per_group(self, workspace):
        spark = FakeSpark(SCOPE, SIZES)
        assert _run(workspace, spark, "--emit-job-yaml", "--job-sequential") == 0
        job = yaml.safe_load((workspace / "out" / gen.JOB_FILE_NAME).read_text())
        tasks = job["resources"]["jobs"]["data_replication_generated"]["tasks"]
        assert len(tasks) == 3
        assert tasks[1]["depends_on"] == [{"task_key": tasks[0]["task_key"]}]

    def test_stale_group_files_are_warned_about(self, workspace, capsys):
        out = workspace / "out"
        out.mkdir()
        (out / "cat__group_09_standard.yaml").write_text("x")
        assert _run(workspace, FakeSpark(SCOPE, SIZES)) == 0
        assert "cat__group_09_standard.yaml" in capsys.readouterr().err


class TestFailures:
    def test_no_catalogs_is_a_configuration_error(self, workspace, capsys):
        (workspace / "template.yaml").write_text(
            yaml.safe_dump({**TEMPLATE, "target_catalogs": []}, sort_keys=False)
        )
        code = gen.run(
            _argv(workspace),
            connect=lambda a, cfg: FakeSpark([], {}),
        )
        assert code == 1
        assert not (workspace / "out").exists()
        assert "target catalog" in capsys.readouterr().err

    def test_invalid_group_writes_nothing(self, workspace, capsys, monkeypatch):
        def boom(doc, path, env=None, env_path=None):
            from data_replication.config.loader import ConfigurationError

            raise ConfigurationError("bad concurrency")

        monkeypatch.setattr(gen, "validate_group_document", boom)
        code = _run(workspace, FakeSpark(SCOPE, SIZES))
        assert code == 1
        assert not (workspace / "out").exists()
        assert "bad concurrency" in capsys.readouterr().err

    def test_table_types_flag_is_applied_to_the_scope(self, workspace):
        spark = FakeSpark(SCOPE, SIZES)
        assert _run(workspace, spark, "-tt", "managed") == 0
        # the profile query carries the table type filter
        assert any("table_type = 'MANAGED'" in s for s in spark.statements)


class TestDispatch:
    def test_generate_config_is_dispatched_before_replication_parser(self, monkeypatch):
        calls = []
        import data_replication.generate_config.cli as module

        monkeypatch.setattr(
            module, "run", lambda argv=None, connect=None: calls.append(argv) or 0
        )
        monkeypatch.setattr(
            "sys.argv", ["data-replicator", "generate-config", "t.yaml", "--dry-run"]
        )
        assert cli_main.main() == 0
        assert calls == [["t.yaml", "--dry-run"]]

    def test_config_path_still_goes_to_replication_parser(self, monkeypatch):
        import data_replication.main as replication_main

        seen = []
        monkeypatch.setattr(replication_main, "main", lambda: seen.append(True) or 0)
        monkeypatch.setattr(
            "sys.argv", ["data-replicator", "config.yaml", "--validate-only"]
        )
        assert cli_main.main() == 0
        assert seen == [True]


def standard_text(out):
    return (out / "cat__group_02_standard.yaml").read_text()


def test_explicit_template_source_catalog_is_profiled(workspace):
    template = {
        **TEMPLATE,
        "replication_config": {"enabled": True, "source_catalog": "src_cat"},
    }
    (workspace / "template.yaml").write_text(yaml.safe_dump(template, sort_keys=False))
    spark = FakeSpark(SCOPE, {})
    assert _run(workspace, spark, "--skip-size-probe") == 0
    assert any(
        "FROM `src_cat`.information_schema.tables" in s for s in spark.statements
    )


def _group_docs(workspace):
    out = workspace / "out"
    return {
        p.name: yaml.safe_load(p.read_text())["target_catalogs"][0]
        for p in sorted(out.glob("*__group_*.yaml"))
    }


class TestScopeOverridesReachTheYaml:
    def test_ts_and_tb_list_exactly_the_profiled_table(self, workspace):
        # The source answers with the rows the -ts/-tb filter selects.
        spark = FakeSpark([("s", "small", "MANAGED")], {"cat.s.small": 1 * GB})
        assert _run(workspace, spark, "-ts", "s", "-tb", "small") == 0
        assert "table_name = 'small'" in spark.statements[0]
        ((name, catalog),) = _group_docs(workspace).items()
        assert catalog["target_schemas"] == [
            {"schema_name": "s", "tables": [{"table_name": "small"}]}
        ]

    def test_tfe_lists_exactly_the_profiled_tables(self, workspace):
        spark = FakeSpark([("s", "medium", "MANAGED")], {"cat.s.medium": 1 * GB})
        assert _run(workspace, spark, "-tfe", "table_name = 'medium'") == 0
        assert "table_name = 'medium'" in spark.statements[0]
        ((name, catalog),) = _group_docs(workspace).items()
        assert catalog["target_schemas"] == [
            {"schema_name": "s", "tables": [{"table_name": "medium"}]}
        ]
        assert "schema_table_filter_expression" not in catalog

    def test_ts_alone_still_writes_whole_schema(self, workspace):
        spark = FakeSpark(SCOPE, SIZES)
        assert _run(workspace, spark, "-ts", "s") == 0
        whole = [
            c["target_schemas"][0]
            for c in _group_docs(workspace).values()
            if "exclude_tables" in c["target_schemas"][0]
        ]
        assert whole, "expected a whole-schema standard group with exclusions"


class TestJobEnvironmentArgs:
    def test_environment_and_env_path_reach_every_job_task(self, workspace):
        spark = FakeSpark(SCOPE, SIZES)
        env = str(workspace / "environments.yaml")
        assert (
            _run(
                workspace,
                spark,
                "--emit-job-yaml",
                "--environment",
                "test_env",
                "--env-path",
                env,
            )
            == 0
        )
        job = yaml.safe_load((workspace / "out" / gen.JOB_FILE_NAME).read_text())
        for task in job["resources"]["jobs"]["data_replication_generated"]["tasks"]:
            params = task["spark_python_task"]["parameters"]
            assert params[1:3] == ["--environment", "test_env"]
            assert params[3] == "--env-path"
            assert params[4].endswith("environments.yaml")


class TestCleanAndAtomicWrite:
    def test_clean_removes_only_previous_generated_group_files(self, workspace):
        out = workspace / "out"
        out.mkdir()
        stale = out / "cat__group_09_standard.yaml"
        stale.write_text("old")
        (out / "keep.yaml").write_text("mine")
        (out / "notes.md").write_text("mine")
        assert _run(workspace, FakeSpark(SCOPE, SIZES), "--clean") == 0
        assert not stale.exists()
        assert (out / "keep.yaml").read_text() == "mine"
        assert (out / "notes.md").read_text() == "mine"
        assert (out / "cat__group_01_xl.yaml").exists()

    def test_without_clean_stale_files_are_kept(self, workspace, capsys):
        out = workspace / "out"
        out.mkdir()
        stale = out / "cat__group_09_standard.yaml"
        stale.write_text("old")
        assert _run(workspace, FakeSpark(SCOPE, SIZES)) == 0
        assert stale.read_text() == "old"
        assert "--clean" in capsys.readouterr().err

    def test_failure_mid_write_leaves_previous_set_intact(self, workspace, monkeypatch):
        out = workspace / "out"
        out.mkdir()
        previous = out / "cat__group_01_xl.yaml"
        previous.write_text("OLD")
        calls = {"n": 0}
        real_write = gen._write_text

        def flaky(path, text):
            calls["n"] += 1
            if calls["n"] == 2:
                raise OSError("disk full")
            real_write(path, text)

        monkeypatch.setattr(gen, "_write_text", flaky)
        with pytest.raises(OSError):
            _run(workspace, FakeSpark(SCOPE, SIZES), "--clean")
        assert previous.read_text() == "OLD"
        assert not [
            p for p in workspace.iterdir() if p.name.startswith(".generate-config-")
        ]


class TestBundleRootWarning:
    def test_paths_outside_the_bundle_root_are_warned_about(self, workspace, capsys):
        assert _run(workspace, FakeSpark(SCOPE, SIZES), "--emit-job-yaml") == 0
        assert "outside the bundle root" in capsys.readouterr().err


def _runtime_selection(catalog, rows):
    """What the replicator selects at run time from a generated catalog entry:
    listed tables, or the whole schema minus exclude_tables, then table_types."""
    (schema,) = catalog["target_schemas"]
    if "tables" in schema:
        names = {t["table_name"] for t in schema["tables"]}
    else:
        excluded = {t["table_name"] for t in schema.get("exclude_tables", [])}
        names = {
            t for s, t, _ in rows if s == schema["schema_name"] and t not in excluded
        }
    types = {x.lower() for x in schema.get("table_types") or []}
    if types:
        names = {t for s, t, ty in rows if t in names and ty.lower() in types}
    return names


class TestRunTimeSelectionMatchesProfile:
    def test_ts_alone_does_not_bring_back_template_table_types(self, workspace):
        # Template narrows the schema to managed; -ts replaces target_schemas, so
        # profiling sees both tables and the run must select both too.
        template = {
            **TEMPLATE,
            "target_catalogs": [
                {
                    "catalog_name": "cat",
                    "target_schemas": [
                        {"schema_name": "s", "table_types": ["managed"]}
                    ],
                }
            ],
        }
        (workspace / "template.yaml").write_text(
            yaml.safe_dump(template, sort_keys=False)
        )
        rows = [("s", "m", "MANAGED"), ("s", "ext", "EXTERNAL")]
        spark = FakeSpark(rows, {"cat.s.m": 1 * GB, "cat.s.ext": 1 * GB})
        assert _run(workspace, spark, "-ts", "s") == 0
        profiled = {t for _, t, _ in rows}
        for catalog in _group_docs(workspace).values():
            assert _runtime_selection(catalog, rows) <= profiled
        selected = set().union(
            *(_runtime_selection(c, rows) for c in _group_docs(workspace).values())
        )
        assert selected == profiled

    def test_ts_and_tb_with_template_table_types_selects_the_listed_table(
        self, workspace
    ):
        template = {
            **TEMPLATE,
            "target_catalogs": [
                {
                    "catalog_name": "cat",
                    "target_schemas": [
                        {"schema_name": "s", "table_types": ["managed"]}
                    ],
                }
            ],
        }
        (workspace / "template.yaml").write_text(
            yaml.safe_dump(template, sort_keys=False)
        )
        rows = [("s", "ext", "EXTERNAL")]
        spark = FakeSpark(rows, {"cat.s.ext": 1 * GB})
        assert _run(workspace, spark, "-ts", "s", "-tb", "ext") == 0
        (catalog,) = _group_docs(workspace).values()
        assert "table_types" not in catalog["target_schemas"][0]
        assert _runtime_selection(catalog, rows) == {"ext"}


class TestCleanSafety:
    def test_failed_replace_keeps_stale_files_and_leaves_no_staging(
        self, workspace, monkeypatch
    ):
        out = workspace / "out"
        out.mkdir()
        stale = out / "cat__group_09_standard.yaml"
        stale.write_text("old")
        calls = {"n": 0}
        real_replace = gen.os.replace

        def flaky(src, dst):
            calls["n"] += 1
            if calls["n"] == 2:
                raise OSError("boom")
            return real_replace(src, dst)

        monkeypatch.setattr(gen.os, "replace", flaky)
        with pytest.raises(OSError):
            _run(workspace, FakeSpark(SCOPE, SIZES), "--clean")
        assert stale.read_text() == "old"
        assert not [p for p in out.iterdir() if p.name.startswith(".generate-config-")]

    def test_clean_removes_groups_with_three_digit_index(self, workspace):
        out = workspace / "out"
        out.mkdir()
        big = out / "cat__group_100_standard.yaml"
        big.write_text("old")
        assert _run(workspace, FakeSpark(SCOPE, SIZES), "--clean") == 0
        assert not big.exists()

    def test_clean_only_touches_catalogs_in_this_plan(self, workspace):
        out = workspace / "out"
        out.mkdir()
        other = out / "other__group_01_standard.yaml"
        other.write_text("theirs")
        prefixed = out / "cat2__group_01_standard.yaml"
        prefixed.write_text("theirs")
        assert _run(workspace, FakeSpark(SCOPE, SIZES), "--clean") == 0
        assert other.read_text() == "theirs"
        assert prefixed.read_text() == "theirs"

    def test_clean_removes_old_job_file_when_not_emitting_one(self, workspace):
        out = workspace / "out"
        out.mkdir()
        job = out / gen.JOB_FILE_NAME
        job.write_text("old job")
        assert _run(workspace, FakeSpark(SCOPE, SIZES)) == 0
        assert job.read_text() == "old job"
        assert _run(workspace, FakeSpark(SCOPE, SIZES), "--clean") == 0
        assert not job.exists()

    def test_catalog_name_with_path_separator_is_rejected(self, workspace, capsys):
        template = {**TEMPLATE, "target_catalogs": [{"catalog_name": "a/b"}]}
        (workspace / "template.yaml").write_text(
            yaml.safe_dump(template, sort_keys=False)
        )
        code = _run(workspace, FakeSpark(SCOPE, SIZES))
        assert code == 1
        assert not (workspace / "out").exists()
        assert "catalog name" in capsys.readouterr().err
