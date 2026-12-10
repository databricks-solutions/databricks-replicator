"""Offline tests for source profiling: scope SQL reuse, table listing and size
probing. Spark is a MagicMock whose sql() answers information_schema and
DESCRIBE DETAIL queries."""

from __future__ import annotations

from unittest.mock import MagicMock

from data_replication.config.models import TargetCatalogConfig
from data_replication.generate_config.profile import (
    list_catalog_tables,
    profile_catalog,
)


def _df(rows=None):
    df = MagicMock()
    df.collect.return_value = rows or []
    return df


def _spark(scope_rows, detail_by_table=None, fail=()):
    """scope_rows: (schema, table, type) tuples returned for information_schema.
    detail_by_table: {"cat.schema.table": {sizeInBytes, numFiles, format}}."""
    detail_by_table = detail_by_table or {}
    spark = MagicMock()
    statements = []

    def sql(statement):
        statements.append(statement)
        if "information_schema.tables" in statement:
            return _df(scope_rows)
        assert statement.startswith("DESCRIBE DETAIL ")
        name = statement[len("DESCRIBE DETAIL ") :].replace("`", "")
        if name in fail:
            df = MagicMock()
            df.collect.side_effect = RuntimeError("no access")
            return df
        row = MagicMock()
        row.asDict.return_value = detail_by_table[name]
        return _df([row])

    spark.sql.side_effect = sql
    spark.statements = statements
    return spark


def _catalog(**kwargs):
    return TargetCatalogConfig(catalog_name="cat", **kwargs)


class TestListCatalogTables:
    def test_no_filter_lists_all_tables_but_information_schema(self):
        spark = _spark([("s", "t", "MANAGED")])
        rows = list_catalog_tables(spark, "cat", _catalog())
        assert rows == [("s", "t", "managed")]
        (stmt,) = spark.statements
        assert "FROM `cat`.information_schema.tables" in stmt
        assert "table_schema <> 'information_schema'" in stmt
        assert "table_type =" not in stmt

    def test_target_schemas_and_tables_use_the_shared_scope_expression(self):
        spark = _spark([])
        catalog = _catalog(
            target_schemas=[
                {"schema_name": "s1", "tables": [{"table_name": "a"}]},
                {"schema_name": "s2", "exclude_tables": [{"table_name": "x"}]},
            ]
        )
        list_catalog_tables(spark, "cat", catalog)
        stmt = spark.statements[0]
        assert "(table_schema = 's1' and (table_name = 'a'))" in stmt
        assert "(table_schema = 's2' and (table_name != 'x'))" in stmt

    def test_catalog_table_types_apply_when_no_expression_is_built(self):
        spark = _spark([])
        list_catalog_tables(spark, "cat", _catalog(table_types=["managed"]))
        stmt = spark.statements[0]
        assert "table_type = 'MANAGED'" in stmt

    def test_catalog_level_schema_table_filter_expression_is_applied(self):
        spark = _spark([])
        list_catalog_tables(
            spark,
            "cat",
            _catalog(schema_table_filter_expression="table_name like 'fact_%'"),
        )
        assert "table_name like 'fact_%'" in spark.statements[0]

    def test_exclude_schemas_is_applied(self):
        spark = _spark([])
        list_catalog_tables(
            spark, "cat", _catalog(exclude_schemas=[{"schema_name": "bad"}])
        )
        assert "table_schema != 'bad'" in spark.statements[0]


class TestProfileCatalog:
    def test_probes_non_views_and_marks_views_unsized(self):
        spark = _spark(
            [("s", "t", "MANAGED"), ("s", "v", "VIEW")],
            detail_by_table={
                "cat.s.t": {"sizeInBytes": 123, "numFiles": 4, "format": "delta"}
            },
        )
        tables = profile_catalog(spark, "cat", _catalog(), probe=True)
        by_name = {t.table: t for t in tables}
        assert by_name["t"].size_bytes == 123
        assert by_name["t"].num_files == 4
        assert by_name["v"].size_bytes is None
        assert by_name["v"].is_view
        probed = [s for s in spark.statements if s.startswith("DESCRIBE DETAIL")]
        assert probed == ["DESCRIBE DETAIL `cat`.`s`.`t`"]

    def test_probe_failure_leaves_size_unknown_and_does_not_raise(self):
        spark = _spark(
            [("s", "t", "MANAGED")],
            fail={"cat.s.t"},
        )
        (table,) = profile_catalog(spark, "cat", _catalog(), probe=True)
        assert table.size_bytes is None
        assert not table.is_view

    def test_skip_probe_issues_no_describe_detail(self):
        spark = _spark([("s", "t", "MANAGED"), ("s", "st", "STREAMING_TABLE")])
        tables = profile_catalog(spark, "cat", _catalog(), probe=False)
        assert all(t.size_bytes is None for t in tables)
        assert [t.table_type for t in tables] == ["managed", "streaming_table"]
        assert not [s for s in spark.statements if s.startswith("DESCRIBE")]


class TestSourceCatalogName:
    def test_defaults_to_catalog_name_not_the_derived_shared_catalog(self):
        from data_replication.generate_config.profile import source_catalog_name

        assert source_catalog_name("cat") == "cat"

    def test_explicit_template_source_catalog_wins(self):
        from data_replication.generate_config.profile import source_catalog_name

        assert source_catalog_name("cat", "src_cat") == "src_cat"


class TestUcObjectTypeScope:
    def test_table_and_view_types_select_their_kinds(self):
        from data_replication.generate_config.profile import uc_table_types

        assert uc_table_types(["table", "view"]) == {"managed", "external", "view"}

    def test_grant_or_tag_type_widens_to_every_kind(self):
        from data_replication.generate_config.profile import uc_table_types

        assert uc_table_types(["table", "table_grant"]) == {
            "managed",
            "external",
            "view",
            "materialized_view",
            "streaming_table",
        }

    def test_no_uc_types_means_no_narrowing(self):
        from data_replication.generate_config.profile import uc_table_types

        assert uc_table_types(None) is None
        assert uc_table_types(["catalog"]) is None

    def test_uc_types_add_table_type_filter_to_the_query(self):
        spark = _spark([])
        list_catalog_tables(spark, "cat", _catalog(uc_object_types=["view"]))
        assert "table_type IN ('VIEW')" in spark.statements[0]


class TestUcObjectTypePrecedence:
    """BaseProvider._get_tables: a non-empty uc_object_types replaces table_types."""

    def test_uc_types_replace_table_types_without_expression(self):
        spark = _spark([])
        list_catalog_tables(
            spark, "cat", _catalog(table_types=["managed"], uc_object_types=["view"])
        )
        stmt = spark.statements[0]
        assert "table_type IN ('VIEW')" in stmt
        assert "MANAGED" not in stmt

    def test_uc_types_replace_schema_table_types_in_target_schemas(self):
        spark = _spark([])
        catalog = _catalog(
            uc_object_types=["view"],
            target_schemas=[{"schema_name": "s", "table_types": ["managed"]}],
        )
        list_catalog_tables(spark, "cat", catalog)
        stmt = spark.statements[0]
        assert "table_type IN ('VIEW')" in stmt
        assert "MANAGED" not in stmt

    def test_catalog_expression_route_keeps_table_types_and_intersects(self):
        # The replicator's schema_table_filter_expression route builds the table
        # list with table_types and then applies uc_object_types on top.
        spark = _spark([])
        catalog = _catalog(
            schema_table_filter_expression="table_name like 'a%'",
            table_types=["managed"],
            uc_object_types=["view"],
        )
        list_catalog_tables(spark, "cat", catalog)
        stmt = spark.statements[0]
        assert "table_type = 'MANAGED'" in stmt
        assert "table_type IN ('VIEW')" in stmt
