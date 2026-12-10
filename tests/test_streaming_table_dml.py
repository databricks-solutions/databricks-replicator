"""Tests for the streaming table DML SQL builders (streaming_table_dml.py)."""

from __future__ import annotations

import pytest

from data_replication.streaming_table_dml import (
    build_delete_sql,
    build_insert_sql,
    build_probe_sql,
    build_stage_sql,
    column_list,
    columns_match,
)

TGT = "`tgt`.`s`.`t`"
SRC = "`src`.`s`.`t`"
INTER = "`inter`.`s`.`t`"


class TestColumnList:
    def test_quotes_each_column(self):
        assert column_list(["a", "order"]) == "`a`, `order`"

    def test_escapes_embedded_backticks(self):
        assert column_list(["we`ird"]) == "`we``ird`"


class TestProbe:
    def test_without_filter(self):
        assert build_probe_sql(SRC, None) == f"SELECT * FROM {SRC} LIMIT 0"

    def test_filter_is_parenthesised_on_its_own_line(self):
        sql = build_probe_sql(TGT, "amount > 10 -- keep trailing comment")
        assert sql == (
            f"SELECT * FROM {TGT} WHERE (amount > 10 -- keep trailing comment\n) "
            "LIMIT 0"
        )


class TestDelete:
    def test_full_replace_deletes_everything(self):
        assert build_delete_sql(TGT, None) == f"DELETE FROM {TGT}"

    def test_filtered_delete(self):
        assert build_delete_sql(TGT, "region = 'eu'") == (
            f"DELETE FROM {TGT} WHERE (region = 'eu'\n)"
        )


class TestInsert:
    def test_explicit_column_list_for_both_sides(self):
        assert build_insert_sql(TGT, SRC, ["a", "b"], None) == (
            f"INSERT INTO {TGT} (`a`, `b`) SELECT `a`, `b` FROM {SRC}"
        )

    def test_filter_applies_to_insert(self):
        assert build_insert_sql(TGT, INTER, ["a"], "a > 1") == (
            f"INSERT INTO {TGT} (`a`) SELECT `a` FROM {INTER} WHERE (a > 1\n)"
        )


class TestStage:
    def test_create_or_replace_from_shared_with_filter(self):
        assert build_stage_sql(INTER, SRC, ["a", "b"], "b = 2") == (
            f"CREATE OR REPLACE TABLE {INTER} AS SELECT `a`, `b` FROM {SRC} "
            "WHERE (b = 2\n)"
        )

    def test_full_stage_has_no_where(self):
        sql = build_stage_sql(INTER, SRC, ["a"], None)
        assert sql == (f"CREATE OR REPLACE TABLE {INTER} AS SELECT `a` FROM {SRC}")


class TestColumnsMatch:
    def test_same_names_match(self):
        assert columns_match(["a", "b"], ["a", "b"])

    def test_order_and_case_do_not_matter(self):
        assert columns_match(["A", "b"], ["b", "a"])

    def test_extra_or_missing_column_mismatches(self):
        assert not columns_match(["a", "b"], ["a"])
        assert not columns_match(["a"], ["a", "b"])

    def test_renamed_column_mismatches(self):
        assert not columns_match(["a", "c"], ["a", "b"])

    def test_empty_lists_never_match(self):
        # An unreadable table reports no columns; that must not count as a match.
        assert not columns_match([], [])
        assert not columns_match([], ["a"])


# ---------- review hardening: probes, column types, filter guard ----------

from data_replication.streaming_table_dml import (  # noqa: E402
    build_nonempty_probe_sql,
    column_type_problems,
    validate_filter_expression,
)


class TestNonEmptyProbe:
    def test_one_row_probe(self):
        assert build_nonempty_probe_sql(SRC) == f"SELECT 1 FROM {SRC} LIMIT 1"


class TestColumnTypeProblems:
    def _c(self, name, type_="bigint", nullable=True):
        return {"name": name, "type": type_, "nullable": nullable}

    def test_identical_types_and_nullability_pass(self):
        assert column_type_problems([self._c("a")], [self._c("a")]) == []

    def test_names_compared_case_insensitively(self):
        assert column_type_problems([self._c("A")], [self._c("a")]) == []

    def test_type_mismatch_reported(self):
        problems = column_type_problems(
            [self._c("amount", "decimal(10,2)")], [self._c("amount", "string")]
        )
        assert len(problems) == 1
        assert "amount" in problems[0] and "decimal(10,2)" in problems[0]

    def test_nullable_source_into_not_null_target_rejected(self):
        problems = column_type_problems(
            [self._c("a", nullable=True)], [self._c("a", nullable=False)]
        )
        assert problems and "NOT NULL" in problems[0]

    def test_not_null_source_into_nullable_target_allowed(self):
        assert (
            column_type_problems(
                [self._c("a", nullable=False)], [self._c("a", nullable=True)]
            )
            == []
        )


class TestFilterGuard:
    @pytest.mark.parametrize(
        "expr",
        [
            "a > 1",
            "region = 'a;b'",
            "x IN (1, 2) AND y IS NOT NULL",
            "a IN (SELECT id FROM t WHERE id > 0 ORDER BY id LIMIT 1)",
            "-- trailing comment only",
        ],
    )
    def test_accepts_plain_predicates(self, expr):
        validate_filter_expression(expr)

    @pytest.mark.parametrize(
        "expr",
        [
            "a = 1; DROP TABLE x",
            "a = 1)",
            "a = 1 UNION SELECT 2",
            "a = 1 intersect select 2",
            "a = 1 EXCEPT SELECT 2",
            "a = 1 LIMIT 5",
            "a = 1 order by a",
        ],
    )
    def test_rejects_statement_level_constructs(self, expr):
        with pytest.raises(ValueError):
            validate_filter_expression(expr)


class TestNullabilityCheckSwitch:
    def test_nullable_into_not_null_reported_by_default(self):
        from data_replication.streaming_table_dml import column_type_problems

        src = [{"name": "a", "type": "int", "nullable": True}]
        tgt = [{"name": "a", "type": "int", "nullable": False}]
        assert column_type_problems(src, tgt)

    def test_nullability_can_be_skipped_for_replays(self):
        from data_replication.streaming_table_dml import column_type_problems

        src = [{"name": "a", "type": "int", "nullable": True}]
        tgt = [{"name": "a", "type": "int", "nullable": False}]
        assert column_type_problems(src, tgt, check_nullability=False) == []

    def test_type_mismatch_still_reported_without_nullability(self):
        from data_replication.streaming_table_dml import column_type_problems

        src = [{"name": "a", "type": "int", "nullable": True}]
        tgt = [{"name": "a", "type": "string", "nullable": False}]
        problems = column_type_problems(src, tgt, check_nullability=False)
        assert problems and "source type int" in problems[0]
