"""Unit tests for generate-config planning: buckets, grouping, bin-packing and
per-group settings derivation. Pure functions, no Spark or workspace access."""

from __future__ import annotations

import math

import pytest

from data_replication.generate_config.plan import (
    GB,
    KIND_STANDARD,
    KIND_STREAMING,
    KIND_XL,
    PlanOptions,
    ProfiledTable,
    make_size_buckets,
    plan_catalog,
)

THRESHOLDS = (10, 100, 1024)


def _t(schema, table, size=None, ttype="managed", files=None):
    return ProfiledTable(
        catalog="cat",
        schema=schema,
        table=table,
        table_type=ttype,
        size_bytes=size,
        num_files=files,
    )


def _opts(max_bytes=2000 * GB, max_tables=500, skip=False, cap=32):
    return PlanOptions(
        max_group_bytes=max_bytes,
        max_group_tables=max_tables,
        buckets=tuple(make_size_buckets(THRESHOLDS)),
        max_workers_cap=cap,
        skip_size_probe=skip,
    )


def _tables_of(groups):
    return sorted((t.schema, t.table) for g in groups for t in g.tables)


class TestMakeSizeBuckets:
    def test_default_thresholds_give_s_m_l_and_xl_catch_all(self):
        buckets = make_size_buckets(THRESHOLDS)
        assert [b.name for b in buckets] == ["S", "M", "L", "XL"]
        assert buckets[0].max_bytes == 10 * GB
        assert buckets[1].max_bytes == 100 * GB
        assert buckets[2].max_bytes == 1024 * GB
        assert buckets[3].max_bytes is None
        assert buckets[3].max_concurrent == 1

    def test_buckets_pass_size_bucket_validation_with_default_workers(self):
        # The XL bucket has weight 2; generated groups keep max_workers >= 2 when
        # they use buckets, so the list must be valid as a ConcurrencyConfig value.
        from data_replication.config.models import ConcurrencyConfig

        ConcurrencyConfig(max_workers=2, size_buckets=make_size_buckets(THRESHOLDS))

    def test_non_increasing_thresholds_rejected(self):
        with pytest.raises(ValueError):
            make_size_buckets((100, 10, 1024))


class TestClassification:
    def test_tables_fall_into_expected_buckets_via_isolation(self):
        tables = [
            _t("s", "a", 5 * GB),  # S
            _t("s", "b", 50 * GB),  # M
            _t("s", "c", 500 * GB),  # L
            _t("s", "d", 2048 * GB),  # XL, own group
        ]
        groups = plan_catalog(tables, _opts())
        xl = [g for g in groups if g.kind == KIND_XL]
        assert [(g.tables[0].table) for g in xl] == ["d"]
        standard = [g for g in groups if g.kind == KIND_STANDARD]
        assert len(standard) == 1
        assert sorted(t.table for t in standard[0].tables) == ["a", "b", "c"]
        assert standard[0].bucket_histogram == {"S": 1, "M": 1, "L": 1}

    def test_each_xl_table_gets_its_own_group(self):
        tables = [_t("s", "x1", 2048 * GB), _t("s", "x2", 3000 * GB)]
        groups = plan_catalog(tables, _opts())
        assert [g.kind for g in groups] == [KIND_XL, KIND_XL]
        assert all(len(g.tables) == 1 for g in groups)


class TestStreamingIsolation:
    def test_streaming_tables_and_mvs_go_to_their_own_groups(self):
        tables = [
            _t("s", "plain", 1 * GB),
            _t("s", "st", 1 * GB, ttype="streaming_table"),
            _t("s", "mv", 1 * GB, ttype="materialized_view"),
        ]
        groups = plan_catalog(tables, _opts())
        by_kind = {}
        for g in groups:
            by_kind.setdefault(g.kind, []).append(g)
        assert [t.table for t in by_kind[KIND_STANDARD][0].tables] == ["plain"]
        streaming = by_kind[KIND_STREAMING]
        assert sorted(t.table for g in streaming for t in g.tables) == ["mv", "st"]
        for g in streaming:
            assert all(
                t.table_type in ("streaming_table", "materialized_view")
                for t in g.tables
            )

    def test_streaming_table_over_xl_threshold_is_xl(self):
        tables = [_t("s", "big_st", 2048 * GB, ttype="streaming_table")]
        groups = plan_catalog(tables, _opts())
        assert [g.kind for g in groups] == [KIND_XL]


class TestBinPacking:
    def test_size_cap_is_honoured_and_every_table_placed_once(self):
        tables = [_t(f"s{i}", "t", 100) for i in range(6)]
        groups = plan_catalog(tables, _opts(max_bytes=250, max_tables=500))
        assert all(g.total_bytes <= 250 for g in groups)
        assert _tables_of(groups) == sorted((f"s{i}", "t") for i in range(6))
        assert len(groups) == 3

    def test_table_count_cap_is_honoured(self):
        tables = [_t("s", f"t{i}", 1) for i in range(10)]
        groups = plan_catalog(tables, _opts(max_tables=3))
        assert all(len(g.tables) <= 3 for g in groups)
        assert len(groups) == 4
        assert _tables_of(groups) == sorted(("s", f"t{i}") for i in range(10))

    def test_schema_that_fits_stays_together(self):
        tables = [_t("a", "t1", 10), _t("a", "t2", 10), _t("b", "t1", 10)]
        groups = plan_catalog(tables, _opts(max_bytes=1000))
        assert len(groups) == 1
        assert sorted(s.schema for s in groups[0].schema_scopes) == ["a", "b"]

    def test_oversized_schema_is_split_into_table_items(self):
        tables = [_t("big", f"t{i}", 100) for i in range(5)]
        groups = plan_catalog(tables, _opts(max_bytes=250))
        assert len(groups) >= 2
        assert all(g.total_bytes <= 250 for g in groups)
        # split schema is listed by explicit tables in every group it lands in
        for g in groups:
            assert all(not s.whole for s in g.schema_scopes)
        assert _tables_of(groups) == sorted(("big", f"t{i}") for i in range(5))

    def test_single_table_over_cap_is_alone_and_flagged(self):
        tables = [_t("s", "huge", 500), _t("s", "small", 10)]
        groups = plan_catalog(tables, _opts(max_bytes=250))
        over = [g for g in groups if g.over_cap]
        assert len(over) == 1
        assert [t.table for t in over[0].tables] == ["huge"]
        assert len(groups) == 2

    def test_views_count_as_zero_bytes_and_are_not_unsized(self):
        tables = [_t("s", "v", None, ttype="view"), _t("s", "t", 10)]
        (group,) = plan_catalog(tables, _opts())
        assert group.unsized_count == 0
        assert group.total_bytes == 10
        assert group.bucket_histogram == {"view": 1, "S": 1}


class TestSchemaScopes:
    def test_whole_schema_excludes_xl_and_streaming_tables_of_that_schema(self):
        tables = [
            _t("s", "a", 1),
            _t("s", "xl", 2048 * GB),
            _t("s", "st", 1, ttype="streaming_table"),
        ]
        groups = plan_catalog(tables, _opts())
        standard = next(g for g in groups if g.kind == KIND_STANDARD)
        (scope,) = standard.schema_scopes
        assert scope.schema == "s"
        assert scope.whole is True
        assert scope.exclude == ("st", "xl")
        assert scope.table_names == ("a",)

    def test_streaming_group_uses_explicit_table_names(self):
        tables = [_t("s", "st", 1, ttype="streaming_table")]
        (group,) = plan_catalog(tables, _opts())
        (scope,) = group.schema_scopes
        assert scope.whole is False
        assert scope.table_names == ("st",)


class TestSkipSizeProbe:
    def test_skip_mode_packs_by_count_only_and_no_xl_isolation(self):
        tables = [_t("s", f"t{i}", None) for i in range(7)] + [
            _t("s", "st", None, ttype="streaming_table")
        ]
        groups = plan_catalog(tables, _opts(max_tables=3, skip=True))
        kinds = [g.kind for g in groups]
        assert KIND_XL not in kinds
        standard = [g for g in groups if g.kind == KIND_STANDARD]
        assert sum(len(g.tables) for g in standard) == 7
        assert all(len(g.tables) <= 3 for g in groups)
        assert all(g.settings.skip_size_probe for g in groups)
        assert all(not g.settings.largest_first for g in groups)
        assert all(g.settings.size_buckets is None for g in groups)


class TestSettings:
    def test_workers_scale_with_table_count_up_to_cap(self):
        small = plan_catalog([_t("s", f"t{i}", 1) for i in range(8)], _opts())
        assert small[0].settings.max_workers == math.ceil(8 / 4)
        capped = plan_catalog([_t("s", f"t{i}", 1) for i in range(400)], _opts(cap=5))
        assert max(g.settings.max_workers for g in capped) == 5

    def test_xl_group_runs_with_one_worker_and_long_timeout(self):
        (group,) = plan_catalog([_t("s", "big", 2048 * GB)], _opts())
        s = group.settings
        assert s.max_workers == 1
        # 2 TiB at the assumed 100 MiB/s, times a 2x margin
        assert s.timeout_seconds == math.ceil(2048 * GB / (100 * 1024 * 1024) * 2)
        assert (s.retry_max_attempts, s.retry_delay_seconds) == (5, 30)

    def test_small_group_keeps_thirty_minute_floor(self):
        (group,) = plan_catalog([_t("s", "t", 1024)], _opts())
        assert group.settings.timeout_seconds == 1800

    def test_retry_by_kind(self):
        std = plan_catalog([_t("s", "t", 1)], _opts())[0].settings
        st = plan_catalog([_t("s", "t", 1, ttype="streaming_table")], _opts())[
            0
        ].settings
        assert (std.retry_max_attempts, std.retry_delay_seconds) == (3, 5)
        assert (st.retry_max_attempts, st.retry_delay_seconds) == (3, 30)

    def test_size_aware_options_only_when_sized_and_multi_table(self):
        tables = [_t("s", "a", 10), _t("s", "b", 500 * GB)]
        (group,) = plan_catalog(tables, _opts())
        assert group.settings.largest_first is True
        assert group.settings.size_buckets is not None
        assert group.settings.max_workers >= 2
        assert (
            max(b.weight for b in group.settings.size_buckets)
            <= group.settings.max_workers
        )

        (single,) = plan_catalog([_t("s", "a", 10)], _opts())
        assert single.settings.largest_first is False
        assert single.settings.size_buckets is None

    def test_no_buckets_when_group_has_only_small_tables(self):
        tables = [_t("s", f"t{i}", 1 * GB) for i in range(4)]
        (group,) = plan_catalog(tables, _opts())
        assert group.settings.largest_first is True
        assert group.settings.size_buckets is None

    def test_large_standard_group_is_clamped_to_four_workers(self):
        tables = [_t("s", f"t{i}", 500 * GB) for i in range(40)]
        groups = plan_catalog(tables, _opts(max_tables=500, max_bytes=10**14))
        assert groups[0].settings.max_workers == 4


class TestRunOrderAndNames:
    def test_run_order_puts_streaming_last_and_largest_first(self):
        tables = [
            _t("a", "small", 1 * GB),
            _t("b", "medium", 50 * GB),
            _t("c", "st", 1, ttype="streaming_table"),
            _t("d", "xl", 2048 * GB),
        ]
        groups = plan_catalog(tables, _opts(max_bytes=10**13))
        kinds = [g.kind for g in groups]
        assert kinds[-1] == KIND_STREAMING
        assert kinds[0] == KIND_XL

    def test_file_names_are_numbered_in_run_order(self):
        tables = [_t("s", "x", 2048 * GB), _t("s", "y", 1 * GB)]
        groups = plan_catalog(tables, _opts())
        assert [g.file_name for g in groups] == [
            "cat__group_01_xl.yaml",
            "cat__group_02_standard.yaml",
        ]
        assert [g.index for g in groups] == [1, 2]

    def test_empty_input_gives_no_groups(self):
        assert plan_catalog([], _opts()) == []

    def test_unsized_tables_are_counted_and_kept_in_standard_group(self):
        tables = [_t("s", "a", None), _t("s", "b", 10)]
        (group,) = plan_catalog(tables, _opts())
        assert group.kind == KIND_STANDARD
        assert group.unsized_count == 1
