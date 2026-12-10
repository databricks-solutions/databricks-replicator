"""Unit tests for the reusable table size probe (DESCRIBE DETAIL) and bucket
classification. Offline: Spark is a MagicMock whose sql() returns DESCRIBE
DETAIL-shaped rows."""

from __future__ import annotations

import logging
import threading
import time
from unittest.mock import MagicMock

from data_replication.config.models import SizeBucketConfig
from data_replication.size_probe import (
    TableSizeInfo,
    classify_size,
    probe_table_sizes,
)


def _row(**fields):
    row = MagicMock()
    row.asDict.return_value = fields
    return row


def _spark(detail_by_table: dict, fail: set | None = None):
    """Spark stub: DESCRIBE DETAIL on a backticked name returns the detail dict."""
    fail = fail or set()
    spark = MagicMock()

    def sql(statement):
        assert statement.startswith("DESCRIBE DETAIL ")
        name = statement[len("DESCRIBE DETAIL ") :]
        df = MagicMock()
        if name in fail:
            df.collect.side_effect = RuntimeError(f"no access to {name}")
        else:
            df.collect.return_value = [_row(**detail_by_table[name])]
        return df

    spark.sql.side_effect = sql
    return spark


BUCKETS = [
    SizeBucketConfig(name="S", max_bytes=100, weight=1),
    SizeBucketConfig(name="M", max_bytes=1000, weight=2),
    SizeBucketConfig(name="XL", weight=4, max_concurrent=1),
]


class TestProbeTableSizes:
    def test_returns_size_files_and_format_per_table(self):
        spark = _spark(
            {
                "`c`.`s`.`a`": {"sizeInBytes": 10, "numFiles": 2, "format": "delta"},
                "`c`.`s`.`b`": {"sizeInBytes": 999, "numFiles": 7, "format": "delta"},
            }
        )

        infos = probe_table_sizes(spark, ["c.s.a", "c.s.b"], max_workers=2)

        assert list(infos) == ["c.s.a", "c.s.b"]
        assert infos["c.s.a"] == TableSizeInfo(
            table_name="c.s.a", size_bytes=10, num_files=2, table_format="delta"
        )
        assert infos["c.s.b"].size_bytes == 999
        assert infos["c.s.b"].ok is True

    def test_per_table_failure_is_recorded_not_raised(self):
        spark = _spark(
            {"`c`.`s`.`good`": {"sizeInBytes": 5, "numFiles": 1, "format": "delta"}},
            fail={"`c`.`s`.`bad`"},
        )

        infos = probe_table_sizes(spark, ["c.s.good", "c.s.bad"], max_workers=4)

        assert infos["c.s.good"].ok is True
        bad = infos["c.s.bad"]
        assert bad.ok is False
        assert bad.size_bytes is None and bad.num_files is None
        assert "no access to `c`.`s`.`bad`" in bad.error

    def test_empty_describe_result_is_a_failed_probe(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = []

        infos = probe_table_sizes(spark, ["c.s.t"])

        assert infos["c.s.t"].ok is False
        assert infos["c.s.t"].error

    def test_missing_size_field_is_unknown_not_zero(self):
        spark = _spark({"`c`.`s`.`t`": {"format": "delta"}})

        info = probe_table_sizes(spark, ["c.s.t"])["c.s.t"]

        assert info.size_bytes is None
        assert info.ok is False

    def test_probes_run_in_parallel(self):
        active = {"now": 0, "peak": 0}
        lock = threading.Lock()
        spark = MagicMock()

        def sql(statement):
            with lock:
                active["now"] += 1
                active["peak"] = max(active["peak"], active["now"])
            time.sleep(0.05)
            with lock:
                active["now"] -= 1
            df = MagicMock()
            df.collect.return_value = [_row(sizeInBytes=1, numFiles=1, format="delta")]
            return df

        spark.sql.side_effect = sql

        infos = probe_table_sizes(spark, [f"c.s.t{i}" for i in range(6)], max_workers=3)

        assert len(infos) == 6 and all(i.ok for i in infos.values())
        assert 1 < active["peak"] <= 3

    def test_no_tables_makes_no_queries(self):
        spark = MagicMock()

        assert probe_table_sizes(spark, []) == {}
        spark.sql.assert_not_called()

    def test_logs_summary_and_failures_at_debug(self, caplog):
        spark = _spark({}, fail={"`c`.`s`.`v`"})
        logger = logging.getLogger("tests.size_probe")

        with caplog.at_level(logging.DEBUG, logger="tests.size_probe"):
            probe_table_sizes(spark, ["c.s.v"], logger=logger)

        assert any("c.s.v" in m and "no access" in m for m in caplog.messages)


class TestClassifySize:
    def test_upper_bounds_are_inclusive_and_last_bucket_catches_rest(self):
        assert classify_size(0, BUCKETS).name == "S"
        assert classify_size(100, BUCKETS).name == "S"
        assert classify_size(101, BUCKETS).name == "M"
        assert classify_size(1000, BUCKETS).name == "M"
        assert classify_size(1001, BUCKETS).name == "XL"

    def test_unknown_size_has_no_bucket(self):
        assert classify_size(None, BUCKETS) is None

    def test_catch_all_missing_means_oversize_is_unclassified(self):
        bounded = BUCKETS[:2]
        assert classify_size(5000, bounded) is None


class TestTableSizeInfo:
    def test_ok_requires_size_and_no_error(self):
        assert TableSizeInfo("t", size_bytes=0).ok is True
        assert TableSizeInfo("t", size_bytes=None, error="boom").ok is False
        assert TableSizeInfo("t", size_bytes=3, error="partial").ok is False


class TestNamesWithDotsAndTuples:
    def test_tuple_refs_quote_each_part_separately(self):
        spark = MagicMock()
        seen = []

        def sql(statement):
            seen.append(statement)
            df = MagicMock()
            df.collect.return_value = [_row(sizeInBytes=1, numFiles=1, format="delta")]
            return df

        spark.sql.side_effect = sql

        infos = probe_table_sizes(
            spark, [("c", "s", "a.b"), ("c", "s.x", "b")], max_workers=2
        )

        assert sorted(seen) == sorted(
            ["DESCRIBE DETAIL `c`.`s`.`a.b`", "DESCRIBE DETAIL `c`.`s.x`.`b`"]
        )
        assert set(infos) == {("c", "s", "a.b"), ("c", "s.x", "b")}
        assert infos[("c", "s", "a.b")].table_name == "c.s.a.b"

    def test_tuple_with_embedded_backtick_is_escaped(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = []

        probe_table_sizes(spark, [("c", "s", "we`ird")])

        spark.sql.assert_called_once_with("DESCRIBE DETAIL `c`.`s`.`we``ird`")


class TestProbeDeadline:
    def test_hung_probe_is_unknown_after_deadline_and_others_complete(self):
        release = threading.Event()
        spark = MagicMock()

        def sql(statement):
            df = MagicMock()
            if "`slow`" in statement:

                def hang():
                    release.wait(timeout=10)
                    return [_row(sizeInBytes=1, numFiles=1, format="delta")]

                df.collect.side_effect = hang
            else:
                df.collect.return_value = [
                    _row(sizeInBytes=7, numFiles=1, format="delta")
                ]
            return df

        spark.sql.side_effect = sql

        start = time.monotonic()
        try:
            infos = probe_table_sizes(
                spark, ["c.s.fast", "c.s.slow"], max_workers=4, timeout_seconds=0.3
            )
            elapsed = time.monotonic() - start
        finally:
            release.set()

        assert elapsed < 5
        assert infos["c.s.fast"].size_bytes == 7
        slow = infos["c.s.slow"]
        assert slow.ok is False and slow.size_bytes is None
        assert "deadline" in slow.error

    def test_deadline_with_queued_probes_does_not_raise(self):
        release = threading.Event()
        spark = MagicMock()

        def sql(statement):
            df = MagicMock()

            def slow():
                release.wait(timeout=10)
                return [_row(sizeInBytes=1, numFiles=1, format="delta")]

            df.collect.side_effect = slow
            return df

        spark.sql.side_effect = sql
        logger = MagicMock()
        refs = [f"c.s.t{i}" for i in range(6)]
        try:
            infos = probe_table_sizes(
                spark, refs, max_workers=2, timeout_seconds=0.2, logger=logger
            )
        finally:
            release.set()

        assert list(infos) == refs
        assert all(not i.ok and "deadline" in i.error for i in infos.values())
        logger.warning.assert_called_once()
        assert "6/6" in logger.warning.call_args[0][0]

    def test_probe_threads_are_daemon(self):
        seen = []
        spark = MagicMock()

        def sql(statement):
            seen.append(threading.current_thread().daemon)
            df = MagicMock()
            df.collect.return_value = [_row(sizeInBytes=1, numFiles=1, format="delta")]
            return df

        spark.sql.side_effect = sql
        probe_table_sizes(spark, ["c.s.a", "c.s.b"], max_workers=2)
        assert seen and all(seen)

    def test_no_timeout_waits_for_every_probe(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = [
            _row(sizeInBytes=3, numFiles=1, format="delta")
        ]
        infos = probe_table_sizes(spark, ["c.s.a", "c.s.b"], timeout_seconds=None)
        assert all(i.ok for i in infos.values())
