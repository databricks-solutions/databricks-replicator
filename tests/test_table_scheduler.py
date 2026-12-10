"""Unit tests for dispatch ordering and weighted admission (pure, no Spark)."""

from __future__ import annotations

import threading
import time

import pytest

from data_replication.table_scheduler import (
    Task,
    iter_completed,
    order_largest_first,
)


class TestOrderLargestFirst:
    def test_sorts_by_size_descending_with_unknown_last_in_original_order(self):
        sizes = {"a": 10, "b": None, "c": 500, "d": None, "e": 500, "f": 1}

        ordered = order_largest_first(list(sizes), lambda k: sizes[k])

        # ties (c, e) keep their input order; unknown sizes (b, d) go last, in input order
        assert ordered == ["c", "e", "a", "f", "b", "d"]

    def test_all_unknown_keeps_input_order(self):
        assert order_largest_first(["x", "y", "z"], lambda _: None) == ["x", "y", "z"]

    def test_empty(self):
        assert order_largest_first([], lambda _: 1) == []

    def test_zero_size_is_known_and_sorts_after_positive(self):
        sizes = {"zero": 0, "one": 1, "unknown": None}
        assert order_largest_first(list(sizes), lambda k: sizes[k]) == [
            "one",
            "zero",
            "unknown",
        ]


class TestIterCompletedPlainPool:
    def test_yields_every_task_once_with_its_result(self):
        tasks = [Task(key=i, fn=lambda x: x * 2, args=(i,)) for i in range(5)]

        done = {
            task.key: fut.result() for task, fut in iter_completed(tasks, max_workers=3)
        }

        assert done == {0: 0, 1: 2, 2: 4, 3: 6, 4: 8}

    def test_single_worker_runs_in_list_order(self):
        started = []
        tasks = [Task(key=k, fn=lambda k=k: started.append(k)) for k in ["a", "b", "c"]]

        list(iter_completed(tasks, max_workers=1))

        assert started == ["a", "b", "c"]

    def test_task_exception_surfaces_on_future(self):
        def boom():
            raise RuntimeError("kaput")

        [(task, fut)] = list(iter_completed([Task(key="t", fn=boom)], max_workers=2))

        assert task.key == "t"
        with pytest.raises(RuntimeError, match="kaput"):
            fut.result()

    def test_empty_task_list_yields_nothing(self):
        assert list(iter_completed([], max_workers=4)) == []


class TestIterCompletedWeightedAdmission:
    def _tracker(self):
        lock = threading.Lock()
        state = {"running": {}, "peak_weight": 0, "peak_bucket": {}}

        def work(name, weight, bucket, hold=0.02):
            def fn():
                with lock:
                    state["running"][name] = (weight, bucket)
                    total = sum(w for w, _ in state["running"].values())
                    state["peak_weight"] = max(state["peak_weight"], total)
                    if bucket:
                        n = sum(1 for _, b in state["running"].values() if b == bucket)
                        state["peak_bucket"][bucket] = max(
                            state["peak_bucket"].get(bucket, 0), n
                        )
                time.sleep(hold)
                with lock:
                    del state["running"][name]

            return fn

        return state, work

    def test_bucket_cap_limits_concurrency_of_that_bucket(self):
        state, work = self._tracker()
        tasks = [
            Task(key=f"xl{i}", fn=work(f"xl{i}", 1, "XL"), weight=1, bucket="XL")
            for i in range(4)
        ]

        list(iter_completed(tasks, max_workers=4, bucket_caps={"XL": 1}))

        assert state["peak_bucket"]["XL"] == 1

    def test_weight_budget_is_respected(self):
        state, work = self._tracker()
        tasks = [
            Task(key=f"big{i}", fn=work(f"big{i}", 3, "L"), weight=3, bucket="L")
            for i in range(4)
        ] + [Task(key=f"s{i}", fn=work(f"s{i}", 1, None), weight=1) for i in range(4)]

        list(iter_completed(tasks, max_workers=4))

        assert state["peak_weight"] <= 4

    def test_small_tasks_fill_slots_left_by_capped_bucket(self):
        """A capped XL task at the head of the list must not block small tasks."""
        gate = threading.Event()
        order = []

        def xl(name):
            def fn():
                order.append(name)
                gate.wait(timeout=5)

            return fn

        def small(name):
            def fn():
                order.append(name)

            return fn

        tasks = [
            Task(key="xl1", fn=xl("xl1"), weight=1, bucket="XL"),
            Task(key="xl2", fn=xl("xl2"), weight=1, bucket="XL"),
            Task(key="s1", fn=small("s1")),
            Task(key="s2", fn=small("s2")),
        ]

        results = []
        for task, fut in iter_completed(tasks, max_workers=4, bucket_caps={"XL": 1}):
            if task.key == "s1" or task.key == "s2":
                results.append(task.key)
            if len(results) == 2:
                gate.set()
            fut.result()

        # both small tasks ran while the first XL was still holding its slot
        assert set(results) == {"s1", "s2"}
        assert order.index("s1") < order.index("xl2")

    def test_oversize_task_runs_alone_instead_of_deadlocking(self):
        ran = []
        tasks = [
            Task(key="huge", fn=lambda: ran.append("huge"), weight=10, bucket="XL"),
            Task(key="small", fn=lambda: ran.append("small")),
        ]

        results = [
            t.key for t, f in iter_completed(tasks, max_workers=2) for _ in [f.result()]
        ]

        assert sorted(results) == ["huge", "small"]
        assert sorted(ran) == ["huge", "small"]

    def test_on_admit_reports_order_and_running_state(self):
        admitted = []

        def on_admit(task, used, bucket_running):
            admitted.append((task.key, used, dict(bucket_running)))

        tasks = [
            Task(key="xl1", fn=lambda: None, weight=2, bucket="XL"),
            Task(key="xl2", fn=lambda: None, weight=2, bucket="XL"),
            Task(key="s1", fn=lambda: None, weight=1),
        ]

        list(
            iter_completed(
                tasks, max_workers=3, bucket_caps={"XL": 1}, on_admit=on_admit
            )
        )

        keys = [a[0] for a in admitted]
        assert keys.index("xl1") < keys.index("s1")
        # first admission: XL slot taken, weight 2 of 3 used
        assert admitted[0] == ("xl1", 2, {"XL": 1})
        # xl2 never admitted while xl1 holds the only XL slot
        assert keys.count("xl2") == 1
        assert keys.index("xl2") > keys.index("xl1")


class TestHeadOfLineReservation:
    def test_weighted_task_starts_before_trailing_small_tasks(self):
        """A weight-3 task must not be overtaken by weight-1 tasks behind it."""
        admitted = []
        tasks = [
            Task(key="xl1", fn=lambda: None, weight=2, bucket="XL"),
            Task(key="xl2", fn=lambda: None, weight=2, bucket="XL"),
            Task(key="L", fn=lambda: None, weight=3, bucket="L"),
        ] + [Task(key=f"s{i}", fn=lambda: None) for i in range(30)]

        list(
            iter_completed(
                tasks,
                max_workers=4,
                bucket_caps={"XL": 1},
                on_admit=lambda t, _u, _b: admitted.append(t.key),
            )
        )

        assert len(admitted) == 33
        assert admitted.index("L") < admitted.index("s0")

    def test_cap_blocked_task_is_skipped_so_small_tasks_backfill(self):
        """A task blocked by its bucket cap must not hold back the tasks behind it."""
        gate = threading.Event()
        admitted = []

        def hold():
            gate.wait(timeout=5)

        def on_admit(task, _used, _running):
            admitted.append(task.key)
            if task.key == "s2":
                gate.set()

        tasks = [
            Task(key="xl1", fn=hold, weight=1, bucket="XL"),
            Task(key="xl2", fn=lambda: None, weight=1, bucket="XL"),
            Task(key="s1", fn=lambda: None),
            Task(key="s2", fn=lambda: None),
        ]

        list(
            iter_completed(
                tasks, max_workers=4, bucket_caps={"XL": 1}, on_admit=on_admit
            )
        )

        # s1 and s2 backfill past the cap-blocked xl2 in the same admission pass
        assert admitted == ["xl1", "s1", "s2", "xl2"]

    def test_reservation_does_not_deadlock_when_nothing_is_running(self):
        """An oversize head task with an empty pool still starts (runs alone)."""
        tasks = [
            Task(key="huge", fn=lambda: None, weight=9),
            Task(key="s", fn=lambda: None),
        ]
        keys = [
            t.key for t, f in iter_completed(tasks, max_workers=2) for _ in [f.result()]
        ]
        assert sorted(keys) == ["huge", "s"]
