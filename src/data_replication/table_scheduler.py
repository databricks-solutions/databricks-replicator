"""Dispatch order and weighted admission for per-table work.

Pure scheduling logic (no Spark or SDK calls):

- ``order_largest_first``: LPT ordering by known size, unknown sizes last.
- ``iter_completed``: runs tasks on a thread pool with weighted admission and
  optional per-bucket caps; yields ``(task, future)`` as each task finishes.

With every task at weight 1 and no bucket caps, ``iter_completed`` behaves like
submitting every task to a ``ThreadPoolExecutor(max_workers)``.
"""

from __future__ import annotations

from collections import Counter
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
)

T = TypeVar("T")


@dataclass(frozen=True)
class Task:
    """One unit of per-table work.

    ``weight`` is the number of worker slots it occupies while running.
    ``bucket`` names the size bucket it counts against for ``bucket_caps``.
    """

    key: Any
    fn: Callable[..., Any]
    args: tuple = ()
    weight: int = 1
    bucket: Optional[str] = None


def order_largest_first(
    items: Sequence[T], size_of: Callable[[T], Optional[int]]
) -> List[T]:
    """Sort by size descending. Unknown sizes (None) go last, in input order.

    The sort is stable, so ties keep their input order.
    """
    indexed = list(enumerate(items))

    def key(pair):
        index, item = pair
        size = size_of(item)
        return (size is None, -(size or 0), index)

    return [item for _, item in sorted(indexed, key=key)]


def iter_completed(
    tasks: Sequence[Task],
    *,
    max_workers: int,
    bucket_caps: Optional[Mapping[str, int]] = None,
    on_admit: Optional[Callable[[Task, int, Dict[str, int]], None]] = None,
) -> Iterator[Tuple[Task, Future]]:
    """Run ``tasks`` on a thread pool and yield ``(task, future)`` on completion.

    Admission, in list order, on each pass:

    - A task whose bucket is at its ``bucket_caps`` limit is skipped, so the
      tasks behind it can still start (backfill).
    - A task whose bucket has room but whose weight does not fit the free
      worker slots stops the pass. No later task starts until it does, so
      freed slots accumulate for it instead of being taken by lighter tasks.
      Slots stay idle only while that task waits for its weight.
    - A task starts when ``used_weight + task.weight <= max_workers``. If
      nothing is running it always starts, so a task heavier than the pool
      runs alone instead of deadlocking.

    ``on_admit(task, used_weight, bucket_running)`` is called on each start.
    """
    caps = dict(bucket_caps or {})
    pending = list(tasks)
    running: Dict[Future, Task] = {}
    used_weight = 0
    bucket_running: Counter = Counter()

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        while pending or running:
            index = 0
            while index < len(pending):
                task = pending[index]
                cap_blocked = (
                    task.bucket is not None
                    and task.bucket in caps
                    and bucket_running[task.bucket] >= caps[task.bucket]
                )
                if cap_blocked:
                    index += 1
                    continue
                fits_weight = used_weight + task.weight <= max_workers or not running
                if not fits_weight:
                    break  # reserve the freed slots for this task
                pending.pop(index)
                running[executor.submit(task.fn, *task.args)] = task
                used_weight += task.weight
                if task.bucket is not None:
                    bucket_running[task.bucket] += 1
                if on_admit is not None:
                    on_admit(task, used_weight, dict(bucket_running))

            if not running:  # defensive: admission above always starts something
                break
            done, _ = wait(list(running), return_when=FIRST_COMPLETED)
            for future in done:
                task = running.pop(future)
                used_weight -= task.weight
                if task.bucket is not None:
                    bucket_running[task.bucket] -= 1
                yield task, future
