"""Table size probing and size-bucket classification.

Reusable, self-contained helpers for per-table size metadata:

- ``probe_table_sizes(spark, refs)``: parallel ``DESCRIBE DETAIL`` per table.
  Returns ``{ref: TableSizeInfo}``. Per-table failures never raise; they come
  back as ``TableSizeInfo(error=...)`` with unknown (None) sizes. An optional
  total deadline treats tables still unprobed at the deadline as unknown.
- ``classify_size(size_bytes, buckets)``: maps a size onto a ``SizeBucketConfig``.

A table ref is either a dotted string ``"catalog.schema.table"`` (split on
dots, the form #44 uses) or a tuple ``(catalog, schema, table)`` whose parts
are quoted individually. Use tuples when a part may itself contain a dot.

Used by size-aware table scheduling (``table_scheduler`` / ``BaseProvider``).

Why not ``DatabricksOperations.describe_table_detail``: it first runs
``DESCRIBE EXTENDED`` to detect views, which doubles the metadata round trips
per table. Views also fail DESCRIBE DETAIL here, so the probe fails them and
they fall back to unknown size.
"""

from __future__ import annotations

import logging
import queue
import threading
import time
from dataclasses import dataclass
from typing import Dict, Hashable, Optional, Sequence, Tuple, Union

from data_replication.config.models import SizeBucketConfig
from data_replication.sql_utils import quote_identifier, quote_table_name

TableRef = Union[str, Tuple[str, str, str]]

_MAX_ERROR_CHARS = 300


@dataclass(frozen=True)
class TableSizeInfo:
    """Size metadata for one table, from DESCRIBE DETAIL.

    ``table_name`` is the dotted display name. ``table_format`` is DESCRIBE
    DETAIL's ``format`` column (e.g. ``delta``), not the UC table type.
    ``error`` is set when the probe failed; sizes are then None.
    """

    table_name: str
    size_bytes: Optional[int] = None
    num_files: Optional[int] = None
    table_format: Optional[str] = None
    error: Optional[str] = None

    @property
    def ok(self) -> bool:
        """True when the probe succeeded and returned a size."""
        return self.error is None and self.size_bytes is not None


def ref_display_name(ref: TableRef) -> str:
    """Dotted display form of a table ref (for logs)."""
    return ref if isinstance(ref, str) else ".".join(ref)


def ref_to_sql(ref: TableRef) -> str:
    """Quoted SQL identifier for a table ref. Tuple parts are quoted one by one."""
    if isinstance(ref, str):
        return quote_table_name(ref)
    return ".".join(quote_identifier(part.strip("`")) for part in ref)


def _to_int(value) -> Optional[int]:
    return None if value is None else int(value)


def _probe_one(spark, ref: TableRef) -> TableSizeInfo:
    display = ref_display_name(ref)
    try:
        rows = spark.sql(f"DESCRIBE DETAIL {ref_to_sql(ref)}").collect()
        if not rows:
            return TableSizeInfo(display, error="DESCRIBE DETAIL returned no rows")
        detail = rows[0].asDict()
        return TableSizeInfo(
            table_name=display,
            size_bytes=_to_int(detail.get("sizeInBytes")),
            num_files=_to_int(detail.get("numFiles")),
            table_format=detail.get("format"),
        )
    except Exception as e:  # per-table failure must not stop the probe
        return TableSizeInfo(display, error=str(e)[:_MAX_ERROR_CHARS])


def probe_table_sizes(
    spark,
    table_refs: Sequence[TableRef],
    max_workers: int = 8,
    logger: Optional[logging.Logger] = None,
    timeout_seconds: Optional[float] = None,
) -> Dict[Hashable, TableSizeInfo]:
    """Run DESCRIBE DETAIL for each table ref.

    Probes run in parallel on up to ``max_workers`` threads. The result is keyed
    by the input refs, in input order. Never raises for per-table failures.

    ``timeout_seconds`` is a total deadline for the whole probe, queued tables
    included. Tables not probed by the deadline get an unknown size with an
    error, and a warning gives the count. A hung query cannot be cancelled, so
    probes run on daemon threads: a hung one is abandoned and cannot keep the
    process alive after the run ends.
    """
    refs = list(dict.fromkeys(table_refs))
    if not refs:
        return {}
    pending: "queue.Queue[TableRef]" = queue.Queue()
    for ref in refs:
        pending.put(ref)
    done: Dict[Hashable, TableSizeInfo] = {}
    lock = threading.Lock()
    stop = threading.Event()

    def worker() -> None:
        while not stop.is_set():
            try:
                ref = pending.get_nowait()
            except queue.Empty:
                return
            info = _probe_one(spark, ref)
            with lock:
                if not stop.is_set():
                    done[ref] = info

    threads = [
        threading.Thread(target=worker, name="size-probe", daemon=True)
        for _ in range(max(1, min(max_workers, len(refs))))
    ]
    for t in threads:
        t.start()
    deadline = None if timeout_seconds is None else time.monotonic() + timeout_seconds
    for t in threads:
        t.join(None if deadline is None else max(0.0, deadline - time.monotonic()))
    with lock:
        stop.set()
        finished = dict(done)

    infos: Dict[Hashable, TableSizeInfo] = {}
    timed_out = 0
    for ref in refs:
        if ref in finished:
            infos[ref] = finished[ref]
        else:
            timed_out += 1
            infos[ref] = TableSizeInfo(
                ref_display_name(ref),
                error=f"size probe exceeded {timeout_seconds}s deadline",
            )
    if timed_out and logger is not None:
        logger.warning(
            f"size probe hit the {timeout_seconds}s deadline: {timed_out}/{len(refs)} "
            "tables have unknown size and are scheduled last"
        )

    if logger is not None:
        for info in infos.values():
            if not info.ok:
                logger.debug(
                    f"size probe unavailable for {info.table_name}: {info.error or 'no sizeInBytes'}"
                )
        ok = sum(1 for i in infos.values() if i.ok)
        logger.debug(f"size probe: {ok}/{len(infos)} tables sized")
    return infos


def classify_size(
    size_bytes: Optional[int], buckets: Sequence[SizeBucketConfig]
) -> Optional[SizeBucketConfig]:
    """Return the first bucket whose ``max_bytes`` >= size (or the catch-all).

    Returns None when the size is unknown, or when it exceeds every bounded
    bucket and there is no catch-all bucket.
    """
    if size_bytes is None:
        return None
    for bucket in buckets:
        if bucket.max_bytes is None or size_bytes <= bucket.max_bytes:
            return bucket
    return None
