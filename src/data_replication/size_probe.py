"""Table size probing and size-bucket classification.

Reusable, self-contained helpers for per-table size metadata:

- ``probe_table_sizes(spark, names)``: parallel ``DESCRIBE DETAIL`` per table.
  Returns ``{name: TableSizeInfo}``. Per-table failures never raise; they come
  back as ``TableSizeInfo(error=...)`` with unknown (None) sizes.
- ``classify_size(size_bytes, buckets)``: maps a size onto a ``SizeBucketConfig``.

Used by size-aware table scheduling (``table_scheduler`` / ``BaseProvider``).
Config-generation features can reuse the same probe without the scheduler.
"""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Sequence

from data_replication.config.models import SizeBucketConfig
from data_replication.sql_utils import quote_table_name

_MAX_ERROR_CHARS = 300


@dataclass(frozen=True)
class TableSizeInfo:
    """Size metadata for one table, from DESCRIBE DETAIL.

    ``table_format`` is DESCRIBE DETAIL's ``format`` column (e.g. ``delta``).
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


def _to_int(value) -> Optional[int]:
    return None if value is None else int(value)


def _probe_one(spark, table_name: str) -> TableSizeInfo:
    try:
        rows = spark.sql(f"DESCRIBE DETAIL {quote_table_name(table_name)}").collect()
        if not rows:
            return TableSizeInfo(table_name, error="DESCRIBE DETAIL returned no rows")
        detail = rows[0].asDict()
        return TableSizeInfo(
            table_name=table_name,
            size_bytes=_to_int(detail.get("sizeInBytes")),
            num_files=_to_int(detail.get("numFiles")),
            table_format=detail.get("format"),
        )
    except Exception as e:  # per-table failure must not stop the probe
        return TableSizeInfo(table_name, error=str(e)[:_MAX_ERROR_CHARS])


def probe_table_sizes(
    spark,
    table_names: Sequence[str],
    max_workers: int = 8,
    logger: Optional[logging.Logger] = None,
) -> Dict[str, TableSizeInfo]:
    """Run DESCRIBE DETAIL for each fully-qualified ``catalog.schema.table`` name.

    Probes run in parallel on up to ``max_workers`` threads. The result is keyed
    by the input names, in input order. Never raises for per-table failures.
    """
    names: List[str] = list(table_names)
    if not names:
        return {}
    with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(names)))) as ex:
        infos = list(ex.map(lambda n: _probe_one(spark, n), names))

    if logger is not None:
        for info in infos:
            if not info.ok:
                logger.debug(
                    f"size probe unavailable for {info.table_name}: {info.error or 'no sizeInBytes'}"
                )
        ok = sum(1 for i in infos if i.ok)
        logger.debug(f"size probe: {ok}/{len(infos)} tables sized")
    return {info.table_name: info for info in infos}


def classify_size(
    size_bytes: Optional[int], buckets: Iterable[SizeBucketConfig]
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
