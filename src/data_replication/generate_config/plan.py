"""Grouping, bin-packing and per-group settings for generate-config.

Pure functions. Input is the profiled tables of one target catalog (sizes may be
unknown). Output is a list of ``PlannedGroup``: one replication config each.

Rules:
- XL tables (size in the catch-all bucket) each get their own group.
- Streaming tables and materialized views (DLT-backed) are packed into their own
  groups, separate from standard tables.
- Standard tables are packed by schema: a schema stays in one group when it fits
  the caps, otherwise its tables are packed individually.
- Bin-packing is first-fit decreasing on size, capped by ``max_group_bytes`` and
  ``max_group_tables``. Unknown sizes count as 0 bytes but still count as tables.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Tuple

from data_replication.config.models import SizeBucketConfig
from data_replication.size_probe import classify_size

GB = 1024**3
DEFAULT_THRESHOLDS_GB = (10, 100, 1024)
S_BUCKET = "S"
L_BUCKET = "L"
XL_BUCKET = "XL"
KIND_STANDARD = "standard"
KIND_STREAMING = "streaming"
KIND_XL = "xl"
STREAMING_TYPES = frozenset({"streaming_table", "materialized_view"})
VIEW_TYPE = "view"

# Planning constants. The throughput is an assumption used only for timeouts.
TABLES_PER_WORKER = 4
ASSUMED_THROUGHPUT_BYTES_PER_SEC = 100 * 1024 * 1024
TIMEOUT_MARGIN = 2
TIMEOUT_FLOOR_SECONDS = 1800
STREAMING_WORKER_CAP = 4
LARGE_TABLE_WORKER_CAP = 4


@dataclass(frozen=True)
class ProfiledTable:
    """One table in scope, with the size metadata the profiler could read."""

    catalog: str
    schema: str
    table: str
    table_type: str
    size_bytes: Optional[int] = None
    num_files: Optional[int] = None

    @property
    def is_view(self) -> bool:
        return self.table_type == VIEW_TYPE


@dataclass(frozen=True)
class PlanOptions:
    max_group_bytes: int
    max_group_tables: int
    buckets: Tuple[SizeBucketConfig, ...]
    max_workers_cap: int = 32
    skip_size_probe: bool = False


@dataclass(frozen=True)
class SchemaScope:
    """How one group addresses one schema.

    ``whole`` means the group holds every standard table of the schema. The
    replication config can then list the schema and ``exclude`` the tables that
    live in other groups. Otherwise ``table_names`` lists the group's tables.
    """

    schema: str
    table_names: Tuple[str, ...]
    whole: bool = False
    exclude: Tuple[str, ...] = ()


@dataclass(frozen=True)
class GroupSettings:
    max_workers: int
    timeout_seconds: int
    retry_max_attempts: int
    retry_delay_seconds: int
    largest_first: bool
    size_buckets: Optional[Tuple[SizeBucketConfig, ...]]
    skip_size_probe: bool


@dataclass
class PlannedGroup:
    catalog: str
    kind: str
    tables: Tuple[ProfiledTable, ...]
    schema_scopes: Tuple[SchemaScope, ...]
    settings: GroupSettings
    over_cap: bool = False
    bucket_histogram: Dict[str, int] = field(default_factory=dict)
    index: int = 0

    @property
    def file_name(self) -> str:
        return f"{self.catalog}__group_{self.index:02d}_{self.kind}.yaml"

    @property
    def total_bytes(self) -> int:
        return sum(t.size_bytes or 0 for t in self.tables)

    @property
    def total_files(self) -> int:
        return sum(t.num_files or 0 for t in self.tables)

    @property
    def largest(self) -> Optional[ProfiledTable]:
        sized = [t for t in self.tables if t.size_bytes is not None]
        return max(sized, key=lambda t: t.size_bytes) if sized else None

    @property
    def unsized_count(self) -> int:
        return sum(1 for t in self.tables if t.size_bytes is None and not t.is_view)


def make_size_buckets(thresholds_gb: Sequence[float]) -> List[SizeBucketConfig]:
    """S, M, L bounded by three thresholds in GB (inclusive) plus an XL catch-all.

    Weights: S and M take one worker slot, L and XL take two. XL runs one table
    at a time.
    """
    if len(thresholds_gb) != 3:
        raise ValueError(
            "size thresholds must be three values: upper bounds in GB for S, M and L"
        )
    s, m, lg = (float(x) for x in thresholds_gb)
    if not (0 < s < m < lg):
        raise ValueError("size thresholds must be positive and strictly increasing")
    return [
        SizeBucketConfig(name=S_BUCKET, max_bytes=int(s * GB), weight=1),
        SizeBucketConfig(name="M", max_bytes=int(m * GB), weight=1),
        SizeBucketConfig(name=L_BUCKET, max_bytes=int(lg * GB), weight=2),
        SizeBucketConfig(name=XL_BUCKET, weight=2, max_concurrent=1),
    ]


def _bucket_name(
    size: Optional[int], buckets: Sequence[SizeBucketConfig]
) -> Optional[str]:
    bucket = classify_size(size, buckets)
    return bucket.name if bucket else None


def table_kind(table: ProfiledTable, opts: PlanOptions) -> str:
    """XL first (own group), then streaming/DLT, then standard."""
    if table.size_bytes is not None and not opts.skip_size_probe:
        if _bucket_name(table.size_bytes, opts.buckets) == XL_BUCKET:
            return KIND_XL
    if table.table_type in STREAMING_TYPES:
        return KIND_STREAMING
    return KIND_STANDARD


@dataclass
class _Item:
    """A schema (when it fits) or a single table, the unit of bin-packing."""

    schema: str
    tables: List[ProfiledTable]
    bytes: int
    count: int
    whole_schema: bool


def _items_for(tables: List[ProfiledTable], opts: PlanOptions) -> List[_Item]:
    by_schema: Dict[str, List[ProfiledTable]] = {}
    for t in tables:
        by_schema.setdefault(t.schema, []).append(t)
    items: List[_Item] = []
    for schema, schema_tables in by_schema.items():
        total = sum(t.size_bytes or 0 for t in schema_tables)
        if (
            total <= opts.max_group_bytes
            and len(schema_tables) <= opts.max_group_tables
        ):
            items.append(_Item(schema, schema_tables, total, len(schema_tables), True))
        else:
            for t in schema_tables:
                items.append(_Item(schema, [t], t.size_bytes or 0, 1, False))
    return items


def _pack(items: List[_Item], opts: PlanOptions) -> List[List[_Item]]:
    """First-fit decreasing by bytes, then count, then name (deterministic)."""
    bins: List[dict] = []
    ordered = sorted(
        items, key=lambda i: (-i.bytes, -i.count, i.schema, i.tables[0].table)
    )
    for item in ordered:
        for b in bins:
            if (
                b["bytes"] + item.bytes <= opts.max_group_bytes
                and b["count"] + item.count <= opts.max_group_tables
            ):
                b["items"].append(item)
                b["bytes"] += item.bytes
                b["count"] += item.count
                break
        else:
            bins.append({"items": [item], "bytes": item.bytes, "count": item.count})
    return [b["items"] for b in bins]


def _schema_scopes(
    items: List[_Item],
    kind: str,
    all_tables: Sequence[ProfiledTable],
    kinds: Dict[Tuple[str, str], str],
) -> Tuple[SchemaScope, ...]:
    scopes = []
    schemas: List[str] = []
    for item in items:
        if item.schema not in schemas:
            schemas.append(item.schema)
    for schema in schemas:
        schema_items = [i for i in items if i.schema == schema]
        names = tuple(sorted(t.table for i in schema_items for t in i.tables))
        whole = (
            kind == KIND_STANDARD
            and len(schema_items) == 1
            and schema_items[0].whole_schema
        )
        exclude: Tuple[str, ...] = ()
        if whole:
            # The whole standard schema is listed; XL and streaming tables of the
            # same schema are excluded because they run in their own groups.
            exclude = tuple(
                sorted(
                    t.table
                    for t in all_tables
                    if t.schema == schema
                    and kinds[(t.schema, t.table)] != KIND_STANDARD
                )
            )
        scopes.append(
            SchemaScope(schema=schema, table_names=names, whole=whole, exclude=exclude)
        )
    return tuple(scopes)


def _derive_settings(
    kind: str,
    tables: Sequence[ProfiledTable],
    opts: PlanOptions,
    base_timeout_seconds: int,
) -> GroupSettings:
    n = len(tables)
    sized = not opts.skip_size_probe and any(t.size_bytes is not None for t in tables)
    sizes = [t.size_bytes for t in tables if t.size_bytes is not None]
    largest = max(sizes) if sizes else None
    bucket_names = {_bucket_name(t.size_bytes, opts.buckets) for t in tables}

    # Few large tables -> fewer workers; many small tables -> more, up to the cap.
    workers = min(opts.max_workers_cap, max(1, math.ceil(n / TABLES_PER_WORKER)))
    if kind == KIND_XL:
        workers = 1
    if kind == KIND_STREAMING:
        workers = min(workers, STREAMING_WORKER_CAP)

    size_buckets = None
    if sized and kind != KIND_XL:
        if _bucket_name(largest, opts.buckets) in {L_BUCKET, XL_BUCKET}:
            workers = min(workers, LARGE_TABLE_WORKER_CAP)
        # Bucket admission only pays off when L/XL tables share the group.
        if n > 1 and bucket_names & {L_BUCKET, XL_BUCKET} and opts.max_workers_cap >= 2:
            size_buckets = tuple(opts.buckets)
            workers = max(workers, 2)  # bucket weights go up to 2

    if sized and largest is not None:
        timeout = max(
            TIMEOUT_FLOOR_SECONDS,
            math.ceil(largest * TIMEOUT_MARGIN / ASSUMED_THROUGHPUT_BYTES_PER_SEC),
        )
    else:
        timeout = base_timeout_seconds

    if kind == KIND_XL:
        attempts, delay = 5, 30
    elif kind == KIND_STREAMING:
        attempts, delay = 3, 30
    else:
        attempts, delay = 3, 5

    return GroupSettings(
        max_workers=workers,
        timeout_seconds=timeout,
        retry_max_attempts=attempts,
        retry_delay_seconds=delay,
        largest_first=sized and n > 1,
        size_buckets=size_buckets,
        skip_size_probe=opts.skip_size_probe,
    )


def _run_order_key(group: PlannedGroup):
    # Streaming/DLT groups last; otherwise largest total size first.
    first = group.tables[0]
    return (group.kind == KIND_STREAMING, -group.total_bytes, first.schema, first.table)


def plan_catalog(
    tables: Sequence[ProfiledTable],
    opts: PlanOptions,
    base_timeout_seconds: int = TIMEOUT_FLOOR_SECONDS,
) -> List[PlannedGroup]:
    """Group one catalog's profiled tables into planned replication groups."""
    if not tables:
        return []
    all_tables = list(tables)
    kinds = {(t.schema, t.table): table_kind(t, opts) for t in all_tables}

    # Each entry: (kind, members, items). XL tables are single-table groups.
    planned_raw: List[Tuple[str, List[ProfiledTable], List[_Item]]] = []
    by_kind: Dict[str, List[ProfiledTable]] = {KIND_STANDARD: [], KIND_STREAMING: []}
    for t in all_tables:
        kind = kinds[(t.schema, t.table)]
        if kind == KIND_XL:
            planned_raw.append((KIND_XL, [t], []))
        else:
            by_kind[kind].append(t)
    for kind in (KIND_STREAMING, KIND_STANDARD):
        for bin_items in _pack(_items_for(by_kind[kind], opts), opts):
            members = [t for i in bin_items for t in i.tables]
            planned_raw.append((kind, members, bin_items))

    groups: List[PlannedGroup] = []
    for kind, members, items in planned_raw:
        members = sorted(members, key=lambda t: (t.schema, t.table))
        if kind == KIND_XL:
            scopes = (
                SchemaScope(schema=members[0].schema, table_names=(members[0].table,)),
            )
        else:
            scopes = _schema_scopes(items, kind, all_tables, kinds)
        total = sum(t.size_bytes or 0 for t in members)
        hist: Dict[str, int] = {}
        for t in members:
            name = "view" if t.is_view else _bucket_name(t.size_bytes, opts.buckets)
            if name is not None:
                hist[name] = hist.get(name, 0) + 1
        groups.append(
            PlannedGroup(
                catalog=members[0].catalog,
                kind=kind,
                tables=tuple(members),
                schema_scopes=scopes,
                settings=_derive_settings(kind, members, opts, base_timeout_seconds),
                over_cap=total > opts.max_group_bytes
                or len(members) > opts.max_group_tables,
                bucket_histogram=hist,
            )
        )

    groups.sort(key=_run_order_key)
    for i, group in enumerate(groups, start=1):
        group.index = i
    return groups
