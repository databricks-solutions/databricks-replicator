"""SQL builders for streaming table DML replication (``streaming_table_replication_mode: dml``).

Pure string builders. Identifiers are quoted with ``sql_utils.quote_identifier``.
The filter expression is user-provided SQL: it is embedded inside parentheses on
its own line (so a trailing ``--`` comment cannot swallow the closing paren) and
is validated by a ``LIMIT 0`` probe before any DML runs, never parsed here.
"""

from typing import Iterable, List, Optional

from .sql_utils import quote_identifier


def column_list(columns: Iterable[str]) -> str:
    """Backtick-quoted, comma-separated column list."""
    return ", ".join(quote_identifier(c) for c in columns)


def _where(filter_expression: Optional[str]) -> str:
    if not filter_expression:
        return ""
    return f" WHERE ({filter_expression}\n)"


def build_probe_sql(table: str, filter_expression: Optional[str]) -> str:
    """Query that resolves the table and the filter without returning rows.

    Callers read ``.schema`` on the DataFrame, which analyses the plan only.
    """
    return f"SELECT * FROM {table}{_where(filter_expression)} LIMIT 0"


def build_stage_sql(
    intermediate_table: str,
    source_table: str,
    columns: List[str],
    filter_expression: Optional[str],
) -> str:
    """Replace the intermediate copy with the (optionally filtered) shared rows."""
    return (
        f"CREATE OR REPLACE TABLE {intermediate_table} AS "
        f"SELECT {column_list(columns)} FROM {source_table}"
        f"{_where(filter_expression)}"
    )


def build_delete_sql(target_table: str, filter_expression: Optional[str]) -> str:
    """Delete the target rows that the replay will overwrite (all rows if no filter)."""
    return f"DELETE FROM {target_table}{_where(filter_expression)}"


def build_insert_sql(
    target_table: str,
    read_table: str,
    columns: List[str],
    filter_expression: Optional[str],
) -> str:
    """Explicit column-list INSERT, so column order never depends on the table."""
    cols = column_list(columns)
    return (
        f"INSERT INTO {target_table} ({cols}) SELECT {cols} FROM {read_table}"
        f"{_where(filter_expression)}"
    )


def columns_match(source_columns: List[str], target_columns: List[str]) -> bool:
    """Same column names (case-insensitive, order-insensitive), and not empty.

    An unreadable table reports no columns, which must never count as a match.
    """
    if not source_columns or not target_columns:
        return False
    return sorted(c.lower() for c in source_columns) == sorted(
        c.lower() for c in target_columns
    )
