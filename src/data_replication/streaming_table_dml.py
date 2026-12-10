"""SQL builders for streaming table DML replication (``streaming_table_replication_mode: dml``).

Pure string builders. Identifiers are quoted with ``sql_utils.quote_identifier``.
The filter expression is user-provided SQL: it is embedded inside parentheses on
its own line (so a trailing ``--`` comment cannot swallow the closing paren) and
is validated by a ``LIMIT 0`` probe before any DML runs, never parsed here.
"""

from typing import Dict, Iterable, List, Optional

from .sql_utils import _tokenize, quote_identifier

# Keywords that make a filter a statement or a set operation, not a predicate.
_REJECTED_FILTER_WORDS = ("UNION", "INTERSECT", "EXCEPT", "LIMIT", "ORDER")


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


def validate_filter_expression(expression: str) -> None:
    """Reject filter text that is not a single predicate. Raises ValueError.

    Uses the shared tokenizer, so semicolons and keywords inside string literals,
    quoted identifiers and comments are ignored. This is a guard, not a parser:
    the server-side LIMIT 0 probe still decides whether the predicate is valid.
    """
    depth = 0
    for token in _tokenize(expression):
        if not token.significant:
            continue
        if token.kind == "punct":
            if token.text == ";":
                raise ValueError("filter_expression must not contain ';'")
            if token.text == "(":
                depth += 1
            elif token.text == ")":
                depth -= 1
                if depth < 0:
                    raise ValueError("filter_expression has an unbalanced ')'")
        elif depth == 0 and token.is_word(*_REJECTED_FILTER_WORDS):
            raise ValueError(
                f"filter_expression must be a single predicate, not {token.text.upper()}"
            )
    if depth != 0:
        raise ValueError("filter_expression has an unbalanced '('")


def build_nonempty_probe_sql(table: str) -> str:
    """Cheap check that a table has at least one row (stops after one row)."""
    return f"SELECT 1 FROM {table} LIMIT 1"


def column_type_problems(
    source_columns: List[Dict],
    target_columns: List[Dict],
    check_nullability: bool = True,
) -> List[str]:
    """Type and nullability differences that would make the INSERT fail or change data.

    Columns are matched by lower-cased name and must have identical type strings
    (conservative: no implicit casts). With ``check_nullability`` a nullable source column
    cannot go into a NOT NULL target column. Each column dict has ``name``, ``type``,
    ``nullable``. Replays from the intermediate copy pass False: CTAS drops NOT NULL, so
    the staged copy's nullability says nothing about the shared source (staging already
    checked it), and Delta still enforces NOT NULL on the INSERT.
    """
    target_by_name = {c["name"].lower(): c for c in target_columns}
    problems = []
    for src in source_columns:
        tgt = target_by_name.get(src["name"].lower())
        if tgt is None:
            problems.append(f"{src['name']} is missing on the target")
            continue
        if src["type"].lower() != tgt["type"].lower():
            problems.append(
                f"{src['name']}: source type {src['type']} != target type {tgt['type']}"
            )
        if check_nullability and src["nullable"] and not tgt["nullable"]:
            problems.append(f"{src['name']}: nullable in source but NOT NULL on target")
    return problems
