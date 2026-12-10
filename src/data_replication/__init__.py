"""
Data Replication System for Databricks.

A comprehensive data replication system with support for backup,
delta sharing, replication, and reconciliation of DLT tables.
"""

from data_replication.api import ReplicationRunError, run
from data_replication.providers import BaseProvider, ProviderFactory

__version__ = "1.0.0"

__all__ = [
    "ProviderFactory",
    "BaseProvider",
    "run",
    "ReplicationRunError",
    "RunOutcome",
]


def __getattr__(name: str):
    """Lazy export: importing data_replication.main runs module-level Databricks code."""
    if name == "RunOutcome":
        from data_replication.main import RunOutcome

        return RunOutcome
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
