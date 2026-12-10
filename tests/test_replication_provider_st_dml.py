"""ReplicationProvider streaming table DML mode (streaming_table_replication_mode: dml).

Offline: the provider is built with make_provider() and spark.sql is routed by
statement text. Pre-check failures must show no DELETE / INSERT / CTAS ran.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from tests._replication_fakes import make_provider, table_config

SRC = "`src`.`s`.`t`"
TGT = "`tgt`.`s`.`t`"
INTER = "`inter`.`s`.`t`"
DML_PREFIXES = ("DELETE FROM", "INSERT INTO", "CREATE OR REPLACE TABLE")


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr("data_replication.utils.time.sleep", lambda *_: None)


class _Row(dict):
    def asDict(self):
        return dict(self)


class _Result:
    def __init__(self, rows=None):
        self._rows = rows or []
        self.schema = "schema"

    def collect(self):
        return self._rows


def _dml_provider(
    source_type="STREAMING_TABLE",
    target_type="STREAMING_TABLE",
    src_cols=("a", "b"),
    tgt_cols=("a", "b"),
    missing=(),
    fail=None,
    deleted=3,
    inserted=5,
    target_rows=5,
    identity_columns=(),
    src_meta=None,
    tgt_meta=None,
    source_empty=False,
    inter_empty=False,
    commit_error=None,
):
    """Provider wired for the DML path; returns (provider, statement log)."""
    p = make_provider()
    p.spark.catalog.tableExists.side_effect = lambda t: t not in missing
    types = {SRC: source_type, TGT: target_type}
    p.db_ops.get_table_type.side_effect = lambda t: types.get(t, "MANAGED")
    p.db_ops.get_table_fields.side_effect = lambda t: (
        list(tgt_cols) if t == TGT else list(src_cols)
    )

    def meta_for(cols):
        return [{"name": c, "type": "bigint", "nullable": True} for c in cols]

    p.db_ops.get_table_columns.side_effect = lambda t: (
        list(tgt_meta if tgt_meta is not None else meta_for(tgt_cols))
        if t == TGT
        else list(src_meta if src_meta is not None else meta_for(src_cols))
    )
    commits = {
        INTER: {
            "version": 3,
            "operation": "CREATE OR REPLACE TABLE AS SELECT",
            "num_output_rows": 9,
        },
        TGT: {"version": 12, "operation": "WRITE", "num_output_rows": None},
    }

    def latest_commit(t):
        if commit_error:
            raise RuntimeError(commit_error)
        return commits.get(t)

    p.db_ops.get_latest_commit.side_effect = latest_commit
    p.db_ops.get_identity_columns_without_explicit_insert.return_value = list(
        identity_columns
    )

    log = []

    def sql(statement):
        log.append(statement)
        if fail and fail(statement, log):
            raise RuntimeError(f"boom: {statement}")
        if statement.startswith("DELETE FROM"):
            # Live DBSQL / Spark Connect reports DELETE counts as num_affected_rows.
            return _Result([_Row(num_affected_rows=deleted)])
        if statement.startswith("INSERT INTO"):
            return _Result(
                [_Row(num_affected_rows=inserted, num_inserted_rows=inserted)]
            )
        if statement.startswith("SELECT 1 FROM"):
            empty = source_empty or (inter_empty and INTER in statement)
            return _Result([] if empty else [_Row(**{"1": 1})])
        if "count(*)" in statement:
            return _Result([_Row(n=target_rows)])
        return _Result()

    p.spark.sql.side_effect = sql
    return p, log


def _dml_statements(log):
    return [q for q in log if q.startswith(DML_PREFIXES)]


def _dml(max_attempts=2, **dml):
    return table_config(
        streaming_table_replication_mode="dml",
        intermediate_catalog="inter",
        streaming_table_dml=dml or None,
        max_attempts=max_attempts,
    )


# ---------- mode selection ----------


class TestModeSelection:
    def test_default_mode_keeps_backing_table_path(self, monkeypatch):
        p, _ = _dml_provider()
        dml_path = MagicMock(return_value=[])
        monkeypatch.setattr(p, "_replicate_streaming_table_dml", dml_path)
        p._replicate_table("s", table_config(dpm_backing_table_catalog="dpm"))
        dml_path.assert_not_called()

    def test_dml_mode_on_streaming_table_uses_dml(self, monkeypatch):
        p, _ = _dml_provider()
        dml_path = MagicMock(return_value=["sentinel"])
        monkeypatch.setattr(p, "_replicate_streaming_table_dml", dml_path)
        out = p._replicate_table("s", _dml())
        assert out == ["sentinel"]
        dml_path.assert_called_once()

    def test_dml_mode_ignored_for_managed_source(self, monkeypatch):
        p, _ = _dml_provider(source_type="MANAGED")
        dml_path = MagicMock(return_value=[])
        monkeypatch.setattr(p, "_replicate_streaming_table_dml", dml_path)
        [r] = p._replicate_table("s", _dml())
        dml_path.assert_not_called()
        assert r.details["step1_query"].startswith("CREATE OR REPLACE TABLE")


# ---------- DML success paths ----------


class TestDmlSuccess:
    def test_full_replace_deletes_then_inserts_explicit_columns(self):
        p, log = _dml_provider()
        [r] = p._replicate_table("s", _dml())
        assert r.status == "success"
        assert r.object_type == "table"
        assert _dml_statements(log) == [
            f"DELETE FROM {TGT}",
            f"INSERT INTO {TGT} (`a`, `b`) SELECT `a`, `b` FROM {SRC}",
        ]
        assert r.details["statements"] == _dml_statements(log)
        assert r.details["replication_mode"] == "dml"
        assert r.details["deleted_rows"] == 3
        assert r.details["inserted_rows"] == 5
        assert r.details["target_version"] == 12
        assert r.details["target_table"] == TGT
        assert r.details["source_table"] == SRC
        assert r.details["phase"] == "done"
        assert r.details["count_check"] == "match"
        assert r.details["target_rows"] == 5

    def test_filter_applies_to_probes_delete_and_insert(self):
        p, log = _dml_provider()
        [r] = p._replicate_table("s", _dml(filter_expression="a > 1"))
        assert r.status == "success"
        where = " WHERE (a > 1\n)"
        assert _dml_statements(log) == [
            f"DELETE FROM {TGT}{where}",
            f"INSERT INTO {TGT} (`a`, `b`) SELECT `a`, `b` FROM {SRC}{where}",
        ]
        assert f"SELECT * FROM {SRC}{where} LIMIT 0" in log
        assert f"SELECT * FROM {TGT}{where} LIMIT 0" in log
        # A filtered replace cannot be compared with the target row count.
        assert r.details["count_check"] is None
        assert r.details["filter_expression"] == "a > 1"

    def test_delete_before_insert_false_is_insert_only(self):
        p, log = _dml_provider()
        [r] = p._replicate_table("s", _dml(delete_before_insert=False))
        assert r.status == "success"
        assert [q for q in _dml_statements(log) if q.startswith("DELETE")] == []
        assert r.details["delete_before_insert"] is False
        assert r.details["deleted_rows"] is None

    def test_null_delete_setting_defaults_to_delete(self):
        p, log = _dml_provider()
        p._replicate_table("s", _dml(delete_before_insert=None))
        assert _dml_statements(log)[0] == f"DELETE FROM {TGT}"

    def test_count_mismatch_warns_but_succeeds(self):
        p, _ = _dml_provider(target_rows=4, inserted=5)
        [r] = p._replicate_table("s", _dml())
        assert r.status == "success"
        assert r.details["count_check"] == "mismatch"
        assert any(
            "count" in c.args[0].lower() for c in p.logger.warning.call_args_list
        )

    def test_missing_row_counts_are_none_not_mocks(self):
        p, log = _dml_provider()

        # Engines that report no counts must not leak objects into the details.
        def sql(statement):
            log.append(statement)
            if statement.startswith(DML_PREFIXES):
                return _Result([_Row()])
            if statement.startswith("SELECT 1 FROM"):
                return _Result([_Row(**{"1": 1})])
            return _Result()

        p.spark.sql.side_effect = sql
        [r] = p._replicate_table("s", _dml())
        assert r.details["inserted_rows"] is None
        assert r.details["deleted_rows"] is None
        assert r.details["count_check"] is None


# ---------- intermediate staging and replay ----------


class TestIntermediate:
    def test_use_intermediate_stages_then_loads_from_intermediate(self):
        p, log = _dml_provider()
        [r] = p._replicate_table("s", _dml(use_intermediate=True))
        assert r.status == "success"
        assert _dml_statements(log) == [
            f"CREATE OR REPLACE TABLE {INTER} AS SELECT `a`, `b` FROM {SRC}",
            f"DELETE FROM {TGT}",
            f"INSERT INTO {TGT} (`a`, `b`) SELECT `a`, `b` FROM {INTER}",
        ]
        assert r.details["intermediate_table"] == INTER
        assert r.details["intermediate_version"] == 3
        assert r.details["intermediate_rows"] == 9
        assert r.details["use_intermediate"] is True

    def test_staging_applies_filter_once(self):
        p, log = _dml_provider()
        p._replicate_table("s", _dml(use_intermediate=True, filter_expression="a > 1"))
        stage = [q for q in log if q.startswith("CREATE OR REPLACE")][0]
        assert stage.endswith(f"FROM {SRC} WHERE (a > 1\n)")

    def test_source_intermediate_replays_without_reading_share(self):
        p, log = _dml_provider(missing=())
        [r] = p._replicate_table("s", _dml(source="intermediate"))
        assert r.status == "success"
        assert not any(SRC in q for q in log)
        assert not any(q.startswith("CREATE OR REPLACE") for q in log)
        assert _dml_statements(log)[-1] == (
            f"INSERT INTO {TGT} (`a`, `b`) SELECT `a`, `b` FROM {INTER}"
        )
        assert r.details["source"] == "intermediate"
        assert r.details["intermediate_version"] == 3

    def test_replay_without_existing_intermediate_fails_before_dml(self):
        p, log = _dml_provider(missing=(INTER,))
        [r] = p._replicate_table("s", _dml(source="intermediate"))
        assert r.status == "failed"
        assert r.details["phase"] == "precheck"
        assert "does not exist" in r.error_message
        assert _dml_statements(log) == []

    def test_replay_requires_intermediate_catalog(self):
        p, log = _dml_provider()
        cfg = table_config(
            streaming_table_replication_mode="dml",
            streaming_table_dml={"source": "intermediate"},
        )
        [r] = p._replicate_table("s", cfg)
        assert r.status == "failed"
        assert "requires intermediate_catalog" in r.error_message
        assert _dml_statements(log) == []

    def test_use_intermediate_requires_intermediate_catalog(self):
        p, log = _dml_provider()
        cfg = table_config(
            streaming_table_replication_mode="dml",
            streaming_table_dml={"use_intermediate": True},
        )
        [r] = p._replicate_table("s", cfg)
        assert r.status == "failed"
        assert "use_intermediate requires intermediate_catalog" in r.error_message
        assert _dml_statements(log) == []

    def test_stage_failure_stops_before_dml(self):
        p, log = _dml_provider(
            fail=lambda s, _log: s.startswith("CREATE OR REPLACE"),
        )
        [r] = p._replicate_table("s", _dml(max_attempts=1, use_intermediate=True))
        assert r.status == "failed"
        assert "Staging into" in r.error_message
        assert not any(q.startswith(("DELETE", "INSERT")) for q in log)


# ---------- pre-checks: nothing may run before they pass ----------


class TestPreChecks:
    def _assert_precheck_failure(self, p, log, message):
        [r] = p._replicate_table("s", _dml())
        assert r.status == "failed"
        assert r.details["phase"] == "precheck"
        assert message in r.error_message
        assert _dml_statements(log) == []
        return r

    def test_target_missing(self):
        p, log = _dml_provider(missing=(TGT,))
        self._assert_precheck_failure(p, log, "must exist as a streaming table")

    def test_target_is_not_a_streaming_table(self):
        p, log = _dml_provider(target_type="MATERIALIZED_VIEW")
        self._assert_precheck_failure(
            p, log, "is MATERIALIZED_VIEW, not a streaming table"
        )

    def test_column_mismatch_fails_even_without_enforce_schema(self):
        p, log = _dml_provider(tgt_cols=("a", "c"))
        cfg = table_config(streaming_table_replication_mode="dml", enforce_schema=False)
        [r] = p._replicate_table("s", cfg)
        assert r.status == "failed"
        assert r.details["phase"] == "precheck"
        assert "Column mismatch" in r.error_message
        assert _dml_statements(log) == []

    def test_unreadable_source(self):
        p, log = _dml_provider(
            fail=lambda s, _log: s == f"SELECT * FROM {SRC} LIMIT 0",
        )
        self._assert_precheck_failure(p, log, f"{SRC} is not readable")

    def test_filter_invalid_on_source(self):
        p, log = _dml_provider(
            fail=lambda s, _log: s.startswith(f"SELECT * FROM {SRC} WHERE"),
        )
        cfg = _dml(filter_expression="nope = 1")
        [r] = p._replicate_table("s", cfg)
        assert r.status == "failed"
        assert "filter_expression is not valid on" in r.error_message
        assert _dml_statements(log) == []

    def test_filter_invalid_on_target(self):
        p, log = _dml_provider(
            fail=lambda s, _log: s.startswith(f"SELECT * FROM {TGT} WHERE"),
        )
        [r] = p._replicate_table("s", _dml(filter_expression="nope = 1"))
        assert r.status == "failed"
        assert r.details["phase"] == "precheck"
        assert f"filter_expression is not valid on {TGT}" in r.error_message
        assert _dml_statements(log) == []

    def test_unexpected_error_is_failed_result_not_raised(self):
        p, log = _dml_provider()
        p.spark.catalog.tableExists.side_effect = RuntimeError("catalog down")
        [r] = p._replicate_table("s", _dml())
        assert r.status == "failed"
        assert "catalog down" in r.error_message
        assert _dml_statements(log) == []


# ---------- failures during DML ----------


class TestDmlFailures:
    def test_delete_retried_as_a_unit(self):
        calls = {"n": 0}

        def fail(statement, _log):
            if statement.startswith("DELETE"):
                calls["n"] += 1
                return calls["n"] == 1
            return False

        p, log = _dml_provider(fail=fail)
        [r] = p._replicate_table("s", _dml())
        assert r.status == "success"
        assert r.attempt_number == 2
        # DELETE was retried, then INSERT ran exactly once.
        assert [q for q in _dml_statements(log) if q.startswith("DELETE")] == [
            f"DELETE FROM {TGT}",
            f"DELETE FROM {TGT}",
        ]
        assert [q for q in _dml_statements(log) if q.startswith("INSERT")] == [
            f"INSERT INTO {TGT} (`a`, `b`) SELECT `a`, `b` FROM {SRC}",
        ]

    def test_insert_failure_is_failed_in_dml_phase(self):
        p, _ = _dml_provider(fail=lambda s, _log: s.startswith("INSERT"))
        [r] = p._replicate_table("s", _dml())
        assert r.status == "failed"
        assert r.details["phase"] == "dml"
        assert "DML replication failed after 2 attempts" in r.error_message
        assert r.attempt_number == 2


class TestIdentityGuard:
    def test_generated_always_identity_blocks_before_delete(self):
        # DELETE commits before INSERT, so a rejected INSERT would empty the target.
        p, log = _dml_provider(identity_columns=("id",))
        [r] = p._replicate_table("s", _dml())
        assert r.status == "failed"
        assert r.details["phase"] == "precheck"
        assert "identity column(s) ['id']" in r.error_message
        assert _dml_statements(log) == []

    def test_intermediate_table_recorded_only_when_used(self):
        p, _ = _dml_provider()
        [r] = p._replicate_table("s", _dml())
        assert r.details["intermediate_table"] is None
        assert r.details["intermediate_catalog"] == "inter"


# ---------- review hardening ----------


class TestTypeAndNullabilityPrecheck:
    def test_type_mismatch_fails_before_delete(self):
        p, log = _dml_provider(
            src_meta=[
                {"name": "a", "type": "bigint", "nullable": True},
                {"name": "b", "type": "decimal(10,2)", "nullable": True},
            ],
            tgt_meta=[
                {"name": "a", "type": "bigint", "nullable": True},
                {"name": "b", "type": "string", "nullable": True},
            ],
        )
        [r] = p._replicate_table("s", _dml())
        assert r.status == "failed"
        assert r.details["phase"] == "precheck"
        assert "decimal(10,2)" in r.error_message
        assert _dml_statements(log) == []

    def test_nullable_source_into_not_null_target_fails(self):
        p, log = _dml_provider(
            tgt_meta=[
                {"name": "a", "type": "bigint", "nullable": False},
                {"name": "b", "type": "bigint", "nullable": True},
            ],
        )
        [r] = p._replicate_table("s", _dml())
        assert r.status == "failed" and "NOT NULL" in r.error_message
        assert _dml_statements(log) == []


class TestEmptySourceGuard:
    def test_empty_shared_source_refused_before_delete(self):
        p, log = _dml_provider(source_empty=True)
        [r] = p._replicate_table("s", _dml())
        assert r.status == "failed"
        assert r.details["phase"] == "precheck"
        assert "is empty" in r.error_message and "allow_empty_source" in r.error_message
        assert _dml_statements(log) == []

    def test_allow_empty_source_permits_full_replace_to_empty(self):
        p, log = _dml_provider(source_empty=True)
        [r] = p._replicate_table("s", _dml(allow_empty_source=True))
        assert r.status == "success"
        assert f"DELETE FROM {TGT}" in _dml_statements(log)

    def test_filtered_replace_not_subject_to_empty_guard(self):
        # A filter can legitimately select nothing; only full replaces are guarded.
        p, log = _dml_provider(source_empty=True)
        [r] = p._replicate_table("s", _dml(filter_expression="a > 1"))
        assert r.status == "success"
        assert not any(q.startswith("SELECT 1 FROM") for q in log)

    def test_staged_empty_source_refused_before_stage_overwrites_copy(self):
        p, log = _dml_provider(source_empty=True)
        [r] = p._replicate_table("s", _dml(use_intermediate=True))
        assert r.status == "failed"
        assert not any(q.startswith("CREATE OR REPLACE") for q in log)
        assert _dml_statements(log) == []


class TestFailureAfterDelete:
    def test_insert_failure_reports_possibly_missing_rows(self):
        p, log = _dml_provider(fail=lambda s, _log: s.startswith("INSERT"))
        [r] = p._replicate_table("s", _dml())
        assert r.status == "failed"
        assert r.details["delete_committed"] is True
        assert r.details["deleted_rows"] == 3
        assert "may be missing" in r.error_message
        assert "may be missing" in r.details["target_state"]

    def test_failure_before_delete_is_not_flagged(self):
        p, _ = _dml_provider(fail=lambda s, _log: s.startswith("DELETE"))
        [r] = p._replicate_table("s", _dml(max_attempts=1))
        assert r.status == "failed"
        assert r.details["delete_committed"] is False
        assert "may be missing" not in r.error_message

    def test_insert_only_run_is_never_retried(self):
        # A committed INSERT whose client-side collect() raises must not be re-inserted.
        p, log = _dml_provider(fail=lambda s, _log: s.startswith("INSERT"))
        [r] = p._replicate_table("s", _dml(max_attempts=3, delete_before_insert=False))
        assert r.status == "failed"
        assert r.attempt_number == 1 and r.max_attempts == 1
        assert len([q for q in log if q.startswith("INSERT")]) == 1


class TestCommitReadsAreBestEffort:
    def test_commit_lookup_failure_does_not_fail_committed_run(self):
        p, log = _dml_provider(commit_error="history unavailable")
        [r] = p._replicate_table("s", _dml())
        assert r.status == "success"
        assert r.details["target_version"] is None
        assert r.details["target_operation"] is None


class TestReplayRoutesBeforeSharedChecks:
    def test_replay_succeeds_when_shared_source_is_gone(self):
        p, log = _dml_provider(missing=(SRC,))
        [r] = p._replicate_table("s", _dml(source="intermediate"))
        assert r.status == "success"
        assert not any(SRC in q for q in log)
        shared_type_checks = [
            c for c in p.db_ops.get_table_type.call_args_list if c.args[0] == SRC
        ]
        assert shared_type_checks == []
        assert p.db_ops.get_table_fields.call_args_list
        assert all(c.args[0] != SRC for c in p.db_ops.get_table_fields.call_args_list)


class TestReplayTableDiscovery:
    """Table discovery must not probe the shared catalog for a replayed table."""

    def test_replay_table_skips_shared_type_filter(self):
        from data_replication.config.models import (
            ConcurrencyConfig,
            SchemaConfig,
            TableType,
        )

        p, _ = _dml_provider(missing=(SRC,))
        p.processed_objects, p.completed_objects, p.shared_tables = [], [], []
        p.catalog_name = "tgt"
        p.db_ops.filter_tables_by_type.side_effect = AssertionError(
            "shared catalog probed"
        )
        schema = SchemaConfig(
            schema_name="s",
            table_types=[TableType.STREAMING_TABLE],
            concurrency=ConcurrencyConfig(),
        )
        tables = p._get_tables(schema, [_dml(source="intermediate")])
        assert [t.table_name for t in tables] == ["t"]
        p.db_ops.filter_tables_by_type.assert_not_called()

    def test_shared_table_still_type_filtered(self):
        from data_replication.config.models import (
            ConcurrencyConfig,
            SchemaConfig,
            TableType,
        )

        p, _ = _dml_provider()
        p.processed_objects, p.completed_objects, p.shared_tables = [], [], []
        p.catalog_name = "tgt"
        p.db_ops.filter_tables_by_type.side_effect = lambda c, s, names, types, *a: (
            names
        )
        schema = SchemaConfig(
            schema_name="s",
            table_types=[TableType.STREAMING_TABLE],
            concurrency=ConcurrencyConfig(),
        )
        p._get_tables(schema, [_dml()])
        p.db_ops.filter_tables_by_type.assert_called_once()


class TestReviewRoundTwo:
    """Replay routing, discovery, DELETE outcome, staged guard and replay nullability."""

    def test_managed_target_under_inherited_replay_is_not_routed_to_dml(self):
        # Inherited source: intermediate must not fail a managed table; it is cloned.
        p, log = _dml_provider(source_type="MANAGED", target_type="MANAGED")
        dml_path = MagicMock(return_value=[])
        p._replicate_streaming_table_dml = dml_path
        p._replicate_table("s", _dml(source="intermediate"))
        dml_path.assert_not_called()
        assert any("DEEP CLONE" in q for q in log)

    def test_replay_of_non_streaming_target_needs_visible_source(self):
        from data_replication.exceptions import TableNotFoundError

        p, _ = _dml_provider(missing=(SRC,), target_type="MANAGED")
        p.processed_objects, p.completed_objects, p.shared_tables = [], [], []
        p.catalog_name = "src"
        p.catalog_config.catalog_name = "tgt"
        from data_replication.config.models import SchemaConfig, TableType

        schema = SchemaConfig(schema_name="s", table_types=[TableType.MANAGED])
        with pytest.raises(TableNotFoundError, match="not visible"):
            p._get_tables(schema, [_dml(source="intermediate")])

    def test_processed_replay_table_is_not_run_twice(self):
        from data_replication.config.models import SchemaConfig, TableType

        p, _ = _dml_provider()
        p.processed_objects, p.completed_objects, p.shared_tables = ["s.t"], [], []
        p.catalog_name = "src"
        p.catalog_config.catalog_name = "tgt"
        schema = SchemaConfig(schema_name="s", table_types=[TableType.STREAMING_TABLE])
        assert p._get_tables(schema, [_dml(source="intermediate")]) == []

    def test_metadata_run_keeps_base_discovery(self):
        from data_replication.config.models import (
            ConcurrencyConfig,
            SchemaConfig,
            TableType,
            UCObjectType,
        )

        p, _ = _dml_provider()
        p.catalog_config.uc_object_types = [UCObjectType.TABLE]
        p.processed_objects, p.completed_objects, p.shared_tables = [], [], []
        p.catalog_name = "src"
        p.catalog_config.catalog_name = "tgt"
        p.db_ops.filter_tables_by_type.return_value = []
        schema = SchemaConfig(
            schema_name="s",
            table_types=[TableType.STREAMING_TABLE],
            concurrency=ConcurrencyConfig(),
        )
        p._get_tables(schema, [_dml(source="intermediate")])
        p.db_ops.filter_tables_by_type.assert_called_once()

    def test_replay_schema_kept_when_shared_catalog_is_missing(self):
        from data_replication.config.models import (
            ReplicationConfig,
            SchemaConfig,
            StreamingTableDmlConfig,
        )

        p, _ = _dml_provider()
        p.catalog_name = "src"
        p.catalog_config.target_schemas = [
            SchemaConfig(
                schema_name="s",
                replication_config=ReplicationConfig(
                    streaming_table_replication_mode="dml",
                    streaming_table_dml=StreamingTableDmlConfig(source="intermediate"),
                ),
            )
        ]
        p.spark.catalog.databaseExists.return_value = False
        p.db_ops.refresh_schema_metadata.return_value = False
        assert [s.schema_name for s in p._get_schemas()] == ["s"]

    def test_shared_schema_still_dropped_when_shared_catalog_is_missing(self):
        from data_replication.config.models import SchemaConfig

        p, _ = _dml_provider()
        p.catalog_name = "src"
        p.catalog_config.target_schemas = [SchemaConfig(schema_name="s")]
        p.spark.catalog.databaseExists.return_value = False
        p.db_ops.refresh_schema_metadata.return_value = False
        assert p._get_schemas() == []

    def test_delete_raising_after_commit_is_recorded_as_committed(self):
        p, _ = _dml_provider(fail=lambda s, _log: s.startswith("DELETE"))
        p.db_ops.get_latest_commit.side_effect = [{"version": 12}, {"version": 13}]
        [r] = p._replicate_table("s", _dml(max_attempts=1))
        assert r.status == "failed"
        assert r.details["delete_committed"] is True
        assert "may be missing" in r.details["target_state"]

    def test_delete_raising_without_commit_is_recorded_as_not_committed(self):
        p, _ = _dml_provider(fail=lambda s, _log: s.startswith("DELETE"))
        p.db_ops.get_latest_commit.side_effect = [{"version": 12}, {"version": 12}]
        [r] = p._replicate_table("s", _dml(max_attempts=1))
        assert r.details["delete_committed"] is False
        assert "target_state" not in r.details

    def test_delete_raising_with_unreadable_history_is_unknown(self):
        p, _ = _dml_provider(fail=lambda s, _log: s.startswith("DELETE"))
        p.db_ops.get_latest_commit.side_effect = [
            {"version": 12},
            RuntimeError("history unavailable"),
        ]
        [r] = p._replicate_table("s", _dml(max_attempts=1))
        assert r.details["delete_committed"] == "unknown"
        assert "could not be verified" in r.details["target_state"]
        assert "may be missing" in r.error_message

    def test_staged_copy_empty_refused_before_delete(self):
        p, log = _dml_provider(inter_empty=True)
        [r] = p._replicate_table("s", _dml(use_intermediate=True))
        assert r.status == "failed"
        assert "is empty" in r.error_message
        assert not any(q.startswith(("DELETE FROM", "INSERT INTO")) for q in log)
        assert any(q.startswith("CREATE OR REPLACE") for q in log)

    def test_replay_accepts_nullable_intermediate_for_not_null_target(self):
        # CTAS drops NOT NULL, so the staged copy is nullable; staging already checked
        # the NOT NULL source, so the replay must not refuse on nullability.
        nullable = [
            {"name": "a", "type": "bigint", "nullable": True},
            {"name": "b", "type": "bigint", "nullable": True},
        ]
        not_null = [
            {"name": "a", "type": "bigint", "nullable": False},
            {"name": "b", "type": "bigint", "nullable": True},
        ]
        p, log = _dml_provider(src_meta=nullable, tgt_meta=not_null)
        [r] = p._replicate_table("s", _dml(source="intermediate"))
        assert r.status == "success"
        assert f"DELETE FROM {TGT}" in _dml_statements(log)

    def test_shared_source_nullable_into_not_null_target_still_refused(self):
        nullable = [
            {"name": "a", "type": "bigint", "nullable": True},
            {"name": "b", "type": "bigint", "nullable": True},
        ]
        not_null = [
            {"name": "a", "type": "bigint", "nullable": False},
            {"name": "b", "type": "bigint", "nullable": True},
        ]
        p, log = _dml_provider(src_meta=nullable, tgt_meta=not_null)
        [r] = p._replicate_table("s", _dml())
        assert r.status == "failed"
        assert _dml_statements(log) == []


class TestEffectiveConfigInheritance:
    def test_catalog_level_replay_reaches_table_config(self):
        from data_replication.config.models import (
            ReplicationConfig,
            SchemaConfig,
            StreamingTableDmlConfig,
            TableConfig,
        )

        p = make_provider(
            replication_config=ReplicationConfig(
                enabled=True,
                source_catalog="src",
                streaming_table_replication_mode="dml",
                intermediate_catalog="inter",
                streaming_table_dml=StreamingTableDmlConfig(source="intermediate"),
            )
        )
        cfg = p._effective_replication_config(
            SchemaConfig(schema_name="s"), TableConfig(table_name="t")
        )
        assert p._replays_from_intermediate(cfg)
