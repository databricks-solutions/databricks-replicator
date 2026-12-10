"""Tests for tag policy replication, following the external-location pattern."""

from __future__ import annotations

import logging
from unittest.mock import MagicMock

import pytest
from databricks.sdk.service.tags import TagPolicy, Value

from data_replication.config.models import (
    TagPolicyConfig,
    UCObjectType,
)
from data_replication.constants import (
    DICT_FOR_CREATION_TAG_POLICY,
    DICT_FOR_UPDATE_TAG_POLICY,
)
from data_replication.databricks_operations import DatabricksOperations
from data_replication.providers.provider_factory import (
    ProviderFactory,
    _plan_tag_policy_update,
)

# ---------- Constants contract ----------


def test_creation_and_update_dict_keys():
    assert set(DICT_FOR_CREATION_TAG_POLICY) == {"tag_key", "description", "values"}
    assert set(DICT_FOR_UPDATE_TAG_POLICY) == {"tag_key", "description", "values"}


# ---------- TagPolicyConfig ----------


class TestTagPolicyConfig:
    def test_defaults(self):
        cfg = TagPolicyConfig()
        assert cfg.tag_policies is None

    def test_list_of_keys(self):
        cfg = TagPolicyConfig(tag_policies=["cost_center", "environment"])
        assert cfg.tag_policies == ["cost_center", "environment"]

    def test_extra_forbidden(self):
        with pytest.raises(Exception):
            TagPolicyConfig(bogus="no")

    def test_overwrite_tag_policies_defaults_false(self):
        assert TagPolicyConfig().overwrite_tag_policies is False
        assert (
            TagPolicyConfig(overwrite_tag_policies=True).overwrite_tag_policies is True
        )


# ---------- UCObjectType enum ----------


def test_uc_object_type_includes_tag_policy():
    assert UCObjectType.TAG_POLICY.value == "tag_policy"


# ---------- DatabricksOperations tag policy wrappers ----------


@pytest.fixture
def wc_ops():
    wc = MagicMock()
    return DatabricksOperations(spark=None, workspace_client=wc), wc


class TestTagPolicyWrappers:
    @pytest.mark.parametrize(
        "method,args",
        [
            ("list_tag_policies", ()),
            ("get_tag_policy", ("k",)),
            ("create_tag_policy", ({"tag_key": "k"},)),
            ("update_tag_policy", ({"tag_key": "k"},)),
        ],
    )
    def test_requires_workspace_client(self, method, args):
        ops = DatabricksOperations(spark=None, workspace_client=None)
        with pytest.raises(Exception, match="WorkspaceClient is required"):
            getattr(ops, method)(*args)

    def test_list_delegates_and_returns_list(self, wc_ops):
        ops, wc = wc_ops
        wc.tag_policies.list_tag_policies.return_value = iter(["a", "b"])
        assert ops.list_tag_policies() == ["a", "b"]

    def test_get_delegates(self, wc_ops):
        ops, wc = wc_ops
        tp = TagPolicy(tag_key="k")
        wc.tag_policies.get_tag_policy.return_value = tp
        assert ops.get_tag_policy("k") is tp
        wc.tag_policies.get_tag_policy.assert_called_once_with("k")

    def test_create_builds_tag_policy_object(self, wc_ops):
        ops, wc = wc_ops
        wc.tag_policies.create_tag_policy.return_value = TagPolicy(tag_key="k")
        ops.create_tag_policy(
            {
                "tag_key": "k",
                "description": "d",
                "values": [{"name": "low"}, Value(name="high")],
            }
        )
        call_kwargs = wc.tag_policies.create_tag_policy.call_args.kwargs
        tp = call_kwargs["tag_policy"]
        assert isinstance(tp, TagPolicy)
        assert tp.tag_key == "k"
        assert tp.description == "d"
        assert all(isinstance(v, Value) for v in tp.values)
        assert [v.name for v in tp.values] == ["low", "high"]

    def test_create_handles_none_values(self, wc_ops):
        ops, wc = wc_ops
        wc.tag_policies.create_tag_policy.return_value = TagPolicy(tag_key="k")
        ops.create_tag_policy({"tag_key": "k", "description": None, "values": None})
        tp = wc.tag_policies.create_tag_policy.call_args.kwargs["tag_policy"]
        assert tp.values is None

    def test_update_passes_mask(self, wc_ops):
        ops, wc = wc_ops
        wc.tag_policies.update_tag_policy.return_value = TagPolicy(tag_key="k")
        ops.update_tag_policy({"tag_key": "k", "description": "new"})
        call_kwargs = wc.tag_policies.update_tag_policy.call_args.kwargs
        assert call_kwargs["tag_key"] == "k"
        assert call_kwargs["update_mask"] == "description,values"

    def test_update_allows_custom_mask(self, wc_ops):
        ops, wc = wc_ops
        wc.tag_policies.update_tag_policy.return_value = TagPolicy(tag_key="k")
        ops.update_tag_policy(
            {"tag_key": "k", "description": "new"}, update_mask="description"
        )
        assert (
            wc.tag_policies.update_tag_policy.call_args.kwargs["update_mask"]
            == "description"
        )

    def test_create_wraps_errors(self, wc_ops):
        ops, wc = wc_ops
        wc.tag_policies.create_tag_policy.side_effect = RuntimeError("x")
        with pytest.raises(Exception, match="Failed to create tag policy"):
            ops.create_tag_policy({"tag_key": "k"})


# ---------- provider_factory._replicate_tag_policies ----------


def _make_source_policy(tag_key="cost_center", description="Cost", values=None):
    tp = TagPolicy(
        tag_key=tag_key,
        description=description,
        values=values or [Value(name="engineering"), Value(name="ops")],
    )
    return tp


@pytest.fixture
def factory_instance():
    def _build(*, tag_policies_cfg=None, source_list=None):
        source_ops = MagicMock()
        target_ops = MagicMock()

        cfg = MagicMock()
        cfg.tag_policy_config = tag_policies_cfg
        if source_list is not None:
            source_ops.list_tag_policies.return_value = source_list

        instance = ProviderFactory.__new__(ProviderFactory)
        instance.config = cfg
        instance.source_db_ops = source_ops
        instance.target_db_ops = target_ops
        instance.logger = logging.getLogger("test.tag_policy")
        instance.audit_logger = MagicMock()
        instance.run_id = "test-run"
        instance.completed_run_results = []
        return instance, source_ops, target_ops

    return _build


class TestReplicateTagPolicies:
    def test_creates_when_missing_on_target(self, factory_instance):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(tag_policies=["cost_center"]),
        )
        src.get_tag_policy.return_value = _make_source_policy()
        tgt.get_tag_policy.side_effect = Exception("not found")
        tgt.create_tag_policy.return_value = _make_source_policy()

        results = inst._replicate_tag_policies()

        assert len(results) == 1
        assert results[0].status == "success"
        assert results[0].object_type == "tag_policy"
        assert results[0].object_name == "cost_center"
        assert results[0].details["policy_existed"] is False

        tgt.create_tag_policy.assert_called_once()
        create_dict = tgt.create_tag_policy.call_args.args[0]
        assert create_dict["tag_key"] == "cost_center"
        assert create_dict["description"] == "Cost"
        assert create_dict["values"] is not None
        tgt.update_tag_policy.assert_not_called()

    def test_updates_when_differs_on_target(self, factory_instance):
        source_tp = _make_source_policy(description="updated")
        target_tp = _make_source_policy(description="old")

        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(
                tag_policies=["cost_center"], overwrite_tag_policies=True
            ),
        )
        src.get_tag_policy.return_value = source_tp
        tgt.get_tag_policy.return_value = target_tp

        results = inst._replicate_tag_policies()

        assert results[0].status == "success"
        assert results[0].details["policy_existed"] is True
        tgt.update_tag_policy.assert_called_once()
        tgt.create_tag_policy.assert_not_called()

    def test_skips_update_when_already_matches(self, factory_instance):
        source_tp = _make_source_policy()
        # Build a target with identical fields
        target_tp = _make_source_policy()

        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(tag_policies=["cost_center"]),
        )
        src.get_tag_policy.return_value = source_tp
        tgt.get_tag_policy.return_value = target_tp

        results = inst._replicate_tag_policies()
        assert results[0].status == "success"
        tgt.update_tag_policy.assert_not_called()
        tgt.create_tag_policy.assert_not_called()

    def test_discovers_from_source_when_config_omits_list(self, factory_instance):
        source_tp1 = _make_source_policy(tag_key="a")
        source_tp2 = _make_source_policy(tag_key="b")
        inst, src, tgt = factory_instance(
            tag_policies_cfg=None,
            source_list=[source_tp1, source_tp2],
        )
        # Return each policy when asked
        src.get_tag_policy.side_effect = lambda k: (
            source_tp1 if k == "a" else source_tp2
        )
        tgt.get_tag_policy.side_effect = Exception("not found")
        tgt.create_tag_policy.return_value = source_tp1

        results = inst._replicate_tag_policies()
        assert [r.object_name for r in results] == ["a", "b"]
        assert all(r.status == "success" for r in results)

    def test_records_failure_per_policy(self, factory_instance):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(tag_policies=["cost_center"]),
        )
        src.get_tag_policy.side_effect = RuntimeError("source boom")

        results = inst._replicate_tag_policies()
        assert results[0].status == "failed"
        assert "source boom" in results[0].error_message


# ---------- DatabricksOperations.get_tag_policy_assigned_values ----------


class TestGetTagPolicyAssignedValues:
    def test_queries_every_tag_table_for_the_key(self):
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = [("staging",), (None,), ("prod",)]
        ops = DatabricksOperations(spark=spark, workspace_client=MagicMock())

        assert ops.get_tag_policy_assigned_values("i71_env") == {"staging", "prod"}

        sql = spark.sql.call_args.args[0]
        for table in (
            "catalog_tags",
            "schema_tags",
            "table_tags",
            "volume_tags",
            "column_tags",
        ):
            assert f"system.information_schema.{table}" in sql
        assert sql.count("tag_name = 'i71_env'") == 5

    @pytest.mark.parametrize(
        "key,literal",
        [
            ("o'brien", r"'o\'brien'"),
            ("a\\b", r"'a\\b'"),
            ("a\\b'c", r"'a\\b\'c'"),
            ("x'); DROP TABLE t; --", r"'x\'); DROP TABLE t; --'"),
        ],
    )
    def test_key_is_rendered_as_escaped_literal(self, key, literal):
        # Databricks SQL reads '' as two adjacent literals, so quotes must be
        # backslash-escaped (sql_utils.quote_string) for the lookup to match.
        spark = MagicMock()
        spark.sql.return_value.collect.return_value = []
        ops = DatabricksOperations(spark=spark, workspace_client=MagicMock())

        assert ops.get_tag_policy_assigned_values(key) == set()
        sql = spark.sql.call_args.args[0]
        assert sql.count(f"tag_name = {literal}") == 5
        assert "''" not in sql


# ---------- _plan_tag_policy_update (pure merge logic) ----------


def _plan(
    *,
    src_desc="d",
    src=("dev", "prod"),
    tgt_desc="d",
    tgt=("prod", "staging"),
    overwrite=False,
    assigned=(),
    lookup=None,
):
    return _plan_tag_policy_update(
        source_description=src_desc,
        source_values=list(src),
        target_description=tgt_desc,
        target_values=list(tgt),
        overwrite=overwrite,
        get_assigned_values=lookup or (lambda: set(assigned)),
    )


class TestPlanTagPolicyUpdate:
    def test_add_only_adds_missing_and_never_removes(self):
        p = _plan()
        assert p.new_values == ["prod", "staging", "dev"]
        assert p.added == ["dev"]
        assert p.removed == []
        assert p.kept == ["staging"]
        assert p.update_mask == "values"

    def test_add_only_noop_when_source_is_subset(self):
        p = _plan(src=("prod",))
        assert p.new_values == ["prod", "staging"]
        assert p.update_mask is None

    def test_add_only_sets_description_when_target_empty(self):
        p = _plan(tgt_desc=None)
        assert p.new_description == "d"
        assert p.update_mask == "description,values"

    def test_add_only_keeps_nonempty_target_description(self):
        p = _plan(tgt_desc="owned by team x")
        assert p.new_description is None
        assert p.update_mask == "values"

    def test_add_only_never_consults_assignments(self):
        calls = []

        def lookup():
            calls.append(1)
            return set()

        p = _plan(lookup=lookup)
        assert calls == []
        assert p.in_use_check == "not_needed"

    def test_overwrite_removes_unassigned_target_only_values(self):
        p = _plan(overwrite=True)
        assert p.new_values == ["dev", "prod"]
        assert p.removed == ["staging"]
        assert p.kept == []
        assert p.in_use_check == "ok"
        assert p.update_mask == "values"

    def test_overwrite_protects_assigned_target_only_values(self):
        p = _plan(src=("prod",), overwrite=True, assigned=("staging",))
        assert p.new_values == ["prod", "staging"]
        assert p.removed == []
        assert p.kept == ["staging"]
        assert p.update_mask is None

    def test_overwrite_lookup_failure_fails_closed(self):
        def boom():
            raise RuntimeError("no access to information_schema")

        p = _plan(overwrite=True, lookup=boom)
        assert p.removed == []
        assert p.new_values == ["dev", "prod", "staging"]
        assert p.in_use_check == "failed"
        assert "no access" in p.in_use_error

    def test_overwrite_replaces_nonempty_description(self):
        p = _plan(overwrite=True, tgt_desc="old", src=("dev", "prod", "staging"))
        assert p.new_description == "d"
        assert "description" in p.update_mask.split(",")

    def test_overwrite_identical_policy_is_noop(self):
        p = _plan(overwrite=True, src=("prod", "staging"))
        assert p.update_mask is None
        assert p.in_use_check == "not_needed"
        assert p.removed == []


class TestPlanNoValues:
    def test_add_only_empty_target_adds_and_flags(self):
        # A target policy with no allowed values rejects every assignment, so
        # add-only opens it to the source values (additive) and flags it.
        p = _plan(tgt=(), src=("dev", "prod"), tgt_desc="d")
        assert p.new_values == ["dev", "prod"]
        assert p.added == ["dev", "prod"]
        assert p.target_had_no_values is True
        assert p.update_mask == "values"
        assert any("allows no values" in w for w in p.warnings)

    def test_add_only_nonempty_target_is_not_flagged(self):
        assert _plan().target_had_no_values is False

    def test_overwrite_empty_source_keeps_assigned_values(self):
        # Clearing a value that is still assigned orphans the assignment, so
        # the assigned value stays and only unassigned target values go.
        p = _plan(src=(), tgt=("x", "y"), overwrite=True, assigned=("x",))
        assert p.new_values == ["x"]
        assert p.removed == ["y"]
        assert p.kept == ["x"]
        assert p.update_mask == "values"

    def test_overwrite_empty_source_clears_when_nothing_assigned(self):
        p = _plan(src=(), tgt=("x", "y"), overwrite=True, assigned=())
        assert p.new_values == []
        assert p.removed == ["x", "y"]
        assert p.update_mask == "values"

    def test_overwrite_both_empty_is_noop(self):
        p = _plan(src=(), tgt=(), overwrite=True, src_desc=None, tgt_desc=None)
        assert p.new_values == []
        assert p.update_mask is None
        assert p.in_use_check == "not_needed"

    def test_overwrite_empty_source_description_does_not_blank_target(self):
        p = _plan(
            overwrite=True, src_desc="", tgt_desc="old", src=("prod",), tgt=("prod",)
        )
        assert p.new_description is None
        assert p.update_mask is None


# ---------- _replicate_tag_policies merge behaviour ----------


def _tp(description, names, tag_key="i71_env"):
    values = None if names is None else [Value(name=n) for n in names]
    return TagPolicy(tag_key=tag_key, description=description, values=values)


class TestReplicateTagPolicyMerge:
    def _run(self, factory_instance, *, src_tp, tgt_tp, overwrite=False):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(
                tag_policies=["i71_env"], overwrite_tag_policies=overwrite
            ),
        )
        src.get_tag_policy.return_value = src_tp
        tgt.get_tag_policy.return_value = tgt_tp
        results = inst._replicate_tag_policies()
        assert len(results) == 1
        assert results[0].status == "success"
        return results[0], src, tgt

    def test_default_adds_missing_values_and_keeps_target_only(self, factory_instance):
        r, _, tgt = self._run(
            factory_instance,
            src_tp=_tp("d", ["dev", "prod"]),
            tgt_tp=_tp("d", ["prod", "staging"]),
        )
        tgt.update_tag_policy.assert_called_once()
        payload = tgt.update_tag_policy.call_args.args[0]
        assert [v["name"] for v in payload["values"]] == ["prod", "staging", "dev"]
        assert tgt.update_tag_policy.call_args.kwargs["update_mask"] == "values"
        tgt.create_tag_policy.assert_not_called()
        tgt.get_tag_policy_assigned_values.assert_not_called()

        assert r.details["mode"] == "add_only"
        assert r.details["values_before"] == ["prod", "staging"]
        assert r.details["values_after"] == ["prod", "staging", "dev"]
        assert r.details["values_added"] == ["dev"]
        assert r.details["values_removed"] == []
        assert r.details["values_kept_target_only"] == ["staging"]
        assert r.details["description_before"] == "d"
        assert r.details["description_after"] == "d"

    def test_default_rerun_after_merge_is_noop(self, factory_instance):
        r, _, tgt = self._run(
            factory_instance,
            src_tp=_tp("d", ["dev", "prod"]),
            tgt_tp=_tp("d", ["prod", "staging", "dev"]),
        )
        tgt.update_tag_policy.assert_not_called()
        assert r.details["values_after"] == ["prod", "staging", "dev"]

    def test_default_keeps_nonempty_target_description(self, factory_instance):
        r, _, tgt = self._run(
            factory_instance,
            src_tp=_tp("from source", ["prod"]),
            tgt_tp=_tp("owned by target", ["prod"]),
        )
        tgt.update_tag_policy.assert_not_called()
        assert r.details["description_after"] == "owned by target"

    def test_default_fills_empty_target_description(self, factory_instance):
        r, _, tgt = self._run(
            factory_instance,
            src_tp=_tp("from source", ["prod"]),
            tgt_tp=_tp(None, ["prod"]),
        )
        payload = tgt.update_tag_policy.call_args.args[0]
        assert payload["description"] == "from source"
        assert tgt.update_tag_policy.call_args.kwargs["update_mask"] == "description"
        assert r.details["description_after"] == "from source"

    def test_overwrite_removes_unassigned_value(self, factory_instance):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(
                tag_policies=["i71_env"], overwrite_tag_policies=True
            ),
        )
        src.get_tag_policy.return_value = _tp("d", ["dev", "prod"])
        tgt.get_tag_policy.return_value = _tp("d", ["prod", "staging"])
        tgt.get_tag_policy_assigned_values.return_value = set()

        [r] = inst._replicate_tag_policies()

        payload = tgt.update_tag_policy.call_args.args[0]
        assert [v["name"] for v in payload["values"]] == ["dev", "prod"]
        assert r.details["mode"] == "overwrite"
        assert r.details["values_removed"] == ["staging"]
        assert r.details["values_kept_in_use"] == []
        assert r.details["values_after"] == ["dev", "prod"]

    def test_overwrite_protects_value_assigned_on_target(self, factory_instance):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(
                tag_policies=["i71_env"], overwrite_tag_policies=True
            ),
        )
        src.get_tag_policy.return_value = _tp("d", ["dev", "prod"])
        tgt.get_tag_policy.return_value = _tp("d", ["prod", "staging"])
        tgt.get_tag_policy_assigned_values.return_value = {"staging"}

        [r] = inst._replicate_tag_policies()

        tgt.get_tag_policy_assigned_values.assert_called_once_with("i71_env")
        payload = tgt.update_tag_policy.call_args.args[0]
        assert [v["name"] for v in payload["values"]] == ["dev", "prod", "staging"]
        assert r.details["values_removed"] == []
        assert r.details["values_kept_in_use"] == ["staging"]
        assert r.details["values_after"] == ["dev", "prod", "staging"]

    def test_overwrite_assignment_check_failure_keeps_values_and_warns(
        self, factory_instance
    ):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(
                tag_policies=["i71_env"], overwrite_tag_policies=True
            ),
        )
        src.get_tag_policy.return_value = _tp("d", ["dev", "prod"])
        tgt.get_tag_policy.return_value = _tp("d", ["prod", "staging"])
        tgt.get_tag_policy_assigned_values.side_effect = RuntimeError("denied")

        [r] = inst._replicate_tag_policies()

        payload = tgt.update_tag_policy.call_args.args[0]
        assert "staging" in [v["name"] for v in payload["values"]]
        assert r.details["values_removed"] == []
        assert r.details["in_use_check"] == "failed"
        assert any("denied" in w for w in r.details["warnings"])

    def test_overwrite_replaces_description(self, factory_instance):
        r, _, tgt = self._run(
            factory_instance,
            src_tp=_tp("new", ["prod"]),
            tgt_tp=_tp("old", ["prod"]),
            overwrite=True,
        )
        payload = tgt.update_tag_policy.call_args.args[0]
        assert payload["description"] == "new"
        assert r.details["description_after"] == "new"

    def test_created_policy_records_values_after(self, factory_instance):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(tag_policies=["i71_new"]),
        )
        src.get_tag_policy.return_value = _tp("d", ["dev", "prod"], tag_key="i71_new")
        tgt.get_tag_policy.side_effect = Exception("not found")
        tgt.create_tag_policy.return_value = _tp("d", ["dev", "prod"])

        [r] = inst._replicate_tag_policies()

        tgt.create_tag_policy.assert_called_once()
        assert r.details["policy_existed"] is False
        assert r.details["mode"] == "create"
        assert r.details["values_after"] == ["dev", "prod"]
        assert r.details["values_before"] is None


class TestMergeWarnings:
    def test_in_use_failure_surfaces_as_error_message(self, factory_instance):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(
                tag_policies=["i71_env"], overwrite_tag_policies=True
            ),
        )
        src.get_tag_policy.return_value = _tp("d", ["dev", "prod"])
        tgt.get_tag_policy.return_value = _tp("d", ["prod", "staging"])
        tgt.get_tag_policy_assigned_values.side_effect = RuntimeError("denied")

        [r] = inst._replicate_tag_policies()

        assert r.status == "success"
        assert "denied" in r.error_message
        assert r.details["in_use_check"] == "failed"

    def test_clean_run_has_no_error_message(self, factory_instance):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(tag_policies=["i71_env"]),
        )
        src.get_tag_policy.return_value = _tp("d", ["prod"])
        tgt.get_tag_policy.return_value = _tp("d", ["prod"])

        [r] = inst._replicate_tag_policies()

        assert r.error_message is None

    def test_add_only_empty_target_records_flag_and_warning(self, factory_instance):
        inst, src, tgt = factory_instance(
            tag_policies_cfg=TagPolicyConfig(tag_policies=["i71_env"]),
        )
        src.get_tag_policy.return_value = _tp("d", ["dev", "prod"])
        tgt.get_tag_policy.return_value = _tp("d", None)

        [r] = inst._replicate_tag_policies()

        assert r.details["target_had_no_values"] is True
        assert r.details["values_after"] == ["dev", "prod"]
        assert "allows no values" in r.error_message
