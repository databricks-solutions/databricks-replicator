"""Config validation for size-aware scheduling options on ConcurrencyConfig."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from data_replication.config.models import ConcurrencyConfig, SizeBucketConfig


def _buckets(*specs):
    return [SizeBucketConfig(**s) for s in specs]


VALID = [
    {"name": "S", "max_bytes": 100},
    {"name": "M", "max_bytes": 1000, "weight": 2},
    {"name": "XL", "weight": 4, "max_concurrent": 1},
]


class TestSizeAwareDefaults:
    def test_feature_is_off_by_default(self):
        c = ConcurrencyConfig()
        assert c.largest_first is False
        assert c.size_buckets is None
        assert c.skip_size_probe is False

    def test_valid_buckets_accepted(self):
        c = ConcurrencyConfig(largest_first=True, size_buckets=_buckets(*VALID))
        assert [b.name for b in c.size_buckets] == ["S", "M", "XL"]
        assert c.size_buckets[0].weight == 1
        assert c.size_buckets[0].max_concurrent is None


class TestSizeBucketValidation:
    def test_bucket_weight_above_max_workers_rejected(self):
        with pytest.raises(ValidationError, match="weight"):
            ConcurrencyConfig(
                max_workers=2,
                size_buckets=_buckets({"name": "XL", "weight": 3}),
            )

    def test_duplicate_names_rejected(self):
        with pytest.raises(ValidationError, match="unique"):
            ConcurrencyConfig(
                size_buckets=_buckets({"name": "S", "max_bytes": 1}, {"name": "S"})
            )

    def test_max_bytes_must_increase(self):
        with pytest.raises(ValidationError, match="increase"):
            ConcurrencyConfig(
                size_buckets=_buckets(
                    {"name": "A", "max_bytes": 100},
                    {"name": "B", "max_bytes": 100},
                    {"name": "C"},
                )
            )

    def test_only_last_bucket_may_omit_max_bytes(self):
        with pytest.raises(ValidationError, match="last"):
            ConcurrencyConfig(
                size_buckets=_buckets({"name": "A"}, {"name": "B", "max_bytes": 100})
            )

    def test_empty_bucket_list_rejected(self):
        with pytest.raises(ValidationError):
            ConcurrencyConfig(size_buckets=[])

    def test_bounds_on_weight_and_cap(self):
        with pytest.raises(ValidationError):
            SizeBucketConfig(name="x", weight=0)
        with pytest.raises(ValidationError):
            SizeBucketConfig(name="x", max_concurrent=0)
        with pytest.raises(ValidationError):
            SizeBucketConfig(name="x", max_bytes=0)

    def test_unknown_keys_rejected(self):
        with pytest.raises(ValidationError):
            SizeBucketConfig(name="x", cap=1)


class TestProbeTimeoutConfig:
    def test_default_probe_deadline_is_five_minutes(self):
        assert ConcurrencyConfig().size_probe_timeout_seconds == 300

    def test_probe_deadline_bounds(self):
        with pytest.raises(ValidationError):
            ConcurrencyConfig(size_probe_timeout_seconds=0)
