# SPDX-License-Identifier: AGPL-3.0-only
"""Shared offline fixtures; never substitute wall time for a synthetic clock."""

from datetime import datetime
import os

import pytest


@pytest.fixture
def fixed_provider_clock(monkeypatch):
    from kapa_runtime.adapters import molit_rtms

    stamp = datetime.fromisoformat("2026-11-12T12:00:00+09:00")

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return stamp.astimezone(tz) if tz else stamp.replace(tzinfo=None)

    monkeypatch.setattr(molit_rtms, "datetime", FrozenDatetime)


def pytest_collection_modifyitems(config, items):
    """Partition the Windows CI suite; new modules default to core, never omitted."""
    shard = os.environ.get("KAPA_CI_SHARD", "all")
    if shard == "all":
        return
    if shard not in {"layout", "accumulation", "verification", "core"}:
        raise pytest.UsageError(f"Unknown CI shard: {shard}")

    def group(item):
        name = item.path.stem
        if name.startswith("test_layout_s"):
            return "layout"
        if name.startswith(
            (
                "test_state",
                "test_daily_state",
                "test_accumulation",
                "test_bootstrap",
                "test_batch_publish",
            )
        ):
            return "accumulation"
        if name.startswith("test_verification"):
            return "verification"
        return "core"

    selected, other = [], []
    for item in items:
        (selected if group(item) == shard else other).append(item)
    config.hook.pytest_deselected(items=other)
    items[:] = selected
