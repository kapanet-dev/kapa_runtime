# SPDX-License-Identifier: AGPL-3.0-only
"""Shared offline fixtures; never substitute wall time for a synthetic clock."""
from datetime import datetime

import pytest


@pytest.fixture
def fixed_provider_clock(monkeypatch):
    from kapa_runtime.adapters import molit_rtms
    stamp = datetime.fromisoformat('2026-11-12T12:00:00+09:00')
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return stamp.astimezone(tz) if tz else stamp.replace(tzinfo=None)
    monkeypatch.setattr(molit_rtms, 'datetime', FrozenDatetime)
