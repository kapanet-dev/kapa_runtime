# SPDX-License-Identifier: AGPL-3.0-only
"""Per-stage Hub call, download and CPU counters for one S publication.

Measurement only: nothing here changes what is verified. Counters are kept in
memory for the invocation and returned in the publication result. Stages follow
the publish-speedup cost model:

A ``parent_baseline``  pinned parent verification/freeze (``_baseline``)
B ``preview_delta``    pre-journal delta planning per destination
C ``commit``           ``_replace_files`` and its CAS reconciliation
D ``adopt``            post-commit inventory proof of the destination commit
E ``verify``           full pinned ``verify`` of a destination commit (``checked``)

Work outside these stages (spool replay, tags, repair bookkeeping) is ``other``.
Counts are attributed to the innermost active stage only.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import os
import threading
import time

STAGES = (
    "A_parent_baseline",
    "B_preview_delta",
    "C_commit",
    "D_adopt",
    "E_verify",
    "other",
)
_METADATA = frozenset(
    {
        "get_paths_info",
        "list_repo_files",
        "list_repo_tree",
        "repo_info",
        "list_repo_commits",
        "list_repo_refs",
        "get_hf_file_metadata",
    }
)
_current = ContextVar("kapa_publish_meter", default=None)


def _empty():
    return dict(
        calls=0,
        metadata_calls=0,
        downloads=0,
        download_bytes=0,
        commits=0,
        logical_verifications=0,
        cpu_seconds=0.0,
    )


class Meter:
    def __init__(self):
        self.stages = {name: _empty() for name in STAGES}
        self._stack = ["other"]
        self._mark = time.process_time()
        # Fetch-only download workers count transfers from other threads.
        self._lock = threading.Lock()

    def _charge(self):
        now = time.process_time()
        self.stages[self._stack[-1]]["cpu_seconds"] += now - self._mark
        self._mark = now

    def call(self, name):
        with self._lock:
            counters = self.stages[self._stack[-1]]
            counters["calls"] += 1
            if name in _METADATA:
                counters["metadata_calls"] += 1
            elif name == "create_commit":
                counters["commits"] += 1

    def downloaded(self, size):
        with self._lock:
            counters = self.stages[self._stack[-1]]
            counters["downloads"] += 1
            counters["download_bytes"] += size

    def logical(self):
        self.stages[self._stack[-1]]["logical_verifications"] += 1

    def snapshot(self):
        self._charge()
        result = {
            name: dict(values, cpu_seconds=round(values["cpu_seconds"], 6))
            for name, values in self.stages.items()
        }
        total = _empty()
        for values in self.stages.values():
            for key in total:
                total[key] += values[key]
        total["cpu_seconds"] = round(total["cpu_seconds"], 6)
        result["total"] = total
        return result


@contextmanager
def metering():
    """Start a meter, or join the one already active in this context."""
    meter = _current.get()
    if meter is not None:
        yield meter
        return
    meter = Meter()
    token = _current.set(meter)
    try:
        yield meter
    finally:
        _current.reset(token)


def logical_verification():
    """Count one full S logical (row-level) verification in the active stage."""
    meter = _current.get()
    if meter is not None:
        meter.logical()


@contextmanager
def stage(name):
    meter = _current.get()
    if meter is None:
        yield
        return
    if name not in meter.stages:
        raise ValueError("Unknown publication stage")
    meter._charge()
    meter._stack.append(name)
    try:
        yield
    finally:
        meter._charge()
        meter._stack.pop()


class CountingApi:
    """Transparent Hub API proxy that counts calls while a meter is active."""

    def __init__(self, inner):
        object.__setattr__(self, "_inner", inner)

    def __getattr__(self, name):
        value = getattr(self._inner, name)
        if name.startswith("_") or not callable(value):
            return value

        def counted(*args, **kwargs):
            meter = _current.get()
            if meter is not None:
                meter.call(name)
            result = value(*args, **kwargs)
            if meter is not None and name == "hf_hub_download":
                try:
                    size = os.stat(result).st_size
                except (OSError, TypeError, ValueError):
                    size = 0
                meter.downloaded(size)
            return result

        return counted

    def __setattr__(self, name, value):
        setattr(self._inner, name, value)


def counted(writer):
    """Wrap a writer's API once; the writer's behaviour is otherwise unchanged."""
    if writer is not None and not isinstance(writer.api, CountingApi):
        writer.api = CountingApi(writer.api)
    return writer
