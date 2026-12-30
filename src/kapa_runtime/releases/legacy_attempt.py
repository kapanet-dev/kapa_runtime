# SPDX-License-Identifier: AGPL-3.0-only
"""Durable, single-use attempts for a separate frozen v2 recovery.

This module never transmits, promotes, activates or unlocks anything. A step
names the next operation to prepare, not permission to perform that operation.
The caller owns the recovery StateStore lock throughout preflight and send.
"""

from copy import deepcopy
import re

from . import file_payload as fp
from .batch import _inventory_key, _load, _save
from .hf import PublishError
from .legacy_intent import _PHASES, _reconcile_inventory


def _require(ok):
    if not ok:
        raise PublishError("Recovery attempt requires reconciliation")


def _dedicated(store, job):
    db = store._connection
    _require(store._lock_fd is not None and db.isolation_level is None)
    _require(not db.execute("SELECT 1 FROM releases LIMIT 1").fetchone())
    _require(not db.execute("SELECT 1 FROM public_promotions LIMIT 1").fetchone())
    _require(
        not db.execute(
            "SELECT 1 FROM batch_publications WHERE job_id != ? LIMIT 1", (job,)
        ).fetchone()
    )
    if db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='collection_jobs'"
    ).fetchone():
        _require(not db.execute("SELECT 1 FROM collection_jobs LIMIT 1").fetchone())


def _attempt(journal, role, parents, heads):
    doc = journal["intent"]
    return dict(
        marker=journal["markers"][role],
        parents=parents,
        heads=heads,
        repo=doc["pins"][role]["repo"],
        files={e["path"]: e["sha256"] for e in doc["entries"]},
        inventory_digest=doc["inventory_digest"],
        expected_digest=doc["expected_digest"],
    )


def _step(journal, heads, target):
    """Reconstruct the only allowed prefix of (attempt, receipt) pairs."""
    pins = journal["intent"]["pins"]
    parents = {k: pins[k]["parent"] for k in _PHASES}
    before = parents.copy()
    attempts = journal.get("recovery_attempts", {})
    receipts = journal.get("verified_receipts", [])
    _require(isinstance(attempts, dict) and isinstance(receipts, list))
    digest = _inventory_key(target) if receipts else None
    for index, role in enumerate(_PHASES):
        if heads[role] == parents[role]:
            # No remote proof of a recorded attempt means unknown outcome.
            # Even a seemingly unchanged parent cannot authorize a resend.
            _require(set(attempts) == set(_PHASES[:index]) and len(receipts) == index)
            _require(heads == before)
            return "prepare-" + role
        _require(attempts.get(role) == _attempt(journal, role, parents, before))
        before[role] = heads[role]
        if len(receipts) == index:
            _require(set(attempts) == set(_PHASES[: index + 1]) and heads == before)
            return "verify-" + role
        _require(
            receipts[index]
            == dict(
                phase=role,
                repo=pins[role]["repo"],
                sha=heads[role],
                inventory_digest=digest,
            )
        )
    _require(set(attempts) == set(_PHASES) and len(receipts) == len(_PHASES))
    return "verified"


def _observe(store, job, writers, baseline, cache):
    _require(not store._connection.in_transaction)
    _dedicated(store, job)
    saved = _load(store, job)
    _require(saved and saved.get("kind") == "recovery-hold-v1")
    pins, marks = saved["intent"]["pins"], saved["markers"]
    _require(set(pins) == set(marks) == set(_PHASES))
    _require(len({p["repo"].casefold() for p in pins.values()}) == len(_PHASES))
    _require(
        all(
            isinstance(m, str) and re.fullmatch("[0-9a-f]{32}", m)
            for m in marks.values()
        )
    )
    _require(len(set(marks.values())) == len(_PHASES))
    try:
        heads, target = _reconcile_inventory(
            store, job, writers, baseline, cache, saved
        )
    except PublishError:
        raise
    except ValueError as exc:
        raise PublishError("Invalid recovery evidence") from exc
    _require(_load(store, job) == saved)
    return saved, heads, target, _step(saved, heads, target)


def recovery_step(store, job, writers, baseline, cache):
    """Classify a restart after checking both remote trees and the local spool."""
    return _observe(store, job, writers, baseline, cache)[-1]


def record_recovery_attempt(
    store,
    job,
    phase,
    writers,
    baseline,
    cache,
    *,
    journal,
    heads,
    uploads,
    target,
    marker,
):
    """Run from the delta writer's before_commit hook. Reload after this call."""
    _require(phase in _PHASES)
    # Reject stale callbacks and duplicate sends before checking any remote files.
    _require(journal and journal.get("kind") == "recovery-hold-v1")
    _require(phase not in journal.get("recovery_attempts", {}))
    _require(journal["markers"][phase] == marker and _load(store, job) == journal)
    saved, current, frozen, step = _observe(store, job, writers, baseline, cache)
    _require(step == "prepare-" + phase and current == heads and saved == journal)
    parents = {k: saved["intent"]["pins"][k]["parent"] for k in _PHASES}
    attempt = _attempt(saved, phase, parents, current)
    _require(sorted(uploads) == sorted(attempt["files"]))
    _require(fp.hashes(target) == fp.hashes(frozen))
    for path, body in target.items():
        _require(isinstance(body, (bytes, fp.FilePayload)))
        if isinstance(body, fp.FilePayload) and body is not frozen[path]:
            body.read()

    db = store._connection
    db.execute("BEGIN IMMEDIATE")
    try:
        _dedicated(store, job)
        for role in _PHASES:
            writers[role]._require_head(current[role])
        _require(_load(store, job) == saved == journal)
        updated = deepcopy(saved)
        updated.setdefault("recovery_attempts", {})[phase] = attempt
        _save(store, job, updated)
        _require(_load(store, job) == updated)
        db.commit()
    except BaseException:
        db.rollback()
        raise
    return attempt
