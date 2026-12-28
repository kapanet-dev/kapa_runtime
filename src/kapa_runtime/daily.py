# SPDX-License-Identifier: AGPL-3.0-only
"""Fail-closed daily wrapper. A quota pause preserves the same frozen job."""

from datetime import datetime
import os
import sys
from time import monotonic
from zoneinfo import ZoneInfo

from . import accumulation, pipeline as p
from .releases.activate import _atomic_write
from .releases.batch import publish_batch
from .storage.parquet import _safe_path


def clear_stop(settings):
    from .state_bundle import exclusive

    with exclusive(settings):
        path = settings.data_root / "daily" / "STOP"
        _safe_path(path)
        path.unlink(missing_ok=True)
    return {"state": "cleared", "warning": "pending_job_and_ledger_blocks_unchanged"}


def _pair_gate(seconds, pair_cap, timer):
    """Only admit new pairs within this invocation's collection window."""
    if type(seconds) is not int or not 0 < seconds <= sys.float_info.max:
        raise ValueError("invalid collection budget")
    if pair_cap is not None and (type(pair_cap) is not int or pair_cap <= 0):
        raise ValueError("invalid pair cap")
    deadline = timer() + seconds

    def can_start(started):
        return (pair_cap is None or started < pair_cap) and timer() < deadline

    return can_start


# Allow nominal headroom in the 90-minute job for restore and state transfer.
def daily_run(
    settings,
    *,
    fixture_revision=None,
    clock=lambda: datetime.now(ZoneInfo("Asia/Seoul")),
    budget_seconds=3600,
    pair_cap=None,
    timer=monotonic,
    checkpoint_publication=False,
    persist_v2_downloads=False,
    state_api=None,
):
    from .state_bundle import exclusive

    can_start = _pair_gate(budget_seconds, pair_cap, timer)
    try:
        with exclusive(settings):
            return _daily_run(
                settings,
                fixture_revision=fixture_revision,
                clock=clock,
                can_start=can_start,
                checkpoint_publication=checkpoint_publication,
                persist_v2_downloads=persist_v2_downloads,
                state_api=state_api,
            )
    except FileExistsError:
        return {"state": "locked", "exit_code": 4}


def _daily_run(
    settings,
    *,
    fixture_revision=None,
    clock,
    can_start,
    checkpoint_publication,
    persist_v2_downloads,
    state_api,
):
    root = settings.data_root / "daily"
    _safe_path(root)
    root.mkdir(parents=True, exist_ok=True)
    stop, pending, lock = (root / name for name in ("STOP", "pending-job.txt", "lock"))
    for path in (stop, pending, lock):
        _safe_path(path)
    if stop.exists():
        return {"state": "stopped", "exit_code": 4}
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        return {"state": "locked", "exit_code": 4}
    try:
        try:
            if fixture_revision is not None:
                p._require(
                    fixture_revision == p._git_revision(settings),
                    "fixture_revision_mismatch",
                )
                policy = p._policy(settings)
                evidence = {"passed": True, "github_revision": fixture_revision}
                if pending.exists():
                    p._require(
                        policy.get("fixture_evidence") == evidence,
                        "pending_fixture_revision_changed",
                    )
                else:
                    from .storage.state import StateStore

                    with StateStore(settings.state_db) as store:
                        store.migrate_jobs()
                        stranded = store._connection.execute(
                            "SELECT 1 FROM collection_jobs WHERE state IN "
                            "('preparing','running','paused','built','operator-review') LIMIT 1"
                        ).fetchone()
                        p._require(not stranded, "resume_existing_job_required")
                    policy["fixture_evidence"] = evidence
                    p._json_write(settings.data_root / "operator-policy.json", policy)
            if pending.exists():
                job = p._id(pending.read_text(encoding="utf-8").strip())
            else:
                # Planning is coverage-aware and retains refresh/backfill/audit lanes.
                accumulation.plan(settings, clock=clock, new_job=True)
                job = "daily-" + clock().strftime("%Y%m%d-%H%M%S")
                _atomic_write(pending, job.encode())
            from .storage.state import StateStore

            with StateStore(settings.state_db) as store:
                release = store.get_release(job)
                # Only this frozen publication may skip collection. publish_batch
                # checks the journal, parent and terminal review/restore gates.
                publishing = (
                    store._connection.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='batch_publications'"
                    ).fetchone()
                    and store._connection.execute(
                        "SELECT 1 FROM batch_publications WHERE job_id=?", (job,)
                    ).fetchone()
                )
            already_published = release and release["state"] in ("published", "active")
            result = (
                {"state": "validated"}
                if already_published or publishing
                else accumulation.collect_batch(
                    settings, job_id=job, clock=clock, can_start_pair=can_start
                )
            )
            if result.get("error_code") == "layout_s_single_pair_budget_exceeded":
                _atomic_write(
                    stop,
                    b"layout_s_single_pair_budget_exceeded; operator investigation required\n",
                )
                return {
                    "state": "failed",
                    "error_code": result["error_code"],
                    "exit_code": 1,
                }
            if result.get("state") == "paused":
                return {"state": "paused", "job_id": job, "exit_code": 0}
            if result.get("state") == "empty":
                pending.unlink()
                return {"state": "empty", "exit_code": 0}
            p._require(result.get("state") == "validated", "daily_collection_failed")
            # A final pair or build can consume the remaining window. Zero
            # checks time alone because every valid pair cap is positive.
            if not already_published and not publishing and not can_start(0):
                return {"state": "paused", "job_id": job, "exit_code": 0}
            options = {"persist_v2_downloads": True} if persist_v2_downloads else {}
            if checkpoint_publication:
                from .releases.batch import durable_publication

                with durable_publication(settings, state_api=state_api):
                    result = publish_batch(settings, job_id=job, **options)
            else:
                result = publish_batch(settings, job_id=job, **options)
            p._require(result.get("state") == "published", "daily_publication_failed")
            result = p.activate(settings, release_id=job, cumulative=True)
            p._require(result.get("state") == "active", "daily_activation_failed")
            result = p.query(settings, filters={"lawd_code": "11110"}, limit=1)
            p._require(result.get("snapshot_id") == job, "daily_query_mismatch")
            pending.unlink()
            return {"state": "active", "job_id": job, "exit_code": 0}
        except (KeyboardInterrupt, SystemExit):
            _atomic_write(
                stop, b"daily_run_interrupted; operator investigation required\n"
            )
            raise
        except Exception as exc:
            # Never persist arbitrary upstream exception text or credentials.
            code = "daily_run_failed"
            if (
                isinstance(exc, p.PipelineError)
                and exc.error_code == "layout_s_pair_budget_exceeded"
            ):
                code = "layout_s_pair_budget_exceeded"
            _atomic_write(stop, f"{code}; operator investigation required\n".encode())
            return {"state": "failed", "error_code": code, "exit_code": 1}
    finally:
        os.close(fd)
        lock.unlink()
