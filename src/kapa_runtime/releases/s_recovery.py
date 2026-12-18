# SPDX-License-Identifier: AGPL-3.0-only
"""Journal-bound S verification stops, unknown acknowledgements and forward repair."""

import hashlib
import json

from .batch import _load, _save, _commit
from .hf import PublishError, InventoryMismatch, _s_repair_intent, _error_reason
from .spool import Spool

VERIFY_FAILURE_LIMIT = 3
FORWARD_REPAIR_LIMIT = 2
TRANSIENT = {
    "hub_network",
    "hub_rate_limited",
    "hub_server",
    "hub_auth",
    "hub_not_found",
    "layout_s_read_inconsistent",
}


def operator_stop(store, job, journal, reason):
    from .. import pipeline as p

    journal["operator_review"] = {"reason": reason}
    store._connection.execute("BEGIN IMMEDIATE")
    try:
        _save(store, job, journal)
        store._connection.execute(
            "UPDATE collection_jobs SET state='operator-review' WHERE job_id=?", (job,)
        )
        store._connection.execute("COMMIT")
    except BaseException:
        store._connection.execute("ROLLBACK")
        raise
    raise p.PipelineError("layout_s_operator_review_required")


def error_category(exc):
    # Fixed reason + source location distinguish e.g. two unclassified ValueErrors
    # without retaining messages, local filenames, arguments or application data.
    tb = exc.__traceback__
    while tb and tb.tb_next:
        tb = tb.tb_next
    site = [tb.tb_frame.f_code.co_name, tb.tb_lineno] if tb else []
    return [type(exc).__name__, _error_reason(exc), site]


def verification_failure(store, job, journal, phase, sha, category):
    fingerprint = hashlib.sha256(
        json.dumps([phase, sha, category], sort_keys=True).encode()
    ).hexdigest()
    counts = journal.setdefault("verification_failures", {})
    previous = counts.get(phase, {})
    count = (
        previous.get("count", 0) + 1
        if previous.get("fingerprint") == fingerprint
        else 1
    )
    counts[phase] = dict(fingerprint=fingerprint, count=count, sha=sha)
    if count >= VERIFY_FAILURE_LIMIT:
        operator_stop(
            store, job, journal, "repeated_byte_identical_verification_failure"
        )
    _save(store, job, journal)


def latest(journal, phase):
    names = [phase, phase + "_cleanup"]
    repair = journal.get(phase + "_repair", {})
    names.insert(1 if repair.get("target") == "overlap" else 2, phase + "_repair")
    names.append(phase + "_undo")
    return next(
        (
            n
            for n in reversed(names)
            if journal.get(n, {}).get("attempted") or journal.get(n, {}).get("sha")
        ),
        None,
    )


def unresolved(journal):
    return any(
        isinstance(r, dict)
        and r.get("attempted")
        and not (r.get("sha") or r.get("damaged_sha"))
        for r in journal.values()
    )


def acknowledge_unknowns(store, job, journal, writers, selected, overlaps, cache):
    """Even an untouched peer must still be at its exact frozen parent."""
    deferred = set()
    for phase, writer in writers.items():
        name = latest(journal, phase)
        head, remote = writer._head_tree()
        if not set(remote) <= set(overlaps[phase]) | {
            e["path"] for e in journal[phase + "_restore"]
        }:
            operator_stop(store, job, journal, "unowned_path")
        r = journal[name] if name else {}
        known = r.get("sha") or r.get("damaged_sha")
        if not name or known:
            if head != (known or journal[phase]["parent"]):
                operator_stop(store, job, journal, "destination_head_changed")
        else:
            if head == r["parent"]:
                # Do not resend a peer's write outside its normal staging guard.
                # Its own _commit may retry on this same parent after we repair.
                deferred.add(name)
                continue
            if not writer._proves_attempt(
                head, r["parent"], r.get("markers", [r.get("marker")])
            ):
                operator_stop(store, job, journal, "unacknowledged_foreign_head")
            target = (
                selected
                if name.endswith("_cleanup") or r.get("target") == "selected"
                else overlaps[phase]
            )
            try:
                writer._verify_inventory_bytes(head, target, cache)
            except InventoryMismatch:
                operator_stop(store, job, journal, "unacknowledged_inventory_changed")
            writer._require_head(head)
            r["sha"] = head
            _save(store, job, journal)
    if unresolved({k: v for k, v in journal.items() if k not in deferred}):
        operator_stop(store, job, journal, "unresolved_write")


def repair_commit(
    store, job, journal, phase, writer, selected, overlap, cache, guard, *, intent=None
):
    record = journal[phase + "_repair"]
    target = selected if record["target"] == "selected" else overlap
    authority = _s_repair_intent(store, job, phase, writer, record, target)
    try:
        return _commit(
            store,
            job,
            journal,
            phase + "_repair",
            writer,
            target,
            record["parent"],
            cache,
            guard,
            intent=intent,
            repair=authority,
        )
    except PublishError as exc:
        if exc.reason == "layout_s_commit_cap":
            operator_stop(store, job, journal, "forward_repair_cap")
        raise


def revoke_damaged(store, job, journal, writer, failed_sha):
    """A confirmed-damaged commit loses every receipt and is never parent evidence.

    ADR-0017: the verified-pass receipts and exact-commit download receipts of
    ``failed_sha`` were issued before the damage was found. Keeping them would
    let a repair commit whose parent is ``failed_sha`` prove its paths from the
    damaged parent's frozen inventory instead of reading the repaired bytes.
    """
    receipts = journal.get("verified_receipts", [])
    kept = [
        r
        for r in receipts
        if not (
            isinstance(r, dict)
            and r.get("repo") == writer.repo_id
            and r.get("sha") == failed_sha
        )
    ]
    damaged = journal.get("damaged_commits", [])
    if kept != receipts or failed_sha not in damaged:
        journal["verified_receipts"] = kept
        journal["damaged_commits"] = sorted({*damaged, failed_sha})
        _save(store, job, journal)
    session = getattr(writer, "verification_session", None)
    if session is not None:
        session.forget_commit(writer.repo_id, failed_sha)


def prepare_forward_repair(
    store, job, journal, phase, writer, selected, overlap, cache, failed_sha
):
    """Return a refusal reason or commit a successfully measured repair intent."""
    head, remote = writer._head_tree()
    current = latest(journal, phase)
    if (
        current is None
        or head != failed_sha
        or (journal[current].get("sha") or journal[current].get("damaged_sha")) != head
    ):
        operator_stop(store, job, journal, "repair_head_changed")
    revoke_damaged(store, job, journal, writer, failed_sha)
    target_kind = (
        "selected"
        if not journal.get("migration")
        or journal.get(phase + "_cleanup", {}).get("attempted")
        else "overlap"
    )
    target = selected if target_kind == "selected" else overlap
    if not set(remote) <= {e["path"] for e in journal[phase + "_restore"]} | set(
        target
    ):
        operator_stop(store, job, journal, "unowned_path")
    previous = journal.get(phase + "_repair")
    attempt = (previous.get("attempt", 0) if previous else 0) + 1
    if attempt > FORWARD_REPAIR_LIMIT:
        return "forward_repair_exhausted"
    record = dict(
        repo=writer.repo_id,
        parent=head,
        target=target_kind,
        attempt=attempt,
        tombstones=sorted(set(remote) - set(target)),
    )
    if journal.get("migration") and target_kind == "selected":
        from .publish_s import _folders

        record["folders"] = _folders(record["tombstones"])
    proposal = {**journal, phase + "_repair": record}
    if previous:
        proposal["repair_history"] = [*journal.get("repair_history", []), previous]
    # The seal checks the journal on this connection. No proposal is durable or
    # visible to a resuming process until its exact plan has passed all caps.
    store._connection.execute("BEGIN IMMEDIATE")
    try:
        _save(store, job, proposal)
        authority = _s_repair_intent(store, job, phase, writer, record, target)
        writer._delta_plan(
            target,
            head,
            cache,
            record["tombstones"],
            folder_deletes=record.get("folders", {}),
            _repair=authority,
        )
        store._connection.execute("COMMIT")
    except BaseException as exc:
        store._connection.execute("ROLLBACK")
        if isinstance(exc, PublishError) and exc.reason in (
            "layout_s_foreign_head",
            "layout_s_unowned_path",
        ):
            operator_stop(store, job, journal, exc.reason)
        if isinstance(exc, PublishError) and exc.reason == "layout_s_commit_cap":
            return "forward_repair_cap"
        raise
    journal.update(proposal)
    return None


def resume_layout_s_review(
    settings, *, release_id, apply=False, dry_run=True, api=None
):
    """Explicit operator acknowledgement, no remote write and no intent alteration."""
    from .. import pipeline as p
    from ..storage.state import StateStore

    p._id(release_id)
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        p._require(
            store._connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='batch_publications'"
            ).fetchone(),
            "layout_s_review_resume_not_eligible",
        )
        journal = _load(store, release_id)
        p._require(
            journal is not None
            and journal.get("operator_review")
            and not journal.get("rollback_requested")
            and not store.pending_promotions(),
            "layout_s_review_resume_not_eligible",
        )
        spool = Spool(settings.state_db.parent / "publication-spool")
        heads = []
        for phase in ("staging", "public"):
            writer = p._publisher(
                settings, api, staging=phase == "staging", read_only=True
            )
            p._require(
                writer.repo_id == journal[phase]["repo"], "publication_target_changed"
            )
            head, _ = writer._head_tree()
            candidates = [
                journal["inventory"],
                journal.get("overlaps", {}).get(phase, journal.get("overlap")),
                journal[phase + "_restore"],
            ]
            for entries in (
                candidate for candidate in candidates if candidate is not None
            ):
                expected = {e["path"]: spool.read(e) for e in entries}
                try:
                    writer._verify_inventory_bytes(
                        head, expected, settings.cache_dir / "layout-s-review"
                    )
                except InventoryMismatch:
                    continue
                break
            else:
                raise p.PipelineError("layout_s_review_inventory_changed")
            heads.append((writer, head))
        store._connection.execute("BEGIN IMMEDIATE")
        try:
            for writer, head in heads:
                writer._require_head(head)
            if apply:
                journal["review_resets"] = journal.get("review_resets", 0) + 1
                journal.pop("operator_review")
                journal["verification_failures"] = {}
                _save(store, release_id, journal)
                store._connection.execute(
                    "UPDATE collection_jobs SET state='built' WHERE job_id=?",
                    (release_id,),
                )
            store._connection.execute("COMMIT")
        except BaseException:
            store._connection.execute("ROLLBACK")
            raise
        return (
            dict(state="resumable", release_id=release_id)
            if apply
            else dict(state="planned", dry_run=True, release_id=release_id)
        )
