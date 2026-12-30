# SPDX-License-Identifier: AGPL-3.0-only
"""Frozen v2 job publication through private verification and journaled deltas."""

from __future__ import annotations

import copy
import hashlib
import json
import time
from contextlib import contextmanager
from contextvars import ContextVar
from uuid import uuid4
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from . import file_payload as fp, metrics
from .hf import PublishError, InventoryMismatch, _error_reason, _verified_promotion
from .manifest import (
    SHA,
    dumps_manifest,
    historical_hf_revision,
    manifest_digest,
)
from .manifest_v2 import resolve_snapshot, resolve_snapshot_inventory
from .snapshot import check_parent
from .spool import Spool, inventory_digest
from ..storage.state import StateStore, REQUIRED_GUARDS, _dump
from ..models import ReleaseState


_checkpoint = ContextVar("publication_checkpoint", default=None)


@contextmanager
def durable_publication(settings, *, state_api=None):
    """Opt in around synchronous daily S publication. No implicit production enablement."""
    token = _checkpoint.set((settings, state_api))
    try:
        yield
    finally:
        _checkpoint.reset(token)


def _save(store, job, data):
    # Manifests contain reviewed documentation URLs, not ledger-safe metadata.
    # Freeze the complete journal atomically before replacing its ledger pointer.
    descriptor = Spool(store.path.parent / "publication-spool").put_document(data)
    body = _dump({"document_blob": descriptor})
    store._connection.execute(
        "INSERT OR REPLACE INTO batch_publications VALUES (?,?,?)",
        (job, body, hashlib.sha256(body.encode()).hexdigest()),
    )


def _load(store, job):
    data = _journal_pointer(store, job)
    if data is not None and "document_blob" in data:
        return Spool(store.path.parent / "publication-spool").read_document(
            data["document_blob"]
        )
    return data  # Pre-spool, URL-free journals remain resumable.


def _journal_pointer(store, job):
    row = store._connection.execute(
        "SELECT data,digest FROM batch_publications WHERE job_id=?", (job,)
    ).fetchone()
    if row is None:
        return None
    if hashlib.sha256(row[0].encode()).hexdigest() != row[1]:
        raise PublishError("Publication journal corrupt")
    return json.loads(row[0])


def _retry_after(exc):
    value = getattr(getattr(exc, "response", None), "headers", {}).get(
        "Retry-After", "1"
    )
    try:
        delay = float(value)
    except (ValueError, TypeError):
        try:
            delay = (
                parsedate_to_datetime(value) - datetime.now(timezone.utc)
            ).total_seconds()
        except Exception:
            raise PublishError(
                "Rate limit retry refused", reason="hub_rate_limited"
            ) from None
    # Never retry earlier than requested. Long/invalid waits stop instead.
    if not 0 <= delay <= 60:
        raise PublishError("Rate limit retry refused", reason="hub_rate_limited")
    return delay


def _inventory_key(payloads):
    """Order-independent digest of an exact {path: SHA-256} inventory."""
    from . import file_payload as fp

    body = json.dumps(sorted(fp.hashes(payloads).items()), separators=(",", ":"))
    return hashlib.sha256(body.encode()).hexdigest()


def _verified_receipt(journal, repo, sha, payloads):
    """A pass receipt names this exact repo, commit and complete inventory."""
    wanted = dict(repo=repo, sha=sha, inventory_digest=_inventory_key(payloads))
    return any(
        isinstance(r, dict) and {k: r.get(k) for k in wanted} == wanted
        for r in journal.get("verified_receipts", [])
    )


def _entries_key(entries):
    """``_inventory_key`` of a frozen spool inventory, without reading its bytes."""
    body = json.dumps(
        sorted((e["path"], e["sha256"]) for e in entries), separators=(",", ":")
    )
    return hashlib.sha256(body.encode()).hexdigest()


def parent_evidence(journal, phase, repo, parent):
    """Frozen ``{path: sha256}`` this journal already verified at ``parent``.

    Only two sources qualify (ADR-0015): the baseline inventory frozen from the
    phase's verified parent head, and a frozen inventory named by a verified-pass
    receipt for this exact repo and parent commit. Anything else returns None.
    """
    if journal.get("kind") != "layout-s" or not isinstance(parent, str):
        return None
    # ADR-0017: a repair or undo commit exists because a commit was found damaged,
    # and a commit confirmed damaged in this journal is never evidence, even if
    # an earlier verified-pass receipt or the baseline names it.
    if phase.endswith(("_repair", "_undo")) or parent in damaged_commits(journal):
        return None
    base = phase.split("_")[0]
    record = journal.get(base)
    candidates = []
    if (
        isinstance(record, dict)
        and record.get("repo") == repo
        and record.get("parent") == parent
    ):
        candidates.append(journal.get(base + "_restore"))
    digests = {
        r.get("inventory_digest")
        for r in journal.get("verified_receipts", [])
        if isinstance(r, dict) and r.get("repo") == repo and r.get("sha") == parent
    }
    if digests:
        for entries in (
            journal.get("inventory"),
            journal.get("overlaps", {}).get(base),
        ):
            if isinstance(entries, list) and _entries_key(entries) in digests:
                candidates.append(entries)
    for entries in candidates:
        if isinstance(entries, list) and all(
            isinstance(e, dict)
            and isinstance(e.get("path"), str)
            and isinstance(e.get("sha256"), str)
            for e in entries
        ):
            return {e["path"]: e["sha256"] for e in entries}
    return None


def damaged_commits(journal):
    """Commits this journal confirmed damaged (repair parents and damaged heads)."""
    found = set(journal.get("damaged_commits", []))
    for record in journal.values():
        if isinstance(record, dict) and isinstance(record.get("damaged_sha"), str):
            found.add(record["damaged_sha"])
    return found


def record_verified(store, job, journal, phase, writer, sha, payloads, report):
    """Persist that a full pinned verification of ``payloads`` passed at ``sha``.

    Only a report whose complete verified tree equals the inventory can issue a
    receipt. Receipts let a resumed run replace the byte re-download of this
    exact commit by a metadata recheck; they never authorize another commit.
    """
    from . import file_payload as fp

    hashes = fp.hashes(payloads)
    if journal.get("kind") == "recovery-hold-v1":
        attempt = journal.get("recovery_attempts", {}).get(phase)
        if (
            not attempt
            or attempt["repo"] != writer.repo_id
            or sha == attempt["parents"][phase]
            or inventory_digest(hashes) != journal["intent"]["expected_digest"]
            or not report.passed
            or report.revisions != ((writer.repo_id, sha),)
            or len(report.verified_inventory) != len(payloads)
            or _load(store, job) != journal
        ):
            return False
    if {name: digest for name, digest, _ in report.verified_inventory} != hashes:
        return False
    receipt = dict(
        phase=phase,
        repo=writer.repo_id,
        sha=sha,
        inventory_digest=_inventory_key(payloads),
    )
    if receipt not in journal.setdefault("verified_receipts", []):
        journal["verified_receipts"].append(receipt)
        _save(store, job, journal)
    return True


def _commit(
    store,
    job,
    journal,
    phase,
    writer,
    payloads,
    parent,
    cache,
    guard,
    *,
    intent=None,
    sleep=time.sleep,
    repair=None,
    withdrawal=None,
):
    """Resolve ambiguous results by full inventory, never by re-sending blindly."""
    with metrics.stage("C_commit"):
        return _commit_body(
            store,
            job,
            journal,
            phase,
            writer,
            payloads,
            parent,
            cache,
            guard,
            intent=intent,
            sleep=sleep,
            repair=repair,
            withdrawal=withdrawal,
        )


def _commit_body(
    store,
    job,
    journal,
    phase,
    writer,
    payloads,
    parent,
    cache,
    guard,
    *,
    intent=None,
    sleep=time.sleep,
    repair=None,
    withdrawal=None,
):
    record = journal[phase]
    is_s = journal.get("kind") == "layout-s"

    def stop(reason):
        if is_s:
            from .s_recovery import operator_stop

            operator_stop(store, job, journal, reason)
        raise PublishError("Default-branch head changed")

    if record.get("parent") != parent:
        stop("commit_parent_changed")

    def adopt(head):
        with metrics.stage("D_adopt"):
            return _adopt(head)

    def _adopt(head):
        prior = record.get("sha") or record.get("damaged_sha")
        if (
            is_s
            and not prior
            and not writer._proves_attempt(
                head, parent, record.get("markers", [record.get("marker")])
            )
        ):
            stop("unacknowledged_foreign_head")
        try:
            evidence = (
                parent_evidence(journal, phase, writer.repo_id, parent)
                if is_s
                else None
            )
            if (
                is_s
                and record.get("sha") == head
                and _verified_receipt(journal, writer.repo_id, head, payloads)
            ):
                # Already fully verified at this immutable commit by an earlier
                # invocation: recheck tree + pinned metadata, not every byte.
                writer._verify_inventory_metadata(head, payloads, cache)
            elif (
                is_s
                and not record.get("damaged_sha")
                and evidence is not None
                and repair is None
                and (
                    not record.get("attempted")
                    or isinstance(record.get("uploads"), list)
                )
                and not record.get("uploads_unknown")
            ):
                # ADR-0015: paths whose bytes the journal verified at the parent
                # are proven by pinned metadata; new bytes are still read here.
                # ADR-0017: a path this commit's own plan uploaded is new bytes
                # whatever the parent evidence says, so it is always read.
                uploaded = set(record.get("uploads", ()))
                unchanged = {
                    name
                    for name, payload in payloads.items()
                    if name not in uploaded
                    and evidence.get(name) == fp.identity(payload)[1]
                }
                writer._verify_inventory_fresh(head, payloads, cache, unchanged)
            elif journal.get("kind") == "layout-s":
                writer._verify_inventory_bytes(head, payloads, cache)
            else:
                writer._verify_inventory(head, payloads, cache)
        except InventoryMismatch as exc:
            if is_s and not prior and exc.confirmed:
                # Owned request (marker + parent), NOT a verified phase. Only
                # recovery can use this receipt. Never advance to cleanup.
                writer._require_head(head)
                record["damaged_sha"] = head
                _save(store, job, journal)
            raise
        try:
            writer._require_head(head)
        except PublishError as exc:
            if is_s and exc.reason == "layout_s_foreign_head":
                stop("destination_head_changed")
            raise
        record.pop("damaged_sha", None)
        record["sha"] = head
        _save(store, job, journal)
        return head

    for attempt in range(3):
        head, _ = writer._head_tree()
        known = record.get("sha") or record.get("damaged_sha")
        if head != parent:
            if not record.get("attempted") or known not in (None, head):
                stop("destination_head_changed")
            return adopt(head)
        if record.get("sha") == head:
            return adopt(head)  # verified no-op
        if known is not None:
            stop("destination_head_changed")
        marker = uuid4().hex if is_s else None

        def before_commit(uploads=None):
            guard()
            writer._require_head(parent)
            checkpoint = _checkpoint.get()
            if checkpoint is not None:
                from ..state_bundle import _load_checkpoint, checkpoint_publication

                if not is_s:
                    raise PublishError("Durable publication requires layout S")
                settings, state_api = checkpoint
                # A landed index can only be adopted with the unchanged ledger and spool.
                if _load_checkpoint(settings) is not None:
                    checkpoint_publication(settings, store, job, journal, api=state_api)
                    guard()
                    writer._require_head(parent)
            if is_s:
                previous = record.get(
                    "markers", [record["marker"]] if record.get("marker") else []
                )
                record.update(markers=[*previous, marker], marker=marker)
                if uploads is not None:
                    # Union over attempts: any of them may be the commit adopted.
                    record["uploads"] = sorted(
                        set(record.get("uploads", [])) | set(uploads)
                    )
                else:
                    record["uploads_unknown"] = (
                        True  # Unknown plan: adoption reads bytes.
                    )
            record["attempted"] = True
            _save(store, job, journal)
            if checkpoint is not None:
                checkpoint_publication(settings, store, job, journal, api=state_api)
                guard()

        try:
            sha = writer._replace_files(
                payloads,
                expected_parent=parent,
                evidence_store=store,
                cache_dir=cache,
                _promotion=intent,
                delta=True,
                tombstones=record["tombstones"],
                before_commit=before_commit,
                folder_deletes=record.get("folders"),
                **({"marker": marker, "_s_phase": (job, phase)} if is_s else {}),
                preserve_attributes=writer._restoration is None and repair is None,
                **({"_repair": repair} if repair is not None else {}),
                **({"_withdrawal": withdrawal} if withdrawal is not None else {}),
            )
        except Exception as exc:
            head, _ = writer._head_tree()
            if head != parent:
                if not record.get("attempted"):
                    stop("destination_head_changed")
                return adopt(head)
            if getattr(getattr(exc, "response", None), "status_code", None) != 429:
                raise
            if attempt == 2:
                raise PublishError(
                    "Rate limit exhausted", reason="hub_rate_limited"
                ) from None
            sleep(_retry_after(exc))
            continue
        if is_s:
            current, _ = writer._head_tree()
            if current == parent and not record.get("attempted") and sha == parent:
                # Local delta planner made no HTTP commit call.
                with metrics.stage("D_adopt"):
                    writer._verify_inventory_bytes(parent, payloads, cache)
            elif current != parent and record.get("attempted"):
                # Even a successful SDK return can be an elided CAS or stale
                # response. Reconcile the actual head exactly as on ambiguity.
                return adopt(current)
            else:
                raise PublishError(
                    "Commit not acknowledged", reason="layout_s_ack_pending"
                )
        record["sha"] = sha
        _save(store, job, journal)
        writer._require_head(sha)
        return sha
    raise PublishError("Commit unresolved")


def _unchanged_files(parent, candidate):
    """Compare resolved, validated v2 selections only. Never infer deletions."""
    for key in ("schema_version", "data_schema_version", "parser_version"):
        value = parent.get(key)
        if (
            not isinstance(value, str)
            or not value.strip()
            or value != candidate.get(key)
        ):
            return set()

    def entries(snapshot):
        for part in snapshot["selected_partitions"]:
            for entry in part["files"]:
                identity = entry["path"], entry["sha256"], entry["rows"]
                yield identity, part["schema"], part["parser_version"]

    previous = set(entries(parent))
    return {item[0] for item in entries(candidate) if item in previous}


def _snapshot_payloads(manifest, root, *, verified_files=(), restore=None):
    from ..accumulation import _load
    from .manifest_v2 import MAX_METADATA_BYTES

    # Bound raw bytes retained alongside decoded coverage to one shard budget.
    shards = {}
    remaining = MAX_METADATA_BYTES

    def load_shard(name):
        nonlocal remaining
        value = _load(root, name)
        if len(value) <= remaining:
            shards[name] = value
            remaining -= len(value)
        return value

    entries = resolve_snapshot_inventory(manifest, load_shard)
    payloads = {}
    for entry in entries:
        name = entry["path"]
        value = None
        if (
            restore is not None
            and (name, entry["sha256"], entry["rows"]) in verified_files
        ):
            value = restore.get(name)
            if (
                value is not None
                and hashlib.sha256(value).hexdigest() != entry["sha256"]
            ):
                value = None
        payloads[name] = _load(root, name) if value is None else value
    for ref in manifest.get("coverage_shards", []):
        name = ref["path"]
        payloads[name] = shards[name] if name in shards else _load(root, name)
    return payloads


def _envelope(manifest, repo, sha, candidate_hash, staging=None):
    result = copy.deepcopy(manifest)
    result["files"].append(
        dict(path="manifests/release.json", sha256=candidate_hash, rows=0)
    )
    result["files"].sort(key=lambda f: f["path"])
    result.update(
        state="published", hugging_face_revisions=[dict(repo_id=repo, commit_sha=sha)]
    )
    if staging:
        result["staging_revision"] = staging
    return result


def _v2_final_pins(journal, final):
    """A final envelope freezes both receipts; an attempted CAS is not a receipt."""
    from .. import pipeline as p

    pins = {}
    for phase in ("staging", "public"):
        record = journal.get(phase)
        p._require(
            isinstance(record, dict)
            and isinstance(record.get("sha"), str)
            and SHA.fullmatch(record["sha"])
            and isinstance(record.get("repo"), str)
            and record["repo"],
            "v2_final_receipt_mismatch",
        )
        pins[phase] = dict(repo_id=record["repo"], commit_sha=record["sha"])
    p._require(
        final.get("staging_revision") == pins["staging"]
        and final.get("hugging_face_revisions") == [pins["public"]],
        "v2_final_receipt_mismatch",
    )
    return pins


def _verify_v2_final(settings, store, journal, final, staging, public):
    """Read-only at both destinations. Never adopt HEAD or reissue a CAS."""
    from .. import pipeline as p

    pins = _v2_final_pins(journal, final)
    cache = settings.cache_dir / "v2-final-check"
    _existing_v2_targets(store, journal, staging, public, cache)
    targets = (
        (staging, pins["staging"]["commit_sha"]),
        (public, pins["public"]["commit_sha"]),
    )
    with _v2_target_read():
        for writer, sha in targets:
            writer._require_head(sha)
    spool = Spool(store.path.parent / "publication-spool")
    payloads = spool.replay(journal["inventory"], journal["inventory_digest"], staging)
    frozen = journal["manifest"]
    candidate = dumps_manifest(frozen).encode()
    root_hash = hashlib.sha256(candidate).hexdigest()
    p._require(
        payloads.get("manifests/release.json") == candidate
        and manifest_digest(final)
        == manifest_digest(
            _envelope(
                frozen,
                public.repo_id,
                pins["public"]["commit_sha"],
                root_hash,
                pins["staging"],
            )
        ),
        "v2_final_envelope_mismatch",
    )
    staged = _envelope(
        frozen, staging.repo_id, pins["staging"]["commit_sha"], root_hash
    )
    for (writer, sha), envelope in zip(targets, (staged, final), strict=True):
        p._require(
            store.repository_evidence(writer.repo_id) is not None,
            "v2_final_inventory_unverified",
        )
        report = writer.verify(
            sha,
            envelope,
            cache,
            previous_files=journal["retained"],
            evidence_store=store,
        )
        p._require(
            report.passed
            and {name: digest for name, digest, _ in report.verified_inventory}
            == {e["path"]: e["sha256"] for e in journal["inventory"]},
            "v2_final_inventory_unverified",
        )
    with _v2_target_read():
        for writer, sha in targets:
            writer._require_head(sha)
    return pins["public"]["commit_sha"]


def _check_replay_targets(settings, journal):
    """Check the frozen write identities before any remote call, including recovery."""
    from .. import pipeline as p

    for phase in ("staging", "public"):
        record = journal.get(phase)
        name = p._market_repo_name(settings, staging=phase == "staging")
        p._require(
            isinstance(record, dict)
            and record.get("repo") == f"{settings.hf_namespace}/{name}",
            "publication_target_changed",
        )


def _existing_v2_targets(store, journal, staging, public, cache):
    from .. import pipeline as p

    targets = (("staging", staging), ("public", public))
    for phase, writer in targets:
        record = journal.get(phase)
        p._require(
            isinstance(record, dict) and record.get("repo") == writer.repo_id,
            "publication_target_changed",
        )
    with _v2_target_read():
        for _, writer in targets:
            writer._require_legacy_target(store, cache)


@contextmanager
def _v2_target_read():
    from .. import pipeline as p

    try:
        yield
    except PublishError:
        raise
    except Exception as exc:
        # A 404 during recovery is missing evidence, never creation authority.
        if getattr(getattr(exc, "response", None), "status_code", None) == 404:
            raise p.PipelineError("publication_target_unavailable") from None
        raise PublishError(
            "Publication target check failed", reason=_error_reason(exc)
        ) from None


def finalize_published_s(settings, store, job, journal, final, api):
    """Use the base's two-destination finalization fence for daily and maintenance."""
    from .. import pipeline as p
    from .s_accumulation import finalize_job
    from .s_recovery import latest, unresolved

    _check_replay_targets(settings, journal)
    p._require(final == journal.get("final_manifest"), "publication_ledger_conflict")
    p._require(not unresolved(journal), "layout_s_recovery_unresolved")
    spool = Spool(settings.state_db.parent / "publication-spool")
    cache = settings.cache_dir / (job + "-recovery")
    pins = []
    payloads = None
    for phase, ref in (
        ("staging", final["staging_revision"]),
        ("public", final["hugging_face_revisions"][0]),
    ):
        writer = p._publisher(settings, api, staging=phase == "staging", read_only=True)
        p._require(
            ref["repo_id"] == writer.repo_id == journal[phase]["repo"],
            "publication_target_changed",
        )
        if writer.verification_session is not None:
            writer.verification_session.bind_ledger(store, sources=(spool,))
        record = journal.get(latest(journal, phase), {})
        p._require(
            ref["commit_sha"] == record.get("sha"), "layout_s_recovery_unresolved"
        )
        if payloads is None:
            payloads = spool.replay(
                journal["inventory"],
                journal["inventory_digest"],
                writer,
                file_backed=True,
            )
        writer._verify_inventory(ref["commit_sha"], payloads, cache)
        pins.append((writer, ref["commit_sha"]))
    for writer, sha in pins:
        writer._require_head(sha)
    finalize_job(store, job)
    return dict(state="published", release_id=job, commit_sha=pins[-1][1])


def _observation_index(partitions):
    # Preserve the first match of the previous linear search.
    index = {}
    for partition in partitions:
        index.setdefault(partition["observation_id"], partition)
    return index


def publish_batch(
    settings,
    *,
    job_id,
    dry_run=False,
    api=None,
    sleep=time.sleep,
    _preview=None,
    persist_v2_downloads=False,
):
    from .. import pipeline as p, accumulation as a
    from .activate import _atomic_write

    p._id(job_id)
    p._require(
        settings.hf_namespace and settings.hf_repos.get("market"), "hf_target_required"
    )
    p._require(
        settings.hf_visibilities.get("market") == "public",
        "batch_requires_public_market",
    )
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        store._connection.execute(
            "CREATE TABLE IF NOT EXISTS batch_publications "
            "(job_id TEXT PRIMARY KEY,data TEXT NOT NULL,digest TEXT NOT NULL)"
        )
        s_journal = _load(store, job_id)
        if s_journal is not None:
            _check_replay_targets(settings, s_journal)
        p._require(
            not s_journal or not s_journal.get("operator_review"),
            "layout_s_operator_review_required",
        )
        p._require(
            not s_journal or not s_journal.get("rollback_requested"),
            "layout_s_resume_original_command_required",
        )
        p._require(
            not s_journal or not s_journal.get("withdrawal"),
            "layout_s_withdrawal_resume_required",
        )
        if store.pending_promotions():
            p._require(
                not (
                    s_journal
                    and "final_manifest" in s_journal
                    and "kind" not in s_journal
                ),
                "v2_final_ledger_mismatch",
            )
            p._require(not dry_run, "recovery_required")
            p._restore_public(settings, store, job_id, api)
        pending = [
            r[0]
            for r in store._connection.execute("SELECT job_id FROM batch_publications")
        ]
        p._require(
            not set(pending) - {job_id} and not store.pending_promotions(),
            "unresolved_publication",
        )
        job = store._connection.execute(
            "SELECT state,data FROM collection_jobs WHERE job_id=?", (job_id,)
        ).fetchone()
        if _preview is not None:
            p._require(dry_run and job is None, "invalid_publication_preview")
            job = ("built", _dump(_preview[2]))
        p._require(
            job is not None and job[0] in ("built", "published"), "built_job_required"
        )
        data = json.loads(job[1])
        p._require(
            data.get("kind") != "layout-s-withdrawal",
            "layout_s_withdrawal_resume_required",
        )
        p._require(a.digest(data["plan"]) == data["plan_digest"], "frozen_plan_changed")
        journal = _load(store, job_id)
        release = store.get_release(job_id)
        if journal and release and release["state"] in ("published", "active"):
            final = p._trusted_published_manifest(settings, store, job_id)
            p._require(
                final == journal.get("final_manifest"), "publication_ledger_conflict"
            )
            p._require(not dry_run, "recovery_required")
            if final["schema_version"] != "kapa-runtime-release/2":
                p._require(
                    journal.get("kind") == "layout-s", "publication_ledger_conflict"
                )
                return finalize_published_s(
                    settings, store, job_id, journal, final, api
                )
            p._require(
                "kind" not in journal
                and manifest_digest(journal["manifest"]) == data.get("snapshot_digest"),
                "frozen_manifest_changed",
            )
            stage = p._publisher(settings, api, staging=True)
            writer = p._publisher(settings, api)
            sha = _verify_v2_final(settings, store, journal, final, stage, writer)
            store._connection.execute(
                "UPDATE collection_jobs SET state='published' WHERE job_id=?", (job_id,)
            )
            store._connection.execute(
                "DELETE FROM batch_publications WHERE job_id=?", (job_id,)
            )
            return dict(state="published", release_id=job_id, commit_sha=sha)
        if job[0] == "published":
            p._require(journal is None, "unresolved_publication")
            m = p._trusted_published_manifest(settings, store, job_id)
            ref = historical_hf_revision(
                m["hugging_face_revisions"],
                f"{settings.hf_namespace}/{p._market_repo_name(settings)}",
            )
            p._require(ref is not None, "publication_target_changed")
            return dict(
                state="published", release_id=job_id, commit_sha=ref["commit_sha"]
            )
        m = (
            _preview[0]
            if _preview
            else p._read_manifest(settings.manifests_dir / (job_id + ".json"))
        )
        root = _preview[1] if _preview else settings.snapshots_dir / job_id
        if m["schema_version"] == "kapa-runtime-release/3":
            from .publish_s import publish_s

            candidate = journal["manifest"] if journal else m
            p._require(
                manifest_digest(candidate) == data.get("snapshot_digest"),
                "frozen_manifest_changed",
            )
            from .s_accumulation import (
                admission_inputs,
                admitted_evidence,
                check_admission,
            )

            p._require(
                candidate["release_kind"] == "batch"
                and data.get("kind") is None
                and "layout_s_withdrawal" not in candidate["quality"],
                "frozen_batch_changed",
            )
            check_admission(data, candidate)
            planned = admission_inputs(store, job_id, data)
            accepted = data.get("s_accepted", planned)
            p._require(
                planned == accepted + data.get("s_remaining", [])
                and candidate["batch_scope"]["declared_pairs"]
                == sorted(
                    [
                        {n: desc["pair"][n] for n in ("lawd_code", "deal_ymd")}
                        for desc in accepted
                    ],
                    key=lambda v: (v["lawd_code"], v["deal_ymd"]),
                ),
                "frozen_batch_changed",
            )
            selected_s = resolve_snapshot(candidate, lambda name: a._load(root, name))[
                "selected_partitions"
            ]
            by_id = _observation_index(selected_s)
            for desc in accepted:
                item = desc["pair"]
                for evidence in admitted_evidence(store, desc):
                    a._verify_result(
                        settings,
                        evidence,
                        item["lawd_code"],
                        item["deal_ymd"],
                        p._loaded_secrets(settings),
                    )
                    actual = by_id.get(evidence["partition"]["observation_id"])
                    p._require(actual is not None, "layout_s_batch_observation_missing")
                    original = {
                        n: v
                        for n, v in actual.items()
                        if n
                        not in (
                            "source_schema",
                            "source_files",
                            "logical_digest",
                            "pack_path",
                        )
                    }
                    original.update(
                        schema=actual["source_schema"],
                        files=actual["source_files"],
                        previous_observation=None,
                    )
                    expected = dict(evidence["partition"])
                    if (
                        data.get("s_admission")
                        and expected["producer_release_id"] is None
                    ):
                        expected["producer_release_id"] = job_id
                    p._require(original == expected, "frozen_batch_changed")
            return publish_s(
                settings,
                store,
                job_id=job_id,
                manifest=candidate,
                root=root,
                dry_run=dry_run,
                api=api,
            )
        p._require(
            m["schema_version"] == "kapa-runtime-release/2", "v2_snapshot_required"
        )
        # A completed remote transaction may need only its ledger finalization.
        frozen = journal["manifest"] if journal else m
        p._require(
            m == frozen or (journal and m == journal.get("final_manifest")),
            "frozen_manifest_changed",
        )
        finishing = journal is not None and "final_manifest" in journal
        if finishing:
            p._require(not dry_run, "recovery_required")
            final = journal["final_manifest"]
            p._require(
                "kind" not in journal
                and m["release_id"] == job_id
                and isinstance(final, dict),
                "v2_final_envelope_mismatch",
            )
            install_final = manifest_digest(m) == data.get("snapshot_digest")
            p._require(
                install_final or manifest_digest(m) == manifest_digest(final),
                "v2_final_envelope_mismatch",
            )
            _v2_final_pins(journal, final)
            p._require(
                release
                and release["state"] in ("validated", "uploaded-candidate")
                and store._connection.execute(
                    "SELECT 1 FROM snapshot_parents WHERE release_id=?", (job_id,)
                ).fetchone(),
                "v2_final_ledger_mismatch",
            )
        m = frozen
        p._require(
            manifest_digest(m) == data.get("snapshot_digest"), "frozen_manifest_changed"
        )
        pairs = sorted(
            (
                {k: item[k] for k in ("lawd_code", "deal_ymd")}
                for item in data["plan"]["items"]
            ),
            key=lambda v: (v["lawd_code"], v["deal_ymd"]),
        )
        p._require(m["batch_scope"]["declared_pairs"] == pairs, "frozen_batch_changed")
        p._require(
            1 <= len(m["batch_scope"]["declared_pairs"]) <= 60, "batch_cap_exceeded"
        )

        p._verify_local(root, m)
        if not dry_run:
            store.record_snapshot(m, loader=lambda name: a._load(root, name))

        def guard():
            return check_parent(
                store,
                m["parent_snapshot"],
                active_path=settings.active_manifest,
                publication_job=job_id,
            )

        active = guard()
        resolved = resolve_snapshot(m, lambda name: a._load(root, name))
        verified_files = set()
        if (
            journal is None
            and m["release_kind"] != "bootstrap"
            and active["schema_version"] == m["schema_version"]
        ):
            parent_root = settings.snapshots_dir / p._id(active["release_id"])
            try:
                parent = resolve_snapshot(
                    active, lambda name: a._load(parent_root, name)
                )
            except (OSError, ValueError):
                # Optional parent shards cannot weaken candidate validation.
                pass
            else:
                verified_files = _unchanged_files(parent, resolved)
                del parent
        policy = p._policy(settings)
        p._require(
            a._terms(policy) == m["quality"]["terms_evidence"],
            "terms_changed_rebuild_required",
        )
        bootstrap = m["release_kind"] == "bootstrap"
        if bootstrap:
            from .bootstrap import verify_imports

            p._require(data.get("kind") == "bootstrap", "bootstrap_evidence_required")
            verify_imports(settings, store, m, data["imports"])
        else:
            p._require(
                policy.get("accumulation_smoke_verified") is True,
                "operator_smoke_required",
            )
        secrets = p._loaded_secrets(settings)
        if not bootstrap:
            by_id = _observation_index(resolved["selected_partitions"])
        for pair in [] if bootstrap else data["plan"]["items"]:
            completed = a._completed(store, job_id, pair["lawd_code"], pair["deal_ymd"])
            p._require(set(completed) == set(a.SERVICES), "incomplete_pair")
            for evidence in completed.values():
                a._verify_result(
                    settings, evidence, pair["lawd_code"], pair["deal_ymd"], secrets
                )
                actual = by_id.get(evidence["partition"]["observation_id"])
                if actual is None:
                    raise StopIteration
                p._require(
                    {**actual, "previous_observation": None} == evidence["partition"],
                    "frozen_batch_changed",
                )
        staging = p._publisher(settings, api, staging=True)
        public = p._publisher(settings, api)
        staging.verification_session = public.verification_session
        if (
            persist_v2_downloads
            and not dry_run
            and public.verification_session is not None
        ):
            public.verification_session.bind_ledger(store)
        if finishing:
            sha = _verify_v2_final(settings, store, journal, final, staging, public)
            # _save precedes both local installs. Complete only what is missing;
            # an existing snapshot root must already match, never repair it here.
            if install_final:
                candidate_path = root / "manifests/release.json"
                p._safe_path(candidate_path)
                if not candidate_path.exists():
                    candidate_path.parent.mkdir(exist_ok=True)
                    _atomic_write(candidate_path, dumps_manifest(frozen).encode())
            p._verify_local(root, final)
            if install_final:
                _atomic_write(
                    settings.manifests_dir / (job_id + ".json"),
                    dumps_manifest(final).encode(),
                )
            # The installed envelope remains restartable until the ledger commits.
            with store._connection as con:
                con.execute("BEGIN IMMEDIATE")
                if release["state"] == "validated":
                    evidence = dict.fromkeys(
                        REQUIRED_GUARDS[ReleaseState.UPLOADED_CANDIDATE], True
                    )
                    store.transition_release(
                        job_id,
                        "uploaded-candidate",
                        dict(evidence, job_id=job_id),
                        _transaction=True,
                    )
                evidence = dict.fromkeys(REQUIRED_GUARDS[ReleaseState.PUBLISHED], True)
                store.transition_release(
                    job_id,
                    "published",
                    dict(
                        evidence,
                        job_id=job_id,
                        published_manifest_sha256=manifest_digest(final),
                    ),
                    _transaction=True,
                )
                con.execute(
                    "UPDATE collection_jobs SET state='published' WHERE job_id=?",
                    (job_id,),
                )
                con.execute("DELETE FROM batch_publications WHERE job_id=?", (job_id,))
            return dict(state="published", release_id=job_id, commit_sha=sha)
        # Dry-run never creates a repository or sends a commit. Existing targets
        # are required so counts are exact, not estimates against an empty tree.
        if journal is not None:
            p._require(not dry_run, "recovery_required")
            _existing_v2_targets(
                store, journal, staging, public, settings.cache_dir / "legacy-target"
            )
        elif not dry_run:
            staging.ensure_private_repo()
            public.ensure_private_repo()
            for writer in (staging, public):
                writer._require_legacy_target(
                    store, settings.cache_dir / "legacy-target"
                )
        spool = Spool(settings.state_db.parent / "publication-spool")
        cache = settings.cache_dir / (job_id + "-batch")
        if journal is None:
            restore, public_parent = p._public_restore_inventory(
                settings, store, public
            )
            retained = p._promotion_retained_files(
                settings, store, staging.repo_id, public.repo_id
            )
            payloads = _snapshot_payloads(
                m, root, verified_files=verified_files, restore=restore
            )
            payloads["manifests/release.json"] = dumps_manifest(m).encode()
            for entry in retained:
                if entry["path"] in payloads:
                    continue
                value = restore.get(entry["path"])
                p._require(
                    value is not None
                    and hashlib.sha256(value).hexdigest() == entry["sha256"],
                    "retained_inventory_unavailable",
                )
                payloads[entry["path"]] = value
            if ".gitattributes" in restore:
                payloads[".gitattributes"] = restore[".gitattributes"]
            tombstones = set()
            for repo in (staging.repo_id, public.repo_id):
                p._retained_owners(settings, store, repo, tombstones=tombstones)
            p._require(not tombstones & set(payloads), "tombstone_resurrection_refused")
            staging_parent, _ = staging._head_tree()
            _, stage_counts = staging._delta_plan(
                payloads, staging_parent, cache, tombstones
            )
            _, public_counts = public._delta_plan(
                payloads, public_parent, cache, tombstones
            )
            if dry_run:
                return dict(
                    state="planned",
                    dry_run=True,
                    pairs=len(data["plan"]["items"]),
                    staging=stage_counts,
                    public=public_counts,
                )
            entries = spool.freeze(payloads)
            restore_entries = spool.freeze(restore)
            journal = dict(
                manifest=m,
                inventory=entries,
                inventory_digest=inventory_digest(entries),
                restore=restore_entries,
                restore_digest=inventory_digest(restore_entries),
                retained=retained,
                staging=dict(
                    repo=staging.repo_id,
                    parent=staging_parent,
                    tombstones=sorted(tombstones),
                ),
                public=dict(
                    repo=public.repo_id,
                    parent=public_parent,
                    tombstones=sorted(tombstones),
                ),
            )
            _save(store, job_id, journal)
        else:
            payloads = spool.replay(
                journal["inventory"], journal["inventory_digest"], staging
            )
        # Persist the verified collection/build guards before exposing any bytes.
        if store.get_release(job_id) is None:
            store.transition_release(job_id, "draft", {"job_id": job_id})
        prepublication = ["draft", "collecting", "collected", "normalized", "validated"]
        row = store.get_release(job_id)
        p._require(
            row["state"] in prepublication + ["uploaded-candidate"],
            "publication_state_blocked",
        )
        for state in prepublication[1:]:
            row = store.get_release(job_id)
            if row["state"] == "uploaded-candidate" or prepublication.index(
                row["state"]
            ) >= prepublication.index(state):
                continue
            evidence = {
                name: True for name in REQUIRED_GUARDS.get(ReleaseState(state), ())
            }
            evidence.update(job_id=job_id, validated_manifest_sha256=manifest_digest(m))
            store.transition_release(job_id, state, evidence)
        # Replay immediately before any remote write, including first publication.
        payloads = spool.replay(
            journal["inventory"], journal["inventory_digest"], staging
        )
        candidate_hash = hashlib.sha256(payloads["manifests/release.json"]).hexdigest()
        staging_sha = _commit(
            store,
            job_id,
            journal,
            "staging",
            staging,
            payloads,
            journal["staging"]["parent"],
            cache,
            guard,
            sleep=sleep,
        )
        staged = _envelope(m, staging.repo_id, staging_sha, candidate_hash)
        report = staging.verify(
            staging_sha,
            staged,
            cache,
            previous_files=journal["retained"],
            evidence_store=store,
        )
        if not report.passed:
            store.transition_release(
                job_id, "quarantined", {"reason": "private_staging_verification_failed"}
            )
            store._connection.execute(
                "UPDATE collection_jobs SET state='blocked' WHERE job_id=?", (job_id,)
            )
            raise p.PipelineError("private_staging_verification_failed")
        staging._require_head(staging_sha)
        intent = _verified_promotion(public.repo_id, staging, report, staged, payloads)

        def promotion_guard():
            guard()
            staging._require_head(staging_sha)

        public_sha = _commit(
            store,
            job_id,
            journal,
            "public",
            public,
            payloads,
            journal["public"]["parent"],
            cache,
            promotion_guard,
            intent=intent,
            sleep=sleep,
        )
        final = _envelope(
            m,
            public.repo_id,
            public_sha,
            candidate_hash,
            dict(repo_id=staging.repo_id, commit_sha=staging_sha),
        )
        report = public.verify(
            public_sha,
            final,
            cache,
            previous_files=journal["retained"],
            evidence_store=store,
        )
        if not report.passed:
            if store.get_release(job_id) is None:
                store.transition_release(job_id, "draft", {"job_id": job_id})
            store.save_promotion(
                job_id,
                dict(
                    repo_id=public.repo_id,
                    public_commit_sha=public_sha,
                    restore_inventory=journal["restore"],
                    restore_digest=journal["restore_digest"],
                ),
            )
            p._restore_public(
                settings,
                store,
                job_id,
                api,
                failure_code="public_verification_failed_restored",
            )
        public._require_head(public_sha)
        journal["final_manifest"] = final
        _save(store, job_id, journal)
        (root / "manifests").mkdir(parents=True, exist_ok=True)
        _atomic_write(
            root / "manifests/release.json", payloads["manifests/release.json"]
        )
        p._verify_local(root, final)
        _atomic_write(
            settings.manifests_dir / (job_id + ".json"), dumps_manifest(final).encode()
        )
        # All named guards above were exercised before this durable ledger path.
        if store.get_release(job_id) is None:
            store.transition_release(job_id, "draft", {"job_id": job_id})
        for state in (
            "collecting",
            "collected",
            "normalized",
            "validated",
            "uploaded-candidate",
            "published",
        ):
            row = store.get_release(job_id)
            order = [
                "draft",
                "collecting",
                "collected",
                "normalized",
                "validated",
                "uploaded-candidate",
                "published",
            ]
            if order.index(row["state"]) >= order.index(state):
                continue
            evidence = {
                name: True for name in REQUIRED_GUARDS.get(ReleaseState(state), ())
            }
            evidence["job_id"] = job_id
            if state == "published":
                evidence["published_manifest_sha256"] = manifest_digest(final)
            store.transition_release(job_id, state, evidence)
        store._connection.execute(
            "UPDATE collection_jobs SET state='published' WHERE job_id=?", (job_id,)
        )
        store._connection.execute(
            "DELETE FROM batch_publications WHERE job_id=?", (job_id,)
        )
        return dict(state="published", release_id=job_id, commit_sha=public_sha)
