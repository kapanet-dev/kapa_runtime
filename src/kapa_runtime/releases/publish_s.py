# SPDX-License-Identifier: AGPL-3.0-only
"""S publication and two-boundary in-place cutover using the durable batch spool."""

from __future__ import annotations

import copy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import tempfile

from . import file_payload as fp, layout_s as s, metrics
from .batch import (
    _save,
    _load,
    _envelope,
    _commit,
    _check_replay_targets,
    record_verified,
)
from .hf import (
    PublishError,
    InventoryMismatch,
    _verified_promotion,
    _verified_s_overlay,
    _verify_s_baseline,
    _error_reason,
    _s_withdrawal_intent,
)
from .s_recovery import (
    verification_failure,
    acknowledge_unknowns,
    repair_commit,
    prepare_forward_repair,
    operator_stop,
    latest,
    unresolved,
    error_category,
    TRANSIENT,
)
from .manifest import (
    dumps_manifest,
    historical_hf_repo_alias,
    manifest_digest,
    relative_path,
    same_historical_hf_repo_id,
)
from .snapshot import check_parent
from .spool import Spool, inventory_digest
from ..models import ReleaseState
from ..storage.state import REQUIRED_GUARDS


def _matches_historical_pin(ref, repo_id, sha):
    return (
        isinstance(ref, dict)
        and set(ref) == {"repo_id", "commit_sha"}
        and ref["commit_sha"] == sha
        and same_historical_hf_repo_id(ref["repo_id"], repo_id)
    )


def _require_migration_targets(manifest, staging, public):
    """Require a trusted v2 release's identity independently for each role."""
    from .. import pipeline as p

    stage_ref = manifest.get("staging_revision")
    public_refs = manifest["hugging_face_revisions"]
    p._require(
        stage_ref is not None
        and same_historical_hf_repo_id(stage_ref["repo_id"], staging.repo_id),
        "layout_s_migration_staging_target_mismatch",
    )
    p._require(
        len(public_refs) == 1
        and same_historical_hf_repo_id(public_refs[0]["repo_id"], public.repo_id),
        "layout_s_migration_public_target_mismatch",
    )


def _migration_history(settings, store, staging, public):
    """Find affected legacy roots; a match in either role is not authorization."""
    from .. import pipeline as p

    targets = (staging.repo_id, public.repo_id)
    for row in store.list_releases():
        if row["state"] not in ("published", "active"):
            continue
        m = p._trusted_published_manifest(settings, store, row["release_id"])
        if m["schema_version"] == "kapa-runtime-release/1":
            continue  # Original producer evidence is recovered only from trusted v2 imports.
        refs = m["hugging_face_revisions"] + (
            [m["staging_revision"]] if m.get("staging_revision") else []
        )
        if not any(
            same_historical_hf_repo_id(ref["repo_id"], target)
            for ref in refs
            for target in targets
        ):
            continue
        p._require(
            m["schema_version"] == "kapa-runtime-release/2", "layout_s_mixed_migration"
        )
        _require_migration_targets(m, staging, public)
        yield m


def _require_migration_origin(settings, store, producer, staging, public):
    """Also validate a v2 producer reached only via an inherited observation."""
    from .. import pipeline as p

    origin = p._trusted_published_manifest(settings, store, producer)
    if origin["schema_version"] == "kapa-runtime-release/2":
        _require_migration_targets(origin, staging, public)


def _baseline(settings, store, writer, *, pinned=None, source_spool=None):
    """Verify the whole pinned tree against trusted current + retained ownership."""
    with metrics.stage("A_parent_baseline"):
        return _baseline_body(
            settings, store, writer, pinned=pinned, source_spool=source_spool
        )


def _baseline_body(settings, store, writer, *, pinned=None, source_spool=None):
    from .. import pipeline as p

    head, remote = writer._head_tree()
    retained = p._previous_repo_files(settings, store, writer.repo_id)
    if pinned is not None:
        manifest, ref = pinned
        p._require(
            _matches_historical_pin(ref, writer.repo_id, head),
            "layout_s_parent_head_changed",
        )
        manifests = [manifest]
    else:
        history = [
            p._trusted_published_manifest(settings, store, row["release_id"])
            for row in store.list_releases()
            if row["state"] in ("published", "active")
        ]
        manifests = p._baseline_candidates(
            reversed(history), writer.repo_id, head, include_staging=True
        )
    cache = settings.cache_dir / "layout-s-baseline"

    def spool_payload(body):
        entry = source_spool.put(body)
        sha = entry["sha256"]
        return fp.FilePayload(source_spool.root / sha, entry["size"], sha)

    def capture(name, body):
        nonlocal capture_error
        if capture_error is None:
            try:
                payloads[name] = spool_payload(body)
            except (OSError, ValueError, PublishError) as exc:
                # A rejected manifest must still allow the next candidate.
                capture_error = exc.with_traceback(None)

    capture_options = {} if source_spool is None else {"_capture_verified": capture}
    for m in manifests:
        # Only the current verification attempt may supply baseline paths.
        payloads = {}
        capture_error = None
        candidate = copy.deepcopy(m)
        candidate["hugging_face_revisions"] = [
            dict(repo_id=writer.repo_id, commit_sha=head)
        ]
        trusted = retained
        if m["schema_version"] == s.RELEASE:
            # ADR-0016 item 6 (as ADR-0015 item 4 for destination commits): the
            # trusted, ledger-digest-bound S manifest is owner evidence for its
            # own current paths, so unchanged LFS paths use the pinned-metadata
            # shortcut (bytes rehashed locally, K forced samples) instead of a
            # download every day. Its own entries never add retained demands.
            trusted = [
                *retained,
                *(
                    dict(f, data_schema_version=m["data_schema_version"])
                    for f in s.inventory(m)
                ),
            ]
        report = writer.verify(
            head,
            candidate,
            cache,
            previous_files=trusted,
            evidence_store=store,
            sample_purpose="baseline",
            **capture_options,
        )
        if not report.passed:
            continue
        if source_spool is not None:
            if capture_error is not None:
                raise capture_error
            verified = {name: sha for name, sha, _ in report.verified_inventory}
            p._require(
                len(verified) == len(report.verified_inventory)
                and verified.keys() == set(remote)
                and fp.hashes(payloads) == verified,
                "layout_s_baseline_changed",
            )
        else:
            versions = {name: version for name, _, version in report.verified_inventory}
            with writer._downloads(
                [
                    (name, head, sha, True, False)
                    for name, sha, _ in report.verified_inventory
                ],
                cache,
            ) as fetched:
                for (name, _, sha, *_), result in fetched:
                    version = versions[name]
                    body = result()
                    p._require(
                        hashlib.sha256(body).hexdigest() == sha,
                        "layout_s_baseline_changed",
                    )
                    writer._inspect(body, name, schema_version=version)
                    payloads[name] = body
        writer._require_head(head)
        return payloads, head, retained
    p._require(
        not manifests and set(remote) <= {".gitattributes"},
        "layout_s_baseline_unverified",
    )
    payloads = {}
    if ".gitattributes" in remote:
        from .hf import download_bytes

        body = download_bytes(
            writer.api,
            writer.repo_id,
            ".gitattributes",
            revision=head,
            cache_dir=cache,
            token=writer._read_token,
        )
        writer._inspect(body, ".gitattributes")
        digest = hashlib.sha256(body).hexdigest()
        store.bind_repository_attributes(writer.repo_id, digest)
        if source_spool is None:
            payloads[".gitattributes"] = body
        else:
            payload = spool_payload(body)
            p._require(payload.sha256 == digest, "layout_s_baseline_changed")
            payloads[".gitattributes"] = payload
    else:
        store.bind_repository_attributes(writer.repo_id, None)
    if source_spool is not None:
        writer._require_head(head)
    return payloads, head, retained


def _folders(old_paths):
    result = {}
    for prefix in (
        "data/observations/",
        "manifests/coverage/",
        "data/asset_type=apartment/",
    ):
        paths = sorted(n for n in old_paths if n.startswith(prefix))
        if paths:
            result[prefix] = paths
    return result


def _tag(writer, head, *, tag_head=None):
    """Do not move or silently adopt a conflicting v2-final tag."""
    tag_head = tag_head or head
    refs = writer.api.list_repo_refs(
        writer.repo_id, repo_type="dataset", token=writer._read_token
    )
    tags = [tag for tag in refs.tags if tag.name == "v2-final"]
    if len(tags) > 1 or (tags and tags[0].target_commit != tag_head):
        raise PublishError("Migration tag conflict", reason="layout_s_tag_conflict")
    if not tags:
        writer._require_head(head)
        if tag_head != head:
            raise PublishError(
                "Original migration tag missing", reason="layout_s_tag_conflict"
            )
        writer.api.create_tag(
            writer.repo_id,
            tag="v2-final",
            revision=head,
            repo_type="dataset",
            token=writer._token,
        )
    info = writer.api.repo_info(
        writer.repo_id,
        repo_type="dataset",
        revision="refs/tags/v2-final",
        token=writer._read_token,
    )
    if getattr(info, "sha", None) != tag_head:
        raise PublishError(
            "Migration tag verification failed", reason="layout_s_tag_unverified"
        )


def _retired_tag_head(settings, store, writer, head, baseline, cache):
    if not store._connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='layout_s_tag_reuse'"
    ).fetchone():
        return head
    rows = set(
        store._connection.execute(
            "SELECT tag_head,baseline_digest FROM layout_s_tag_reuse "
            "WHERE repo_id IN (?,?) AND restored_head=?",
            (writer.repo_id, historical_hf_repo_alias(writer.repo_id), head),
        )
    )
    if not rows:
        return head
    if len(rows) != 1:
        raise PublishError(
            "Conflicting retired migration baselines", reason="layout_s_tag_conflict"
        )
    tag_head, baseline_digest = rows.pop()
    actual = inventory_digest(
        Spool(settings.state_db.parent / "publication-spool").freeze(baseline)
    )
    if actual != baseline_digest:
        raise PublishError(
            "Retired migration baseline changed", reason="layout_s_tag_conflict"
        )
    writer._verify_inventory(tag_head, baseline, cache)
    return tag_head


def _transition(store, job, m, final=None):
    if store.get_release(job) is None:
        store.transition_release(job, "draft", {"job_id": job})
    states = [
        "draft",
        "collecting",
        "collected",
        "normalized",
        "validated",
        "uploaded-candidate",
        "published",
    ]
    target = "published" if final else "validated"
    for state in states[1 : states.index(target) + 1]:
        row = store.get_release(job)
        if row["state"] not in states:
            raise PublishError("S publication state blocked")
        if states.index(row["state"]) >= states.index(state):
            continue
        evidence = {name: True for name in REQUIRED_GUARDS.get(ReleaseState(state), ())}
        evidence.update(job_id=job, validated_manifest_sha256=manifest_digest(m))
        if state == "published":
            evidence["published_manifest_sha256"] = manifest_digest(final)
            if "layout_s_withdrawal" in m["quality"]:
                from ..accumulation import digest

                evidence["layout_s_withdrawal_sha256"] = digest(
                    m["quality"]["layout_s_withdrawal"]
                )
        store.transition_release(job, state, evidence)


def _restore(settings, store, job, journal, writer, phase, cache, guard):
    """Undo only acknowledged pre-cleanup migration writes and only owned S paths."""
    from .. import pipeline as p

    if not journal.get("migration") or journal.get(phase + "_cleanup", {}).get(
        "attempted"
    ):
        operator_stop(store, job, journal, "post_cleanup_restore_forbidden")
    entries = journal[phase + "_restore"]
    baseline = Spool(store.path.parent / "publication-spool").replay(
        entries, inventory_digest(entries), writer, file_backed=True
    )
    allowed = {e["path"] for e in journal["inventory"]} - set(baseline)
    head, remote = writer._head_tree()
    if not set(remote) - set(baseline) <= allowed:
        operator_stop(store, job, journal, "unowned_path")
    name = phase + "_undo"
    if name not in journal:
        current = latest(journal, phase)
        if head != (
            (journal[current].get("sha") or journal[current].get("damaged_sha"))
            if current
            else journal[phase]["parent"]
        ):
            operator_stop(store, job, journal, "restore_head_changed")
        if not current:
            writer._verify_inventory(head, baseline, cache)
            return head
        journal[name] = dict(
            repo=writer.repo_id, parent=head, tombstones=sorted(allowed), folders={}
        )
        _save(store, job, journal)
    record = journal[name]
    if (
        record["repo"] != writer.repo_id
        or set(record["tombstones"]) != allowed
        or record["folders"]
    ):
        operator_stop(store, job, journal, "restore_authority_changed")
    parent = record["parent"]
    pending = store.promotion(job)
    if pending is None:
        store.save_promotion(
            job,
            dict(
                repo_id=writer.repo_id,
                public_commit_sha=parent,
                restore_inventory=entries,
                restore_digest=inventory_digest(entries),
                layout_s=True,
            ),
        )
    else:
        p._require(
            pending["repo_id"] == writer.repo_id
            and pending["public_commit_sha"] == parent
            and pending["restore_digest"] == inventory_digest(entries),
            "layout_s_recovery_expected_head_required",
        )
    restoring = p._publisher(
        settings,
        writer.api,
        staging=phase == "staging",
        restoration=store._restoration_authority(job, writer.repo_id),
    )
    try:
        sha = _commit(
            store, job, journal, name, restoring, baseline, parent, cache, guard
        )
    except PublishError as exc:
        if exc.reason == "layout_s_commit_cap":
            operator_stop(store, job, journal, "pre_cleanup_restore_cap")
        raise
    restoring._verify_inventory(sha, baseline, cache)
    restoring._require_head(sha)
    store.finish_promotion(job)
    return sha


def resume_rollback(settings, store, job, journal, api):
    from .. import pipeline as p

    p._require(journal.get("rollback_requested"), "layout_s_recovery_not_requested")
    _check_replay_targets(settings, journal)
    # No partial automatic fallback, including on older pending journals.
    if not journal.get("migration") or any(
        journal.get(k + "_cleanup", {}).get("attempted") for k in ("public", "staging")
    ):
        operator_stop(store, job, journal, "post_cleanup_restore_forbidden")
    if any(
        r.get("attempted") and not (r.get("sha") or r.get("damaged_sha"))
        for k, r in journal.items()
        if isinstance(r, dict) and not k.endswith("_undo")
    ):
        operator_stop(store, job, journal, "unresolved_write")
    writers = {
        phase: p._publisher(settings, api, staging=phase == "staging", read_only=True)
        for phase in ("public", "staging")
    }
    cache = settings.cache_dir / (job + "-restore")
    heads = {}
    for phase, writer in writers.items():
        p._require(
            writer.repo_id == journal[phase]["repo"], "publication_target_changed"
        )
        head, remote = writer._head_tree()
        owned = {e["path"] for e in journal["inventory"] + journal[phase + "_restore"]}
        if set(remote) - owned:
            operator_stop(store, job, journal, "unowned_path")
        name = latest(journal, phase)
        if not (name or "").endswith("_undo") or journal[name].get("sha"):
            if head != (
                (journal[name].get("sha") or journal[name].get("damaged_sha"))
                if name
                else journal[phase]["parent"]
            ):
                operator_stop(store, job, journal, "restore_head_changed")
        heads[phase] = head

    def guard():
        for phase, writer in writers.items():
            writer._require_head(heads[phase])

    for phase, writer in writers.items():
        heads[phase] = _restore(
            settings, store, job, journal, writer, phase, cache, guard
        )
    guard()
    p._require(
        not unresolved(journal) and not store.pending_promotions(),
        "layout_s_recovery_unresolved",
    )
    journal.update(
        rolled_back=True,
        public_restored_sha=heads["public"],
        staging_restored_sha=heads["staging"],
    )
    store._connection.execute("BEGIN IMMEDIATE")
    try:
        _save(store, job, journal)
        store._connection.execute(
            "UPDATE collection_jobs SET state='blocked' WHERE job_id=?", (job,)
        )
        store._connection.execute("COMMIT")
    except BaseException:
        store._connection.execute("ROLLBACK")
        raise
    raise p.PipelineError("layout_s_publication_rolled_back")


def finalize_retirements(store, journal, job):
    if journal.get("migration"):
        store._connection.execute(
            "CREATE TABLE IF NOT EXISTS layout_s_destinations (repo_id TEXT PRIMARY KEY)"
        )
        store._connection.executemany(
            "INSERT OR IGNORE INTO layout_s_destinations VALUES (?)",
            [(journal[p]["repo"],) for p in ("staging", "public")],
        )
        store._connection.execute(
            "CREATE TABLE IF NOT EXISTS layout_s_retirements "
            "(repo_id TEXT,path TEXT,release_id TEXT,PRIMARY KEY(repo_id,path))"
        )
        for phase in ("staging", "public"):
            store._connection.executemany(
                "INSERT OR IGNORE INTO layout_s_retirements VALUES (?,?,?)",
                [(journal[phase]["repo"], name, job) for name in journal["retired"]],
            )


def publish_s(
    settings,
    store,
    *,
    job_id,
    manifest,
    root,
    dry_run=False,
    api=None,
    migration=False,
    withdrawal=False,
    withdrawal_queue=None,
    superseded=(),
):
    options = dict(
        job_id=job_id,
        manifest=manifest,
        root=root,
        dry_run=dry_run,
        api=api,
        migration=migration,
        withdrawal=withdrawal,
        withdrawal_queue=withdrawal_queue,
        superseded=superseded,
    )
    # Successful row-level S verifications of the same bound content are not
    # repeated within this invocation (local, parents, staging, public).
    with s.verification_memo():
        return _publish_s_metered(settings, store, options)


def _publish_s_metered(settings, store, options):
    dry_run = options["dry_run"]
    if not dry_run:
        # Measurement only (publish-speedup PR0): per-stage Hub calls, downloads,
        # bytes and CPU time of this invocation, including any forward repair.
        outer = metrics._current.get() is None
        with metrics.metering() as meter:
            result = _publish_s(settings, store, **options)
        if outer and isinstance(result, dict) and result.get("state") == "published":
            result = {**result, "metrics": meter.snapshot()}
        return result
    from ..storage.parquet import _safe_path

    cache = settings.cache_dir
    _safe_path(cache)
    cache.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix="layout-s-preview-", dir=cache
    ) as directory:
        return _publish_s(
            settings, store, **options, source_spool=Spool(Path(directory))
        )


def _publish_s(
    settings,
    store,
    *,
    job_id,
    manifest,
    root,
    dry_run,
    api,
    migration,
    withdrawal,
    withdrawal_queue,
    superseded,
    source_spool=None,
):
    from .. import pipeline as p, accumulation as a
    from .activate import _atomic_write

    p._require(
        settings.hf_visibilities.get("market") == "public",
        "batch_requires_public_market",
    )
    m = manifest
    proof = m["quality"].get("layout_s_withdrawal")
    p._require(
        m["schema_version"] == s.RELEASE
        and (m["release_kind"] == "migration") == migration
        and (proof is not None) == withdrawal
        and not (withdrawal and migration),
        "layout_s_candidate_required",
    )
    if withdrawal:
        from .withdraw_s import verify_current_withdrawals

        p._verify_workspace(settings, m)
    if withdrawal and not dry_run:
        from .withdraw_s import KIND

        row = store._connection.execute(
            "SELECT data FROM collection_jobs WHERE job_id=?", (job_id,)
        ).fetchone()
        prepared = json.loads(row[0]) if row else {}
        p._require(
            prepared.get("kind") == KIND
            and prepared.get("snapshot_digest") == manifest_digest(m),
            "layout_s_withdrawal_authority_changed",
        )
    p._verify_local(root, m)
    parent = p._trusted_published_manifest(
        settings, store, m["parent_snapshot"]["release_id"]
    )
    p._require(
        manifest_digest(parent) == m["parent_snapshot"]["digest"],
        "layout_s_parent_untrusted",
    )
    if migration:
        p._require(
            parent["schema_version"] == "kapa-runtime-release/2",
            "layout_s_v2_active_required",
        )
    else:
        p._require(parent["schema_version"] == s.RELEASE, "layout_s_migration_required")
        if not withdrawal:
            inherited = [
                ref
                for ref in m["release_packs"]
                if ref["producer_release_id"] != job_id
            ]
            p._require(
                inherited == parent["release_packs"]
                and len(m["release_packs"]) == len(inherited) + 1,
                "layout_s_immutable_producer_conflict",
            )
            p._require(
                m["withdrawn_observations"] == parent["withdrawn_observations"]
                and s.tombstones(m) == s.tombstones(parent),
                "layout_s_withdrawal_maintenance_required",
            )
        for base, leaves in parent["routing"].items():
            p._require(
                base in m["routing"] and set(leaves) <= set(m["routing"][base]),
                "layout_s_routing_changed",
            )
    from .snapshot import published_digest
    from .s_accumulation import withdrawals

    recorded = withdrawals(store)
    if withdrawal:
        before, after = (
            set(parent["withdrawn_observations"]),
            set(m["withdrawn_observations"]),
        )
        p._require(
            before < after and after == before | recorded,
            "layout_s_withdrawal_reconciliation_required",
        )
    else:
        p._require(
            recorded <= set(m["withdrawn_observations"]),
            "layout_s_withdrawal_maintenance_required",
        )
    for ref in m["release_packs"]:
        producer = ref["producer_release_id"]
        if producer == job_id:
            row = store._connection.execute(
                "SELECT data FROM collection_jobs WHERE job_id=?", (job_id,)
            ).fetchone()
            frozen = json.loads(row[0]) if row else {}
            # Existing built jobs predate producer_utc_year. Their ledger digest
            # already binds the exact path/bytes; never re-date a frozen producer.
            year = (
                frozen.get("producer_utc_year", ref["path"].split("/")[2])
                if frozen.get("snapshot_digest") == manifest_digest(m)
                else datetime.now(timezone.utc).year
            )
            p._require(
                ref["path"].split("/")[2] == str(year),
                "layout_s_publication_year_changed",
            )
        else:
            bound = published_digest(store, producer)
            p._require(
                m["quality"].get("producer_bindings", {}).get(producer) == bound,
                "layout_s_producer_untrusted",
            )
    p._require(
        a._terms(p._policy(settings)) == m["quality"]["terms_evidence"],
        "terms_changed_rebuild_required",
    )
    staging, public = (
        p._publisher(settings, api, staging=True),
        p._publisher(settings, api),
    )
    metrics.counted(staging)
    metrics.counted(public)
    # This invocation's commits are immutable and unique: reuse pinned tree,
    # metadata, plans and receipt-served attributes per commit (ADR-0016).
    staging.reuse_pinned_reads = public.reuse_pinned_reads = True
    staging.verification_session = public.verification_session
    cache = settings.cache_dir / (job_id + "-layout-s")
    spool = Spool(settings.state_db.parent / "publication-spool")
    if public.verification_session is not None and not dry_run:
        # Exact-commit download receipts survive an interrupted invocation, and
        # the frozen spool is a second content-addressed source (ADR-0014).
        public.verification_session.bind_ledger(store, sources=(spool,))
    journal = _load(store, job_id)
    if journal is not None:
        _check_replay_targets(settings, journal)
    if migration:
        _require_migration_targets(parent, staging, public)
        # Frozen candidates can predate the per-role history check in prepare().
        history = {
            legacy["release_id"]
            for legacy in _migration_history(settings, store, staging, public)
        }
        for ref in m["release_packs"]:
            producer = ref["producer_release_id"]
            if producer not in history:
                _require_migration_origin(settings, store, producer, staging, public)
    p._require(
        not journal or not journal.get("operator_review"),
        "layout_s_operator_review_required",
    )

    def guard():
        if withdrawal:
            from .withdraw_s import check_withdrawal_parent

            verify_current_withdrawals(store, m)
            return check_withdrawal_parent(
                settings,
                store,
                parent,
                job_id,
                preview_superseded=superseded if dry_run else (),
            )
        check_parent(
            store,
            m["parent_snapshot"],
            active_path=settings.active_manifest,
            publication_job=job_id,
        )
        return False

    recovering_parent = guard()
    stage_pin, public_pin = (
        parent.get("staging_revision"),
        parent["hugging_face_revisions"],
    )
    source_spool = source_spool or spool
    if journal is None:
        if withdrawal:
            stage_old, stage_parent, stage_retained = _baseline(
                settings,
                store,
                staging,
                pinned=(parent, stage_pin),
                source_spool=source_spool,
            )
            public_old, public_parent, public_retained = _baseline(
                settings,
                store,
                public,
                pinned=(parent, public_pin[0]),
                source_spool=source_spool,
            )
            p._require(
                len(public_pin) == 1
                and _matches_historical_pin(
                    public_pin[0], public.repo_id, public_parent
                ),
                "layout_s_parent_head_changed",
            )
            staging._require_head(stage_parent)
            public._require_head(public_parent)
        else:
            stage_old, stage_parent, stage_retained = _baseline(
                settings, store, staging, source_spool=source_spool
            )
            public_old, public_parent, public_retained = _baseline(
                settings, store, public, source_spool=source_spool
            )
        if not migration:
            # The local actual budget used this exact ACTIVE inventory. Prove
            # both live parents serve those same bytes before freezing a write.
            # A byte-identical restoration can legitimately have a new SHA.
            expected = {ref["path"]: ref["sha256"] for ref in s.inventory(parent)}
            for tree in (stage_old, public_old):
                p._require(
                    {
                        n: fp.identity(b)[1]
                        for n, b in tree.items()
                        if n != ".gitattributes"
                    }
                    == expected,
                    "layout_s_parent_head_changed",
                )
        payloads = {
            f["path"]: fp.FilePayload.checked(
                root / relative_path(f["path"]), f["sha256"]
            )
            for f in s.inventory(m)
        }
        payloads["manifests/release.json"] = dumps_manifest(m).encode()
        if ".gitattributes" in public_old:
            payloads[".gitattributes"] = public_old[".gitattributes"]
        p._require(
            fp.equal(stage_old.get(".gitattributes"), public_old.get(".gitattributes")),
            "layout_s_attributes_differ",
        )
        retired = (set(stage_old) | set(public_old)) - set(payloads)
        if not migration:
            p._require(
                not any(
                    n.startswith(
                        (
                            "data/observations/",
                            "manifests/coverage/",
                            "data/asset_type=",
                        )
                    )
                    for n in retired
                ),
                "layout_s_migration_required",
            )
        # Only exact known, fully verified old bytes may be retired. No prefix grants authority.
        folders = _folders(retired) if migration else {}
        mapped_retirements = set().union(set(), *map(set, folders.values()))
        mapped_retirements.update(
            name
            for name in retired
            if name == "quality/summary.json" or name.startswith("schemas/")
        )
        p._require(
            not migration or retired <= mapped_retirements,
            "layout_s_unmapped_legacy_path",
        )
        if withdrawal:
            from .withdraw_s import assert_transition

            withdrawal_paths = assert_transition(
                parent, m, public_old, payloads, store, queue=withdrawal_queue
            )
        for name in set(stage_old) & set(public_old):
            if name.startswith("data/"):
                p._require(
                    fp.equal(stage_old[name], public_old[name]),
                    "immutable_path_conflict",
                )
        overlaps = {
            "staging": {**stage_old, **payloads},
            "public": {**public_old, **payloads},
        }
        plans = {}
        for phase, writer, old, parent_sha in (
            ("staging", staging, stage_old, stage_parent),
            ("public", public, public_old, public_parent),
        ):
            target = overlaps[phase] if migration else payloads
            tombstones = sorted(set(old) - set(target))
            extra = (
                {
                    "_withdrawal": _s_withdrawal_intent(
                        store,
                        job_id,
                        phase,
                        writer,
                        parent_sha,
                        proof,
                        preview=True,
                        paths=withdrawal_paths,
                    )
                }
                if withdrawal
                else {}
            )
            with metrics.stage("B_preview_delta"):
                _, counts = writer._delta_plan(
                    target, parent_sha, cache, tombstones, folder_deletes={}, **extra
                )
            cleanup = None
            if migration:
                phase_retired = sorted(set(target) - set(payloads))
                with metrics.stage("B_preview_delta"):
                    _, cleanup = writer._delta_plan(
                        payloads,
                        parent_sha,
                        cache,
                        phase_retired,
                        folder_deletes=_folders(phase_retired),
                        preview_tree=target,
                    )
            plans[phase] = dict(add=counts, cleanup=cleanup) if migration else counts
        tag_heads = (
            {
                phase: _retired_tag_head(settings, store, writer, parent, old, cache)
                for phase, writer, parent, old in (
                    ("staging", staging, stage_parent, stage_old),
                    ("public", public, public_parent, public_old),
                )
            }
            if migration
            else {}
        )
        if dry_run:
            return dict(
                state="planned",
                dry_run=True,
                release_id=job_id,
                **plans,
                retired_files=len(retired),
                directory_delete_operations=len(folders),
                v2_final=tag_heads if migration else None,
            )
        entries = spool.freeze(payloads)
        overlap_entries = {
            phase: spool.freeze(tree) for phase, tree in overlaps.items()
        }
        journal = dict(
            kind="layout-s",
            migration=migration,
            manifest=m,
            plans=plans,
            tag_heads=tag_heads,
            inventory=entries,
            inventory_digest=inventory_digest(entries),
            overlaps=overlap_entries,
            staging_restore=spool.freeze(stage_old),
            public_restore=spool.freeze(public_old),
            retired=sorted(retired),
            folders=folders,
            staging_retained=stage_retained,
            public_retained=public_retained,
            staging=dict(
                repo=staging.repo_id,
                parent=stage_parent,
                tombstones=[] if migration else sorted(set(stage_old) - set(payloads)),
            ),
            public=dict(
                repo=public.repo_id,
                parent=public_parent,
                tombstones=[] if migration else sorted(set(public_old) - set(payloads)),
            ),
        )
        if withdrawal:
            journal["withdrawal"] = proof
            journal["withdrawal_paths"] = withdrawal_paths
        _save(store, job_id, journal)
    else:
        p._require(not dry_run, "recovery_required")
        p._require(
            journal.get("kind") == "layout-s"
            and journal["manifest"] == m
            and journal["migration"] == migration
            and journal.get("withdrawal") == proof
            and not journal.get("rolled_back"),
            "layout_s_journal_conflict",
        )
        p._require(
            journal["staging"]["repo"] == staging.repo_id
            and journal["public"]["repo"] == public.repo_id,
            "publication_target_changed",
        )
        if recovering_parent:
            p._require(
                _matches_historical_pin(
                    stage_pin, staging.repo_id, journal["staging"]["parent"]
                )
                and len(public_pin) == 1
                and _matches_historical_pin(
                    public_pin[0], public.repo_id, journal["public"]["parent"]
                ),
                "layout_s_parent_head_changed",
            )
            if not journal["public"].get("attempted"):
                public._require_head(journal["public"]["parent"])
    _transition(store, job_id, m)
    payloads = spool.replay(
        journal["inventory"], journal["inventory_digest"], staging, file_backed=True
    )

    def overlap_for(phase, writer):
        if not migration:
            return payloads
        entries = journal.get("overlaps", {}).get(phase, journal.get("overlap"))
        return spool.replay(
            entries, inventory_digest(entries), writer, file_backed=True
        )

    stage_overlap, public_overlap = (
        overlap_for("staging", staging),
        overlap_for("public", public),
    )
    candidate_hash = fp.identity(payloads["manifests/release.json"])[1]
    baseline = baseline_proof = None
    if migration and not journal.get("public_cleanup", {}).get("attempted"):
        # This is a parent we did not write. Verify it before ANY cleanup and
        # keep failures outside the owned-S recovery/restore path.
        try:
            baseline = spool.replay(
                journal["public_restore"],
                inventory_digest(journal["public_restore"]),
                public,
                file_backed=True,
            )
            baseline_proof = _verify_s_baseline(
                public, journal["public"]["parent"], baseline, cache
            )
        except InventoryMismatch as exc:
            if exc.confirmed:
                raise p.PipelineError("layout_s_baseline_verification_failed") from None
            raise
        except Exception as exc:
            reason = _error_reason(exc)
            if reason in TRANSIENT and not isinstance(exc, PublishError):
                raise PublishError("Baseline read unavailable", reason=reason) from None
            raise
    if migration:
        for phase, writer in (("staging", staging), ("public", public)):
            # On resume, verify the original tag, not the partially advanced head.
            _tag(
                writer,
                journal[phase]["parent"],
                tag_head=journal.get("tag_heads", {}).get(phase),
            )
            journal[phase + "_tagged"] = True
            _save(store, job_id, journal)
    parent_files = (
        [
            dict(f, data_schema_version=parent["data_schema_version"])
            for f in s.inventory(parent)
        ]
        if parent["schema_version"] == s.RELEASE
        else []
    )

    def checked(writer, sha, envelope, expected):
        with metrics.stage("E_verify"):
            return _checked(writer, sha, envelope, expected)

    def _checked(writer, sha, envelope, expected):
        phase = "staging" if writer.repo_id == staging.repo_id else "public"
        # Trusted owner evidence for exactly the paths this commit must hold
        # (ADR-0015 item 4): the ledger owners plus the trusted S parent's
        # complete inventory. Current paths may use the unchanged-file shortcut
        # (hash, rows and schema must match), overlap-only paths stay required
        # retained files, and paths the batch deleted are never demanded.
        previous = [
            f
            for f in [*journal[phase + "_retained"], *parent_files]
            if f["path"] in expected
        ]
        try:
            report = writer.verify(
                sha, envelope, cache, previous_files=previous, evidence_store=store
            )
        except Exception as exc:
            if isinstance(exc, PublishError) and exc.reason in TRANSIENT:
                raise
            writer._verify_inventory_bytes(sha, expected, cache)
            verification_failure(
                store, job_id, journal, phase, sha, ["verify", error_category(exc)]
            )
            raise PublishError(
                "Byte-identical verification failed; resume same job",
                reason="layout_s_verification_incomplete",
            ) from None
        if not report.passed:
            try:
                writer._verify_inventory(sha, expected, cache)
            except InventoryMismatch as exc:
                if exc.confirmed:
                    raise
                writer._verify_inventory_bytes(sha, expected, cache)
                verification_failure(
                    store, job_id, journal, phase, sha, "unconfirmed-mismatch"
                )
                raise PublishError(
                    "Unconfirmed mismatch; resume same job",
                    reason="layout_s_verification_incomplete",
                ) from None
            except Exception as exc:
                if isinstance(exc, PublishError) and exc.reason in TRANSIENT:
                    raise
                # Inspection failure is not corruption. A separate physical-only
                # proof can bound repeated deterministic failures without repair.
                writer._verify_inventory_bytes(sha, expected, cache)
                verification_failure(
                    store, job_id, journal, phase, sha, ["inspect", error_category(exc)]
                )
                raise PublishError(
                    "Byte-identical inspection failed; resume same job",
                    reason="layout_s_verification_incomplete",
                ) from None
            category = hashlib.sha256(
                json.dumps(report.errors, sort_keys=True).encode()
            ).hexdigest()
            verification_failure(
                store, job_id, journal, phase, sha, "report-" + category
            )
            raise PublishError(
                "S verification incomplete; resume same job",
                reason="layout_s_verification_incomplete",
            )
        # A successful intermediate envelope must not reset a persistent final
        # envelope failure on the same byte-identical commit. Finalization drops
        # the journal; only explicit operator review resets retained counters.
        writer._require_head(sha)
        record_verified(store, job_id, journal, phase, writer, sha, expected, report)
        return report

    def cleanup_parent(phase):
        cleanup = journal[phase + "_cleanup"]
        # A selected-tree repair may already have superseded the overlap
        # repair. Its immutable historical receipt still names the add pin.
        repairs = [
            *journal.get("repair_history", []),
            journal.get(phase + "_repair", {}),
        ]
        overlap_sha = next(
            (
                r["sha"]
                for r in reversed(repairs)
                if r.get("target") == "overlap"
                and r.get("repo") == journal[phase]["repo"]
                and r.get("sha")
            ),
            journal[phase].get("sha"),
        )
        if not overlap_sha or cleanup["parent"] != overlap_sha:
            operator_stop(store, job_id, journal, "cleanup_parent_changed")
        return overlap_sha

    def withdrawal_authority(phase, writer):
        if withdrawal:
            return _s_withdrawal_intent(
                store, job_id, phase, writer, journal[phase]["parent"], proof
            )
        return None

    def cleanup_record(phase, writer, overlap, parent):
        record = journal.get(phase + "_cleanup")
        if record and record["parent"] != parent and record.get("attempted"):
            operator_stop(store, job_id, journal, "cleanup_parent_changed")
        if not record or record["parent"] != parent:
            removed = sorted(set(overlap) - set(payloads))
            journal[phase + "_cleanup"] = dict(
                repo=writer.repo_id,
                parent=parent,
                tombstones=removed,
                folders=_folders(removed),
            )
            _save(store, job_id, journal)

    try:
        stage_cleanup = migration and journal.get("staging_cleanup", {}).get(
            "attempted"
        )
        stage_repair = journal.get("staging_repair")
        if not stage_cleanup:
            if stage_repair:
                stage_sha = repair_commit(
                    store,
                    job_id,
                    journal,
                    "staging",
                    staging,
                    payloads,
                    stage_overlap,
                    cache,
                    guard,
                )
            else:
                stage_sha = _commit(
                    store,
                    job_id,
                    journal,
                    "staging",
                    staging,
                    stage_overlap,
                    journal["staging"]["parent"],
                    cache,
                    guard,
                    withdrawal=withdrawal_authority("staging", staging),
                )
            staged_overlap = _envelope(m, staging.repo_id, stage_sha, candidate_hash)
            report = checked(staging, stage_sha, staged_overlap, stage_overlap)
        else:
            stage_sha = cleanup_parent("staging")
        stage_final = stage_sha
        if migration and stage_repair and stage_repair["target"] == "selected":
            stage_final = repair_commit(
                store,
                job_id,
                journal,
                "staging",
                staging,
                payloads,
                stage_overlap,
                cache,
                guard,
            )
        elif migration:
            cleanup_record("staging", staging, stage_overlap, stage_sha)
            stage_final = _commit(
                store,
                job_id,
                journal,
                "staging_cleanup",
                staging,
                payloads,
                stage_sha,
                cache,
                guard,
            )
        staged = _envelope(m, staging.repo_id, stage_final, candidate_hash)
        if migration:
            report = checked(staging, stage_final, staged, payloads)

        # Otherwise the overlap IS the selected tree and stage_final == stage_sha:
        # the pass above verified this exact envelope and recorded its receipt.
        def promotion_guard():
            guard()
            staging._require_head(stage_final)

        public_cleanup = migration and journal.get("public_cleanup", {}).get(
            "attempted"
        )
        public_repair = journal.get("public_repair")
        if not public_cleanup:
            if migration:
                intent = _verified_s_overlay(
                    public,
                    staging,
                    report,
                    staged,
                    payloads,
                    public_overlap,
                    baseline,
                    journal["public"]["parent"],
                    cache,
                    baseline_proof=baseline_proof,
                )
            else:
                intent = _verified_promotion(
                    public.repo_id, staging, report, staged, payloads
                )
            if public_repair:
                public_sha = repair_commit(
                    store,
                    job_id,
                    journal,
                    "public",
                    public,
                    payloads,
                    public_overlap,
                    cache,
                    promotion_guard,
                    intent=intent,
                )
            else:
                public_sha = _commit(
                    store,
                    job_id,
                    journal,
                    "public",
                    public,
                    public_overlap,
                    journal["public"]["parent"],
                    cache,
                    promotion_guard,
                    intent=intent,
                    withdrawal=withdrawal_authority("public", public),
                )
            if migration:
                intermediate = _envelope(m, public.repo_id, public_sha, candidate_hash)
                checked(public, public_sha, intermediate, public_overlap)
            # A non-migration commit holds only the selected tree; the final
            # envelope below is its single pass (same receipt as before).
        else:
            public_sha = cleanup_parent("public")
        if migration and public_repair and public_repair["target"] == "selected":
            intent = _verified_promotion(
                public.repo_id, staging, report, staged, payloads
            )
            public_sha = repair_commit(
                store,
                job_id,
                journal,
                "public",
                public,
                payloads,
                public_overlap,
                cache,
                promotion_guard,
                intent=intent,
            )
        elif migration:
            cleanup_record("public", public, public_overlap, public_sha)
            intent = _verified_promotion(
                public.repo_id, staging, report, staged, payloads
            )
            public_sha = _commit(
                store,
                job_id,
                journal,
                "public_cleanup",
                public,
                payloads,
                public_sha,
                cache,
                promotion_guard,
                intent=intent,
            )
        final = _envelope(
            m,
            public.repo_id,
            public_sha,
            candidate_hash,
            dict(repo_id=staging.repo_id, commit_sha=stage_final),
        )
        checked(public, public_sha, final, payloads)
    except InventoryMismatch as mismatch:
        writers = {"public": public, "staging": staging}
        overlaps = {"public": public_overlap, "staging": stage_overlap}
        acknowledge_unknowns(store, job_id, journal, writers, payloads, overlaps, cache)
        phase = next(
            (
                name
                for name, writer in writers.items()
                if writer.repo_id == mismatch.repo_id
            ),
            None,
        )
        if not mismatch.confirmed or phase is None:
            operator_stop(store, job_id, journal, "unconfirmed_integrity_signal")
        writer = writers[phase]
        # Repair ONLY our acknowledged S commit from the exact frozen inventory.
        # Parent/baseline failures never reach this branch. Every repair is capped.
        refused = prepare_forward_repair(
            store,
            job_id,
            journal,
            phase,
            writer,
            payloads,
            overlaps[phase],
            cache,
            mismatch.commit_sha,
        )
        if not refused:
            return publish_s(
                settings,
                store,
                job_id=job_id,
                manifest=m,
                root=root,
                api=api,
                migration=migration,
                withdrawal=withdrawal,
            )
        if not migration or any(
            journal.get(k + "_cleanup", {}).get("attempted") for k in writers
        ):
            operator_stop(store, job_id, journal, refused)
        journal["rollback_requested"] = True
        _save(store, job_id, journal)
        try:
            resume_rollback(settings, store, job_id, journal, api)
        except p.PipelineError as exc:
            if exc.error_code == "layout_s_publication_rolled_back":
                raise p.PipelineError("layout_s_integrity_failure_restored") from None
            raise
    except PublishError as exc:
        if exc.reason in ("layout_s_foreign_head", "layout_s_unowned_path"):
            operator_stop(store, job_id, journal, exc.reason)
        raise
    if withdrawal:
        verify_current_withdrawals(store, m)
    p._require(not unresolved(journal), "layout_s_recovery_unresolved")
    public._require_head(public_sha)
    staging._require_head(stage_final)
    journal["final_manifest"] = final
    _save(store, job_id, journal)
    _atomic_write(
        root / "manifests/release.json", fp.read(payloads["manifests/release.json"])
    )
    p._verify_local(root, final)
    _atomic_write(
        settings.manifests_dir / (job_id + ".json"), dumps_manifest(final).encode()
    )
    store.record_snapshot(
        final, loader=lambda name: (root / relative_path(name)).read_bytes()
    )
    _transition(store, job_id, m, final)
    finalize_retirements(store, journal, job_id)
    from .s_accumulation import finalize_job

    finalize_job(store, job_id)
    return dict(state="published", release_id=job_id, commit_sha=public_sha)
