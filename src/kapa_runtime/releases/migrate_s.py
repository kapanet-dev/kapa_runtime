# SPDX-License-Identifier: AGPL-3.0-only
"""Explicit in-place S migration. Preview is the default; never recollect evidence."""

from __future__ import annotations

import copy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from . import layout_s as s
from .activate import _atomic_write
from .manifest import (
    GITHUB_ORG,
    build_manifest,
    dumps_manifest,
    historical_hf_revision,
    manifest_digest,
    relative_path,
)
from .manifest_v2 import resolve_snapshot, key, KEY
from .publish_s import (
    _baseline,
    _migration_history,
    _require_migration_origin,
    _require_migration_targets,
    publish_s,
)
from .snapshot import _install_directory, materialize, check_parent, published_digest
from ..dataset_card import public_market_repo_id
from ..storage.parquet import schema_for, _safe_path
from ..storage.state import StateStore, _dump


def legacy_rows(p, payloads):
    """Exact original normalized rows, no parser or registry replay."""
    rows = []
    for f in p["files"]:
        body = payloads[f["path"]]
        s.require(
            hashlib.sha256(body).hexdigest() == f["sha256"],
            "Legacy source hash mismatch",
        )
        reader = pq.ParquetFile(pa.BufferReader(body))
        s.require(
            reader.schema_arrow.equals(schema_for(p["schema"]), check_metadata=True),
            "Legacy source schema mismatch",
        )
        from .hf import _check_parquet_expansion

        _check_parquet_expansion(reader.metadata)
        count = 0
        for batch in reader.iter_batches(batch_size=128, use_threads=False):
            for field in batch.schema:
                if pa.types.is_timestamp(field.type):
                    i = batch.schema.get_field_index(field.name)
                    batch = batch.set_column(
                        i, field.name, batch.column(i).cast(pa.timestamp("us"))
                    )
            for row in batch.to_pylist():
                for n in ("first_seen_at", "last_seen_at"):
                    row[n] = row[n].replace(tzinfo=timezone.utc)
                rows.append(row)
                count += 1
        s.require(count == f["rows"], "Legacy source count mismatch")
    s.require(len(rows) == p["rows"], "Legacy observation count mismatch")
    return rows


def prepare(settings, store, parent, root, *, release_id, api, created_at=None):
    from .. import pipeline as p, accumulation as a

    p._require(
        parent["schema_version"] == "kapa-runtime-release/2",
        "layout_s_v2_active_required",
    )
    p._verify_local(settings.snapshots_dir / parent["release_id"], parent)
    stage, public = (
        p._publisher(settings, api, staging=True),
        p._publisher(settings, api),
    )
    _require_migration_targets(parent, stage, public)
    history = {
        m["release_id"]: m for m in _migration_history(settings, store, stage, public)
    }
    stage.verification_session = public.verification_session
    stage_bytes, _, _ = _baseline(settings, store, stage)
    public_bytes, _, _ = _baseline(settings, store, public)
    payloads = dict(stage_bytes)
    for name, body in public_bytes.items():
        p._require(
            not name.startswith("data/")
            or name not in payloads
            or payloads[name] == body,
            "immutable_path_conflict",
        )
        payloads[name] = body
    # Resolve all trusted roots, including retained/reobserved observations, not just ACTIVE.
    observations, bindings = {}, {}
    tombstones = set()
    for repo in (stage.repo_id, public.repo_id):
        p._retained_owners(settings, store, repo, tombstones=tombstones)
    for m in history.values():

        def load(name):
            local = settings.snapshots_dir / m["release_id"] / relative_path(name)
            _safe_path(local)
            if local.is_file():
                return local.read_bytes()
            from .hf import download_bytes

            ref = historical_hf_revision(m["hugging_face_revisions"], public.repo_id)
            p._require(ref is not None, "layout_s_origin_untrusted")
            return download_bytes(
                public.api,
                public.repo_id,
                name,
                revision=ref["commit_sha"],
                cache_dir=settings.cache_dir / "layout-s-origins",
                token=public._read_token,
            )

        resolved = resolve_snapshot(m, load)
        for part in resolved["selected_partitions"]:
            producer = part["producer_release_id"]
            if producer not in bindings:
                if producer not in history:
                    _require_migration_origin(settings, store, producer, stage, public)
                bindings[producer] = published_digest(store, producer)
            bound = bindings[producer]
            p._require(
                part["origin_digest"] in (None, bound)
                and (
                    part["origin_digest"] is not None
                    or part["producer_release_id"] == m["release_id"]
                ),
                "layout_s_origin_untrusted",
            )
            normalized = {**part, "origin_digest": bound}
            oid = part["observation_id"]
            p._require(
                oid not in observations or observations[oid] == normalized,
                "immutable_path_conflict",
            )
            observations[oid] = normalized
    # Every legacy data descendant must map to exactly one authenticated observation.
    mapped = {}
    withdrawn = set()
    for oid, part in observations.items():
        for f in part["files"]:
            p._require(
                f["path"] not in mapped or mapped[f["path"]] == oid,
                "layout_s_ambiguous_legacy_path",
            )
            mapped[f["path"]] = oid
            if f["path"] in tombstones:
                withdrawn.add(oid)
    live_data = {
        n for n in payloads if n.startswith("data/") and n.endswith(".parquet")
    }
    p._require(live_data <= set(mapped), "layout_s_unmapped_legacy_data")
    p._require(
        not {n for n in tombstones if n.startswith("data/")} - set(mapped),
        "layout_s_ambiguous_tombstone",
    )
    groups = {}
    for oid, part in sorted(observations.items()):
        if oid in withdrawn:
            continue
        p._require(
            all(f["path"] in payloads for f in part["files"]),
            "layout_s_retained_bytes_missing",
        )
        groups.setdefault(part["producer_release_id"], []).append(
            ({**part, "origin_digest": None}, legacy_rows(part, payloads))
        )
    packs, pack_bytes, converted = [], {}, {}
    for producer, values in sorted(groups.items()):
        publication = [
            event["at"]
            for event in store.get_release(producer)["guard_evidence"]
            if event["state"] == "published"
            and event["evidence"].get("commit_reread") is True
        ]
        p._require(len(publication) == 1, "layout_s_producer_publication_time_required")
        published_at = datetime.fromisoformat(publication[0])
        p._require(
            published_at.utcoffset() is not None,
            "layout_s_producer_publication_time_required",
        )
        year = published_at.astimezone(timezone.utc).year
        entry, body, parts = s.make_pack(producer, year, values)
        packs.append(entry)
        pack_bytes[entry["path"]] = body
        converted.update({part["observation_id"]: part for part in parts})
    parent_root = settings.snapshots_dir / parent["release_id"]
    resolved = resolve_snapshot(
        parent, lambda n: (parent_root / relative_path(n)).read_bytes()
    )
    selected = []
    for part in resolved["selected_partitions"]:
        p._require(
            part["observation_id"] not in withdrawn, "layout_s_withdrawn_selection"
        )
        converted_part = copy.deepcopy(converted[part["observation_id"]])
        converted_part["origin_digest"] = published_digest(
            store, part["producer_release_id"]
        )
        selected.append(converted_part)
    revision = p._git_revision(settings)
    siblings, warnings = p.workspace_guard.capture(settings)
    policy = p._policy(settings)
    p._require(
        policy.get("fixture_evidence", {}).get("passed") is True
        and policy["fixture_evidence"].get("github_revision") == revision,
        "build_evidence_required",
    )
    template = build_manifest(
        release_id=release_id,
        state="validated",
        files=[],
        created_at=created_at or datetime.now(timezone.utc),
        parser_version=parent["parser_version"],
        source_runs=sorted({v["run_id"] for v in observations.values()}),
        github_revisions={f"{GITHUB_ORG}/kapa_runtime": revision, **siblings},
        quality={
            "passed": True,
            "legal_verified": False,
            "terms_evidence": a._terms(policy),
            "migration_parent": manifest_digest(parent),
            "producer_bindings": {rid: published_digest(store, rid) for rid in groups},
        },
    )
    template["quality"]["layout_s_migration_date"] = template["created_at"][:10]
    template.update(
        release_kind="migration",
        parent_snapshot=dict(
            release_id=parent["release_id"], digest=manifest_digest(parent)
        ),
        batch_scope={"declared_pairs": []},
    )
    m, output = s.build(
        template,
        selected,
        resolved["coverage"]["declared"],
        packs,
        pack_bytes,
        withdrawn=withdrawn,
    )
    notice = s.card(
        m,
        output.__getitem__,
        market_repo_id=public_market_repo_id(settings),
        edition=settings.market_card_edition,
    )
    m["files"] = [
        dict(path="README.md", sha256=hashlib.sha256(notice).hexdigest(), rows=0)
    ]
    output["README.md"] = notice
    # Exact logical equality includes row identity, multiplicity, requested month and provenance.
    p._require(
        {key(v): (v["observation_id"], v["rows"], v["status"]) for v in selected}
        == {
            key(v): (v["observation_id"], v["rows"], v["status"])
            for v in resolved["selected_partitions"]
        },
        "layout_s_migration_equivalence_failed",
    )
    assert_legacy_equivalence(resolved, s.resolve(m, output.__getitem__), bindings)
    materialize(m, root, output.__getitem__, enabled=True)
    return m


def assert_legacy_equivalence(legacy, converted, bindings):
    """Independent coverage/provenance assertion, including gaps and previous links."""
    from .. import pipeline as p

    for name in ("declared", "observed", "zero", "not_collected"):
        p._require(
            {key(v) for v in legacy["coverage"][name]}
            == {key(v) for v in converted["coverage"][name]},
            "layout_s_coverage_equivalence_failed",
        )
    p._require(
        legacy["coverage"]["complete"] == converted["coverage"]["complete"],
        "layout_s_coverage_equivalence_failed",
    )
    fields = KEY | {
        "producer_release_id",
        "origin_digest",
        "observation_id",
        "run_id",
        "fetched_at",
        "status",
        "rows",
        "parser_version",
        "evidence_digest",
        "previous_observation",
    }
    expected = {}
    for part in legacy["selected_partitions"]:
        value = {n: part[n] for n in fields}
        value["origin_digest"] = bindings[part["producer_release_id"]]
        expected[key(part)] = value
    actual = {
        key(part): {n: part[n] for n in fields}
        for part in converted["selected_partitions"]
    }
    p._require(expected == actual, "layout_s_provenance_equivalence_failed")


def _finish_preparation(
    settings, store, parent, release_id, m, *, source=None, api=None
):
    """Install only a fully frozen, ledger-digest-bound candidate, atomically."""
    from .. import pipeline as p

    frozen = settings.data_root / "accumulation" / "frozen" / release_id
    missing = []
    for f in s.inventory(m):
        path = frozen / relative_path(f["path"])
        _safe_path(path)
        if path.exists():
            p._require(p._hash(path) == f["sha256"], "layout_s_frozen_evidence_changed")
        else:
            missing.append(f)
    if missing and source is None:
        cache = settings.cache_dir / "layout-s-prepare"
        _safe_path(cache)
        cache.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=cache) as temporary:
            rebuilt = prepare(
                settings,
                store,
                parent,
                Path(temporary) / "snapshot",
                release_id=release_id,
                api=api,
                created_at=m["created_at"],
            )
            p._require(
                manifest_digest(rebuilt) == manifest_digest(m),
                "layout_s_preparation_profile_changed",
            )
            return _finish_preparation(
                settings,
                store,
                parent,
                release_id,
                m,
                source=Path(temporary) / "snapshot",
                api=api,
            )
    for f in missing:
        body = (source / relative_path(f["path"])).read_bytes()
        p._require(
            hashlib.sha256(body).hexdigest() == f["sha256"],
            "layout_s_frozen_evidence_changed",
        )
        target = frozen / relative_path(f["path"])
        target.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(target, body)
    manifest_path = settings.manifests_dir / (release_id + ".json")
    _safe_path(manifest_path)
    if manifest_path.exists():
        p._require(
            manifest_digest(p._read_manifest(manifest_path)) == manifest_digest(m),
            "frozen_manifest_changed",
        )
    else:
        _atomic_write(manifest_path, dumps_manifest(m).encode())
    destination = settings.snapshots_dir / release_id
    _safe_path(destination)
    if destination.exists():
        p._verify_local(destination, m)
    else:
        _safe_path(settings.snapshots_dir)
        settings.snapshots_dir.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="layout-s-install-", dir=settings.snapshots_dir
        ) as temporary:
            candidate = Path(temporary) / "candidate"
            materialize(
                m,
                candidate,
                lambda n: (frozen / relative_path(n)).read_bytes(),
                enabled=True,
            )
            _install_directory(candidate, destination)
    store._connection.execute(
        "UPDATE collection_jobs SET state='built' WHERE job_id=?", (release_id,)
    )


def _cutover_blockers(settings, store, release_id, pending, apply):
    from .. import pipeline as p

    migration_jobs = set()
    blockers = {}
    releases = {row["release_id"]: row["state"] for row in store.list_releases()}
    jobs = store._connection.execute(
        "SELECT job_id,state,data FROM collection_jobs"
    ).fetchall()
    for rid, state, raw in jobs:
        data = json.loads(raw)
        if data.get("kind") == "layout-s-migration":
            migration_jobs.add(rid)
            if rid == release_id:
                continue
        if (
            state
            not in (
                "running",
                "paused",
                "built",
                "preparing",
                "blocked",
                "operator-review",
            )
            and releases.get(rid) != "published"
        ):
            continue
        p._id(rid)
        kind = (
            "layout-s-migration"
            if data.get("kind") == "layout-s-migration"
            else "legacy-batch"
        )
        cmd = []
        if kind == "legacy-batch" and state in ("running", "paused"):
            cmd.append(f"kapa-runtime collect-batch --job-id {rid}")
        if kind == "legacy-batch" and state in ("built", "running", "paused"):
            cmd.append(f"kapa-runtime publish-batch --job-id {rid}")
        if releases.get(rid) == "published":
            pending_publish = store._connection.execute(
                "SELECT 1 FROM batch_publications WHERE job_id=?", (rid,)
            ).fetchone()
            cmd = (
                [f"kapa-runtime publish-batch --job-id {rid}"]
                if kind == "legacy-batch" and pending_publish
                else []
            )
        if cmd or releases.get(rid) == "published":
            cmd.append(f"kapa-runtime activate --release-id {rid} --cumulative")
        if kind == "layout-s-migration" and state in ("preparing", "built"):
            cmd = [f"kapa-runtime migrate-layout-s --release-id {rid} --apply"]
        if kind == "layout-s-migration" and state == "operator-review":
            cmd = [f"kapa-runtime resume-layout-s-review --release-id {rid} --dry-run"]
        if kind == "layout-s-migration" and state == "blocked":
            cmd = [
                f"kapa-runtime retire-layout-s-migration --release-id {rid} --dry-run"
            ]
        blockers[rid] = dict(
            job_id=rid,
            kind=kind,
            state=state,
            next_commands=cmd,
            guidance="Use the same config."
            if cmd
            else "Stop for operator investigation.",
        )
    for rid, state in releases.items():
        if (
            rid in blockers
            or rid in migration_jobs
            or state
            not in (
                "draft",
                "collecting",
                "collected",
                "normalized",
                "validated",
                "uploaded-candidate",
                "published",
            )
        ):
            continue
        p._id(rid)
        blockers[rid] = dict(
            job_id=rid,
            kind="legacy-release",
            state=state,
            next_commands=[],
            guidance="If abandoned, stop. No approved retirement command exists. Only run the listed commands if this release is approved to publish.",
        )
        if state in ("published", "validated"):
            manifest_path = settings.manifests_dir / (rid + ".json")
            if not manifest_path.exists():
                continue  # still report the stranded release; no invented command
            m = p._read_manifest(manifest_path)
            if m["schema_version"] == "kapa-runtime-release/1":
                commands = (
                    [f"kapa-runtime publish --release-id {rid}"]
                    if state == "validated"
                    else []
                )
                blockers[rid]["next_commands"] = commands + [
                    f"kapa-runtime activate --release-id {rid}"
                ]
    if pending.exists():
        rid = p._id(pending.read_text(encoding="utf-8").strip())
        if rid in blockers:
            blockers[rid]["daily_pending"] = True
            blockers[rid]["guidance"] += (
                " Daily marker names this ID; finish with the same daily-run before cutover."
            )
        else:
            known = rid in releases or any(row[0] == rid for row in jobs)
            blockers[rid] = dict(
                job_id=rid,
                kind="daily-pending-marker",
                state="recorded" if known else "orphan",
                next_commands=["kapa-runtime daily-run"] if known else [],
                guidance="Investigate STOP and resume the same daily job."
                if known
                else "Marker has no collection job or release. Stop writers, inspect local evidence and back up before clearing a proven stale marker; do not start a replacement job.",
            )
    if blockers:
        code = (
            "layout_s_daily_pending"
            if pending.exists()
            else "layout_s_pending_legacy_releases"
        )
        result = dict(
            state="blocked",
            dry_run=not apply,
            error_code=code,
            release_id=release_id,
            pending_legacy_releases=sorted(blockers),
            blockers=[blockers[k] for k in sorted(blockers)],
        )
        if apply:
            error = p.PipelineError(code)
            error.blockers = result["blockers"]
            raise error
        return result
    return None


def migrate_layout_s(settings, *, release_id, dry_run=True, apply=False, api=None):
    from .. import pipeline as p

    p._id(release_id)
    try:
        p._check_identifiers(p._loaded_secrets(settings), release_id)
    except Exception:
        raise p.PipelineError("identifier_scan_failed") from None
    pending = settings.data_root / "daily" / "pending-job.txt"
    _safe_path(pending)
    # Only explicit apply grants write mode. dry_run=False alone is not consent.
    dry_run = not apply
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        store._connection.execute(
            "CREATE TABLE IF NOT EXISTS batch_publications "
            "(job_id TEXT PRIMARY KEY,data TEXT NOT NULL,digest TEXT NOT NULL)"
        )
        blocked = _cutover_blockers(settings, store, release_id, pending, apply)
        if blocked:
            return blocked
        parent = p._read_manifest(settings.active_manifest)
        from .batch import _check_replay_targets, _load

        journal = _load(store, release_id)
        if journal is not None:
            _check_replay_targets(settings, journal)
        p._require(
            not journal or not journal.get("operator_review"),
            "layout_s_operator_review_required",
        )
        if journal and journal.get("rollback_requested"):
            p._require(not dry_run, "recovery_required")
            from .publish_s import resume_rollback

            resume_rollback(settings, store, release_id, journal, api)
        release = store.get_release(release_id)
        if release and release["state"] in ("published", "active"):
            final = p._trusted_published_manifest(settings, store, release_id)
            p._require(
                final.get("release_kind") == "migration"
                and final["schema_version"] == s.RELEASE,
                "layout_s_migration_id_unavailable",
            )
            writer = p._publisher(settings, api, read_only=True)
            sha = final["hugging_face_revisions"][0]["commit_sha"]
            p._require(
                writer.verify(
                    sha,
                    final,
                    settings.cache_dir / "layout-s-finalize",
                    evidence_store=store,
                    historical=journal is None,
                ).passed,
                "layout_s_finalization_unverified",
            )
            writer._require_head(sha)
            if journal:
                p._require(not dry_run, "layout_s_migration_resume_required")
                p._require(
                    journal.get("final_manifest") == final, "layout_s_journal_conflict"
                )
                from .publish_s import finalize_retirements
                from .s_recovery import unresolved

                p._require(not unresolved(journal), "layout_s_recovery_unresolved")
                stage = p._publisher(settings, api, staging=True, read_only=True)
                pin = final["staging_revision"]
                p._require(
                    pin["repo_id"] == stage.repo_id == journal["staging"]["repo"]
                    and writer.repo_id == journal["public"]["repo"],
                    "publication_target_changed",
                )
                stage._require_head(pin["commit_sha"])
                writer._require_head(sha)
                finalize_retirements(store, journal, release_id)
                store._connection.execute(
                    "UPDATE collection_jobs SET state='published' WHERE job_id=?",
                    (release_id,),
                )
                store._connection.execute(
                    "DELETE FROM batch_publications WHERE job_id=?", (release_id,)
                )
            return dict(state="published", release_id=release_id, commit_sha=sha)
        check_parent(
            store,
            dict(release_id=parent["release_id"], digest=manifest_digest(parent)),
            active_path=settings.active_manifest,
            publication_job=release_id,
        )
        path = settings.manifests_dir / (release_id + ".json")
        destination = settings.snapshots_dir / release_id
        row = store._connection.execute(
            "SELECT state,data FROM collection_jobs WHERE job_id=?", (release_id,)
        ).fetchone()
        if row:
            data = json.loads(row[1])
            p._require(
                data.get("kind") == "layout-s-migration"
                and data["parent_digest"] == manifest_digest(parent),
                "layout_s_migration_binding_changed",
            )
            p._require(not dry_run, "layout_s_migration_resume_required")
            if journal:
                m = journal["manifest"]
            elif data.get("manifest_blob"):
                from .spool import Spool

                m = Spool(settings.state_db.parent / "publication-spool").read_document(
                    data["manifest_blob"]
                )
            else:
                m = p._read_manifest(path)
            p._require(
                manifest_digest(m) == data["snapshot_digest"], "frozen_manifest_changed"
            )
            if row[0] == "preparing":
                _finish_preparation(settings, store, parent, release_id, m, api=api)
        elif dry_run:
            cache = settings.cache_dir / "layout-s-preview"
            _safe_path(cache)
            cache.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=cache) as temporary:
                m = prepare(
                    settings,
                    store,
                    parent,
                    Path(temporary) / "snapshot",
                    release_id=release_id,
                    api=api,
                )
                preview = publish_s(
                    settings,
                    store,
                    job_id=release_id,
                    manifest=m,
                    root=Path(temporary) / "snapshot",
                    dry_run=True,
                    api=api,
                    migration=True,
                )
                return dict(preview, pending_legacy_releases=[])
        else:
            p._require(
                store.get_release(release_id) is None
                and not path.exists()
                and not destination.exists(),
                "layout_s_migration_id_unavailable",
            )
            # Preparation is local and atomic. A crash before installing the candidate can
            # rebuild from the same trusted v2 root, never adopt an incomplete directory.
            cache = settings.cache_dir / "layout-s-prepare"
            _safe_path(cache)
            cache.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=cache) as temporary:
                m = prepare(
                    settings,
                    store,
                    parent,
                    Path(temporary) / "snapshot",
                    release_id=release_id,
                    api=api,
                )
                # Preflight both destinations BEFORE persisting a job or creating tags.
                publish_s(
                    settings,
                    store,
                    job_id=release_id,
                    manifest=m,
                    root=Path(temporary) / "snapshot",
                    dry_run=True,
                    api=api,
                    migration=True,
                )
                from .spool import Spool

                blob = Spool(
                    settings.state_db.parent / "publication-spool"
                ).put_document(m)
                data = dict(
                    kind="layout-s-migration",
                    parent_digest=manifest_digest(parent),
                    snapshot_digest=manifest_digest(m),
                    manifest_blob=blob,
                    plan={"items": []},
                )
                # Checkpoint BEFORE any installed/frozen candidate files. A hard exit
                # can rebuild missing bytes only against this exact root/profile.
                store._connection.execute(
                    "INSERT INTO collection_jobs VALUES (?,'preparing',?)",
                    (release_id, _dump(data)),
                )
                _finish_preparation(
                    settings,
                    store,
                    parent,
                    release_id,
                    m,
                    source=Path(temporary) / "snapshot",
                    api=api,
                )
        return publish_s(
            settings,
            store,
            job_id=release_id,
            manifest=m,
            root=destination,
            api=api,
            migration=True,
        )
