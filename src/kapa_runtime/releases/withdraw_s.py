# SPDX-License-Identifier: AGPL-3.0-only
"""Explicit removal of permanently withdrawn observations from S head trees."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
from datetime import datetime, timezone

from . import layout_s as s
from .activate import _atomic_write
from .batch import _check_replay_targets, _load, finalize_published_s
from .manifest import (
    GITHUB_ORG,
    build_manifest,
    dumps_manifest,
    manifest_digest,
    relative_path,
)
from .manifest_v2 import KEY
from .publish_s import _matches_historical_pin, publish_s
from .s_accumulation import (
    admission_inputs,
    admitted_evidence,
    check_admission,
    install_snapshot,
    queue_record,
    queued_inputs,
    save_queue,
    withdrawals,
)
from .snapshot import check_parent, materialize, published_digest
from . import file_payload as fp
from .spool import Spool, inventory_digest
from ..dataset_card import public_market_repo_id
from ..storage.parquet import _safe_path
from ..storage.state import StateStore, _dump

VERSION = "kapa-s-withdrawal/2"
KIND = "layout-s-withdrawal"


def _pack_map(m):
    return {ref["path"]: ref for ref in m["release_packs"]}


def verify_retained_transition(settings, store, row, manifest, new, previous):
    from .. import pipeline as p, accumulation as a

    proof = manifest["quality"].get("layout_s_withdrawal")
    if not isinstance(proof, dict) or proof.get("version") not in (
        "kapa-s-withdrawal/1",
        VERSION,
    ):
        raise p.PipelineError("immutable_path_conflict")
    bound = a.digest(proof)
    p._require(
        any(
            event["state"] == "published"
            and event["evidence"].get("commit_reread") is True
            and event["evidence"].get("layout_s_withdrawal_sha256") == bound
            for event in row["guard_evidence"]
        ),
        "immutable_path_conflict",
    )
    parent = p._trusted_published_manifest(
        settings, store, manifest["parent_snapshot"]["release_id"]
    )
    old = _pack_map(parent).get(new["path"])
    changes = [v for v in proof["packs"] if v["new"] == new and v["old"] == old]
    p._require(
        old is not None
        and manifest_digest(parent) == manifest["parent_snapshot"]["digest"]
        and all(old.get(k) == v for k, v in previous.items())
        and len(changes) == 1
        and new["producer_release_id"] == old["producer_release_id"]
        and 0 < len(changes[0]["removed"])
        and set(changes[0]["removed"])
        <= set(manifest["withdrawn_observations"])
        - set(parent["withdrawn_observations"]),
        "immutable_path_conflict",
    )


def _selection(resolved, store):
    from .. import pipeline as p

    selected = {}
    for part in resolved["selected_partitions"]:
        digest = published_digest(store, part["producer_release_id"])
        p._require(
            part["origin_digest"] in (None, digest), "layout_s_producer_untrusted"
        )
        selected[part["observation_id"]] = {
            n: v for n, v in part.items() if n != "files"
        } | {"origin_digest": digest}
    return selected


def _witness(part):
    return {n: part[n] for n in KEY | {"observation_id", "producer_release_id"}}


def verify_current_withdrawals(store, manifest):
    from .. import pipeline as p

    p._require(
        withdrawals(store) <= set(manifest["withdrawn_observations"]),
        "layout_s_withdrawal_reconciliation_required",
    )


def _check_published_parent(settings, store, parent, job, *, activating=None):
    """Prove parent eligibility separately from pending journal reconciliation."""
    from .. import pipeline as p

    rid = parent["release_id"]
    row = store.get_release(rid)
    if row is None or row["state"] != "published":
        return False
    p._require(
        store._lock_fd is not None and not store.pending_promotions(),
        "layout_s_recovery_unresolved",
    )
    active_path = settings.active_manifest
    pointer = p._read_manifest(active_path)
    if activating is not None and pointer == activating:
        # The atomic pointer exchange can precede a crash in ledger finalization.
        active_path = active_path.with_name("previous.json")
        pointer = p._read_manifest(active_path)
    active = p._trusted_published_manifest(
        settings, store, pointer["release_id"], path=active_path
    )
    con = store._connection
    old_job = con.execute(
        "SELECT state,data FROM collection_jobs WHERE job_id=?", (rid,)
    ).fetchone()
    required = {rid, job} if activating is not None else {rid}
    p._require(
        parent["schema_version"] == active["schema_version"] == s.RELEASE
        and parent["release_kind"] == "batch"
        and "layout_s_withdrawal" not in parent["quality"]
        and parent["parent_snapshot"]
        == dict(release_id=active["release_id"], digest=manifest_digest(active))
        and store.get_release(active["release_id"])["state"] == "active"
        and published_digest(store, rid) == manifest_digest(parent)
        and old_job
        and old_job[0] == "published"
        and json.loads(old_job[1]).get("kind") is None
        and {
            r["release_id"] for r in store.list_releases() if r["state"] == "published"
        }
        == required
        and bool(withdrawals(store) - set(parent["withdrawn_observations"])),
        "layout_s_withdrawal_reconciliation_required",
    )
    return True


def check_withdrawal_parent(
    settings, store, parent, job, *, preview_superseded=(), activating=None
):
    """Only a preview may ignore journals independently proven safe to retire."""
    from .. import pipeline as p

    if not _check_published_parent(settings, store, parent, job, activating=activating):
        if activating is None:
            check_parent(
                store,
                dict(release_id=parent["release_id"], digest=manifest_digest(parent)),
                active_path=settings.active_manifest,
                publication_job=job,
                preview_superseded=preview_superseded,
            )
        return False
    pending = {
        r[0] for r in store._connection.execute("SELECT job_id FROM batch_publications")
    }
    allowed = {job, *preview_superseded} if activating is None else set()
    p._require(not pending - allowed, "layout_s_recovery_unresolved")
    return True


def activation_supersession(settings, store, final):
    """Bind the terminal ledger update to this exact, verified maintenance child."""
    from .. import pipeline as p

    rid = final["parent_snapshot"]["release_id"]
    row = store.get_release(rid)
    if row is None or row["state"] != "published":
        return None
    parent = p._trusted_published_manifest(settings, store, rid)
    job = final["release_id"]
    check_withdrawal_parent(settings, store, parent, job, activating=final)
    own = store._connection.execute(
        "SELECT state,data FROM collection_jobs WHERE job_id=?", (job,)
    ).fetchone()
    release = store.get_release(job)
    evidence = [
        e["evidence"] for e in release["guard_evidence"] if e["state"] == "published"
    ]
    from ..accumulation import digest

    p._require(
        final["parent_snapshot"]["digest"] == manifest_digest(parent)
        and own
        and own[0] == "published"
        and json.loads(own[1]).get("kind") == KIND
        and len(evidence) == 1
        and evidence[0].get("layout_s_withdrawal_sha256")
        == digest(final["quality"]["layout_s_withdrawal"]),
        "layout_s_withdrawal_authority_changed",
    )
    return rid


def verify_superseding_heads(settings, store, final, api):
    from .. import pipeline as p
    from .publish_s import _baseline

    expected = {f["path"]: f["sha256"] for f in s.inventory(final)}
    targets = []
    for phase, ref in (
        ("staging", final["staging_revision"]),
        ("public", final["hugging_face_revisions"][0]),
    ):
        writer = p._publisher(settings, api, staging=phase == "staging", read_only=True)
        tree, sha, _ = _baseline(settings, store, writer, pinned=(final, ref))
        p._require(
            {
                n: hashlib.sha256(b).hexdigest()
                for n, b in tree.items()
                if n != ".gitattributes"
            }
            == expected,
            "layout_s_baseline_unverified",
        )
        targets.append((writer, sha))
    for writer, sha in targets:
        writer._require_head(sha)


def _scope(parts):
    return (
        {s.current_base(p) for p in parts if p["rows"]},
        {p["lawd_code"][:2] for p in parts},
    )


def _current_base(name):
    return name.split("/bucket=")[0].removesuffix(".parquet")


def _sido(name):
    return name.rsplit("=", 1)[1].removesuffix(".parquet")


def _carried_selection(parent, resolved, changed_sidos):
    inherited = parent["quality"].get("layout_s_carried_selection", {}).get("files", {})
    self_sidos = {
        part["lawd_code"][:2]
        for part in resolved["selected_partitions"]
        if part["origin_digest"] is None
    }
    files = {}
    for ref in parent["selection_files"]:
        name, sha = ref["path"], ref["sha256"]
        sido = _sido(name)
        if sido not in changed_sidos:
            if name in inherited:
                files[name] = inherited[name]
            elif sido in self_sidos:
                files[name] = dict(producer=parent["release_id"], sha256=sha)
    return files


def _filter_queue(store, inputs, removed):
    keep, dropped = [], set()
    for descriptor in inputs:
        ids = {
            v["partition"]["observation_id"]
            for v in admitted_evidence(store, descriptor)
        }
        if ids & removed:
            dropped.update(ids & removed)
        else:
            keep.append(descriptor)
    return keep, dropped


def reconcile_local(settings, store, parent, release_id, *, apply, api, pending=None):
    """Retire only unpublished intent; do not retire an unresolved remote write."""
    from .. import pipeline as p

    con = store._connection
    removed = withdrawals(store) - set(parent["withdrawn_observations"])
    q = queued_inputs(store)
    retired = []
    for rid, state, raw in con.execute(
        "SELECT job_id,state,data FROM collection_jobs WHERE job_id!=? AND "
        "state IN ('preparing','running','paused','built','blocked','operator-review')",
        (release_id,),
    ).fetchall():
        data = json.loads(raw)
        journal = _load(store, rid)
        if data.get("kind") == KIND:
            frozen = (
                journal["manifest"]
                if journal
                else Spool(
                    settings.state_db.parent / "publication-spool"
                ).read_document(data["manifest_blob"])
            )
            p._require(
                bool(withdrawals(store) - set(frozen["withdrawn_observations"])),
                "resume_existing_job_required",
            )
            targets = []
            if journal:
                p._require(
                    journal.get("kind") == "layout-s"
                    and not journal.get("migration")
                    and journal.get("withdrawal")
                    == frozen["quality"].get("layout_s_withdrawal")
                    and journal.get("withdrawal")
                    and not journal.get("final_manifest")
                    and not journal.get("repair_history")
                    and not journal.get("rollback_requested"),
                    "layout_s_withdrawal_reconciliation_required",
                )
                parent_link = dict(
                    release_id=parent["release_id"], digest=manifest_digest(parent)
                )
                p._require(
                    frozen["parent_snapshot"] == parent_link
                    and data["parent_digest"] == parent_link["digest"]
                    and data["snapshot_digest"] == manifest_digest(frozen),
                    "layout_s_withdrawal_authority_changed",
                )
                pins = {
                    "staging": parent.get("staging_revision"),
                    "public": parent["hugging_face_revisions"][0],
                }
                expected = {f["path"]: f["sha256"] for f in s.inventory(parent)}
                spool = Spool(settings.state_db.parent / "publication-spool")
                for phase, pin in pins.items():
                    writer = p._publisher(
                        settings, api, staging=phase == "staging", read_only=True
                    )
                    record = journal[phase]
                    sha = record["parent"]
                    p._require(
                        _matches_historical_pin(pin, writer.repo_id, sha)
                        and writer.repo_id == record["repo"]
                        and writer._head_tree()[0] == sha
                        and not record.get("sha")
                        and not record.get("damaged_sha")
                        and not journal.get(phase + "_repair"),
                        "layout_s_withdrawal_reconciliation_required",
                    )
                    entries = journal[phase + "_restore"]
                    body = spool.replay(entries, inventory_digest(entries), writer)
                    p._require(
                        {
                            n: hashlib.sha256(b).hexdigest()
                            for n, b in body.items()
                            if n != ".gitattributes"
                        }
                        == expected,
                        "layout_s_withdrawal_reconciliation_required",
                    )
                    writer._verify_inventory(
                        sha, body, settings.cache_dir / "layout-s-supersede"
                    )
                    targets.append((writer, sha))
            for writer, sha in targets:
                writer._require_head(sha)
            p._require(bool(removed), "layout_s_no_pending_withdrawal")
            retired.append((rid, journal))
        elif (
            state == "built"
            and data.get("s_admission")
            and not data.get("kind")
            and journal is None
        ):
            p._require(
                bool(removed)
                and store.get_release(rid) is None
                and data["parent_digest"] == manifest_digest(parent),
                "resume_existing_job_required",
            )
            m = p._read_manifest(settings.manifests_dir / (rid + ".json"))
            p._require(
                manifest_digest(m) == data["snapshot_digest"], "frozen_manifest_changed"
            )
            check_admission(data, m)
            inputs = admission_inputs(store, rid, data)
            if data["s_inputs"]:
                p._require(inputs == q, "layout_s_admission_changed")
            else:
                p._require(not q, "layout_s_admission_changed")
                q = inputs
            retired.append((rid, None))
        else:
            raise p.PipelineError("resume_existing_job_required")
    eligible = {rid for rid, _ in retired}
    if pending is not None and pending not in eligible:
        prior = con.execute(
            "SELECT state FROM collection_jobs WHERE job_id=?", (pending,)
        ).fetchone()
        p._require(
            prior is not None and prior[0] == "withdrawal-retired",
            "layout_s_daily_pending",
        )
    if retired and apply:
        spool = Spool(settings.state_db.parent / "publication-spool")
        archived = [
            (rid, _dump(spool.put_document(j))) for rid, j in retired if j is not None
        ]
        con.execute("BEGIN IMMEDIATE")
        try:
            con.execute(
                "CREATE TABLE IF NOT EXISTS layout_s_withdrawal_superseded (job_id TEXT PRIMARY KEY,document TEXT NOT NULL)"
            )
            con.executemany(
                "INSERT INTO layout_s_withdrawal_superseded VALUES (?,?)", archived
            )
            for rid, journal in retired:
                release = store.get_release(rid)
                if release and release["state"] in ("validated", "uploaded-candidate"):
                    store.transition_release(
                        rid,
                        "quarantined",
                        {"reason": "layout_s_withdrawal_superseded"},
                        _transaction=True,
                    )
                con.execute(
                    "UPDATE collection_jobs SET state='withdrawal-retired' WHERE job_id=?",
                    (rid,),
                )
                con.execute("DELETE FROM batch_publications WHERE job_id=?", (rid,))
            anchor = (queue_record(store) or {}).get("anchor") or dict(
                release_id=parent["release_id"], digest=manifest_digest(parent)
            )
            save_queue(store, anchor, q)
            con.execute("COMMIT")
        except BaseException:
            con.execute("ROLLBACK")
            raise
    return q, eligible


def assert_transition(parent, m, old, new, store, *, queue=None):
    """Independent proof over both the authenticated input and the frozen output."""
    from .. import pipeline as p

    proof = m["quality"]["layout_s_withdrawal"]
    removed = set(m["withdrawn_observations"]) - set(parent["withdrawn_observations"])
    before, after = _pack_map(parent), _pack_map(m)
    p._require(
        before.keys() == after.keys() and not m["batch_scope"]["declared_pairs"],
        "layout_s_withdrawal_equivalence_failed",
    )
    witnesses = s.tombstones(parent)
    changes = []
    found = set()
    for name in sorted(before):
        if before[name] == after[name]:
            continue  # Byte equality for all unchanged paths is part of each inventory proof.
        a, b = (
            s.audit_pack(before[name], fp.read(old[name])),
            s.audit_pack(after[name], fp.read(new[name])),
        )
        dropped = a.keys() & removed
        p._require(
            dropped
            and not dropped & found
            and b == {oid: part for oid, part in a.items() if oid not in dropped},
            "layout_s_withdrawal_equivalence_failed",
        )
        found.update(dropped)
        witnesses.update({oid: _witness(a[oid]) for oid in dropped})
        changes.append(dict(old=before[name], new=after[name], removed=sorted(dropped)))
    _, unpublished = _filter_queue(
        store, queued_inputs(store) if queue is None else queue, removed
    )
    p._require(
        removed == found | unpublished
        and not found & unpublished
        and s.tombstones(m) == witnesses
        and proof
        == dict(version=VERSION, packs=changes, unpublished=sorted(unpublished)),
        "layout_s_withdrawal_equivalence_failed",
    )
    old_resolved = s.resolve(parent, lambda name: fp.read(old[name]))
    new_resolved = s.resolve(m, lambda name: fp.read(new[name]))
    old_view = _selection(old_resolved, store)
    bases, sidos = _scope([part for oid, part in old_view.items() if oid in removed])
    p._require(
        m["quality"].get("layout_s_carried_selection", {}).get("files", {})
        == _carried_selection(parent, old_resolved, sidos),
        "layout_s_withdrawal_equivalence_failed",
    )
    allowed = {"README.md", "manifests/release.json"} | {
        v["old"]["path"] for v in changes
    }
    for root in (parent, m):
        allowed.update(
            r["path"]
            for r in root["current_files"]
            if _current_base(r["path"]) in bases
        )
        allowed.update(
            r["path"] for r in root["selection_files"] if _sido(r["path"]) in sidos
        )
    physical_delta = {
        n for n in old.keys() | new.keys() if not fp.equal(old.get(n), new.get(n))
    }
    p._require(physical_delta <= allowed, "layout_s_withdrawal_collateral_change")
    p._require(
        _selection(new_resolved, store)
        == {oid: part for oid, part in old_view.items() if oid not in removed},
        "layout_s_withdrawal_equivalence_failed",
    )
    p._require(
        old_resolved["coverage"]["declared"] == new_resolved["coverage"]["declared"],
        "layout_s_withdrawal_equivalence_failed",
    )
    return sorted(allowed)


def prepare(settings, store, parent, *, release_id, queue=None):
    from .. import pipeline as p, accumulation as a

    root = settings.snapshots_dir / parent["release_id"]
    p._verify_local(root, parent)
    recorded = withdrawals(store)
    removed = recorded - set(parent["withdrawn_observations"])
    p._require(bool(removed), "layout_s_no_pending_withdrawal")
    refs = []
    changes = []
    witnesses = s.tombstones(parent)
    pack_bytes = {}
    for old in parent["release_packs"]:
        body = a._load(root, old["path"])
        original = s.audit_pack(old, body)
        matched = original.keys() & removed
        ref = old
        if matched:
            ref, body = s.rewrite_pack(old, body, matched)
            changes.append(dict(old=old, new=ref, removed=sorted(matched)))
            witnesses.update({oid: _witness(original[oid]) for oid in matched})
        refs.append(ref)
        pack_bytes[ref["path"]] = body
    _, unpublished = _filter_queue(
        store, queued_inputs(store) if queue is None else queue, removed
    )
    p._require(
        removed <= witnesses.keys() | unpublished,
        "layout_s_withdrawal_observation_unbound",
    )
    resolved = s.resolve(parent, lambda name: a._load(root, name))
    selected = [
        part for oid, part in _selection(resolved, store).items() if oid not in removed
    ]
    bases, sidos = _scope(
        [
            part
            for part in resolved["selected_partitions"]
            if part["observation_id"] in removed
        ]
    )
    keep_current, keep_selection = {}, {}
    for ref in parent["current_files"]:
        name = ref["path"]
        base = _current_base(name)
        if base not in bases:
            keep_current.setdefault(base, []).append((ref, a._load(root, name)))
    for ref in parent["selection_files"]:
        name = ref["path"]
        sido = _sido(name)
        if sido not in sidos:
            keep_selection[sido] = (ref, a._load(root, name))
    carried = _carried_selection(parent, resolved, sidos)
    revision = p._git_revision(settings)
    siblings, _ = p.workspace_guard.capture(settings)
    policy = p._policy(settings)
    p._require(
        policy.get("fixture_evidence", {}).get("passed") is True
        and policy["fixture_evidence"].get("github_revision") == revision,
        "build_evidence_required",
    )
    quality = dict(
        passed=True,
        legal_verified=False,
        terms_evidence=a._terms(policy),
        fixture_revision=revision,
        layout_s_migration_date=parent["quality"].get(
            "layout_s_migration_date", parent["created_at"][:10]
        ),
        producer_bindings={
            ref["producer_release_id"]: published_digest(
                store, ref["producer_release_id"]
            )
            for ref in refs
        },
    )
    if carried:
        quality["layout_s_carried_selection"] = dict(
            version="kapa-s-carried-selection/1", files=carried
        )
    quality["layout_s_withdrawal"] = dict(
        version=VERSION, packs=changes, unpublished=sorted(unpublished)
    )
    quality["layout_s_tombstones"] = dict(
        version="kapa-s-tombstones/1",
        observations=[witnesses[oid] for oid in sorted(witnesses)],
    )
    template = build_manifest(
        release_id=release_id,
        state="validated",
        files=[],
        created_at=datetime.now(timezone.utc),
        parser_version=parent["parser_version"],
        source_runs=[],
        github_revisions={f"{GITHUB_ORG}/kapa_runtime": revision, **siblings},
        quality=quality,
    )
    template.update(
        release_kind="batch",
        parent_snapshot=dict(
            release_id=parent["release_id"], digest=manifest_digest(parent)
        ),
        batch_scope={"declared_pairs": []},
    )
    m, payloads = s.build(
        template,
        selected,
        resolved["coverage"]["declared"],
        refs,
        pack_bytes,
        routing=parent["routing"],
        withdrawn=recorded | set(parent["withdrawn_observations"]),
        preserve=(keep_current, keep_selection),
    )
    notice = s.card(
        m,
        payloads.__getitem__,
        market_repo_id=public_market_repo_id(settings),
        edition=settings.market_card_edition,
    )
    m["files"] = [
        dict(path="README.md", sha256=hashlib.sha256(notice).hexdigest(), rows=0)
    ]
    payloads["README.md"] = notice
    return m, payloads


def _install(settings, store, rid, data):
    from .. import pipeline as p

    spool = Spool(settings.state_db.parent / "publication-spool")
    m = spool.read_document(data["manifest_blob"])
    p._require(
        manifest_digest(m) == data["snapshot_digest"]
        and inventory_digest(data["entries"]) == data["entries_digest"],
        "frozen_manifest_changed",
    )
    entries = {entry["path"]: entry for entry in data["entries"]}

    def load(name):
        return spool.read(entries[name])

    install_snapshot(settings.snapshots_dir / rid, m, load)
    frozen = settings.data_root / "accumulation" / "frozen" / rid
    for name, entry in entries.items():
        target = frozen / relative_path(name)
        _safe_path(target)
        if target.exists():
            p._require(
                p._hash(target) == entry["sha256"], "layout_s_frozen_evidence_changed"
            )
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            _atomic_write(target, load(name))
    _atomic_write(settings.manifests_dir / (rid + ".json"), dumps_manifest(m).encode())
    store._connection.execute(
        "UPDATE collection_jobs SET state='built' WHERE job_id=?", (rid,)
    )
    return m


def _run(settings, release_id, apply, api):
    from .. import pipeline as p, accumulation as a

    p._id(release_id)
    p._check_identifiers(p._loaded_secrets(settings), release_id)
    pending = settings.data_root / "daily" / "pending-job.txt"
    _safe_path(pending)
    pending_id = (
        p._id(pending.read_text(encoding="utf-8").strip()) if pending.exists() else None
    )
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        con = store._connection
        con.execute(
            "CREATE TABLE IF NOT EXISTS batch_publications "
            "(job_id TEXT PRIMARY KEY,data TEXT NOT NULL,digest TEXT NOT NULL)"
        )
        journal = _load(store, release_id)
        if journal is not None:
            _check_replay_targets(settings, journal)
        p._require(not store.pending_promotions(), "layout_s_recovery_unresolved")
        p._require(
            not journal or not journal.get("operator_review"),
            "layout_s_operator_review_required",
        )
        row = con.execute(
            "SELECT state,data FROM collection_jobs WHERE job_id=?", (release_id,)
        ).fetchone()
        data = json.loads(row[1]) if row else None
        if row:
            p._require(
                data.get("kind") == KIND and row[0] != "withdrawal-retired",
                "layout_s_withdrawal_id_unavailable",
            )
            p._require(apply, "layout_s_withdrawal_resume_required")
        release = store.get_release(release_id)
        if release and release["state"] in ("published", "active"):
            final = p._trusted_published_manifest(settings, store, release_id)
            p._require(
                row is not None and "layout_s_withdrawal" in final["quality"],
                "layout_s_withdrawal_id_unavailable",
            )
            verify_current_withdrawals(store, final)
            if journal:
                p._require(
                    journal.get("withdrawal")
                    == final["quality"]["layout_s_withdrawal"],
                    "layout_s_journal_conflict",
                )
                finalize_published_s(settings, store, release_id, journal, final, api)
            verify_current_withdrawals(store, final)
            if release["state"] == "active":
                p._require(
                    p._read_manifest(settings.active_manifest) == final,
                    "layout_s_withdrawal_id_unavailable",
                )
                return dict(state="active", release_id=release_id)
            return dict(state="published", release_id=release_id)
        blocked = [
            r["release_id"] for r in store.list_releases() if r["state"] == "published"
        ]
        p._require(len(blocked) <= 1, "layout_s_withdrawal_reconciliation_required")
        parent = (
            p._trusted_published_manifest(settings, store, blocked[0])
            if blocked
            else p._read_manifest(settings.active_manifest)
        )
        p._require(parent["schema_version"] == s.RELEASE, "layout_s_migration_required")
        if blocked:
            _check_published_parent(settings, store, parent, release_id)
            if pending_id == blocked[0]:
                # Leave the published daily marker intact until ACTIVE and its
                # supersession receipt are installed.
                pending_id = None
        # Prove all pending IDs before the preview, then repeat under the same
        # writer lock only after successful sizing to authorize local retirement.
        queue, superseded = reconcile_local(
            settings,
            store,
            parent,
            release_id,
            apply=False,
            api=api,
            pending=pending_id,
        )
        check_withdrawal_parent(
            settings,
            store,
            parent,
            release_id,
            preview_superseded=superseded if row is None else (),
        )
        destination = settings.snapshots_dir / release_id
        if row:
            p._require(
                data["parent_digest"] == manifest_digest(parent),
                "layout_s_withdrawal_authority_changed",
            )
            if row[0] == "preparing":
                m = _install(settings, store, release_id, data)
            else:
                m = (
                    journal["manifest"]
                    if journal
                    else p._read_manifest(
                        settings.manifests_dir / (release_id + ".json")
                    )
                )
            p._require(
                manifest_digest(m) == data["snapshot_digest"], "frozen_manifest_changed"
            )
            verify_current_withdrawals(store, m)
        else:
            a._new_job_id(settings, store, parent, release_id)
            m, payloads = prepare(
                settings, store, parent, release_id=release_id, queue=queue
            )
            _safe_path(settings.cache_dir)
            settings.cache_dir.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(
                prefix="layout-s-withdrawal-", dir=settings.cache_dir
            ) as temporary:
                preview = Path(temporary) / "snapshot"
                materialize(m, preview, payloads.__getitem__, enabled=True)
                result = publish_s(
                    settings,
                    store,
                    job_id=release_id,
                    manifest=m,
                    root=preview,
                    dry_run=True,
                    api=api,
                    withdrawal=True,
                    withdrawal_queue=queue,
                    superseded=superseded,
                )
            if not apply:
                return result | {
                    "withdrawn_observations": len(m["withdrawn_observations"])
                    - len(parent["withdrawn_observations"]),
                    "rewritten_packs": len(
                        m["quality"]["layout_s_withdrawal"]["packs"]
                    ),
                }
            reconcile_local(
                settings,
                store,
                parent,
                release_id,
                apply=True,
                api=api,
                pending=pending_id,
            )
            check_withdrawal_parent(settings, store, parent, release_id)
            spool = Spool(settings.state_db.parent / "publication-spool")
            entries = spool.freeze(payloads)
            data = dict(
                kind=KIND,
                parent_digest=manifest_digest(parent),
                snapshot_digest=manifest_digest(m),
                manifest_blob=spool.put_document(m),
                entries=entries,
                entries_digest=inventory_digest(entries),
            )
            con.execute(
                "INSERT INTO collection_jobs VALUES (?,'preparing',?)",
                (release_id, _dump(data)),
            )
            m = _install(settings, store, release_id, data)
        return publish_s(
            settings,
            store,
            job_id=release_id,
            manifest=m,
            root=destination,
            api=api,
            withdrawal=True,
        )


def withdraw_layout_s(settings, *, release_id, apply=False, dry_run=True, api=None):
    """Only explicit apply is consent; activate only after both destinations verify."""
    from .. import pipeline as p
    from ..state_bundle import exclusive

    with exclusive(settings):
        result = _run(settings, release_id, apply, api)
        if result["state"] == "published":
            result = p.activate(
                settings, release_id=release_id, api=api, cumulative=True
            )
        if result["state"] == "active":
            pending = settings.data_root / "daily" / "pending-job.txt"
            _safe_path(pending)
            with StateStore(settings.state_db) as store:
                verify_current_withdrawals(
                    store, p._trusted_published_manifest(settings, store, release_id)
                )
                if pending.exists():
                    rid = p._id(pending.read_text(encoding="utf-8").strip())
                    row = store._connection.execute(
                        "SELECT state FROM collection_jobs WHERE job_id=?", (rid,)
                    ).fetchone()
                    p._require(
                        row is not None and row[0] == "withdrawal-retired",
                        "layout_s_daily_pending",
                    )
                    pending.unlink()
        return result
