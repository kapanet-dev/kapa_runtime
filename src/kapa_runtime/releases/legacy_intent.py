# SPDX-License-Identifier: AGPL-3.0-only
"""Freeze a v2 recovery under a separate StateStore. No network writes."""

import re
from pathlib import Path
from uuid import uuid4

from .batch import _load, _save
from .legacy_recovery import (
    _check,
    _snapshot,
    build_legacy_recovery_metadata,
    verify_legacy_recovery_inputs,
)
from .manifest import historical_hf_revision, relative_path
from .spool import Spool, inventory_digest

_SUPPORT = {
    "README.md",
    "manifests/release.json",
    ".gitattributes",
    "quality/summary.json",
}
_PHASES = ("staging", "public")


def _parents(parent, targets, baseline):
    _check(set(targets) == set(_PHASES))
    _check(
        all(
            isinstance(v, tuple) and len(v) == 2 and all(isinstance(x, str) for x in v)
            for v in targets.values()
        )
    )
    refs = parent["hugging_face_revisions"]
    _check(len(refs) == 1 and "staging_revision" in parent)
    _check(targets["staging"][0].casefold() != targets["public"][0].casefold())
    pins = {}
    for name, revisions in (
        ("staging", [parent["staging_revision"]]),
        ("public", refs),
    ):
        repo, head = targets[name]
        ref = historical_hf_revision(revisions, repo)
        _check(ref and ref["commit_sha"] == head)
        pins[name] = dict(repo=repo, parent=head)
    _check({"README.md", "manifests/release.json"} <= baseline.keys())
    for path, digest in baseline.items():
        _check(
            relative_path(path) in _SUPPORT
            or path.startswith(("data/observations/", "data/asset_type=apartment/"))
        )
        _check(isinstance(digest, str) and re.fullmatch("[a-f0-9]{64}", digest))
    _check(not parent["coverage_shards"])
    for item in parent["files"] + [
        f for part in parent["selected_partitions"] for f in part["files"]
    ]:
        _check(baseline.get(item["path"]) == item["sha256"])
    return pins


def freeze_recovery_intent(
    store,
    source,
    receipt,
    raw,
    expected_sha256,
    *,
    parent_manifest,
    candidate_manifest,
    load_pack,
    targets,
    baseline,
):
    """Bind the verified delta to BOTH original heads and a trusted rollback inventory.

    The caller owns a dedicated recovery StateStore (not the source ledger),
    supplies a read-only offline source and independently checked parent hashes.
    This local HOLD is never a promotion, a release or an ACTIVE pointer.
    """
    db = store._connection
    _check(db is not source and not db.in_transaction and db.isolation_level is None)

    for _, name, path in source.execute("PRAGMA database_list"):
        if name == "main" and path:
            _check(not store.path.samefile(Path(path)))
    verified = verify_legacy_recovery_inputs(
        source,
        receipt,
        raw,
        expected_sha256,
        parent_manifest=parent_manifest,
        candidate_manifest=candidate_manifest,
        load_pack=load_pack,
    )
    plan = verified["plan"]
    parent = _snapshot(parent_manifest, plan["parent"]["digest"], None)
    pins = _parents(parent, targets, baseline)
    _check(not baseline.keys() & verified["changed_files"].keys())
    metadata = build_legacy_recovery_metadata(
        verified, market_repo_id=pins["public"]["repo"]
    )
    changed = verified["changed_files"] | metadata
    job = plan["recovery_id"]
    _check(not db.execute("SELECT 1 FROM releases LIMIT 1").fetchone())
    db.execute(
        "CREATE TABLE IF NOT EXISTS batch_publications "
        "(job_id TEXT PRIMARY KEY,data TEXT NOT NULL,digest TEXT NOT NULL)"
    )
    _check(
        not db.execute(
            "SELECT 1 FROM batch_publications WHERE job_id != ? LIMIT 1", (job,)
        ).fetchone()
    )
    old = _load(store, job)
    spool = Spool(store.path.parent / "publication-spool")
    if old is not None:
        # Never silently replace missing blobs on resume.
        for entry in old["intent"]["entries"]:
            spool.read(entry)
    entries = spool.freeze(changed)
    expected = baseline | {e["path"]: e["sha256"] for e in entries}
    document = dict(
        plan=plan,
        pins=pins,
        entries=entries,
        inventory_digest=inventory_digest(entries),
        baseline_digest=inventory_digest(baseline),
        expected_digest=inventory_digest(expected),
    )
    if old is None:
        # The state DB autocommits before the first possible request. Each
        # destination has a distinct durable marker, never derived from public data.
        old = dict(
            kind="recovery-hold-v1",
            intent=document,
            markers={k: uuid4().hex for k in _PHASES},
        )
        _save(store, job, old)
    _check(old["kind"] == "recovery-hold-v1" and old["intent"] == document)
    _check(
        set(old["markers"]) == set(_PHASES) and len(set(old["markers"].values())) == 2
    )
    _check(all(re.fullmatch("[a-f0-9]{32}", m) for m in old["markers"].values()))
    return old


def reconcile_recovery(store, job, writers, baseline, cache):
    """Check both pinned parents or owned commits. Does not issue a receipt.

    Caller supplies the complete rollback payload map (bytes or FilePayload).
    A commit matching just the contents is not evidence of ownership.
    """
    heads, _ = _reconcile_inventory(
        store, job, writers, baseline, cache, _load(store, job)
    )
    return heads


def _reconcile_inventory(store, job, writers, baseline, cache, saved):
    """Return both validated heads and payloads without a second spool traversal."""
    from . import file_payload as fp

    _check(saved and saved["kind"] == "recovery-hold-v1")
    doc = saved["intent"]
    _check(doc["plan"]["recovery_id"] == job and set(writers) == set(_PHASES))
    _check(inventory_digest(fp.hashes(baseline)) == doc["baseline_digest"])
    # This one-time rollback gate is separate from polling or incremental
    # selection. In particular, the two metadata files will be overwritten
    # and may no longer be recoverable from either current remote tree.
    for payload in baseline.values():
        _check(isinstance(payload, (bytes, fp.FilePayload)))
        if isinstance(payload, fp.FilePayload):
            payload.read()
    spool = Spool(store.path.parent / "publication-spool")
    _check(inventory_digest(doc["entries"]) == doc["inventory_digest"])
    changed = {e["path"]: spool.read(e) for e in doc["entries"]}
    target = baseline | changed
    _check(inventory_digest(fp.hashes(target)) == doc["expected_digest"])
    heads = {}
    for phase in _PHASES:
        writer, pin = writers[phase], doc["pins"][phase]
        _check(
            writer.repo_id == pin["repo"]
            and writer.expected_private is (phase == "staging")
        )
        head, paths = writer._head_tree()
        base = pin["parent"]
        moved = head != base
        if moved:
            _check(
                phase == "staging"
                or heads["staging"] != doc["pins"]["staging"]["parent"]
            )
            _check(writer._proves_attempt(head, base, [saved["markers"][phase]]))
        payloads = target if moved else baseline
        _check(sorted(paths) == sorted(payloads))
        # Retained files use pinned LFS identity plus sampling. Uploaded and
        # unproven paths always require physical comparison.
        writer._verify_inventory_fresh(
            head, payloads, cache, baseline.keys() - changed.keys()
        )
        heads[phase] = head
    for name in _PHASES:
        writers[name]._require_head(heads[name])
    return heads, target
