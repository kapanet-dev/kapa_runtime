# SPDX-License-Identifier: AGPL-3.0-only
"""Read-only full byte audit of one published market commit (ADR-0017).

Publication proves unchanged LFS/Xet paths by the Hub's pinned ``lfs.sha256``
plus K forced samples (ADR-0011 item 3, ADR-0015). This operator command is
the periodic complement: it downloads every file of one exact commit, hashes
it, and compares it with the trusted (ledger-bound) published manifest
inventory and with the pinned LFS metadata. It never writes to the Hub or to
the state ledger; progress is kept in a separate disposable SQLite file so an
interrupted audit resumes without re-reading files already hashed.
"""

from __future__ import annotations

import hashlib
import re
import shutil
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from .hf import PublishError, download_bytes
from .manifest import (
    SHA,
    historical_hf_repo_alias,
    manifest_digest,
    relative_path,
    same_historical_hf_repo_id,
)

_DDL = (
    "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);"
    "CREATE TABLE IF NOT EXISTS audited (path TEXT PRIMARY KEY, expected TEXT NOT NULL, "
    "actual TEXT NOT NULL, size INTEGER NOT NULL, lfs TEXT)"
)


def _trusted_manifest(settings, store, repo, revision, release_id):
    """The trusted published manifest that pins ``repo`` at ``revision``."""
    from .. import pipeline as p

    rows = (
        [store.get_release(release_id)]
        if release_id is not None
        else store.list_releases()
    )
    for row in rows:
        if not row or row["state"] not in ("published", "active"):
            continue
        try:
            m = p._trusted_published_manifest(settings, store, row["release_id"])
        except (p.PipelineError, OSError, ValueError, KeyError):
            continue
        refs = m["hugging_face_revisions"] + (
            [m["staging_revision"]] if m.get("staging_revision") else []
        )
        if any(
            same_historical_hf_repo_id(r["repo_id"], repo)
            and r["commit_sha"] == revision
            for r in refs
        ):
            return m
    raise p.PipelineError("audit_revision_not_published")


def _inventory(m, loader, retained=()):
    """Every ``{path: sha256}`` the published commit must hold.

    Layout S lists its whole inventory in the manifest. v1/v2 manifests list only
    metadata files; the selected partition files are resolved from the shards
    exactly as publication did (``resolve_snapshot_inventory``), each shard read
    hash-checked against the manifest by the resolver. v1/v2 publications also
    keep older releases' files (``retained``: trusted owners as of the audited
    publication); the target manifest stays authoritative for its own paths.
    """
    if m["schema_version"] == "kapa-runtime-release/3":
        from .layout_s import inventory

        entries = inventory(m)
    else:
        from .manifest_v2 import resolve_snapshot_inventory

        entries = resolve_snapshot_inventory(m, loader)
    entries = entries + [
        dict(path=r["path"], sha256=r["sha256"], rows=0)
        for r in m.get("coverage_shards", [])
    ]
    result = {}
    for entry in entries:
        name = relative_path(entry["path"])
        if result.setdefault(name, entry["sha256"]) != entry["sha256"]:
            raise PublishError("Conflicting manifest inventory entries")
    for entry in retained:
        result.setdefault(relative_path(entry["path"]), entry["sha256"])
    return result


def _retained_files(settings, store, repo, m):
    """Historical files a v1/v2 publication kept in ``repo``, as of that publication.

    The same trusted ownership activation and rollback verify against
    (``_previous_repo_files(..., as_of=release_id)``). Layout S manifests list
    their retained packs themselves.
    """
    from .. import pipeline as p

    if m["schema_version"] == "kapa-runtime-release/3":
        return []
    try:
        return p._previous_repo_files(settings, store, repo, as_of=m["release_id"])
    except Exception:
        raise p.PipelineError("audit_retained_unresolved") from None


UNBOUND = object()


def _bound_attributes(store, repo):
    """The ledger's ``.gitattributes`` digest for ``repo``, old and new IDs as one repository.

    Returns the 64-hex digest, None for a bound confirmed absence, or UNBOUND
    when neither ID has evidence. Malformed or conflicting evidence refuses
    (fail closed), exactly as ``bind_repository_attributes`` treats both IDs.
    """
    from .. import pipeline as p

    alias = historical_hf_repo_alias(repo)
    found = set()
    for identifier in (repo,) if alias is None else (repo, alias):
        evidence = store.repository_evidence(identifier)
        if evidence is None:
            continue
        digest = (
            evidence.get("gitattributes_sha256", UNBOUND)
            if isinstance(evidence, dict)
            else UNBOUND
        )
        p._require(
            digest is None
            or isinstance(digest, str)
            and re.fullmatch("[0-9a-f]{64}", digest),
            "audit_attributes_evidence_invalid",
        )
        found.add(digest)
    p._require(len(found) <= 1, "audit_attributes_evidence_conflict")
    return found.pop() if found else UNBOUND


INVALID_LFS = "invalid-lfs-metadata"


def _lfs_claim(info, size):
    """The pinned LFS/Xet SHA-256 claim, None for a plain git file, INVALID_LFS otherwise."""
    lfs = getattr(info, "lfs", None)
    if lfs is None:
        return None
    oid = lfs.get("sha256") if isinstance(lfs, dict) else getattr(lfs, "sha256", None)
    lfs_size = lfs.get("size") if isinstance(lfs, dict) else getattr(lfs, "size", None)
    if (
        not isinstance(oid, str)
        or re.fullmatch("[0-9a-f]{64}", oid) is None
        or lfs_size not in (None, size)
        or getattr(info, "size", None) != size
    ):
        return INVALID_LFS
    return oid


def audit_remote(settings, *, repo, revision, release_id=None, restart=False, api=None):
    """Download and hash every file of ``repo@revision``; report every disagreement."""
    from .. import pipeline as p
    from ..storage.state import StateStore

    p._require(
        isinstance(revision, str) and SHA.fullmatch(revision) is not None,
        "audit_revision_required",
    )
    if release_id is not None:
        p._id(release_id)
    roles = {
        f"{settings.hf_namespace}/{p._market_repo_name(settings, staging=staging)}": staging
        for staging in (True, False)
    }
    p._require(repo in roles, "audit_repo_not_configured")
    # The ledger is held only to resolve trusted evidence, never during transfers,
    # so a long audit does not block the daily writer.
    with StateStore(settings.state_db) as store:
        m = _trusted_manifest(settings, store, repo, revision, release_id)
        retained = _retained_files(settings, store, repo, m)
        bound = _bound_attributes(store, repo)
    # A published repository always has bound attributes evidence (digest or
    # confirmed absence). Missing evidence is a finding, never a silent skip.
    attributes = None if bound is UNBOUND else bound
    writer = p._publisher(settings, api, staging=roles[repo], read_only=True)
    p._require(writer.repo_id == repo, "publication_target_changed")
    writer.verification_session = (
        None  # Every file is transferred; no receipts or blobs reused.
    )
    writer.reuse_pinned_reads = True
    writer._private()
    remote = writer._list_files(revision)
    p._require(
        isinstance(remote, list)
        and all(isinstance(n, str) for n in remote)
        and len(set(remote)) == len(remote),
        "audit_tree_unreadable",
    )
    remote = sorted(relative_path(n) for n in remote)

    root = settings.cache_dir / "remote-audit"
    root.mkdir(parents=True, exist_ok=True)
    stem = f"{repo.replace('/', '--')}@{revision}"
    db_path, hub = root / (stem + ".sqlite"), root / (stem + "-hub")
    shutil.rmtree(hub, ignore_errors=True)
    hub.mkdir(parents=True)

    def shard(name):
        # Resolver input only; the resolver hash-checks it against the manifest.
        return download_bytes(
            writer.api,
            repo,
            name,
            revision=revision,
            cache_dir=hub / "shards",
            token=writer._read_token,
            _force_download=True,
        )

    try:
        expected = _inventory(m, shard, retained)
    except Exception:
        shutil.rmtree(hub, ignore_errors=True)
        raise p.PipelineError("audit_inventory_unresolved") from None
    if attributes is not None:
        # A bound attributes digest makes .gitattributes a required path.
        expected.setdefault(".gitattributes", attributes)
    if restart:
        db_path.unlink(missing_ok=True)
    connection = sqlite3.connect(db_path, isolation_level=None)
    try:
        connection.executescript(_DDL)
        digest = manifest_digest(m)
        meta = dict(connection.execute("SELECT key, value FROM meta").fetchall())
        resumed = (
            meta.get("manifest") == digest
            and meta.get("attributes", "") == (attributes or "")
            and "run_id" in meta
            and "completed" not in meta
        )
        if not resumed:
            # Progress survives only an interrupted cycle: every completed audit
            # is followed by a new cycle that transfers every file again.
            connection.execute("DELETE FROM audited")
            connection.execute("DELETE FROM meta")
            connection.executemany(
                "INSERT INTO meta VALUES (?, ?)",
                [
                    ("manifest", digest),
                    ("attributes", attributes or ""),
                    ("run_id", uuid4().hex),
                    ("started", datetime.now(timezone.utc).isoformat()),
                ],
            )
        run_id = connection.execute(
            "SELECT value FROM meta WHERE key='run_id'"
        ).fetchone()[0]
        targets = {name: expected.get(name) for name in remote}
        done = {
            row[0]
            for row in connection.execute(
                "SELECT path, expected FROM audited"
            ).fetchall()
            if row[0] in targets and (targets[row[0]] or "") == row[1]
        }
        pending = [name for name in remote if name not in done]
        # Batched metadata, and a kept per-path entry for any path the batch left
        # out: the download and the LFS comparison use the same entry.
        writer._ensure_metadata(revision, pending)
        cache = Path(hub) / "files"
        cache.mkdir(parents=True, exist_ok=True)
        unreadable, inconsistent = [], []
        unreadable.extend(
            name for name in pending if (revision, name) not in writer._path_infos
        )
        requests = [
            (name, revision, None, False, False)
            for name in pending
            if name not in unreadable
        ]
        # release=True: each file's cache entry goes once read; a blob shared by
        # identical files stays until its last outstanding request (ADR-0017).
        with writer._downloads(requests, cache, release=True) as fetched:
            for (name, *_), result in fetched:
                info = writer._path_infos.get((revision, name))
                try:
                    payload = result()
                except Exception:
                    unreadable.append(name)
                    continue
                actual = hashlib.sha256(payload).hexdigest()
                want = targets[name]
                if want is not None and actual != want:
                    # A mismatch is reported only when an independent re-read agrees.
                    with tempfile.TemporaryDirectory(dir=cache) as fresh:
                        try:
                            second = download_bytes(
                                writer.api,
                                repo,
                                name,
                                revision=revision,
                                cache_dir=Path(fresh),
                                token=writer._read_token,
                                _force_download=True,
                            )
                        except Exception:
                            unreadable.append(name)
                            continue
                    if hashlib.sha256(second).hexdigest() != actual:
                        inconsistent.append(name)
                        continue
                connection.execute(
                    "INSERT OR REPLACE INTO audited VALUES (?,?,?,?,?)",
                    (
                        name,
                        want or "",
                        actual,
                        len(payload),
                        _lfs_claim(info, len(payload)),
                    ),
                )
                del payload
        rows = connection.execute(
            "SELECT path, expected, actual, lfs FROM audited ORDER BY path"
        ).fetchall()
        if not unreadable and not inconsistent:
            connection.execute(
                "INSERT OR REPLACE INTO meta VALUES ('completed', ?)",
                (datetime.now(timezone.utc).isoformat(),),
            )
    finally:
        connection.close()
        shutil.rmtree(hub, ignore_errors=True)
    listed = set(remote)
    mismatches = [
        dict(path=n, expected_sha256=e, actual_sha256=a)
        for n, e, a, _ in rows
        if n in listed and e and e != a
    ]
    metadata = [
        dict(path=n, lfs_sha256=o, actual_sha256=a)
        for n, _, a, o in rows
        if n in listed and o is not None and o != a
    ]
    missing = sorted(set(expected) - listed)
    # A bound absence makes a present .gitattributes unlisted; only unbound
    # evidence (itself a failure) leaves it unclassified.
    unlisted = sorted(
        n
        for n in remote
        if n not in expected and not (n == ".gitattributes" and bound is UNBOUND)
    )
    findings = dict(
        mismatches=mismatches,
        lfs_metadata_mismatches=metadata,
        missing_paths=missing,
        unlisted_paths=unlisted,
        unreadable_paths=sorted(unreadable),
        inconsistent_reads=sorted(inconsistent),
        gitattributes="unbound" if bound is UNBOUND else "checked",
    )
    failed = mismatches or metadata or missing or unlisted or bound is UNBOUND
    # 'partial' (exit 1): rerun the same command; hashed files are not read again.
    state = (
        "failed" if failed else "partial" if unreadable or inconsistent else "passed"
    )
    return dict(
        state=state,
        repo_id=repo,
        commit_sha=revision,
        release_id=m["release_id"],
        run_id=run_id,
        resumed=resumed,
        files=len(remote),
        audited=len(rows),
        transferred=len(requests),
        **findings,
    )
