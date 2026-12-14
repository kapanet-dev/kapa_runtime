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
import shutil
import sqlite3
import tempfile
from pathlib import Path

from .hf import PublishError, _clean_download, download_bytes
from .manifest import SHA, manifest_digest, relative_path, same_historical_hf_repo_id

_DDL = ('CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);'
        'CREATE TABLE IF NOT EXISTS audited (path TEXT PRIMARY KEY, expected TEXT NOT NULL, '
        'actual TEXT NOT NULL, size INTEGER NOT NULL, lfs TEXT)')


def _trusted_manifest(settings, store, repo, revision, release_id):
    """The trusted published manifest that pins ``repo`` at ``revision``."""
    from .. import pipeline as p
    rows = ([store.get_release(release_id)] if release_id is not None else store.list_releases())
    for row in rows:
        if not row or row['state'] not in ('published', 'active'):
            continue
        try:
            m = p._trusted_published_manifest(settings, store, row['release_id'])
        except (p.PipelineError, OSError, ValueError, KeyError):
            continue
        refs = m['hugging_face_revisions'] + ([m['staging_revision']] if m.get('staging_revision') else [])
        if any(same_historical_hf_repo_id(r['repo_id'], repo) and r['commit_sha'] == revision for r in refs):
            return m
    raise p.PipelineError('audit_revision_not_published')


def _inventory(m):
    if m['schema_version'] == 'kapa-runtime-release/3':
        from .layout_s import inventory
        entries = inventory(m)
    else:
        entries = m['files'] + [dict(path=r['path'], sha256=r['sha256'], rows=0)
                                for r in m.get('coverage_shards', [])]
    return {relative_path(e['path']): e['sha256'] for e in entries}


def _lfs_oid(info):
    lfs = getattr(info, 'lfs', None)
    oid = lfs.get('sha256') if isinstance(lfs, dict) else getattr(lfs, 'sha256', None)
    return oid if isinstance(oid, str) else None


def audit_remote(settings, *, repo, revision, release_id=None, restart=False, api=None):
    """Download and hash every file of ``repo@revision``; report every disagreement."""
    from .. import pipeline as p
    from ..storage.state import StateStore
    p._require(isinstance(revision, str) and SHA.fullmatch(revision) is not None, 'audit_revision_required')
    if release_id is not None:
        p._id(release_id)
    roles = {f'{settings.hf_namespace}/{p._market_repo_name(settings, staging=staging)}': staging
             for staging in (True, False)}
    p._require(repo in roles, 'audit_repo_not_configured')
    # The ledger is held only to resolve trusted evidence, never during transfers,
    # so a long audit does not block the daily writer.
    with StateStore(settings.state_db) as store:
        m = _trusted_manifest(settings, store, repo, revision, release_id)
        evidence = store.repository_evidence(repo) or {}
    expected = _inventory(m)
    attributes = evidence.get('gitattributes_sha256') if isinstance(evidence, dict) else None
    writer = p._publisher(settings, api, staging=roles[repo], read_only=True)
    p._require(writer.repo_id == repo, 'publication_target_changed')
    writer.verification_session = None  # Every file is transferred; no receipts or blobs reused.
    writer.reuse_pinned_reads = True
    writer._private()
    remote = writer._list_files(revision)
    p._require(isinstance(remote, list) and all(isinstance(n, str) for n in remote)
               and len(set(remote)) == len(remote), 'audit_tree_unreadable')
    remote = sorted(relative_path(n) for n in remote)

    root = settings.cache_dir / 'remote-audit'
    root.mkdir(parents=True, exist_ok=True)
    stem = f"{repo.replace('/', '--')}@{revision}"
    db_path, hub = root / (stem + '.sqlite'), root / (stem + '-hub')
    if restart:
        db_path.unlink(missing_ok=True)
    connection = sqlite3.connect(db_path, isolation_level=None)
    try:
        connection.executescript(_DDL)
        digest = manifest_digest(m)
        bound = connection.execute("SELECT value FROM meta WHERE key='manifest'").fetchone()
        if bound is None or bound[0] != digest:
            connection.execute('DELETE FROM audited')
            connection.execute("INSERT OR REPLACE INTO meta VALUES ('manifest', ?)", (digest,))
        targets = {name: expected.get(name, attributes if name == '.gitattributes' else None) for name in remote}
        done = {row[0] for row in connection.execute('SELECT path, expected FROM audited').fetchall()
                if row[0] in targets and (targets[row[0]] or '') == row[1]}
        pending = [name for name in remote if name not in done]
        writer._prefetch_metadata(revision, pending)
        cache = Path(hub)
        cache.mkdir(parents=True, exist_ok=True)
        unreadable, inconsistent = [], []
        requests = [(name, revision, None, False, False) for name in pending]
        with writer._downloads(requests, cache) as fetched:
            for (name, *_), result in fetched:
                info = writer._path_infos.get((revision, name))
                try:
                    payload = result()
                except Exception:
                    unreadable.append(name)
                    continue
                finally:
                    _clean_download(cache.resolve(), repo, revision, name, info, None)
                actual = hashlib.sha256(payload).hexdigest()
                want = targets[name]
                if want is not None and actual != want:
                    # A mismatch is reported only when an independent re-read agrees.
                    with tempfile.TemporaryDirectory(dir=cache) as fresh:
                        try:
                            second = download_bytes(writer.api, repo, name, revision=revision,
                                                    cache_dir=Path(fresh), token=writer._read_token,
                                                    _force_download=True)
                        except Exception:
                            unreadable.append(name)
                            continue
                    if hashlib.sha256(second).hexdigest() != actual:
                        inconsistent.append(name)
                        continue
                connection.execute('INSERT OR REPLACE INTO audited VALUES (?,?,?,?,?)',
                                   (name, want or '', actual, len(payload), _lfs_oid(info)))
                del payload
        rows = connection.execute('SELECT path, expected, actual, lfs FROM audited ORDER BY path').fetchall()
    finally:
        connection.close()
        shutil.rmtree(hub, ignore_errors=True)
    listed = set(remote)
    mismatches = [dict(path=n, expected_sha256=e, actual_sha256=a) for n, e, a, _ in rows
                  if n in listed and e and e != a]
    metadata = [dict(path=n, lfs_sha256=o, actual_sha256=a) for n, _, a, o in rows
                if n in listed and o is not None and o != a]
    missing = sorted(set(expected) - listed)
    unlisted = sorted(n for n in remote if n not in expected and n != '.gitattributes')
    findings = dict(mismatches=mismatches, lfs_metadata_mismatches=metadata, missing_paths=missing,
                    unlisted_paths=unlisted, unreadable_paths=sorted(unreadable),
                    inconsistent_reads=sorted(inconsistent),
                    gitattributes='unbound' if '.gitattributes' in listed and attributes is None else 'checked')
    failed = mismatches or metadata or missing or unlisted
    # 'partial' (exit 1): rerun the same command; hashed files are not read again.
    state = 'failed' if failed else 'partial' if unreadable or inconsistent else 'passed'
    return dict(state=state, repo_id=repo, commit_sha=revision, release_id=m['release_id'],
                files=len(remote), audited=len(rows), transferred=len(pending), **findings)
