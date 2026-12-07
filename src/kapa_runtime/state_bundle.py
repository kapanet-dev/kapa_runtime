# SPDX-License-Identifier: AGPL-3.0-only
"""Private, bounded content-addressed continuation state; no snapshot backups."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile

from huggingface_hub import CommitOperationAdd, CommitOperationDelete

from . import pipeline as p, state_auth
from .credentials import Secret, load_secret
from .releases.activate import _atomic_write
from .releases.hf import _HubWriter, download_bytes, scan_secret_payload
from .releases.manifest import dumps_manifest, manifest_digest, relative_path
from .releases.manifest_v2 import resolve_snapshot, resolve_snapshot_inventory
from .releases.snapshot import materialize
from .storage.parquet import _safe_path
from .storage.state import StateStore

MAX_FILE = 256 * 1024 * 1024
MAX_TOTAL = 2 * 1024 * 1024 * 1024
MAX_FILES = 100_000
MAX_INDEX = 16 * 1024 * 1024
ROOTS = {'state', 'accumulation', 'staging', 'manifests', 'daily'}
INDEX = 'state-index.json'
RECEIPT = '.state-parent.json'


class StateBundleError(p.PipelineError):
    """Static bundle codes survive the CLI envelope without exposing input values."""


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def allowed(name):
    relative_path(name)
    if (name != 'operator-policy.json' and name.split('/')[0] not in ROOTS
            or name == 'daily/lock' or name.endswith(('.lock', '-wal', '-shm', '-journal'))):
        raise StateBundleError('state_path_refused')
    return name


@contextmanager
def exclusive(settings):
    root = settings.data_root
    _safe_path(root)
    root.parent.mkdir(parents=True, exist_ok=True)
    lock = root.with_name(root.name + '.transfer.lock')
    _safe_path(lock)
    fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        yield
    finally:
        os.close(fd)
        lock.unlink()


def _writer(settings, api):
    if settings.hf_visibilities.get('state', 'private') != 'private':
        raise StateBundleError('state_must_be_private')
    secret = load_secret('hugging_face_write', settings)
    token = secret.reveal()
    return _HubWriter(api if api is not None else p._HubApi(secret), settings.hf_namespace,
                      settings.hf_repos['state'], role='state', write_token=token,
                      read_token=token, secret_values=lambda: p._loaded_secrets(settings, hf=True))


def _read(writer, settings, sha, name):
    return download_bytes(writer.api, writer.repo_id, name, revision=sha,
                          cache_dir=settings.cache_dir / 'state-transfer', token=writer._read_token)


def validate_index(payload):
    if len(payload) > MAX_INDEX:
        raise StateBundleError('state_index_oversize')
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise StateBundleError('duplicate_state_key')
            result[key] = value
        return result
    index = json.loads(payload, object_pairs_hook=unique)
    if set(index) != {'format', 'files', 'digest'} or index['format'] != 'kapa-state/1':
        raise StateBundleError('state_index_invalid')
    files = index['files']
    if not isinstance(files, dict) or len(files) > MAX_FILES or digest(encoded(files)) != index['digest']:
        raise StateBundleError('state_index_invalid')
    total = 0
    folded = set()
    for name, entry in files.items():
        allowed(name)
        if name.casefold() in folded:
            raise StateBundleError('state_path_collision')
        folded.add(name.casefold())
        if (not isinstance(entry, dict) or set(entry) != {'sha256', 'size'}
                or not isinstance(entry['sha256'], str) or not re.fullmatch('[0-9a-f]{64}', entry['sha256'])
                or type(entry['size']) is not int or not 0 <= entry['size'] <= MAX_FILE):
            raise StateBundleError('state_file_invalid')
        total += entry['size']
    if total > MAX_TOTAL:
        raise StateBundleError('state_bundle_oversize')
    if 'state/runtime.sqlite3' not in files or 'operator-policy.json' not in files:
        raise StateBundleError('state_required_file_missing')
    return index


def _frozen_bytes(settings, rid, name, expected_sha256):
    """Shared names (notably README/shards) are candidates, never identities."""
    for base in (settings.data_root / 'accumulation' / 'frozen' / rid,
                 settings.data_root / 'accumulation', *sorted(settings.snapshots_dir.glob('*'))):
        candidate = base / relative_path(name)
        _safe_path(candidate)
        if candidate.is_file():
            payload = candidate.read_bytes()
            if digest(payload) == expected_sha256:
                return payload
    raise StateBundleError('pending_snapshot_evidence_missing')


def _reconstruct(settings, api):
    """Restore working selections, plus metadata needed for retained ownership."""
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        # Old ACTIVE rows remain active in the ledger. They are not all roots.
        roots = {row['release_id'] for row in store.list_releases() if row['state'] == 'published'}
        for path in (settings.active_manifest, settings.active_manifest.with_name('previous.json')):
            if path.exists():
                pointer = p._read_manifest(path)
                rid = p._id(pointer['release_id'])
                trusted = p._trusted_published_manifest(settings, store, rid, path=path)
                canonical = p._trusted_published_manifest(settings, store, rid)
                p._require(trusted == canonical, 'published_manifest_untrusted')
                roots.add(rid)
        pending = settings.data_root / 'daily' / 'pending-job.txt'
        if pending.exists():
            rid = p._id(pending.read_text(encoding='utf-8').strip())
            row = store.get_release(rid)
            if row and row['state'] in ('published', 'active'):
                roots.add(rid)

        rebuilt = {}
        def published(rid):
            rid = p._id(rid)
            if rid in rebuilt:
                return rebuilt[rid]
            manifest = p._trusted_published_manifest(settings, store, rid)
            publisher = p._publisher(settings, api, read_only=True)
            ref = next(r for r in manifest['hugging_face_revisions'] if r['repo_id'] == publisher.repo_id)
            cache = settings.cache_dir / rid
            def load(name):
                return download_bytes(publisher.api, publisher.repo_id, name,
                    revision=ref['commit_sha'], cache_dir=cache, token=publisher._read_token)
            target = settings.snapshots_dir / rid
            try:
                if not target.exists():
                    materialize(manifest, target, load, enabled=True)
                p._verify_local(target, manifest)
            finally:
                if cache.exists():
                    shutil.rmtree(cache)
            rebuilt[rid] = manifest
            return manifest

        def producers(manifest, load):
            resolved = resolve_snapshot(manifest, load)
            return {part['producer_release_id'] for part in resolved.get('selected_partitions', [])
                    if part['producer_release_id'] != manifest['release_id']}

        needed = set()
        for rid in sorted(roots):
            manifest = published(rid)
            needed.update(producers(manifest, lambda name: (
                settings.snapshots_dir / rid / relative_path(name)).read_bytes()))
        for rid in sorted(needed):
            published(rid)

        # Built jobs bind the unpublished manifest; a committed publication can
        # still have a built job until journal finalization, and was restored above.
        for row in store._connection.execute("SELECT job_id,data FROM collection_jobs WHERE state='built'"):
            rid, data = p._id(row[0]), json.loads(row[1])
            if rid in rebuilt:
                continue
            manifest = p._read_manifest(settings.manifests_dir / (rid + '.json'))
            final_candidate = None
            if manifest_digest(manifest) != data['snapshot_digest']:
                # A journaled final envelope may be installed before the built
                # job transitions. Reconstruct its candidate from the frozen
                # manifest, only if the journal binds both exact documents.
                from .releases.batch import _load
                has_journal = store._connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='batch_publications'"
                ).fetchone()
                journal = _load(store, rid) if has_journal else None
                frozen = journal.get('manifest') if journal else None
                p._require(isinstance(frozen, dict) and frozen.get('release_id') == manifest['release_id'] == rid
                           and frozen.get('schema_version') == manifest['schema_version'] == 'kapa-runtime-release/2'
                           and manifest == journal.get('final_manifest')
                           and manifest_digest(frozen) == data['snapshot_digest'], 'frozen_manifest_changed')
                final_candidate = dumps_manifest(frozen).encode()
            hashes = {ref['path']: ref['sha256'] for ref in manifest.get('coverage_shards', [])}
            def load(name):
                if final_candidate is not None and name == 'manifests/release.json':
                    return final_candidate
                return _frozen_bytes(settings, rid, name, hashes[name])
            for producer in sorted(producers(manifest, load)):
                published(producer)
            hashes.update({entry['path']: entry['sha256']
                           for entry in resolve_snapshot_inventory(manifest, load)})
            target = settings.snapshots_dir / rid
            if not target.exists():
                materialize(manifest, target, load, enabled=True)
            p._verify_local(target, manifest)

        # _retained_owners resolves every historical manifest and its origins to
        # validate tombstones and immutable paths. Only their flat coverage shards
        # are needed, not old README/parquet inventories or recursive full copies.
        for row in store.list_releases():
            rid = p._id(row['release_id'])
            if rid in rebuilt or not any(e['state'] == 'published' and
                    e['evidence'].get('commit_reread') is True for e in row['guard_evidence']):
                continue
            manifest = p._trusted_published_manifest(settings, store, rid)
            refs = manifest.get('coverage_shards', [])
            if not refs:
                continue
            publisher = p._publisher(settings, api, read_only=True)
            ref = next(r for r in manifest['hugging_face_revisions'] if r['repo_id'] == publisher.repo_id)
            cache = settings.cache_dir / rid
            target = settings.snapshots_dir / rid
            hashes = {entry['path']: entry['sha256'] for entry in refs}
            def load(name):
                payload = download_bytes(publisher.api, publisher.repo_id, name,
                    revision=ref['commit_sha'], cache_dir=cache, token=publisher._read_token)
                p._require(digest(payload) == hashes[name], 'local_hash_mismatch')
                path = target / relative_path(name)
                _safe_path(path)
                path.parent.mkdir(parents=True, exist_ok=True)
                _atomic_write(path, payload)
                return payload
            try:
                resolve_snapshot(manifest, load)
                p._verify_local(target, {'files': [dict(path=r['path'], sha256=r['sha256'], rows=0)
                                                 for r in refs]})
            finally:
                if cache.exists():
                    shutil.rmtree(cache)


def pull(settings, *, api=None):
    with exclusive(settings):
        root = settings.data_root
        # Never overwrite a working ledger or allow a partial restore to be saved.
        if root.exists() and any(root.iterdir()):
            raise StateBundleError('state_pull_requires_empty_root')
        auth = state_auth.key(StateBundleError)
        writer = _writer(settings, api)
        writer._private()
        head, tree = writer._head_tree()
        if INDEX not in tree:
            raise StateBundleError('state_not_initialized')
        root.parent.mkdir(parents=True, exist_ok=True)
        temp = Path(tempfile.mkdtemp(prefix='state-pull-', dir=root.parent))
        staged = replace(settings, data_root=temp)
        try:
            index = validate_index(state_auth.verify(_read(writer, staged, head, INDEX),
                                                     auth, writer.repo_id, StateBundleError))
            for name, entry in index['files'].items():
                payload = _read(writer, staged, head, 'blobs/' + entry['sha256'])
                if len(payload) != entry['size'] or digest(payload) != entry['sha256']:
                    raise StateBundleError('state_content_corrupt')
                target = temp / name
                _safe_path(target)
                target.parent.mkdir(parents=True, exist_ok=True)
                _atomic_write(target, payload)
            con = sqlite3.connect(temp / 'state/runtime.sqlite3')
            try:
                if con.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
                    raise StateBundleError('state_ledger_corrupt')
            finally:
                con.close()
            _reconstruct(staged, api)
            writer._require_head(head)
            _atomic_write(temp / RECEIPT, encoded({'repo': writer.repo_id, 'head': head}))
            if root.exists():
                root.rmdir()
            os.replace(temp, root)
        finally:
            if temp.exists():
                shutil.rmtree(temp)
        return {'state': 'restored', 'commit_sha': head}


def _remote_blob_matches(writer, settings, head, name, payload):
    """Trust only complete pinned LFS identity metadata; git blob IDs are SHA-1."""
    entries = writer.api.get_paths_info(writer.repo_id, [name], repo_type='dataset',
        revision=head, expand=True, token=writer._read_token)
    if len(entries) == 1 and getattr(entries[0], 'path', None) == name:
        info = entries[0]
        size = getattr(info, 'size', None)
        lfs = getattr(info, 'lfs', None)
        sha = lfs.get('sha256') if isinstance(lfs, dict) else getattr(lfs, 'sha256', None)
        lfs_size = lfs.get('size') if isinstance(lfs, dict) else getattr(lfs, 'size', None)
        if (isinstance(sha, str) and re.fullmatch('[0-9a-f]{64}', sha)
                and type(size) is int and size >= 0
                and (lfs_size is None or (type(lfs_size) is int and lfs_size == size))):
            if sha != digest(payload) or size != len(payload):
                raise StateBundleError('state_remote_blob_corrupt')
            return True
    if _read(writer, settings, head, name) != payload:
        raise StateBundleError('state_remote_blob_corrupt')
    return True


def push(settings, *, initial=False, api=None):
    with exclusive(settings):
        auth = state_auth.key(StateBundleError)
        writer = _writer(settings, api)
        writer._private()
        head, tree = writer._head_tree()
        receipt = settings.data_root / RECEIPT
        if initial:
            if INDEX in tree or receipt.exists():
                raise StateBundleError('state_already_initialized')
        else:
            _safe_path(receipt)
            bound = json.loads(receipt.read_bytes())
            if bound != {'repo': writer.repo_id, 'head': head}:
                raise StateBundleError('state_parent_changed')
        secrets = tuple(writer.secret_values())
        if auth is not None:
            secrets += (Secret(auth.hex()),)
            if not initial:
                validate_index(state_auth.verify(_read(writer, settings, head, INDEX),
                                                 auth, writer.repo_id, StateBundleError))
        files, payloads = {}, {}
        total = 0
        # Writer lock spans the backup and evidence scan for a coherent bundle.
        with StateStore(settings.state_db) as store:
            with tempfile.TemporaryDirectory(prefix='state-backup-', dir=settings.data_root.parent) as directory:
                backup = Path(directory) / 'ledger.sqlite3'
                destination = sqlite3.connect(backup)
                try:
                    store._connection.backup(destination)
                finally:
                    destination.close()
                candidates = [settings.data_root / 'operator-policy.json']
                for name in sorted(ROOTS):
                    base = settings.data_root / name
                    _safe_path(base)
                    if base.exists():
                        for parent, dirs, names in os.walk(base, followlinks=False):
                            for child in dirs + names:
                                _safe_path(Path(parent) / child)
                            candidates.extend(Path(parent) / name for name in names)
                for path in candidates:
                    name = path.relative_to(settings.data_root).as_posix()
                    if name == 'daily/lock' or name.endswith(('.lock', '-wal', '-shm', '-journal')):
                        continue
                    allowed(name)
                    _safe_path(path)
                    source = backup if path == settings.state_db else path
                    if not source.is_file() or source.stat().st_size > MAX_FILE:
                        raise StateBundleError('state_file_oversize_or_special')
                    payload = source.read_bytes()
                    scan_secret_payload(name.encode(), 'state-path', secrets)
                    scan_secret_payload(payload, name, secrets, schema_version=None)
                    sha = digest(payload)
                    files[name] = {'sha256': sha, 'size': len(payload)}
                    payloads['blobs/' + sha] = payload
                    total += len(payload)
                    if len(files) > MAX_FILES or total > MAX_TOTAL:
                        raise StateBundleError('state_bundle_oversize')
        index = encoded({'format': 'kapa-state/1', 'files': files, 'digest': digest(encoded(files))})
        validate_index(index)
        index = state_auth.sign(index, auth, writer.repo_id)
        if len(index) > MAX_INDEX:
            raise StateBundleError('state_index_oversize')
        scan_secret_payload(index, INDEX, secrets)
        payloads[INDEX] = index
        operations = []
        for name, payload in payloads.items():
            if name in tree:
                if name.startswith('blobs/'):
                    _remote_blob_matches(writer, settings, head, name, payload)
                    continue
                if _read(writer, settings, head, name) == payload:
                    continue
            operations.append(CommitOperationAdd(path_in_repo=name, path_or_fileobj=payload))
        for name in tree:
            if name.startswith('blobs/') and name not in payloads:
                operations.append(CommitOperationDelete(path_in_repo=name))
        writer._require_head(head)
        if operations:
            result = writer.api.create_commit(writer.repo_id, repo_type='dataset', operations=operations,
                parent_commit=head, token=writer._token, commit_message='Save private continuation state')
            head = result.oid
        writer._require_head(head)
        _atomic_write(receipt, encoded({'repo': writer.repo_id, 'head': head}))
        return {'state': 'saved', 'commit_sha': head, 'files': len(files)}
