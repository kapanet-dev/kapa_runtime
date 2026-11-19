# SPDX-License-Identifier: GPL-3.0-only
"""Explicit removal of permanently withdrawn observations from S head trees."""
from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
import tempfile
from datetime import datetime, timezone

from . import layout_s as s
from .activate import _atomic_write
from .batch import _load
from .manifest import build_manifest, dumps_manifest, manifest_digest, relative_path
from .manifest_v2 import KEY
from .publish_s import publish_s
from .s_accumulation import withdrawals
from .snapshot import check_parent, materialize, published_digest
from .spool import Spool, inventory_digest
from ..storage.parquet import _safe_path
from ..storage.state import StateStore, _dump

VERSION = 'kapa-s-withdrawal/1'
KIND = 'layout-s-withdrawal'


def _pack_map(m):
    return {ref['path']: ref for ref in m['release_packs']}


def verify_retained_transition(settings, store, row, manifest, new, previous):
    from .. import pipeline as p, accumulation as a
    proof = manifest['quality'].get('layout_s_withdrawal')
    if not isinstance(proof, dict) or proof.get('version') != VERSION:
        raise p.PipelineError('immutable_path_conflict')
    bound = a.digest(proof)
    p._require(any(event['state'] == 'published' and event['evidence'].get('commit_reread') is True and
                   event['evidence'].get('layout_s_withdrawal_sha256') == bound
                   for event in row['guard_evidence']), 'immutable_path_conflict')
    parent = p._trusted_published_manifest(settings, store, manifest['parent_snapshot']['release_id'])
    old = _pack_map(parent).get(new['path'])
    changes = [v for v in proof['packs'] if v['new'] == new and v['old'] == old]
    p._require(old is not None and manifest_digest(parent) == manifest['parent_snapshot']['digest'] and
               all(old.get(k) == v for k, v in previous.items()) and len(changes) == 1 and
               new['producer_release_id'] == old['producer_release_id'] and
               0 < len(changes[0]['removed']) and set(changes[0]['removed']) <=
               set(manifest['withdrawn_observations']) - set(parent['withdrawn_observations']),
               'immutable_path_conflict')


def _selection(resolved, store):
    from .. import pipeline as p
    selected = {}
    for part in resolved['selected_partitions']:
        digest = published_digest(store, part['producer_release_id'])
        p._require(part['origin_digest'] in (None, digest), 'layout_s_producer_untrusted')
        selected[part['observation_id']] = {n: v for n, v in part.items() if n != 'files'} | {'origin_digest': digest}
    return selected


def _witness(part):
    return {n: part[n] for n in KEY | {'observation_id', 'producer_release_id'}}


def assert_transition(parent, m, old, new, store):
    """Independent proof over both the authenticated input and the frozen output."""
    from .. import pipeline as p
    proof = m['quality']['layout_s_withdrawal']
    removed = set(m['withdrawn_observations']) - set(parent['withdrawn_observations'])
    before, after = _pack_map(parent), _pack_map(m)
    p._require(before.keys() == after.keys() and not m['batch_scope']['declared_pairs'],
               'layout_s_withdrawal_equivalence_failed')
    witnesses = s.tombstones(parent)
    changes = []
    found = set()
    for name in sorted(before):
        if before[name] == after[name]:
            continue  # Byte equality for all unchanged paths is part of each inventory proof.
        a, b = s.audit_pack(before[name], old[name]), s.audit_pack(after[name], new[name])
        dropped = a.keys() & removed
        p._require(dropped and not dropped & found and b == {oid: part for oid, part in a.items() if oid not in dropped},
                   'layout_s_withdrawal_equivalence_failed')
        found.update(dropped)
        witnesses.update({oid: _witness(a[oid]) for oid in dropped})
        changes.append(dict(old=before[name], new=after[name], removed=sorted(dropped)))
    p._require(removed == found and s.tombstones(m) == witnesses and
               proof == dict(version=VERSION, packs=changes), 'layout_s_withdrawal_equivalence_failed')
    old_resolved = s.resolve(parent, old.__getitem__)
    new_resolved = s.resolve(m, new.__getitem__)
    old_view = _selection(old_resolved, store)
    p._require(_selection(new_resolved, store) == {oid: part for oid, part in old_view.items() if oid not in removed},
               'layout_s_withdrawal_equivalence_failed')
    p._require(old_resolved['coverage']['declared'] == new_resolved['coverage']['declared'],
               'layout_s_withdrawal_equivalence_failed')


def prepare(settings, store, parent, *, release_id):
    from .. import pipeline as p, accumulation as a
    root = settings.snapshots_dir / parent['release_id']
    p._verify_local(root, parent)
    recorded = withdrawals(store)
    removed = recorded - set(parent['withdrawn_observations'])
    p._require(bool(removed), 'layout_s_no_pending_withdrawal')
    refs = []
    changes = []
    witnesses = s.tombstones(parent)
    pack_bytes = {}
    for old in parent['release_packs']:
        body = a._load(root, old['path'])
        original = s.audit_pack(old, body)
        matched = original.keys() & removed
        ref = old
        if matched:
            ref, body = s.rewrite_pack(old, body, matched)
            changes.append(dict(old=old, new=ref, removed=sorted(matched)))
            witnesses.update({oid: _witness(original[oid]) for oid in matched})
        refs.append(ref)
        pack_bytes[ref['path']] = body
    p._require(removed <= witnesses.keys(), 'layout_s_withdrawal_observation_unbound')
    resolved = s.resolve(parent, lambda name: a._load(root, name))
    selected = [{n: v for n, v in part.items() if n != 'files'} | {
                    'origin_digest': published_digest(store, part['producer_release_id'])}
                for part in resolved['selected_partitions'] if part['observation_id'] not in removed]
    revision = p._git_revision(settings)
    siblings, _ = p.workspace_guard.capture(settings)
    policy = p._policy(settings)
    p._require(policy.get('fixture_evidence', {}).get('passed') is True and
               policy['fixture_evidence'].get('github_revision') == revision, 'build_evidence_required')
    quality = dict(passed=True, legal_verified=False, terms_evidence=a._terms(policy), fixture_revision=revision,
        layout_s_migration_date=parent['quality'].get('layout_s_migration_date', parent['created_at'][:10]),
        producer_bindings={ref['producer_release_id']: published_digest(store, ref['producer_release_id'])
                           for ref in refs})
    quality['layout_s_withdrawal'] = dict(version=VERSION, packs=changes)
    quality['layout_s_tombstones'] = dict(version='kapa-s-tombstones/1',
                                         observations=[witnesses[oid] for oid in sorted(witnesses)])
    template = build_manifest(release_id=release_id, state='validated', files=[],
        created_at=datetime.now(timezone.utc), parser_version=parent['parser_version'], source_runs=[],
        github_revisions={'pacappkor/kapa_runtime': revision, **siblings}, quality=quality)
    template.update(release_kind='batch', parent_snapshot=dict(release_id=parent['release_id'],
        digest=manifest_digest(parent)), batch_scope={'declared_pairs': []})
    m, payloads = s.build(template, selected, resolved['coverage']['declared'], refs,
        pack_bytes, routing=parent['routing'], withdrawn=recorded | set(parent['withdrawn_observations']))
    notice = s.card(m)
    m['files'] = [dict(path='README.md', sha256=hashlib.sha256(notice).hexdigest(), rows=0)]
    payloads['README.md'] = notice
    return m, payloads


def _install(settings, store, rid, data):
    from .. import pipeline as p
    spool = Spool(settings.state_db.parent / 'publication-spool')
    m = spool.read_document(data['manifest_blob'])
    p._require(manifest_digest(m) == data['snapshot_digest'] and
               inventory_digest(data['entries']) == data['entries_digest'], 'frozen_manifest_changed')
    entries = {entry['path']: entry for entry in data['entries']}
    def load(name):
        return spool.read(entries[name])
    destination = settings.snapshots_dir / rid
    _safe_path(destination)
    if not destination.exists():
        with tempfile.TemporaryDirectory(prefix='layout-s-withdrawal-', dir=settings.snapshots_dir) as temporary:
            candidate = Path(temporary) / 'snapshot'
            materialize(m, candidate, load, enabled=True)
            os.replace(candidate, destination)
    p._verify_local(destination, m)
    frozen = settings.data_root / 'accumulation' / 'frozen' / rid
    for name, entry in entries.items():
        target = frozen / relative_path(name)
        _safe_path(target)
        if target.exists():
            p._require(p._hash(target) == entry['sha256'], 'layout_s_frozen_evidence_changed')
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            _atomic_write(target, load(name))
    _atomic_write(settings.manifests_dir / (rid + '.json'), dumps_manifest(m).encode())
    store._connection.execute("UPDATE collection_jobs SET state='built' WHERE job_id=?", (rid,))
    return m


def _run(settings, release_id, apply, api):
    from .. import pipeline as p, accumulation as a
    p._id(release_id)
    p._check_identifiers(p._loaded_secrets(settings), release_id)
    pending = settings.data_root / 'daily' / 'pending-job.txt'
    _safe_path(pending)
    p._require(not pending.exists(), 'layout_s_daily_pending')
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        con = store._connection
        con.execute('CREATE TABLE IF NOT EXISTS batch_publications '
                    '(job_id TEXT PRIMARY KEY,data TEXT NOT NULL,digest TEXT NOT NULL)')
        journal = _load(store, release_id)
        p._require(not journal or not journal.get('operator_review'), 'layout_s_operator_review_required')
        row = con.execute('SELECT state,data FROM collection_jobs WHERE job_id=?', (release_id,)).fetchone()
        data = json.loads(row[1]) if row else None
        if row:
            p._require(data.get('kind') == KIND, 'layout_s_withdrawal_id_unavailable')
            p._require(apply, 'layout_s_withdrawal_resume_required')
        release = store.get_release(release_id)
        if release and release['state'] in ('published', 'active'):
            final = p._trusted_published_manifest(settings, store, release_id)
            p._require(row is not None and 'layout_s_withdrawal' in final['quality'], 'layout_s_withdrawal_id_unavailable')
            if journal:
                p._require(journal.get('final_manifest') == final, 'layout_s_journal_conflict')
                spool = Spool(settings.state_db.parent / 'publication-spool')
                for phase in ('staging', 'public'):
                    writer = p._publisher(settings, api, staging=phase == 'staging', read_only=True)
                    ref = final['staging_revision'] if phase == 'staging' else final['hugging_face_revisions'][0]
                    p._require(ref['repo_id'] == writer.repo_id == journal[phase]['repo'], 'publication_target_changed')
                    body = spool.replay(journal['inventory'], journal['inventory_digest'], writer)
                    writer._verify_inventory(ref['commit_sha'], body, settings.cache_dir / 'layout-s-withdrawal-finalize')
                    writer._require_head(ref['commit_sha'])
                con.execute("UPDATE collection_jobs SET state='published' WHERE job_id=?", (release_id,))
                con.execute('DELETE FROM batch_publications WHERE job_id=?', (release_id,))
            if release['state'] == 'active':
                p._require(p._read_manifest(settings.active_manifest) == final, 'layout_s_withdrawal_id_unavailable')
                return dict(state='active', release_id=release_id)
            return dict(state='published', release_id=release_id)
        jobs = {r[0] for r in con.execute("SELECT job_id FROM collection_jobs WHERE state IN "
                                         "('preparing','running','paused','built','blocked','operator-review')")}
        p._require(not jobs - {release_id}, 'resume_existing_job_required')
        parent = p._read_manifest(settings.active_manifest)
        p._require(parent['schema_version'] == s.RELEASE, 'layout_s_migration_required')
        check_parent(store, dict(release_id=parent['release_id'], digest=manifest_digest(parent)),
                     active_path=settings.active_manifest, publication_job=release_id)
        destination = settings.snapshots_dir / release_id
        if row:
            p._require(data['parent_digest'] == manifest_digest(parent), 'layout_s_withdrawal_authority_changed')
            if row[0] == 'preparing':
                m = _install(settings, store, release_id, data)
            else:
                m = journal['manifest'] if journal else p._read_manifest(settings.manifests_dir / (release_id + '.json'))
            p._require(manifest_digest(m) == data['snapshot_digest'], 'frozen_manifest_changed')
        else:
            a._new_job_id(settings, store, parent, release_id)
            m, payloads = prepare(settings, store, parent, release_id=release_id)
            _safe_path(settings.cache_dir)
            settings.cache_dir.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix='layout-s-withdrawal-', dir=settings.cache_dir) as temporary:
                preview = Path(temporary) / 'snapshot'
                materialize(m, preview, payloads.__getitem__, enabled=True)
                result = publish_s(settings, store, job_id=release_id, manifest=m, root=preview,
                                   dry_run=True, api=api, withdrawal=True)
            if not apply:
                return result | {'withdrawn_observations': len(m['withdrawn_observations']) - len(parent['withdrawn_observations']),
                                 'rewritten_packs': len(m['quality']['layout_s_withdrawal']['packs'])}
            spool = Spool(settings.state_db.parent / 'publication-spool')
            entries = spool.freeze(payloads)
            data = dict(kind=KIND, parent_digest=manifest_digest(parent), snapshot_digest=manifest_digest(m),
                        manifest_blob=spool.put_document(m), entries=entries, entries_digest=inventory_digest(entries))
            con.execute("INSERT INTO collection_jobs VALUES (?,'preparing',?)", (release_id, _dump(data)))
            m = _install(settings, store, release_id, data)
        return publish_s(settings, store, job_id=release_id, manifest=m, root=destination,
                         api=api, withdrawal=True)


def withdraw_layout_s(settings, *, release_id, apply=False, dry_run=True, api=None):
    """Only explicit apply is consent; activate only after both destinations verify."""
    from .. import pipeline as p
    from ..state_bundle import exclusive
    with exclusive(settings):
        result = _run(settings, release_id, apply, api)
        if result['state'] == 'published':
            return p.activate(settings, release_id=release_id, api=api, cumulative=True)
        return result
