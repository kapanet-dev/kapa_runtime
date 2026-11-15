# SPDX-License-Identifier: GPL-3.0-only
"""S publication and two-boundary in-place cutover using the durable batch spool."""
from __future__ import annotations

import copy
from datetime import datetime, timezone
import hashlib
import json

from . import layout_s as s
from .batch import _save, _load, _envelope, _commit
from .hf import PublishError, _verified_promotion
from .manifest import dumps_manifest, manifest_digest, relative_path
from .snapshot import check_parent
from .spool import Spool, inventory_digest
from ..models import ReleaseState
from ..storage.state import REQUIRED_GUARDS


def _baseline(settings, store, writer):
    """Verify the whole pinned tree against trusted current + retained ownership."""
    from .. import pipeline as p
    head, remote = writer._head_tree()
    retained = p._previous_repo_files(settings, store, writer.repo_id)
    manifests = []
    for row in store.list_releases():
        if row['state'] in ('published', 'active'):
            m = p._trusted_published_manifest(settings, store, row['release_id'])
            refs = m['hugging_face_revisions'] + ([m['staging_revision']] if m.get('staging_revision') else [])
            if any(r['repo_id'] == writer.repo_id for r in refs):
                manifests.append(m)
    cache = settings.cache_dir / 'layout-s-baseline'
    for m in reversed(manifests):
        candidate = copy.deepcopy(m)
        candidate['hugging_face_revisions'] = [dict(repo_id=writer.repo_id, commit_sha=head)]
        report = writer.verify(head, candidate, cache, previous_files=retained, evidence_store=store)
        if report.passed:
            payloads = {}
            for name, sha, version in report.verified_inventory:
                body = writer._download(name, head, cache, sha, unchanged=True)
                p._require(hashlib.sha256(body).hexdigest() == sha, 'layout_s_baseline_changed')
                writer._inspect(body, name, schema_version=version)
                payloads[name] = body
            writer._require_head(head)
            return payloads, head, retained
    p._require(not manifests and set(remote) <= {'.gitattributes'}, 'layout_s_baseline_unverified')
    payloads = {}
    if '.gitattributes' in remote:
        from .hf import download_bytes
        body = download_bytes(writer.api, writer.repo_id, '.gitattributes', revision=head,
            cache_dir=cache, token=writer._read_token)
        writer._inspect(body, '.gitattributes')
        store.bind_repository_attributes(writer.repo_id, hashlib.sha256(body).hexdigest())
        payloads['.gitattributes'] = body
    else:
        store.bind_repository_attributes(writer.repo_id, None)
    return payloads, head, retained


def _folders(old_paths):
    result = {}
    for prefix in ('data/observations/', 'manifests/coverage/', 'data/asset_type=apartment/'):
        paths = sorted(n for n in old_paths if n.startswith(prefix))
        if paths:
            result[prefix] = paths
    return result


def _tag(writer, head):
    """Do not move or silently adopt a conflicting v2-final tag."""
    refs = writer.api.list_repo_refs(writer.repo_id, repo_type='dataset', token=writer._read_token)
    tags = [tag for tag in refs.tags if tag.name == 'v2-final']
    if len(tags) > 1 or (tags and tags[0].target_commit != head):
        raise PublishError('Migration tag conflict', reason='layout_s_tag_conflict')
    if not tags:
        writer._require_head(head)
        writer.api.create_tag(writer.repo_id, tag='v2-final', revision=head,
            repo_type='dataset', token=writer._token)
    info = writer.api.repo_info(writer.repo_id, repo_type='dataset', revision='refs/tags/v2-final',
                                token=writer._read_token)
    if getattr(info, 'sha', None) != head:
        raise PublishError('Migration tag verification failed', reason='layout_s_tag_unverified')


def _transition(store, job, m, final=None):
    if store.get_release(job) is None:
        store.transition_release(job, 'draft', {'job_id': job})
    states = ['draft', 'collecting', 'collected', 'normalized', 'validated', 'uploaded-candidate', 'published']
    target = 'published' if final else 'validated'
    for state in states[1:states.index(target) + 1]:
        row = store.get_release(job)
        if row['state'] not in states:
            raise PublishError('S publication state blocked')
        if states.index(row['state']) >= states.index(state):
            continue
        evidence = {name: True for name in REQUIRED_GUARDS.get(ReleaseState(state), ())}
        evidence.update(job_id=job, validated_manifest_sha256=manifest_digest(m))
        if state == 'published':
            evidence['published_manifest_sha256'] = manifest_digest(final)
        store.transition_release(job, state, evidence)


def _restore(settings, store, job, journal, writer, phase, cache):
    """Restore exact frozen bytes through the existing sealed restoration authority."""
    from .. import pipeline as p
    spool = Spool(settings.state_db.parent / 'publication-spool')
    restore = journal[phase + '_restore']
    head, _ = writer._head_tree()
    pending = store.promotion(job)
    restored = journal.get(phase + '_restored_sha')
    if restored and pending is None:
        p._require(head == restored, 'layout_s_recovery_expected_head_required')
        payloads = spool.replay(restore, inventory_digest(restore), writer)
        writer._verify_inventory(head, payloads, cache)
        return
    known = {record.get('sha') for name, record in journal.items()
             if isinstance(record, dict) and record.get('repo') == writer.repo_id and record.get('sha')}
    if pending:
        p._require(pending['repo_id'] == writer.repo_id and pending['public_commit_sha'] == head and
                   pending.get('restore_digest') == inventory_digest(restore), 'layout_s_recovery_expected_head_required')
    else:
        p._require(head in known, 'layout_s_recovery_expected_head_required')
        store.save_promotion(job, dict(repo_id=writer.repo_id, public_commit_sha=head,
            restore_inventory=restore, restore_digest=inventory_digest(restore), layout_s=True))
    authority = store._restoration_authority(job, writer.repo_id)
    restoring = p._publisher(settings, writer.api, staging=phase == 'staging', restoration=authority)
    payloads = spool.replay(restore, inventory_digest(restore), restoring)
    # Exceptional restoration still has the S cap. A failure preserves the journal.
    removed = set(restoring._head_tree()[1]) - set(payloads)
    restoring._delta_plan(payloads, head, cache, removed, folder_deletes={})
    sha = restoring._restore_journal(bounded=True, cache_dir=cache)
    evidence = store.promotion(job)
    evidence['public_commit_sha'] = sha
    store.save_promotion(job, evidence)
    restoring._verify_inventory(sha, payloads, cache)
    restoring._require_head(sha)
    journal[phase + '_restored_sha'] = sha
    journal['rolled_back'] = True
    _save(store, job, journal)
    store.finish_promotion(job)


def resume_rollback(settings, store, job, journal, api):
    """Resume only journal-bound restoration; revoked collection terms do not block it."""
    from .. import pipeline as p
    p._require(journal.get('rollback_requested'), 'layout_s_recovery_not_requested')
    for phase in ('public', 'staging'):
        pending = store.promotion(job)
        repo = journal[phase]['repo']
        if pending and pending['repo_id'] != repo:
            continue  # Finish the currently journaled destination first below.
        if not pending and not journal.get(phase + '_restored_sha'):
            records = [journal.get(phase + '_cleanup', {}), journal[phase]]
            sha = next((r.get('sha') for r in records if r.get('sha')), None)
            if sha is None:
                continue  # No acknowledged write at this destination.
            entries = journal[phase + '_restore']
            store.save_promotion(job, dict(repo_id=repo, public_commit_sha=sha,
                restore_inventory=entries, restore_digest=inventory_digest(entries), layout_s=True))
        authority = store._restoration_authority(job, repo) if store.promotion(job) else None
        if authority is None:
            # A completed restoration is still verified, with an authority for the
            # exact same frozen inventory and acknowledged restored head.
            entries = journal[phase + '_restore']
            store.save_promotion(job, dict(repo_id=repo, public_commit_sha=journal[phase + '_restored_sha'],
                restore_inventory=entries, restore_digest=inventory_digest(entries), layout_s=True))
            authority = store._restoration_authority(job, repo)
        writer = p._publisher(settings, api, staging=phase == 'staging', restoration=authority)
        _restore(settings, store, job, journal, writer, phase, settings.cache_dir / (job + '-restore'))
    # A pending staging restoration can cause the first public pass to skip.
    if any(journal.get(name, {}).get('sha') and not journal.get(name + '_restored_sha')
           for name in ('public', 'staging')):
        return resume_rollback(settings, store, job, journal, api)
    store._connection.execute("UPDATE collection_jobs SET state='blocked' WHERE job_id=?", (job,))
    raise p.PipelineError('layout_s_publication_rolled_back')


def finalize_retirements(store, journal, job):
    if journal.get('migration'):
        store._connection.execute('CREATE TABLE IF NOT EXISTS layout_s_retirements '
                                  '(repo_id TEXT,path TEXT,release_id TEXT,PRIMARY KEY(repo_id,path))')
        for phase in ('staging', 'public'):
            store._connection.executemany('INSERT OR IGNORE INTO layout_s_retirements VALUES (?,?,?)',
                [(journal[phase]['repo'], name, job) for name in journal['retired']])


def publish_s(settings, store, *, job_id, manifest, root, dry_run=False, api=None, migration=False):
    from .. import pipeline as p, accumulation as a
    from .activate import _atomic_write
    p._require(settings.hf_visibilities.get('market') == 'public', 'batch_requires_public_market')
    m = manifest
    p._require(m['schema_version'] == s.RELEASE and (m['release_kind'] == 'migration') == migration,
               'layout_s_candidate_required')
    p._verify_local(root, m)
    parent = p._trusted_published_manifest(settings, store, m['parent_snapshot']['release_id'])
    p._require(manifest_digest(parent) == m['parent_snapshot']['digest'], 'layout_s_parent_untrusted')
    if migration:
        p._require(parent['schema_version'] == 'kapa-runtime-release/2', 'layout_s_v2_active_required')
    else:
        p._require(parent['schema_version'] == s.RELEASE, 'layout_s_migration_required')
        inherited = [ref for ref in m['release_packs'] if ref['producer_release_id'] != job_id]
        p._require(inherited == parent['release_packs'] and
                   len(m['release_packs']) == len(inherited) + 1, 'layout_s_immutable_producer_conflict')
        p._require(m['withdrawn_observations'] == parent['withdrawn_observations'],
                   'layout_s_withdrawal_maintenance_required')
        for base, leaves in parent['routing'].items():
            p._require(base in m['routing'] and set(leaves) <= set(m['routing'][base]), 'layout_s_routing_changed')
    from .snapshot import published_digest
    withdrawn = set()
    for row in store.list_releases():
        for event in row['guard_evidence']:
            evidence = event['evidence']
            if evidence.get('reason') == 'observation_withdrawn':
                oid = evidence.get('observation_id')
                p._require(isinstance(oid, str), 'layout_s_ambiguous_tombstone')
                withdrawn.add(oid)
            elif evidence.get('reason') == 'retained_partition_removed':
                path = evidence.get('removed_path', '')
                if path.startswith('data/observations/'):
                    withdrawn.add(path.split('/')[2])
                elif path.startswith('data/releases/'):
                    raise p.PipelineError('layout_s_withdrawal_maintenance_required')
    # Routine publication cannot authorize the exceptional immutable-pack rewrite.
    # New withdrawals therefore block until a reviewed maintenance root exists.
    p._require(withdrawn <= set(m['withdrawn_observations']), 'layout_s_withdrawal_maintenance_required')
    for ref in m['release_packs']:
        producer = ref['producer_release_id']
        if producer == job_id:
            p._require(ref['path'].split('/')[2] == str(datetime.now(timezone.utc).year),
                       'layout_s_publication_year_changed')
        else:
            bound = published_digest(store, producer)
            p._require(m['quality'].get('producer_bindings', {}).get(producer) == bound,
                       'layout_s_producer_untrusted')
    p._require(a._terms(p._policy(settings)) == m['quality']['terms_evidence'], 'terms_changed_rebuild_required')
    staging, public = p._publisher(settings, api, staging=True), p._publisher(settings, api)
    staging.verification_session = public.verification_session
    cache = settings.cache_dir / (job_id + '-layout-s')
    spool = Spool(settings.state_db.parent / 'publication-spool')
    journal = _load(store, job_id)
    def guard():
        check_parent(store, m['parent_snapshot'], active_path=settings.active_manifest, publication_job=job_id)
    guard()
    if journal is None:
        stage_old, stage_parent, stage_retained = _baseline(settings, store, staging)
        public_old, public_parent, public_retained = _baseline(settings, store, public)
        payloads = {f['path']: (root / relative_path(f['path'])).read_bytes() for f in s.inventory(m)}
        payloads['manifests/release.json'] = dumps_manifest(m).encode()
        if '.gitattributes' in public_old:
            payloads['.gitattributes'] = public_old['.gitattributes']
        p._require(stage_old.get('.gitattributes') == public_old.get('.gitattributes'), 'layout_s_attributes_differ')
        retired = (set(stage_old) | set(public_old)) - set(payloads)
        if not migration:
            p._require(not any(n.startswith(('data/observations/', 'manifests/coverage/',
                'data/asset_type=')) for n in retired), 'layout_s_migration_required')
        # Only exact known, fully verified old bytes may be retired. No prefix grants authority.
        folders = _folders(retired) if migration else {}
        mapped_retirements = set().union(set(), *map(set, folders.values()))
        mapped_retirements.update(name for name in retired if name == 'quality/summary.json' or name.startswith('schemas/'))
        p._require(not migration or retired <= mapped_retirements, 'layout_s_unmapped_legacy_path')
        overlap = dict(stage_old)
        for name, body in public_old.items():
            if name.startswith('data/') and name in overlap:
                p._require(overlap[name] == body, 'immutable_path_conflict')
            overlap[name] = body
        overlap.update(payloads)
        plans = {}
        for phase, writer, old, parent in (('staging', staging, stage_old, stage_parent),
                                           ('public', public, public_old, public_parent)):
            target = overlap if migration else payloads
            tombstones = sorted(set(old) - set(target))
            _, counts = writer._delta_plan(target, parent, cache, tombstones, folder_deletes={})
            cleanup = dict(bytes=0, ops=len(folders) + len(retired - set().union(set(), *map(set, folders.values()))),
                           files=len(payloads)) if migration else None
            p._require(cleanup is None or cleanup['ops'] <= s.MAX_OPS, 'layout_s_migration_budget_exceeded')
            plans[phase] = dict(add=counts, cleanup=cleanup) if migration else counts
        if dry_run:
            return dict(state='planned', dry_run=True, release_id=job_id, **plans,
                        retired_files=len(retired), directory_delete_operations=len(folders),
                        v2_final={'staging': stage_parent, 'public': public_parent} if migration else None)
        entries, overlaps = spool.freeze(payloads), spool.freeze(overlap)
        journal = dict(kind='layout-s', migration=migration, manifest=m, plans=plans,
            inventory=entries, inventory_digest=inventory_digest(entries),
            overlap=overlaps, overlap_digest=inventory_digest(overlaps),
            staging_restore=spool.freeze(stage_old), public_restore=spool.freeze(public_old),
            retired=sorted(retired), folders=folders, staging_retained=stage_retained, public_retained=public_retained,
            staging=dict(repo=staging.repo_id, parent=stage_parent, tombstones=sorted(set(stage_old) - set(overlap if migration else payloads))),
            public=dict(repo=public.repo_id, parent=public_parent, tombstones=sorted(set(public_old) - set(overlap if migration else payloads))))
        _save(store, job_id, journal)
    else:
        p._require(not dry_run, 'recovery_required')
        p._require(journal.get('kind') == 'layout-s' and journal['manifest'] == m and
                   journal['migration'] == migration and not journal.get('rolled_back'), 'layout_s_journal_conflict')
        p._require(journal['staging']['repo'] == staging.repo_id and journal['public']['repo'] == public.repo_id,
                   'publication_target_changed')
    _transition(store, job_id, m)
    payloads = spool.replay(journal['inventory'], journal['inventory_digest'], staging)
    overlap = spool.replay(journal['overlap'], journal['overlap_digest'], staging) if migration else payloads
    candidate_hash = hashlib.sha256(payloads['manifests/release.json']).hexdigest()
    if migration:
        for phase, writer in (('staging', staging), ('public', public)):
            # On resume, verify the original tag, not the partially advanced head.
            if not journal.get(phase + '_tagged'):
                _tag(writer, journal[phase]['parent'])
                journal[phase + '_tagged'] = True
                _save(store, job_id, journal)
    stage_sha = (journal['staging']['sha'] if journal.get('staging_cleanup', {}).get('attempted') else
                 _commit(store, job_id, journal, 'staging', staging, overlap,
                         journal['staging']['parent'], cache, guard))
    staged_overlap = _envelope(m, staging.repo_id, stage_sha, candidate_hash)
    retained_overlap = []
    if migration:
        # Bound legacy schemas/hashes from the verified frozen overlap, not S's schema.
        retained_overlap = [{**f, 'data_schema_version': 'kapa-runtime-data/2'}
            for f in journal['staging_retained'] if f['path'] in journal['retired']]
        known = {f['path'] for f in retained_overlap}
        for f in journal['public_retained']:
            if f['path'] in journal['retired'] and f['path'] not in known:
                retained_overlap.append(f)
                known.add(f['path'])
    report_overlap = staging.verify(stage_sha, staged_overlap, cache,
        previous_files=retained_overlap, evidence_store=store)
    if not report_overlap.passed:
        journal['rollback_requested'] = True
        _save(store, job_id, journal)
        _restore(settings, store, job_id, journal, staging, 'staging', cache)
        raise p.PipelineError('layout_s_staging_verification_failed_restored')
    stage_final = stage_sha
    if migration:
        if 'staging_cleanup' not in journal:
            journal['staging_cleanup'] = dict(repo=staging.repo_id, parent=stage_sha,
                tombstones=journal['retired'], folders=journal['folders'])
            _save(store, job_id, journal)
        stage_final = _commit(store, job_id, journal, 'staging_cleanup', staging, payloads,
            stage_sha, cache, guard)
        staged = _envelope(m, staging.repo_id, stage_final, candidate_hash)
        report = staging.verify(stage_final, staged, cache, evidence_store=store)
        if not report.passed:
            journal['rollback_requested'] = True
            _save(store, job_id, journal)
            _restore(settings, store, job_id, journal, staging, 'staging', cache)
            raise p.PipelineError('layout_s_staging_verification_failed_restored')
    else:
        staged, report = staged_overlap, report_overlap
    staging._require_head(stage_final)
    intent_overlap = _verified_promotion(public.repo_id, staging, report_overlap, staged_overlap, overlap)
    def promotion_guard():
        guard()
        staging._require_head(stage_final)
    public_sha = (journal['public']['sha'] if journal.get('public_cleanup', {}).get('attempted') else
        _commit(store, job_id, journal, 'public', public, overlap,
            journal['public']['parent'], cache, promotion_guard, intent=intent_overlap))
    try:
        intermediate = _envelope(m, public.repo_id, public_sha, candidate_hash)
        checked = public.verify(public_sha, intermediate, cache,
            previous_files=retained_overlap, evidence_store=store)
        p._require(checked.passed, 'layout_s_public_verification_failed')
        if migration:
            if 'public_cleanup' not in journal:
                journal['public_cleanup'] = dict(repo=public.repo_id, parent=public_sha,
                    tombstones=journal['retired'], folders=journal['folders'])
                _save(store, job_id, journal)
            intent = _verified_promotion(public.repo_id, staging, report, staged, payloads)
            public_sha = _commit(store, job_id, journal, 'public_cleanup', public, payloads,
                public_sha, cache, promotion_guard, intent=intent)
        final = _envelope(m, public.repo_id, public_sha, candidate_hash,
            dict(repo_id=staging.repo_id, commit_sha=stage_final))
        checked = public.verify(public_sha, final, cache, evidence_store=store)
        p._require(checked.passed, 'layout_s_public_verification_failed')
    except Exception:
        journal['rollback_requested'] = True
        _save(store, job_id, journal)
        _restore(settings, store, job_id, journal, public, 'public', cache)
        _restore(settings, store, job_id, journal, staging, 'staging', cache)
        store._connection.execute("UPDATE collection_jobs SET state='blocked' WHERE job_id=?", (job_id,))
        raise
    public._require_head(public_sha)
    staging._require_head(stage_final)
    journal['final_manifest'] = final
    _save(store, job_id, journal)
    _atomic_write(root / 'manifests/release.json', payloads['manifests/release.json'])
    p._verify_local(root, final)
    _atomic_write(settings.manifests_dir / (job_id + '.json'), dumps_manifest(final).encode())
    store.record_snapshot(final, loader=lambda name: (root / relative_path(name)).read_bytes())
    _transition(store, job_id, m, final)
    finalize_retirements(store, journal, job_id)
    store._connection.execute("UPDATE collection_jobs SET state='published' WHERE job_id=?", (job_id,))
    store._connection.execute('DELETE FROM batch_publications WHERE job_id=?', (job_id,))
    return dict(state='published', release_id=job_id, commit_sha=public_sha)
