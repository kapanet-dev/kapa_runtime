# SPDX-License-Identifier: GPL-3.0-only
"""Journal-bound S verification stops, unknown acknowledgements and forward repair."""
import hashlib
import json

from .batch import _load, _save, _commit
from .hf import PublishError, InventoryMismatch, _s_repair_intent
from .spool import Spool, inventory_digest

VERIFY_FAILURE_LIMIT = 3
FORWARD_REPAIR_LIMIT = 2


def operator_stop(store, job, journal, reason):
    from .. import pipeline as p
    journal['operator_review'] = {'reason': reason}
    store._connection.execute('BEGIN IMMEDIATE')
    try:
        _save(store, job, journal)
        store._connection.execute("UPDATE collection_jobs SET state='operator-review' WHERE job_id=?", (job,))
        store._connection.execute('COMMIT')
    except BaseException:
        store._connection.execute('ROLLBACK')
        raise
    raise p.PipelineError('layout_s_operator_review_required')


def verification_failure(store, job, journal, phase, sha, category):
    # Persist only a fingerprint of fixed failure categories, never exception text.
    fingerprint = hashlib.sha256(json.dumps([phase, sha, category], sort_keys=True).encode()).hexdigest()
    counts = journal.setdefault('verification_failures', {})
    previous = counts.get(phase, {})
    count = previous.get('count', 0) + 1 if previous.get('fingerprint') == fingerprint else 1
    counts[phase] = dict(fingerprint=fingerprint, count=count, sha=sha)
    if count >= VERIFY_FAILURE_LIMIT:
        operator_stop(store, job, journal, 'repeated_byte_identical_verification_failure')
    _save(store, job, journal)


def acknowledge_unknowns(store, job, journal, writers, selected, overlaps, cache):
    """Account for BOTH destinations before recovery, never adopt a foreign tree."""
    for phase, writer in writers.items():
        candidates = [phase + '_repair', phase + '_cleanup', phase]
        for name in candidates:
            record = journal.get(name)
            if not record or not record.get('attempted'):
                continue
            head, _ = writer._head_tree()
            if record.get('sha') is not None:
                known = {journal.get(n, {}).get('sha') for n in candidates}
                if head not in known:
                    operator_stop(store, job, journal, 'acknowledged_destination_head_changed')
                # An older repair receipt can be shadowed by a later cleanup.
                journal.setdefault('recovery_heads', {})[phase] = head
                _save(store, job, journal)
                break
            if head == record['parent']:
                break  # Its commit has not landed.
            target = (selected if name.endswith('_cleanup') or record.get('target') == 'selected'
                      else overlaps[phase])
            try:
                writer._verify_inventory_bytes(head, target, cache)
            except InventoryMismatch:
                operator_stop(store, job, journal, 'unacknowledged_foreign_head')
            writer._require_head(head)
            record['sha'] = head
            journal.setdefault('recovery_heads', {})[phase] = head
            _save(store, job, journal)
            break


def repair_commit(store, job, journal, phase, writer, selected, overlap, cache, guard, *, intent=None):
    record = journal[phase + '_repair']
    target = selected if record['target'] == 'selected' else overlap
    authority = _s_repair_intent(store, job, phase, writer, record, target)
    return _commit(store, job, journal, phase + '_repair', writer, target,
                   record['parent'], cache, guard, intent=intent, repair=authority)


def prepare_forward_repair(store, job, journal, phase, writer, selected, overlap, cache):
    """Return False only for a measured cap/exhausted repair budget, not read faults."""
    head, remote = writer._head_tree()
    known = {r.get('sha') for name in (phase, phase + '_cleanup', phase + '_repair')
             if isinstance((r := journal.get(name)), dict) and r.get('sha')}
    if head not in known:
        operator_stop(store, job, journal, 'repair_head_not_acknowledged')
    previous = journal.get(phase + '_repair')
    attempt = (previous.get('attempt', 0) if previous else 0) + 1
    if attempt > FORWARD_REPAIR_LIMIT:
        return False
    target_kind = ('selected' if not journal.get('migration') or
                   journal.get(phase + '_cleanup', {}).get('attempted') else 'overlap')
    target = selected if target_kind == 'selected' else overlap
    baseline = {entry['path'] for entry in journal[phase + '_restore']}
    if not set(remote) <= baseline | set(target):
        operator_stop(store, job, journal, 'repair_contains_unowned_path')
    record = dict(repo=writer.repo_id, parent=head, target=target_kind, attempt=attempt,
                  tombstones=sorted(set(remote) - set(target)))
    if journal.get('migration') and target_kind == 'selected':
        from .publish_s import _folders
        record['folders'] = _folders(record['tombstones'])
    if previous:
        journal.setdefault('repair_history', []).append(previous)
    journal[phase + '_repair'] = record
    _save(store, job, journal)
    authority = _s_repair_intent(store, job, phase, writer, record, target)
    try:
        writer._delta_plan(target, head, cache, record['tombstones'],
                           folder_deletes=record.get('folders', {}), _repair=authority)
    except PublishError as exc:
        if exc.reason == 'layout_s_commit_cap':
            journal[phase + '_repair']['unavailable'] = 'commit_cap'
            _save(store, job, journal)
            return False
        raise
    return True


def resume_layout_s_review(settings, *, release_id, apply=False, dry_run=True, api=None):
    """Explicit operator acknowledgement, no remote write and no intent alteration."""
    from .. import pipeline as p
    from ..storage.state import StateStore
    p._id(release_id)
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        p._require(store._connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='batch_publications'").fetchone(),
                   'layout_s_review_resume_not_eligible')
        journal = _load(store, release_id)
        p._require(journal is not None and journal.get('operator_review') and
                   not journal.get('rollback_requested') and not store.pending_promotions(),
                   'layout_s_review_resume_not_eligible')
        spool = Spool(settings.state_db.parent / 'publication-spool')
        for phase in ('staging', 'public'):
            writer = p._publisher(settings, api, staging=phase == 'staging', read_only=True)
            p._require(writer.repo_id == journal[phase]['repo'], 'publication_target_changed')
            head, _ = writer._head_tree()
            candidates = [journal['inventory'], journal.get('overlaps', {}).get(phase, journal.get('overlap')),
                          journal[phase + '_restore']]
            matches = False
            for entries in candidates:
                expected = {entry['path']: spool.read(entry) for entry in entries}
                try:
                    writer._verify_inventory_bytes(head, expected, settings.cache_dir / 'layout-s-review')
                except InventoryMismatch:
                    continue
                matches = True
                break
            p._require(matches, 'layout_s_review_inventory_changed')
            writer._require_head(head)
        if not apply:
            return dict(state='planned', dry_run=True, release_id=release_id)
        journal['review_resets'] = journal.get('review_resets', 0) + 1
        journal.pop('operator_review', None)
        journal['verification_failures'] = {}
        store._connection.execute('BEGIN IMMEDIATE')
        try:
            _save(store, release_id, journal)
            store._connection.execute("UPDATE collection_jobs SET state='built' WHERE job_id=?", (release_id,))
            store._connection.execute('COMMIT')
        except BaseException:
            store._connection.execute('ROLLBACK')
            raise
        return dict(state='resumable', release_id=release_id)
