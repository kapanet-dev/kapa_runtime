# SPDX-License-Identifier: AGPL-3.0-only
"""Integrity review of f426f2f (ADR-0017): repair commits never adopt on parent evidence."""
import hashlib

import pytest

from kapa_runtime import accumulation as a
from kapa_runtime.releases import batch, publish_s
from kapa_runtime.releases.batch import _load, parent_evidence, publish_batch
from kapa_runtime.releases.hf import _HubWriter
from kapa_runtime.storage.state import StateStore
from test_layout_s_resume import Stop, day, final_state, kill_once, _unchanged  # noqa: F401 (fixture)
from test_layout_s import migration, setup  # noqa: F401 (fixtures)

STAGE = 'owner/data-staging'


def _k0(monkeypatch):
    inner = a.p._publisher
    def publisher(*args, **kwargs):
        writer = inner(*args, **kwargs)
        writer.unchanged_sample_size = 0  # No forced sample can hide the defect.
        return writer
    monkeypatch.setattr(a.p, '_publisher', publisher)


def _spy_fresh(monkeypatch):
    calls = []
    fresh = _HubWriter._verify_inventory_fresh
    def spy(self, sha, payloads, cache_dir, unchanged):
        calls.append((self.repo_id, sha, frozenset(unchanged)))
        return fresh(self, sha, payloads, cache_dir, unchanged)
    monkeypatch.setattr(_HubWriter, '_verify_inventory_fresh', spy)
    return calls


@pytest.mark.parametrize('kind', ['unchanged', 'changed'])
def test_repair_commit_reads_repaired_bytes_after_receipted_damage(day, monkeypatch, kind):
    """Review F1 PoC: X verified (receipt), then found damaged; repair R must read bytes.

    Before the fix R's adoption took X's frozen inventory as "verified at parent"
    because X's pass receipt survived, classed every path unchanged, and with
    K=0 accepted the re-uploaded bytes on pinned metadata alone.
    """
    settings, api = day
    parent = api.repos[STAGE]['sha']
    restore = kill_once(monkeypatch, publish_s, '_verified_promotion')
    with pytest.raises(Stop):
        publish_batch(settings, job_id='day', api=api)
    restore()
    with StateStore(settings.state_db) as store:
        journal = _load(store, 'day')
    x = journal['staging']['sha']
    assert any(r['sha'] == x for r in journal['verified_receipts'])
    tree = api.history[(STAGE, x)]
    unchanged = _unchanged(api, STAGE, parent, x)
    if kind == 'unchanged':
        name = sorted(unchanged)[0]
    else:
        name = sorted(n for n in tree if n.endswith('.parquet') and n not in unchanged)[0]
    body = tree[name]
    tree[name] = body[:-1] + bytes([body[-1] ^ 1])  # Honest metadata reports the damage.

    revoked = []
    prepare = publish_s.prepare_forward_repair
    def watched(store, job, journal, phase, writer, *args):
        result = prepare(store, job, journal, phase, writer, *args)
        failed = args[-1]
        revoked.append((failed, any(r.get('sha') == failed and r.get('repo') == writer.repo_id
                                    for r in journal.get('verified_receipts', [])),
                        failed in journal.get('damaged_commits', [])))
        return result
    monkeypatch.setattr(publish_s, 'prepare_forward_repair', watched)
    calls = _spy_fresh(monkeypatch)
    _k0(monkeypatch)
    start = len(api.downloads)
    assert publish_batch(settings, job_id='day', api=api)['state'] == 'published'
    pins = final_state(settings, api)
    r = pins[STAGE]
    assert r != x
    assert revoked == [(x, False, True)]
    # R is never adopted with the repaired path (or any path) proven by X's evidence.
    assert not [c for c in calls if c[:2] == (STAGE, r)]
    read_at_r = [f for repo, rev, f in api.downloads[start:] if (repo, rev) == (STAGE, r)]
    assert name in read_at_r
    assert set(read_at_r) == set(api.history[(STAGE, r)])  # Full byte adoption of a repair.


def test_planned_uploads_are_never_proven_by_parent_evidence(day, monkeypatch):
    """Review F1(b): parent evidence that wrongly claims a path is unchanged loses
    to the commit's own plan, which uploaded that path; its bytes are read."""
    settings, api = day
    claimed = {}
    real = batch.parent_evidence
    def lying(journal, phase, repo, parent):
        evidence = real(journal, phase, repo, parent)
        if evidence is not None and phase == 'staging':
            evidence = {e['path']: e['sha256'] for e in journal['inventory']}
            claimed.update(evidence)
        return evidence
    monkeypatch.setattr(batch, 'parent_evidence', lying)
    calls = _spy_fresh(monkeypatch)
    _k0(monkeypatch)
    parent = api.repos[STAGE]['sha']
    start = len(api.downloads)
    assert publish_batch(settings, job_id='day', api=api)['state'] == 'published'
    pin = final_state(settings, api)[STAGE]
    assert claimed
    old, new = api.history[(STAGE, parent)], api.history[(STAGE, pin)]
    uploaded = {n for n, b in new.items() if old.get(n) != b}
    assert uploaded
    staged = [c for c in calls if c[:2] == (STAGE, pin)]
    assert staged and not uploaded & staged[0][2]
    read = {f for repo, rev, f in api.downloads[start:] if (repo, rev) == (STAGE, pin)}
    assert uploaded <= read


def _journal(parent, restore_entries, **extra):
    return dict(kind='layout-s', inventory=[], overlaps={},
                staging=dict(repo=STAGE, parent=parent), staging_restore=restore_entries, **extra)


def test_parent_evidence_refuses_damaged_parents_repairs_and_undo():
    """A no-op phase commit (sha == parent) later found damaged and repaired or
    undone from ``{phase}_restore`` never reuses the baseline as evidence."""
    parent = 'a' * 40
    entries = [dict(path='data/x.parquet', sha256='b' * 64, rows=1)]
    assert parent_evidence(_journal(parent, entries), 'staging', STAGE, parent) == {'data/x.parquet': 'b' * 64}
    for phase in ('staging_repair', 'staging_undo'):
        assert parent_evidence(_journal(parent, entries), phase, STAGE, parent) is None
    assert parent_evidence(_journal(parent, entries, damaged_commits=[parent]), 'staging', STAGE, parent) is None
    noop = _journal(parent, entries)
    noop['staging'].update(sha=parent)
    noop['staging_repair'] = dict(repo=STAGE, parent=parent, damaged_sha=parent)
    assert parent_evidence(noop, 'staging', STAGE, parent) is None
    # A verified-pass receipt for a damaged commit is not evidence either.
    receipted = dict(kind='layout-s', inventory=entries, overlaps={}, staging=dict(repo=STAGE, parent='c' * 40),
                     verified_receipts=[dict(repo=STAGE, sha=parent, inventory_digest=batch._entries_key(entries))])
    assert parent_evidence(receipted, 'staging_cleanup', STAGE, parent) == {'data/x.parquet': 'b' * 64}
    receipted['damaged_commits'] = [parent]
    assert parent_evidence(receipted, 'staging_cleanup', STAGE, parent) is None


def test_revoking_a_damaged_commit_drops_its_download_receipts(tmp_path):
    from kapa_runtime.releases.verification import VerificationSession
    with StateStore(tmp_path / 'state.sqlite') as store:
        session = VerificationSession(tmp_path / 'blobs')
        session.bind_ledger(store)
        good, bad = 'd' * 40, 'e' * 40
        for commit in (good, bad):
            session.remember((STAGE, commit, 'data/x.parquet', hashlib.sha256(b'x').hexdigest()), b'x')
        session.forget_commit(STAGE, bad)
        rows = store._connection.execute('SELECT commit_sha FROM verified_downloads').fetchall()
        assert [tuple(r) for r in rows] == [(good,)]
        assert all(k[1] == good for k in session.pins | session.downloaded)
