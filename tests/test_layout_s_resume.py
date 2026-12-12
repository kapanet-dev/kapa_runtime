# SPDX-License-Identifier: AGPL-3.0-only
"""Kill/resume of an S batch publication with HF-like LFS metadata (offline)."""
from collections import Counter
import hashlib

from huggingface_hub import CommitOperationAdd
import pytest

from kapa_runtime import accumulation as a
from kapa_runtime.credentials import Secret
from kapa_runtime.releases import layout_s as s, publish_s
from kapa_runtime.releases.batch import _inventory_key, _load, _verified_receipt, publish_batch
from kapa_runtime.releases.hf import _HubWriter
from kapa_runtime.releases.verification import VerificationSession
from kapa_runtime.storage.state import StateStore
from test_layout_s_gates import _cutover, _real_scope
from test_layout_s import NOW, client, migration, setup


class Stop(BaseException):
    """A process kill: not an Exception, so no runtime handler absorbs it."""


@pytest.fixture
def day(migration, monkeypatch):
    settings, api = _cutover(migration)
    _real_scope(settings, monkeypatch, codes=('11110',), start='202611', cap=1)
    with client() as http:
        assert a.collect_batch(settings, job_id='day', client=http, clock=lambda: NOW)['state'] == 'validated'

    def writer(settings, api=None, *, staging=False, **kwargs):
        # The production publisher shape: a disk verification cache per invocation.
        return _HubWriter(api, settings.hf_namespace, a.p._market_repo_name(settings, staging=staging),
            role='market', expected_visibility='private' if staging else 'public',
            terms_evidence=a._terms(a.p._policy(settings)), restoration=kwargs.get('restoration'),
            secret_values=lambda: [Secret('TESTKEY-not-real')],
            verification_session=VerificationSession(settings.cache_dir / 'verified-content'))
    monkeypatch.setattr(a.p, '_publisher', writer)

    original = api.get_paths_info
    def info(repo_id, paths, **kwargs):
        # HF stores Parquet in LFS/Xet and reports its SHA-256; small text is git.
        result = original(repo_id, paths, **kwargs)
        for entry in result:
            if entry.path.endswith('.parquet'):
                body = api.history[(repo_id, kwargs['revision'])][entry.path]
                entry.lfs = {'sha256': hashlib.sha256(body).hexdigest(), 'size': len(body)}
        return result
    api.get_paths_info = info
    return settings, api


def kill_once(monkeypatch, target, name, *, after=False):
    original = getattr(target, name)
    fired = []
    def wrapper(*args, **kwargs):
        if not fired:
            fired.append(True)
            if after:
                original(*args, **kwargs)
            raise Stop()
        return original(*args, **kwargs)
    monkeypatch.setattr(target, name, wrapper)
    return lambda: monkeypatch.setattr(target, name, original)


def kill_commit(monkeypatch, api, repo, *, after):
    original = api.create_commit
    def commit(repo_id, **kwargs):
        if repo_id == repo:
            api.create_commit = original
            if after:
                original(repo_id, **kwargs)
            raise Stop()
        return original(repo_id, **kwargs)
    api.create_commit = commit


def final_state(settings, api):
    final = a.p._read_manifest(settings.manifests_dir / 'day.json')
    root = settings.snapshots_dir / 'day'
    expected = {ref['path']: ref['sha256'] for ref in s.inventory(final)}
    expected['manifests/release.json'] = hashlib.sha256((root / 'manifests/release.json').read_bytes()).hexdigest()
    pins = {final['staging_revision']['repo_id']: final['staging_revision']['commit_sha'],
            final['hugging_face_revisions'][0]['repo_id']: final['hugging_face_revisions'][0]['commit_sha']}
    for repo, pin in pins.items():
        assert api.repos[repo]['sha'] == pin
        assert {n: hashlib.sha256(b).hexdigest() for n, b in api.history[(repo, pin)].items()} == expected
    with StateStore(settings.state_db) as store:
        assert store.get_release('day')['state'] == 'published'
        assert store._connection.execute("SELECT state FROM collection_jobs WHERE job_id='day'").fetchone()[0] == 'published'
        assert _load(store, 'day') is None
    return pins


def downloads(api, start):
    return api.downloads[start:]


def test_fresh_run_downloads_each_new_commit_once(day):
    settings, api = day
    commits, start = len(api.commits), len(api.downloads)
    assert publish_batch(settings, job_id='day', api=api)['state'] == 'published'
    pins = final_state(settings, api)
    assert len(api.commits) == commits + 2
    fresh = downloads(api, start)
    # The single required byte read of every file at each new destination
    # commit; the resolver and the file check share it. (Changed non-LFS files
    # are still read at the parents by delta planning; see ADR-0014.)
    for repo, pin in pins.items():
        assert sorted(f for r, rev, f in fresh if (r, rev) == (repo, pin)) == sorted(api.history[(repo, pin)])
    with StateStore(settings.state_db) as store:
        recorded = {(r[0], r[1]) for r in store._connection.execute('SELECT repo_id,commit_sha FROM verified_downloads')}
    assert set(pins.items()) <= recorded


@pytest.mark.parametrize('point', ['staging-before-commit', 'staging-after-commit', 'public-before-commit',
                                   'public-after-commit', 'after-staging-receipt', 'after-final-receipt'])
def test_kill_and_resume_is_lossless(day, monkeypatch, point):
    settings, api = day
    commits = len(api.commits)
    stage, public = 'owner/data-staging', 'owner/data'
    restore = lambda: None
    if point.endswith('commit'):
        repo = stage if point.startswith('staging') else public
        kill_commit(monkeypatch, api, repo, after=point.endswith('after-commit'))
    elif point == 'after-staging-receipt':
        restore = kill_once(monkeypatch, publish_s, '_verified_promotion')
    else:
        restore = kill_once(monkeypatch, publish_s, 'finalize_retirements')
    with pytest.raises(Stop):
        publish_batch(settings, job_id='day', api=api)
    restore()
    landed = len(api.commits) - commits
    with StateStore(settings.state_db) as store:
        journal = _load(store, 'day')
    receipts = {r['repo']: r['sha'] for r in (journal or {}).get('verified_receipts', [])}
    rechecked = []
    metadata = _HubWriter._verify_inventory_metadata
    def spy(self, sha, payloads, cache_dir):
        rechecked.append((self.repo_id, sha))
        return metadata(self, sha, payloads, cache_dir)
    monkeypatch.setattr(_HubWriter, '_verify_inventory_metadata', spy)
    start = len(api.downloads)
    assert publish_batch(settings, job_id='day', api=api)['state'] == 'published'
    pins = final_state(settings, api)
    # No duplicate remote commit: exactly one write per destination overall.
    assert len(api.commits) == commits + 2 and landed <= 2
    resumed = downloads(api, start)
    for repo, pin in pins.items():
        # A destination commit is read at most once, and only if no receipt names it.
        assert not [k for k, n in Counter(resumed).items() if n > 1 and k[:2] == (repo, pin)]
    for repo, sha in receipts.items():
        # A receipted commit is never re-read file by file after the restart.
        assert sha == pins[repo] and not [d for d in resumed if d[:2] == (repo, sha)]
    if point in ('after-staging-receipt', 'public-before-commit', 'public-after-commit'):
        # Only the receipted staging commit takes the metadata recheck.
        assert set(receipts) == {stage} and rechecked == [(stage, receipts[stage])]
    elif point != 'after-final-receipt':
        assert not receipts and not rechecked
    if point == 'after-final-receipt':
        assert set(receipts) == {stage, public} and resumed == []


def test_receipt_is_bound_to_repo_commit_and_inventory():
    journal = {'verified_receipts': [dict(phase='staging', repo='o/r', sha='1' * 40,
                                          inventory_digest=_inventory_key({'a': b'x'}))]}
    assert _verified_receipt(journal, 'o/r', '1' * 40, {'a': b'x'})
    assert not _verified_receipt(journal, 'o/r', '2' * 40, {'a': b'x'})
    assert not _verified_receipt(journal, 'o/other', '1' * 40, {'a': b'x'})
    assert not _verified_receipt(journal, 'o/r', '1' * 40, {'a': b'y'})
    assert not _verified_receipt(journal, 'o/r', '1' * 40, {'a': b'x', 'b': b'x'})


def test_receipt_never_bypasses_a_moved_head(day, monkeypatch):
    settings, api = day
    restore = kill_once(monkeypatch, publish_s, '_verified_promotion')
    with pytest.raises(Stop):
        publish_batch(settings, job_id='day', api=api)
    restore()
    api.create_commit('owner/data-staging', operations=[
        CommitOperationAdd(path_in_repo='README.md', path_or_fileobj=b'foreign')])
    commits = len(api.commits)
    with pytest.raises(a.p.PipelineError, match='layout_s_operator_review_required'):
        publish_batch(settings, job_id='day', api=api)
    assert len(api.commits) == commits
    with StateStore(settings.state_db) as store:
        assert _load(store, 'day')['operator_review'] == {'reason': 'destination_head_changed'}


def test_receipt_never_accepts_changed_remote_content(day, monkeypatch):
    settings, api = day
    restore = kill_once(monkeypatch, publish_s, '_verified_promotion')
    with pytest.raises(Stop):
        publish_batch(settings, job_id='day', api=api)
    restore()
    with StateStore(settings.state_db) as store:
        journal = _load(store, 'day')
    stage = journal['staging']['sha']
    tree = api.history[('owner/data-staging', stage)]
    name = next(n for n in sorted(tree) if n.startswith('data/releases/'))
    # Simulate the remote serving different bytes (and honest metadata for them)
    # at the receipted commit. The metadata recheck must not pass it.
    original_bytes = tree[name]
    tree[name] = original_bytes + b'tampered'
    checked = []
    original = _HubWriter._check_inventory
    def full(self, sha, payloads, cache_dir, *, inspect_content):
        checked.append((self.repo_id, sha))
        return original(self, sha, payloads, cache_dir, inspect_content=inspect_content)
    monkeypatch.setattr(_HubWriter, '_check_inventory', full)
    commits = len(api.commits)
    assert publish_batch(settings, job_id='day', api=api)['state'] == 'published'
    # The receipt did not accept it: the full physical comparison confirmed the
    # difference and the existing forward repair rewrote the frozen bytes.
    assert ('owner/data-staging', stage) in checked
    pins = final_state(settings, api)
    assert pins['owner/data-staging'] != stage and len(api.commits) == commits + 2
    for repo, pin in pins.items():
        assert api.history[(repo, pin)][name] == original_bytes


def test_fresh_run_still_enforces_destination_parent(day):
    settings, api = day
    api.create_commit('owner/data-staging', operations=[
        CommitOperationAdd(path_in_repo='unowned.txt', path_or_fileobj=b'foreign')])
    commits = len(api.commits)
    with pytest.raises((a.p.PipelineError, ValueError)):
        publish_batch(settings, job_id='day', api=api)
    assert len(api.commits) == commits
