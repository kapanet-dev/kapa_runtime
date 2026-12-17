# SPDX-License-Identifier: AGPL-3.0-only
"""Offline runner-loss test at the market write boundary."""
import pytest

from kapa_runtime import state_bundle as b
from kapa_runtime.releases import batch
from kapa_runtime.storage.state import StateStore
from test_daily_state import state, copy_settings


class RunnerLost(BaseException):
    pass


@pytest.mark.parametrize('failure', [None, 'wrong_job', 'state_write'])
def test_prewrite_checkpoint(state, monkeypatch, failure):
    settings, api = state
    b.push(settings, initial=True, api=api)
    pending = settings.data_root / 'daily' / 'pending-job.txt'
    pending.parent.mkdir(exist_ok=True)
    pending.write_bytes(b'other' if failure == 'wrong_job' else b'job')
    parent = 'a' * 40
    previous = 'b' * 32
    journal = {'kind': 'layout-s', 'staging': {
        'parent': parent, 'marker': previous, 'tombstones': []}}
    writes = []

    class Market:
        _restoration = None

        def _head_tree(self):
            return parent, {}

        def _require_head(self, sha):
            assert sha == parent

        def _replace_files(self, payloads, *, before_commit, marker, **kwargs):
            before_commit(uploads=['data'])
            writes.append(marker)
            raise RunnerLost

    if failure == 'state_write':
        def refuse(*args, **kwargs):
            raise b.StateBundleError('offline')
        monkeypatch.setattr(b, '_commit', refuse)
    with b.exclusive(settings), StateStore(settings.state_db) as store:
        store._connection.execute('CREATE TABLE batch_publications (job_id TEXT PRIMARY KEY,data TEXT,digest TEXT)')
        with batch.durable_publication(settings, state_api=api):
            with pytest.raises(b.StateBundleError if failure else RunnerLost):
                batch._commit(store, 'job', journal, 'staging', Market(), {}, parent,
                              settings.cache_dir, lambda: None)
    assert batch._checkpoint.get() is None
    if failure:
        assert not writes
        return
    restored = copy_settings(settings, 'fresh')
    b.pull(restored, api=api)
    assert (restored.data_root / 'daily/pending-job.txt').read_bytes() == b'job'
    with StateStore(restored.state_db) as store:
        saved = batch._load(store, 'job')['staging']
    assert saved['attempted'] and saved['parent'] == parent
    assert saved['uploads'] == ['data']
    assert saved['markers'] == [previous, writes[0]]
    assert saved['marker'] == writes[0]
