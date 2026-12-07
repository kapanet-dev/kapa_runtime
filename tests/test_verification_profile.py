# SPDX-License-Identifier: AGPL-3.0-only
"""Deterministic, network-free verification-kernel profile.

Run with pytest -s to print per-phase download / SHA-256 byte / decoded row
counts. This isolates the production publication and activation kernels, not
provider collection, origin-ledger resolution, network latency or query scans.
Each inventory contains N distinct one-row Parquet files, with two new files.
The steady-state content cache is warmed by the preceding verified publication.
"""
import hashlib
import json
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kapa_runtime import pipeline as p
from kapa_runtime.credentials import Secret
from kapa_runtime.releases import hf
from kapa_runtime.releases.spool import Spool, inventory_digest
from kapa_runtime.releases.verification import VerificationSession
from kapa_runtime.storage.parquet import SCHEMA, _row
from test_parquet import record
from test_verification_cache import LfsApi, commit, manifest

pytestmark = pytest.mark.slow


class Counters:
    def __init__(self, monkeypatch):
        self.bytes = self.rows = 0
        original_hash = hashlib.sha256
        original_reader = pq.ParquetFile
        original_read_partition = p.read_partition
        owner = self
        class Hash:
            def __init__(self, data=b'', **kwargs):
                owner.bytes += len(data)
                self.inner = original_hash(data, **kwargs)
            def update(self, data):
                owner.bytes += len(data)
                self.inner.update(data)
            def __getattr__(self, name):
                return getattr(self.inner, name)
        class Reader:
            def __init__(self, *args, **kwargs):
                self.inner = original_reader(*args, **kwargs)
            def iter_batches(self, *args, **kwargs):
                for batch in self.inner.iter_batches(*args, **kwargs):
                    owner.rows += batch.num_rows
                    yield batch
            def __getattr__(self, name):
                return getattr(self.inner, name)
        def read_partition(*args, **kwargs):
            rows = original_read_partition(*args, **kwargs)
            owner.rows += len(rows)
            return rows
        monkeypatch.setattr(hashlib, 'sha256', Hash)
        monkeypatch.setattr(pq, 'ParquetFile', Reader)
        monkeypatch.setattr(p, 'read_partition', read_partition)


def profile(tmp_path, monkeypatch, count, *, optimized=True, module=hf):
    """The optional module also permits profiling the unmodified base revision."""
    api = LfsApi()
    # Hash computation on the fake server is not client-side verification work.
    server_hash = hashlib.sha256
    def metadata(repo, paths, *, revision, expand, **kwargs):
        assert expand is True
        api.metadata_calls.append((repo, revision, tuple(paths)))
        return [SimpleNamespace(path=name, size=len(api.history[(repo, revision)][name]),
            lfs=SimpleNamespace(sha256=server_hash(api.history[(repo, revision)][name]).hexdigest(),
                                size=len(api.history[(repo, revision)][name]))) for name in paths]
    api.get_paths_info = metadata
    for repo, private in [('owner/data', False), ('owner/data-staging', True)]:
        api.create_repo(repo, private=private)
    files = {}
    root = tmp_path / 'snapshots' / 'r1'
    for index in range(count):
        stream = pa.BufferOutputStream()
        table = pa.Table.from_pylist([_row(record(f'{index:05}', extra={}))], schema=SCHEMA)
        pq.write_table(table, stream, compression='zstd')
        name = f'data/part-{index:05}.parquet'
        files[name] = stream.getvalue().to_pybytes()
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(files[name])
    old_files = dict(list(files.items())[:-2])
    public_parent = commit(api, old_files)
    staging_parent = commit(api, old_files, 'owner/data-staging')
    old = manifest(old_files, public_parent, rows=1)
    session = VerificationSession(tmp_path / 'verified') if optimized else None
    def make(staging=False, session=session):
        kwargs = dict(role='market', expected_visibility='private' if staging else 'public',
            secret_values=lambda: [Secret('TESTKEY-not-real')],
            terms_evidence={'sale': dict(terms_reviewed=True, terms_basis='Synthetic fixture review')})
        if optimized:
            kwargs['verification_session'] = session
            kwargs['unchanged_sample_size'] = 0  # Isolate cache kernels from bounded probes.
        w = module._HubWriter(api, 'owner', 'data-staging' if staging else 'data', **kwargs)
        # Compatibility adapters let the SAME driver measure the pre-change writer.
        if not hasattr(w, '_download'):
            w._download = lambda name, revision, cache, digest=None, **kw: module.download_bytes(
                api, w.repo_id, name, revision=revision, cache_dir=cache, token=w._read_token)
            w._inspect = lambda payload, name, schema_version='kapa-runtime-data/2': (
                module.scan_secret_payload(payload, name, w.secret_values(), schema_version=schema_version),
                pq.read_metadata(pa.BufferReader(payload)).num_rows if name.endswith('.parquet') else 0)[1]
            w._prefetch_metadata = lambda *args: None
        return w
    public, staging = make(), make(True)
    cache = tmp_path / 'wire'
    # Prior publication's disk blobs survive, but its in-memory receipts do not.
    assert public.verify(public_parent, old, cache).passed
    if optimized:
        session.pins.clear()
        session.downloaded.clear()
        session.inspections.clear()
    counters = Counters(monkeypatch)
    result = {}
    def phase(name, action):
        before = (len(api.downloads), counters.bytes, counters.rows)
        value = action()
        result[name] = dict(downloads=len(api.downloads) - before[0],
                            bytes_hashed=counters.bytes - before[1], rows_read=counters.rows - before[2])
        return value
    candidate = manifest(files, public_parent, rows=1)
    phase('publish.local-pre', lambda: p._verify_local(root, candidate))
    report = phase('publish.baseline-verify', lambda: public.verify(public_parent, old, cache,
                                                                  previous_files=old['files']))
    assert report.passed
    def freeze():
        for name, digest, _ in report.verified_inventory:
            value = public._download(name, public_parent, cache, digest, unchanged=True)
            assert hashlib.sha256(value).hexdigest() == digest
    phase('publish.baseline-freeze', freeze)
    phase('publish.stage-plan', lambda: staging._delta_plan(files, staging_parent, cache))
    phase('publish.public-plan', lambda: public._delta_plan(files, public_parent, cache))
    spool = Spool(tmp_path / 'publication-spool')
    descriptors = phase('publish.spool-freeze', lambda: spool.freeze(files))
    digest = inventory_digest(descriptors)
    phase('publish.spool-replay', lambda: (spool.replay(descriptors, digest, staging),
                                         spool.replay(descriptors, digest, staging)))
    stage_sha = phase('publish.stage-commit', lambda: staging._replace_files(files, delta=True,
                                                                           expected_parent=staging_parent, cache_dir=cache))
    staged = manifest(files, stage_sha, rows=1, repo='owner/data-staging')
    staged_report = phase('publish.stage-verify', lambda: staging.verify(stage_sha, staged, cache,
                                                                        previous_files=old['files']))
    assert staged_report.passed
    intent = module._verified_promotion('owner/data', staging, staged_report, staged, files)
    public_sha = phase('publish.public-commit', lambda: public._replace_files(files, delta=True,
        expected_parent=public_parent, cache_dir=cache, _promotion=intent))
    final = manifest(files, public_sha, rows=1)
    final_report = phase('publish.public-verify', lambda: public.verify(public_sha, final, cache,
                                                                       previous_files=old['files']))
    assert final_report.passed
    phase('publish.local-post', lambda: p._verify_local(root, final))
    # Activation is a separate CLI invocation: no scan/commit receipts survive.
    if optimized:
        public = make(session=VerificationSession(tmp_path / 'verified'))
    phase('activate.local', lambda: p._verify_local(root, final))
    report = phase('activate.pinned', lambda: public.verify(public_sha, final, cache,
                                                           previous_files=final['files']))
    assert report.passed
    settings = SimpleNamespace(cache_dir=cache, snapshots_dir=tmp_path / 'snapshots')
    phase('activate.current-head', lambda: p._require_target_served_at_head(settings, None, public, final))
    return result


@pytest.mark.parametrize('count', [100, 500, 2000])
def test_verification_profile(tmp_path, monkeypatch, count):
    result = profile(tmp_path, monkeypatch, count)
    assert result['publish.stage-verify']['downloads'] == 2
    assert result['publish.public-verify']['downloads'] == 2
    assert result['activate.pinned']['downloads'] == result['activate.current-head']['downloads'] == 0
    assert result['publish.stage-verify']['rows_read'] == result['publish.public-verify']['rows_read'] == 0
    assert result['activate.pinned']['rows_read'] == count
    assert result['activate.current-head']['rows_read'] == 0
    print(json.dumps({'inventory_files': count, 'optimized': result}, sort_keys=True))
