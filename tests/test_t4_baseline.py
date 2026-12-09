# SPDX-License-Identifier: AGPL-3.0-only
"""Offline replay of the existing apartment writer, not an operator smoke test."""
from contextlib import closing
from datetime import datetime
from hashlib import sha256
from itertools import count
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
from uuid import UUID

import httpx
import pytest
import yaml

from kapa_runtime import accumulation, pipeline
from kapa_runtime.config import RuntimeSettings
from kapa_runtime.credentials import Secret
from kapa_runtime.releases import batch, bootstrap, manifest, migrate_s, publish_s, s_accumulation
from kapa_runtime.storage import state

ROOT = Path(__file__).resolve().parents[1]
GOLDEN = ROOT / 'tests/fixtures/t4/golden.json'
BASELINE = 'c5be738bfab1ca240b970d7a8d93131e2342adfd'
REVISION = 'a' * 40
VERSION = 't4-apartment-replay/1'
NOW = datetime.fromisoformat('2026-11-12T12:00:00+09:00')
KEY = 'TESTKEY-not-real'
XML = ('sale.xml', 'rent.xml', 'zero.xml')
LICENSE = 'SPDX-License-Identifier: AGPL-3.0-only'
# The fake Hub's transport implementation (including inherited methods) and
# provider inputs are part of the fixture, not unconstrained runtime inputs.
INPUTS = (
    *(f'tests/fixtures/rtms/{name}' for name in XML),
    'tests/test_layout_s.py', 'tests/test_public_promotion.py', 'uv.lock',
)


def encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')) + '\n').encode()


def digest(body):
    return sha256(body).hexdigest()


def git(*args):
    return subprocess.check_output(['git', '-C', str(ROOT), *args]).decode('ascii').strip()


@pytest.fixture
def fixed(monkeypatch):
    freeze(monkeypatch)


def freeze(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            # Preserve datetime subclass identity for manifest/schema checks.
            value = NOW.astimezone(tz) if tz else NOW.replace(tzinfo=None)
            return cls.fromisoformat(value.isoformat())

    for module in (pipeline, pipeline.molit_rtms, accumulation, state, manifest,
                   bootstrap, migrate_s, batch, publish_s, s_accumulation):
        monkeypatch.setattr(module, 'datetime', Clock)
    serial = count(1)
    for module in (pipeline, pipeline.molit_rtms, accumulation, batch):
        monkeypatch.setattr(module, 'uuid4', lambda: UUID(int=next(serial)))

    def unexpected(*args, **kwargs):
        pytest.fail('live network is forbidden in the T4 replay')

    monkeypatch.setattr(socket.socket, 'connect', unexpected)
    monkeypatch.setattr(socket.socket, 'connect_ex', unexpected)
    monkeypatch.setattr(socket, 'getaddrinfo', unexpected)
    monkeypatch.setattr(pipeline, 'load_secret', lambda *args: Secret(KEY))


def settings_for(root, revision):
    settings = RuntimeSettings(root, root / 'runtime', sibling_repos=(), required_repos=(),
        hf_namespace='owner', hf_repos={'market': 'data'}, hf_visibilities={'market': 'public'},
        credential_env={'data_go_kr': 'T4_FAKE_KEY'})
    pipeline._json_write(settings.data_root / 'operator-policy.json', {
        'accumulation_smoke_verified': True,
        'accumulation_scope': {'lawd_codes': ['11110'], 'start': '202610', 'end': '202610', 'batch_cap': 1},
        'fixture_evidence': {'passed': True, 'github_revision': revision},
        'services': {s: {'max_requests': 3, 'terms_reviewed': True,
                         'terms_basis': 'Synthetic fixture; not an operator approval'}
                     for s in pipeline.SERVICES},
    })
    return settings


def provider():
    payloads = {name: (ROOT / 'tests/fixtures/rtms' / name).read_bytes().replace(
        b'<numOfRows>1</numOfRows>', b'<numOfRows>1000</numOfRows>') for name in XML}
    calls = []

    def send(request):
        params = request.url.params
        assert request.method == 'GET' and request.url.host == 'apis.data.go.kr'
        assert params['LAWD_CD'] == '11110' and params['serviceKey'] == KEY
        assert params['pageNo'] == '1' and params['numOfRows'] == '1000'
        operation = request.url.path.rsplit('/', 1)[-1]
        kind = {'getRTMSDataSvcAptTrade': 'sale', 'getRTMSDataSvcAptRent': 'rent'}[operation]
        month = params['DEAL_YMD']
        calls.append([month, kind])
        return httpx.Response(200, content=payloads[{'202510': kind + '.xml', '202610': 'zero.xml', '202611': 'zero.xml'}[month]])

    return send, calls


def collect_p0(settings, http, service):
    return pipeline.collect(settings, service=service, lawd_code='11110', deal_ymd='202510',
                            release_id='p0', client=http, clock=lambda: NOW)


def inventory(root):
    return {p.relative_to(root).as_posix(): digest(p.read_bytes())
            for p in sorted(root.rglob('*')) if p.is_file()}


def capture(settings, api, calls, checkpoint):
    # Capture all runtime files (including the cache inventory), except the live
    # DB whose consistent backup is captured separately under the writer lock.
    with state.StateStore(settings.state_db) as store, closing(sqlite3.connect(checkpoint)) as copy:
        store._connection.backup(copy)
        assert copy.execute('PRAGMA integrity_check').fetchone() == ('ok',)
        schema = copy.execute('SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name').fetchall()
        rows = {}
        for kind, name, _, _ in schema:
            if kind == 'table':
                identifier = '"' + name.replace('"', '""') + '"'
                rows[name] = sorted(copy.execute(f'SELECT * FROM {identifier}').fetchall(), key=encode)
        logical = {'schema': schema, 'rows': rows, 'user_version': copy.execute('PRAGMA user_version').fetchone()[0]}
    files = inventory(settings.data_root)
    del files[settings.state_db.relative_to(settings.data_root).as_posix()]
    return {'files': files, 'checkpoint_sha256': digest(checkpoint.read_bytes()),
            'state_sha256': digest(encode(logical)), 'provider_calls': list(calls),
            'hub_commits': [{'repo': repo, 'pin': pin, 'files': {n: digest(b) for n, b in files.items()}}
                            for repo, pin, files in api.commits],
            'hub_operations': [{'repo': repo, 'paths': sorted((type(op).__name__, op.path_in_repo) for op in ops)}
                               for repo, ops in api.operations],
            'hub_tags': [[repo, name, pin] for (repo, name), pin in sorted(api.tags.items())]}


def replay(root, monkeypatch):
    from test_layout_s import SApi

    monkeypatch.setattr(pipeline, '_git_revision', lambda settings: REVISION)
    settings = settings_for(root, REVISION)
    api = SApi()
    # SApi defaults to a strict CAS against existing repos. Seed empty repos,
    # not manifests, so every release below comes from the real writers.
    api.create_repo('owner/data', private=False)
    api.create_repo('owner/data-staging', private=True)
    send, calls = provider()
    snapshots = {}

    def snapshot(name):
        snapshots[name] = capture(settings, api, calls, root / (name + '.sqlite3'))

    def active(rid, *, cumulative):
        assert pipeline.activate(settings, release_id=rid, cumulative=cumulative, api=api)['state'] == 'active'
        found = pipeline.query(settings, filters={'lawd_code': '11110'})
        assert found['snapshot_id'] == rid and found['total'] == 2
        m = pipeline._read_manifest(settings.active_manifest)
        assert m['github_revisions'][f'{manifest.GITHUB_ORG}/kapa_runtime'] == REVISION
        if rid in ('p0', 'v2', 'v2-batch'):
            assert m['quality']['fixture_revision'] == REVISION

    with httpx.Client(transport=httpx.MockTransport(send), trust_env=False) as http:
        assert collect_p0(settings, http, pipeline.SERVICES[0])['state'] == 'collecting'
        transition = state.StateStore.transition_release

        def stop_normalized(self, rid, target, evidence, **kwargs):
            if target == 'normalized':
                raise KeyboardInterrupt
            return transition(self, rid, target, evidence, **kwargs)

        with monkeypatch.context() as fault:
            fault.setattr(state.StateStore, 'transition_release', stop_normalized)
            with pytest.raises(KeyboardInterrupt):
                collect_p0(settings, http, pipeline.SERVICES[1])
        snapshot('p0-interrupted')
        assert collect_p0(settings, http, pipeline.SERVICES[1])['recovered'] is True
        assert calls == [['202510', 'sale'], ['202510', 'rent']]
        assert pipeline.build(settings, release_id='p0')['state'] == 'validated'
        assert pipeline.publish(settings, release_id='p0', api=api)['state'] == 'published'
        active('p0', cumulative=False)
        snapshot('p0-active')

        # Replay a v2 publication whose public CAS landed without a receipt.
        def lose_public_ack(original):
            def send(repo, **kwargs):
                result = original(repo, **kwargs)
                if repo == 'owner/data':
                    raise KeyboardInterrupt
                return result
            return send

        with monkeypatch.context() as fault:
            fault.setattr(api, 'create_commit', lose_public_ack(api.create_commit))
            with pytest.raises(KeyboardInterrupt):
                bootstrap.bootstrap_cumulative(settings, release_id='v2', api=api)
        snapshot('v2-interrupted')
        writes = len(api.commits)
        assert bootstrap.bootstrap_cumulative(settings, release_id='v2', api=api)['state'] == 'published'
        assert len(api.commits) == writes
        active('v2', cumulative=True)
        snapshot('v2-active')

        # Exercise the preserved v2 batch kernel as well as bootstrap. The
        # current runtime still refuses *new* v2 jobs in normal operation.
        with monkeypatch.context() as legacy:
            legacy.setattr(accumulation, '_require_s_layout_for_new_job', lambda parent: None)
            assert accumulation.collect_batch(settings, job_id='v2-batch', client=http,
                                              clock=lambda: NOW)['state'] == 'validated'
        assert batch.publish_batch(settings, job_id='v2-batch', api=api)['state'] == 'published'
        active('v2-batch', cumulative=True)
        snapshot('v2-batch-active')

        policy = pipeline._policy(settings)
        policy['accumulation_scope'].update(start='202611', end='202611')
        pipeline._json_write(settings.data_root / 'operator-policy.json', policy)
        assert migrate_s.migrate_layout_s(settings, release_id='migration', apply=True, api=api)['state'] == 'published'
        active('migration', cumulative=True)
        snapshot('s-migrated')
        # Interrupt after the sale's durable observation, before rent's
        # response. Resume must reuse sale and fetch only the missing sibling.
        def stop_rent(request):
            if request.url.path.endswith('getRTMSDataSvcAptRent'):
                calls.append(['202611', 'rent-interrupted'])
                raise KeyboardInterrupt
            return send(request)

        with httpx.Client(transport=httpx.MockTransport(stop_rent), trust_env=False) as interrupted:
            with pytest.raises(KeyboardInterrupt):
                accumulation.collect_batch(settings, job_id='s', client=interrupted, clock=lambda: NOW)
        snapshot('s-collection-interrupted')
        assert accumulation.collect_batch(settings, job_id='s', client=http, clock=lambda: NOW)['state'] == 'validated'
        with monkeypatch.context() as fault:
            fault.setattr(api, 'create_commit', lose_public_ack(api.create_commit))
            with pytest.raises(KeyboardInterrupt):
                batch.publish_batch(settings, job_id='s', api=api)
        snapshot('s-interrupted')
        writes = len(api.commits)
        assert batch.publish_batch(settings, job_id='s', api=api)['state'] == 'published'
        assert len(api.commits) == writes
        active('s', cumulative=True)
        snapshot('s-active')
        assert calls == [['202510', 'sale'], ['202510', 'rent'], ['202610', 'sale'], ['202610', 'rent'],
                         ['202611', 'sale'], ['202611', 'rent-interrupted'], ['202611', 'rent']]
    return snapshots


def provenance():
    return {'license': LICENSE, 'format': VERSION, 'baseline_sha': BASELINE,
            'synthetic_revision': REVISION, 'harness_sha256': digest(Path(__file__).read_bytes()),
            'inputs': {name: digest((ROOT / name).read_bytes()) for name in INPUTS}}


def test_t4_byte_replay(tmp_path, monkeypatch, fixed):
    recorded = json.loads(GOLDEN.read_bytes())
    seal = recorded.pop('package_sha256')
    assert seal == digest(encode(recorded)), 'T4 golden package digest mismatch'
    metadata = recorded['provenance']
    assert metadata == provenance(), 'T4 provenance or pinned inputs changed'
    actual = replay(tmp_path, monkeypatch)
    assert actual.keys() == recorded['snapshots'].keys()
    for name, snapshot in actual.items():
        expected = recorded['snapshots'][name]
        assert snapshot.keys() == expected.keys(), name
        for field in snapshot:
            assert snapshot[field] == expected[field], (name, field)


def test_t4_real_checkout_revision_binding(tmp_path, fixed):
    # Deliberately no _git_revision patch. The independent expected value is
    # Git HEAD, not a fixture revision or CI variable supplied by the caller.
    actual = git('rev-parse', '--verify', 'HEAD')
    wrong = 'b' * 40 if actual != 'b' * 40 else 'c' * 40
    workflow = yaml.safe_load((ROOT / '.github/workflows/accumulate.yml').read_bytes())
    steps = workflow['jobs']['collect']['steps']
    approval = next(s['run'] for s in steps if s.get('name') == 'Verify checked-out runtime revision')
    evidence = next(s['run'] for s in steps if s.get('id') == 'evidence')
    script = evidence.split("python -I - <<'PY'\n", 1)[1].split('\nPY', 1)[0]
    bash = str(Path(git('--exec-path')).parents[2] / 'bin/bash.exe') if os.name == 'nt' else 'bash'
    for approved, expected in ((wrong, False), (actual, True)):
        result = subprocess.run([bash, '-c', approval], cwd=ROOT, capture_output=True,
                                env={**os.environ, 'APPROVED_RUNTIME_SHA': approved}, check=False)
        assert (result.returncode == 0) == expected, result.stderr
        if not expected:
            assert b'Checked-out runtime does not match' in result.stdout

    settings = settings_for(tmp_path, wrong)
    policy_file = settings.data_root / 'operator-policy.json'
    (tmp_path / 'runtime.json').write_bytes(encode({'data_root': str(settings.data_root)}))
    send, calls = provider()
    with httpx.Client(transport=httpx.MockTransport(send), trust_env=False) as http:
        for service in pipeline.SERVICES:
            collect_p0(settings, http, service)
    for revision, passed, allowed in ((wrong, True, False), (actual, False, False), (actual, True, True)):
        policy = json.loads(policy_file.read_bytes())
        policy['fixture_evidence'] = {'passed': passed, 'github_revision': revision}
        original = encode(policy)
        policy_file.write_bytes(original)
        result = subprocess.run([sys.executable, '-I', '-B', '-c', script], cwd=tmp_path,
                                env={**os.environ, 'RUNNER_TEMP': str(tmp_path), 'APPROVED_RUNTIME_SHA': actual},
                                capture_output=True, check=False)
        assert (result.returncode == 0) == allowed, result.stderr
        assert policy_file.read_bytes() == original
        if not allowed:
            assert b'Restored fixture evidence does not match' in result.stderr
            with pytest.raises(pipeline.PipelineError, match='build_evidence_required'):
                pipeline.build(settings, release_id='p0')
            assert not (settings.manifests_dir / 'p0.json').exists()
    assert pipeline.build(settings, release_id='p0')['state'] == 'validated'
    result = json.loads((settings.manifests_dir / 'p0.json').read_bytes())
    assert result['github_revisions'][f'{manifest.GITHUB_ORG}/kapa_runtime'] == actual
    assert result['quality']['fixture_revision'] == actual
    assert calls == [['202510', 'sale'], ['202510', 'rent']]


if __name__ == '__main__':
    # Explicit offline maintenance command, never called from CI. This module
    # is copied into a detached baseline worktree as an untracked test file.
    from tempfile import TemporaryDirectory

    if (len(sys.argv) != 2 or git('rev-parse', 'HEAD') != BASELINE
            or git('status', '--porcelain', '--untracked-files=no')):
        raise SystemExit('Usage: run this harness against the unmodified pinned baseline with a new output path')
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    out = Path(sys.argv[1]).resolve()
    if out.exists() or out.is_relative_to(ROOT):
        raise SystemExit('Choose a new output path outside the baseline checkout')
    with TemporaryDirectory() as tmp, pytest.MonkeyPatch.context() as patch:
        # Reuse the same setup as pytest, without starting pytest or loading
        # head test configuration during baseline generation.
        freeze(patch)
        package = {'provenance': provenance(), 'snapshots': replay(Path(tmp), patch)}
    with out.open('xb') as output:
        documented = {**package, 'package_sha256': digest(encode(package))}
        output.write((json.dumps(documented, indent=2, sort_keys=True) + chr(10)).encode())
