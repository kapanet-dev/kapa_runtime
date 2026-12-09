# SPDX-License-Identifier: AGPL-3.0-only
"""Offline replay of the existing apartment writer, not an operator smoke test."""
from contextlib import closing
from datetime import datetime
from hashlib import sha1, sha256
from itertools import count
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
from types import SimpleNamespace
from uuid import UUID

from huggingface_hub import CommitOperationAdd, CommitOperationDelete
import httpx
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
if __name__ == '__main__':
    # -I does not add checkout paths; never generate from a different editable install.
    sys.path.insert(0, str(ROOT / 'src'))

from kapa_runtime import accumulation, daily, pipeline
from kapa_runtime.config import RuntimeSettings
from kapa_runtime.credentials import Secret
from kapa_runtime.releases import batch, bootstrap, manifest, migrate_s, publish_s, s_accumulation
from kapa_runtime.storage import state

GOLDEN = ROOT / 'tests/fixtures/t4/golden.json'
BASELINE = 'c5be738bfab1ca240b970d7a8d93131e2342adfd'
REVISION = 'a' * 40
VERSION = 't4-apartment-replay/2'
NOW = datetime.fromisoformat('2026-11-12T12:00:00+09:00')
KEY = 'TESTKEY-not-real'
XML = ('sale.xml', 'rent.xml', 'zero.xml')
LICENSE = 'SPDX-License-Identifier: AGPL-3.0-only'
INPUTS = (*(f'tests/fixtures/rtms/{name}' for name in XML), 'uv.lock')


class ReplayHub:
    """An in-memory, two-repo CAS fixture with immutable trees and tags."""

    def __init__(self):
        self.private = {'owner/data': False, 'owner/data-staging': True}
        self.head = dict.fromkeys(self.private, '0' * 40)
        self.trees = {(repo, pin): {} for repo, pin in self.head.items()}
        self.parents = {}
        self.tags = {}
        self.commits = []
        self.operations = []

    def repo_info(self, repo_id, *, revision=None, **kwargs):
        pin = self.head[repo_id] if revision is None else self.tags[repo_id, revision.removeprefix('refs/tags/')]
        return SimpleNamespace(private=self.private[repo_id], sha=pin)

    def create_commit(self, repo_id, *, operations, parent_commit, commit_message, **kwargs):
        assert self.head[repo_id] == parent_commit, 'fake Hub CAS mismatch'
        tree = self.trees[repo_id, parent_commit].copy()
        self.operations.append({'repo': repo_id, 'parent': parent_commit, 'message': commit_message,
                                'paths': sorted([type(op).__name__, op.path_in_repo] for op in operations)})
        for op in operations:
            path = op.path_in_repo
            if isinstance(op, CommitOperationDelete):
                if op.is_folder:
                    for name in tuple(tree):
                        if name.startswith(path):
                            del tree[name]
                else:
                    tree.pop(path, None)
            else:
                assert isinstance(op, CommitOperationAdd)
                payload = op.path_or_fileobj
                tree[path] = Path(payload).read_bytes() if isinstance(payload, (str, Path)) else payload
                assert isinstance(tree[path], bytes)
        pin = format(len(self.commits) + 1, '040x')
        self.head[repo_id] = pin
        self.trees[repo_id, pin] = tree
        self.parents[repo_id, pin] = parent_commit, commit_message
        self.commits.append((repo_id, pin, tree))
        return SimpleNamespace(oid=pin)

    def list_repo_commits(self, repo_id, *, revision, **kwargs):
        commits = []
        while True:
            parent = self.parents.get((repo_id, revision))
            commits.append(SimpleNamespace(commit_id=revision, title=parent[1] if parent else 'Initial commit'))
            if parent is None:
                return commits
            revision = parent[0]

    def list_repo_files(self, repo_id, *, revision, **kwargs):
        return list(self.trees[repo_id, revision])

    def list_repo_refs(self, repo_id, **kwargs):
        return SimpleNamespace(tags=[SimpleNamespace(name=name, target_commit=pin)
                                      for (repo, name), pin in self.tags.items() if repo == repo_id])

    def create_tag(self, repo_id, *, tag, revision, **kwargs):
        assert (repo_id, tag) not in self.tags and (repo_id, revision) in self.trees
        self.tags[repo_id, tag] = revision

    def get_paths_info(self, repo_id, paths, *, revision, expand, **kwargs):
        assert expand is True
        tree = self.trees[repo_id, revision]
        return [SimpleNamespace(path=name, size=len(tree[name]), blob_id=sha1(tree[name]).hexdigest())
                for name in paths]

    def hf_hub_download(self, repo_id, filename, *, revision, cache_dir, **kwargs):
        path = Path(cache_dir) / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(self.trees[repo_id, revision][filename])
        return str(path)


def encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')) + '\n').encode()


def digest(body):
    return sha256(body).hexdigest()


def isolated_env():
    env = {k: v for k, v in os.environ.items()
           if k.upper() in {'PATH', 'SYSTEMROOT', 'WINDIR', 'TEMP', 'TMP'}}
    return dict(env, GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
                GIT_TERMINAL_PROMPT='0', GIT_NO_REPLACE_OBJECTS='1', GIT_NO_LAZY_FETCH='1')


def git(*args):
    return subprocess.check_output(['git', '-c', 'core.fsmonitor=false', '-c', 'protocol.allow=never',
                                    '-C', str(ROOT), *args], env=isolated_env()).decode('utf-8').strip()


@pytest.fixture
def fixed(monkeypatch):
    assert Path(pipeline.__file__).resolve().is_relative_to(ROOT / 'src'), 'install this runtime checkout'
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
    monkeypatch.setattr(pipeline, '_HubApi', unexpected)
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

    def send(request, *, interrupt_rent=False):
        params = request.url.params
        assert request.method == 'GET' and request.url.scheme == 'https'
        assert request.url.host == 'apis.data.go.kr' and request.url.port is None
        month = params['DEAL_YMD']
        assert sorted(params.multi_items()) == sorted({
            'LAWD_CD': '11110', 'serviceKey': KEY, 'pageNo': '1', 'numOfRows': '1000', 'DEAL_YMD': month,
        }.items())
        kind = {
            '/1613000/RTMSDataSvcAptTrade/getRTMSDataSvcAptTrade': 'sale',
            '/1613000/RTMSDataSvcAptRent/getRTMSDataSvcAptRent': 'rent',
        }[request.url.path]
        if interrupt_rent and kind == 'rent':
            assert month == '202611'
            calls.append([month, 'rent-interrupted'])
            raise KeyboardInterrupt
        calls.append([month, kind])
        payload = payloads[{
            '202510': kind + '.xml', '202610': 'zero.xml',
            '202611': 'sale.xml' if kind == 'sale' else 'zero.xml',
        }[month]]
        if month == '202611' and kind == 'sale':
            payload = payload.replace(b'<dealMonth>10</dealMonth><dealYear>2025</dealYear>',
                                      b'<dealMonth>11</dealMonth><dealYear>2026</dealYear>')
        return httpx.Response(200, content=payload)

    return send, calls


def collect_p0(settings, http, service):
    return pipeline.collect(settings, service=service, lawd_code='11110', deal_ymd='202510',
                            release_id='p0', client=http, clock=lambda: NOW)


def inventory(root):
    return {p.relative_to(root).as_posix(): digest(p.read_bytes())
            for p in sorted(root.rglob('*')) if p.is_file()}


def capture(settings, api, calls, checkpoint):
    # The writer has unwound at each checkpoint. Capture all runtime files and
    # take a consistent backup of the live DB separately.
    # Open the source read-only: capture must not run the StateStore migrations
    # or otherwise change the state that the interrupted writer will resume.
    source_uri = settings.state_db.as_uri() + '?mode=ro'
    with closing(sqlite3.connect(source_uri, uri=True)) as source, closing(sqlite3.connect(checkpoint)) as copy:
        source.backup(copy)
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
            'hub_operations': list(api.operations),
            'hub_tags': [[repo, name, pin] for (repo, name), pin in sorted(api.tags.items())]}


def replay(root, monkeypatch):
    monkeypatch.setattr(pipeline, '_git_revision', lambda settings: REVISION)
    settings = settings_for(root, REVISION)
    api = ReplayHub()
    send, calls = provider()
    snapshots = {}

    def snapshot(name):
        snapshots[name] = capture(settings, api, calls, root / (name + '.sqlite3'))

    def active(rid, *, cumulative):
        assert pipeline.activate(settings, release_id=rid, cumulative=cumulative, api=api)['state'] == 'active'
        found = pipeline.query(settings, filters={'lawd_code': '11110'})
        assert found['snapshot_id'] == rid and found['total'] == (3 if rid == 's' else 2)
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
        transport = httpx.MockTransport(lambda request: send(request, interrupt_rent=True))
        with httpx.Client(transport=transport, trust_env=False) as interrupted:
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
            'python': '3.12.13', 'uv': '0.11.14',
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


def test_t4_real_checkout_revision_binding(tmp_path, monkeypatch, fixed):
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
    env = isolated_env()
    for approved, expected in ((wrong, False), (actual, True)):
        result = subprocess.run([bash, '--noprofile', '--norc', '-c', approval], cwd=ROOT, capture_output=True,
                                env={**env, 'APPROVED_RUNTIME_SHA': approved}, check=False)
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
                                env={**env, 'RUNNER_TEMP': str(tmp_path), 'APPROVED_RUNTIME_SHA': actual},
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

    # The local daily entry point must likewise reject an incorrect explicit
    # fixture revision before rewriting policy or starting a collection job.
    def unexpected_plan(*args, **kwargs):
        pytest.fail('a mismatched fixture revision must stop before planning')

    monkeypatch.setattr(accumulation, 'plan', unexpected_plan)
    original = policy_file.read_bytes()
    assert daily.daily_run(settings, fixture_revision=wrong, clock=lambda: NOW)['state'] == 'failed'
    assert not (settings.data_root / 'daily/pending-job.txt').exists()
    assert policy_file.read_bytes() == original


if __name__ == '__main__':
    # Explicit offline maintenance command, never called from CI. This module
    # is copied into a detached baseline worktree as an untracked test file.
    from tempfile import TemporaryDirectory

    if (len(sys.argv) != 2 or sys.version_info[:3] != (3, 12, 13) or sys.flags.optimize
            or git('rev-parse', 'HEAD') != BASELINE
            or git('status', '--porcelain', '--untracked-files=all') != f'?? {Path(__file__).relative_to(ROOT).as_posix()}'):
        raise SystemExit('Use Python 3.12.13 with assertions on, the unmodified pinned baseline, and a new output path')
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
