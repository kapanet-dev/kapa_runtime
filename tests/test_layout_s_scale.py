# SPDX-License-Identifier: AGPL-3.0-only
"""Realistic fake: 120 + 120 retained monthly files, 214 current K, two producers."""
import copy
from datetime import date
import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from huggingface_hub import CommitOperationAdd

from kapa_runtime import accumulation as a
from kapa_runtime.releases import layout_s as s
from kapa_runtime.releases.manifest import GITHUB_ORG, dump_manifest, manifest_digest
from kapa_runtime.releases.manifest_v2 import coverage_for_partitions, key, KEY
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.storage.parquet import schema_for
from kapa_runtime.storage.query import TransactionQuery
from kapa_runtime.storage.state import StateStore
from test_layout_s import migration, setup, candidate
from test_manifest_v2 import partitions, root


def install(settings, api, rid, fresh, inherited=(), old_digest=None):
    _, _, sample = candidate()
    sample_rows = {p['service_id']: rows[0] for p, rows in sample}
    parts, new = [], {}
    for code in fresh:
        for part in partitions(rid, region=str(code)):
            row = copy.deepcopy(sample_rows[part['service_id']])
            row.update(observation_id=part['observation_id'], lawd_code=part['lawd_code'],
                       record_version_id=part['observation_id'], fingerprint='business-' + str(code))
            sink = pa.BufferOutputStream()
            pq.write_table(pa.Table.from_pylist([row], schema=schema_for('kapa-runtime-data/2')), sink,
                           use_dictionary=False, compression='zstd')
            body = sink.getvalue().to_pybytes()
            part['files'][0]['sha256'] = hashlib.sha256(body).hexdigest()
            new[part['files'][0]['path']] = body
            predecessor = next((p for p in inherited if key(p) == key(part)), None)
            if predecessor:
                part['previous_observation'] = dict(observation_id=predecessor['observation_id'],
                    producer_release_id=predecessor['producer_release_id'], digest=old_digest)
            parts.append(part)
    inherited = [{**p, 'origin_digest': old_digest} for p in inherited if key(p) not in {key(v) for v in parts}]
    m = root()
    m.update(release_id=rid, state='published', selected_partitions=sorted(parts + inherited, key=key),
        batch_scope={'declared_pairs': [dict(lawd_code=str(code), deal_ymd='202510') for code in fresh]},
        github_revisions={f'{GITHUB_ORG}/kapa_runtime': 'a' * 40})
    m['parent_snapshot'] = dict(release_id='A' if rid == 'B' else 'parent', digest=old_digest or 'c' * 64)
    m['coverage'] = coverage_for_partitions(m['selected_partitions'],
        [{n: p[n] for n in KEY} for p in m['selected_partitions']])
    notice = b'fake v2 current'
    m['files'] = [dict(path='README.md', sha256=hashlib.sha256(notice).hexdigest(), rows=0)]
    snapshot = settings.snapshots_dir / rid
    for p in m['selected_partitions']:
        for f in p['files']:
            body = new.get(f['path'])
            if body is None:
                body = (settings.snapshots_dir / 'A' / f['path']).read_bytes()
            target = snapshot / f['path']
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(body)
    (snapshot / 'README.md').write_bytes(notice)
    for repo in api.repos:
        api.create_commit(repo, operations=[CommitOperationAdd(path_in_repo=n, path_or_fileobj=b)
            for n, b in {**new, 'README.md': notice}.items()])
    m['hugging_face_revisions'] = [dict(repo_id='owner/data', commit_sha=api.repos['owner/data']['sha'])]
    m['staging_revision'] = dict(repo_id='owner/data-staging', commit_sha=api.repos['owner/data-staging']['sha'])
    dump_manifest(m, settings.manifests_dir / (rid + '.json'))
    dump_manifest(m, settings.active_manifest)
    with StateStore(settings.state_db) as store:
        evidence = json.dumps([{'state': 'published', 'at': '2021-01-01T00:00:00+00:00' if rid == 'B' else '2020-01-01T00:00:00+00:00',
            'evidence': {'commit_reread': True, 'published_manifest_sha256': manifest_digest(m)}}])
        store._connection.execute('INSERT OR REPLACE INTO releases VALUES (?,?,?,?)',
                                  (rid, 'active', evidence, '2026-11-12T00:00:00+09:00'))
    return m


def test_214_current_240_retained_migration_and_equivalence(migration, capsys):
    settings, api = migration
    # Replace the seed empty observations with the authenticated synthetic history.
    for repo in api.repos.values():
        repo['files'] = {}
    a_root = install(settings, api, 'A', list(range(11110, 11170)))
    b_root = install(settings, api, 'B', list(range(11157, 11217)), a_root['selected_partitions'], manifest_digest(a_root))
    assert len(b_root['selected_partitions']) == 214
    before = TransactionQuery(settings.snapshots_dir / 'B', manifest=b_root).search({}, limit=1000)
    preview = migrate_layout_s(settings, release_id='to-s', api=api)
    with capsys.disabled():
        print('REALISTIC_S_DRY_RUN=' + json.dumps(preview, sort_keys=True))
    assert preview['retired_files'] == 240
    assert preview['staging']['add']['ops'] == 7
    assert preview['public']['cleanup']['ops'] == 1
    assert preview['staging']['add']['bytes'] < s.MAX_BYTES
    migrate_layout_s(settings, release_id='to-s', apply=True, api=api)
    m = a.p._read_manifest(settings.manifests_dir / 'to-s.json')
    assert len(m['release_packs']) == 2 and len(m['current_files']) == 2
    after = TransactionQuery(settings.snapshots_dir / 'to-s', data_schema_version=s.DATA, manifest=m).search({}, limit=1000)
    assert before['rows'] == after['rows']
    assert before['total'] == after['total'] == 214
    # v2's self-origin null resolves to its published ledger digest once inherited.
    expected_provenance = copy.deepcopy(before['partition_provenance'])
    for p in expected_provenance:
        if p['origin_digest'] is None:
            p['origin_digest'] = manifest_digest(b_root)
    assert expected_provenance == after['partition_provenance']
    assert before['partition_provenance_summary'] == after['partition_provenance_summary']
    a.p.activate(settings, release_id='to-s', api=api, cumulative=True)
    assert a.p.query(settings, filters={'lawd_code': '11110'})['total'] == 2
    # Old pinned content remains readable, but cannot be activated at today's head.
    assert api.history[('owner/data', api.tags[('owner/data', 'v2-final')])]
    with pytest.raises(a.p.PipelineError, match='active_target_not_served_at_head'):
        a.p.activate(settings, release_id='B', api=api, cumulative=True)
