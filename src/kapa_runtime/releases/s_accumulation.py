# SPDX-License-Identifier: AGPL-3.0-only
"""S pair admission and accumulation adapter; legacy pending v2 jobs stay resumable."""
from __future__ import annotations

import copy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile

from . import layout_s as s
from .manifest import GITHUB_ORG, manifest_digest, dumps_manifest, relative_path
from .manifest_v2 import key, KEY
from .migrate_s import legacy_rows
from .snapshot import materialize, published_digest, check_parent
from ..storage.parquet import _safe_path
from ..storage.state import _dump


def admit_pairs(items, parent, *, pair_bytes=2 * 5 * 1024 * 1024):
    """Conservative ordered prefix admission, reserving full Add sizes, not Xet bytes.

    The provider's bounded pair input is reserved in addition to complete rewritten
    current files. Exact encoded deltas at both destinations remain the final gate.
    """
    current = {}
    for ref in parent['current_files']:
        name = ref['path'].split('/bucket=')[0].removesuffix('.parquet')
        current[name] = current.get(name, 0) + ref['size']
    accepted, groups, sidos = [], set(), set()
    selections = sum(r['size'] for r in parent['selection_files'])
    for item in items:
        code = item['lawd_code'] if isinstance(item, dict) else item.lawd_code
        month = item['deal_ymd'] if isinstance(item, dict) else item.deal_ymd
        next_groups = groups | {(kind, code[:2], month[:4]) for kind in ('sale', 'rent')}
        next_sidos = sidos | {code[:2]}
        u = sum(max(1, sum(1 for r in parent['current_files'] if r['path'].startswith(
            f'data/current/{kind}/sido={sido}/year={year}'))) for kind, sido, year in next_groups)
        ops = u + len(next_sidos) + 7
        byte_count = (sum(current.get(f'data/current/{kind}/sido={sido}/year={year}', 0)
                     for kind, sido, year in next_groups) + selections + (len(accepted) + 1) * pair_bytes + 1024 * 1024)
        if ops > s.MAX_OPS or byte_count > s.MAX_BYTES:
            if not accepted:
                from ..pipeline import PipelineError
                raise PipelineError('layout_s_pair_budget_exceeded')
            break
        accepted.append(item)
        groups, sidos = next_groups, next_sidos
    return accepted, list(items[len(accepted):])


def freeze(settings, store, job, data, parent, resolved, parent_root, secrets, policy):
    from .. import accumulation as a, pipeline as p
    check_parent(store, dict(release_id=parent['release_id'], digest=manifest_digest(parent)),
                 active_path=settings.active_manifest)
    parts = []
    source_payloads = {}
    for item in data['plan']['items']:
        complete = a._completed(store, job, item['lawd_code'], item['deal_ymd'])
        p._require(len(complete) == 2, 'incomplete_pair')
        for evidence in complete.values():
            a._verify_result(settings, evidence, item['lawd_code'], item['deal_ymd'], secrets)
            parts.append(copy.deepcopy(evidence['partition']))
            for f in evidence['partition']['files']:
                source_payloads[f['path']] = a._load(settings.data_root / 'accumulation', f['path'])
    if not parts:
        store._connection.execute("UPDATE collection_jobs SET state='empty' WHERE job_id=?", (job,))
        return {'state': 'empty', 'pairs': 0}
    previous = {key(p): p for p in resolved['selected_partitions']}
    for part in parts:
        if key(part) in previous:
            old = previous[key(part)]
            part['previous_observation'] = dict(observation_id=old['observation_id'],
                producer_release_id=old['producer_release_id'], digest=published_digest(store, old['producer_release_id']))
    year = data.get('producer_utc_year')
    if year is None:
        year = data['producer_utc_year'] = datetime.now(timezone.utc).year
        store._connection.execute('UPDATE collection_jobs SET data=? WHERE job_id=?', (_dump(data), job))
    pack, body, fresh = s.make_pack(job, year, [(part, legacy_rows(part, source_payloads)) for part in parts])
    packs = copy.deepcopy(parent['release_packs']) + [pack]
    inherited = {r['path']: r for r in parent['release_packs']}
    p._require(pack['path'] not in inherited, 'layout_s_pack_path_conflict')
    payloads = {name: parent_root / relative_path(name) for name in inherited}
    payloads[pack['path']] = body
    selected = {key(p): {n: copy.deepcopy(v) for n, v in p.items() if n != 'files'}
                for p in resolved['selected_partitions']}
    bindings = {}
    for part in selected.values():
        producer = part['producer_release_id']
        if producer not in bindings:
            p._trusted_published_manifest(settings, store, producer)
            bindings[producer] = published_digest(store, producer)
        if part['origin_digest'] is None:
            part['origin_digest'] = bindings[producer]
        p._require(part['origin_digest'] == bindings[producer], 'origin_untrusted')
    selected.update({key(p): p for p in fresh})
    declared = {key(p): {n: p[n] for n in KEY} for p in resolved['coverage']['declared']}
    declared.update({key(p): {n: p[n] for n in KEY} for p in fresh})
    revision = p._git_revision(settings)
    siblings, warnings = p.workspace_guard.capture(settings)
    p._require(policy.get('fixture_evidence', {}).get('passed') is True and
               policy['fixture_evidence'].get('github_revision') == revision, 'build_evidence_required')
    from .manifest import build_manifest
    template = build_manifest(release_id=job, state='validated', files=[],
        created_at=str(data['plan']['day']) + 'T00:00:00+09:00', parser_version=a.adapter.PARSER_VERSION,
        source_runs=sorted(v['run_id'] for v in parts), github_revisions={f'{GITHUB_ORG}/kapa_runtime': revision, **siblings},
        quality={'passed': True, 'legal_verified': False, 'fixture_revision': revision,
            'plan_digest': data['plan_digest'], 'reference_digest': data['reference_digest'],
            'policy_digest': data['policy_digest'], 'terms_evidence': a._terms(policy),
            'layout_s_migration_date': parent['quality'].get('layout_s_migration_date', parent['created_at'][:10]),
            'producer_bindings': {r['producer_release_id']: published_digest(store, r['producer_release_id'])
                                  for r in parent['release_packs']}})
    template.update(release_kind='batch', parent_snapshot=dict(release_id=parent['release_id'],
        digest=manifest_digest(parent)), batch_scope={'declared_pairs': sorted([
            {n: item[n] for n in ('lawd_code', 'deal_ymd')} for item in data['plan']['items']],
            key=lambda v: (v['lawd_code'], v['deal_ymd']))})
    m, payloads = s.build(template, list(selected.values()), list(declared.values()), packs,
        payloads, routing=parent['routing'], withdrawn=parent['withdrawn_observations'])
    notice = s.card(m, payloads.__getitem__)
    m['files'] = [dict(path='README.md', sha256=hashlib.sha256(notice).hexdigest(), rows=0)]
    payloads['README.md'] = notice
    # Exact local-baseline delta before freezing. Remote repair/control differences
    # are also measured at BOTH destinations before any publication intent.
    changed = {n: b for n, b in payloads.items() if n not in inherited and (
        not (parent_root / relative_path(n)).exists() or
        hashlib.sha256(b).hexdigest() != p._hash(parent_root / relative_path(n)))}
    removed = {f['path'] for f in s.inventory(parent)} - set(payloads) - {'manifests/release.json'}
    p._require(len(changed) + len(removed) + 1 <= s.MAX_OPS and
               sum(map(len, changed.values())) + len(dumps_manifest(m).encode()) <= s.MAX_BYTES,
               'layout_s_actual_pair_budget_exceeded')
    frozen = settings.data_root / 'accumulation' / 'frozen' / job
    from .activate import _atomic_write
    from .hf import scan_secret_payload
    def load(name):
        source = payloads[name]
        return s.checked_pack_bytes(inherited[name], source) if name in inherited else source

    for name in payloads:
        payload = load(name)
        scan_secret_payload(payload, name, secrets, schema_version=s.DATA)
        # Inherited packs already exist in pinned revisions or frozen producer evidence.
        if name not in inherited:
            target = frozen / relative_path(name)
            _safe_path(target)
            target.parent.mkdir(parents=True, exist_ok=True)
            _atomic_write(target, payload)
        del payload
    destination = settings.snapshots_dir / job
    _safe_path(destination)
    complete = False
    if destination.exists():
        # Only a matching subset of this job's frozen inventory is recoverable.
        # Never discard foreign files or silently replace changed bytes.
        p._require(destination.is_dir(), 'layout_s_partial_snapshot_conflict')
        expected = {f['path']: f['sha256'] for f in s.inventory(m)}
        directories = {parent for name in expected for parent in Path(name).parents}
        present = set()
        for path in destination.rglob('*'):
            _safe_path(path)
            if path.is_dir():
                p._require(path.relative_to(destination) in directories, 'layout_s_partial_snapshot_conflict')
            else:
                name = path.relative_to(destination).as_posix()
                p._require(name in expected and path.is_file() and p._hash(path) == expected[name],
                           'layout_s_partial_snapshot_conflict')
                present.add(name)
        complete = present == set(expected)
    if not complete:
        with tempfile.TemporaryDirectory(dir=settings.snapshots_dir, prefix='s-build-') as temporary:
            candidate = Path(temporary) / 'snapshot'
            materialize(m, candidate, load, enabled=True)
            if destination.exists():
                os.replace(destination, Path(temporary) / 'old-partial')
            os.replace(candidate, destination)
    else:
        p._verify_local(destination, m)
    store.record_snapshot(m, loader=load)
    _atomic_write(settings.manifests_dir / (job + '.json'), dumps_manifest(m).encode())
    data['snapshot_digest'] = manifest_digest(m)
    store._connection.execute("UPDATE collection_jobs SET state='built',data=? WHERE job_id=?", (_dump(data), job))
    return dict(state='validated', pairs=len(parts) // 2, bytes=sum(len(v) for v in changed.values()),
                deferred_pairs=len(data.get('layout_s_deferred', [])))
