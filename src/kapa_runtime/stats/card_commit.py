# SPDX-License-Identifier: AGPL-3.0-only
"""Finish a missing card commit from a verified first commit, without collecting.

The caller supplies read_at(repo, sha, path) and commit(repo, files, *, parent_commit).
There is intentionally no credential discovery, Hub writer, retry, or CLI for publication.
The operator must first verify the data commit, its tree and the target visibility.
"""
import csv
from hashlib import sha256
import io

from . import market, rone
from .common import full_sha
from ..releases.manifest import same_historical_hf_repo_id
from .rone_collect import TABLES, json_bytes, json_doc, window


MARKET = 'pacappkor/kapa-market-stats'
RONE = 'pacappkor/rone-stats'


def _rone_cards(read, sha):
    manifest = json_doc(read('manifests/release.json').decode('utf-8'))
    if (not same_historical_hf_repo_id(manifest['dataset'], RONE)
            or manifest['schema_version'] != rone.SCHEMA or manifest['format'] != 'parquet'):
        raise ValueError('unexpected_rone_release')
    entries = {entry['path']: entry for entry in manifest['files']}
    expected = {'metadata/tables.json', 'README.md', *(f'data/{t}/current.parquet' for t in TABLES)}
    if set(entries) != expected or len(entries) != len(manifest['files']):
        raise ValueError('unexpected_rone_inventory')
    metadata = read('metadata/tables.json')
    if entries['metadata/tables.json']['sha256'] != sha256(metadata).hexdigest():
        raise ValueError('metadata_digest_mismatch')
    tables = json_doc(metadata.decode('utf-8'))['tables']
    weeks = window(entries['README.md']['period_end'])
    if weeks[0] != entries['README.md']['period_start']:
        raise ValueError('invalid_window')
    args = tables, manifest['release_id'], weeks, manifest['format']
    before, after = (rone.card(*args, rev).encode('utf-8') for rev in (None, sha))
    entry = entries['README.md']
    if entry['sha256'] != sha256(before).hexdigest():
        raise ValueError('card_digest_mismatch')
    entry['sha256'] = sha256(after).hexdigest()
    return before, {'README.md': after, 'manifests/release.json': json_bytes(manifest)}


def _market_cards(read, sha):
    report = market.metadata(read('provenance.json'))
    source = full_sha(report['source_revision'])
    # Only release metadata from the original pin is needed for coverage and fetched_at.
    release, selected, coverage = market.load_selection(source)
    if release != report['source_release']:
        raise ValueError('source_release_mismatch')
    reader = csv.reader(io.StringIO(read('monthly_gu_sale.csv').decode('utf-8'), newline=''))
    if tuple(next(reader)) != market.SALE:
        raise ValueError('invalid_sale_header')
    end = max(m for m, _, _ in coverage['declared'])
    args = source, release, selected, list(reader), report['output_csv_rows'], f'{end[:4]}-{end[4:]}'
    before, after = (market.readme(*args, rev).replace('\n', '\r\n').encode('utf-8') for rev in (None, sha))
    return before, {'README.md': after}


def finish_card_commit(repo, data_revision, *, read_at, commit):
    """Complete phase two only. A conflict/ambiguous result propagates; never rebase."""
    sha = full_sha(data_revision)
    if repo not in (MARKET, RONE):
        raise ValueError('unexpected_stats_dataset')

    def read(path):
        return read_at(repo, sha, path)

    render = _rone_cards if repo == RONE else _market_cards
    before, patch = render(read, sha)
    if read('README.md') != before:
        raise ValueError('not_the_expected_first_commit_card')
    return commit(repo, patch, parent_commit=sha)
