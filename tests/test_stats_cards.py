# SPDX-License-Identifier: AGPL-3.0-only
"""Whole-card byte goldens reconstructed from the standalone templates, not Hub downloads."""
from hashlib import sha256

from kapa_runtime.stats import market, rone
from kapa_runtime.stats.rone_collect import TABLES, window


def test_market_edition_card_golden():
    # The example transaction's fetched_at is a synthetic substitution: it is not
    # in the original template. All other edition metadata describes its pinned release.
    months = ['202510', '202511', '202512', *(f'2026{i:02d}' for i in range(1, 12))]
    selected = {(month, district, kind): {'fetched_at': '2026-11-01T00:00:00Z'}
                for month in months for district in (list(market.DISTRICTS)[:19] if month == '202510' else market.DISTRICTS)
                for kind in ('sale', 'rent')}
    card = market.readme('7cdac82ae64f480e43f212fb406e044764bdc3d0', 'daily-20261130-2021', selected,
                        [(*market.display_key('202610', '11680'), 1, 0, '1', '1', '1', '1', '1')],
                        {'monthly_gu_sale.csv': 344, 'monthly_gu_rent.csv': 344, 'coverage.csv': 6275},
                        '2026-11', 'c1b7e6b4a6ce6ee43a6c9188c705f4e6ca993c78')
    assert 'pacappkor/' not in card
    assert sha256(card.replace('\n', '\r\n').encode()).hexdigest() == '5a383514ad8c6ce7f464e4f467c507c16ab68ec9603ad230fc3f32ae2a237144'
    original = card.replace('kapanet-dev/', 'pacappkor/').replace('\n', '\r\n')
    assert sha256(original.encode()).hexdigest() == '409eaff2182a1485a1824f289bc20db5582ea0b4423542710825a1dd92c484dd'


def test_rone_edition_card_golden():
    tables = {t: dict(source_table_url=f'{rone.SOURCE}{t}.do',
                      source_catalog_url=f'https://www.data.go.kr/data/{rone.CATALOG_TABLES[t]}/fileData.do',
                      retrieved_on_kst='2026-12-06', base_period='2026-07-06', base_value='100') for t in TABLES}
    args = tables, '202649-c14302f9c13896924d27', window('202649'), 'parquet', '3367094df62f291dda0cbdf717e7343d1c0621cb'
    card = rone.card(*args)
    assert 'pacappkor/' not in card
    assert sha256(card.encode()).hexdigest() == '3a2c128dad83f31b4f0db1a15dcbc9bc40e67f176d909816186ba0596203f5dd'
    original = rone.card(*args, namespace='pacappkor')
    assert sha256(original.encode()).hexdigest() == '4ee1c2ea64b13153a7598b0e938ca6774bff769edbc1a5c3d5002dbf9465d8a9'
