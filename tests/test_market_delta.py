# SPDX-License-Identifier: AGPL-3.0-only
import inspect
import json
from unittest.mock import patch

import pytest

from kapa_runtime.stats import market as m, market_delta as d


def test_rules_and_csv():
    # A stricter reader cannot inherit evidence missing from this pinned release.
    if 'source_price_unit' in inspect.getsource(m.partition_stats):
        with patch.object(m, 'download', side_effect=AssertionError) as read, pytest.raises(ValueError, match='full baseline'):
            d.build('unused')
        read.assert_not_called()
    else:
        d.check_rules()
    with patch.object(m, "KRW", 1), pytest.raises(ValueError):
        d.check_rules()
    for bad in (b"other\n", b"a\nx,y\n"):
        with pytest.raises(ValueError):
            list(d.table(bad, ("a",)))


def test_limit():
    old = {i: {"files": [i]} for i in range(832)}
    new = {**old, **{i: {"files": [-i], "rows": 1} for i in range(802, 862)}}
    new[861]["rows"] = 22248
    assert d.plan(old, new) == set(range(802, 862))
    for bad in ({**new, 0: {"files": [], "rows": 0}}, {**new, 0: {"files": [1], "rows": 0}},
                {k: v for k, v in new.items() if k != 1}):
        with pytest.raises(ValueError):
            d.plan(old, bad)


def test_baseline(monkeypatch):
    k = ("202508", "11110", "sale")
    file = dict(path="x", sha256="a", rows=2)
    report = dict(source_revision=d.OLD, source_release="release", files=[dict(file, cancelled=1)])
    data = {"coverage.csv": m.COV_COLS, "monthly_gu_rent.csv": m.RENT, "monthly_gu_sale.csv": m.SALE}
    blobs = {name: (",".join(header) + "\n").encode() for name, header in data.items()}
    blobs["monthly_gu_sale.csv"] += (",".join(m.display_key(*k[:2])) + ",1,1,,,,,\n").encode()
    monkeypatch.setattr(m, "coverage_rows", lambda cov: [])
    monkeypatch.setattr(d, "baseline", lambda name: json.dumps(report) if name == "provenance.json" else blobs[name])

    def read():
        return d.validated_rows({k: {"files": [file]}}, {}, "release")

    assert read()[k][0][3:5] == (1, 1)
    for change in (dict(cancelled=0), dict(sha256="b"), dict(rows=3)):
        report["files"] = [{**file, "cancelled": 1, **change}]
        with pytest.raises(ValueError):
            read()


def test_only_changed(monkeypatch):
    monkeypatch.setattr(d, "check_rules", lambda: None)
    monkeypatch.setattr(m, "load_selection", lambda sha: ("release", {}, {}))
    monkeypatch.setattr(d, "validated_rows", lambda *args: {1: "cached"})
    monkeypatch.setattr(d, "plan", lambda *args: {2})

    def build(sha, output, workers, card, *, prepare):
        assert sha == d.TARGET and workers == 1
        calculate = prepare({})
        return [calculate(sha, k, {}, None, None) for k in (1, 2)]

    monkeypatch.setattr(m, "_build", build)
    with patch.object(m, "partition_stats", return_value="new") as calculate:
        assert d.build("unused") == ["cached", "new"]
        calculate.assert_called_once_with(d.TARGET, 2, {}, None, None)

@pytest.mark.parametrize('name', ['ROW_COLS', 'SALE', 'RENT', 'COV_COLS', 'COVERAGE'])
def test_contract_drift_stops_before_io(name, monkeypatch):
    monkeypatch.setattr(m, name, getattr(m, name) + ('extra',))
    with patch.object(m, 'download', side_effect=AssertionError) as read, pytest.raises(ValueError, match='full baseline'):
        d.build('unused')
    read.assert_not_called()


def test_classification_drift_stops_before_io(monkeypatch):
    monkeypatch.setattr(m, 'is_cancelled', lambda status, date: False)
    with patch.object(m, 'download', side_effect=AssertionError) as read, pytest.raises(ValueError, match='full baseline'):
        d.build('unused')
    read.assert_not_called()
