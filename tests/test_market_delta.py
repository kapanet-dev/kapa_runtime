# SPDX-License-Identifier: AGPL-3.0-only
from datetime import date
from hashlib import sha256
import inspect
from decimal import Decimal
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kapa_runtime.stats import card_commit, market as m, market_delta as d
from kapa_runtime.storage.parquet import SCHEMAS


@pytest.fixture
def source(tmp_path, monkeypatch, request):
    code = getattr(request, "param", "11110")
    missing_code = "11110"
    if isinstance(code, tuple):
        code, missing_code = code
    parts, files, calls = [], {}, []
    for kind in ("sale", "rent"):
        key = dict(
            deal_ymd="200601", lawd_code=code, service_id="molit-apartment-" + kind
        )
        row = dict(
            contract_date=date(2006, 1, 9),
            lawd_code=code,
            asset_type="apartment",
            transaction_type=kind,
            observation_id=kind,
            source_price_unit="10k-KRW",
            price_krw=10000,
            monthly_rent_krw=0,
            deposit_krw=50000,
        )
        path = (
            f"data/observations/{kind}/asset_type=apartment/transaction_type={kind}/"
            f"lawd_code={code}/contract_year=2006/contract_month=01/part-00001.parquet"
        )
        buf = pa.BufferOutputStream()
        pq.write_table(
            pa.Table.from_pylist([row], schema=SCHEMAS["kapa-runtime-data/2"]), buf
        )
        files[kind] = buf.getvalue().to_pybytes()
        parts.append(
            key
            | dict(
                rows=1,
                observation_id=kind,
                status="success",
                schema="kapa-runtime-data/2",
                files=[dict(path=path, rows=1, sha256=sha256(files[kind]).hexdigest())],
            )
        )
    keys = [{k: p[k] for k in ("deal_ymd", "lawd_code", "service_id")} for p in parts]
    root = dict(
        schema_version="kapa-runtime-release/2",
        data_schema_version="kapa-runtime-data/2",
        release_id="test",
        coverage_shards=[],
        selected_partitions=parts,
        coverage=dict(
            declared=keys, observed=keys, zero=[], not_collected=[], complete=True
        ),
    )

    if code != missing_code:
        missing = [dict(k, lawd_code=missing_code) for k in keys]
        root["coverage"].update(
            declared=keys + missing, not_collected=missing, complete=False
        )

    def download(url, target=None, expected_hash=None):
        if target is None:
            calls.append("manifest")
            return json.dumps(root).encode()
        kind = url.split("/observations/")[1].split("/")[0]
        calls.append(kind)
        if sha256(files[kind]).hexdigest() != expected_hash:
            raise ValueError("hash mismatch")
        target.write_bytes(files[kind])

    monkeypatch.setattr(m, "download", download)
    return parts, calls, tmp_path / "cache"


def test_reader_contract():
    assert d._strict_reader() == (
        "source_price_unit" in inspect.getsource(m.partition_stats)
    )


def test_full_fallback(source, tmp_path, monkeypatch):
    _, calls, cache = source
    monkeypatch.setattr(d, "_strict_reader", lambda: False)
    with pytest.warns(UserWarning, match="full calculation"):
        d.build("a" * 40, tmp_path / "out", cache)
    assert calls == ["manifest", "rent", "sale"]
    assert not cache.exists()


def test_rules_and_separation(tmp_path, monkeypatch):
    rules = d._rules()
    monkeypatch.setattr(m, "SALE", m.SALE + ("extra",))
    assert rules != d._rules()
    with pytest.raises(ValueError, match="separate"):
        d.build("a" * 40, tmp_path, tmp_path / "cache")


def test_repeated_build_and_verify(source, tmp_path, monkeypatch):
    parts, calls, cache = source
    if not d._strict_reader():
        with pytest.warns(UserWarning):
            d.build("a" * 40, tmp_path / "legacy", cache)
        assert not cache.exists()
        return
    d.build("a" * 40, tmp_path / "first", cache)
    assert calls == ["manifest", "rent", "sale"]
    calls.clear()
    report = d.build("b" * 40, tmp_path / "next", cache)
    assert calls == ["manifest"]
    assert report["source_revision"] == "b" * 40
    calls.clear()
    m.verify("b" * 40, tmp_path / "next")
    assert calls == ["manifest", "rent", "sale"]
    calls.clear()
    entries = list(cache.glob("*.json"))
    assert len(entries) == 2
    damaged = json.loads(entries[0].read_bytes())
    damaged["payload"]["result"][0][5] = "9999"
    entries[0].write_text(json.dumps(damaged))
    d.build("c" * 40, tmp_path / "repair", cache)
    assert len(calls) == 2 and calls[0] == "manifest"
    calls.clear()
    # A valid checksum for a different partition is still a miss.
    entries[0].write_bytes(entries[1].read_bytes())
    d.build("c" * 40, tmp_path / "swapped", cache, workers=2)
    assert len(calls) == 2 and calls[0] == "manifest"
    calls.clear()
    parts[0]["evidence_digest"] = "a" * 64
    d.build("d" * 40, tmp_path / "changed", cache)
    assert calls == ["manifest", "sale"]
    calls.clear()
    sale = parts[0]["files"][0]
    original = sale["sha256"]
    sale["sha256"] = "0" * 64
    with pytest.raises(ValueError, match="hash mismatch"):
        d.build("d" * 40, tmp_path / "invalid", cache)
    assert calls == ["manifest", "sale"]
    assert len(list(cache.glob("*.json"))) == 3
    sale["sha256"] = original
    calls.clear()
    monkeypatch.setattr(m, "SIX", Decimal("0.001"))
    d.build("e" * 40, tmp_path / "rules", cache)
    assert calls == ["manifest", "rent", "sale"]
    calls.clear()
    parts[0]["observation_id"] = "rent"
    parts[0]["files"][0]["path"] = parts[0]["files"][0]["path"].replace(
        "/sale/", "/rent/"
    )
    with pytest.raises(ValueError, match="Observation reused"):
        d.build("f" * 40, tmp_path / "duplicate", cache)
    assert calls == ["manifest"]


def test_invalid_source_never_promoted(source, tmp_path):
    parts, calls, cache = source
    parts[1]["files"][0]["sha256"] = "0" * 64
    with pytest.raises(ValueError, match="hash mismatch"):
        d.build("a" * 40, tmp_path / "out", cache)
    assert calls == ["manifest", "rent"]
    assert not list(cache.glob("*.json"))
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize("source", ["26110"], indirect=True)
def test_mixed_national_build_verify(source, tmp_path):
    _, calls, cache = source
    out = tmp_path / "national"
    sha = "b" * 40
    revision = "c" * 40
    d.build(sha, out, cache, card_data_revision=revision)
    report = m.verify(sha, out, card_data_revision=revision)
    card = (out / "README.md").read_text(encoding="utf-8")
    assert f"kapa-market-stats/tree/{revision}" in card
    assert f"kapa-market-data/tree/{sha}" in card
    assert report["regional_coverage"] == {
        "registry_size": 256,
        "declared_regions": 2,
        "observed_regions": {"sale": 1, "rent": 1},
    }
    assert report["output_csv_rows"]["coverage.csv"] == 256
    assert calls.count("sale") == calls.count("rent") == 2
    assert "부산광역시 중구" in (out / "coverage.csv").read_text(encoding="utf-8-sig")


@pytest.mark.parametrize("source", ["26110", ("11110", "26110")], indirect=True)
def test_national_card_recovery(source, tmp_path):
    _, calls, cache = source
    first, pinned = tmp_path / "first", tmp_path / "pinned"
    sha, revision = "b" * 40, "c" * 40
    d.build(sha, first, cache)
    d.build(sha, pinned, cache, card_data_revision=revision)
    calls.clear()
    commits = []

    def read_at(repo, ref, path):
        assert (repo, ref) == (card_commit.MARKET, revision)
        return (first / path).read_bytes()

    def commit(repo, patch, *, parent_commit):
        commits.append((repo, patch, parent_commit))

    def recover():
        card_commit.finish_card_commit(
            card_commit.MARKET, revision, read_at=read_at, commit=commit
        )

    recover()
    expected = {"README.md": (pinned / "README.md").read_bytes()}
    assert commits == [(card_commit.MARKET, expected, revision)]
    card = first / "README.md"
    for invalid in (card.read_bytes() + b" ", expected["README.md"]):
        card.write_bytes(invalid)
        with pytest.raises(ValueError, match="not_the_expected_first_commit_card"):
            recover()
    assert len(commits) == 1
    assert set(calls) == {"manifest"}
