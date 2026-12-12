# SPDX-License-Identifier: AGPL-3.0-only
"""Offline interrupt/resume tests for the market stats build and the R-ONE collector."""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kapa_runtime.stats import market, rone_collect as c

from test_stats_rone import END, NOW, FixtureTransport


class Killed(BaseException):
    """Stands in for a process kill: nothing in the code under test may swallow it."""


def tree(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


# --- market stats build -------------------------------------------------------------------

SCHEMA = pa.schema([
    ("contract_date", pa.date32()), ("lawd_code", pa.string()), ("asset_type", pa.string()),
    ("transaction_type", pa.string()), ("observation_id", pa.string()),
    ("price_krw", pa.int64()), ("area_m2", pa.decimal128(12, 4)), ("area_type", pa.string()),
    ("cancellation_status", pa.string()), ("cancellation_date", pa.date32()),
    ("deposit_krw", pa.int64()), ("monthly_rent_krw", pa.int64()),
])


def parquet(kind, district, rows):
    base = dict(contract_date=date(2006, 1, 9), lawd_code=district, asset_type="apartment",
                transaction_type=kind, observation_id="obs")
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist([base | row for row in rows], schema=SCHEMA), buf)
    return buf.getvalue()


class FakeHub:
    """Pinned release with four partitions / five Parquet files; counts every GET."""

    sha = "a" * 40

    def __init__(self):
        sale = dict(area_type="exclusive", area_m2=Decimal(50))
        specs = [
            ("sale", "11110", [[sale | dict(price_krw=10_000_000), sale | dict(price_krw=30_000_000)],
                               [dict(price_krw=20_000_000, cancellation_status="O")]]),
            ("rent", "11110", [[dict(monthly_rent_krw=0, deposit_krw=50_000_000),
                                dict(monthly_rent_krw=500_000, deposit_krw=1_000_000)]]),
            ("sale", "11140", [[sale | dict(price_krw=70_000_000)]]),
            ("rent", "11140", [[dict(monthly_rent_krw=0, deposit_krw=90_000_000)]]),
        ]
        self.blobs, cells, partitions = {}, [], []
        for kind, district, files in specs:
            cell = dict(deal_ymd="200601", lawd_code=district, service_id=f"molit-apartment-{kind}")
            refs = []
            for index, rows in enumerate(files, 1):
                path = (f"data/observations/obs/asset_type=apartment/transaction_type={kind}/lawd_code={district}/"
                        f"contract_year=2006/contract_month=01/part-{index:05d}.parquet")
                body = parquet(kind, district, rows)
                self.blobs[market.resolve_url(self.sha, path)] = body
                refs.append(dict(path=path, rows=len(rows), sha256=hashlib.sha256(body).hexdigest()))
            cells.append(cell)
            partitions.append(cell | dict(rows=sum(r["rows"] for r in refs), observation_id="obs",
                                          status="success", schema="kapa-runtime-data/2", files=refs))
        root = dict(schema_version="kapa-runtime-release/2", data_schema_version="kapa-runtime-data/2",
                    release_id="fixture", coverage_shards=[], selected_partitions=partitions,
                    coverage=dict(declared=cells, observed=cells, zero=[], not_collected=[], complete=True))
        self.blobs[market.resolve_url(self.sha, "manifests/release.json")] = json.dumps(root).encode()
        self.parquet_urls = sorted(u for u in self.blobs if u.endswith(".parquet"))
        self.requests: list[str] = []
        self.kill_at = None  # Kill on the Nth Parquet request (1-based).

    def open(self, url, timeout):
        self.requests.append(url)
        if url.endswith(".parquet") and self.kill_at == sum(u.endswith(".parquet") for u in self.requests):
            raise Killed()
        return io.BytesIO(self.blobs[url])

    def parquet_requests(self):
        return [u for u in self.requests if u.endswith(".parquet")]

    def patch(self):
        opener = Mock()
        opener.open.side_effect = self.open
        return patch.object(market, "build_opener", return_value=opener)


@pytest.fixture
def work(tmp_path):
    return tmp_path


def reference_build(hub, work):
    out = work / "reference"
    with hub.patch():
        market.build(hub.sha, out, 1)
    hub.requests.clear()
    return tree(out)


def test_market_resume_after_kill_downloads_only_remaining_and_matches(work):
    hub = FakeHub()
    expected = reference_build(hub, work)
    cache = market.DownloadCache.under(work / "data" / "cache")
    out = work / "out"
    hub.kill_at = 4
    with hub.patch(), pytest.raises(Killed):
        market.build(hub.sha, out, 1, cache=cache)
    assert not out.exists()  # The fresh-output contract still holds after a kill.
    fetched = hub.parquet_requests()
    assert len(fetched) == 4 and len(set(fetched)) == 4
    hub.requests.clear()
    hub.kill_at = None
    resumed = market.DownloadCache.under(work / "data" / "cache")
    with hub.patch():
        market.build(hub.sha, out, 1, cache=resumed)
    # Three completed downloads are reused; the killed one and the untouched one are fetched.
    assert sorted(hub.parquet_requests()) == sorted(set(hub.parquet_urls) - set(fetched[:3]))
    assert resumed.downloads == 2
    assert tree(out) == expected
    assert not list(cache.root.rglob("*.partial"))
    # A verify (and a second build) against the same cache downloads no Parquet at all.
    hub.requests.clear()
    with hub.patch():
        market.verify(hub.sha, out, 2, cache=resumed)
        market.build(hub.sha, work / "again", 2, cache=resumed)
    assert hub.parquet_requests() == []
    assert tree(work / "again") == expected


def test_market_corrupted_or_partial_cache_is_refetched(work):
    hub = FakeHub()
    expected = reference_build(hub, work)
    cache = market.DownloadCache.under(work / "data" / "cache")
    with hub.patch():
        market.build(hub.sha, work / "first", 1, cache=cache)
    assert len(hub.parquet_requests()) == len(hub.parquet_urls)
    files = sorted(cache.root.rglob("*.parquet"))
    assert len(files) == len(hub.parquet_urls)
    victim = files[0]
    victim.write_bytes(victim.read_bytes()[:-7] + b"garbage")
    stale = victim.parent / f".{victim.stem}.12345.partial"
    stale.write_bytes(b"half")  # As left behind by a hard kill mid-download.
    hub.requests.clear()
    with hub.patch():
        market.build(hub.sha, work / "second", 1, cache=cache)
    refetched = hub.parquet_requests()
    assert len(refetched) == 1 and hashlib.sha256(hub.blobs[refetched[0]]).hexdigest() == victim.stem
    assert tree(work / "second") == expected
    assert not stale.exists()


def test_market_cli_config_enables_cache(work, capsys):
    from kapa_runtime.cli import main
    hub = FakeHub()
    expected = reference_build(hub, work)
    config = work / "runtime.json"
    config.write_text(json.dumps({"workspace": ".", "data_root": "data"}), encoding="utf-8")
    with hub.patch():
        assert main(["stats", "market-build", "--revision", hub.sha, "--output-dir", str(work / "a"),
                     "--config", str(config)]) == 0
        first = len(hub.parquet_requests())
        assert main(["stats", "market-verify", "--revision", hub.sha, "--output-dir", str(work / "a"),
                     "--config", str(config)]) == 0
    capsys.readouterr()
    assert first == len(hub.parquet_urls) and len(hub.parquet_requests()) == first
    assert tree(work / "a") == expected
    assert list((work / "data" / "cache" / "stats-market" / "kapanet-dev--kapa-market-data").rglob("*.parquet"))


# --- R-ONE collect --------------------------------------------------------------------------

LATER = NOW + timedelta(days=1)


def killer(fixture, at):
    def get(url):
        if len(fixture.calls) + 1 == at:
            fixture.calls.append(("killed", url))
            raise Killed()
        return fixture.get(url)
    return get


def reference_snapshot(work):
    fixture = FixtureTransport()
    c.collect(work / "reference", END, fixture.collector(), NOW)
    assert len(fixture.calls) == 10
    return tree(work / "reference")


def services(calls):
    return [(path, q["STATBL_ID"], q.get("CLS_ID"), q["pIndex"]) for _, path, q in calls]


@pytest.mark.parametrize("kill_at, completed", [(1, 0), (4, 2), (6, 5), (10, 9)])
def test_rone_resume_calls_only_remaining_units_and_is_byte_identical(work, kill_at, completed):
    expected = reference_snapshot(work)
    raw = work / "raw"
    first = FixtureTransport()
    with pytest.raises(Killed):
        c.collect(raw, END, first.collector(killer(first, kill_at)), NOW)
    assert not raw.exists() and (work / ".raw.partial" / "journal.json").is_file()
    full = services(_all_calls(work))
    second = FixtureTransport()
    assert c.collect(raw, END, second.collector(), LATER) == 10 - completed
    assert services(second.calls) == full[completed:]
    assert tree(raw) == expected  # observed_at comes from the interrupted run's journal.
    assert not (work / ".raw.partial").exists()


def _all_calls(work):
    fixture = FixtureTransport()
    c.collect(work / "scratch", END, fixture.collector(), NOW)
    return fixture.calls


def test_rone_corrupted_checkpoint_is_refetched(work):
    expected = reference_snapshot(work)
    raw = work / "raw"
    first = FixtureTransport()
    with pytest.raises(Killed):
        c.collect(raw, END, first.collector(killer(first, 6)), NOW)
    page = work / ".raw.partial" / "pages" / f"{next(iter(c.TABLES))}-meta-001.json"
    page.write_bytes(page.read_bytes().replace(b"100", b"101"))
    (work / ".raw.partial" / "pages" / f"{next(iter(c.TABLES))}-series1-001.json").unlink()
    second = FixtureTransport()
    assert c.collect(raw, END, second.collector(), LATER) == 7  # meta 1 + series1 again + 5 remaining
    called = services(second.calls)
    assert called[0][:2] == (c.META, next(iter(c.TABLES))) and all(s[0] == c.DATA for s in called[1:])
    assert tree(raw) == expected


def test_rone_resume_with_different_parameters_stops_without_calls(work):
    raw = work / "raw"
    first = FixtureTransport()
    with pytest.raises(Killed):
        c.collect(raw, END, first.collector(killer(first, 6)), NOW)
    before = tree(work / ".raw.partial")
    other = FixtureTransport(end="202648")
    with pytest.raises(c.Invalid, match="parameters differ"):
        c.collect(raw, "202648", other.collector(), LATER)
    assert other.calls == [] and tree(work / ".raw.partial") == before and not raw.exists()
    journal = work / ".raw.partial" / "journal.json"
    doc = json.loads(journal.read_bytes())
    doc["scope"]["page_size"] = 50
    journal.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(c.Invalid, match="parameters differ"):
        c.collect(raw, END, other.collector(), LATER)
    assert other.calls == []


def test_rone_unrecognized_partial_dir_and_complete_target_stop(work):
    raw = work / "raw"
    (work / ".raw.partial").mkdir()
    (work / ".raw.partial" / "stray.json").write_bytes(b"{}")
    fixture = FixtureTransport()
    with pytest.raises(c.Invalid, match="Unrecognized files"):
        c.collect(raw, END, fixture.collector(), NOW)
    assert fixture.calls == []
    (work / ".raw.partial" / "stray.json").unlink()  # An empty dir (kill before the journal) is adopted.
    assert c.collect(raw, END, fixture.collector(), NOW) == 10
    with pytest.raises(c.Invalid, match="must be new"):
        c.collect(raw, END, FixtureTransport().collector(), NOW)


@pytest.mark.parametrize("state", ["pages", "pages+temp", "temp"])
def test_rone_pre_journal_crash_state_starts_fresh(work, state):
    expected = reference_snapshot(work)
    partial = work / ".raw.partial"
    partial.mkdir()
    if "pages" in state:
        (partial / "pages").mkdir()
    if "temp" in state:
        (partial / ".journal.json.abc123.tmp").write_bytes(b'{"scope": tru')  # Torn journal write.
    fixture = FixtureTransport()
    assert c.collect(work / "raw", END, fixture.collector(), NOW) == 10
    assert tree(work / "raw") == expected and not partial.exists()


@pytest.mark.parametrize("stray", ["pages/T-meta-001.json", "notes.txt", ".journal.json.tmp"])
def test_rone_pre_journal_unexpected_entry_stops(work, stray):
    partial = work / ".raw.partial"
    (partial / "pages").mkdir(parents=True)
    (partial / stray).write_bytes(b"{}")
    before = tree(partial)
    fixture = FixtureTransport()
    with pytest.raises(c.Invalid, match="Unrecognized files"):
        c.collect(work / "raw", END, fixture.collector(), NOW)
    assert fixture.calls == [] and tree(partial) == before
