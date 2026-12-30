# SPDX-License-Identifier: AGPL-3.0-only
"""Offline tests for the spec-driven R-ONE price/trend/volume tables (frozen targets B/D). No network.

The fake API follows the SttsApiTbl/SttsApiTblData envelope and field names, with per-cycle
metadata rows, float DTA_VAL tokens and echoed messages. Three synthetic table specs stand in for
the 228 frozen ones: a monthly index (regions as classes), a quarterly+yearly rate table with three
items, and a half-yearly+monthly count/area table with region groups x use classes.
"""

from __future__ import annotations

from contextlib import redirect_stdout
from datetime import date
from decimal import Decimal
from hashlib import sha256
import io
import json
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from huggingface_hub import DatasetCard
import pyarrow.parquet as pq
import pytest

from kapa_runtime import cli
from kapa_runtime.credentials import Secret
from kapa_runtime.dataset_card import UNOFFICIAL_EN, UNOFFICIAL_KO
from kapa_runtime.stats import (
    card_commit,
    cli as stats_cli,
    rone as b,
    rone_collect as c,
    rone_land as land,
)
from kapa_runtime.stats import rone_tables as rt

from test_stats_rone import KEY, NOW, END as END_WEEK, FixtureTransport
from test_stats_rone_land import (
    FakeRone as LandFake,
    END as LAND_END,
    envelope,
    legacy_snapshot,
    number,
    tree,
)

ROOT = Path(__file__).resolve().parents[1]
IDX, RATE, LVL = "A_TEST_00001", "T_TEST_RATE", "A_TEST_00003"
SOURCE = "https://www.reb.or.kr/r-one/portal/stat/easyStatPage/"


def spec(name, family, kind, items, cycles, cls, grp):
    return {
        "name": name,
        "category": "B" if kind != "level" else "D",
        "family": family,
        "provider": "한국부동산원",
        "kind": kind,
        "items": items,
        "cycles": cycles,
        "skipped_cycles": [],
        "cls_count": cls,
        "grp_count": grp,
        "hold": False,
        "source_table_url": None,
        "source_catalog_url": None,
    }


SPECS = {
    IDX: spec(
        "(월) 매매가격지수_테스트",
        "housing_monthly",
        "index",
        [["지수", "지수"]],
        {"MM": ["202509", "202602"]},
        3,
        0,
    ),
    RATE: spec(
        "임대동향 수익률(분기)(테스트)_오피스",
        "commercial",
        "rate",
        [["소득수익률", "%"], ["자본수익률", "%"], ["투자수익률", "%"]],
        {"QY": ["202501", "202504"], "YY": ["202300", "202400"]},
        2,
        0,
    ),
    LVL: spec(
        "(월) 건물용도별 건축물거래현황",
        "transactions",
        "level",
        [["동(호)수", "동(호)수"], ["면적", "천㎡"]],
        {"HY": ["202401", "202502"], "MM": ["202511", "202602"]},
        2,
        2,
    ),
}
for _table, _spec in SPECS.items():
    _spec["source_table_url"] = f"{SOURCE}{_table}.do"
UNIT_ROWS = 6  # IDX: 2 months per unit; RATE: 1 period; LVL: 1 period.
CLASSES = {
    IDX: [
        (50001, "전국", "전국"),
        (50008, "서울", "서울"),
        (50043, "종로구", "서울>종로구"),
    ],
    RATE: [(60001, "전국", "전국"), (60002, "서울", "서울")],
    LVL: [(70001, "합계", "합계"), (70002, "아파트", "주거용>아파트")],
}
GROUPS = {LVL: [(80001, "전국", "전국"), (80002, "서울", "서울")]}
ITEM_IDS = {IDX: [100001], RATE: [100001, 100002, 100003], LVL: [100001, 100002]}


class Killed(BaseException):
    pass


@pytest.fixture
def land_scope(monkeypatch):
    monkeypatch.setattr(
        land, "START_MONTH", "202511"
    )  # the land test module's small window
    monkeypatch.setattr(land, "PAGE_SIZE", 3)


@pytest.fixture(autouse=True)
def small_tables(monkeypatch):
    monkeypatch.setattr(rt, "TABLE_SPECS", {t: dict(s) for t, s in SPECS.items()})
    monkeypatch.setattr(rt, "PAGE_SIZE", 4)  # Force multi-page units.


def label(cycle, period):
    year, sub = period[:4], int(period[4:])
    return {
        "MM": f"{year}년 {sub:02d}월",
        "QY": f"{year}년 {sub}분기",
        "HY": f"{year}년 {'상' if sub == 1 else '하'}반기",
        "YY": f"{year}년",
    }[cycle]


class FakeRone:
    """Synthetic R-ONE: pagination by pIndex/pSize, period ranges, faults injectable."""

    def __init__(self):
        self.calls = []
        self.time = 0.0
        self.header = {IDX: "기준시점 : 2026.06.=100.0", RATE: None, LVL: "동(호)수"}
        self.override = {}  # (table, cycle, period) -> callable(rows) -> rows
        self.meta_override = {}
        self.kill_at = None
        self.classes = {
            (IDX, "C"): CLASSES[IDX],
            (RATE, "C"): CLASSES[RATE],
            (LVL, "C"): CLASSES[LVL],
            (LVL, "G"): GROUPS[LVL] + [(80099, "신설시", "경기>신설시")],
        }

    def meta(self, table):
        s = rt.TABLE_SPECS[table]
        base = dict(
            STATBL_ID=table,
            STATBL_NM=s["name"],
            STAT_ID="S000000001",
            TOP_ORG_NM="한국부동산원",
            OPEN_STATE="Y",
            RPSTUI_NM=self.header[table],
            STATBL_CMMT="note",
        )
        rows = [base | {"DTACYCLE_CD": cycle} for cycle in sorted(s["cycles"])]
        return self.meta_override.get(table, lambda r: r)(rows)

    def period_rows(self, table, cycle, period):
        s = rt.TABLE_SPECS[table]
        names = dict(s["items"])
        out = []
        groups = GROUPS.get(table, [(None, None, None)])
        for n_item, (item, (name, unit)) in enumerate(zip(ITEM_IDS[table], s["items"])):
            for grp, gname, gfull in groups:
                for n_cls, (cls, cname, cfull) in enumerate(CLASSES[table]):
                    value = (
                        number(f"{n_item}.{n_cls}{period[-1]}25")
                        if s["kind"] != "level"
                        else 10 * n_cls + int(period[-1])
                    )
                    if (table, period, cls) == (IDX, "202510", 50043):
                        value = "-"
                    out.append(
                        dict(
                            STATBL_ID=table,
                            DTACYCLE_CD=cycle,
                            WRTTIME_IDTFR_ID=rt.source_period(cycle, period),
                            WRTTIME_DESC=label(cycle, period),
                            GRP_ID=grp,
                            GRP_NM=gname,
                            GRP_FULLNM=gfull,
                            CLS_ID=cls,
                            CLS_NM=cname,
                            CLS_FULLNM=cfull,
                            ITM_ID=item,
                            ITM_NM=name,
                            ITM_FULLNM=name,
                            UI_NM=names[name],
                            DTA_VAL=value,
                        )
                    )
        out.reverse()
        key = (table, cycle, period)
        return self.override[key](out) if key in self.override else out

    def get(self, url):
        if self.kill_at is not None and len(self.calls) + 1 == self.kill_at:
            self.calls.append(("killed", url))
            raise Killed()
        parsed = urlsplit(url)
        query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        assert (
            query.pop("KEY") == KEY
            and query["Type"] == "json"
            and "ITM_ID" not in query
        )
        service = parsed.path.rsplit("/", 1)[-1].split(".")[0]
        self.calls.append((service, query))
        table = query["STATBL_ID"]
        if service == c.META:
            return envelope(service, self.meta(table), message=f"echo {KEY}")
        cycle = query["DTACYCLE_CD"]
        # The real source speaks bare years for YY (``WRTTIME_IDTFR_ID=2022``); never YYYY00.
        bounds = [
            rt.frozen_period(cycle, query[k]) for k in ("START_WRTTIME", "END_WRTTIME")
        ]
        rows = [
            r
            for p in rt.period_codes(cycle, *bounds)
            for r in self.period_rows(table, cycle, p)
        ]
        size, index = int(query["pSize"]), int(query["pIndex"])
        return envelope(service, rows[(index - 1) * size : index * size], len(rows))

    def post(self, url, form):
        assert url == land.CLASSIFICATION_LIST and "KEY" not in form
        self.calls.append(("classes", dict(form)))
        table, tag = form["statblId"], form["itmTag"]
        rows = [
            dict(
                statblId=table,
                itmTag=tag,
                datano=code,
                viewItmNm=name,
                viewItmFullnm=full,
            )
            for code, name, full in self.classes[(table, tag)]
        ]
        return json.dumps({"data": rows, "echo": KEY}, ensure_ascii=False)

    def pause(self, amount):
        self.time += amount

    def collector(self, cap=rt.MAX_CALLS):
        return c.Collector(
            Secret(KEY),
            cap,
            self.get,
            clock=lambda: self.time,
            pause=self.pause,
            cap_bounds=(rt.MIN_CALLS, rt.MAX_CALLS),
            post=self.post,
        )

    def unit_calls(self):
        return [
            (q["STATBL_ID"], q["DTACYCLE_CD"], q["START_WRTTIME"], q["pIndex"])
            for s, q in self.calls
            if s == c.DATA
        ]


def expected_calls():
    total = len(SPECS)
    for table, s in SPECS.items():
        for _, cycle, periods in rt.units(table, UNIT_ROWS, SPECS):
            rows = len(periods) * rt.dense_per_period(s)
            total += -(-rows // 4)
    return total


def collect(work, fake=None, name="tables", **kwargs):
    fake = fake or FakeRone()
    unit_rows = kwargs.pop("unit_rows", UNIT_ROWS)
    return fake, rt.collect(
        work / name, fake.collector(**kwargs), NOW, unit_rows=unit_rows
    )


def weekly(work):
    raw = work / "weekly"
    c.collect(raw, END_WEEK, FixtureTransport().collector(), NOW)
    return raw


def journal_units(work, name="tables"):
    return json.loads(
        (work / f".{name}.partial" / "journal.json").read_text(encoding="utf-8")
    )["units"]


# --- specification derived from the frozen list ------------------------------------------------


def test_packaged_spec_is_derived_exactly_from_frozen_targets(monkeypatch):
    targets = json.loads((ROOT / "docs/data-targets/targets-0.1.0.json").read_bytes())
    derived = rt.derive_specs(targets)
    assert c.json_bytes(derived) == rt.SPEC_PATH.read_bytes()
    tables = derived["tables"]
    frozen = {
        t["identifier"]: t
        for t in targets["targets"]
        if t.get("collector") == "rone" and t["category"] in "BD" and "axes" in t
    }
    assert set(tables) == set(frozen) - set(c.TABLES) and len(tables) == 234
    held = {t for t, s in tables.items() if s["hold"]}
    assert len(held) == 6 and all(
        "보류" in frozen[t]["terms_attribution"] for t in held
    )
    for table, s in tables.items():
        assert (
            s["name"] == frozen[table]["name"]
            and s["items"] == frozen[table]["axes"]["I"]["top"]
        )
        assert all(
            frozen[table]["cycles"][cycle] == window
            for cycle, window in s["cycles"].items()
        )
        assert s["kind"] == (
            "index"
            if s["items"][0][1] == "지수"
            else "rate"
            if s["items"][0][1] == "%"
            else "level"
        )
    monkeypatch.undo()  # the real scope: held tables are excluded
    assert len(rt.TABLE_SPECS) == 228 and not held & set(rt.TABLE_SPECS)
    assert not set(rt.TABLE_SPECS) & (set(c.TABLES) | set(land.LAND_TABLES))


def test_period_codes_per_cycle():
    assert rt.period_codes("MM", "202511", "202602") == [
        "202511",
        "202512",
        "202601",
        "202602",
    ]
    assert rt.period_codes("QY", "202503", "202602") == [
        "202503",
        "202504",
        "202601",
        "202602",
    ]
    assert rt.period_codes("HY", "200601", "200802") == [
        "200601",
        "200602",
        "200701",
        "200702",
        "200801",
        "200802",
    ]
    assert rt.period_codes("YY", "200200", "200500") == [
        "200200",
        "200300",
        "200400",
        "200500",
    ]
    assert rt.period_start("QY", "202603") == date(2026, 7, 1) and rt.period_start(
        "HY", "202402"
    ) == date(2024, 7, 1)
    assert rt.period_start("YY", "202300") == date(2023, 1, 1)
    for cycle, bad in (
        ("QY", "202505"),
        ("HY", "202403"),
        ("YY", "202301"),
        ("MM", "202513"),
        ("WK", "202601"),
    ):
        with pytest.raises(c.Invalid):
            rt.period_parts(cycle, bad)
    assert rt.period_ended("QY", "202603", date(2026, 10, 1)) and not rt.period_ended(
        "QY", "202604", date(2026, 12, 6)
    )
    assert rt.period_ended("YY", "202500", date(2026, 1, 1)) and not rt.period_ended(
        "MM", "202612", date(2026, 12, 31)
    )


# Minimized from the real A_2024_00346 responses: its QY page (stored) and the YY unit that stopped
# the 228-table run with "Invalid period code" (R-ONE gives yearly periods as bare years).
REAL_00346 = "A_2024_00346"
REAL_00346_SPEC = spec(
    "임대동향 수익률(분기)(2013년~2016년)_오피스",
    "commercial",
    "rate",
    [["소득수익률", "%"], ["자본수익률", "%"], ["투자수익률", "%"]],
    {"QY": ["201301", "201604"], "YY": ["201300", "201600"]},
    65,
    0,
)


def real_00346_row(cycle, code, desc):
    return {
        "STATBL_ID": REAL_00346,
        "DTACYCLE_CD": cycle,
        "WRTTIME_IDTFR_ID": code,
        "WRTTIME_DESC": desc,
        "GRP_ID": None,
        "GRP_NM": None,
        "GRP_FULLNM": None,
        "CLS_ID": 500001,
        "CLS_NM": "전국",
        "CLS_FULLNM": "전국",
        "ITM_ID": 100001,
        "ITM_NM": "소득수익률",
        "ITM_FULLNM": "소득수익률",
        "UI_NM": "%",
        "DTA_VAL": c.NumberToken("1.33"),
    }


def test_source_period_codes_yearly_bare_year_strict(monkeypatch):
    assert [
        rt.source_period(cy, code)
        for cy, code in (
            ("YY", "201300"),
            ("QY", "201301"),
            ("HY", "200602"),
            ("MM", "202610"),
        )
    ] == ["2013", "201301", "200602", "202610"]
    assert (
        rt.frozen_period("YY", "2013") == "201300"
        and rt.frozen_period("QY", "201604") == "201604"
    )
    for cycle, bad in (
        ("YY", "201300"),
        ("YY", "13"),
        ("YY", "１９９９"),
        ("YY", 2013),
        ("YY", "1899"),
        ("YY", None),
        ("QY", "2013"),
        ("HY", "2006"),
        ("MM", "2026"),
        ("QY", "201305"),
        ("WK", "2013"),
    ):
        with pytest.raises(c.Invalid, match="Invalid period code"):
            rt.frozen_period(cycle, bad)
    monkeypatch.setitem(rt.TABLE_SPECS, REAL_00346, REAL_00346_SPEC)
    params = rt.data_params(REAL_00346, "YY", rt.period_codes("YY", "201300", "201600"))
    assert (params["START_WRTTIME"], params["END_WRTTIME"]) == ("2013", "2016")
    params = rt.data_params(REAL_00346, "QY", ["201301", "201302"])
    assert (params["START_WRTTIME"], params["END_WRTTIME"]) == (
        "201301",
        "201302",
    )  # journaled requests unchanged
    year, quarter = (
        real_00346_row("YY", "2013", "2013년"),
        real_00346_row("QY", "201301", "2013년 1분기"),
    )
    for row in (year, quarter):
        payload = rt.table_payload(c.DATA, 1, [row], REAL_00346)
        assert (
            c.parse_response(payload, c.DATA)[1][0]["WRTTIME_IDTFR_ID"]
            == row["WRTTIME_IDTFR_ID"]
        )  # raw kept
    assert rt.identity(year, REAL_00346, "YY", ["201300"])[3] == "201300"
    with pytest.raises(c.Invalid, match="outside requested"):
        rt.identity(year, REAL_00346, "YY", ["201400"])
    for bad in (
        year | {"WRTTIME_IDTFR_ID": "201300"},
        quarter | {"WRTTIME_IDTFR_ID": "2013"},
    ):
        with pytest.raises(c.Invalid, match="Invalid period code"):
            rt.table_payload(c.DATA, 1, [bad], REAL_00346)
    with pytest.raises(c.Invalid, match="period label"):
        rt.table_payload(c.DATA, 1, [year | {"WRTTIME_DESC": "2014년"}], REAL_00346)
    check = rt.check_unit(REAL_00346, "YY", ["201300", "201400"], True)
    assert (
        check([year, year | {"WRTTIME_IDTFR_ID": "2014", "WRTTIME_DESC": "2014년"}])
        == 2
    )
    with pytest.raises(c.Invalid, match="missing"):
        check([year])


def test_units_block_periods_per_cycle_and_plan_estimates_calls(monkeypatch, capsys):
    assert [u[0] for u in rt.units(IDX, UNIT_ROWS)] == [
        f"{IDX}-MM202509",
        f"{IDX}-MM202511",
        f"{IDX}-MM202601",
    ]
    assert [(u[1], u[2]) for u in rt.units(RATE, UNIT_ROWS)][:5] == [
        ("QY", ["202501"]),
        ("QY", ["202502"]),
        ("QY", ["202503"]),
        ("QY", ["202504"]),
        ("YY", ["202300"]),
    ]
    assert [u[0] for u in rt.units(LVL, UNIT_ROWS)][:4] == [
        f"{LVL}-HY202401",
        f"{LVL}-HY202402",
        f"{LVL}-HY202501",
        f"{LVL}-HY202502",
    ]
    assert rt.units(IDX, 5000) == [
        (f"{IDX}-MM202509", "MM", rt.period_codes("MM", "202509", "202602"))
    ]
    monkeypatch.undo()  # the frozen scope
    plan = rt.plan()
    assert (
        plan["table_count"] == 228
        and plan["units"] == 1005
        and plan["estimated_calls"] == 4951
    )
    assert rt.plan(1)["estimated_calls"] == 12796  # one period per unit, the fallback
    monkeypatch.delenv("RONE_API_KEY", raising=False)
    monkeypatch.setattr(
        stats_cli, "datetime", type("D", (), {"now": staticmethod(lambda tz: NOW)})
    )
    assert cli.main(["stats", "rone-tables-collect", "--dry-run"]) == 0
    printed = json.loads(capsys.readouterr().out)["plan"]
    assert (
        printed["estimated_calls"] == 4951
        and "KEY=***&" in printed["tables"]["A_2024_00576"]["requests"][1]
    )
    assert set(printed["held_tables"]) == {
        t for t, s in rt.all_specs().items() if s["hold"]
    }


# --- collection ---------------------------------------------------------------------------------


def test_collect_all_units_and_projects_only_known_fields(tmp_path):
    fake, result = collect(tmp_path)
    assert result == {
        "requests": expected_calls(),
        "complete": True,
        "remaining_units": 0,
    }
    assert len(fake.calls) == expected_calls() and fake.time >= expected_calls() - 1
    assert max(int(p) for *_, p in fake.unit_calls()) >= 2  # multi-page units
    raw = tmp_path / "tables"
    assert not (tmp_path / ".tables.partial").exists()
    for f in raw.iterdir():
        text = f.read_text(encoding="utf-8")
        assert KEY not in text and "MESSAGE" not in text and "STATBL_CMMT" not in text
    assert '"DTA_VAL":1.1225' in (raw / f"{RATE}-QY202502-001.json").read_text(
        encoding="utf-8"
    )
    snapshot = json.loads((raw / "snapshot.json").read_text(encoding="utf-8"))
    assert (
        snapshot["kind"] == "rone-tables"
        and list(snapshot["tables"][RATE]["units"])[-1] == f"{RATE}-YY202400"
    )


@pytest.mark.parametrize(
    "target, fault, message",
    [
        (
            (RATE, "QY", "202503"),
            lambda rows: [r | {"ITM_NM": "누계", "ITM_FULLNM": "누계"} for r in rows],
            "frozen item",
        ),
        (
            (RATE, "QY", "202503"),
            lambda rows: [r | {"UI_NM": "지수"} for r in rows],
            "frozen item",
        ),
        ((IDX, "MM", "202512"), lambda rows: [], "list_total_count|missing"),
        (
            (IDX, "MM", "202602"),
            lambda rows: [r | {"DTA_VAL": "미공표"} for r in rows],
            "Latest frozen period",
        ),
        (
            (LVL, "HY", "202402"),
            lambda rows: [r | {"WRTTIME_DESC": "2025년 하반기"} for r in rows],
            "period label",
        ),
        (
            (LVL, "MM", "202512"),
            lambda rows: [r | {"GRP_ID": None} for r in rows],
            "Invalid source ID",
        ),
        (
            (RATE, "QY", "202503"),
            lambda rows: rows[:2] + rows[:1] + rows[3:],
            "Duplicate row",
        ),
    ],
)
def test_rejected_unit_is_never_journaled_and_is_requested_again(
    tmp_path, target, fault, message
):
    fake = FakeRone()
    fake.override[target] = fault
    with pytest.raises(c.Invalid, match=message):
        collect(tmp_path, fake)
    units = journal_units(tmp_path)
    rejected = next(
        name
        for name, cycle, periods in rt.units(target[0], UNIT_ROWS)
        if cycle == target[1] and target[2] in periods
    )
    assert rejected not in units and f"{target[0]}-meta" in units
    fake.override.clear()
    before = len(fake.calls)
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    later = {
        (q["STATBL_ID"], q["DTACYCLE_CD"], q["START_WRTTIME"])
        for s, q in fake.calls[before:]
        if s == c.DATA
    }
    assert any(t == target[0] and cy == target[1] for t, cy, _ in later)
    assert (IDX, "MM", "202509") not in later  # journaled units are replayed offline


@pytest.mark.parametrize(
    "table, header",
    [
        (IDX, None),
        (IDX, "지수"),
        (IDX, "기준시점 : 2026.06.=0"),
        (RATE, "기준시점 : 2026.06.=100"),
        (LVL, "기준값=100"),
    ],
)
def test_header_must_match_the_table_kind_before_any_data(tmp_path, table, header):
    fake = FakeRone()
    fake.header[table] = header
    with pytest.raises(c.Invalid, match="basis"):
        collect(tmp_path, fake)
    assert not [q for s, q in fake.calls if s == c.DATA and q["STATBL_ID"] == table]


def test_rate_and_level_headers_without_basis_are_accepted(tmp_path):
    fake = FakeRone()
    fake.header[RATE], fake.header[LVL] = "%", "단위 : 호"
    _, result = collect(tmp_path, fake)
    assert result["complete"]


def test_metadata_must_list_each_frozen_cycle_once(tmp_path):
    fake = FakeRone()
    fake.meta_override[RATE] = lambda rows: [
        rows[0] | {"DTACYCLE_CD": "QY,YY"},
        rows[1],
    ]
    with pytest.raises(c.Invalid, match="single YY"):
        collect(tmp_path, fake)
    fake = FakeRone()
    fake.meta_override[RATE] = lambda rows: [
        rows[0] | {"DTACYCLE_CD": "QY, YY"}
    ]  # one row listing both is fine
    _, result = collect(tmp_path, fake, name="ok")
    assert result["complete"]


# --- interrupt / resume -------------------------------------------------------------------------


@pytest.mark.parametrize("kill_at", [2, 5, 12, expected_calls() - 1])
def test_kill_and_resume_is_byte_identical_and_skips_journaled_units(tmp_path, kill_at):
    collect(tmp_path, name="reference")
    fake = FakeRone()
    fake.kill_at = kill_at
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    journaled = set(journal_units(tmp_path))
    fake.kill_at, done = None, len(fake.calls)
    _, result = collect(tmp_path, fake)
    assert result["complete"] and tree(tmp_path / "tables") == tree(
        tmp_path / "reference"
    )
    fetched = {
        f"{q['STATBL_ID']}-{q['DTACYCLE_CD']}{q['START_WRTTIME']}"
        for s, q in fake.calls[done:]
        if s == c.DATA
    }
    assert not fetched & journaled
    metas = [q["STATBL_ID"] for s, q in fake.calls[done:] if s == c.META]
    assert len(metas) == len(set(metas)) <= 3


def test_budget_limited_runs_stop_cleanly_and_finish_identically(tmp_path):
    collect(tmp_path, name="reference")
    fake, runs = FakeRone(), []
    while True:
        _, result = collect(tmp_path, fake, cap=8)
        runs.append(result)
        if result["complete"]:
            break
        assert result["requests"] <= 8 and result["remaining_units"] > 0
    assert len(runs) > 3 and tree(tmp_path / "tables") == tree(tmp_path / "reference")
    pages = fake.unit_calls()
    assert len(pages) == len(set(pages))  # no unit fetched in two runs
    fake2 = FakeRone()
    collect(tmp_path, fake2, name="tiny", cap=8)
    with pytest.raises(c.Invalid, match="too small"):
        collect(tmp_path, fake2, name="tiny", cap=3)


@pytest.mark.parametrize("damage_metadata", [False, True])
def test_resume_refresh_keeps_calls_and_verification_without_unchanged_writes(
    tmp_path, monkeypatch, damage_metadata
):
    collect(tmp_path, name="reference")
    fake = FakeRone()
    fake.kill_at = (
        6  # Three metadata calls and the first two-page data unit are checkpointed.
    )
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    journal = tmp_path / ".tables.partial" / "journal.json"
    original = journal.read_bytes()
    if damage_metadata:
        (journal.parent / "pages" / f"{IDX}-meta-001.json").write_bytes(b"damaged")
    fake.kill_at = None
    fake.calls.clear()

    writes, journal_serializations, progress_serializations, replayed = [], [], [], []
    write, serialize, load_page = c.atomic_write, c.json_bytes, c.load_page

    def track_write(path, payload):
        writes.append(path.name)
        write(path, payload)

    def track_serialization(value):
        if "scope" in value:
            journal_serializations.append(len(value["units"]))
        if "request" in value and "pages" in value:
            progress_serializations.append(value["request"])
        return serialize(value)

    def track_replay(stage, name, *args):
        replayed.append(name)
        return load_page(stage, name, *args)

    monkeypatch.setattr(c, "atomic_write", track_write)
    monkeypatch.setattr(c, "json_bytes", track_serialization)
    monkeypatch.setattr(rt, "json_bytes", track_serialization)
    monkeypatch.setattr(c, "load_page", track_replay)

    with pytest.raises(c.Invalid, match="too small"):
        collect(tmp_path, fake, cap=3)
    assert [(service, q["STATBL_ID"]) for service, q in fake.calls] == [
        (c.META, table) for table in SPECS
    ]
    assert replayed == [f"{IDX}-MM202509-001.json", f"{IDX}-MM202509-002.json"]
    # Previously each live refresh wrote its page and serialized/wrote the entire journal.
    assert writes == ([f"{IDX}-meta-001.json"] if damage_metadata else [])
    assert journal_serializations == progress_serializations == []
    assert journal.read_bytes() == original

    fake.calls.clear()
    writes.clear()
    _, result = collect(tmp_path, fake)
    assert result["complete"] and tree(tmp_path / "tables") == tree(
        tmp_path / "reference"
    )
    assert result["requests"] == expected_calls() - 2
    remaining_units = sum(len(rt.units(table, UNIT_ROWS)) for table in SPECS) - 1
    assert (
        writes.count("journal.json") == len(journal_serializations) == remaining_units
    )
    assert all(f"{table}-meta-001.json" not in writes for table in SPECS)
    assert len(writes) == result["requests"] - len(SPECS) + remaining_units


def test_resume_rechecks_exact_projection_even_when_page_matches_journal_hash(tmp_path):
    fake = FakeRone()
    fake.kill_at = 6
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    journal_path = tmp_path / ".tables.partial" / "journal.json"
    journal = json.loads(journal_path.read_bytes())
    ref = journal["units"][f"{IDX}-MM202509"]["pages"][0]
    page = journal_path.parent / "pages" / ref["name"]
    original = page.read_bytes()
    altered = b" " + original
    page.write_bytes(altered)
    ref["sha256"] = sha256(altered).hexdigest()
    journal_path.write_bytes(c.json_bytes(journal))

    fake.kill_at = None
    fake.calls.clear()
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    assert fake.unit_calls()[:2] == [
        (IDX, "MM", "202509", "1"),
        (IDX, "MM", "202509", "2"),
    ]
    assert (tmp_path / "tables" / ref["name"]).read_bytes() == original


def test_projection_encodes_field_names_once_and_preserves_numeric_tokens(monkeypatch):
    rows = [
        {"label": '한글 "\n', "value": c.NumberToken("-0")},
        {"label": None, "value": c.NumberToken("1.2300e+05")},
        {"label": "%", "value": 23},
    ]
    calls = []
    encode_string = json.encoder.encode_basestring

    def track_string(value):
        calls.append(value)
        return encode_string(value)

    monkeypatch.setattr(json.encoder, "encode_basestring", track_string)
    payload = c.encode_payload(c.DATA, 3, rows, ("label", "value"), ("label",))
    assert payload.endswith(
        r'{"row":[{"label":"한글 \"\n","value":-0},{"label":null,"value":1.2300e+05},'
        '{"label":"%","value":23}]}]}\n'
    )
    assert (
        calls.count("label") == calls.count("value") == 1
    )  # Previously three per field.


def test_rebased_index_on_resume_restarts_that_table_only(tmp_path, monkeypatch):
    fake = FakeRone()
    idx_calls = 3 + sum(-(-len(p) * 3 // 4) for _, _, p in rt.units(IDX, UNIT_ROWS))
    fake.kill_at = (
        idx_calls + 3
    )  # inside the rate table, after the index table finished
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    fake.kill_at = None
    fake.header[IDX] = "기준시점 : 2027.01.=100.0"  # rebased since the interruption
    done = len(fake.calls)
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    # The index table is complete, so its definition is not re-read and the old basis stays consistent.
    assert not [
        q for s, q in fake.calls[done:] if s == c.DATA and q["STATBL_ID"] == IDX
    ]
    # Now interrupt inside the index table itself and rebase: that table restarts under the new basis.
    fake = FakeRone()
    fake.kill_at = (
        3 + 2 + 2
    )  # the first index unit is journaled, the second is interrupted
    with pytest.raises(Killed):
        collect(tmp_path, fake, name="rebase")
    assert f"{IDX}-MM202509" in journal_units(tmp_path, "rebase")
    fake.kill_at = None
    fake.header[IDX] = "기준시점 : 2027.01.=100.0"
    before = journal_units(tmp_path, "rebase")
    write = c.atomic_write

    def interrupt_metadata_commit(path, payload):
        if path.name == "journal.json":
            units = json.loads(payload)["units"]
            assert units[f"{IDX}-meta"] != before[f"{IDX}-meta"]
            assert f"{IDX}-MM202509" not in units
            raise Killed()  # New page is on disk, but its checkpoint has yet to replace the old one.
        write(path, payload)

    with monkeypatch.context() as interrupted:
        interrupted.setattr(c, "atomic_write", interrupt_metadata_commit)
        with pytest.raises(Killed):
            collect(tmp_path, fake, name="rebase")
    assert journal_units(tmp_path, "rebase") == before
    done = len(fake.calls)
    _, result = collect(tmp_path, fake, name="rebase")
    starts = sorted(
        q["START_WRTTIME"]
        for s, q in fake.calls[done:]
        if s == c.DATA and q["STATBL_ID"] == IDX and q["pIndex"] == "1"
    )
    assert result["complete"] and starts == ["202509", "202511", "202601"]
    meta = (tmp_path / "rebase" / f"{IDX}-meta-001.json").read_text(encoding="utf-8")
    assert "2027.01." in meta


def test_different_scope_on_same_directory_stops_without_calls(tmp_path, monkeypatch):
    fake = FakeRone()
    fake.kill_at = 6
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    fake.kill_at, done = None, len(fake.calls)
    with pytest.raises(c.Invalid, match="resume parameters differ"):
        collect(tmp_path, fake, unit_rows=12)
    monkeypatch.setattr(rt, "TABLE_SPECS", {IDX: SPECS[IDX]})
    with pytest.raises(c.Invalid, match="resume parameters differ"):
        collect(tmp_path, fake)
    assert len(fake.calls) == done


def test_land_journal_cannot_be_resumed_as_tables(tmp_path, land_scope):
    fake = LandFake()
    fake.kill_at = 5
    with pytest.raises(BaseException):
        land.collect(tmp_path / "x", LAND_END, fake.collector(), NOW)
    with pytest.raises(c.Invalid, match="resume parameters differ"):
        collect(tmp_path, name="x")


def test_unstable_unit_is_refetched_whole(tmp_path):
    collect(tmp_path, name="reference")
    fake = FakeRone()
    target = (LVL, "MM", "202512")
    state = {"bad": 1}
    original = fake.get

    def get(url):
        query = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
        if (query.get("STATBL_ID"), query.get("START_WRTTIME")) == (
            LVL,
            "202512",
        ) and query.get("pIndex") == "1":
            if state["bad"]:
                state["bad"] -= 1
                fake.override[target] = lambda rows: rows[:4] + rows[:1] + rows[5:]
            else:
                fake.override.pop(target, None)
        return original(url)

    fake.get = get
    _, result = collect(tmp_path, fake)
    assert result["complete"] and tree(tmp_path / "tables") == tree(
        tmp_path / "reference"
    )


# --- build / card / publication contract --------------------------------------------------------


def test_build_with_tables_keeps_weekly_bytes_and_models_kinds(tmp_path):
    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    plain, combined = tmp_path / "plain", tmp_path / "combined"
    b.build(weekly_raw, plain)
    rows, ext = b.build(weekly_raw, combined, tables_raw=tmp_path / "tables")
    b.build(weekly_raw, combined, verify=True, tables_raw=tmp_path / "tables")
    before, after = tree(plain), tree(combined)
    for table in c.TABLES:
        assert (
            after[f"data/{table}/current.parquet"]
            == before[f"data/{table}/current.parquet"]
        )
    assert not any("A_2024_009" in p for p in after)

    index = pq.read_table(combined / f"data/{IDX}/current.parquet").to_pylist()
    assert len(index) == 3 * 6 and {r["value_kind"] for r in index} == {"index"}
    first = index[0]
    assert (first["period_raw"], first["period_start"], first["cls_nm"]) == (
        "202509",
        date(2025, 9, 1),
        "전국",
    )
    assert (
        first["basis_raw"] == "기준시점 : 2026.06.=100.0"
        and first["base_period_raw"] == "2026.06."
    )
    assert first["base_value"] == Decimal("100.0") and first["grp_id"] is None
    dash = [r for r in index if r["value_raw"] == "-"]
    assert (
        len(dash) == 1
        and dash[0]["missing_reason"] == "source_dash"
        and dash[0]["value"] is None
    )

    rate = pq.read_table(combined / f"data/{RATE}/current.parquet").to_pylist()
    assert {r["dtacycle_cd"] for r in rate} == {"QY", "YY"} and len(rate) == 3 * 2 * (
        4 + 2
    )
    assert all(
        r["basis_raw"] is None and r["base_value"] is None and r["unit_raw"] == "%"
        for r in rate
    )
    quarter = [r for r in rate if r["period_raw"] == "202503"][0]
    assert (
        quarter["period_start"] == date(2025, 7, 1)
        and quarter["period_desc_raw"] == "2025년 3분기"
    )
    year = [r for r in rate if r["dtacycle_cd"] == "YY"][0]
    assert year["period_start"] == date(2023, 1, 1) and year["period_raw"] == "2023"
    assert {r["period_raw"] for r in rate if r["dtacycle_cd"] == "YY"} == {
        "2023",
        "2024",
    }
    assert {r["itm_nm"] for r in rate} == {"소득수익률", "자본수익률", "투자수익률"}

    level = pq.read_table(combined / f"data/{LVL}/current.parquet").to_pylist()
    assert {r["unit_raw"] for r in level} == {"동(호)수", "천㎡"} and {
        r["grp_nm"] for r in level
    } == {"전국", "서울"}
    half = [r for r in level if r["period_raw"] == "202402"][0]
    assert half["period_start"] == date(2024, 7, 1) and half["value_kind"] == "level"

    tables = json.loads((combined / "metadata/tables.json").read_text(encoding="utf-8"))
    assert tables["schema_version"] == b.SCHEMA_TABLES == "rone-stats/3"
    assert tables["tables"][RATE]["basis_raw"] is None and tables["tables"][IDX][
        "basis_raw"
    ] == {"MM": "기준시점 : 2026.06.=100.0"}
    assert (
        tables["tables"][LVL]["grp_count"] == 2
        and tables["tables"][RATE]["cycles"]["QY"]["period_count"] == 4
    )
    manifest = json.loads(
        (combined / "manifests/release.json").read_text(encoding="utf-8")
    )
    assert (
        manifest["schema_version"] == "rone-stats/3"
        and manifest["rows"] == rows
        and "land" not in manifest["snapshots"]
    )
    assert (
        manifest["release_id"]
        == f"{manifest['snapshots']['weekly']}+{manifest['snapshots']['tables']}"
    )

    readme = (combined / "README.md").read_text(encoding="utf-8")
    meta = DatasetCard(readme).data
    assert meta.license == "agpl-3.0"
    assert [x["config_name"] for x in meta.configs] == [
        "sale",
        "jeonse",
        IDX.lower(),
        LVL.lower(),
        RATE.lower(),
    ]
    for phrase in (
        "가격지수·동향·거래량",
        "이 표들은 토지 지가변동률이 아니다",
        "value_kind",
        "나뉜 표는 잇지 않는다",
        "같은 표·같은 기준판 안에서",
        "`YYYYQQ`",
        "KAPANET-DEV",
        UNOFFICIAL_KO,
        UNOFFICIAL_EN,
        "## 네 데이터 비교",
        "지가변동률이 아니므로 시점수정에 대체 금지",
        f"{SOURCE}{RATE}.do",
        "기준시점 : 2026.06.=100.0",
        "R-ONE 서비스이용약관",
    ):
        assert phrase in readme, phrase
    assert "KAPA의" not in readme and "pacappkor" not in readme
    # Yearly codes are bare years in T editions (column table and reading notes); never YYYY00.
    assert (
        "반기 `YYYYHH`, 연 `YYYY`)" in readme
        and "연 `YYYY`(원 응답의 4자리 연도)" in readme
    )
    assert "YYYY00" not in readme
    assert readme.count("저작자·출처: 한국부동산원") == 2 + 3


def test_build_with_land_and_tables_keeps_land_bytes(tmp_path, land_scope):
    weekly_raw = weekly(tmp_path)
    land.collect(tmp_path / "land", LAND_END, LandFake().collector(), NOW)
    collect(tmp_path)
    with_land, everything = tmp_path / "with-land", tmp_path / "all"
    b.build(weekly_raw, with_land, land_raw=tmp_path / "land")
    b.build(
        weekly_raw,
        everything,
        land_raw=tmp_path / "land",
        tables_raw=tmp_path / "tables",
    )
    b.build(
        weekly_raw,
        everything,
        verify=True,
        land_raw=tmp_path / "land",
        tables_raw=tmp_path / "tables",
    )
    before, after = tree(with_land), tree(everything)
    for table in (*c.TABLES, *land.LAND_TABLES):
        assert (
            after[f"data/{table}/current.parquet"]
            == before[f"data/{table}/current.parquet"]
        )
    readme = after["README.md"].decode("utf-8")
    assert (
        "## 다섯 데이터 비교" in readme
        and "월간 지가변동률" in readme
        and "이름이 빈 분류" in readme
    )
    assert DatasetCard(readme).data.configs[2]["config_name"] == "land_region"
    manifest = json.loads(after["manifests/release.json"])
    assert (
        set(manifest["snapshots"]) == {"weekly", "land", "tables"}
        and manifest["release_id"].count("+") == 2
    )
    # Releases without the new tables keep their previous schema and card.
    assert (
        json.loads(before["manifests/release.json"])["schema_version"] == b.SCHEMA_LAND
    )


@pytest.mark.parametrize("with_land", [False, True])
def test_pinned_card_commit_and_recovery_for_schema_3(tmp_path, with_land, land_scope):
    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    land_raw = None
    if with_land:
        land_raw = tmp_path / "land"
        land.collect(land_raw, LAND_END, LandFake().collector(), NOW)
    plain, pinned = tmp_path / "plain", tmp_path / "pinned"
    sha = "d" * 40
    b.build(weekly_raw, plain, land_raw=land_raw, tables_raw=tmp_path / "tables")
    b.build(
        weekly_raw,
        pinned,
        card_data_revision=sha,
        land_raw=land_raw,
        tables_raw=tmp_path / "tables",
    )
    b.build(
        weekly_raw,
        pinned,
        verify=True,
        card_data_revision=sha,
        land_raw=land_raw,
        tables_raw=tmp_path / "tables",
    )
    changed = {k for k, v in tree(plain).items() if tree(pinned)[k] != v}
    assert changed == {"README.md", "manifests/release.json"}

    def commit(repo, files, *, parent_commit):
        assert parent_commit == sha and set(files) == {
            "README.md",
            "manifests/release.json",
        }
        assert files == {rel: (pinned / rel).read_bytes() for rel in files}
        return "e" * 40

    assert (
        card_commit.finish_card_commit(
            card_commit.RONE,
            sha,
            read_at=lambda r, v, p: (plain / p).read_bytes(),
            commit=commit,
        )
        == "e" * 40
    )


def test_v2_multi_table_request_page_digest_tampering_is_rejected(tmp_path):
    _, result = collect(tmp_path)
    assert result["complete"]
    raw = tmp_path / "tables"
    assert list(rt.iter_units(rt.load(raw), RATE))

    index = raw / "snapshot.json"
    snapshot = json.loads(index.read_bytes())
    assert snapshot["schema_version"] == 2
    unit = f"{RATE}-QY202502"
    page = snapshot["requests"][unit]["pages"][0]
    ref = snapshot["tables"][RATE]["units"][unit][0]
    assert (
        page["sha256"]
        == ref["sha256"]
        == sha256((raw / ref["name"]).read_bytes()).hexdigest()
    )
    page["sha256"] = "0" * 64
    index.write_bytes(c.json_bytes(snapshot))

    with pytest.raises(c.Invalid, match="request evidence disagrees"):
        list(rt.iter_units(rt.load(raw), RATE))


def test_tampered_extra_or_held_snapshot_files_are_rejected(tmp_path):
    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    page = tmp_path / "tables" / f"{RATE}-QY202502-001.json"
    assert b"2.0225" in page.read_bytes()
    page.write_bytes(page.read_bytes().replace(b"2.0225", b"2.0325"))
    with pytest.raises(c.Invalid, match="digest"):
        b.build(weekly_raw, tmp_path / "out", tables_raw=tmp_path / "tables")
    assert not (tmp_path / "out").exists()
    collect(tmp_path, name="t2")
    (tmp_path / "t2" / "extra.json").write_text("{}", encoding="utf-8")
    with pytest.raises(c.Invalid, match="Unexpected files"):
        rt.load(tmp_path / "t2")


def test_compare_reports_revisions(tmp_path):
    collect(tmp_path, name="old")
    fake = FakeRone()
    fake.override[(RATE, "QY", "202502")] = lambda rows: [
        r | {"DTA_VAL": number("9.9")}
        if (r["CLS_ID"], r["ITM_ID"]) == (60002, 100003)
        else r
        for r in rows
    ]
    collect(tmp_path, fake, name="new")
    changes = rt.compare(tmp_path / "old", tmp_path / "new")
    assert changes["revised_count"] == 1
    assert changes["revised_keys"] == [[RATE, "QY", "202502", "100003", None, "60002"]]
    assert changes["entered_rows"] == changes["expired_rows"] == 0


def test_null_labels_are_filled_from_the_classification_list(tmp_path):
    weekly_raw = weekly(tmp_path)
    fake = FakeRone()

    def extra(rows):
        return rows + [
            r | {"GRP_ID": code, "GRP_NM": None, "GRP_FULLNM": None}
            for code in (80099, 80100)
            for r in rows
            if r["GRP_ID"] == 80002
        ]

    fake.override[(LVL, "MM", "202602")] = extra
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    assert [q for s, q in fake.calls if s == "classes"] == [
        {"statblId": LVL, "itmTag": "G"},
        {"statblId": LVL, "itmTag": "C"},
    ]
    b.build(weekly_raw, tmp_path / "out", tables_raw=tmp_path / "tables")
    level = pq.read_table(tmp_path / f"out/data/{LVL}/current.parquet").to_pylist()
    sources = {
        (r["grp_id"], r["grp_label_source"], r["grp_nm"])
        for r in level
        if r["grp_label_source"] != "source"
    }
    assert sources == {
        ("80099", "classification_list", "신설시"),
        ("80100", "unresolved", None),
    }
    meta = json.loads(
        (tmp_path / "out/metadata/tables.json").read_text(encoding="utf-8")
    )["tables"][LVL]
    assert (
        meta["labels_from_classification_list"] == 4 and meta["labels_unresolved"] == 4
    )


def test_cli_collect_build_verify_offline(tmp_path, monkeypatch):
    weekly_raw = weekly(tmp_path)
    fake = FakeRone()
    monkeypatch.setenv("RONE_API_KEY", KEY)
    monkeypatch.setattr(
        stats_cli, "datetime", type("D", (), {"now": staticmethod(lambda tz: NOW)})
    )
    real = c.Collector
    monkeypatch.setattr(
        c,
        "Collector",
        lambda secret, cap, **kw: real(
            secret,
            cap,
            fake.get,
            clock=lambda: fake.time,
            pause=fake.pause,
            post=fake.post,
            **kw,
        ),
    )
    out = io.StringIO()
    args = [
        "stats",
        "rone-tables-collect",
        "--unit-rows",
        str(UNIT_ROWS),
        "--raw-dir",
        str(tmp_path / "tables"),
    ]
    with redirect_stdout(out):
        assert cli.main([*args, "--max-calls", "10"]) == 0
    first = json.loads(out.getvalue())
    assert first["complete"] is False and first["requests"] <= 10
    out = io.StringIO()
    with redirect_stdout(out):
        assert cli.main([*args, "--max-calls", "10000"]) == 0
        assert (
            cli.main(
                [
                    "stats",
                    "rone-build",
                    "--raw-dir",
                    str(weekly_raw),
                    "--tables-raw-dir",
                    str(tmp_path / "tables"),
                    "--output-dir",
                    str(tmp_path / "out"),
                ]
            )
            == 0
        )
        assert (
            cli.main(
                [
                    "stats",
                    "rone-verify",
                    "--raw-dir",
                    str(weekly_raw),
                    "--tables-raw-dir",
                    str(tmp_path / "tables"),
                    "--output-dir",
                    str(tmp_path / "out"),
                    "--previous-tables-raw-dir",
                    str(tmp_path / "tables"),
                ]
            )
            == 0
        )
    lines = [json.loads(x) for x in out.getvalue().splitlines()]
    assert lines[0]["complete"] is True and KEY not in out.getvalue()
    assert lines[2]["tables_changes"]["revised_count"] == 0
    with redirect_stdout(io.StringIO()):
        assert (
            cli.main(
                [
                    "stats",
                    "rone-verify",
                    "--raw-dir",
                    str(weekly_raw),
                    "--output-dir",
                    str(tmp_path / "out"),
                    "--previous-tables-raw-dir",
                    str(tmp_path / "tables"),
                ]
            )
            == 1
        )
    sha = sha256((tmp_path / "out/README.md").read_bytes()).hexdigest()
    assert sha in (tmp_path / "out/manifests/release.json").read_text(encoding="utf-8")


# --- reviewed header exceptions (real RPSTUI_NM survey of 2026-12-14) ----------------------------

RATE_BASIS_HEADER = "기준월 : 2012.06.=100"  # 지역별/규모별 전월세 전환율 (unit %)
OFFICETEL_INDEX_HEADER = "기준월 : 2023.12.=100"  # 오피스텔 지수 tables


def test_reviewed_allowlists_match_the_survey_and_the_frozen_kinds(monkeypatch):
    monkeypatch.undo()
    specs = rt.all_specs()
    assert len(rt.RATE_WITH_BASIS_HEADER) == 11 and len(rt.INDEX_WITHOUT_HEADER) == 3
    assert all(
        specs[t]["kind"] == "rate" and not specs[t]["hold"]
        for t in rt.RATE_WITH_BASIS_HEADER
    )
    assert all(
        specs[t]["kind"] == "index" and not specs[t]["hold"]
        for t in rt.INDEX_WITHOUT_HEADER
    )
    assert rt.basis(OFFICETEL_INDEX_HEADER) == ("2023.12.", "100")
    assert rt.basis("기준시점 : 2026.06.=100.0") == ("2026.06.", "100.0")
    for table in rt.RATE_WITH_BASIS_HEADER:
        rt.check_header(RATE_BASIS_HEADER, "rate", table)
    for table in rt.INDEX_WITHOUT_HEADER:
        rt.check_header(None, "index", table)
    # Not allowlisted: still stop.
    with pytest.raises(c.Invalid, match="index basis header"):
        rt.check_header(RATE_BASIS_HEADER, "rate", "A_2024_00346")
    with pytest.raises(c.Invalid, match="basis"):
        rt.check_header(None, "index", "A_2024_00045")
    # An allowlisted rate table still needs a parseable basis-like header, not arbitrary text with "=".
    with pytest.raises(c.Invalid, match="basis"):
        rt.check_header("a=b", "rate", "A_2024_00155")


def test_rate_table_with_reviewed_basis_header_stays_a_rate(tmp_path, monkeypatch):
    fake = FakeRone()
    fake.header[RATE] = RATE_BASIS_HEADER
    with pytest.raises(c.Invalid, match="index basis header"):
        collect(tmp_path, fake, name="stop")
    assert not [q for s, q in fake.calls if s == c.DATA and q["STATBL_ID"] == RATE]
    monkeypatch.setattr(rt, "RATE_WITH_BASIS_HEADER", frozenset({RATE}))
    weekly_raw = weekly(tmp_path)
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    b.build(weekly_raw, tmp_path / "out", tables_raw=tmp_path / "tables")
    b.build(weekly_raw, tmp_path / "out", verify=True, tables_raw=tmp_path / "tables")
    rate = pq.read_table(tmp_path / f"out/data/{RATE}/current.parquet").to_pylist()
    assert all(
        r["value_kind"] == "rate"
        and r["basis_raw"] is None
        and r["base_period_raw"] is None
        and r["base_value"] is None
        for r in rate
    )
    tables = json.loads(
        (tmp_path / "out/metadata/tables.json").read_text(encoding="utf-8")
    )["tables"]
    assert tables[RATE]["header_conflict"] is True and tables[RATE]["basis_raw"] is None
    assert tables[RATE]["source_header_raw"] == {
        "QY": RATE_BASIS_HEADER,
        "YY": RATE_BASIS_HEADER,
    }
    assert "header_conflict" not in tables[IDX] and "basis_missing" not in tables[IDX]
    readme = (tmp_path / "out/README.md").read_text(encoding="utf-8")
    assert (
        f"`{RATE.lower()}`: 원표 머리말에 지수 기준이 표기되어 있으나(`{RATE_BASIS_HEADER}`) "
        "항목 단위가 %여서 비율로 취급한다."
    ) in readme
    assert (
        "## 무결성 확인(해시)" in readme
    )  # the enriched edition keeps the per-table header notes
    old = edition3_still_verifies(
        tmp_path / "out",
        lambda: b.build(
            weekly_raw, tmp_path / "out", verify=True, tables_raw=tmp_path / "tables"
        ),
    )
    assert (
        "항목 단위가 %여서 비율로 취급한다." in old
        and "## 무결성 확인(해시)" not in old
    )


def test_index_table_without_header_only_when_reviewed(tmp_path, monkeypatch):
    fake = FakeRone()
    fake.header[IDX] = None
    with pytest.raises(c.Invalid, match="basis"):
        collect(tmp_path, fake, name="stop")
    monkeypatch.setattr(rt, "INDEX_WITHOUT_HEADER", frozenset({IDX}))
    weekly_raw = weekly(tmp_path)
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    b.build(weekly_raw, tmp_path / "out", tables_raw=tmp_path / "tables")
    index = pq.read_table(tmp_path / f"out/data/{IDX}/current.parquet").to_pylist()
    assert all(
        r["value_kind"] == "index"
        and r["basis_raw"] is None
        and r["base_value"] is None
        for r in index
    )
    meta = json.loads(
        (tmp_path / "out/metadata/tables.json").read_text(encoding="utf-8")
    )["tables"][IDX]
    assert meta["basis_missing"] is True and meta["basis_raw"] == {"MM": None}
    readme = (tmp_path / "out/README.md").read_text(encoding="utf-8")
    assert (
        "원표 머리말 없음(기준 미표기)" in readme
        and "같은 표·같은 계열 안에서 지수의 비율로만 비교" in readme
    )
    assert "## 무결성 확인(해시)" in readme
    old = edition3_still_verifies(
        tmp_path / "out",
        lambda: b.build(
            weekly_raw, tmp_path / "out", verify=True, tables_raw=tmp_path / "tables"
        ),
    )
    assert "원표 머리말 없음(기준 미표기)" in old and "## 무결성 확인(해시)" not in old


def test_officetel_style_index_header_fills_the_basis(tmp_path):
    weekly_raw = weekly(tmp_path)
    fake = FakeRone()
    fake.header[IDX] = OFFICETEL_INDEX_HEADER
    collect(tmp_path, fake)
    b.build(weekly_raw, tmp_path / "out", tables_raw=tmp_path / "tables")
    first = pq.read_table(tmp_path / f"out/data/{IDX}/current.parquet").to_pylist()[0]
    assert (first["basis_raw"], first["base_period_raw"], first["base_value"]) == (
        OFFICETEL_INDEX_HEADER,
        "2023.12.",
        Decimal("100"),
    )
    readme = (tmp_path / "out/README.md").read_text(encoding="utf-8")
    assert "원표 머리말과 항목 단위가 맞지 않는 표" not in readme


def test_new_tables_builds_are_enriched_and_edition_3_still_verifies_and_recovers(
    tmp_path,
):
    from test_stats_rone_land import swap_card

    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    out = tmp_path / "out"
    b.build(weekly_raw, out, tables_raw=tmp_path / "tables")
    readme = (out / "README.md").read_text(encoding="utf-8")
    assert DatasetCard(readme).data.tags == [
        "real-estate",
        "korea",
        "appraisal",
        "statistics",
    ]
    for phrase in (
        "## 대상과 용도",
        "## 무결성 확인(해시)",
        "## 인용",
        "## 이름이 확인되지 않은 분류 다루기",
        "가격지수·동향·거래량 표 합계",
        "| `value_kind` | string | 가격지수·동향·거래량 |",
        "## 갱신 주기와 다음 판",
    ):
        assert phrase in readme, phrase
    assert "land_zoning" not in readme and "daily-20261130-2021" not in readme

    pinned_card = swap_card(out, edition3_card)
    b.build(weekly_raw, out, verify=True, tables_raw=tmp_path / "tables")
    sha, committed = "d" * 40, {}

    def commit(repo, files, *, parent_commit):
        committed.update(files)
        return "e" * 40

    card_commit.finish_card_commit(
        card_commit.RONE,
        sha,
        read_at=lambda r, v, p: (out / p).read_bytes(),
        commit=commit,
    )
    assert committed["README.md"] == pinned_card(sha)


def edition3_card(tables, release_id, weeks, revision):
    return b.card(
        {t: tables[t] for t in c.TABLES},
        release_id,
        weeks,
        "parquet",
        revision,
        tables_more={t: v for t, v in tables.items() if t not in c.TABLES},
        **b.TABLES_CARD_EDITIONS[-1],
    )


def edition3_still_verifies(out, verify):
    """Swap in the pre-enrichment edition-3 card; verify must still accept it. Returns that card's text."""
    from test_stats_rone_land import swap_card

    swap_card(out, edition3_card)
    verify()
    return (out / "README.md").read_text(encoding="utf-8")


# Built by origin/main 3360199 (before curated names) with the labelled land fixture.
OLD_SCHEMA_3_TREE = {
    "README.md": None,  # checked through the manifest digest below
    "metadata/tables.json": "5f39a1ebc980aa21bca64aae561f7f21dca70663f8639b3588a2625fcb64e361",
    "manifests/release.json": "9a03f89ecb0df592670a85bb8ffd4f45a9b69691bc57ac0d895846d926bc4690",
    "data/A_2024_00903/current.parquet": "dd8e2a03d58f60ed9403a44d8b328b33ad24c36a8841f4f4bb182f02b4f2e564",
    "data/T_TEST_RATE/current.parquet": "b6047003dceec608ff18cc430d9bb2b87268602ac5d8a6d5431f3cd33def4784",
}


def test_schema_3_builds_before_curated_names_stay_byte_identical_and_verify(
    tmp_path, monkeypatch, land_scope
):
    from test_stats_rone_land import labelled_fake

    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    land.collect(tmp_path / "land", LAND_END, labelled_fake().collector(), NOW)
    weekly_raw = legacy_snapshot(weekly_raw)
    land_raw = legacy_snapshot(tmp_path / "land")
    tables_raw = legacy_snapshot(tmp_path / "tables")
    old, new = tmp_path / "old", tmp_path / "new"
    with monkeypatch.context() as patch:
        patch.setattr(b, "TABLES_CARD_EDITIONS", b.TABLES_CARD_EDITIONS[3:])
        b.build(weekly_raw, old, land_raw=land_raw, tables_raw=tables_raw)
    before = tree(old)
    assert {
        k: sha256(before[k]).hexdigest()
        for k in OLD_SCHEMA_3_TREE
        if OLD_SCHEMA_3_TREE[k]
    } == {k: v for k, v in OLD_SCHEMA_3_TREE.items() if v}
    b.build(
        weekly_raw,
        old,
        verify=True,
        land_raw=land_raw,
        tables_raw=tables_raw,
    )
    b.build(weekly_raw, new, land_raw=land_raw, tables_raw=tables_raw)
    b.build(
        weekly_raw,
        new,
        verify=True,
        land_raw=land_raw,
        tables_raw=tables_raw,
    )
    after = tree(new)
    assert {k for k in after if after[k] != before[k]} == {
        "README.md",
        "manifests/release.json",
        "metadata/tables.json",
        "data/A_2024_00903/current.parquet",
    }
    assert (
        json.loads(after["manifests/release.json"])["schema_version"]
        == b.SCHEMA_TABLES
        == "rone-stats/3"
    )
    readme = after["README.md"].decode("utf-8")
    assert "## 추정 이름(`curated_inference`)" in readme and "추정 이름 2건" in readme
    region = pq.read_table(new / "data/A_2024_00903/current.parquet").to_pylist()
    assert {r["cls_label_source"] for r in region if r["cls_id"] == "510287"} == {
        "curated_inference"
    }
    # The price/volume tables never take curated names (their IDs are per table).
    meta = json.loads(after["metadata/tables.json"])["tables"]
    assert all(
        "labels_curated_inference" not in meta[t] for t in rt.TABLE_SPECS if t in meta
    )


def test_schema_3_without_land_changes_only_card_and_digest(tmp_path, monkeypatch):
    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    old, new = tmp_path / "old", tmp_path / "new"
    with monkeypatch.context() as patch:
        patch.setattr(b, "TABLES_CARD_EDITIONS", b.TABLES_CARD_EDITIONS[2:])
        b.build(weekly_raw, old, tables_raw=tmp_path / "tables")
    b.build(weekly_raw, new, tables_raw=tmp_path / "tables")
    before, after = tree(old), tree(new)
    assert {path for path in after if after[path] != before[path]} == {
        "README.md",
        "manifests/release.json",
    }
    b.build(weekly_raw, old, verify=True, tables_raw=tmp_path / "tables")
    assert "curated_inference" not in (new / "README.md").read_text(encoding="utf-8")


def test_replay_rejects_wrong_period_and_missing_item_unit():
    rows = FakeRone().period_rows(IDX, "MM", "202510")
    check = rt.check_unit(IDX, "MM", ["202510"], False)
    check(rows)
    for change, message in [
        ({"WRTTIME_DESC": label("MM", "202511")}, "period label"),
        ({"ITM_NM": None, "UI_NM": None}, "Item or unit"),
    ]:
        with pytest.raises(ValueError, match=message):
            check([rows[0] | change, *rows[1:]])


def test_split_national_group():
    table = next(t for t, spec in land.LAND_TABLES.items() if spec["axis"] == "GRP")
    rows = LandFake().rows(table, LAND_END)
    national = [r for r in rows if land.nationwide(r, table)]
    national[0]["GRP_ID"] = 99999
    with pytest.raises(ValueError, match="Multiple nationwide"):
        land.check_period(table, LAND_END, False)(rows)
