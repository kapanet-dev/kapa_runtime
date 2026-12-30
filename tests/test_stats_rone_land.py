# SPDX-License-Identifier: AGPL-3.0-only
"""Offline tests for the monthly R-ONE land price change rates (지가변동률). No network.

The fake API follows the R-ONE envelope and field names of SttsApiTbl/SttsApiTblData and the
axes of the frozen targets (regional table: classifications only; zoning/use tables: region
groups x classes), with float DTA_VAL tokens, multi-cycle metadata rows and echoed messages.
"""

from __future__ import annotations

from contextlib import redirect_stdout
from datetime import date
from decimal import Decimal
import io
import json
from pathlib import Path
from shutil import copytree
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

from test_stats_rone import KEY, NOW, END as END_WEEK, FixtureTransport

REGION, ZONING, USE = land.LAND_TABLES
START, END = "202511", "202602"  # Crosses a year boundary.
MONTHS = ["202511", "202512", "202601", "202602"]


class Killed(BaseException):
    pass


def tree(root: Path) -> dict[str, bytes]:
    return {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


@pytest.fixture(autouse=True)
def small_scope(monkeypatch):
    monkeypatch.setattr(land, "START_MONTH", START)
    monkeypatch.setattr(land, "PAGE_SIZE", 3)  # Force multi-page table-months.


def number(text):
    return f"__NUM:{text}__"


def envelope(service, rows, count=None, message="정상 처리되었습니다."):
    text = json.dumps(
        {
            service: [
                {
                    "head": [
                        {"list_total_count": len(rows) if count is None else count},
                        {"RESULT": {"CODE": "INFO-000", "MESSAGE": message}},
                    ]
                },
                {"row": rows},
            ]
        },
        ensure_ascii=False,
    )
    while "__NUM:" in text:
        head, rest = text.split('"__NUM:', 1)
        token, tail = rest.split('__"', 1)
        text = head + token + tail
    return text


REGIONS = [
    (500001, "전국", "전국"),
    (500002, "수도권", "수도권"),
    (500007, "서울", "서울"),
    (500008, "종로구", "서울>종로구"),
    (500009, "청운동", "서울>종로구>청운동"),
]
GROUPS = [
    (900001, "전국", "전국"),
    (900007, "서울", "서울"),
    (900008, "종로구", "서울>종로구"),
]
CLASSES = {
    ZONING: [(500001, "주거지역"), (500002, "상업지역")],
    USE: [(500001, "주거용"), (500004, "전")],
}


class FakeRone:
    """Synthetic R-ONE: pagination by pIndex/pSize, rows in server order, faults injectable."""

    def __init__(self):
        self.calls = []
        self.time = 0.0
        self.header = {REGION: "지수", ZONING: "%", USE: None}
        self.override = {}  # (table, period) -> callable(rows) -> rows
        self.kill_at = None
        # Classification lists (statEasyItmJson) per (table, tag): [(datano, name, full name)].
        self.classes = {
            (REGION, "C"): [(c, n, f) for c, n, f in REGIONS]
            + [(510288, "신설동", "서울>종로구>신설동")],
            (ZONING, "G"): [(g, n, f) for g, n, f in GROUPS]
            + [(900099, "신설시", "경기>신설시")],
            (ZONING, "C"): [(c, n, n) for c, n in CLASSES[ZONING]],
            (USE, "G"): [(g, n, f) for g, n, f in GROUPS],
            (USE, "C"): [(c, n, n) for c, n in CLASSES[USE]],
        }

    def meta(self, table):
        spec = land.LAND_TABLES[table]
        base = dict(
            STATBL_ID=table,
            STATBL_NM=spec["name"],
            STAT_ID="S227720243",
            TOP_ORG_NM="한국부동산원",
            OPEN_STATE="Y",
            RPSTUI_NM=self.header[table],
            STATBL_CMMT="note",
            DATA_START_YY="2005",
        )
        return [base | {"DTACYCLE_CD": "QY"}, base | {"DTACYCLE_CD": "MM"}]

    def rows(self, table, period):
        spec = land.LAND_TABLES[table]
        label = (
            f"{period[:4]}년 {period[4:]}월"
            if table == REGION
            else f"{period[:4]}-{period[4:]}"
        )
        common = dict(
            STATBL_ID=table,
            DTACYCLE_CD="MM",
            WRTTIME_IDTFR_ID=period,
            WRTTIME_DESC=label,
            ITM_ID=int(spec["item_id"]),
            ITM_NM=spec["item_name"],
            ITM_FULLNM=spec["item_name"],
            UI_NM="%",
        )
        out = []
        if table == REGION:
            for n, (cls, name, full) in enumerate(REGIONS):
                value = (
                    number(f"0.{n}{period[-1]}123456789012345")
                    if n
                    else number("0.125")
                )
                if (period, cls) == (MONTHS[0], 500009):
                    value = "-"
                out.append(
                    common
                    | dict(
                        GRP_ID=None,
                        GRP_NM=None,
                        GRP_FULLNM=None,
                        CLS_ID=cls,
                        CLS_NM=name,
                        CLS_FULLNM=full,
                        DTA_VAL=value,
                    )
                )
        else:
            for grp, gname, gfull in GROUPS:
                for cls, cname in CLASSES[table]:
                    value = (
                        number("-0.031")
                        if grp == 900008
                        else 0
                        if cls == 500004
                        else number("1.5E-2")
                    )
                    if (period, grp, cls) == (MONTHS[0], 900008, 500004):
                        value = None
                    out.append(
                        common
                        | dict(
                            GRP_ID=grp,
                            GRP_NM=gname,
                            GRP_FULLNM=gfull,
                            CLS_ID=cls,
                            CLS_NM=cname,
                            CLS_FULLNM=cname,
                            DTA_VAL=value,
                        )
                    )
        out.reverse()  # The nationwide rows arrive on a later page.
        if (table, period) in self.override:
            out = self.override[(table, period)](out)
        return out

    def get(self, url):
        if self.kill_at is not None and len(self.calls) + 1 == self.kill_at:
            self.calls.append(("killed", url))
            raise Killed()
        parsed = urlsplit(url)
        query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        assert query.pop("KEY") == KEY and query["Type"] == "json"
        service = parsed.path.rsplit("/", 1)[-1].split(".")[0]
        self.calls.append((service, query))
        table = query["STATBL_ID"]
        if service == c.META:
            return envelope(service, self.meta(table), message=f"echo {KEY}")
        assert query["DTACYCLE_CD"] == "MM" and query["ITM_ID"] == "100001"
        assert query["START_WRTTIME"] == query["END_WRTTIME"]
        rows = self.rows(table, query["START_WRTTIME"])
        size, index = int(query["pSize"]), int(query["pIndex"])
        return envelope(service, rows[(index - 1) * size : index * size], len(rows))

    def post(self, url, form):
        if self.kill_at is not None and len(self.calls) + 1 == self.kill_at:
            self.calls.append(("killed", url))
            raise Killed()
        assert (
            url == land.CLASSIFICATION_LIST
            and "KEY" not in form
            and set(form) == {"statblId", "itmTag"}
        )
        self.calls.append(("classes", dict(form)))
        table, tag = form["statblId"], form["itmTag"]
        rows = [
            dict(
                statblId=table,
                itmTag=tag,
                datano=code,
                itmId=7,
                viewItmNm=name,
                viewItmFullnm=full,
            )
            for code, name, full in self.classes[(table, tag)]
        ]
        return json.dumps({"data": rows, "echo": KEY}, ensure_ascii=False)

    def pause(self, amount):
        self.time += amount

    def collector(self, cap=land.MAX_CALLS):
        return c.Collector(
            Secret(KEY),
            cap,
            self.get,
            clock=lambda: self.time,
            pause=self.pause,
            cap_bounds=(land.MIN_CALLS, land.MAX_CALLS),
            post=self.post,
        )

    def data_calls(self):
        return [
            (q["STATBL_ID"], q["START_WRTTIME"], q["pIndex"])
            for s, q in self.calls
            if s == c.DATA
        ]


def pages_for(table):
    n = len(REGIONS) if table == REGION else len(GROUPS) * len(CLASSES[table])
    return -(-n // 3)


TOTAL_CALLS = 3 + sum(pages_for(t) * len(MONTHS) for t in land.LAND_TABLES)


def collect(work, fake=None, name="land", **kwargs):
    fake = fake or FakeRone()
    return fake, land.collect(work / name, END, fake.collector(**kwargs), NOW)


def weekly(work):
    raw = work / "weekly"
    c.collect(raw, END_WEEK, FixtureTransport().collector(), NOW)
    return raw


def legacy_snapshot(raw):
    """Copy the collected pages and restore the historical v1 index bytes."""
    legacy = raw.with_name(f"{raw.name}-v1")
    copytree(raw, legacy)
    index = legacy / "snapshot.json"
    snapshot = json.loads(index.read_bytes())
    assert snapshot["schema_version"] == 2
    del snapshot["requests"]
    snapshot["schema_version"] = 1
    index.write_bytes(c.json_bytes(snapshot))
    return legacy


# --- months ---------------------------------------------------------------------------------


def test_month_window_and_end_eligibility():
    assert land.month_window("202511", "202602") == MONTHS
    assert (
        land.month_window("200501", "202610")[0] == "200501"
        and len(land.month_window("200501", "202610")) == 262
    )
    for bad in ("202613", "202600", "20261", "2026-1"):
        with pytest.raises(c.Invalid):
            land.month_window(START, bad)
    with pytest.raises(c.Invalid, match="precedes"):
        land.month_window("202602", "202601")
    # NOW is 2026-12-06 (KST): November has ended, December has not.
    assert land.validate_end_month("202611", NOW)[-1] == "202611"
    with pytest.raises(c.Invalid, match="not ended"):
        land.validate_end_month("202612", NOW)
    assert land.month_label_matches(
        "2026년 01월", "202601"
    ) and land.month_label_matches("2026-01-15", "202601")
    assert not land.month_label_matches("2026-02", "202601")


# --- collection -----------------------------------------------------------------------------


def test_collect_pages_all_months_and_projects_only_known_fields(tmp_path):
    fake, result = collect(tmp_path)
    assert result == {"requests": TOTAL_CALLS, "complete": True, "remaining_units": 0}
    assert len(fake.calls) == TOTAL_CALLS
    assert max(int(p) for _, _, p in fake.data_calls()) == 2  # multi-page months
    assert fake.time >= TOTAL_CALLS - 1  # at least one second between sequential calls
    raw = tmp_path / "land"
    assert not (tmp_path / ".land.partial").exists()
    for f in raw.iterdir():
        text = f.read_text(encoding="utf-8")
        assert KEY not in text and "MESSAGE" not in text and "STATBL_CMMT" not in text
    page = (raw / f"{REGION}-m{MONTHS[1]}-001.json").read_text(encoding="utf-8")
    assert (
        '"DTA_VAL":0.42123456789012345' in page
    )  # original number spelling, not a float round-trip
    snapshot = json.loads((raw / "snapshot.json").read_text(encoding="utf-8"))
    assert (
        snapshot["kind"] == "rone-land-monthly"
        and list(snapshot["tables"][ZONING]["periods"]) == MONTHS
    )


def test_dry_run_plan_needs_no_key(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("RONE_API_KEY", raising=False)
    monkeypatch.setattr(
        stats_cli, "datetime", type("D", (), {"now": staticmethod(lambda tz: NOW)})
    )
    assert (
        cli.main(["stats", "rone-land-collect", "--end-month", END, "--dry-run"]) == 0
    )
    plan = json.loads(capsys.readouterr().out)["plan"]
    assert set(plan["tables"]) == set(land.LAND_TABLES)
    assert (
        plan["tables"][REGION]["first"] == START
        and "KEY=***&" in plan["tables"][REGION]["requests"][1]
    )
    assert (
        cli.main(["stats", "rone-land-collect", "--end-month", "202612", "--dry-run"])
        == 1
    )


@pytest.mark.parametrize(
    "fault, message",
    [
        (lambda rows: [r | {"UI_NM": "지수"} for r in rows], "percent"),
        (
            lambda rows: [
                r for r in rows if r["CLS_NM"] != "전국" and r.get("GRP_NM") != "전국"
            ],
            "Nationwide",
        ),
        (
            lambda rows: [
                r | {"ITM_ID": 100002, "ITM_NM": "누계", "ITM_FULLNM": "누계"}
                for r in rows
            ],
            "frozen item",
        ),
        (lambda rows: [r | {"WRTTIME_DESC": "2025-01"} for r in rows], "month label"),
        (
            lambda rows: [
                r | {"DTA_VAL": "미공표"} if r["CLS_NM"] == "전국" else r for r in rows
            ],
            "Latest requested month",
        ),
        (lambda rows: rows[:2] + rows[:1] + rows[3:], "Duplicate row"),
    ],
)
def test_rejected_table_month_is_never_journaled(tmp_path, fault, message):
    fake = FakeRone()
    fake.override[(REGION, END)] = fault
    with pytest.raises(c.Invalid, match=message):
        collect(tmp_path, fake)
    journal = json.loads(
        (tmp_path / ".land.partial" / "journal.json").read_text(encoding="utf-8")
    )
    assert (
        f"{REGION}-m{END}" not in journal["units"]
        and f"{REGION}-m{MONTHS[-2]}" in journal["units"]
    )
    # The source recovered: the rejected month is requested again, journaled months are not.
    fake.override.clear()
    before = len(fake.calls)
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    later = {
        (q["STATBL_ID"], q["START_WRTTIME"])
        for s, q in fake.calls[before:]
        if s == c.DATA
    }
    assert (REGION, END) in later and not {(REGION, m) for m in MONTHS[:-1]} & later


@pytest.mark.parametrize("header", ["기준시점 : 2026.06 = 100", "원"])
def test_index_header_stops_before_any_data(tmp_path, header):
    fake = FakeRone()
    fake.header[ZONING] = header
    with pytest.raises(c.Invalid, match="percentage-rate"):
        collect(tmp_path, fake)
    assert not fake.data_calls()


def test_ambiguous_monthly_metadata_stops(tmp_path):
    fake = FakeRone()
    fake.meta = lambda table, m=fake.meta: [r | {"DTACYCLE_CD": "MM"} for r in m(table)]
    with pytest.raises(c.Invalid, match="single monthly"):
        collect(tmp_path, fake)


# --- interrupt / resume ---------------------------------------------------------------------


@pytest.mark.parametrize("kill_at", [2, 4, 9, TOTAL_CALLS - 1])
def test_kill_and_resume_is_byte_identical_and_skips_journaled_months(
    tmp_path, kill_at
):
    _, _ = collect(tmp_path, name="reference")
    expected = tree(tmp_path / "reference")
    fake = FakeRone()
    fake.kill_at = kill_at
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    journaled = set(
        json.loads(
            (tmp_path / ".land.partial" / "journal.json").read_text(encoding="utf-8")
        )["units"]
    )
    fake.kill_at, done = None, len(fake.calls)
    _, result = collect(tmp_path, fake)
    assert result["complete"] and tree(tmp_path / "land") == expected
    later = fake.calls[done:]
    fetched = {
        f"{q['STATBL_ID']}-m{q['START_WRTTIME']}" for s, q in later if s == c.DATA
    }
    assert not fetched & journaled
    metas = [q["STATBL_ID"] for s, q in later if s == c.META]
    assert (
        len(metas) == len(set(metas)) <= 3
    )  # Each incomplete table re-reads its definition once.


def test_budget_limited_runs_stop_cleanly_and_finish_identically(tmp_path):
    collect(tmp_path, name="reference")
    fake = FakeRone()
    runs = []
    while True:
        _, result = collect(tmp_path, fake, cap=9)
        runs.append(result)
        if result["complete"]:
            break
        assert result["requests"] <= 9 and result["remaining_units"] > 0
    assert len(runs) > 3 and tree(tmp_path / "land") == tree(tmp_path / "reference")
    # A budget that cannot fit the metadata re-checks plus one table-month stops instead of looping.
    fake2 = FakeRone()
    collect(tmp_path, fake2, name="tiny", cap=9)
    with pytest.raises(c.Invalid, match="too small"):
        collect(tmp_path, fake2, name="tiny", cap=4)
    # A unit is never abandoned half-way: each table-month is fetched in exactly one run.
    pages = fake.data_calls()
    assert len(pages) == len(set(pages))


def test_changed_definition_on_resume_restarts_that_table_only(tmp_path):
    fake = FakeRone()
    fake.kill_at = (
        3 + pages_for(REGION) * len(MONTHS) + pages_for(ZONING) * 2 + 1
    )  # inside land_zoning
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    fake.kill_at = None
    fake.header[ZONING] = "지수"  # The table header changed since the interruption.
    done = len(fake.calls)
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    later = [
        (q["STATBL_ID"], q["START_WRTTIME"])
        for s, q in fake.calls[done:]
        if s == c.DATA and q["pIndex"] == "1"
    ]
    assert {t for t, _ in later} == {ZONING, USE}
    assert sorted(m for t, m in later if t == ZONING) == MONTHS  # restarted, not mixed
    meta = json.loads(
        (tmp_path / "land" / f"{ZONING}-meta-001.json").read_text(encoding="utf-8")
    )
    assert "지수" in json.dumps(meta, ensure_ascii=False)


def test_different_scope_on_same_directory_stops_without_calls(tmp_path, monkeypatch):
    fake = FakeRone()
    fake.kill_at = 5
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    fake.kill_at, done = None, len(fake.calls)
    with pytest.raises(c.Invalid, match="resume parameters differ"):
        land.collect(tmp_path / "land", "202601", fake.collector(), NOW)
    monkeypatch.setattr(land, "PAGE_SIZE", 4)
    with pytest.raises(c.Invalid, match="resume parameters differ"):
        collect(tmp_path, fake)
    assert len(fake.calls) == done


def test_weekly_journal_cannot_be_resumed_as_land(tmp_path):
    fixture = FixtureTransport()
    calls = []

    def get(url):
        if len(calls) == 3:
            raise Killed()
        calls.append(url)
        return fixture.get(url)

    with pytest.raises(Killed):
        c.collect(tmp_path / "x", END_WEEK, fixture.collector(get), NOW)
    with pytest.raises(c.Invalid, match="resume parameters differ"):
        collect(tmp_path, name="x")


# --- build / card / publish contract ---------------------------------------------------------


def test_build_with_land_keeps_weekly_bytes_and_publishes_three_configs(tmp_path):
    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    plain, combined = tmp_path / "plain", tmp_path / "combined"
    b.build(weekly_raw, plain)
    rows, ext = b.build(weekly_raw, combined, land_raw=tmp_path / "land")
    b.build(weekly_raw, combined, verify=True, land_raw=tmp_path / "land")
    assert ext == "parquet"
    before, after = tree(plain), tree(combined)
    for table in c.TABLES:
        assert (
            after[f"data/{table}/current.parquet"]
            == before[f"data/{table}/current.parquet"]
        )
    assert {f"data/{t}/current.parquet" for t in land.LAND_TABLES} <= set(after)

    region = pq.read_table(combined / f"data/{REGION}/current.parquet")
    assert region.num_rows == len(REGIONS) * len(MONTHS)
    assert str(region.schema.field("value").type).startswith("decimal128")
    first = region.to_pylist()[0]
    assert first["period_raw"] == MONTHS[0] and first["period_month"] == date(
        2025, 11, 1
    )
    assert (
        first["cls_nm"] == "전국"
        and first["grp_id"] is None
        and first["unit_raw"] == "%"
    )
    assert first["value_raw"] == "0.125" and first["value"] == Decimal("0.125")
    assert first["period_desc_raw"] == "2025년 11월"
    missing = [r for r in region.to_pylist() if r["value_raw"] == "-"]
    assert (
        len(missing) == 1
        and missing[0]["missing_reason"] == "source_dash"
        and missing[0]["value"] is None
    )
    exact = [
        r
        for r in region.to_pylist()
        if r["period_raw"] == "202512" and r["cls_id"] == "500002"
    ][0]
    assert exact["value_raw"] == "0.12123456789012345" and exact["value"] == Decimal(
        exact["value_raw"]
    )

    zoning = pq.read_table(combined / f"data/{ZONING}/current.parquet").to_pylist()
    assert {r["grp_fullnm"] for r in zoning} == {g[2] for g in GROUPS}
    assert {r["cls_nm"] for r in zoning} == {"주거지역", "상업지역"}
    assert not any(r["missing_reason"] for r in zoning)
    use = pq.read_table(combined / f"data/{USE}/current.parquet").to_pylist()
    nulls = [
        (r["period_raw"], r["grp_id"], r["cls_id"], r["missing_reason"], r["value"])
        for r in use
        if r["missing_reason"]
    ]
    assert nulls == [(MONTHS[0], "900008", "500004", "source_null", None)]
    zero = [r for r in use if r["cls_id"] == "500004" and r["grp_id"] == "900001"]
    assert {r["value_raw"] for r in zero} == {"0"} and all(
        r["value"] == 0 for r in zero
    )

    tables = json.loads((combined / "metadata/tables.json").read_text(encoding="utf-8"))
    assert tables["schema_version"] == b.SCHEMA_LAND
    assert (
        tables["tables"][ZONING]["region_count"] == 3
        and tables["tables"][ZONING]["class_count"] == 2
    )
    assert (
        tables["tables"][REGION]["region_count"] == 5
        and tables["tables"][REGION]["unit_raw"] == "%"
    )
    assert "base_period" not in tables["tables"][REGION]
    manifest = json.loads(
        (combined / "manifests/release.json").read_text(encoding="utf-8")
    )
    assert manifest["schema_version"] == b.SCHEMA_LAND and manifest["rows"] == rows
    assert (
        manifest["release_id"]
        == f"{manifest['snapshots']['weekly']}+{manifest['snapshots']['land']}"
    )

    readme = (combined / "README.md").read_text(encoding="utf-8")
    meta = DatasetCard(readme).data
    assert meta.license == "agpl-3.0"
    assert [x["config_name"] for x in meta.configs] == [
        "sale",
        "jeonse",
        "land_region",
        "land_zoning",
        "land_use",
    ]
    for phrase in (
        "월간 지가변동률",
        "단위는 %이고 지수가 아니다",
        "시점수정에 쓸 때",
        "감정평가에 관한 규칙",
        "곱한다",
        "전국지가변동률조사",
        "A_2024_00903",
        "A_2024_00007",
        "A_2024_00008",
        "KAPANET-DEV",
        "토지 지가변동률이 아니므로 시점수정에 대체 금지",
        UNOFFICIAL_KO,
        UNOFFICIAL_EN,
        "https://www.data.go.kr/data/15112264/fileData.do",
        "R-ONE 서비스이용약관",
    ):
        assert phrase in readme, phrase
    assert "KAPA의" not in readme and "pacappkor" not in readme
    assert readme.count("저작자·출처: 한국부동산원") == 5


def test_card_edition_and_pinned_card_commit_for_land_release(tmp_path):
    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    plain, pinned = tmp_path / "plain", tmp_path / "pinned"
    sha = "d" * 40
    b.build(weekly_raw, plain, land_raw=tmp_path / "land")
    b.build(weekly_raw, pinned, card_data_revision=sha, land_raw=tmp_path / "land")
    changed = {k for k, v in tree(plain).items() if tree(pinned)[k] != v}
    assert changed == {"README.md", "manifests/release.json"}

    def commit(repo, files, *, parent_commit):
        assert parent_commit == sha
        assert files == {rel: (pinned / rel).read_bytes() for rel in files}
        assert set(files) == {"README.md", "manifests/release.json"}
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
    assert b.LAND_CARD_EDITIONS[0] == {
        "guide": True,
        "namespace": "kapanet-dev",
        "land_card": 2,
        "enriched": True,
        "curated_labels": "2026-12-15",
        "regional_scope": True,
    }
    with pytest.raises(c.Invalid):
        b.card(
            {}, "x", c.window(END_WEEK), "parquet", land={}
        )  # land data needs a land edition


def test_weekly_only_release_is_unchanged_by_land_support(tmp_path):
    weekly_raw = weekly(tmp_path)
    b.build(weekly_raw, tmp_path / "out")
    manifest = json.loads(
        (tmp_path / "out/manifests/release.json").read_text(encoding="utf-8")
    )
    assert manifest["schema_version"] == b.SCHEMA and "snapshots" not in manifest
    assert not any("A_2024" in p for p in tree(tmp_path / "out"))


def test_v2_monthly_request_scope_tampering_is_rejected(tmp_path):
    _, result = collect(tmp_path)
    assert result["complete"]
    raw = tmp_path / "land"
    assert list(land.iter_months(land.load(raw), REGION))

    index = raw / "snapshot.json"
    snapshot = json.loads(index.read_bytes())
    assert snapshot["schema_version"] == 2
    receipt = snapshot["requests"][f"{REGION}-m{START}"]
    assert receipt["params"]["START_WRTTIME"] == START
    receipt["params"]["START_WRTTIME"] = MONTHS[1]
    index.write_bytes(c.json_bytes(snapshot))

    with pytest.raises(c.Invalid, match="request evidence disagrees"):
        list(land.iter_months(land.load(raw), REGION))


def test_tampered_or_extra_land_files_are_rejected(tmp_path):
    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    page = tmp_path / "land" / f"{USE}-m{MONTHS[2]}-002.json"
    page.write_bytes(page.read_bytes().replace(b"1.5E-2", b"1.6E-2"))
    with pytest.raises(c.Invalid, match="digest"):
        b.build(weekly_raw, tmp_path / "out", land_raw=tmp_path / "land")
    assert not (tmp_path / "out").exists()
    collect(tmp_path, name="land2")
    (tmp_path / "land2" / "extra.json").write_text("{}", encoding="utf-8")
    with pytest.raises(c.Invalid, match="Unexpected files"):
        land.load(tmp_path / "land2")


def test_compare_reports_revisions_and_new_months(tmp_path):
    collect(tmp_path, name="old")
    fake = FakeRone()
    fake.override[(ZONING, MONTHS[1])] = lambda rows: [
        r | {"DTA_VAL": number("0.2")}
        if (r["GRP_ID"], r["CLS_ID"]) == (900007, 500001)
        else r
        for r in rows
    ]
    collect(tmp_path, fake, name="new")
    changes = land.compare(tmp_path / "old", tmp_path / "new")
    assert changes["revised_count"] == 1 and changes["revised_keys"] == [
        [ZONING, MONTHS[1], "900007", "500001"]
    ]
    assert changes["entered_rows"] == changes["expired_rows"] == 0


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
            secret, cap, fake.get, clock=lambda: fake.time, pause=fake.pause, **kw
        ),
    )
    out = io.StringIO()
    with redirect_stdout(out):
        assert (
            cli.main(
                [
                    "stats",
                    "rone-land-collect",
                    "--end-month",
                    END,
                    "--max-calls",
                    "10",
                    "--raw-dir",
                    str(tmp_path / "land"),
                ]
            )
            == 0
        )
    first = json.loads(out.getvalue())
    assert first["complete"] is False and first["requests"] <= 10
    out = io.StringIO()
    with redirect_stdout(out):
        assert (
            cli.main(
                [
                    "stats",
                    "rone-land-collect",
                    "--end-month",
                    END,
                    "--max-calls",
                    "5000",
                    "--raw-dir",
                    str(tmp_path / "land"),
                ]
            )
            == 0
        )
        assert (
            cli.main(
                [
                    "stats",
                    "rone-build",
                    "--raw-dir",
                    str(weekly_raw),
                    "--land-raw-dir",
                    str(tmp_path / "land"),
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
                    "--land-raw-dir",
                    str(tmp_path / "land"),
                    "--output-dir",
                    str(tmp_path / "out"),
                    "--previous-land-raw-dir",
                    str(tmp_path / "land"),
                ]
            )
            == 0
        )
    lines = [json.loads(x) for x in out.getvalue().splitlines()]
    assert lines[0]["complete"] is True and KEY not in out.getvalue()
    assert lines[2]["land_changes"]["revised_count"] == 0


# --- null classification labels (new regions from a later month) ------------------------------


def new_regions(rows):
    """Two regions that appear only from this month on, with null labels (as R-ONE returned for 201210)."""
    sample = next(r for r in rows if r["CLS_ID"] == 500009)
    return rows + [
        sample
        | {"CLS_ID": code, "CLS_NM": None, "CLS_FULLNM": None, "DTA_VAL": number("0.3")}
        for code in (510287, 510288)
    ]


def null_zoning_group(rows):
    sample = [r for r in rows if r["GRP_ID"] == 900008]
    return (
        rows
        + [r | {"GRP_ID": 900099, "GRP_NM": None, "GRP_FULLNM": None} for r in sample]
        + [
            r | {"GRP_ID": 900100, "GRP_NM": None, "GRP_FULLNM": None}
            for r in sample[:1]
        ]
    )


def labelled_fake():
    fake = FakeRone()
    for month in MONTHS[2:]:
        fake.override[(REGION, month)] = new_regions
    fake.override[(ZONING, MONTHS[1])] = null_zoning_group
    return fake


def test_null_labels_are_filled_from_the_classification_list_or_marked(tmp_path):
    weekly_raw = weekly(tmp_path)
    fake = labelled_fake()
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    lists = [q for s, q in fake.calls if s == "classes"]
    assert lists == [
        {"statblId": REGION, "itmTag": "C"},
        {"statblId": ZONING, "itmTag": "G"},
        {"statblId": ZONING, "itmTag": "C"},
    ]  # only tables with null labels, once each
    snapshot = json.loads(
        (tmp_path / "land" / "snapshot.json").read_text(encoding="utf-8")
    )
    assert (
        "classes" in snapshot["tables"][REGION]
        and "classes" not in snapshot["tables"][USE]
    )
    page = (tmp_path / "land" / f"{REGION}-classes-001.json").read_text(
        encoding="utf-8"
    )
    assert KEY not in page and "itmId" not in page
    b.build(weekly_raw, tmp_path / "out", land_raw=tmp_path / "land")
    b.build(weekly_raw, tmp_path / "out", verify=True, land_raw=tmp_path / "land")

    region = pq.read_table(tmp_path / f"out/data/{REGION}/current.parquet").to_pylist()
    new = {
        (r["period_raw"], r["cls_id"]): r
        for r in region
        if r["cls_id"].startswith("5102")
    }
    assert set(new) == {(m, code) for m in MONTHS[2:] for code in ("510287", "510288")}
    filled = new[(END, "510288")]
    assert (filled["cls_nm"], filled["cls_fullnm"], filled["cls_label_source"]) == (
        "신설동",
        "서울>종로구>신설동",
        "classification_list",
    )
    # 510287 is in neither the rows nor the list: the reviewed curated table names it, marked as an inference.
    curated = new[(END, "510287")]
    assert (curated["cls_nm"], curated["cls_fullnm"], curated["cls_label_source"]) == (
        "시지역",
        "전남광주>전남>시지역",
        "curated_inference",
    )
    assert curated["value_raw"] == "0.3" and curated["value"] == Decimal(
        "0.3"
    )  # values kept as published
    assert all(
        r["cls_label_source"] == "source" and r["grp_label_source"] is None
        for r in region
        if not r["cls_id"].startswith("5102")
    )

    zoning = pq.read_table(tmp_path / f"out/data/{ZONING}/current.parquet").to_pylist()
    groups = {
        (r["grp_id"], r["grp_label_source"], r["grp_nm"])
        for r in zoning
        if r["grp_label_source"] != "source"
    }
    # 900100 is not in the curated table: it stays unresolved.
    assert groups == {
        ("900099", "classification_list", "신설시"),
        ("900100", "unresolved", None),
    }
    assert {r["cls_label_source"] for r in zoning} == {"source"}

    tables = json.loads(
        (tmp_path / "out/metadata/tables.json").read_text(encoding="utf-8")
    )["tables"]
    counts = (
        "labels_from_classification_list",
        "labels_curated_inference",
        "labels_unresolved",
    )
    assert tuple(tables[REGION][k] for k in counts) == (2, 2, 0)
    assert tuple(tables[ZONING][k] for k in counts) == (2, 0, 1)
    assert tuple(tables[USE][k] for k in counts) == (0, 0, 0)
    assert {tables[t]["curated_labels_version"] for t in land.LAND_TABLES} == {
        "2026-12-15"
    }
    readme = (tmp_path / "out/README.md").read_text(encoding="utf-8")
    assert (
        "이름이 빈 분류" in readme
        and "목록으로 채운 이름 4건, 추정 이름 2건, 확인되지 않은 이름 1건" in readme
    )


@pytest.mark.parametrize(
    "fault, message",
    [
        (
            lambda rows: [
                r | {"CLS_ID": None, "CLS_NM": None, "CLS_FULLNM": None}
                if r["CLS_ID"] == 500009
                else r
                for r in rows
            ],
            "Invalid source ID",
        ),
        (
            lambda rows: [
                r | {"CLS_NM": ""} if r["CLS_ID"] == 500009 else r for r in rows
            ],
            "label",
        ),
        (
            lambda rows: [
                r | {"CLS_NM": 7} if r["CLS_ID"] == 500009 else r for r in rows
            ],
            "label",
        ),
        (lambda rows: [r | {"ITM_NM": None} for r in rows], "label"),
        (lambda rows: [r | {"UI_NM": None} for r in rows], "label"),
        (
            lambda rows: [
                r | {"DTA_VAL": "n/a"} if r["CLS_ID"] == 500009 else r for r in rows
            ],
            "raw source value",
        ),
        (lambda rows: [r | {"WRTTIME_DESC": None} for r in rows], "month label"),
    ],
)
def test_only_region_and_class_labels_may_be_null(tmp_path, fault, message):
    fake = FakeRone()
    fake.override[(REGION, MONTHS[1])] = fault
    with pytest.raises(c.Invalid, match=message):
        collect(tmp_path, fake)
    journal = json.loads(
        (tmp_path / ".land.partial" / "journal.json").read_text(encoding="utf-8")
    )
    assert f"{REGION}-m{MONTHS[1]}" not in journal["units"]


def test_classification_list_is_validated_before_journaling(tmp_path):
    fake = labelled_fake()
    fake.classes[(REGION, "C")] = [(500001, "전국", "전국")]
    original = fake.post
    fake.post = lambda url, form: original(url, form).replace(
        f'"statblId": "{REGION}"', '"statblId": "OTHER"'
    )
    with pytest.raises(c.Invalid, match="requested table"):
        collect(tmp_path, fake)
    journal = json.loads(
        (tmp_path / ".land.partial" / "journal.json").read_text(encoding="utf-8")
    )
    assert (
        f"{REGION}-classes" not in journal["units"]
        and f"{REGION}-m{END}" in journal["units"]
    )
    fake.post = original
    done = len(fake.calls)
    _, result = collect(tmp_path, fake)
    assert result["complete"]
    later = fake.calls[done:]
    assert [s for s, _ in later].count("classes") == 3
    # Region months were replayed offline: only the list (and the later tables) were fetched.
    assert not [q for s, q in later if s == c.DATA and q["STATBL_ID"] == REGION]


def test_ambiguous_list_entry_never_fills(tmp_path):
    weekly_raw = weekly(tmp_path)
    fake = labelled_fake()
    fake.classes[(REGION, "C")] += [(510288, "다른동", "서울>종로구>다른동")]
    collect(tmp_path, fake)
    b.build(weekly_raw, tmp_path / "out", land_raw=tmp_path / "land")
    region = pq.read_table(tmp_path / f"out/data/{REGION}/current.parquet").to_pylist()
    # A curated name never overrides the source's own (here conflicting) list entry.
    assert {r["cls_label_source"] for r in region if r["cls_id"] == "510288"} == {
        "unresolved"
    }
    assert {r["cls_label_source"] for r in region if r["cls_id"] == "510287"} == {
        "curated_inference"
    }


def test_journal_from_previous_collector_resumes_into_null_label_months(tmp_path):
    """A run stopped by the old strict label check resumes under the same scope; no month is re-fetched."""
    reference = labelled_fake()
    collect(tmp_path, reference, name="reference")
    fake = labelled_fake()
    first_null = (
        3 + pages_for(REGION) * 2 + 1
    )  # first page of the first month with null labels
    fake.kill_at = first_null  # stands in for the old collector refusing that month
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    units = json.loads(
        (tmp_path / ".land.partial" / "journal.json").read_text(encoding="utf-8")
    )["units"]
    assert sorted(units) == sorted(
        [f"{t}-meta" for t in land.LAND_TABLES] + [f"{REGION}-m{m}" for m in MONTHS[:2]]
    )
    fake.kill_at, done = None, len(fake.calls)
    _, result = collect(tmp_path, fake)
    assert result["complete"] and tree(tmp_path / "land") == tree(
        tmp_path / "reference"
    )
    refetched = {
        (q["STATBL_ID"], q["START_WRTTIME"])
        for s, q in fake.calls[done:]
        if s == c.DATA
    }
    assert not {(REGION, m) for m in MONTHS[:2]} & refetched


def test_kill_after_null_month_before_list_resumes_with_list_only(tmp_path):
    collect(tmp_path, labelled_fake(), name="reference")
    fake = labelled_fake()
    original = fake.post

    def killed_once(url, form):
        fake.post = original
        raise Killed()  # the process dies on the region classification list request

    fake.post = killed_once
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    fake.kill_at, done = None, len(fake.calls)
    _, result = collect(tmp_path, fake)
    assert result["complete"] and tree(tmp_path / "land") == tree(
        tmp_path / "reference"
    )
    assert not [
        q for s, q in fake.calls[done:] if s == c.DATA and q["STATBL_ID"] == REGION
    ]


def test_resume_that_only_completes_a_classification_list_is_progress(tmp_path):
    """Killed after the region's last month but before its list; the next small-budget run journals
    the list and then runs out before the next table-month: that is progress, not 'too small'."""
    collect(tmp_path, labelled_fake(), name="reference")
    fake = labelled_fake()
    original = fake.post

    def killed_once(url, form):
        fake.post = original
        raise Killed()

    fake.post = killed_once
    with pytest.raises(Killed):
        collect(tmp_path, fake)
    # 2 metadata re-reads (zoning, land use are incomplete) + 1 list call; the next zoning month needs more.
    _, result = collect(tmp_path, fake, cap=3)
    assert result["complete"] is False and result["requests"] == 3
    units = json.loads(
        (tmp_path / ".land.partial" / "journal.json").read_text(encoding="utf-8")
    )["units"]
    assert f"{REGION}-classes" in units and f"{ZONING}-m{MONTHS[0]}" not in units
    # Metadata re-reads alone are still not progress.
    with pytest.raises(c.Invalid, match="too small"):
        collect(tmp_path, fake, cap=2)
    _, result = collect(tmp_path, fake)
    assert result["complete"] and tree(tmp_path / "land") == tree(
        tmp_path / "reference"
    )


# --- card editions: #61 (edition 1) stays recoverable, new builds use edition 2 -----------------

# README/tables.json digests produced by the #61 code (main 4aca225) for this fixture, unpinned and
# pinned to "d" * 40. Edition 1 must reproduce them byte-exactly from #61-era metadata.
CARD_61 = "4b80774c6a6a78e12abc2a2994dbd5fa0c339b60431c555945a865a2ec887c35"
CARD_61_PINNED = "6e76dd6d000aebdb6ddfbcda9a74a1edddbe593fa420d6295b578115a913fd0b"
TABLES_61 = "54ef06cf2540e2f5942f83b3f246bcede8a778400eda8f5b60d6de45a79c8332"
LABEL_FIELDS = ("labels_from_classification_list", "labels_unresolved")


def era61_commit(tmp_path, *, frozen_input=False):
    """A rone-stats/2 data commit as #61 wrote it: no label-count fields, edition-1 card."""
    from hashlib import sha256

    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    land_raw = tmp_path / "land"
    if frozen_input:
        weekly_raw = legacy_snapshot(weekly_raw)
        land_raw = legacy_snapshot(land_raw)
    out = tmp_path / "era61"
    b.build(weekly_raw, out, land_raw=land_raw)
    doc = json.loads((out / "metadata/tables.json").read_text(encoding="utf-8"))
    for table in land.LAND_TABLES:
        for field in (
            *LABEL_FIELDS,
            "labels_curated_inference",
            "curated_labels_version",
        ):
            del doc["tables"][table][field]
    tables_bytes = c.json_bytes(doc)
    manifest = json.loads((out / "manifests/release.json").read_text(encoding="utf-8"))
    tables = {t: doc["tables"][t] for t in c.TABLES}
    land_meta = {t: doc["tables"][t] for t in land.LAND_TABLES}
    weeks = c.window(
        next(f for f in manifest["files"] if f["path"] == "README.md")["period_end"]
    )
    readme = b.card(
        tables,
        manifest["release_id"],
        weeks,
        "parquet",
        land=land_meta,
        namespace="kapanet-dev",
        land_card=1,
    ).encode("utf-8")
    (out / "metadata/tables.json").write_bytes(tables_bytes)
    (out / "README.md").write_bytes(readme)
    for entry in manifest["files"]:
        if entry["path"] in ("README.md", "metadata/tables.json"):
            entry["sha256"] = sha256((out / entry["path"]).read_bytes()).hexdigest()
    (out / "manifests/release.json").write_bytes(c.json_bytes(manifest))
    return weekly_raw, out, tables, land_meta, manifest, weeks


def test_edition_1_reproduces_the_61_card_and_recovers_its_second_commit(tmp_path):
    from hashlib import sha256

    _, out, tables, land_meta, manifest, weeks = era61_commit(
        tmp_path, frozen_input=True
    )
    assert b.LAND_CARD_EDITIONS[2:] == (
        {
            "namespace": "kapanet-dev",
            "land_card": 2,
            "enriched": True,
            "curated_labels": "2026-12-15",
        },
        {"namespace": "kapanet-dev", "land_card": 2, "enriched": True},
        {"namespace": "kapanet-dev", "land_card": 2},
        {"namespace": "kapanet-dev", "land_card": 1},
    )
    assert sha256((out / "README.md").read_bytes()).hexdigest() == CARD_61
    assert sha256((out / "metadata/tables.json").read_bytes()).hexdigest() == TABLES_61
    readme = (out / "README.md").read_text(encoding="utf-8")
    assert "이름이 빈 분류" not in readme
    with pytest.raises(c.Invalid, match="predates"):
        b.card(
            tables,
            manifest["release_id"],
            weeks,
            "parquet",
            land=land_meta,
            **b.LAND_CARD_EDITIONS[0],
        )

    sha = "d" * 40
    committed = {}

    def commit(repo, files, *, parent_commit):
        assert parent_commit == sha
        committed.update(files)
        return "e" * 40

    assert (
        card_commit.finish_card_commit(
            card_commit.RONE,
            sha,
            read_at=lambda r, v, p: (out / p).read_bytes(),
            commit=commit,
        )
        == "e" * 40
    )
    assert sha256(committed["README.md"]).hexdigest() == CARD_61_PINNED
    pinned = {
        f["path"]: f for f in json.loads(committed["manifests/release.json"])["files"]
    }
    assert pinned["README.md"]["sha256"] == CARD_61_PINNED


def test_new_builds_use_edition_2_and_verify_accepts_both_editions(tmp_path):
    weekly_raw, out, *_ = era61_commit(tmp_path)
    fresh = tmp_path / "fresh"
    b.build(weekly_raw, fresh, land_raw=tmp_path / "land")
    readme = (fresh / "README.md").read_text(encoding="utf-8")
    assert (
        "이름이 빈 분류" in readme
        and "목록으로 채운 이름 0건, 추정 이름 0건, 확인되지 않은 이름 0건" in readme
    )
    b.build(weekly_raw, fresh, verify=True, land_raw=tmp_path / "land")
    # The same data with an edition-1 card (and current metadata) still verifies via the older edition.
    edition1 = tmp_path / "edition1"
    b.build(weekly_raw, edition1, land_raw=tmp_path / "land")
    legacy_metadata(edition1)
    (edition1 / "README.md").write_bytes((out / "README.md").read_bytes())
    manifest = json.loads(
        (edition1 / "manifests/release.json").read_text(encoding="utf-8")
    )
    from hashlib import sha256

    for entry in manifest["files"]:
        if entry["path"] == "README.md":
            entry["sha256"] = sha256((edition1 / "README.md").read_bytes()).hexdigest()
    (edition1 / "manifests/release.json").write_bytes(c.json_bytes(manifest))
    b.build(weekly_raw, edition1, verify=True, land_raw=tmp_path / "land")


# --- unstable pagination: whole-unit re-fetch, bounded ---------------------------------------


class FlakyRone(FakeRone):
    """For one table-month, the first ``bad`` fetches repeat a page-1 row on page 2 (one row lost)."""

    def __init__(self, target, bad):
        super().__init__()
        self.target, self.bad, self.attempts = target, bad, 0

    def get(self, url):
        query = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
        if (
            query.get("STATBL_ID"),
            query.get("START_WRTTIME"),
        ) == self.target and query.get("pIndex") == "1":
            self.attempts += 1
        if (
            query.get("STATBL_ID"),
            query.get("START_WRTTIME"),
        ) == self.target and self.attempts <= self.bad:
            self.override[self.target] = lambda rows: rows[:3] + rows[:1] + rows[4:]
        else:
            self.override.pop(self.target, None)
        return super().get(url)


def unit_page1_calls(fake, target):
    return sum(
        1
        for s, q in fake.calls
        if s == c.DATA
        and (q["STATBL_ID"], q["START_WRTTIME"]) == target
        and q["pIndex"] == "1"
    )


def test_unstable_pages_are_refetched_whole_and_only_a_consistent_fetch_is_journaled(
    tmp_path,
):
    collect(tmp_path, name="reference")
    target = (ZONING, MONTHS[1])
    fake = FlakyRone(target, bad=2)
    _, result = collect(tmp_path, fake)
    assert result["complete"] and tree(tmp_path / "land") == tree(
        tmp_path / "reference"
    )
    assert unit_page1_calls(fake, target) == 3
    assert result["requests"] == TOTAL_CALLS + 2 * pages_for(
        ZONING
    )  # retries count toward the cap
    # Each retry waits RETRY_PAUSE_SECONDS instead of the usual 1 s spacing before its first call.
    assert fake.time >= result["requests"] - 1 + 2 * (c.RETRY_PAUSE_SECONDS - 1)


def test_exhausted_attempts_stop_naming_the_unit_and_a_rerun_retries_only_it(tmp_path):
    collect(tmp_path, name="reference")
    target = (ZONING, MONTHS[1])
    fake = FlakyRone(target, bad=c.PAGE_ATTEMPTS)
    with pytest.raises(c.PageInstability, match=f"{ZONING}-m{MONTHS[1]}"):
        collect(tmp_path, fake)
    assert unit_page1_calls(fake, target) == c.PAGE_ATTEMPTS
    units = json.loads(
        (tmp_path / ".land.partial" / "journal.json").read_text(encoding="utf-8")
    )["units"]
    assert f"{ZONING}-m{MONTHS[1]}" not in units and f"{ZONING}-m{MONTHS[0]}" in units
    done = len(fake.calls)
    _, result = collect(
        tmp_path, fake
    )  # The source settled: only the failed unit and later ones.
    assert result["complete"] and tree(tmp_path / "land") == tree(
        tmp_path / "reference"
    )
    fetched = {
        (q["STATBL_ID"], q["START_WRTTIME"])
        for s, q in fake.calls[done:]
        if s == c.DATA
    }
    assert (
        target in fetched
        and (ZONING, MONTHS[0]) not in fetched
        and not {(REGION, m) for m in MONTHS} & fetched
    )


def test_retry_that_does_not_fit_the_budget_stops_cleanly(tmp_path):
    collect(tmp_path, name="reference")
    target = (REGION, MONTHS[1])
    fake = FlakyRone(target, bad=1)
    # Cap 11: 3 metadata calls, the first month (budget 6, uses 2), the second month's failed attempt
    # (budget 6, uses 2) = 7 calls; a retry needs its budget of 6 > 4 left: stop before calling.
    _, result = collect(tmp_path, fake, cap=11)
    assert result["complete"] is False and result["requests"] == 7
    assert unit_page1_calls(fake, target) == 1
    units = json.loads(
        (tmp_path / ".land.partial" / "journal.json").read_text(encoding="utf-8")
    )["units"]
    assert f"{REGION}-m{MONTHS[0]}" in units and f"{REGION}-m{MONTHS[1]}" not in units
    _, result = collect(tmp_path, fake)
    assert result["complete"] and tree(tmp_path / "land") == tree(
        tmp_path / "reference"
    )


def test_new_land_builds_are_enriched_and_edition_2_still_verifies_and_recovers(
    tmp_path,
):
    weekly_raw = weekly(tmp_path)
    collect(tmp_path)
    out = tmp_path / "out"
    b.build(weekly_raw, out, land_raw=tmp_path / "land")
    readme = (out / "README.md").read_text(encoding="utf-8")
    meta = DatasetCard(readme).data
    assert meta.tags == [
        "real-estate",
        "korea",
        "appraisal",
        "statistics",
    ] and meta.size_categories == ["n<1K"]
    assert (
        meta.pretty_name
        == "한국부동산원 R-ONE 주간 아파트 가격지수 · 월간 지가변동률 (비공식 변환본)"
    )
    for phrase in (
        "## 대상과 용도",
        "## 무결성 확인(해시)",
        "## 인용",
        "## 관련 데이터셋",
        "## 문의·오류 신고",
        "## 이름이 확인되지 않은 분류 다루기",
        "**`cls_id`·`grp_id`로 거르고 결합**",
        "**지가변동률을 pandas로 읽기**",
        "| `period_month` | date32 | 지가변동률 |",
        "월간 지가변동률 202603",
        "시점수정에 쓸 때",
        "https://github.com/kapanet-dev/kapa_runtime/issues",
        UNOFFICIAL_KO,
        UNOFFICIAL_EN,
    ):
        assert phrase in readme, phrase
    # The examples stop on missing months and keep land_region's null grp_id rows.
    import ast

    blocks = [part.split("```")[0] for part in readme.split("```python\n")[1:]]
    for block in blocks:
        ast.parse(block)
    land_example = next(block for block in blocks if "growth" in block)
    assert 'zoning.grp_nm.isin(["전국", "부산"])' in land_example
    assert "이 판에는 월간 지가변동률 3종이 수록" in readme
    assert "`land_region`은 지역 `cls_fullnm`" in readme
    assert "`land_zoning`·`land_use`는 지역 `grp_fullnm`" in readme
    assert (
        'months = ["202512", "202601", "202602"]' in land_example
        and "isin(months)" in land_example
    )
    assert (
        "rows.period_raw.tolist() != months" in land_example
        and "between(" not in land_example
    )
    unresolved_example = next(block for block in blocks if "held = " in block)
    assert 'groupby(["grp_id", "cls_id"], dropna=False)' in unresolved_example
    for stale in (
        "daily-20261130-2021",
        "daily-20261203-2006",
        "c1b7e6b4a6ce6ee43a6c9188c705f4e6ca993c78",
        "efa902db5ef6b3f2adc6377d97b1a011aeca7188",
    ):
        assert stale not in readme, stale

    def edition2(tables, release_id, weeks, revision):
        return b.card(
            {t: tables[t] for t in c.TABLES},
            release_id,
            weeks,
            "parquet",
            revision,
            land={t: tables[t] for t in land.LAND_TABLES},
            **b.LAND_CARD_EDITIONS[-2],
        )

    pinned_card = swap_card(out, edition2)
    b.build(
        weekly_raw, out, verify=True, land_raw=tmp_path / "land"
    )  # verify picks the matching older edition
    sha, committed = "d" * 40, {}

    def commit(repo, files, *, parent_commit):
        assert parent_commit == sha
        committed.update(files)
        return "e" * 40

    assert (
        card_commit.finish_card_commit(
            card_commit.RONE,
            sha,
            read_at=lambda r, v, p: (out / p).read_bytes(),
            commit=commit,
        )
        == "e" * 40
    )
    assert committed["README.md"] == pinned_card(sha)


def legacy_metadata(out):
    """Rewrite a curated build's land metadata as a build before curated labels wrote it (re-digested)."""
    from hashlib import sha256

    doc = json.loads((out / "metadata/tables.json").read_text(encoding="utf-8"))
    present = {t: doc["tables"][t] for t in land.LAND_TABLES if t in doc["tables"]}
    if not present or "curated_labels_version" not in next(iter(present.values())):
        return
    doc["tables"].update(land.without_curated(present))
    (out / "metadata/tables.json").write_bytes(c.json_bytes(doc))
    manifest = json.loads((out / "manifests/release.json").read_text(encoding="utf-8"))
    for entry in manifest["files"]:
        if entry["path"] == "metadata/tables.json":
            entry["sha256"] = sha256((out / entry["path"]).read_bytes()).hexdigest()
    (out / "manifests/release.json").write_bytes(c.json_bytes(manifest))


def swap_card(out, render):
    """Replace a built card with an older edition's ``render(tables, release_id, weeks, revision)`` and
    re-digest the manifest. Older editions predate curated labels, so the land metadata is made legacy too."""
    from hashlib import sha256

    legacy_metadata(out)
    doc = json.loads((out / "metadata/tables.json").read_text(encoding="utf-8"))[
        "tables"
    ]
    manifest = json.loads((out / "manifests/release.json").read_text(encoding="utf-8"))
    weeks = c.window(
        next(f for f in manifest["files"] if f["path"] == "README.md")["period_end"]
    )
    old = render(doc, manifest["release_id"], weeks, None).encode("utf-8")
    (out / "README.md").write_bytes(old)
    for entry in manifest["files"]:
        if entry["path"] == "README.md":
            entry["sha256"] = sha256(old).hexdigest()
    (out / "manifests/release.json").write_bytes(c.json_bytes(manifest))
    return lambda revision: render(doc, manifest["release_id"], weeks, revision).encode(
        "utf-8"
    )


# --- curated names: reviewed inferences for IDs the source never names ------------------------

CURATED_NAMES = {
    ("A_2024_00903", "CLS", "510287"): ("시지역", "전남광주>전남>시지역"),
    ("A_2024_00903", "CLS", "510288"): ("군지역", "전남광주>전남>군지역"),
    ("A_2024_00903", "CLS", "510131"): ("세종", "세종>세종"),
    ("A_2024_00903", "CLS", "510073"): ("군위군(연결)", "대구>군위군(연결)"),
    ("A_2024_00007", "GRP", "910285"): ("시지역", "전남광주>전남>시지역"),
    ("A_2024_00007", "GRP", "910286"): ("군지역", "전남광주>전남>군지역"),
    ("A_2024_00008", "GRP", "910285"): ("시지역", "전남광주>전남>시지역"),
    ("A_2024_00008", "GRP", "910286"): ("군지역", "전남광주>전남>군지역"),
}
# Built by origin/main 3360199 (before curated names) from the labelled fixture: such builds must stay
# byte-identical and verifiable.
OLD_LAND_TREE = {
    "README.md": "e0330bee0c62a3ca79370f59e072d13be19e5dd9c925855a6a45517f3df85e57",
    "metadata/tables.json": "df3cc45069f8356b8aef4d53f8a96c02e87c6c21b0d65b733fa7967c58197c9b",
    "manifests/release.json": "b47e2bd2a2ce3723b354a900c3757a4e5534d1f8d3fc94644826f7818384e4ab",
    f"data/{REGION}/current.parquet": "dd8e2a03d58f60ed9403a44d8b328b33ad24c36a8841f4f4bb182f02b4f2e564",
    f"data/{ZONING}/current.parquet": "ce1caae4e7d696a2e865c20e3c99cc79a77646c1c472a7675a79e7064db70002",
}


def test_curated_table_is_exactly_the_reviewed_set():
    assert b.CURATED_VERSION == "2026-12-15" and set(land.CURATED_LABELS) == {
        b.CURATED_VERSION
    }
    assert (
        b.LAND_CARD_EDITIONS[0]["curated_labels"]
        == b.TABLES_CARD_EDITIONS[0]["curated_labels"]
        == b.CURATED_VERSION
    )
    assert all(
        "curated_labels" not in e
        for e in (*b.LAND_CARD_EDITIONS[3:], *b.TABLES_CARD_EDITIONS[3:])
    )
    entries = land.CURATED_LABELS[b.CURATED_VERSION]
    assert {key: (e["nm"], e["fullnm"]) for key, e in entries.items()} == CURATED_NAMES
    for (table, axis, code), e in entries.items():
        assert (
            land.LAND_TABLES[table]["axis"] == axis and land.safe_id(code) == code
        )  # the region axis, as row IDs
        assert all(land.LABEL.fullmatch(e[k]) for k in ("nm", "fullnm"))
        assert e["reviewed"] == b.CURATED_VERSION and len(e["evidence"]) > 40
        assert not {"|", "@", "\n"} & set(
            e["evidence"]
        )  # safe inside the card's evidence table
    assert land.curated_table(None) == {}
    with pytest.raises(c.Invalid, match="Unknown curated"):
        land.curated_table("2099-01-01")


def test_builds_before_curated_names_stay_byte_identical_and_verify(
    tmp_path, monkeypatch
):
    from hashlib import sha256

    weekly_raw = weekly(tmp_path)
    collect(tmp_path, labelled_fake())
    weekly_raw = legacy_snapshot(weekly_raw)
    land_raw = legacy_snapshot(tmp_path / "land")
    old, old_pinned, new = tmp_path / "old", tmp_path / "old-pinned", tmp_path / "new"
    sha = "d" * 40
    with (
        monkeypatch.context() as patch
    ):  # the editions as they were before curated names
        patch.setattr(b, "LAND_CARD_EDITIONS", b.LAND_CARD_EDITIONS[3:])
        b.build(weekly_raw, old, land_raw=land_raw)
        b.build(weekly_raw, old_pinned, card_data_revision=sha, land_raw=land_raw)
    digests = {k: sha256(v).hexdigest() for k, v in tree(old).items()}
    assert {k: digests[k] for k in OLD_LAND_TREE} == OLD_LAND_TREE
    b.build(weekly_raw, old, verify=True, land_raw=land_raw)
    committed = {}

    def commit(repo, files, *, parent_commit):
        assert parent_commit == sha
        committed.update(files)
        return "e" * 40

    card_commit.finish_card_commit(
        card_commit.RONE,
        sha,
        read_at=lambda r, v, p: (old / p).read_bytes(),
        commit=commit,
    )
    assert committed == {
        p: (old_pinned / p).read_bytes()
        for p in ("README.md", "manifests/release.json")
    }

    b.build(weekly_raw, new, land_raw=land_raw)
    b.build(weekly_raw, new, verify=True, land_raw=land_raw)
    before, after = tree(old), tree(new)
    assert {k for k in after if after[k] != before[k]} == {
        "README.md",
        "manifests/release.json",
        "metadata/tables.json",
        f"data/{REGION}/current.parquet",
    }
    label = ("cls_nm", "cls_fullnm", "cls_label_source")
    old_rows = pq.read_table(old / f"data/{REGION}/current.parquet").to_pylist()
    new_rows = pq.read_table(new / f"data/{REGION}/current.parquet").to_pylist()
    assert len(old_rows) == len(new_rows)
    changed = [(o, n) for o, n in zip(old_rows, new_rows) if o != n]
    assert {(n["cls_id"], n["period_raw"]) for _, n in changed} == {
        ("510287", m) for m in MONTHS[2:]
    }
    for (
        o,
        n,
    ) in (
        changed
    ):  # only the names and their provenance; IDs, values and periods are untouched
        assert tuple(o[k] for k in label) == (None, None, "unresolved")
        assert tuple(n[k] for k in label) == (
            "시지역",
            "전남광주>전남>시지역",
            "curated_inference",
        )
        assert {k: v for k, v in o.items() if k not in label} == {
            k: v for k, v in n.items() if k not in label
        }

    readme = after["README.md"].decode("utf-8")
    for phrase in (
        "## 추정 이름(`curated_inference`)",
        "**원천(한국부동산원)이 제공한 이름이 아니다.**",
        "추정 이름은 행·축 기준 2건이다(`land_region` 2; `land_zoning` 0; `land_use` 0)",
        "추정 이름표 판 `2026-12-15`",
        "| `land_region` (A_2024_00903) | `cls_*` | `510287` | 시지역 / 전남광주>전남>시지역 |",
        "| `land_use` (A_2024_00008) | `grp_*` | `910286` | 군지역 / 전남광주>전남>군지역 |",
        "`curated_inference`(검토된 추정 이름, 원천 미제공)",
        "목록으로 채운 이름 4건, 추정 이름 2건, 확인되지 않은 이름 1건",
        "그 밖의 ID는 이름을 추측해 넣지 않았다.",
    ):
        assert phrase in readme, phrase
    assert "원출처가 이름을 준 적이 없으므로 이름을 추측해 넣지 않았다." not in readme
    assert "추정 이름" not in before["README.md"].decode("utf-8")
    meta = json.loads(after["metadata/tables.json"])["tables"]
    # The schema id stays: the new provenance value is additive and old releases keep theirs.
    assert (
        json.loads(after["manifests/release.json"])["schema_version"]
        == b.SCHEMA_LAND
        == "rone-stats/2"
    )
    with pytest.raises(
        c.Invalid, match="predates curated"
    ):  # recovery skips the curated edition for old metadata
        b.card(
            {t: meta[t] for t in c.TABLES},
            "x",
            c.window(END_WEEK),
            "parquet",
            land=land.without_curated({t: meta[t] for t in land.LAND_TABLES}),
            **b.LAND_CARD_EDITIONS[0],
        )

    new_pinned = tmp_path / "new-pinned"
    b.build(weekly_raw, new_pinned, card_data_revision=sha, land_raw=land_raw)
    committed.clear()
    card_commit.finish_card_commit(
        card_commit.RONE,
        sha,
        read_at=lambda r, v, p: (new / p).read_bytes(),
        commit=commit,
    )
    assert committed == {
        p: (new_pinned / p).read_bytes()
        for p in ("README.md", "manifests/release.json")
    }
