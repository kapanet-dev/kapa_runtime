# SPDX-License-Identifier: AGPL-3.0-only
"""Spec-driven R-ONE price-index, trend and market-volume tables (frozen targets v0.1.0, B and D).

The table specifications (``rone_tables.json``) are derived mechanically from the frozen target
list ``docs/data-targets/targets-0.1.0.json`` by :func:`derive_specs`: every category B/D row
collected by ``rone`` that has catalogue cycles and axes, except the two weekly tables that the
phase-1 collector already handles. Identifiers, names, cycles (start/end codes), items with
their units and axis sizes are copied, never invented; a cycle without catalogue bounds is
skipped and recorded. Rows marked "공개 보류" (tables republished from other agencies) stay in
the specification as ``hold`` and are neither collected nor published.

Each table is modelled by its item units: ``index`` (unit 지수: an index level against the
table's basis ``기준시점 : …=100``), ``rate`` (unit %: change, conversion, vacancy or yield
rates, never an index) or ``level`` (counts, areas and price levels such as 호, 동(호)수, 천㎡,
만원/㎡). Only index tables carry basis columns.

One request unit is one table, one cycle and a block of consecutive periods sized from the
frozen axis counts (``UNIT_ROWS`` dense rows per unit), paginated at 1,000 rows. A unit is
journaled only after its pages are written and its semantic checks pass, with the same journal,
metadata re-check, page-instability retry and call budget as the land collector.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import lru_cache
import json
import math
from pathlib import Path
import re
import shutil

from kapa_runtime.credentials import redact as runtime_redact
from kapa_runtime.storage.metadata import read_metadata

from ..releases.snapshot import _install_directory
from .common import atomic_write, checked_path
from .rone_collect import (
    API,
    DATA,
    KST,
    META,
    MISSING,
    NUMBER,
    TABLES as WEEKLY_TABLES,
    CapReached,
    Invalid,
    NumberToken,
    digest,
    encode_payload,
    journal_unit,
    request_receipt,
    snapshot_receipts,
    verify_data_index,
    verify_receipt,
    json_bytes,
    json_doc,
    open_journal,
    partial_dir,
    redact,
    require,
    safe_id,
    url,
    validate_cap,
)

SPEC_PATH = Path(__file__).with_name("rone_tables.json")
SPEC_SCHEMA = "rone-table-specs/1"
TARGETS_VERSION = "0.1.0"
PAGE_SIZE = 1000
UNIT_ROWS = 5000  # Dense (catalogue) rows per request unit; a period is never split.
MIN_CALLS, MAX_CALLS = 1, 10000
MIN_UNIT_ROWS, MAX_UNIT_ROWS = 1, 20000
JOURNAL_SCHEMA = "rone-tables-journal/1"
SNAPSHOT_KIND = "rone-tables"
SOURCE = "https://www.reb.or.kr/r-one/portal/stat/easyStatPage/"
CYCLES = {
    "MM": 12,
    "QY": 4,
    "HY": 2,
    "YY": 0,
}  # Sub-periods per year; frozen YY codes are YYYY00.
KINDS = ("index", "rate", "level")
META_FIELDS = (
    "STATBL_ID",
    "STATBL_NM",
    "DTACYCLE_CD",
    "TOP_ORG_NM",
    "OPEN_STATE",
    "STAT_ID",
    "RPSTUI_NM",
)
DATA_FIELDS = (
    "STATBL_ID",
    "DTACYCLE_CD",
    "WRTTIME_IDTFR_ID",
    "WRTTIME_DESC",
    "GRP_ID",
    "GRP_NM",
    "GRP_FULLNM",
    "CLS_ID",
    "CLS_NM",
    "CLS_FULLNM",
    "ITM_ID",
    "ITM_NM",
    "ITM_FULLNM",
    "UI_NM",
    "DTA_VAL",
)
COLUMNS = (
    "statbl_id",
    "statbl_nm",
    "dtacycle_cd",
    "itm_id",
    "itm_nm",
    "itm_fullnm",
    "grp_id",
    "grp_nm",
    "grp_fullnm",
    "cls_id",
    "cls_nm",
    "cls_fullnm",
    "grp_label_source",
    "cls_label_source",
    "period_raw",
    "period_start",
    "period_desc_raw",
    "value_raw",
    "value",
    "unit_raw",
    "value_kind",
    "basis_raw",
    "base_period_raw",
    "base_value",
    "missing_reason",
    "source_published_at",
    "observed_at",
    "release_id",
)
# The land label alphabet plus ㎡ (천원/㎡, 만원/㎡, 천㎡ units) and a few brackets seen in names.
LABEL = re.compile(r"[가-힣A-Za-z0-9 .>·,()%~/_+\-㎡&\[\]]{1,100}")
# Index basis headers as published: "기준시점 : 2026.06.=100.0" or (오피스텔) "기준월 : 2023.12.=100".
BASIS = re.compile(
    r" *기준(?:시점|월) *: *(.{1,40}?) *= *([0-9]{1,20}(?:\.[0-9]{1,20})?) *"
)
# Reviewed exceptions from the real metadata survey of all 228 tables (2026-12-14, RPSTUI_NM per table).
# The frozen item units decide the value kind; only these tables may disagree with their header, so
# any new disagreement elsewhere still stops collection and is reviewed.
# Rate tables (items in %) whose header carries an index basis ("기준월 : 2012.06.=100" etc.):
RATE_WITH_BASIS_HEADER = frozenset(
    {
        "A_2024_00155",
        "A_2024_00156",
        "A_2024_00157",
        "A_2024_00158",  # 지역별 전월세 전환율
        "A_2024_00159",
        "A_2024_00160",
        "A_2024_00161",  # 규모별 전월세 전환율
        "A_2024_00634",
        "A_2024_00635",  # 오피스텔 전월세전환율 (2020년7월~2023년12월, 2018년~2020년6월)
        "A_2024_00636",
        "A_2024_00637",  # 오피스텔 수익률 (2020년7월~2023년12월, 2018년~2020년6월)
    }
)
# Index tables (items in 지수) published without any header (no stated basis):
INDEX_WITHOUT_HEADER = frozenset(
    {
        "A_2024_00186",  # (월) 규모별 매매지수_연립/다세대
        "T247493131863202",  # (월) 규모별 매매지수_아파트
        "T247783131877418",  # (월) 규모별 전세지수_아파트
    }
)
# A rate/level table's free-text header (e.g. "단위 : 호"): the label alphabet plus ':'.
HEADER = re.compile(r"[가-힣A-Za-z0-9 .>·,()%~/_+\-㎡&\[\]:]{1,60}")
LABEL_SOURCE, LABEL_FILLED, LABEL_UNRESOLVED = (
    "source",
    "classification_list",
    "unresolved",
)

# Reading families for the card: matched on the frozen table name in this order; anything
# unmatched stops the derivation so a new kind of table is reviewed before it is published.
FAMILIES = (
    ("officetel", "오피스텔 가격동향", ("오피스텔",)),
    ("commercial", "상업용부동산 임대동향", ("임대동향",)),
    ("housing_conversion", "주택 전월세 전환율", ("전월세 전환율",)),
    ("transactions", "부동산 거래현황", ("거래현황",)),
    ("presale", "분양가격", ("분양가격",)),
    ("housing_supply", "주택 공급·미분양", ("미분양", "인허가", "준공", "착공")),
    (
        "housing_monthly",
        "주택가격동향(월간)",
        ("매매가격지수_", "전세가격지수_", "월세가격지수_"),
    ),
    (
        "housing_transaction",
        "공동주택 지역별·규모별 지수·가격",
        ("매매지수_", "전세지수_", "중위가격_", "평균가격_"),
    ),
)


# --- specifications from the frozen target list -------------------------------------------------


def kind_of(unit):
    require(type(unit) is str and unit.strip() != "", "Frozen item without a unit")
    return "index" if unit == "지수" else "rate" if unit == "%" else "level"


def family_of(name):
    for family, _, needles in FAMILIES:
        if any(n in name for n in needles):
            return family
    raise Invalid(f"Frozen table name has no reading family: {name}")


def derive_specs(doc):
    """The packaged specification, derived only from the frozen target list."""
    require(
        isinstance(doc, dict) and isinstance(doc.get("targets"), list),
        "Unexpected target list",
    )
    tables = {}
    for target in doc["targets"]:
        if target.get("collector") != "rone" or target.get("category") not in (
            "B",
            "D",
        ):
            continue
        table = target["identifier"]
        if table in WEEKLY_TABLES or "cycles" not in target or "axes" not in target:
            continue  # Weekly tables have their own collector; rows without an R-ONE table ID are not tables.
        require(
            re.fullmatch(r"[A-Z0-9_]{1,40}", table) is not None and table not in tables,
            "Invalid table ID",
        )
        axes = target["axes"]
        items = [list(item) for item in axes["I"]["top"]]
        require(
            len(items) == axes["I"]["count"] > 0
            and len({i[0] for i in items}) == len(items),
            "Frozen item list is incomplete or ambiguous",
        )
        kinds = {kind_of(unit) for _, unit in items}
        require(len(kinds) == 1, f"Mixed item kinds in {table}")
        cycles = {c: list(w) for c, w in target["cycles"].items() if None not in w}
        skipped = sorted(c for c, w in target["cycles"].items() if None in w)
        require(
            bool(cycles) and set(cycles) <= set(CYCLES),
            f"Unsupported cycles in {table}",
        )
        for cycle, (first, last) in cycles.items():
            period_codes(cycle, first, last)
        hold = "공개 보류" in target["terms_attribution"] or "보류" in target.get(
            "hf_dataset", ""
        )
        catalog = [
            s
            for s in target["sources"]
            if re.fullmatch(r"https://www\.data\.go\.kr/data/[0-9]+/fileData\.do", s)
        ]
        require(
            target["sources"][0] == f"{SOURCE}{table}.do",
            "Frozen source is not the R-ONE table page",
        )
        tables[table] = {
            "name": target["name"],
            "category": target["category"],
            "family": family_of(target["name"]),
            "provider": target["provider"],
            "kind": kinds.pop(),
            "items": items,
            "cycles": cycles,
            "skipped_cycles": skipped,
            "cls_count": axes["C"]["count"],
            "grp_count": axes["G"]["count"],
            "hold": hold,
            "source_table_url": target["sources"][0],
            "source_catalog_url": catalog[0] if catalog else None,
        }
    return {"schema": SPEC_SCHEMA, "targets_version": TARGETS_VERSION, "tables": tables}


@lru_cache(maxsize=1)
def _packaged():
    doc = json_doc(read_metadata(SPEC_PATH, as_bytes=True).decode("utf-8"))
    require(
        doc.get("schema") == SPEC_SCHEMA
        and doc.get("targets_version") == TARGETS_VERSION,
        "Unexpected packaged table specification",
    )
    return doc["tables"]


def all_specs():
    return _packaged()


# Tables in collection/publication scope (held rows excluded). Tests replace this mapping.
TABLE_SPECS = {t: s for t, s in _packaged().items() if not s["hold"]}


def config_name(table):
    return table.lower()


def dense_per_period(spec):
    return len(spec["items"]) * max(1, spec["cls_count"]) * max(1, spec["grp_count"])


def label_tags(spec):
    return ("G", "C") if spec["grp_count"] else ("C",)


# --- periods ------------------------------------------------------------------------------------


def period_parts(cycle, code):
    require(
        cycle in CYCLES
        and type(code) is str
        and re.fullmatch(r"[0-9]{6}", code) is not None,
        "Invalid period code",
    )
    year, sub = int(code[:4]), int(code[4:])
    require(
        year >= 1900 and (sub == 0 if cycle == "YY" else 1 <= sub <= CYCLES[cycle]),
        "Invalid period code",
    )
    return year, sub


def source_period(cycle, code):
    """The source WRTTIME code of a frozen period code.

    The frozen list, unit names and journal write yearly periods as ``YYYY00``, but R-ONE
    identifies a yearly period by the bare year (``DTACYCLE_CD=YY&WRTTIME_IDTFR_ID=2022`` in the
    official developer guide). Requesting ``YYYY00`` and accepting only ``YYYY00`` stopped the first
    YY unit (A_2024_00346-YY201300) with "Invalid period code". Other cycles use the same
    six-digit code at the source.
    """
    year, _ = period_parts(cycle, code)
    return f"{year:04d}" if cycle == "YY" else code


def frozen_period(cycle, raw):
    """Strict inverse of :func:`source_period`: the frozen code of a source ``WRTTIME_IDTFR_ID``.

    Only the documented shape per cycle is accepted: ``YYYY`` for YY (a six-digit ``YYYY00`` from
    the source is as unknown as any other spelling) and ``YYYYMM``/``YYYYQQ``/``YYYYHH`` otherwise.
    """
    if cycle == "YY":
        require(
            type(raw) is str and re.fullmatch(r"[0-9]{4}", raw) is not None,
            "Invalid period code",
        )
        raw = f"{raw}00"
    period_parts(cycle, raw)
    return raw


def period_codes(cycle, first, last):
    year, sub = period_parts(cycle, first)
    end = period_parts(cycle, last)
    require((year, sub) <= end, "Period window ends before it starts")
    codes = []
    while (year, sub) <= end:
        codes.append(f"{year:04d}{sub:02d}")
        if cycle == "YY":
            year += 1
        elif sub == CYCLES[cycle]:
            year, sub = year + 1, 1
        else:
            sub += 1
    return codes


def period_start(cycle, code):
    year, sub = period_parts(cycle, code)
    if cycle == "YY":
        return date(year, 1, 1)
    return date(year, (sub - 1) * (12 // CYCLES[cycle]) + 1, 1)


def period_ended(cycle, code, today):
    year, sub = period_parts(cycle, code)
    if cycle == "YY" or sub == CYCLES[cycle]:
        following = date(year + 1, 1, 1)
    else:
        following = period_start(cycle, f"{year:04d}{sub + 1:02d}")
    return following <= today


def label_matches(cycle, label, code):
    """WRTTIME_DESC is preserved raw; monthly labels must name the month, others the year."""
    from .rone_land import month_label_matches

    if cycle == "MM":
        return month_label_matches(label, code)
    return (
        type(label) is str
        and len(label) <= 30
        and LABEL.fullmatch(label) is not None
        and code[:4] in label
    )


# --- request units ------------------------------------------------------------------------------


def units(table, unit_rows=UNIT_ROWS, specs=None):
    """[(unit name, cycle, periods)] in a fixed order: cycles sorted, periods ascending, blocked."""
    spec = (TABLE_SPECS if specs is None else specs)[table]
    per_unit = max(1, unit_rows // dense_per_period(spec))
    out = []
    for cycle in sorted(spec["cycles"]):
        codes = period_codes(cycle, *spec["cycles"][cycle])
        for i in range(0, len(codes), per_unit):
            block = codes[i : i + per_unit]
            out.append((f"{table}-{cycle}{block[0]}", cycle, block))
    return out


def unit_budget(spec, periods):
    return max(1, math.ceil(len(periods) * dense_per_period(spec) / PAGE_SIZE))


def meta_params(table):
    return {"STATBL_ID": table, "pSize": 5}


def data_params(table, cycle, periods):
    return {
        "STATBL_ID": table,
        "DTACYCLE_CD": cycle,
        "START_WRTTIME": source_period(cycle, periods[0]),
        "END_WRTTIME": source_period(cycle, periods[-1]),
        "pSize": PAGE_SIZE,
    }


def plan(unit_rows=UNIT_ROWS):
    """Keyless call plan with the dense (catalogue ceiling) call estimate; no network, no key."""
    tables, total_units = {}, 0
    for table, spec in TABLE_SPECS.items():
        blocks = units(table, unit_rows)
        first = blocks[0]
        tables[table] = {
            "config": config_name(table),
            "kind": spec["kind"],
            "family": spec["family"],
            "cycles": spec["cycles"],
            "skipped_cycles": spec["skipped_cycles"],
            "units": len(blocks),
            "estimated_calls": 1 + sum(unit_budget(spec, p) for _, _, p in blocks),
            "requests": [
                url(META, meta_params(table), 1, "***"),
                url(DATA, data_params(table, first[1], first[2]), 1, "***"),
            ],
        }
        total_units += len(blocks)
    held = sorted(t for t, s in all_specs().items() if s["hold"])
    return {
        "tables": tables,
        "table_count": len(tables),
        "units": total_units,
        "unit_rows": unit_rows,
        "estimated_calls": sum(t["estimated_calls"] for t in tables.values()),
        "held_tables": held,
        "note": "Dense catalogue ceiling at pSize 1000 (axis Cartesian product); actual rows are usually fewer.",
    }


# --- projection and validation ------------------------------------------------------------------


def cycles_of(meta):
    value = meta.get("DTACYCLE_CD")
    require(
        type(value) is str
        and re.fullmatch(r" *[A-Z]{2}(?: *, *[A-Z]{2})* *", value) is not None,
        "Invalid table cycle metadata",
    )
    return [c.strip() for c in value.split(",")]


def basis(header):
    """(base period text, base value text) of an index header ``기준시점 : <period> = <value>``."""
    match = (
        BASIS.fullmatch(header) if type(header) is str and len(header) <= 100 else None
    )
    require(
        match is not None
        and LABEL.fullmatch(match[1]) is not None
        and any(c in "123456789" for c in match[2]),
        "Index table header lacks a recognizable basis (기준시점 : … = value)",
    )
    return match[1], match[2]


def basis_like(header):
    return type(header) is str and ("=" in header or "기준" in header)


def no_header(header):
    return header is None or header == ""


def check_header(header, kind, table=None):
    if kind == "index":
        if table in INDEX_WITHOUT_HEADER and no_header(header):
            return  # Reviewed: published without a basis; base columns stay empty (basis_missing).
        basis(header)
    elif basis_like(header):
        # The frozen units say rate/level; a basis header is accepted only for reviewed tables and
        # never fills base columns. Anywhere else it means the table is not what was frozen.
        require(
            table in RATE_WITH_BASIS_HEADER,
            "Rate/level table carries an index basis header; refusing to treat an index as a rate or level",
        )
        basis(header)
    else:
        require(
            no_header(header) or (type(header) is str and HEADER.fullmatch(header)),
            "Rate/level table carries an index basis header; refusing to treat an index as a rate or level",
        )


def validate_meta(meta, table):
    spec = TABLE_SPECS[table]
    name = meta.get("STATBL_NM")
    require(
        meta.get("STATBL_ID") == table
        and meta.get("TOP_ORG_NM") == "한국부동산원"
        and meta.get("OPEN_STATE") == "Y"
        and type(name) is str
        and len(name) <= 80
        and name.strip(" ") == spec["name"],
        f"Unexpected table metadata for {table}",
    )
    cycles_of(meta)
    require(
        type(meta.get("STAT_ID")) is str
        and re.fullmatch(r"[A-Za-z0-9_]{1,40}", meta["STAT_ID"]) is not None,
        "Invalid source STAT_ID",
    )
    check_header(meta.get("RPSTUI_NM"), spec["kind"], table)


def meta_rows(rows, table):
    """{cycle: the single metadata row listing that cycle} for every frozen cycle of the table."""
    for row in rows:
        validate_meta(row, table)
    found = {}
    for cycle in TABLE_SPECS[table]["cycles"]:
        matching = [row for row in rows if cycle in cycles_of(row)]
        require(
            len(matching) == 1,
            f"Cannot identify the table's single {cycle} metadata row",
        )
        found[cycle] = matching[0]
    return found


def identity(row, table, cycle, periods):
    """(item, group, class, frozen period code) of a row inside the requested table/cycle/periods."""
    require(
        row.get("STATBL_ID") == table and row.get("DTACYCLE_CD") == cycle,
        "R-ONE row outside requested table/cycle/period",
    )
    period = frozen_period(cycle, row.get("WRTTIME_IDTFR_ID"))
    require(period in periods, "R-ONE row outside requested table/cycle/period")
    return (*_axis_ids(row, TABLE_SPECS[table]), period)


def _axis_ids(row, spec):
    if spec["grp_count"]:
        group = safe_id(row.get("GRP_ID"))
    else:
        require(
            row.get("GRP_ID") in (None, "")
            and all(row.get(f) in (None, "") for f in ("GRP_NM", "GRP_FULLNM")),
            "Unexpected group dimension",
        )
        group = ""
    return safe_id(row.get("ITM_ID")), group, safe_id(row.get("CLS_ID"))


def label_fields(spec):
    return ["CLS_NM", "CLS_FULLNM"] + (
        ["GRP_NM", "GRP_FULLNM"] if spec["grp_count"] else []
    )


def table_payload(service, count, rows, table):
    """Private projection of a validated page (the weekly/land envelope and rules)."""
    require(table in TABLE_SPECS, "Table outside the frozen R-ONE scope")
    spec = TABLE_SPECS[table]
    if service == META:
        for row in rows:
            validate_meta(row, table)
        return encode_payload(service, count, rows, META_FIELDS, ("UI_NM", "RPSTUI_NM"))
    require(service == DATA, "Unexpected R-ONE service")
    labels = [(name, False) for name in ("ITM_NM", "ITM_FULLNM", "UI_NM")]
    labels.extend((name, True) for name in label_fields(spec))
    for row in rows:
        cycle = row.get("DTACYCLE_CD")
        require(cycle in spec["cycles"], "R-ONE row outside the frozen cycles")
        period = frozen_period(cycle, row.get("WRTTIME_IDTFR_ID"))
        require(
            row.get("STATBL_ID") == table,
            "R-ONE row outside requested table/cycle/period",
        )
        _axis_ids(row, spec)
        require(
            label_matches(cycle, row.get("WRTTIME_DESC"), period),
            "Invalid or mismatched source period label",
        )
        for name, optional in labels:
            value = row.get(name)
            require(
                (optional and value is None)
                or (type(value) is str and LABEL.fullmatch(value) is not None),
                "Invalid source classification, item, or unit label",
            )
        require("DTA_VAL" in row, "Missing DTA_VAL field")
        value = row["DTA_VAL"]
        require(
            value is None
            or (type(value) is str and value in MISSING)
            or (
                type(value) in (int, str, NumberToken)
                and len(str(value)) <= 128
                and NUMBER.fullmatch(str(value))
            ),
            "Invalid raw source value",
        )
    return encode_payload(service, count, rows, DATA_FIELDS)


def published(value):
    return value is not None and not (type(value) is str and value in MISSING)


def check_unit(table, cycle, periods, last):
    """Semantic checks of one complete unit; raises before the unit is journaled."""
    spec = TABLE_SPECS[table]
    frozen = {name: unit for name, unit in spec["items"]}

    def check(rows):
        items = {}
        for row in rows:
            name, unit = row.get("ITM_NM"), row.get("UI_NM")
            require(
                name in frozen and frozen[name] == unit,
                "Item or unit outside the frozen item list",
            )
            require(
                items.setdefault(safe_id(row.get("ITM_ID")), name) == name,
                "Item ID maps to different items",
            )
        require(
            len(set(items.values())) == len(items), "Item name maps to different IDs"
        )
        codes = [frozen_period(cycle, row["WRTTIME_IDTFR_ID"]) for row in rows]
        require(
            all(
                label_matches(cycle, row.get("WRTTIME_DESC"), code)
                for row, code in zip(rows, codes)
            ),
            "Invalid or mismatched source period label",
        )
        require(
            set(codes) == set(periods), "A requested period is missing from the unit"
        )
        # Older periods may carry gaps; the table's last frozen period must have published values.
        require(
            not last
            or any(
                published(row.get("DTA_VAL"))
                for row, code in zip(rows, codes)
                if code == periods[-1]
            ),
            "Latest frozen period lacks any published value",
        )
        return len(rows)

    return check


def null_labels(rows, spec):
    fields = label_fields(spec)
    return any(row.get(f) is None for row in rows for f in fields)


# --- collection ---------------------------------------------------------------------------------


def resume_scope(unit_rows):
    return {
        "schema": JOURNAL_SCHEMA,
        "targets_version": TARGETS_VERSION,
        "page_size": PAGE_SIZE,
        "unit_rows": unit_rows,
        "api": API,
        "tables": {
            t: {"cycles": s["cycles"], "items": s["items"], "kind": s["kind"]}
            for t, s in TABLE_SPECS.items()
        },
    }


def validate_windows(observed):
    today = observed.astimezone(KST).date()
    for spec in TABLE_SPECS.values():
        for cycle, (_, last) in spec["cycles"].items():
            require(
                period_ended(cycle, last, today), "A frozen period has not ended yet"
            )


def collect(raw_dir, client, observed, *, unit_rows=UNIT_ROWS):
    """Collect every in-scope table into ``raw_dir``; resumable from ``.<raw_dir>.partial``.

    Same rules as the land collector: a unit is journaled only after its pages are written and
    its checks pass; journaled units are re-validated offline on resume; a table with remaining
    units first re-reads its metadata and, if its definition or basis header changed, all of its
    units are discarded and collected again. A different scope stops without calls. When this
    run's budget cannot cover the next unit it stops cleanly with ``complete: false``.
    """
    from .rone_land import dictionary_prefix, dictionary_unit

    require(
        type(unit_rows) is int and MIN_UNIT_ROWS <= unit_rows <= MAX_UNIT_ROWS,
        "Invalid unit size",
    )
    validate_windows(observed)
    validate_cap(client.cap, (MIN_CALLS, MAX_CALLS))
    raw_dir = checked_path(raw_dir)
    require(not raw_dir.exists(), "Raw target must be new")
    raw_dir.parent.mkdir(parents=True, exist_ok=True)
    work = partial_dir(raw_dir)
    journal = open_journal(work, "tables", observed, resume_scope(unit_rows))
    journal_path, stage = work / "journal.json", work / "pages"
    plans = {table: units(table, unit_rows) for table in TABLE_SPECS}
    expected = [
        name
        for table, blocks in plans.items()
        for name in (f"{table}-meta", *(b[0] for b in blocks))
    ]
    resumed = bool(journal["units"])
    incomplete = {
        t
        for t, blocks in plans.items()
        if any(b[0] not in journal["units"] for b in blocks)
    }

    requests = {}

    def unit(prefix, service, params, check, **options):
        return journal_unit(
            journal,
            journal_path,
            client,
            stage,
            prefix,
            service,
            params,
            check,
            receipts=requests,
            **options,
        )

    before = journal[
        "units"
    ].copy()  # Entries are replaced as a whole, so keep references.
    snapshots = {}
    try:
        for table, blocks in plans.items():
            refs, _, _ = unit(
                f"{table}-meta",
                META,
                meta_params(table),
                lambda rows, t=table: meta_rows(rows, t),
                live=resumed and table in incomplete,
                budget=1,
                one_page=True,
                invalidates=[dictionary_prefix(table), *(b[0] for b in blocks)],
            )
            snapshots[table] = {"meta": refs, "units": {}}
        for table, blocks in plans.items():
            spec, labels_needed = TABLE_SPECS[table], False
            finals = {
                cycle: max(i for i, b in enumerate(blocks) if b[1] == cycle)
                for cycle in spec["cycles"]
            }
            for index, (name, cycle, periods) in enumerate(blocks):
                refs, rows, _ = unit(
                    name,
                    DATA,
                    data_params(table, cycle, periods),
                    check_unit(table, cycle, periods, index == finals[cycle]),
                    budget=unit_budget(spec, periods),
                    identity=lambda row, t=table, c=cycle, p=periods: identity(
                        row, t, c, p
                    ),
                )
                snapshots[table]["units"][name] = refs
                labels_needed = labels_needed or null_labels(rows, spec)
            if labels_needed:
                snapshots[table]["classes"] = dictionary_unit(
                    journal,
                    journal_path,
                    client,
                    stage,
                    table,
                    label_tags(spec),
                    receipts=requests,
                )
    except CapReached:
        require(
            any(
                before.get(name) is not entry
                and re.fullmatch(
                    r"[A-Z0-9_]+-(?:(?:MM|QY|HY|YY)[0-9]{6}|classes)", name
                )
                is not None
                and (
                    name not in before or json_bytes(before[name]) != json_bytes(entry)
                )
                for name, entry in journal["units"].items()
            ),
            "--max-calls is too small to complete one request unit in this run",
        )
        return {
            "requests": client.call_count,
            "complete": False,
            "remaining_units": sum(name not in journal["units"] for name in expected),
        }
    manifest = json_bytes(
        {
            "schema_version": 2,
            "kind": SNAPSHOT_KIND,
            "requests": requests,
            "targets_version": TARGETS_VERSION,
            "unit_rows": unit_rows,
            "observed_at": journal["observed_at"],
            "tables": snapshots,
        }
    )
    text = manifest.decode("utf-8")
    require(
        runtime_redact(text, [client.key]) == text
        and redact(text, client.key.reveal()) == text,
        "Residual credential in snapshot index",
    )
    atomic_write(stage / "snapshot.json", manifest)
    wanted = {"snapshot.json"} | {
        ref["name"]
        for snapshot in snapshots.values()
        for refs in (
            snapshot["meta"],
            snapshot.get("classes", []),
            *snapshot["units"].values(),
        )
        for ref in refs
    }
    for path in stage.iterdir():
        if path.name not in wanted:
            require(
                path.is_file() and not path.is_symlink(),
                "Unexpected entry in R-ONE page directory",
            )
            path.unlink()
    _install_directory(stage, raw_dir, replace=False)
    shutil.rmtree(work)
    return {"requests": client.call_count, "complete": True, "remaining_units": 0}


# --- private snapshot -> public rows ------------------------------------------------------------


def load(raw):
    """Validate a complete snapshot's index and inventory.

    Data receipt totals and hashes are checked against the index here. Only
    iteration checks them against the stored bytes and projected source rows.
    """
    from .rone import read_pages
    from .rone_land import dictionary_prefix, dictionary_receipt, load_dictionary

    raw = checked_path(raw)
    manifest_path = checked_path(raw / "snapshot.json")
    require(manifest_path.resolve().parent == raw, "Invalid raw snapshot path")
    manifest_raw = read_metadata(manifest_path, as_bytes=True)
    snapshot = json_doc(manifest_raw.decode("utf-8"))
    require(
        isinstance(snapshot, dict)
        and snapshot.get("schema_version") in (1, 2)
        and snapshot.get("kind") == SNAPSHOT_KIND
        and snapshot.get("targets_version") == TARGETS_VERSION
        and isinstance(snapshot.get("tables"), dict)
        and set(snapshot["tables"]) == set(TABLE_SPECS),
        "Unexpected table snapshot version/scope",
    )
    unit_rows = snapshot.get("unit_rows")
    require(
        type(unit_rows) is int and MIN_UNIT_ROWS <= unit_rows <= MAX_UNIT_ROWS,
        "Invalid snapshot unit size",
    )
    observed = datetime.fromisoformat(snapshot["observed_at"])
    require(
        observed.utcoffset() == timedelta(0),
        "Snapshot observation timestamp is not UTC",
    )
    validate_windows(observed)
    names, tables = {"snapshot.json"}, {}
    request_names = set()
    for table in TABLE_SPECS:
        entry = snapshot["tables"][table]
        blocks = units(table, unit_rows)
        require(
            isinstance(entry, dict)
            and set(entry) <= {"meta", "units", "classes"}
            and isinstance(entry.get("units"), dict)
            and list(entry["units"]) == [b[0] for b in blocks],
            "Table snapshot units disagree with scope",
        )
        classes = None
        if "classes" in entry:
            row_counts = {}
            tags = label_tags(TABLE_SPECS[table])
            classes = load_dictionary(
                raw, entry["classes"], table, tags, row_counts=row_counts
            )
            require(
                all(
                    ref["name"].startswith(dictionary_prefix(table) + "-")
                    for ref in entry["classes"]
                ),
                "Invalid classification list reference",
            )
            prefix = dictionary_prefix(table)
            request_names.add(prefix)
            verify_receipt(
                snapshot.get("requests"),
                prefix,
                dictionary_receipt(table, entry["classes"], row_counts, tags),
            )
            names.update(ref["name"] for ref in entry["classes"])
        prefix = f"{table}-meta"
        headers = read_pages(
            raw,
            entry["meta"],
            prefix,
            META,
            5,
            names,
            projection=table if snapshot["schema_version"] == 2 else None,
        )
        meta = meta_rows(headers, table)
        verify_receipt(
            snapshot.get("requests"),
            prefix,
            request_receipt(META, meta_params(table), entry["meta"], len(headers)),
        )
        request_names.add(prefix)
        for key, cycle, periods in blocks:
            request_names.add(key)
            verify_data_index(
                snapshot.get("requests"),
                key,
                data_params(table, cycle, periods),
                entry["units"][key],
                names,
                minimum=len(periods),
            )
        tables[table] = {
            "meta": meta,
            "units": entry["units"],
            "blocks": blocks,
            "classes": classes,
        }
    require(
        {p.name for p in raw.iterdir()} == names,
        "Unexpected files or missing files in private table snapshot",
    )
    receipts = snapshot_receipts(snapshot, request_names)
    observed_iso = observed.astimezone(timezone.utc).isoformat(timespec="seconds")
    return {
        "raw": raw,
        "requests": receipts,
        "release_id": f"tables-{digest(manifest_raw)[:20]}",
        "observed_at": observed_iso,
        "retrieved_on_kst": observed.astimezone(KST).date().isoformat(),
        "unit_rows": unit_rows,
        "tables": tables,
    }


def _order(row):
    return (
        row["dtacycle_cd"],
        row["period_raw"],
        len(row["itm_id"]),
        row["itm_id"],
        len(row["grp_id"] or ""),
        row["grp_id"] or "",
        len(row["cls_id"]),
        row["cls_id"],
    )


def iter_units(snapshot, table):
    """Yield (unit name, public rows) for one table, each unit re-validated from hashed pages."""
    from .rone import exact_value, read_pages

    spec, entry = TABLE_SPECS[table], snapshot["tables"][table]
    blocks = entry["blocks"]
    finals = {
        cycle: max(i for i, b in enumerate(blocks) if b[1] == cycle)
        for cycle in spec["cycles"]
    }
    for index, (name, cycle, periods) in enumerate(blocks):
        rows = read_pages(
            snapshot["raw"],
            entry["units"][name],
            name,
            DATA,
            PAGE_SIZE,
            set(),
            projection=table if snapshot["requests"] is not None else None,
            identity=lambda row: identity(row, table, cycle, periods),
        )
        check_unit(table, cycle, periods, index == finals[cycle])(rows)
        verify_receipt(
            snapshot["requests"],
            name,
            request_receipt(
                DATA,
                data_params(table, cycle, periods),
                entry["units"][name],
                len(rows),
            ),
        )
        require(
            entry["classes"] is not None or not null_labels(rows, spec),
            "Null classification label without a recorded classification list",
        )
        header = entry["meta"][cycle].get("RPSTUI_NM")
        indexed = spec["kind"] == "index" and not no_header(header)
        base_period, base_value = basis(header) if indexed else (None, None)
        out = []
        for row in rows:
            item, group, cls, period = identity(row, table, cycle, periods)
            raw_value, value, missing = exact_value(row["DTA_VAL"])
            labels = {}
            for prefix, tag in (
                (("GRP", "G"), ("CLS", "C")) if spec["grp_count"] else (("CLS", "C"),)
            ):
                code = group if prefix == "GRP" else cls
                pair, source = (
                    [row.get(f"{prefix}_NM"), row.get(f"{prefix}_FULLNM")],
                    LABEL_SOURCE,
                )
                if None in pair:
                    known = entry["classes"][tag].get(code)
                    if known is None:
                        source = LABEL_UNRESOLVED
                    else:
                        pair = [
                            given if given is not None else listed
                            for given, listed in zip(pair, known)
                        ]
                        source = LABEL_FILLED
                labels[prefix] = (*pair, source)
            grp_nm, grp_full, grp_source = labels.get("GRP", (None, None, None))
            cls_nm, cls_full, cls_source = labels["CLS"]
            out.append(
                dict(
                    zip(
                        COLUMNS,
                        (
                            table,
                            entry["meta"][cycle]["STATBL_NM"],
                            cycle,
                            item,
                            row["ITM_NM"],
                            row["ITM_FULLNM"],
                            group or None,
                            grp_nm,
                            grp_full,
                            cls,
                            cls_nm,
                            cls_full,
                            grp_source,
                            cls_source,
                            row["WRTTIME_IDTFR_ID"],
                            period_start(cycle, period),
                            row["WRTTIME_DESC"],
                            raw_value,
                            value,
                            row["UI_NM"],
                            spec["kind"],
                            header if indexed else None,
                            base_period,
                            Decimal(base_value) if base_value is not None else None,
                            missing,
                            None,
                            snapshot["observed_at"],
                            snapshot["release_id"],
                        ),
                        strict=True,
                    )
                )
            )
        yield name, sorted(out, key=_order)


def summarize(snapshot):
    """One validation pass per table: counts, item IDs, windows and the exact decimal shape."""
    summary, shapes = {}, {}
    for table, spec in TABLE_SPECS.items():
        rows = missing = filled = unresolved = 0
        groups, classes, items = set(), set(), {}
        scale = places = 0
        for _, batch in iter_units(snapshot, table):
            for row in batch:
                rows += 1
                missing += row["value"] is None
                for axis in ("grp_label_source", "cls_label_source"):
                    filled += row[axis] == LABEL_FILLED
                    unresolved += row[axis] == LABEL_UNRESOLVED
                groups.add(row["grp_id"])
                classes.add(row["cls_id"])
                require(
                    items.setdefault(row["itm_id"], (row["itm_nm"], row["unit_raw"]))
                    == (row["itm_nm"], row["unit_raw"]),
                    "Item ID maps to different items across units",
                )
                for number in (row["value"], row["base_value"]):
                    if number is not None:
                        t = number.as_tuple()
                        scale = max(scale, -t.exponent)
                        places = max(places, len(t.digits) + t.exponent)
        require(
            len({v[0] for v in items.values()}) == len(items),
            "Item name maps to different IDs across units",
        )
        precision = max(1, places + scale)
        require(precision <= 76, "Exact values exceed Parquet decimal capacity")
        shapes[table] = (precision, scale)
        meta = snapshot["tables"][table]["meta"]
        cycles = {
            c: {
                "period_start": w[0],
                "period_end": w[1],
                "period_count": len(period_codes(c, *w)),
            }
            for c, w in sorted(spec["cycles"].items())
        }
        seen = {name for name, _ in items.values()}
        summary[table] = {
            "statbl_id": table,
            "statbl_nm": spec["name"],
            "config": config_name(table),
            "category": spec["category"],
            "family": spec["family"],
            "dtacycle_cd": ",".join(cycles),
            "cycles": cycles,
            "skipped_cycles": spec["skipped_cycles"],
            "stat_id": meta[next(iter(cycles))]["STAT_ID"],
            "value_kind": spec["kind"],
            "items": [
                {"itm_id": i, "itm_nm": n, "unit_raw": u}
                for i, (n, u) in sorted(items.items(), key=lambda x: (len(x[0]), x[0]))
            ],
            "items_not_observed": [
                name for name, _ in spec["items"] if name not in seen
            ],
            "basis_raw": {c: meta[c].get("RPSTUI_NM") for c in cycles}
            if spec["kind"] == "index"
            else None,
            **header_notes(spec, {c: meta[c].get("RPSTUI_NM") for c in cycles}),
            "rows": rows,
            "missing_rows": missing,
            "labels_from_classification_list": filled,
            "labels_unresolved": unresolved,
            "grp_count": len(groups - {None}) if spec["grp_count"] else None,
            "cls_count": len(classes),
            "source_table_url": spec["source_table_url"],
            "source_catalog_url": spec["source_catalog_url"],
            "provider": spec["provider"],
            "targets_version": TARGETS_VERSION,
            "retrieved_on_kst": snapshot["retrieved_on_kst"],
            "release_id": snapshot["release_id"],
            "observed_at": snapshot["observed_at"],
        }
    return summary, shapes


def header_notes(spec, headers):
    """Metadata keys present only for reviewed header exceptions (other tables' metadata is unchanged)."""
    if spec["kind"] != "index" and any(basis_like(h) for h in headers.values()):
        return {"header_conflict": True, "source_header_raw": headers}
    if spec["kind"] == "index" and any(no_header(h) for h in headers.values()):
        return {"basis_missing": True}
    return {}


def write_parquet(path, snapshot, table, shape, *, batch_rows=65536):
    """Stream one table to Parquet in unit order; deterministic for a pinned PyArrow."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    precision, scale = shape
    decimal = (pa.decimal128 if precision <= 38 else pa.decimal256)(precision, scale)
    types = {
        "period_start": pa.date32(),
        "value": decimal,
        "base_value": decimal,
        "source_published_at": pa.timestamp("s", tz="UTC"),
        "observed_at": pa.timestamp("s", tz="UTC"),
    }
    schema = pa.schema([(c, types.get(c, pa.string())) for c in COLUMNS])
    observed = datetime.fromisoformat(snapshot["observed_at"])
    buffer = []
    with pq.ParquetWriter(
        path, schema, compression="zstd", use_dictionary=True
    ) as writer:
        for _, rows in iter_units(snapshot, table):
            buffer.extend({**row, "observed_at": observed} for row in rows)
            if len(buffer) >= batch_rows:
                writer.write_table(pa.Table.from_pylist(buffer, schema=schema))
                buffer = []
        if buffer:
            writer.write_table(pa.Table.from_pylist(buffer, schema=schema))


def compare(previous, current):
    """Compare two table snapshots unit by unit; differences are not approved corrections."""
    old, new = load(previous), load(current)
    require(old["unit_rows"] == new["unit_rows"], "Snapshots use different unit sizes")
    fields = ("STATBL_NM", "STAT_ID", "RPSTUI_NM")
    for table in TABLE_SPECS:
        for cycle in TABLE_SPECS[table]["cycles"]:
            require(
                all(
                    old["tables"][table]["meta"][cycle].get(f)
                    == new["tables"][table]["meta"][cycle].get(f)
                    for f in fields
                ),
                "Series definition changed; manual review required",
            )
    entered = expired = 0
    revised = []

    def cells(rows):
        return {
            (
                r["dtacycle_cd"],
                r["period_raw"],
                r["itm_id"],
                r["grp_id"],
                r["cls_id"],
            ): (r["value"], r["missing_reason"])
            for r in rows
        }

    for table in TABLE_SPECS:
        for (name, before), (_, after) in zip(
            iter_units(old, table), iter_units(new, table), strict=True
        ):
            a, b = cells(before), cells(after)
            entered += len(b.keys() - a.keys())
            expired += len(a.keys() - b.keys())
            revised.extend(
                (table, *k)
                for k in sorted(
                    a.keys() & b.keys(), key=lambda k: tuple(x or "" for x in k)
                )
                if a[k] != b[k]
            )
    return {
        "entered_rows": entered,
        "expired_rows": expired,
        "revised_count": len(revised),
        "revised_keys": [list(k) for k in revised[:100]],
    }


def write_spec_file(targets_path, out=SPEC_PATH):
    """Maintainer helper: regenerate the packaged spec from the frozen target list (no network)."""
    out.write_bytes(
        json_bytes(derive_specs(json.loads(Path(targets_path).read_bytes())))
    )
