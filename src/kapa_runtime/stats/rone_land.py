# SPDX-License-Identifier: AGPL-3.0-only
"""R-ONE monthly land price change rates (지가변동률): resumable collector and private snapshot reader.

Scope is the frozen data-target list v0.1.0 (``docs/data-targets/targets-0.1.0.json``): the three
monthly tables "(월) 지역별/용도지역별/이용상황별 지가변동률", cycle ``MM`` from 200501, all
classifications, only the change-rate item (the regional table's 누계 item is out of scope). A
change rate is a percentage, never an index: no basis date or base value is derived for it.

Only the operator runs a real collection. One request unit is one table-month (all regions and
classes, paginated at 1,000 rows); the unit is journaled only after its pages are written and
its semantic checks pass, using the same journal machinery as the weekly collector.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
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
    CapReached,
    Invalid,
    NumberToken,
    StaleCheckpoint,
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

# Identifiers, item names and catalogue links: frozen targets v0.1.0 (identifier, axes.I, sources);
# item ID and survey name: the 2026-12-08 keyless R-ONE catalogue snapshot (item_id 100001).
LAND_TABLES = {
    "A_2024_00903": {
        "config": "land_region",
        "name": "(월) 지역별 지가변동률",
        "item_id": "100001",
        "item_name": "변동률",
        "axis": "CLS",
        "class_axis": None,
        "catalog": "15043975",
        "pages": 6,
    },
    "A_2024_00007": {
        "config": "land_zoning",
        "name": "(월) 용도지역별 지가변동률",
        "item_id": "100001",
        "item_name": "지가변동률",
        "axis": "GRP",
        "class_axis": "용도지역",
        "catalog": "15112264",
        "pages": 7,
    },
    "A_2024_00008": {
        "config": "land_use",
        "name": "(월) 이용상황별 지가변동률",
        "item_id": "100001",
        "item_name": "지가변동률",
        "axis": "GRP",
        "class_axis": "이용상황",
        "catalog": "15112265",
        "pages": 4,
    },
}
SURVEY = "전국지가변동률조사"
START_MONTH = "200501"
PAGE_SIZE = 1000
MIN_CALLS, MAX_CALLS = 1, 5000
UNIT = "%"
NATIONWIDE = "전국"
JOURNAL_SCHEMA = "rone-land-journal/1"
SNAPSHOT_KIND = "rone-land-monthly"
SOURCE = "https://www.reb.or.kr/r-one/portal/stat/easyStatPage/"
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
    "period_month",
    "period_desc_raw",
    "value_raw",
    "value",
    "unit_raw",
    "missing_reason",
    "source_published_at",
    "observed_at",
    "release_id",
)
LABEL = re.compile(r"[가-힣A-Za-z0-9 .>·,()%~/_+\-]{1,100}")
# R-ONE's keyless classification list (statistics-table item list per axis tag), as used for the
# frozen 2026-12-08 catalogue reference (`_orchestrator/rone-stats/rone_catalog.py`, catalog-dimensions.json):
# POST statblId=<table>&itmTag=C|G -> {"data": [{statblId, itmTag, datano, viewItmNm, viewItmFullnm, ...}]}.
CLASSIFICATION_LIST = "https://www.reb.or.kr/r-one/portal/stat/statEasyItmJson.do"
# Label provenance per row and axis.
LABEL_SOURCE, LABEL_FILLED, LABEL_UNRESOLVED = (
    "source",
    "classification_list",
    "unresolved",
)
# A reviewed, inferred name for an ID that neither the data rows nor the classification list ever named.
LABEL_CURATED = "curated_inference"
# Reviewed curated-name tables, by version, keyed by (table, axis, ID). A table version is immutable once a
# card edition names it: builds and verification of that edition reproduce its labels exactly. A new or
# corrected inference is a new version (and a new card edition). Each name applies only where the source
# row's name is null and the classification list has no unique name; every other unnamed ID stays
# `unresolved`. Evidence was checked against the 200501~202610 snapshot (observed 2026-12-13).
_JN_SI = (
    "ID가 전남 첫 시(목포시 {first}) 바로 앞이고, 이름이 있는 다른 도의 시지역·군지역 쌍({pairs})처럼 "
    "201210부터 나온다(전남 쌍만 원천 이름이 없다). 202606 뒤 끊긴 시점은 2026-07 전남광주 개편과 같다. "
)
CURATED_LABELS = {
    "2026-12-15": {
        ("A_2024_00903", "CLS", "510287"): {
            "nm": "시지역",
            "fullnm": "전남광주>전남>시지역",
            "reviewed": "2026-12-15",
            "evidence": _JN_SI.format(
                first="510289", pairs="경기 510133·510134, 전북 510263·510264 등"
            )
            + "201210~202606 165개월 모두 전남 5개 시 값 범위 안이고 시 단순평균과의 RMS 0.015(군 평균과 0.051), "
            "전남(500026) 값이 510287·510288 사이(163/165개월)이며 시지역 쪽 가중치가 0.53~0.54로 안정적이다.",
        },
        ("A_2024_00903", "CLS", "510288"): {
            "nm": "군지역",
            "fullnm": "전남광주>전남>군지역",
            "reviewed": "2026-12-15",
            "evidence": _JN_SI.format(
                first="510289", pairs="경기 510133·510134, 전북 510263·510264 등"
            )
            + "201210~202606 165개월 모두 전남 17개 군 값 범위 안이고 군 단순평균과의 RMS 0.009(시 평균과 0.049)다.",
        },
        ("A_2024_00903", "CLS", "510131"): {
            "nm": "세종",
            "fullnm": "세종>세종",
            "reviewed": "2026-12-15",
            "evidence": "201412~202312 109개월 값이 시도 세종(500020)과 모두 같다(109/109). ID가 울산 시군구"
            "(510125~510129)와 경기(510133~) 사이, 곧 시도 순서상 세종 자리의 시군구 단위이고 세종 동 계열"
            "(531637~)과 같은 201412에 시작한다.",
        },
        ("A_2024_00903", "CLS", "510073"): {
            "nm": "군위군(연결)",
            "fullnm": "대구>군위군(연결)",
            "reviewed": "2026-12-15",
            "evidence": "202101~202306 30개월은 경북>(구)군위군(510332)과, 202307~202312 6개월은 대구>군위군(510072)과 "
            "값이 모두 같다(30/30, 6/6). 군위군은 2023-07-01 경북에서 대구로 편입되었고 ID가 대구>군위군 "
            "바로 다음이다. 편입 전후를 원천이 이어 붙인 계열로 본다.",
        },
        ("A_2024_00007", "GRP", "910285"): {
            "nm": "시지역",
            "fullnm": "전남광주>전남>시지역",
            "reviewed": "2026-12-15",
            "evidence": _JN_SI.format(
                first="910287", pairs="경기 910131·910132, 전북 910261·910262 등"
            )
            + "용도지역별 1,515행에서 전남 시 평균과의 RMS 0.070(군 평균과 0.123)으로, 이름이 있는 도의 시지역 그룹과 "
            "같은 양상이다.",
        },
        ("A_2024_00007", "GRP", "910286"): {
            "nm": "군지역",
            "fullnm": "전남광주>전남>군지역",
            "reviewed": "2026-12-15",
            "evidence": _JN_SI.format(
                first="910287", pairs="경기 910131·910132, 전북 910261·910262 등"
            )
            + "용도지역별 1,515행에서 전남 군 평균과의 RMS 0.059(시 평균과 0.114)다.",
        },
        ("A_2024_00008", "GRP", "910285"): {
            "nm": "시지역",
            "fullnm": "전남광주>전남>시지역",
            "reviewed": "2026-12-15",
            "evidence": _JN_SI.format(
                first="910287", pairs="경기 910131·910132, 전북 910261·910262 등"
            )
            + "이용상황별 1,147행에서 전남 시 평균과의 RMS 0.045(군 평균과 0.214)다.",
        },
        ("A_2024_00008", "GRP", "910286"): {
            "nm": "군지역",
            "fullnm": "전남광주>전남>군지역",
            "reviewed": "2026-12-15",
            "evidence": _JN_SI.format(
                first="910287", pairs="경기 910131·910132, 전북 910261·910262 등"
            )
            + "이용상황별 1,155행에서 전남 군 평균과의 RMS 0.110(시 평균과 0.227)이다.",
        },
    },
}
# A percentage table carries no index basis; these are the only header spellings accepted.
RATE_HEADERS = (None, "", "%", "지수")


# --- months -----------------------------------------------------------------------------------


def month_date(period):
    require(
        isinstance(period, str) and re.fullmatch(r"[0-9]{6}", period) is not None,
        "Expected YYYYMM",
    )
    require(1 <= int(period[4:]) <= 12 and int(period[:4]) >= 1900, "Invalid month")
    return date(int(period[:4]), int(period[4:]), 1)


def month_code(day):
    return f"{day.year:04d}{day.month:02d}"


def month_window(start, end):
    first, last = month_date(start), month_date(end)
    require(first <= last, "End month precedes the first month")
    months, day = [], first
    while day <= last:
        months.append(month_code(day))
        day = (day.replace(day=28) + timedelta(days=4)).replace(day=1)
    return months


def validate_end_month(end, now, start=None):
    months = month_window(START_MONTH if start is None else start, end)
    # The month must have ended in KST; that is necessary, not proof of publication (operator confirms).
    today = now.astimezone(KST).date()
    require(month_date(end) < today.replace(day=1), "End month has not ended yet")
    return months


def month_label_matches(label, period):
    """WRTTIME_DESC spellings seen for monthly R-ONE tables; preserved raw, only checked here."""
    if type(label) is not str or len(label) > 20:
        return False
    day = month_date(period)
    text = label.strip()
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", text):
        try:
            return date.fromisoformat(text).replace(day=1) == day
        except ValueError:
            return False
    match = re.fullmatch(r"([0-9]{4})(?:[-./]|년 *)?([0-9]{1,2})(?:월|\.)?", text)
    return match is not None and (int(match[1]), int(match[2])) == (day.year, day.month)


# --- projection and validation ----------------------------------------------------------------


def cycles(meta):
    value = meta.get("DTACYCLE_CD")
    require(
        type(value) is str
        and re.fullmatch(r" *[A-Z]{2}(?: *, *[A-Z]{2})* *", value) is not None,
        "Invalid table cycle metadata",
    )
    return [c.strip() for c in value.split(",")]


def validate_meta(meta, table):
    spec = LAND_TABLES[table]
    name = meta.get("STATBL_NM")
    valid_names = (spec["name"], spec["name"].split(" ", 1)[1])
    require(
        meta.get("STATBL_ID") == table
        and meta.get("TOP_ORG_NM") == "한국부동산원"
        and meta.get("OPEN_STATE") == "Y"
        and type(name) is str
        and len(name) <= 64
        and name.strip(" ") in valid_names,
        f"Unexpected table metadata for {table}",
    )
    cycles(meta)
    require(
        type(meta.get("STAT_ID")) is str
        and re.fullmatch(r"[A-Za-z0-9_]{1,40}", meta["STAT_ID"]) is not None,
        "Invalid source STAT_ID",
    )
    header = meta.get("RPSTUI_NM")
    require(
        header in RATE_HEADERS
        or (type(header) is str and header.strip(" ") in ("%", "지수")),
        "Table header is not a percentage-rate header; refusing to treat an index as a change rate",
    )


def meta_row(rows, table):
    """The table's single monthly metadata row (other cycles may be listed separately)."""
    for row in rows:
        validate_meta(row, table)
    monthly = [row for row in rows if "MM" in cycles(row)]
    require(
        len(monthly) == 1,
        "Cannot identify the table's single monthly (MM) metadata row",
    )
    return monthly[0]


def identity(row, table, periods):
    spec = LAND_TABLES[table]
    require(
        row.get("STATBL_ID") == table
        and row.get("DTACYCLE_CD") == "MM"
        and row.get("WRTTIME_IDTFR_ID") in periods,
        "R-ONE row outside requested table/cycle/month",
    )
    require(
        safe_id(row.get("ITM_ID")) == spec["item_id"],
        "R-ONE item filter did not match the frozen item",
    )
    if spec["axis"] == "CLS":
        require(
            row.get("GRP_ID") in (None, "")
            and all(row.get(f) in (None, "") for f in ("GRP_NM", "GRP_FULLNM")),
            "Unexpected group dimension",
        )
        group = ""
    else:
        group = safe_id(row.get("GRP_ID"))
    return group, safe_id(row.get("CLS_ID")), row["WRTTIME_IDTFR_ID"]


def land_payload(service, count, rows, table):
    """Private projection of a validated monthly page (the weekly projection's envelope and rules)."""
    require(table in LAND_TABLES, "Table outside the frozen R-ONE scope")
    if service == META:
        for row in rows:
            validate_meta(row, table)
        return encode_payload(service, count, rows, META_FIELDS, ("UI_NM", "RPSTUI_NM"))
    require(service == DATA, "Unexpected R-ONE service")
    spec = LAND_TABLES[table]
    for row in rows:
        period = row.get("WRTTIME_IDTFR_ID")
        month_date(period)
        identity(row, table, [period])
        require(
            month_label_matches(row.get("WRTTIME_DESC"), period),
            "Invalid or mismatched source month label",
        )
        labels = ["CLS_NM", "CLS_FULLNM"] + (
            ["GRP_NM", "GRP_FULLNM"] if spec["axis"] == "GRP" else []
        )
        for name in ["ITM_NM", "ITM_FULLNM", "UI_NM", *labels]:
            value = row.get(name)
            # Only a region/class label may be null in the source (newly created regions); its ID is still
            # strict, and the build fills it from the classification list or marks it unresolved.
            require(
                (name in labels and value is None)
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


def label_axes(table):
    """(row field prefix, classification-list tag) for every labelled axis of a table."""
    return (
        (("CLS", "C"),)
        if LAND_TABLES[table]["axis"] == "CLS"
        else (("GRP", "G"), ("CLS", "C"))
    )


def null_labels(rows, table):
    return any(
        row.get(f"{prefix}_{part}") is None
        for row in rows
        for prefix, _ in label_axes(table)
        for part in ("NM", "FULLNM")
    )


def dictionary_payload(text, table, tag):
    """Canonical private projection of one classification list: [id, name, full name] in source order."""
    doc = json_doc(text)
    require(
        isinstance(doc, dict)
        and isinstance(doc.get("data"), list)
        and bool(doc["data"]),
        "Invalid or empty R-ONE classification list",
    )
    rows, skipped = [], 0
    for row in doc["data"]:
        require(
            isinstance(row, dict)
            and row.get("statblId") == table
            and row.get("itmTag") == tag,
            "Classification list does not belong to the requested table/axis",
        )
        code = safe_id(row.get("datano"))
        name, full = row.get("viewItmNm"), row.get("viewItmFullnm")
        if all(type(v) is str and LABEL.fullmatch(v) is not None for v in (name, full)):
            rows.append([code, name, full])
        else:
            skipped += (
                1  # An unusable label never fills a row; the ID then stays unresolved.
            )
    return json_bytes(
        {"statblId": table, "itmTag": tag, "rows": rows, "skipped": skipped}
    )


def parse_dictionary(payload, table, tag, *, row_counts=None):
    doc = json_doc(payload.decode("utf-8"))
    require(
        isinstance(doc, dict)
        and doc.get("statblId") == table
        and doc.get("itmTag") == tag
        and isinstance(doc.get("rows"), list)
        and type(doc.get("skipped")) is int
        and json_bytes(doc) == payload,
        "Invalid checkpointed classification list",
    )
    if row_counts is not None:
        row_counts[tag] = len(doc["rows"])
    names = {}
    for entry in doc["rows"]:
        require(
            isinstance(entry, list)
            and len(entry) == 3
            and all(type(v) is str for v in entry),
            "Invalid checkpointed classification list",
        )
        names.setdefault(safe_id(entry[0]), set()).add((entry[1], entry[2]))
    # Only an ID with exactly one name pair can fill a label. An ambiguous ID stays listed (as None) so that
    # a curated name never overrides names the source gave, even conflicting ones.
    return {
        code: pairs.pop() if len(pairs) == 1 else None for code, pairs in names.items()
    }


def dictionary_prefix(table):
    return f"{table}-classes"


def dictionary_request(table, tags=None):
    tags = [tag for _, tag in label_axes(table)] if tags is None else list(tags)
    return {
        "service": "statEasyItmJson",
        "url": CLASSIFICATION_LIST,
        "params": {"statblId": table, "itmTag": tags},
    }


def load_dictionary(stage, refs, table, tags=None, *, row_counts=None):
    """``tags`` defaults to the land table's labelled axes; other R-ONE tables pass their own."""
    tags = [tag for _, tag in label_axes(table)] if tags is None else list(tags)
    require(
        isinstance(refs, list) and len(refs) == len(tags),
        "Invalid classification list reference",
    )
    result = {}
    for page, (ref, tag) in enumerate(zip(refs, tags), 1):
        name = f"{dictionary_prefix(table)}-{page:03d}.json"
        require(
            isinstance(ref, dict)
            and ref.get("name") == name
            and type(ref.get("sha256")) is str,
            "Invalid classification list reference",
        )
        path = checked_path(stage / name)
        payload = (
            path.read_bytes() if path.is_file() and not path.is_symlink() else None
        )
        if payload is None or digest(payload) != ref["sha256"]:
            raise StaleCheckpoint(
                "Checkpointed classification list is missing or changed"
            )
        result[tag] = parse_dictionary(payload, table, tag, row_counts=row_counts)
    return result


def dictionary_receipt(table, refs, row_counts, tags=None):
    request = dictionary_request(table, tags)
    params = request["params"]
    return {
        "service": request["service"],
        "params": params,
        "pages": [
            {
                "name": ref["name"],
                "sha256": ref["sha256"],
                "itmTag": tag,
                "rows": row_counts[tag],
            }
            for ref, tag in zip(refs, params["itmTag"], strict=True)
        ],
    }


def dictionary_unit(
    journal, journal_path, client, stage, table, tags=None, *, receipts=None
):
    """Fetch (or replay) the table's classification lists as one journaled unit, after validation."""
    prefix, request = dictionary_prefix(table), dictionary_request(table, tags)
    entry = journal["units"].get(prefix)
    row_counts = {}
    if isinstance(entry, dict) and entry.get("request") == request:
        try:
            load_dictionary(
                stage,
                entry.get("pages"),
                table,
                request["params"]["itmTag"],
                row_counts=row_counts,
            )
            if receipts is not None:
                receipts[prefix] = dictionary_receipt(
                    table, entry["pages"], row_counts, tags
                )
            return entry["pages"]
        except Invalid:
            pass
    tags = request["params"]["itmTag"]
    if len(tags) > client.cap - client.call_count:
        raise CapReached("R-ONE call cap reached before the classification list")
    refs = []
    for page, tag in enumerate(tags, 1):
        payload = dictionary_payload(
            client.fetch_form(CLASSIFICATION_LIST, {"statblId": table, "itmTag": tag}),
            table,
            tag,
        )
        text = payload.decode("utf-8")
        require(
            runtime_redact(text, [client.key]) == text,
            "Residual credential in classification list",
        )
        name = f"{prefix}-{page:03d}.json"
        atomic_write(stage / name, payload)
        refs.append({"name": name, "sha256": digest(payload)})
        if receipts is not None:
            parse_dictionary(payload, table, tag, row_counts=row_counts)
    if receipts is not None:
        receipts[prefix] = dictionary_receipt(table, refs, row_counts, tags)
    journal["units"][prefix] = {"request": request, "pages": refs}
    atomic_write(journal_path, json_bytes(journal))
    return refs


def nationwide(row, table):
    prefix = "CLS" if LAND_TABLES[table]["axis"] == "CLS" else "GRP"
    return all(
        type(row.get(f)) is str and row[f].strip(" ") == NATIONWIDE
        for f in (f"{prefix}_NM", f"{prefix}_FULLNM")
    )


def published(value):
    return value is not None and not (type(value) is str and value in MISSING)


def check_period(table, period, latest):
    """Semantic checks of one complete table-month; raises before the unit is journaled."""
    spec = LAND_TABLES[table]

    def check(rows):
        for row in rows:
            require(
                row.get("ITM_NM") == row.get("ITM_FULLNM") == spec["item_name"],
                "Item name changed or missing",
            )
            require(row.get("UI_NM") == UNIT, "Unit is not percent")
            require(
                month_label_matches(row.get("WRTTIME_DESC"), period),
                "Investigation month disagrees with period",
            )
        national = [row for row in rows if nationwide(row, table)]
        require(bool(national), "Nationwide aggregate is missing from the table-month")
        if spec["axis"] == "CLS":
            require(len(national) == 1, "Ambiguous nationwide aggregate")
        else:
            require(
                len({safe_id(row.get("GRP_ID")) for row in national}) == 1,
                "Multiple nationwide region IDs",
            )
            classes = [safe_id(row.get("CLS_ID")) for row in national]
            require(len(classes) == len(set(classes)), "Ambiguous nationwide aggregate")
        # Older months may legitimately carry gaps; the requested latest month must be published.
        require(
            not latest or all(published(row.get("DTA_VAL")) for row in national),
            "Latest requested month lacks a published nationwide rate",
        )
        return len(rows)

    return check


# --- collection -------------------------------------------------------------------------------


def resume_scope(start, end):
    return {
        "schema": JOURNAL_SCHEMA,
        "start_month": start,
        "end_month": end,
        "cycle": "MM",
        "tables": {t: s["item_id"] for t, s in LAND_TABLES.items()},
        "page_size": PAGE_SIZE,
        "api": API,
    }


def meta_params(table):
    return {"STATBL_ID": table, "pSize": 5}


def data_params(table, period):
    return {
        "STATBL_ID": table,
        "DTACYCLE_CD": "MM",
        "ITM_ID": LAND_TABLES[table]["item_id"],
        "START_WRTTIME": period,
        "END_WRTTIME": period,
        "pSize": PAGE_SIZE,
    }


def unit_name(table, period):
    return f"{table}-m{period}"


def plan(end, start=None):
    """Keyless call plan: the request shapes and the dense call estimate (no network, no key)."""
    months = month_window(START_MONTH if start is None else start, end)
    tables = {
        table: {
            "config": spec["config"],
            "periods": len(months),
            "first": months[0],
            "last": months[-1],
            "estimated_calls": 1 + len(months) * spec["pages"],
            "requests": [
                url(META, meta_params(table), 1, "***"),
                url(DATA, data_params(table, months[0]), 1, "***"),
            ],
        }
        for table, spec in LAND_TABLES.items()
    }
    return {
        "tables": tables,
        "estimated_calls": sum(t["estimated_calls"] for t in tables.values()),
    }


def collect(raw_dir, end, client, observed, *, start=None):
    """Collect into ``raw_dir``; an interrupted or budget-limited run resumes from ``.<raw_dir>.partial``.

    The same journal rules as the weekly collector apply: a table-month is journaled only after
    its pages are atomically written and its semantic checks pass; journaled units are re-validated
    offline on resume; a table with remaining units first re-fetches its metadata, and if the table
    definition or header changed, that table's months are discarded and collected again. A
    different start/end month or scope on the same directory stops without calls. When this run's
    call budget cannot cover the next unit, it stops cleanly and reports ``complete: false``.
    """
    start = START_MONTH if start is None else start
    months = validate_end_month(end, observed, start)
    validate_cap(client.cap, (MIN_CALLS, MAX_CALLS))
    raw_dir = checked_path(raw_dir)
    require(not raw_dir.exists(), "Raw target must be new")
    raw_dir.parent.mkdir(parents=True, exist_ok=True)
    work = partial_dir(raw_dir)
    journal = open_journal(work, end, observed, resume_scope(start, end))
    journal_path, stage = work / "journal.json", work / "pages"
    units = journal["units"]
    expected = [
        name
        for table in LAND_TABLES
        for name in (f"{table}-meta", *(unit_name(table, p) for p in months))
    ]
    resumed = bool(units)
    incomplete = {
        t for t in LAND_TABLES if any(unit_name(t, p) not in units for p in months)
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

    def progress_units():
        """Journaled table-months and classification lists; metadata re-reads alone are not progress."""
        return {
            name: json_bytes(entry)
            for name, entry in journal["units"].items()
            if re.fullmatch(r"[A-Z0-9_]+-(?:m[0-9]{6}|classes)", name) is not None
        }

    before = progress_units()
    snapshots = {}
    try:
        for table in LAND_TABLES:
            refs, _, _ = unit(
                f"{table}-meta",
                META,
                meta_params(table),
                lambda rows, t=table: meta_row(rows, t),
                live=resumed and table in incomplete,
                budget=1,
                one_page=True,
                invalidates=[
                    dictionary_prefix(table),
                    *(unit_name(table, p) for p in months),
                ],
            )
            snapshots[table] = {"meta": refs, "periods": {}}
        for table, spec in LAND_TABLES.items():
            labels_needed = False
            for period in months:
                refs, rows, _ = unit(
                    unit_name(table, period),
                    DATA,
                    data_params(table, period),
                    check_period(table, period, period == end),
                    budget=spec["pages"],
                    identity=lambda row, t=table, p=period: identity(row, t, [p]),
                )
                snapshots[table]["periods"][period] = refs
                labels_needed = labels_needed or null_labels(rows, table)
            if labels_needed:
                # Some region/class labels are null in the source: record the table's classification
                # lists so the build can fill them with explicit provenance.
                snapshots[table]["classes"] = dictionary_unit(
                    journal, journal_path, client, stage, table, receipts=requests
                )
    except CapReached:
        # A budget that cannot fit the metadata re-checks plus one table-month (or a pending
        # classification list) never finishes; any newly journaled month or list is progress.
        after = progress_units()
        require(
            any(before.get(name) != entry for name, entry in after.items()),
            "--max-calls is too small to complete one table-month in this run",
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
            "start_month": start,
            "end_month": end,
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
            *snapshot["periods"].values(),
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


# --- private snapshot -> public rows ----------------------------------------------------------


def load(raw):
    """Validate a complete land snapshot's index and inventory.

    Data receipt totals and hashes are checked against the index here. Only
    iteration checks them against the stored bytes and projected source rows.
    """
    from .rone import read_pages

    raw = checked_path(raw)
    manifest_path = checked_path(raw / "snapshot.json")
    require(manifest_path.resolve().parent == raw, "Invalid raw snapshot path")
    manifest_raw = read_metadata(manifest_path, as_bytes=True)
    snapshot = json_doc(manifest_raw.decode("utf-8"))
    require(
        isinstance(snapshot, dict)
        and snapshot.get("schema_version") in (1, 2)
        and snapshot.get("kind") == SNAPSHOT_KIND
        and isinstance(snapshot.get("tables"), dict)
        and set(snapshot["tables"]) == set(LAND_TABLES),
        "Unexpected land snapshot version/scope",
    )
    require(
        snapshot.get("start_month") == START_MONTH,
        "Land snapshot does not start at the frozen first month",
    )
    observed = datetime.fromisoformat(snapshot["observed_at"])
    require(
        observed.utcoffset() == timedelta(0),
        "Snapshot observation timestamp is not UTC",
    )
    end = snapshot["end_month"]
    months = validate_end_month(end, observed)
    names, tables = {"snapshot.json"}, {}
    request_names = set()
    for table, spec in LAND_TABLES.items():
        entry = snapshot["tables"][table]
        require(
            isinstance(entry, dict)
            and isinstance(entry.get("periods"), dict)
            and list(entry["periods"]) == months
            and set(entry) <= {"meta", "periods", "classes"},
            "Land snapshot months disagree with scope",
        )
        classes = None
        if "classes" in entry:
            row_counts = {}
            classes = load_dictionary(
                raw, entry["classes"], table, row_counts=row_counts
            )
            prefix = dictionary_prefix(table)
            request_names.add(prefix)
            verify_receipt(
                snapshot.get("requests"),
                prefix,
                dictionary_receipt(table, entry["classes"], row_counts),
            )
            names.update(ref["name"] for ref in entry["classes"])
        prefix = f"{table}-meta"
        meta_rows = read_pages(
            raw,
            entry["meta"],
            prefix,
            META,
            5,
            names,
            projection=table if snapshot["schema_version"] == 2 else None,
        )
        meta = meta_row(meta_rows, table)
        verify_receipt(
            snapshot.get("requests"),
            prefix,
            request_receipt(META, meta_params(table), entry["meta"], len(meta_rows)),
        )
        request_names.add(prefix)
        for period in months:
            prefix = unit_name(table, period)
            request_names.add(prefix)
            verify_data_index(
                snapshot.get("requests"),
                prefix,
                data_params(table, period),
                entry["periods"][period],
                names,
            )
        tables[table] = {"meta": meta, "periods": entry["periods"], "classes": classes}
    require(
        {p.name for p in raw.iterdir()} == names,
        "Unexpected files or missing files in private land snapshot",
    )
    receipts = snapshot_receipts(snapshot, request_names)
    observed_iso = observed.astimezone(timezone.utc).isoformat(timespec="seconds")
    return {
        "raw": raw,
        "requests": receipts,
        "release_id": f"{end}-{digest(manifest_raw)[:20]}",
        "observed_at": observed_iso,
        "retrieved_on_kst": observed.astimezone(KST).date().isoformat(),
        "months": months,
        "tables": tables,
    }


def _order(row):
    return (
        len(row["grp_id"] or ""),
        row["grp_id"] or "",
        len(row["cls_id"]),
        row["cls_id"],
    )


def curated_table(version):
    """The reviewed curated-name table of a version (None: no curated names, as before that table)."""
    if version is None:
        return {}
    require(version in CURATED_LABELS, "Unknown curated label table version")
    return CURATED_LABELS[version]


def iter_months(snapshot, table, curated=None):
    """Yield (period, public rows) for one table, each month re-validated from hashed pages.

    ``curated`` names a CURATED_LABELS version; its names fill only IDs that the source rows and the
    classification list leave unnamed (provenance ``curated_inference``)."""
    from .rone import exact_value, read_pages

    inferred = curated_table(curated)
    meta = snapshot["tables"][table]["meta"]
    end = snapshot["months"][-1]
    for period, refs in snapshot["tables"][table]["periods"].items():
        rows = read_pages(
            snapshot["raw"],
            refs,
            unit_name(table, period),
            DATA,
            PAGE_SIZE,
            set(),
            projection=table if snapshot["requests"] is not None else None,
            identity=lambda row: identity(row, table, [period]),
        )
        check_period(table, period, period == end)(rows)
        verify_receipt(
            snapshot["requests"],
            unit_name(table, period),
            request_receipt(DATA, data_params(table, period), refs, len(rows)),
        )
        classes = snapshot["tables"][table]["classes"]
        require(
            classes is not None or not null_labels(rows, table),
            "Null classification label without a recorded classification list",
        )
        out = []
        for row in rows:
            group, cls, _ = identity(row, table, [period])
            raw_value, value, missing = exact_value(row["DTA_VAL"])
            labels = {}
            for prefix, tag in label_axes(table):
                code = group if prefix == "GRP" else cls
                pair = [row.get(f"{prefix}_NM"), row.get(f"{prefix}_FULLNM")]
                source = LABEL_SOURCE
                if None in pair:
                    known = classes[tag].get(code)
                    guess = (
                        None
                        if code in classes[tag]
                        else inferred.get((table, prefix, code))
                    )
                    if guess is not None:
                        pair = [
                            given if given is not None else listed
                            for given, listed in zip(
                                pair, (guess["nm"], guess["fullnm"])
                            )
                        ]
                        source = LABEL_CURATED
                    elif known is None:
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
                            meta["STATBL_NM"],
                            "MM",
                            LAND_TABLES[table]["item_id"],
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
                            period,
                            month_date(period),
                            row["WRTTIME_DESC"],
                            raw_value,
                            value,
                            row["UI_NM"],
                            missing,
                            None,
                            snapshot["observed_at"],
                            snapshot["release_id"],
                        ),
                        strict=True,
                    )
                )
            )
        yield period, sorted(out, key=_order)


def summarize(snapshot, curated=None):
    """One validation pass: per-table counts and the exact decimal shape shared by all three files.

    With a curated table version the summary also counts curated names and records the version;
    without one it is byte-for-byte the summary of builds before curated names."""
    scale = places = 0
    summary = {}
    for table, spec in LAND_TABLES.items():
        rows = missing = filled = unresolved = inferred = 0
        groups, classes = set(), set()
        national_id = None
        for _, batch in iter_months(snapshot, table, curated):
            for row in batch:
                rows += 1
                missing += row["value"] is None
                for axis in ("grp_label_source", "cls_label_source"):
                    filled += row[axis] == LABEL_FILLED
                    unresolved += row[axis] == LABEL_UNRESOLVED
                    inferred += row[axis] == LABEL_CURATED
                axis = spec["axis"].lower()
                region = row[f"{axis}_id"]
                if all(
                    (row[f"{axis}_{field}"] or "").strip(" ") == NATIONWIDE
                    for field in ("nm", "fullnm")
                ):
                    require(
                        national_id in (None, region),
                        "Nationwide region ID changed across months",
                    )
                    national_id = region
                groups.add(row["grp_id"])
                classes.add(row["cls_id"])
                if row["value"] is not None:
                    t = row["value"].as_tuple()
                    scale = max(scale, -t.exponent)
                    places = max(places, len(t.digits) + t.exponent)
        meta = snapshot["tables"][table]["meta"]
        summary[table] = {
            "statbl_id": table,
            "statbl_nm": meta["STATBL_NM"],
            "dtacycle_cd": "MM",
            "stat_id": meta["STAT_ID"],
            "config": spec["config"],
            "itm_id": spec["item_id"],
            "itm_nm": spec["item_name"],
            "unit_raw": UNIT,
            "header_raw": meta.get("RPSTUI_NM"),
            "region_axis": spec["axis"],
            "class_axis": spec["class_axis"],
            "period_start": snapshot["months"][0],
            "period_end": snapshot["months"][-1],
            "period_count": len(snapshot["months"]),
            "rows": rows,
            "missing_rows": missing,
            "labels_from_classification_list": filled,
            "labels_unresolved": unresolved,
            "region_count": len(classes) if spec["axis"] == "CLS" else len(groups),
            "class_count": None if spec["axis"] == "CLS" else len(classes),
            "survey": SURVEY,
            "source_table_url": f"{SOURCE}{table}.do",
            "source_catalog_url": f"https://www.data.go.kr/data/{spec['catalog']}/fileData.do",
            "retrieved_on_kst": snapshot["retrieved_on_kst"],
            "release_id": snapshot["release_id"],
            "observed_at": snapshot["observed_at"],
        }
        if curated is not None:
            summary[table].update(
                labels_curated_inference=inferred, curated_labels_version=curated
            )
    precision = max(1, places + scale)
    require(precision <= 76, "Exact values exceed Parquet decimal capacity")
    return summary, (precision, scale)


def without_curated(summary):
    """The summary an uncurated build writes, from a curated one: curated names count as unresolved."""
    out = {}
    for table, entry in summary.items():
        entry = dict(entry)
        entry.pop("curated_labels_version")
        entry["labels_unresolved"] += entry.pop("labels_curated_inference")
        out[table] = entry
    return out


def write_parquet(path, snapshot, table, shape, *, batch_rows=65536, curated=None):
    """Stream one table to Parquet in month order; deterministic for a pinned PyArrow."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    precision, scale = shape
    types = {
        "period_month": pa.date32(),
        "value": (pa.decimal128 if precision <= 38 else pa.decimal256)(
            precision, scale
        ),
        "source_published_at": pa.timestamp("s", tz="UTC"),
        "observed_at": pa.timestamp("s", tz="UTC"),
    }
    schema = pa.schema([(c, types.get(c, pa.string())) for c in COLUMNS])
    observed = datetime.fromisoformat(snapshot["observed_at"])
    buffer = []
    with pq.ParquetWriter(
        path, schema, compression="zstd", use_dictionary=True
    ) as writer:
        for _, rows in iter_months(snapshot, table, curated):
            buffer.extend({**row, "observed_at": observed} for row in rows)
            if len(buffer) >= batch_rows:
                writer.write_table(pa.Table.from_pylist(buffer, schema=schema))
                buffer = []
        if buffer:
            writer.write_table(pa.Table.from_pylist(buffer, schema=schema))


def compare(previous, current):
    """Compare two land snapshots month by month (streaming); differences are not approved corrections."""
    old, new = load(previous), load(current)
    require(
        new["months"][-1] >= old["months"][-1], "Cannot compare backwards snapshots"
    )
    fields = ("STATBL_NM", "STAT_ID", "RPSTUI_NM")
    for table in LAND_TABLES:
        require(
            all(
                old["tables"][table]["meta"].get(f)
                == new["tables"][table]["meta"].get(f)
                for f in fields
            ),
            "Series definition changed; manual review required",
        )
    entered = expired = 0
    revised = []

    def cells(rows):
        return {
            (r["grp_id"], r["cls_id"]): (r["value"], r["missing_reason"]) for r in rows
        }

    for table in LAND_TABLES:
        # Both snapshots are month-ordered: walk them in lockstep, one month of each in memory.
        older = iter_months(old, table)
        pending = next(older, None)
        for period, rows in iter_months(new, table):
            while pending is not None and pending[0] < period:
                expired += len(pending[1])
                pending = next(older, None)
            before = {}
            if pending is not None and pending[0] == period:
                before = cells(pending[1])
                pending = next(older, None)
            after = cells(rows)
            entered += len(after.keys() - before.keys())
            expired += len(before.keys() - after.keys())
            revised.extend(
                (table, period, *k)
                for k in sorted(
                    before.keys() & after.keys(), key=lambda k: (k[0] or "", k[1])
                )
                if before[k] != after[k]
            )
        while pending is not None:
            expired += len(pending[1])
            pending = next(older, None)
    return {
        "entered_rows": entered,
        "expired_rows": expired,
        "revised_count": len(revised),
        "revised_keys": [list(k) for k in revised[:100]],
    }
