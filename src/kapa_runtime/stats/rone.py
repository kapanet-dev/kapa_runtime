# SPDX-License-Identifier: AGPL-3.0-only
"""Build/verify the phase-1 public tree from a complete redacted R-ONE snapshot."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import re
import tempfile

from ..dataset_card import LICENSE_METADATA, LICENSE_SCOPE, UNOFFICIAL_EN, UNOFFICIAL_KO
from kapa_runtime.storage.metadata import read_metadata

from ..releases.snapshot import _install_directory
from .common import (
    CARD_EDITIONS,
    ISSUES_URL,
    card_front_matter,
    checked_path,
    full_sha,
    read_existing_card,
    verify_tree,
)
from .rone_collect import (
    DATA,
    KST,
    META,
    MISSING,
    NUMBER,
    REGIONS,
    TABLES,
    WEEK_COUNT,
    NumberToken,
    base_reference,
    data_params,
    digest,
    discover,
    json_bytes,
    json_doc,
    meta_params,
    page_count,
    parse_response,
    private_payload,
    require,
    request_receipt,
    row_identity,
    scoped_identity,
    snapshot_receipts,
    validate_end,
    validate_meta,
    verify_receipt,
    week_date,
)

SCHEMA = "rone-weekly-stats/1"
# A release that also carries the monthly land price change rates (지가변동률).
SCHEMA_LAND = "rone-stats/2"
# Card editions, newest first. CARD_EDITIONS contains the historical standalone templates.
# Edition 2 adds label provenance (filled/unresolved region names); edition 1 is the #61 card,
# kept byte-exact so data commits made before label provenance can still be recovered.
# The enriched edition (audience, column types, integrity, citation, cadence, unresolved-label guidance) follows.
# The curated edition is newest: its builds also fill the reviewed curated names (rone_land.CURATED_LABELS of
# the named version, provenance `curated_inference`) and its card explains them with the evidence table. Older
# editions build without curated names, so their published data, metadata and cards still verify byte-for-byte.
CURATED_VERSION = "2026-12-15"
WEEKLY_CARD_EDITIONS = ({**CARD_EDITIONS[0], "regional_scope": True}, *CARD_EDITIONS)
WEEKLY_CARD_EDITIONS = (
    {**WEEKLY_CARD_EDITIONS[0], "guide": True},
    *WEEKLY_CARD_EDITIONS,
)
LAND_CARD_EDITIONS = (
    {
        "namespace": "kapanet-dev",
        "land_card": 2,
        "enriched": True,
        "curated_labels": CURATED_VERSION,
    },
    {"namespace": "kapanet-dev", "land_card": 2, "enriched": True},
    {"namespace": "kapanet-dev", "land_card": 2},
    {"namespace": "kapanet-dev", "land_card": 1},
)
# A release that also carries the spec-driven price/trend/volume tables (rone_tables).
SCHEMA_TABLES = "rone-stats/3"
# Card editions for releases with those tables (edition 3; with land tables the land text is edition 2).
TABLES_CARD_EDITIONS = (
    {
        "namespace": "kapanet-dev",
        "tables_card": 3,
        "enriched": True,
        "curated_labels": CURATED_VERSION,
    },
    {"namespace": "kapanet-dev", "tables_card": 3, "enriched": True},
    {"namespace": "kapanet-dev", "tables_card": 3},
)
LAND_CARD_EDITIONS = (
    {**LAND_CARD_EDITIONS[0], "regional_scope": True},
    *LAND_CARD_EDITIONS,
)
LAND_CARD_EDITIONS = ({**LAND_CARD_EDITIONS[0], "guide": True}, *LAND_CARD_EDITIONS)
TABLES_CARD_EDITIONS = (
    {**TABLES_CARD_EDITIONS[0], "regional_scope": True},
    *TABLES_CARD_EDITIONS,
)
TABLES_CARD_EDITIONS = (
    {**TABLES_CARD_EDITIONS[0], "guide": True},
    *TABLES_CARD_EDITIONS,
)
TERMS = "https://www.reb.or.kr/r-one/portal/intro/userAgreementPage.do"
CATALOG = "https://www.data.go.kr/data/15134761/openapi.do"
SOURCE = "https://www.reb.or.kr/r-one/portal/stat/easyStatPage/"
CATALOG_TABLES = dict(zip(TABLES, ("15069873", "15069893")))
COLUMNS = (
    "statbl_id",
    "statbl_nm",
    "dtacycle_cd",
    "itm_id",
    "itm_nm",
    "itm_fullnm",
    "cls_id",
    "cls_nm",
    "cls_fullnm",
    "period_raw",
    "period_date",
    "value_raw",
    "value",
    "unit_raw",
    "base_period",
    "base_value",
    "missing_reason",
    "source_published_at",
    "observed_at",
    "release_id",
)


def read_pages(
    raw,
    refs,
    prefix,
    service,
    size,
    used,
    *,
    expected=None,
    identity=None,
    projection=None,
):
    require(isinstance(refs, list) and bool(refs), "Missing raw page list")
    rows, count, seen = [], None, set()
    for page, ref in enumerate(refs, 1):
        name = f"{prefix}-{page:03d}.json"
        require(
            isinstance(ref, dict)
            and ref.get("name") == name
            and name not in used
            and (projection is None or set(ref) == {"name", "sha256"}),
            "Invalid or repeated raw filename",
        )
        path = checked_path(raw / name)
        require(
            path.is_file() and path.resolve().parent == raw, "Invalid raw page path"
        )
        payload = read_metadata(path, as_bytes=True)
        require(digest(payload) == ref["sha256"], "Raw page digest mismatch")
        total, batch = parse_response(payload.decode("utf-8"), service)
        if projection is not None:
            require(
                private_payload(service, total, batch, projection).encode("utf-8")
                == payload,
                "Raw R-ONE page is not an exact projection",
            )
        count = page_count(total, len(batch), size, len(rows), count, expected)
        for row in batch:
            if identity:
                key = identity(row)
                require(key not in seen, "Duplicate raw dimension key")
                seen.add(key)
        rows.extend(batch)
        used.add(name)
    require(len(rows) == count, "Incomplete raw page set")
    return rows


def exact_value(raw):
    if raw is None:
        return None, None, "source_null"
    require(type(raw) in (str, int, NumberToken), "Invalid R-ONE value type")
    raw = str(raw)
    if raw in MISSING:
        return raw, None, MISSING[raw]
    require(len(raw) <= 128 and NUMBER.fullmatch(raw), "Unrecognized source value")
    value = Decimal(raw)
    exponent = value.as_tuple().exponent
    require(
        -76 <= exponent <= 76 and value.adjusted() < 76,
        "Source number exceeds supported decimal range",
    )
    return raw, value, None


def load_snapshot(raw):
    raw = checked_path(raw)
    manifest_path = checked_path(raw / "snapshot.json")
    require(manifest_path.resolve().parent == raw, "Invalid raw snapshot path")
    manifest_raw = read_metadata(manifest_path, as_bytes=True)
    snapshot = json_doc(manifest_raw.decode("utf-8"))
    require(
        snapshot["schema_version"] in (1, 2) and set(snapshot["tables"]) == set(TABLES),
        "Unexpected raw snapshot version/scope",
    )
    observed = datetime.fromisoformat(snapshot["observed_at"])
    require(
        observed.utcoffset() == timedelta(0),
        "Snapshot observation timestamp is not UTC",
    )
    observed_iso = observed.astimezone(timezone.utc).isoformat(timespec="seconds")
    end = snapshot["end_week"]
    weeks = validate_end(end, observed)
    used, tables, rows_by_table = {"snapshot.json"}, {}, {}
    requests = {}

    def read_unit(refs, prefix, service, params, **checks):
        if snapshot["schema_version"] == 2:
            checks["projection"] = params["STATBL_ID"]
        rows = read_pages(raw, refs, prefix, service, params["pSize"], used, **checks)
        if snapshot["schema_version"] == 2:
            requests[prefix] = request_receipt(service, params, refs, len(rows))
        return rows

    kst_date = observed.astimezone(KST).date().isoformat()
    release_id = f"{end}-{digest(manifest_raw)[:20]}"
    for table in TABLES:
        spec = snapshot["tables"][table]
        (meta,) = read_unit(
            spec["meta"], f"{table}-meta", META, meta_params(table), expected=1
        )
        validate_meta(meta, table)
        base_date, base_value = base_reference(meta.get("RPSTUI_NM"))
        require(
            date.fromisoformat(base_date) <= observed.astimezone(KST).date(),
            "Future table basis",
        )
        discovery = read_unit(
            spec["discovery"],
            f"{table}-discovery",
            DATA,
            data_params(table, end, end),
            identity=lambda r: row_identity(r, table, [end]),
        )
        item, regions = discover(discovery, table, end)
        require(set(spec["series"]) == set(REGIONS), "Raw regions disagree with scope")
        rows = []
        for index, region in enumerate(REGIONS, 1):
            source = regions[region]
            cls = source["cls_id"]
            series = read_unit(
                spec["series"][region],
                f"{table}-series{index}",
                DATA,
                data_params(table, weeks[0], end, item=item, cls=cls),
                expected=WEEK_COUNT,
                identity=lambda r: scoped_identity(r, table, weeks, item, cls),
            )
            require(
                {r["WRTTIME_IDTFR_ID"] for r in series} == set(weeks),
                "Missing week in series",
            )
            for row in series:
                raw_week = row["WRTTIME_IDTFR_ID"]
                dt = week_date(raw_week)
                require(
                    row.get("WRTTIME_DESC") == dt.isoformat(),
                    "Investigation date disagrees with week",
                )
                require(
                    row.get("ITM_NM")
                    == row.get("ITM_FULLNM")
                    == row.get("UI_NM")
                    == "지수",
                    "Item name or index unit changed or missing",
                )
                require(
                    (row.get("CLS_NM"), row.get("CLS_FULLNM"))
                    == (source["cls_nm"], source["cls_fullnm"]),
                    "Classification name changed for confirmed ID",
                )
                require("DTA_VAL" in row, "Missing DTA_VAL field")
                raw_value, value, missing = exact_value(row["DTA_VAL"])
                require(
                    raw_week != end or value is not None,
                    "Latest requested week lacks a published index value",
                )
                rows.append(
                    dict(
                        zip(
                            COLUMNS,
                            (
                                table,
                                meta["STATBL_NM"],
                                "WK",
                                item,
                                row["ITM_NM"],
                                row["ITM_FULLNM"],
                                cls,
                                row["CLS_NM"],
                                row["CLS_FULLNM"],
                                raw_week,
                                dt,
                                raw_value,
                                value,
                                row["UI_NM"],
                                date.fromisoformat(base_date),
                                Decimal(base_value),
                                missing,
                                None,
                                observed_iso,
                                release_id,
                            ),
                            strict=True,
                        )
                    )
                )
        rows_by_table[table] = sorted(
            rows, key=lambda r: (r["period_raw"], r["cls_id"])
        )
        tables[table] = {
            "statbl_id": table,
            "statbl_nm": meta["STATBL_NM"],
            "dtacycle_cd": "WK",
            "stat_id": meta.get("STAT_ID"),
            "itm_id": item,
            "itm_nm": "지수",
            "unit_raw": "지수",
            "regions": regions,
            "first_observation": "unknown",
            "basis_raw": meta["RPSTUI_NM"],
            "base_period": base_date,
            "base_value": base_value,
            "source_table_url": f"{SOURCE}{table}.do",
            "source_catalog_url": f"https://www.data.go.kr/data/{CATALOG_TABLES[table]}/fileData.do",
            "retrieved_on_kst": kst_date,
        }
    require(
        {p.name for p in raw.iterdir()} == used,
        "Unexpected files or missing files in private snapshot",
    )
    receipts = snapshot_receipts(snapshot, requests.keys())
    for prefix, receipt in requests.items():
        verify_receipt(receipts, prefix, receipt)
    return release_id, observed_iso, weeks, tables, rows_by_table


def decimal_type(pa, values):
    numbers = [v.as_tuple() for v in values if v is not None]
    scale = max([0, *(-v.exponent for v in numbers)])
    integer_places = max([0, *(len(v.digits) + v.exponent for v in numbers)])
    precision = max(1, integer_places + scale)
    require(precision <= 76, "Exact values exceed Parquet decimal capacity")
    return (pa.decimal128 if precision <= 38 else pa.decimal256)(precision, scale)


def write_parquet(path, rows, all_rows):
    import pyarrow as pa
    import pyarrow.parquet as pq

    types = {column: pa.date32() for column in ("period_date", "base_period")}
    types.update(
        {
            column: decimal_type(pa, (row[column] for row in all_rows))
            for column in ("value", "base_value")
        }
    )
    # Source publication time is deliberately null until its semantics are verified.
    types["source_published_at"] = types["observed_at"] = pa.timestamp("s", tz="UTC")
    schema = pa.schema([(c, types.get(c, pa.string())) for c in COLUMNS])
    data = [
        {**row, "observed_at": datetime.fromisoformat(row["observed_at"])}
        for row in rows
    ]
    pq.write_table(
        pa.Table.from_pylist(data, schema=schema),
        path,
        compression="NONE",
        use_dictionary=False,
    )


# Compact coverage projections for the immutable market comparison links (not
# claims about head). Both releases have the full 25 districts after October.
MARKET_DISTRICTS = (
    "11110 11140 11170 11200 11215 11230 11260 11290 11305 11320 11350 11380 "
    "11410 11440 11470 11500 11530 11545 11560"
).split()
MARKET_NEW_DISTRICTS = [*MARKET_DISTRICTS, "11590", "11620"]


def card(
    tables,
    release_id,
    weeks,
    ext,
    card_data_revision=None,
    *,
    namespace="kapanet-dev",
    legacy_license=False,
    license_scope=LICENSE_SCOPE,
    land=None,
    land_card=None,
    tables_more=None,
    tables_card=None,
    enriched=False,
    curated_labels=None,
    guide=False,
    regional_scope=False,
):
    require(
        (land is None) == (land_card is None) and land_card in (None, 1, 2),
        "Land tables need a land card edition",
    )
    require(curated_labels is None or enriched, "Curated labels need the enriched card")
    if land is not None and curated_labels is not None:
        from .rone_land import curated_table

        curated_table(curated_labels)
        require(
            all(
                t.get("curated_labels_version") == curated_labels
                and "labels_curated_inference" in t
                for t in land.values()
            ),
            "Land metadata predates curated labels",
        )
    curated = curated_labels if land is not None else None
    require(
        (tables_more is None) == (tables_card is None)
        and tables_card in (None, 3)
        and (tables_more is None or land_card in (None, 2)),
        "Price/volume tables need card edition 3",
    )
    configs = []
    attributions = []
    file_format = "Parquet" if ext == "parquet" else "CSV"
    for n, table in enumerate(TABLES):
        t = tables[table]
        configs.extend(
            [
                f"- config_name: {'sale' if n == 0 else 'jeonse'}",
                *(["  default: true"] if n == 0 else []),
                "  data_files:",
                "  - split: train",
                f"    path: data/{table}/current.{ext}",
            ]
        )
        attributions.append(
            f"- 저작자·출처: 한국부동산원, R-ONE 부동산통계정보시스템, 전국주택가격동향조사 "
            f"「주간아파트동향 {TABLES[table]}(지역별)」(통계표 [{table}]({t['source_table_url']}), "
            f"[공공데이터포털 원표 목록]({t['source_catalog_url']})). 조회일: {t['retrieved_on_kst']} (KST). "
            f"공표값·단위 유지, 형식만 {file_format} 변환. 한국부동산원 공식 배포본이 아님."
        )
    if land is not None:
        for t in land.values():
            configs.extend(
                [
                    f"- config_name: {t['config']}",
                    "  data_files:",
                    "  - split: train",
                    f"    path: data/{t['statbl_id']}/current.{ext}",
                ]
            )
            attributions.append(
                f"- 저작자·출처: 한국부동산원, R-ONE 부동산통계정보시스템, {t['survey']} "
                f"「{t['statbl_nm']}」(통계표 [{t['statbl_id']}]({t['source_table_url']}), "
                f"[공공데이터포털 원표 목록]({t['source_catalog_url']})). 조회일: {t['retrieved_on_kst']} (KST). "
                f"공표값·단위 유지, 형식만 {file_format} 변환. 한국부동산원 공식 배포본이 아님."
            )
    sale_id, jeonse_id = TABLES
    sale_meta = tables[sale_id]
    bases = {(t["base_period"], Decimal(t["base_value"])) for t in tables.values()}
    require(len(bases) == 1, "Cannot describe different index bases as one basis")
    basis_date, numeric_basis = bases.pop()
    basis_value = format(numeric_basis, "f")
    if "." in basis_value:
        basis_value = basis_value.rstrip("0").rstrip(".")
    first_week, last_week = (f"{w[:4]}년 {int(w[4:])}주" for w in (weeks[0], weeks[-1]))
    revision = (
        full_sha(card_data_revision) if card_data_revision is not None else "main"
    )
    hint = "인용할 때 HF 커밋 SHA를 함께 기록한다."
    edition, example_edition = (
        ("같은 판의", "고정한 판") if card_data_revision else ("최신판", "최신판")
    )
    citation_hint = (
        "인용할 때는 고정 파일의 판본을 확인한다." if card_data_revision else hint
    )
    citation = f"@ `{revision}`" if card_data_revision else f"({hint})"
    if ext == "parquet":
        reader, availability = "pandas와 PyArrow", "이 판에는 CSV가 없다."
        read_expression = f'pd.read_parquet(base + "data/{sale_id}/current.parquet", engine="pyarrow")'
        decimal_advice = "CSV로 변환해 다시 읽을 때는"
    else:
        require(ext == "csv", "Unsupported card format")
        reader, availability = "pandas", "이 판에는 Parquet가 없다."
        read_expression = f'pd.read_csv(base + "data/{sale_id}/current.csv", dtype=str, keep_default_na=False)'
        decimal_advice = "CSV에서는"
    credits = "\n".join(attributions)
    license_field = "license: other" if legacy_license else LICENSE_METADATA
    front = (
        f"---\nlanguage: [ko]\n{license_field}\nconfigs:\n"
        + "\n".join(configs)
        + "\n---\n"
    )
    notice = "" if legacy_license else f"{UNOFFICIAL_KO}\n\n{UNOFFICIAL_EN}\n\n"
    license_section = (
        ""
        if legacy_license
        else (
            f"## 라이선스\n\n{license_scope}\n"
            "원본 한국부동산원 통계는 아래 R-ONE 서비스이용약관 및 출처 표시 조건을 따릅니다.\n\n"
        )
    )
    text = (
        front
        + f"""# 한국부동산원 R-ONE 주간 아파트 가격지수

{notice}`{namespace}/rone-stats` · 릴리스 `{release_id}`

## 세 데이터 비교

| 자료 | 한 행 · 지역 | 단위 | 이 판의 수록 기간과 한계 | 갱신 방식 |
|---|---|---|---|---|
| [개별 거래 · kapa-market-data](https://huggingface.co/datasets/{namespace}/kapa-market-data/tree/efa902db5ef6b3f2adc6377d97b1a011aeca7188) | 서울 아파트 매매·전월세 신고 1건(매매 해제 포함) | 거래금액·보증금: 원, 월세액: 원/월, 면적: ㎡ | `daily-20261203-2006`: 계약월 2025-10~2026-12. 2025-10은 {len(MARKET_NEW_DISTRICTS)}개 구, 최신 월은 잠정 | 수집한 관측을 누적하고 릴리스마다 선택분 갱신 |
| [구·월 요약 · kapa-market-stats](https://huggingface.co/datasets/{namespace}/kapa-market-stats/tree/c1b7e6b4a6ce6ee43a6c9188c705f4e6ca993c78) | 서울 자치구 × 계약월(매매·전월세 별도 표) | 건, 만원, 만원/㎡, 만원/월 | 원본 `daily-20261130-2021`: **2025-10은 {len(MARKET_DISTRICTS)}개 구만**, 2025-11~2026-11은 25개 구. 최신 월은 잠정이며 **0건 ≠ 거래 없음** | 고정한 원본 판본에서 재집계할 때 수동 갱신 |
| [주간 지수 · rone-stats](https://huggingface.co/datasets/{namespace}/rone-stats/tree/{revision}) | 전국 또는 서울 × 조사 주차(매매·전세 별도 표) | 아파트 가격지수({basis_date}={basis_value}) | {first_week}~{last_week}({len(weeks)}주). **토지 지가변동률이 아니므로 시점수정에 대체 금지** | 한국부동산원 주간 공표값을 수동 갱신 |

## 범위와 해석의 한계

- **거래를 비교할 때는 먼저 판본을 맞춘다.** 2025-10의 {len(MARKET_DISTRICTS)}개 구는 **구·월 요약에 사용한 원본 판본**의 범위다. 원본은 이후에도 누적된다. 원본에서 거래를 셀 때는 해당 리비전의 `manifests/release.json`이 선택한 파일만 사용한다. 모든 Parquet를 합치면 과거 관측분이 중복된다. 최신 계약월의 수치는 잠정치로, 추가 신고·해제에 따라 달라질 수 있다.
- **0건이나 빈칸은 ‘거래 없음’의 증거가 아니다.** 구·월 요약에서 행이 없으면 `coverage`의 상태로 미수집과 선언 범위 밖을 구분한다. 수록 기간 밖은 조회 대상이 아니다. 행이 있어도 해제 제외로 비해제 건수가 0일 수 있고, 가격·면적 조건에 맞는 표본이 없으면 지표는 빈칸이다.
- **주간 아파트 가격지수는 토지 지가변동률이 아니다.** 기준시점 {basis_date}의 지수 수준을 {basis_value}으로 나타낸 값이지, 가격(원)이나 주간 변동률(%)이 아니다. 토지의 시점수정에 이 지수를 대신 쓰지 않는다. 거래 한 건, 구·월 중위가 또는 지역 지수를 개별 물건의 시가로 전용하지 않는다. 이 자료는 법적 정확성이나 가격 판단의 타당성을 보증하지 않는다.

## 설치 없이 읽기

[Dataset Viewer](https://huggingface.co/datasets/{namespace}/rone-stats/viewer/sale/train)에서 `sale`(매매) 또는 `jeonse`(전세)와 `train`을 선택한다. 설치 없이 `cls_nm`에서 전국과 서울을 구분하고, `period_date`(조사기준일)와 같은 행의 `value_raw`(원표 지수)를 읽는다. 두 지역을 합산하지 않는다.

**브라우저에서 {edition} 파일 받기:** [매매 {file_format}](https://huggingface.co/datasets/{namespace}/rone-stats/resolve/{revision}/data/{sale_id}/current.{ext}?download=true) · [전세 {file_format}](https://huggingface.co/datasets/{namespace}/rone-stats/resolve/{revision}/data/{jeonse_id}/current.{ext}?download=true). {availability} 설치 없이 열람하려면 위 뷰어를 쓰되, 뷰어는 최신판을 표시할 수 있으므로 {citation_hint}

**{reader}가 있는 경우** — {example_edition}에서 서울의 마지막 주 매매지수를 원표 표기로 읽는다.

```python
import pandas as pd

rev = "{revision}"
base = f"https://huggingface.co/datasets/{namespace}/rone-stats/resolve/{{rev}}/"
sale = {read_expression}
print(sale.loc[(sale.cls_nm == "서울") & (sale.period_raw == "{weeks[-1]}"),
               ["period_date", "cls_nm", "value_raw", "unit_raw"]])
```

## 실무에서 인용할 때

> **인용 예:** 한국부동산원 R-ONE 전국주택가격동향조사, [주간아파트동향 매매가격지수(지역별), {sale_id}]({sale_meta["source_table_url"]}) · `{namespace}/rone-stats` {citation} · `data/{sale_id}/current.{ext}` · 서울 아파트 매매지수({basis_date}={basis_value}), 조사기준일 {week_date(weeks[-1])} · 원표 수집일 {sale_meta["retrieved_on_kst"]}(KST, 공표일 아님) · 조회일: {{직접 읽은 날짜, KST}}.
>
> 시장 동향을 설명하는 참고 통계다. 법적 검증을 대신하지 않으며, 이 지수만으로 개별 물건의 가액을 결론 내리지 않는다.

{license_section}## 출처 및 이용 안내

{credits}

[R-ONE 서비스이용약관]({TERMS}) · [공공데이터포털 조회 서비스 카탈로그]({CATALOG})

## 범위와 열

- 전국·서울, {weeks[0]}~{weeks[-1]} {len(weeks)}주. 전국 지수는 원표 값이며 재계산하지 않았습니다.
- `period_raw`는 원 주차(YYYYWW), `period_date`는 조사기준일, `observed_at`은 수집시각(UTC)입니다. `source_published_at`은 원 응답의 공표시각이 확인되지 않아 비어 있습니다.
- `value_raw`는 원 값의 숫자 표기를, `value`는 정확한 십진값을 보존합니다. 0과 결측·비공표는 다르며 `missing_reason`이 결측 유형을 기록합니다. {decimal_advice} 수치 열에 십진 파서를 사용하세요.
- `unit_raw`는 원 단위이며 `base_period`·`base_value`는 조회 당시 원표의 기준입니다. 리베이스·결측 대체·시계열 접합을 하지 않았습니다.
"""
    )
    if land is not None:
        text = land_sections(
            text, land, namespace, revision, ext, file_format, land_card, curated
        )
    if tables_more is not None:
        text = table_sections(
            text, tables_more, namespace, revision, ext, file_format, land is not None
        )
    if enriched:
        require(
            not legacy_license and ext == "parquet" and land_card in (None, 2),
            "Enriched card needs current inputs",
        )
        text = enrich_card(
            text,
            tables,
            release_id,
            weeks,
            revision,
            card_data_revision is not None,
            namespace,
            land,
            tables_more,
            curated,
            regional_scope=regional_scope,
        )
    if guide:
        text = text.replace("서울 자치구 × 계약월", "지역 × 계약월")
        text = text.replace("수록 계약월·구는", "수록 계약월·지역은")
        text = text.replace(
            "서울 아파트 매매·전월세 신고 1건", "아파트 매매·전월세 신고 1건"
        )
        text = text.replace(
            "서울 아파트 매매·전월세 개별 거래", "아파트 매매·전월세 개별 거래"
        )
        text += (
            "\n## HF에서 표 선택하기\n\n"
            "subset(config)은 표 이름입니다. `sale`과 `jeonse`는 주간 아파트 매매·전세 지수입니다. 추가 표는 이 판의 config 목록에서 골라 표별 지역·기간·단위를 확인하세요. 전국 지수 한 행이 모든 지역의 수록을 뜻하지 않습니다. "
            "각 표의 `train`은 전체 공개 행을 담은 단일 split이며 학습·평가 구분이 없습니다. "
            "예를 들어 Viewer에서 `sale` → `train`을 선택하세요.\n\n"
            "개별 거래 원자료의 전국 수집은 목표입니다. 매매와 임대차 각각 해당 원본 판의 "
            "지역·계약월 선택 내역을 확인하세요.\n"
        )
    return text


def _splice(text, anchor, replacement):
    require(text.count(anchor) == 1, "Card template anchor missing or repeated")
    return text.replace(anchor, replacement)


def land_sections(
    text, land, namespace, revision, ext, file_format, land_card=1, curated=None
):
    """The weekly card plus the monthly 지가변동률 sections (edition 2 also describes label provenance)."""
    from .rone_land import LAND_TABLES

    require(
        list(land) == list(LAND_TABLES),
        "Land card needs the three frozen tables in order",
    )
    region, zoning, use = (land[t] for t in LAND_TABLES)
    periods = {
        (t["period_start"], t["period_end"], t["period_count"]) for t in land.values()
    }
    require(len(periods) == 1, "Land tables must share one monthly window")
    start, end, count = periods.pop()
    first, last = (f"{p[:4]}-{p[4:]}" for p in (start, end))
    retrieved = region["retrieved_on_kst"]
    labels = ""
    if land_card == 2:
        fields = ("labels_from_classification_list", "labels_unresolved")
        require(
            all(f in t for t in land.values() for f in fields),
            "Land metadata predates label provenance",
        )
        filled = sum(t["labels_from_classification_list"] for t in land.values())
        unresolved = sum(t["labels_unresolved"] for t in land.values())
        if curated is None:
            rest = (
                "목록에서도 확인되지 않으면 이름을 비워 두고 `unresolved`로 표시한다. 원표 이름이 있으면 `source`다. "
                f"이 판에서 목록으로 채운 이름 {filled:,}건, 확인되지 않은 이름 {unresolved:,}건."
            )
        else:
            inferred = sum(t["labels_curated_inference"] for t in land.values())
            rest = (
                "목록에서도 확인되지 않으면, 검토된 추정 이름표(아래 `추정 이름(curated_inference)`)에 있는 ID만 "
                "**원천이 주지 않은 추정 이름**을 넣고 `curated_inference`로 표시하며, 그 밖에는 이름을 비워 두고 "
                "`unresolved`로 표시한다. 원표 이름이 있으면 `source`다. 이 판에서 목록으로 채운 이름 "
                f"{filled:,}건, 추정 이름 {inferred:,}건, 확인되지 않은 이름 {unresolved:,}건."
            )
        labels = (
            "- **이름이 빈 분류:** 원표 응답에서 일부 분류(예: 새로 생기거나 개편된 지역)의 이름(`*_nm`·`*_fullnm`)이 "
            "비어 있을 수 있다. 이런 행은 같은 표의 R-ONE 분류 목록에서 그 ID의 이름이 하나로 확인될 때만 채우고 "
            "`cls_label_source`·`grp_label_source`에 `classification_list`로 표시한다. "
            + rest
            + " 분류 목록은 수집 시점의 명칭이므로 과거 시점의 명칭과 다를 수 있다. ID·값·단위·시점은 원표 그대로다.\n"
        )
    rows = "\n".join(
        f"| `{t['config']}` | [{t['statbl_nm']}, {t['statbl_id']}]({t['source_table_url']}) | {shape} | "
        f"{t['rows']:,} | {first}~{last} ({count}개월) |"
        for t, shape in (
            (
                region,
                f"지역(`cls_*`, {region['region_count']:,}개 분류: 전국·권역·시도·시군구·읍면동 등) × 월",
            ),
            (
                zoning,
                f"지역(`grp_*`, {zoning['region_count']:,}개) × 용도지역(`cls_*`, {zoning['class_count']}개) × 월",
            ),
            (
                use,
                f"지역(`grp_*`, {use['region_count']:,}개) × 이용상황(`cls_*`, {use['class_count']}개) × 월",
            ),
        )
    )
    section = f"""## 월간 지가변동률 (`land_region` · `land_zoning` · `land_use`)

| config | 원표 | 한 행 | 행 수 | 수록 기간 |
|---|---|---|---|---|
{rows}

- **단위는 %이고 지수가 아니다.** `value`는 그 달의 전월 대비 지가변동률(%)이다. 기준시점·기준값이 없으므로 `base_period`·`base_value` 열이 없다. 지역별 표의 `누계` 항목은 수록하지 않았다(`itm_id` {region["itm_id"]} 변동률만).
- **축을 섞지 않는다.** 지역별 표는 지역이 분류(`cls_id`·`cls_nm`·`cls_fullnm`)이고 `grp_*`는 비어 있다. 용도지역별·이용상황별 표는 지역이 그룹(`grp_*`)이고 용도지역 또는 이용상황이 분류(`cls_*`)다. ID 체계는 표마다 다르므로 표끼리 ID나 이름으로 결합하지 않는다. `*_fullnm`의 `>`는 원표의 상하위 표기다.
- **기간·결측:** `period_raw`는 원 시점(YYYYMM), `period_month`는 그 달 1일, `period_desc_raw`는 원 응답의 시점 표기다. 행정구역 개편 등으로 달마다 지역 목록이 다를 수 있으며 원표에 없는 달·지역은 채우지 않았다. 비공표·결측은 `value`가 비어 있고 `missing_reason`에 유형이 남는다. 0은 0%다.
{labels}- **개정:** 이 판은 원표 수집일 {retrieved}(KST, `observed_at`은 UTC 수집시각)의 공표값이다. 한국부동산원이 과거 값을 정정하면 다음 판과 다를 수 있다. 판 사이의 차이를 공식 정정으로 단정하지 말고 원표와 대조한다. 결측 대체·재계산·연결을 하지 않았다. `source_published_at`은 공표시각이 확인되지 않아 비어 있다.
- **시점수정에 쓸 때:** 「감정평가에 관한 규칙」 제14조 제2항 제2호는 공시지가기준법의 시점수정에 비교표준지가 있는 시·군·구의 같은 용도지역 지가변동률(`land_zoning`)을 적용하도록 하고, 그것이 불가능하거나 적절하지 않으면 공법상 제한이 같거나 비슷한 용도지역, 이용상황별(`land_use`) 또는 해당 시·군·구의 평균(`land_region`) 지가변동률을, 지가변동률을 적용할 수 없거나 적절하지 않으면 생산자물가상승률을 적용하도록 정한다(2023. 9. 14. 시행본 기준). 적용 전에 기준시점에 적용되는 조문과 감정평가 실무기준 원문을 확인한다. 이 자료는 법적 검증이나 적용 판단을 대신하지 않는다.
- **여러 달을 누적할 때는 더하지 않고 곱한다:** (1 + r₁/100) × (1 + r₂/100) × … − 1. 시작·끝이 달 중간이면 일수 안분 등 실무기준과 관행을 따른다. 아직 공표되지 않은 달은 이 자료에 없으며 추정값을 넣지 않았다.
- 주간 아파트 가격지수(`sale`·`jeonse`)를 지가변동률 대신 쓰지 않는다.

> **인용 예:** 한국부동산원 R-ONE {region["survey"]}, [{zoning["statbl_nm"]}, {zoning["statbl_id"]}]({zoning["source_table_url"]}) · `{namespace}/rone-stats` {"@ `" + revision + "`" if revision != "main" else "(인용할 때 HF 커밋 SHA를 함께 기록한다.)"} · `data/{zoning["statbl_id"]}/current.{ext}` · 서울 주거지역 {last} 지가변동률(%) · 원표 수집일 {zoning["retrieved_on_kst"]}(KST, 공표일 아님) · 조회일: {{직접 읽은 날짜, KST}}.

"""
    text = _splice(
        text,
        "# 한국부동산원 R-ONE 주간 아파트 가격지수\n",
        "# 한국부동산원 R-ONE 주간 아파트 가격지수 · 월간 지가변동률\n",
    )
    text = _splice(text, "## 세 데이터 비교\n", "## 네 데이터 비교\n")
    text = _splice(
        text,
        "| 한국부동산원 주간 공표값을 수동 갱신 |\n",
        (
            "| 한국부동산원 주간 공표값을 수동 갱신 |\n"
            f"| [월간 지가변동률 · rone-stats](https://huggingface.co/datasets/{namespace}/rone-stats/tree/{revision}) "
            "| 지역 × 월(지역별), 지역 × 용도지역 또는 이용상황 × 월(별도 표) | % (전월 대비 변동률, 지수 아님) "
            f"| {first}~{last}({count}개월). 달마다 지역 목록이 다를 수 있음 | 한국부동산원 월간 공표값을 수동 갱신 |\n"
        ),
    )
    text = _splice(text, "## 설치 없이 읽기\n", section + "## 설치 없이 읽기\n")
    text = _splice(
        text,
        "두 지역을 합산하지 않는다.\n",
        (
            "두 지역을 합산하지 않는다. 지가변동률은 `land_region`·`land_zoning`·`land_use`를 선택하고 "
            "`grp_fullnm`·`cls_fullnm`·`period_raw`·`value_raw`(%)를 읽는다.\n"
        ),
    )
    return text + (
        f"- 월간 지가변동률: {start}~{end} {count}개월, 표별 전체 지역·분류. `value_raw`·`value`·`missing_reason`은 "
        f"위와 같은 규칙이며 단위는 `unit_raw`(%)다. 형식은 {file_format}(zstd 압축)이다.\n"
    )


KIND_LABELS = {"index": "지수", "rate": "비율(%)", "level": "수준·건수"}


def table_sections(text, more, namespace, revision, ext, file_format, with_land):
    """Edition 3: the price-index, trend and volume tables (spec-driven), with per-table usage notes."""
    from .rone_tables import FAMILIES

    families = {family: label for family, label, _ in FAMILIES}
    require(
        bool(more) and all(t["family"] in families for t in more.values()),
        "Unknown table family",
    )
    order = {family: n for n, (family, _, _) in enumerate(FAMILIES)}
    ordered = sorted(
        more.values(),
        key=lambda t: (order[t["family"]], t["statbl_nm"], t["statbl_id"]),
    )
    retrieved = {t["retrieved_on_kst"] for t in more.values()}
    require(len(retrieved) == 1, "Tables must come from one snapshot")
    retrieved = retrieved.pop()

    def window(t):
        return "; ".join(
            f"{c} {w['period_start']}~{w['period_end']} ({w['period_count']})"
            for c, w in t["cycles"].items()
        )

    def units(t):
        return ", ".join(f"{i['itm_nm']} [{i['unit_raw']}]" for i in t["items"]) or "—"

    def basis(t):
        if t["value_kind"] != "index":
            return "—"
        if t.get("basis_missing"):
            return "원표 머리말 없음(기준 미표기)"
        return " / ".join(sorted({v for v in t["basis_raw"].values()}))

    rows = "\n".join(
        f"| {families[t['family']]} | `{t['config']}` | [{t['statbl_nm']}, {t['statbl_id']}]({t['source_table_url']}) | "
        f"{window(t)} | {KIND_LABELS[t['value_kind']]}: {units(t)} | {basis(t)} | {t['rows']:,} |"
        for t in ordered
    )
    counts = {
        kind: sum(t["value_kind"] == kind for t in more.values())
        for kind in KIND_LABELS
    }
    filled = sum(t["labels_from_classification_list"] for t in more.values())
    unresolved = sum(t["labels_unresolved"] for t in more.values())
    unobserved = [
        f"`{t['config']}`({', '.join(t['items_not_observed'])})"
        for t in ordered
        if t["items_not_observed"]
    ]
    unobserved_note = (
        f" 동결 목록에 있으나 이 판의 응답에 없던 항목: {'; '.join(unobserved)}."
        if unobserved
        else ""
    )
    skipped = [
        f"`{t['config']}` {', '.join(t['skipped_cycles'])}"
        for t in ordered
        if t["skipped_cycles"]
    ]
    skipped_note = (
        f" 동결 목록에 수록 시점이 없는 주기는 수집하지 않았다: {'; '.join(skipped)}."
        if skipped
        else ""
    )
    header_notes = "".join(
        (
            f"- `{t['config']}`: 원표 머리말에 지수 기준이 표기되어 있으나(`"
            + " / ".join(sorted({h for h in t["source_header_raw"].values() if h}))
            + f"`) 항목 단위가 {'%여서 비율' if t['value_kind'] == 'rate' else '수준·건수여서 수준 값'}로 취급한다. "
            "기준 열(`basis_raw`·`base_period_raw`·`base_value`)은 비워 두었다.\n"
        )
        if t.get("header_conflict")
        else (
            f"- `{t['config']}`: 지수 표이나 원표 머리말에 기준시점이 없어 `basis_raw`·`base_period_raw`·`base_value`가 "
            "비어 있다. 같은 표·같은 계열 안에서 지수의 비율로만 비교하고 다른 표의 지수와 수준을 견주지 않는다.\n"
        )
        if t.get("basis_missing")
        else ""
        for t in ordered
    )
    header_section = (
        f"\n원표 머리말과 항목 단위가 맞지 않는 표:\n\n{header_notes}"
        if header_notes
        else ""
    )
    section = f"""## 가격지수·동향·거래량 (R-ONE 표 {len(more)}개)

동결 수집 대상 목록 v0.1.0의 범주 B(가격지수·동향)·D(거래량·시장) 중 한국부동산원 R-ONE 통계표를 표마다 config 하나로 싣는다(config 이름 = 표 ID 소문자). 수록 기간은 동결 목록의 주기별 시작·끝 시점이다.{skipped_note} 지수 표 {counts["index"]}개, 비율(%) 표 {counts["rate"]}개, 수준·건수 표 {counts["level"]}개. 원표 수집일 {retrieved}(KST, `observed_at`은 UTC 수집시각).

- **`value_kind`로 값의 성격을 먼저 확인한다.** `index`는 원표 기준시점을 100으로 둔 지수 수준이다. 기준은 `basis_raw`(원표 헤더), `base_period_raw`, `base_value`에 있고 표와 기준판마다 다르다. 두 시점의 변동률은 **같은 표·같은 기준판 안에서** 지수의 비율(Iₜ/Iₛ − 1)로 구한다. `rate`는 %(전월세전환율, 공실률, 수익률, 전환율 등)이고 지수가 아니다. 기준 열은 비어 있으며 지수처럼 연결하거나 서로 더하지 않는다. `level`은 호·동(호)수·천㎡ 같은 건수·면적, 또는 만원/㎡·천원/㎡ 같은 가격 수준이다. `unit_raw`를 그대로 읽는다.
- **이 표들은 토지 지가변동률이 아니다.** 주택·오피스텔·상업용부동산 가격지수, 실거래 기반 지수·가격, 거래현황, 그리고 주간 아파트 지수(`sale`·`jeonse`)를 공시지가기준법의 시점수정에 지가변동률 대신 쓰지 않는다. 건물이나 임대료 등 다른 대상의 시점수정에 어떤 지수·변동률을 적용할지는 기준시점에 적용되는 「감정평가에 관한 규칙」과 감정평가 실무기준 원문으로 확인한다. 이 자료는 법적 검증이나 적용 판단을 대신하지 않는다.
- **나뉜 표는 잇지 않는다.** 상업용부동산 임대동향(2002~2012년, 2013~2016년, 2017~2018년, 2019년, 2020년, 2021년, 2022년~, 2024년3분기~, 2026년3분기~)과 오피스텔 규모별 표(2018년~2020년6월, 2020년7월~2023년12월, 2024년1월~)는 표본·지역 구분·기준이 바뀌어 원표가 따로 공표한 표다. 시계열을 접합·연결·리베이스하지 않았다. 원표가 `시계열`로 이름 붙인 표만 원표 자체의 연결 계열이다.
- **축:** 지역이 분류(`cls_*`)인 표와 지역이 그룹(`grp_*`)이고 규모·건물용도 등이 분류인 표가 있다. ID 체계는 표마다 다르므로 표끼리 ID나 이름으로 결합하지 않는다. `itm_*`는 표 안의 항목(예: 소득·자본·투자수익률, 동(호)수와 면적)이며 행마다 단위가 다를 수 있다.
- **기간:** `dtacycle_cd`가 주기다. `period_raw`는 원 시점 코드로 월 `YYYYMM`, 분기 `YYYYQQ`(01~04분기), 반기 `YYYYHH`(01 상반기, 02 하반기), 연 `YYYY`(원 응답의 4자리 연도)이다. `period_start`는 그 기간의 첫날이고 공표일이 아니다. `period_desc_raw`는 원 응답의 시점 표기다. 한 표가 여러 주기를 가지면 주기별 행이 함께 있으므로 주기를 골라 읽는다.
- **결측·0:** 비공표·결측은 `value`가 비어 있고 `missing_reason`에 유형이 남는다. 0은 0이다. 원표에 없는 기간·분류는 채우지 않았다. 거래현황의 건수는 신고 기준 집계이며 개별 거래 자료(`kapa-market-data`)와 범위·기준일이 다르다.
- **이름이 빈 분류:** 원표가 이름을 주지 않은 분류는 같은 표의 R-ONE 분류 목록에서 ID의 이름이 하나로 확인될 때만 채우고(`*_label_source` = `classification_list`) 확인되지 않으면 비워 둔다(`unresolved`). 이 판에서 목록으로 채운 이름 {filled:,}건, 확인되지 않은 이름 {unresolved:,}건.{unobserved_note}
- **개정:** 한국부동산원이 과거 값을 정정하면 다음 판과 다를 수 있다. 판 사이의 차이를 공식 정정으로 단정하지 말고 원표와 대조한다. 결측 대체·재계산·지역 합산을 하지 않았다. `source_published_at`은 공표시각이 확인되지 않아 비어 있다.
- 동결 목록에서 다른 기관 자료를 R-ONE이 전재한 표(주택도시보증공사 분양가격, 국토교통부 주택 공급·미분양 통계)는 원출처 조건을 확인하기 전까지 싣지 않는다.

| 계열 | config | 원표 | 주기·수록 기간(기간 수) | 종류: 항목 [단위] | 지수 기준(원표 헤더) | 행 수 |
|---|---|---|---|---|---|---|
{rows}
{header_section}
> **인용 예:** 한국부동산원 R-ONE, [{ordered[0]["statbl_nm"]}, {ordered[0]["statbl_id"]}]({ordered[0]["source_table_url"]}) · `{namespace}/rone-stats` {"@ `" + revision + "`" if revision != "main" else "(인용할 때 HF 커밋 SHA를 함께 기록한다.)"} · `data/{ordered[0]["statbl_id"]}/current.{ext}` · 원표 수집일 {retrieved}(KST, 공표일 아님) · 조회일: {{직접 읽은 날짜, KST}}.

"""
    credits = "".join(
        f"- 저작자·출처: 한국부동산원, R-ONE 부동산통계정보시스템 「{t['statbl_nm']}」(통계표 [{t['statbl_id']}]({t['source_table_url']})"
        + (
            f", [공공데이터포털 원표 목록]({t['source_catalog_url']})"
            if t["source_catalog_url"]
            else ""
        )
        + f"). 조회일: {t['retrieved_on_kst']} (KST). 공표값·단위 유지, 형식만 {file_format} 변환. 한국부동산원 공식 배포본이 아님.\n"
        for t in ordered
    )
    require(text.startswith("---\n"), "Card front matter missing")
    end = text.index("\n---\n", 4)
    configs = "".join(
        f"\n- config_name: {t['config']}\n  data_files:\n  - split: train\n"
        f"    path: data/{t['statbl_id']}/current.{ext}"
        for _, t in sorted(more.items())
    )
    text = text[:end] + configs + text[end:]
    title = next(
        line for line in text.splitlines() if line.startswith("# 한국부동산원 R-ONE ")
    )
    text = _splice(text, title + "\n", title + " · 가격지수·동향·거래량\n")
    text = _splice(
        text,
        *(
            ("## 네 데이터 비교\n", "## 다섯 데이터 비교\n")
            if with_land
            else ("## 세 데이터 비교\n", "## 네 데이터 비교\n")
        ),
    )
    last_row = (
        "| 한국부동산원 월간 공표값을 수동 갱신 |\n"
        if with_land
        else "| 한국부동산원 주간 공표값을 수동 갱신 |\n"
    )
    text = _splice(
        text,
        last_row,
        last_row
        + (
            f"| [가격지수·동향·거래량 · rone-stats](https://huggingface.co/datasets/{namespace}/rone-stats/tree/{revision}) "
            f"| 표마다 지역(·규모·용도) × 기간, 표 {len(more)}개 | 지수·%·건수·면적·가격 수준(표와 항목마다 `unit_raw`) "
            "| 동결 목록 v0.1.0의 표별 수록 기간. **지가변동률이 아니므로 시점수정에 대체 금지** | 한국부동산원 공표값을 수동 갱신 |\n"
        ),
    )
    text = _splice(text, "## 설치 없이 읽기\n", section + "## 설치 없이 읽기\n")
    text = _splice(
        text,
        f"\n[R-ONE 서비스이용약관]({TERMS})",
        "\n" + credits + f"\n[R-ONE 서비스이용약관]({TERMS})",
    )
    return text + (
        f"- 가격지수·동향·거래량 표: 표마다 `data/<표 ID>/current.{ext}`, 열은 `statbl_id`~`release_id`(위 표 설명). "
        f"`value_kind`가 `index`인 표만 `basis_raw`·`base_period_raw`·`base_value`가 있다. 형식은 {file_format}(zstd 압축)이다.\n"
    )


# --- Enriched card (the newest edition of every release kind) ---------------------------------
# Peer datasets are never described with pinned facts here: the build has no market inputs, so the
# rows point to those cards instead of copying their periods, which would go stale.


def _fill(template, **values):
    for name, value in values.items():
        template = template.replace(f"@{name}@", value)
    require("@" not in template, "Unfilled card placeholder")
    return template


def _replace_line(text, prefix, replacement):
    lines = [line for line in text.splitlines() if line.startswith(prefix)]
    require(len(lines) == 1, "Card template anchor missing or repeated")
    return _splice(text, lines[0] + "\n", replacement + "\n")


RONE_MARKET_ROWS = (
    "| [개별 거래 · kapa-market-data](https://huggingface.co/datasets/@NS@/kapa-market-data) | 서울 아파트 매매·전월세 신고 1건"
    "(매매 해제 포함) | 거래금액·보증금: 원, 월세액: 원/월, 면적: ㎡ | 이 카드는 다른 데이터셋의 판을 고정하지 않는다. 수록 계약월·구는 "
    "그 카드와 고정 리비전의 `manifests/release.json`에서 확인. 최신 월은 잠정 | 수집한 관측을 누적하고 릴리스마다 선택분 갱신 |",
    "| [구·월 요약 · kapa-market-stats](https://huggingface.co/datasets/@NS@/kapa-market-stats) | 서울 자치구 × 계약월"
    "(매매·전월세 별도 표) | 건, 만원, 만원/㎡, 만원/월 | 원본 판과 관측 범위는 그 카드와 `coverage.csv`에서 확인. "
    "**0건 ≠ 거래 없음** | 고정한 원본 판본에서 재집계할 때 수동 갱신 |",
)

RONE_MARKET_BULLET = (
    "- **거래 자료와 비교할 때는 판본을 맞춘다.** `kapa-market-data`·`kapa-market-stats`의 수록 범위는 각 카드와 고정 리비전의 "
    "매니페스트로 확인한다(이 카드는 그 판을 고정하지 않는다). 원본에서 거래를 셀 때는 해당 리비전의 `manifests/release.json`이 "
    "선택한 파일만 사용한다. 모든 Parquet를 합치면 과거 관측분이 중복된다. 최신 계약월의 수치는 잠정치로, 추가 신고·해제에 따라 "
    "달라질 수 있다."
)

RONE_LAND_EXAMPLE = """**지가변동률을 pandas로 읽기** — `land_zoning`에서 지역(`grp_*`)과 용도지역(`cls_*`)을 **ID로** 고른 뒤, 최근 3개월(@P1@~@P2@)을 더하지 않고 곱해서 누적한다.

```python
from decimal import Decimal
import pandas as pd

rev = "@REVISION@"
base = f"https://huggingface.co/datasets/@NS@/rone-stats/resolve/{rev}/"
zoning = pd.read_parquet(base + "data/@ZONING@/current.parquet", engine="pyarrow")
print(zoning.loc[zoning.grp_fullnm.str.contains("서울", na=False), ["grp_id", "grp_fullnm"]].drop_duplicates().head(30))
print(zoning[["cls_id", "cls_nm"]].drop_duplicates())
grp_id, cls_id = "<위에서 고른 grp_id>", "<위에서 고른 cls_id>"
months = [@MONTHS@]
rows = zoning[(zoning.grp_id == grp_id) & (zoning.cls_id == cls_id)
              & zoning.period_raw.isin(months)].sort_values("period_raw")
if rows.period_raw.tolist() != months:  # 빠진 달이 있으면 더 짧은 기간으로 계산하지 않는다
    raise ValueError(f"달마다 한 행이 있어야 한다: 요청 {months}, 실제 {rows.period_raw.tolist()}")
if rows.value.isna().any():
    raise ValueError("결측 달은 missing_reason과 원표를 먼저 확인한다")
growth = Decimal(1)
for rate in rows.value:  # Decimal, 단위 %
    growth *= 1 + rate / 100
print(rows[["period_raw", "value_raw", "unit_raw"]], "누적(%):", (growth - 1) * 100)
```

"""

RONE_AUDIENCE = """## 대상과 용도

- **대상:** 한국부동산원 공표 통계를 원표의 값·단위 그대로 기계가 읽을 수 있는 형식으로 쓰려는 감정평가 실무자, 감정평가사 수험생, 연구자.
- **쓰기 좋은 곳:** @GOOD@
- **쓰지 않을 곳:** 개별 물건의 가액 결론, 주간 아파트 지수@NOT_INDEX@로 토지 지가변동률을 대신하는 일, 법령·실무기준 적용 판단. 비공식 형식 변환본이며 한국부동산원 공식 배포본이나 법적 검증을 대신하지 않는다.

"""

RONE_UNRESOLVED = """## 이름이 확인되지 않은 분류 다루기

- **무엇인가:** 원표 응답이 분류 이름(`*_nm`·`*_fullnm`)을 비워 보냈고, 같은 표의 R-ONE 분류 목록에서도 그 ID의 이름을 하나로 확인하지 못한 경우다. 원출처가 이름을 준 적이 없으므로 이름을 추측해 넣지 않았다. 이 판에서 그런 이름은 행·축 기준 @TOTAL@건이다(@BREAKDOWN@).
- **행은 그대로 있다.** ID·값·단위·시점은 원표 그대로이고 `cls_label_source`·`grp_label_source`가 `unresolved`다. 이름으로 거르면 이 행들이 빠지므로 **`cls_id`·`grp_id`로 거르고 결합**한다. 표마다 ID 체계가 다르므로 다른 표의 ID·이름과 잇지 않는다.
- **과거 명칭 이력은 없다.** R-ONE에서 분류 명칭의 변경 이력(표 이력)을 받을 수 없어 다른 시점·다른 표의 이름으로 복원하지 않았다. 같은 표에서 같은 ID가 다른 달에 이름과 함께 나오더라도 그 이름을 해당 달의 공식 명칭으로 단정하지 않는다. 이름이 꼭 필요하면 원표 화면에서 확인한다.
- 이름이 있으면 출처가 `source`(원표 응답) 또는 `classification_list`(수집 시점의 분류 목록에서 채움)다.

```python
import pandas as pd

rev = "@REVISION@"
base = f"https://huggingface.co/datasets/@NS@/rone-stats/resolve/{rev}/"
cols = ["grp_id", "grp_label_source", "cls_id", "cls_label_source", "period_raw"]
t = pd.read_parquet(base + "data/@EXAMPLE@/current.parquet", columns=cols, engine="pyarrow")
held = t[(t.cls_label_source == "unresolved") | (t.grp_label_source == "unresolved")]
print(held.groupby(["grp_id", "cls_id"], dropna=False).period_raw.agg(["min", "max", "count"]))  # grp_id가 빈 표(land_region)도 남긴다
```

"""

# The curated edition's changes to the unresolved-label section (old editions keep RONE_UNRESOLVED bytes).
RONE_UNRESOLVED_CURATED = (
    (
        "원출처가 이름을 준 적이 없으므로 이름을 추측해 넣지 않았다.",
        "원출처가 이름을 준 적이 없다. 지가변동률 표에서 검토된 추정 이름표에 있는 ID는 추정 이름을 넣고 "
        "`curated_inference`로 표시했으며(아래 `추정 이름(curated_inference)`), 그 밖의 ID는 이름을 추측해 넣지 않았다.",
    ),
    (
        "- 이름이 있으면 출처가 `source`(원표 응답) 또는 `classification_list`(수집 시점의 분류 목록에서 채움)다.\n",
        "- 이름이 있으면 출처가 `source`(원표 응답), `classification_list`(수집 시점의 분류 목록에서 채움) 또는 "
        "`curated_inference`(원천이 주지 않은 검토된 추정 이름)다.\n",
    ),
)

RONE_CURATED = """## 추정 이름(`curated_inference`)

- **무엇인가:** 원표 응답과 R-ONE 분류 목록 모두 이름을 주지 않은 지가변동률 분류 가운데, 같은 표 안의 위치(ID 순서·수록 기간)와 값을 이름이 있는 이웃 분류와 대조해 검토한 ID에만 추정 이름을 넣었다. **원천(한국부동산원)이 제공한 이름이 아니다.** `cls_label_source`·`grp_label_source`가 `curated_inference`이고 ID·값·단위·시점은 원표 그대로다. 이 판에서 추정 이름은 행·축 기준 @TOTAL@건이다(@BREAKDOWN@).
- **이름이 아니라 ID로 고르고 결합한다.** 추정이 틀렸다고 확인되면 추정 이름표의 새 판으로 다음 데이터 판에서 고치며, 이미 게시한 판은 바뀌지 않는다. 공식 명칭이 필요하면 원표 화면이나 한국부동산원에 확인한다. 추정 이름만 빼려면 `*_label_source == "curated_inference"`인 행의 이름을 비워 읽는다.
- **근거 표**(추정 이름표 판 `@VERSION@`). `*_fullnm`의 상위 표기는 같은 표에서 이름이 있는 이웃 분류의 수집 시점 표기를 따른다.

| 표(config) | 축 | ID | 추정 이름(`*_nm` / `*_fullnm`) | 근거 | 검토일 |
|---|---|---|---|---|---|
@ROWS@
"""

RONE_TAIL = r"""
## 무결성 확인(해시)

`manifests/release.json`의 `files[]`가 이 판의 모든 공개 파일(Parquet, `metadata/tables.json`, `README.md`)의 SHA-256을 적는다. 매니페스트 자신은 HF 트리의 `blob_id`(Git blob SHA-1)로 확인한다. Parquet는 HF의 LFS/Xet SHA-256 메타데이터와 대조하므로 내려받지 않아도 되고, 작은 JSON·카드만 내려받아 계산한다. `rev`에는 아래 `인용`의 커밋 SHA를 넣는다.

```python
import hashlib, json
from huggingface_hub import HfApi, hf_hub_download

api, repo, rev = HfApi(), "@NS@/rone-stats", "@REV_HINT@"

def read(path):
    with open(hf_hub_download(repo, path, repo_type="dataset", revision=rev), "rb") as f:
        return f.read()

raw = read("manifests/release.json")
manifest = json.loads(raw)
want = {f["path"]: f["sha256"] for f in manifest["files"]}
paths = sorted([*want, "manifests/release.json"])
infos = {i.path: i for n in range(0, len(paths), 100)
         for i in api.get_paths_info(repo, paths[n:n + 100], repo_type="dataset", revision=rev)}
assert hashlib.sha1(b"blob %d\0" % len(raw) + raw).hexdigest() == infos["manifests/release.json"].blob_id
for path, digest in want.items():
    info = infos[path]
    got = info.lfs.sha256 if info.lfs is not None else hashlib.sha256(read(path)).hexdigest()
    assert got == digest, path
print("ok:", manifest["release_id"], len(want), "files")
```

비공개 원표 스냅샷을 가진 운영자는 [kapa_runtime](https://github.com/kapanet-dev/kapa_runtime)의 `kapa-runtime stats rone-verify`로 모든 파일을 바이트 단위로 다시 만들어 비교한다([docs/STATS.md](https://github.com/kapanet-dev/kapa_runtime/blob/main/docs/STATS.md)).

## 인용

> KAPANET-DEV. *@TITLE@*(`@NS@/rone-stats`, 한국부동산원 R-ONE 원표의 비공식 형식 변환본). Hugging Face 데이터셋, 리비전 `@REV_HINT@`, 릴리스 `@RELEASE@`. https://huggingface.co/datasets/@NS@/rone-stats/tree/@REV_HINT@ · 원출처: 한국부동산원 R-ONE 부동산통계정보시스템(표 ID·원표 수집일은 `출처 및 이용 안내`) · 조회일: {직접 읽은 날짜, KST}.

- 리비전은 `main`이 아닌 40자리 커밋 SHA로 적는다. @REV_NOTE@
- 같은 SHA를 `revision=`으로 주면(`hf_hub_download`, `datasets.load_dataset(..., revision=...)`, 위 `resolve/<SHA>/` 링크) 같은 바이트를 다시 얻는다.
- 수치를 인용할 때는 위 인용 예처럼 표 ID, 파일, 지역·분류 ID, 시점, 단위, 원표 수집일(공표일 아님)을 함께 적는다.

## 관련 데이터셋

- [`@NS@/kapa-market-data`](https://huggingface.co/datasets/@NS@/kapa-market-data) — 국토교통부 실거래가 기반 서울 아파트 매매·전월세 개별 거래. 수록 범위·판은 그 카드에서 확인한다.
- [`@NS@/kapa-market-stats`](https://huggingface.co/datasets/@NS@/kapa-market-stats) — 위 개별 거래의 서울 자치구 × 계약월 요약. 관측 범위는 그 카드와 `coverage.csv`에서 확인한다.

## 갱신 주기와 다음 판

- 원 통계: @SOURCE_CADENCE@
- 이 데이터셋은 자동·예약 갱신이 없다. 운영자가 공표가 끝난 시점을 수집·검증해 새 판을 수동으로 게시하며, 날짜를 약속하지 않는다.
- 다음 판에 들어올 첫 새 시점: @NEXT@. 주간 표는 최근 @WEEKS@주 창을 유지하므로 새 주가 들어오면 가장 오래된 주가 빠진다.
- 새 판은 데이터셋 페이지의 커밋 이력(*Files and versions → History*)에서 확인한다. 판 사이의 값 차이를 공식 정정으로 단정하지 말고 원표와 대조한다.

## 문의·오류 신고

변환 오류, 카드 문구, 출처 표시 문제는 [kapa_runtime 이슈](@ISSUES@)에 데이터셋 ID, 커밋 SHA, 표 ID·파일과 행(분류 ID·시점)을 적어 알려 준다. 원표 값 자체의 정정은 한국부동산원 R-ONE에 문의한다. 이 프로젝트는 한국산업인력공단(Q-Net)·국토교통부·한국감정평가사협회와 무관하다.
"""

# (columns, type, release kinds that carry them, meaning); W weekly, L land, T price/trend/volume tables.
# Meanings that differ only in editions carrying the price/trend/volume tables (T). Weekly- and
# land-only editions keep their published bytes; yearly codes exist only in T and are bare years.
T_MEANINGS = {
    "period_raw": "원 시점 코드(주 `YYYYWW`, 월 `YYYYMM`, 분기 `YYYYQQ`, 반기 `YYYYHH`, 연 `YYYY`)",
}

RONE_COLUMNS = (
    ("statbl_id`, `statbl_nm", "string", "WLT", "원표 ID·이름"),
    (
        "dtacycle_cd",
        "string",
        "WLT",
        "주기 코드(`WK` 주, `MM` 월, `QY` 분기, `HY` 반기, `YY` 연)",
    ),
    (
        "itm_id`, `itm_nm`, `itm_fullnm",
        "string",
        "WLT",
        "표 안의 항목 ID·이름(주간 표는 `지수`)",
    ),
    (
        "grp_id`, `grp_nm`, `grp_fullnm",
        "string",
        "LT",
        "그룹 축(지역 등). 분류가 지역인 표에서는 비어 있음",
    ),
    (
        "cls_id`, `cls_nm`, `cls_fullnm",
        "string",
        "WLT",
        "분류 축(지역, 용도지역, 이용상황, 규모 등). `*_fullnm`의 `>`는 원표의 상하위 표기",
    ),
    (
        "grp_label_source`, `cls_label_source",
        "string",
        "LT",
        "이름 출처: `source` · `classification_list` · `unresolved`",
    ),
    (
        "period_raw",
        "string",
        "WLT",
        "원 시점 코드(주 `YYYYWW`, 월 `YYYYMM`, 분기 `YYYYQQ`, 반기 `YYYYHH`, 연 `YYYY00`)",
    ),
    ("period_date", "date32", "W", "조사기준일"),
    ("period_month", "date32", "L", "그 달 1일"),
    ("period_start", "date32", "T", "그 기간의 첫날(공표일 아님)"),
    ("period_desc_raw", "string", "LT", "원 응답의 시점 표기"),
    ("value_raw", "string", "WLT", "원 값의 숫자 표기"),
    (
        "value",
        "decimal(p, s)",
        "WLT",
        "정확한 십진값(정밀도·자릿수는 파일마다 다름). 결측·비공표는 null",
    ),
    ("unit_raw", "string", "WLT", "원 단위(지수, %, 호, 만원/㎡ 등)"),
    (
        "value_kind",
        "string",
        "T",
        "`index`(지수) · `rate`(%) · `level`(건수·면적·가격 수준)",
    ),
    (
        "basis_raw`, `base_period_raw",
        "string",
        "T",
        "지수 표의 원표 기준 헤더와 기준시점 표기",
    ),
    ("base_period", "date32", "W", "지수 기준시점"),
    ("base_value", "decimal(p, s)", "WT", "지수 기준값. 지수가 아닌 표는 null"),
    ("missing_reason", "string", "WLT", "결측·비공표 유형. 값이 있으면 null"),
    (
        "source_published_at",
        "timestamp[s, UTC]",
        "WLT",
        "공표시각. 원 응답에서 확인되지 않아 모두 null",
    ),
    ("observed_at", "timestamp[s, UTC]", "WLT", "수집시각"),
    ("release_id", "string", "WLT", "원 스냅샷의 릴리스 ID"),
)


CURATED_MEANINGS = {
    "grp_label_source`, `cls_label_source": "이름 출처: `source` · `classification_list` · `curated_inference`(검토된 추정 이름, 원천 미제공) · `unresolved`",
}


def curated_section(land, version):
    """The curated-name explanation and its evidence table (the named table version, in key order)."""
    from .rone_land import LAND_TABLES, curated_table

    configs = {table: spec["config"] for table, spec in LAND_TABLES.items()}
    entries = curated_table(version)
    require(
        bool(entries) and all(table in configs for table, _, _ in entries),
        "Curated labels outside land tables",
    )
    rows = "\n".join(
        f"| `{configs[table]}` ({table}) | `{axis.lower()}_*` | `{code}` | {e['nm']} / {e['fullnm']} | {e['evidence']} "
        f"| {e['reviewed']} |"
        for (table, axis, code), e in entries.items()
    )
    total = sum(t["labels_curated_inference"] for t in land.values())
    breakdown = "; ".join(
        f"`{t['config']}` {t['labels_curated_inference']:,}" for t in land.values()
    )
    return _fill(
        RONE_CURATED,
        TOTAL=f"{total:,}",
        BREAKDOWN=breakdown,
        VERSION=version,
        ROWS=rows,
    )


def _next_month(period):
    year, month = int(period[:4]), int(period[4:])
    return f"{year + month // 12:04d}{month % 12 + 1:02d}"


def _months_back(period, count):
    index = int(period[:4]) * 12 + int(period[4:]) - 1 - count
    return f"{index // 12:04d}{index % 12 + 1:02d}"


def regional_card_sections(text, weeks, revision, namespace, land, more):
    land_note = (
        "이 판에는 월간 지가변동률 3종이 수록되어 있다."
        if land
        else "월간 지가변동률 3종은 해당 config가 있는 별도 판에서 조회한다."
    )
    scope = f"""- **전국 수집 목표**는 지역별로 공표되는 모든 대상 데이터셋에서 각 시점의 원천이 공표하는 전국 전 지역과 세부 분류다. 전국 집계, 17개 시도, 원천에 있는 시군구·하위 지역을 포함한다. 첫 수집 지역은 서울이었다.
- **이 판의 주간 매매·전세**(`sale`·`jeonse`)에는 {weeks[0]}~{weeks[-1]} {len(weeks)}주 동안 전국 집계와 서울 값만 있다. 부산 등 다른 지역의 주간 값은 이 판에서 조회할 수 없다.
- **2026년 10월 원자료에서 확인한 범위**는 월간 아파트 매매·월세 가격지수 2종과 월간 지가변동률 3종의 17개 시도다. 다른 시점과 하위 지역의 완결성은 표·시점별로 확인해야 한다. {land_note} 월간 아파트 가격지수의 수록 여부는 조회할 판의 config와 `metadata/tables.json`에서 확인한다.
"""
    text = _splice(
        text, "## 범위와 해석의 한계\n\n", "## 범위와 해석의 한계\n\n" + scope
    )
    text = _splice(
        text, "서울의 마지막 주 매매지수를", "전국 집계와 서울의 마지막 주 매매지수를"
    )
    text = _splice(
        text, '(sale.cls_nm == "서울")', 'sale.cls_nm.isin(["전국", "서울"])'
    )
    text = _splice(
        text,
        '["period_date", "cls_nm", "value_raw", "unit_raw"]',
        '["period_date", "cls_id", "cls_fullnm", "value_raw", "unit_raw"]',
    )
    if land:
        text = _splice(
            text,
            "`grp_fullnm`·`cls_fullnm`·`period_raw`·`value_raw`(%)를 읽는다.",
            "`land_region`은 지역 `cls_fullnm`을, `land_zoning`·`land_use`는 지역 `grp_fullnm`과 "
            "분류 `cls_fullnm`을 본다. 시점은 `period_raw`, 값은 `value_raw`(%)다.",
        )
        text = _splice(text, "표별 전체 지역·분류", "표별 수록 지역·분류")

    monthly_apartment = ("A_2024_00045", "A_2024_00055")
    available = [table for table in monthly_apartment if table in (more or {})]
    if available:
        example = f'''**월간 아파트 매매·월세 가격지수** — 이 판에 있는 표에서 2026년 10월 전국 집계와 부산을 찾는다. 지역은 `cls_*`에 있다. `cls_fullnm`으로 분류 계층을 확인한 뒤 같은 표에서 `cls_id`로 계열을 선택한다.

```python
import pandas as pd

rev = "{revision}"
base = f"https://huggingface.co/datasets/{namespace}/rone-stats/resolve/{{rev}}/"
for table in {available!r}:
    data = pd.read_parquet(base + f"data/{{table}}/current.parquet", engine="pyarrow")
    rows = data.loc[(data.dtacycle_cd == "MM") & (data.period_raw == "202610")
                    & data.cls_nm.isin(["전국", "부산"])]
    print(table, rows[["cls_id", "cls_fullnm", "itm_id", "value_raw", "unit_raw", "missing_reason"]])
```

'''
        text = _splice(
            text, "## 실무에서 인용할 때\n", example + "## 실무에서 인용할 때\n"
        )
    return text


def enrich_card(
    text,
    tables,
    release_id,
    weeks,
    revision,
    pinned,
    namespace,
    land,
    more,
    curated=None,
    *,
    regional_scope=False,
):
    """Add the enriched sections; every number comes from this release's own metadata."""
    from .rone_collect import week_code

    require(
        all("regions" in t for t in tables.values()),
        "Weekly metadata lacks its region list",
    )
    require(
        land is None or all("labels_unresolved" in t for t in land.values()),
        "Land metadata predates label provenance",
    )
    kinds = "W" + ("L" if land else "") + ("T" if more else "")
    weekly_rows = sum(len(weeks) * len(t["regions"]) for t in tables.values())
    rows = weekly_rows + sum(
        t["rows"] for t in (*(land or {}).values(), *(more or {}).values())
    )
    title = next(
        line for line in text.splitlines() if line.startswith("# 한국부동산원 R-ONE ")
    )[2:]
    text = _splice(
        text,
        "configs:\n",
        card_front_matter(f"{title} (비공식 변환본)", rows) + "configs:\n",
    )
    text = _replace_line(
        text,
        "| [개별 거래 · kapa-market-data]",
        _fill(RONE_MARKET_ROWS[0], NS=namespace),
    )
    text = _replace_line(
        text,
        "| [구·월 요약 · kapa-market-stats]",
        _fill(RONE_MARKET_ROWS[1], NS=namespace),
    )
    text = _replace_line(
        text, "- **거래를 비교할 때는 먼저 판본을 맞춘다.**", RONE_MARKET_BULLET
    )

    good = [
        "시장 동향 설명(주간 아파트 매매·전세지수"
        + (", 가격지수·동향·거래량 표" if more else "")
        + ")"
    ]
    if land:
        good.append(
            "토지 시점수정에 쓸 지가변동률의 조회·누적 계산(아래 `시점수정에 쓸 때`를 따른다)"
        )
    good.append("원표와의 대조")
    audience = _fill(
        RONE_AUDIENCE,
        GOOD=", ".join(good) + ".",
        NOT_INDEX="나 다른 가격지수" if more else "",
    )
    heading = next(
        line
        for line in text.splitlines()
        if re.fullmatch(r"## (세|네|다섯) 데이터 비교", line)
    )
    text = _splice(text, heading + "\n", audience + heading + "\n")
    if regional_scope:
        text = regional_card_sections(text, weeks, revision, namespace, land, more)

    from .rone_land import LAND_TABLES

    if land:
        region_id, zoning_id = list(LAND_TABLES)[:2]
        end = next(iter(land.values()))["period_end"]
        start = max(next(iter(land.values()))["period_start"], _months_back(end, 2))
        months = [
            _months_back(end, n)
            for n in range(2, -1, -1)
            if _months_back(end, n) >= start
        ]
        template = RONE_LAND_EXAMPLE
        if regional_scope:
            template = _splice(
                template,
                'zoning.grp_fullnm.str.contains("서울", na=False)',
                'zoning.grp_nm.isin(["전국", "부산"])',
            )
        example = _fill(
            template,
            P1=start,
            P2=end,
            MONTHS=", ".join(f'"{m}"' for m in months),
            REVISION=revision,
            NS=namespace,
            ZONING=zoning_id,
        )
        text = _splice(
            text, "## 실무에서 인용할 때\n", example + "## 실무에서 인용할 때\n"
        )

    meanings = {
        **(T_MEANINGS if "T" in kinds else {}),
        **(CURATED_MEANINGS if curated else {}),
    }
    present = "".join(
        f"| `{cols}` | {kind} | {'·'.join(label for code, label in (('W', '주간'), ('L', '지가변동률'), ('T', '가격지수·동향·거래량')) if code in has and code in kinds)} | {meanings.get(cols, meaning)} |\n"
        for cols, kind, has, meaning in RONE_COLUMNS
        if set(has) & set(kinds)
    )
    text += (
        "\n## 열 형식\n\n모든 공개 파일은 Parquet다. 문자열 열은 `string`, 날짜는 `date32`, 값은 정확한 `decimal`, "
        "시각은 UTC `timestamp`다. 표에 없는 열은 그 파일에 없다.\n\n| 열 | 형식 | 들어 있는 파일 | 의미 |\n|---|---|---|---|\n"
        + present
    )

    if land or more:
        parts = [
            f"`{t['config']}` {t['labels_unresolved']:,}" for t in (land or {}).values()
        ]
        more_total = sum(t["labels_unresolved"] for t in (more or {}).values())
        if more:
            parts.append(
                f"가격지수·동향·거래량 표 합계 {more_total:,}, 표별 건수는 `metadata/tables.json`의 `labels_unresolved`"
            )
        total = sum(t["labels_unresolved"] for t in (land or {}).values()) + more_total
        if land:
            example_id = region_id
        else:
            example_id = max(
                more.values(), key=lambda t: (t["labels_unresolved"], t["statbl_id"])
            )["statbl_id"]
        unresolved = RONE_UNRESOLVED
        if curated:
            for old, new in RONE_UNRESOLVED_CURATED:
                unresolved = _splice(unresolved, old, new)
        text += (
            "\n"
            + _fill(
                unresolved,
                TOTAL=f"{total:,}",
                BREAKDOWN="; ".join(parts),
                REVISION=revision,
                NS=namespace,
                EXAMPLE=example_id,
            ).rstrip("\n")
            + "\n"
        )
        if curated:
            text += "\n" + curated_section(land, curated).rstrip("\n") + "\n"

    cadence = ["주간 아파트 지수를 매주"]
    nexts = [
        f"주간 {(nxt := week_code(week_date(weeks[-1]) + timedelta(weeks=1)))}(조사기준일 {week_date(nxt)})"
    ]
    if land:
        cadence.append("지가변동률을 매월")
        nexts.append(f"월간 지가변동률 {_next_month(end)}")
    if more:
        cadence.append("가격지수·동향·거래량 표를 표마다 월·분기·반기·연 주기로")
        nexts.append(
            "가격지수·동향·거래량 표는 동결 수집 대상 목록 v0.1.0의 수록 기간에 고정돼 있어 목록이 개정될 때 늘어난다"
        )
    rev_hint = revision if pinned else "<커밋 SHA>"
    rev_note = (
        f"이 카드의 링크는 데이터 커밋 `{revision}`에 고정돼 있다(카드만 고친 다음 커밋도 같은 데이터다)."
        if pinned
        else f"SHA는 데이터셋 페이지의 *Files and versions → History*에서 고르거나 "
        f'`HfApi().dataset_info("{namespace}/rone-stats").sha`로 확인한다.'
    )
    return text + _fill(
        RONE_TAIL,
        NS=namespace,
        REV_HINT=rev_hint,
        REV_NOTE=rev_note,
        TITLE=title,
        RELEASE=release_id,
        SOURCE_CADENCE="한국부동산원은 " + ", ".join(cadence) + " 공표한다.",
        NEXT="; ".join(nexts),
        WEEKS=str(len(weeks)),
        ISSUES=ISSUES_URL,
    )


def land_summaries(land_snapshot):
    """Land summaries per curated-label version, computed lazily (None derives from a curated pass)."""
    from . import rone_land

    cache, shape = {}, []

    def summary(version):
        if version not in cache:
            if version is None and cache:
                cache[None] = rone_land.without_curated(next(iter(cache.values())))
            else:
                cache[version], found = rone_land.summarize(land_snapshot, version)
                shape[:] = [found]
        return cache[version]

    return summary, lambda: shape[0]


def choose_edition(editions, render_card, original_card):
    """The newest edition, or for verification the edition whose card matches the existing one."""
    edition = editions[0]
    card_bytes = render_card(edition)
    if original_card is not None and card_bytes != original_card:
        for candidate_edition in editions[1:]:
            candidate = render_card(candidate_edition)
            if candidate == original_card:
                return candidate_edition, candidate
    return edition, card_bytes


def render_with_tables(
    raw, land_raw, tables_raw, stage, card_data_revision=None, *, original_card=None
):
    """A rone-stats/3 release: weekly tables (bytes unchanged), optional land tables, spec-driven tables."""
    from . import rone_land, rone_tables

    release_id, observed, weeks, tables, by_table = load_snapshot(raw)
    land_snapshot = rone_land.load(land_raw) if land_raw is not None else None
    more_snapshot = rone_tables.load(tables_raw)
    ext = "parquet"
    all_rows = [r for rows in by_table.values() for r in rows]
    files = []

    def weekly_record(rel, rows, current_tables):
        files.append(
            {
                "path": rel,
                "sha256": digest((stage / rel).read_bytes()),
                "rows": rows,
                "period_start": weeks[0],
                "period_end": weeks[-1],
                "regions": list(REGIONS),
                "source_table_urls": [
                    tables[t]["source_table_url"] for t in current_tables
                ],
                "retrieved_on_kst": tables[current_tables[0]]["retrieved_on_kst"],
            }
        )

    for table, rows in by_table.items():
        rel = f"data/{table}/current.{ext}"
        (stage / rel).parent.mkdir(parents=True)
        write_parquet(
            stage / rel, rows, all_rows
        )  # Same rows and schema as a weekly-only release.
        weekly_record(rel, len(rows), [table])
    more, shapes = rone_tables.summarize(more_snapshot)
    ids = [
        release_id,
        *([land_snapshot["release_id"]] if land_snapshot else []),
        more_snapshot["release_id"],
    ]
    combined_id = "+".join(ids)
    args = tables, combined_id, weeks, ext, card_data_revision
    if land_snapshot is not None:
        land_for, shape = land_summaries(land_snapshot)

        def render_card(edition):
            return card(
                *args,
                land=land_for(edition.get("curated_labels")),
                land_card=2,
                tables_more=more,
                **edition,
            ).encode("utf-8")
    else:

        def render_card(edition):
            return card(*args, tables_more=more, **edition).encode("utf-8")

    # The card needs only metadata, so the edition (and with it the label policy) is fixed before writing data.
    edition, card_bytes = choose_edition(
        TABLES_CARD_EDITIONS, render_card, original_card
    )
    land = {}
    if land_snapshot is not None:
        land = land_for(edition.get("curated_labels"))
        for table, summary in land.items():
            rel = f"data/{table}/current.{ext}"
            (stage / rel).parent.mkdir(parents=True)
            rone_land.write_parquet(
                stage / rel,
                land_snapshot,
                table,
                shape(),
                curated=edition.get("curated_labels"),
            )
            files.append(
                {
                    "path": rel,
                    "sha256": digest((stage / rel).read_bytes()),
                    "rows": summary["rows"],
                    "config": summary["config"],
                    "period_start": summary["period_start"],
                    "period_end": summary["period_end"],
                    "source_table_urls": [summary["source_table_url"]],
                    "retrieved_on_kst": summary["retrieved_on_kst"],
                }
            )
    for table, summary in more.items():
        rel = f"data/{table}/current.{ext}"
        (stage / rel).parent.mkdir(parents=True)
        rone_tables.write_parquet(stage / rel, more_snapshot, table, shapes[table])
        files.append(
            {
                "path": rel,
                "sha256": digest((stage / rel).read_bytes()),
                "rows": summary["rows"],
                "config": summary["config"],
                "cycles": summary["cycles"],
                "value_kind": summary["value_kind"],
                "source_table_urls": [summary["source_table_url"]],
                "retrieved_on_kst": summary["retrieved_on_kst"],
            }
        )
    all_tables = {**tables, **land, **more}
    extra_urls = [t["source_table_url"] for t in (*land.values(), *more.values())]
    (stage / "metadata").mkdir()
    (stage / "metadata/tables.json").write_bytes(
        json_bytes({"schema_version": SCHEMA_TABLES, "tables": all_tables})
    )
    weekly_record("metadata/tables.json", len(all_tables), list(tables))
    files[-1]["source_table_urls"] += extra_urls
    (stage / "README.md").write_bytes(card_bytes)
    weekly_record("README.md", None, list(tables))
    if land_snapshot:
        files[-1].update(
            monthly_period_start=land_snapshot["months"][0],
            monthly_period_end=land_snapshot["months"][-1],
        )
    files[-1]["source_table_urls"] += extra_urls
    (stage / "manifests").mkdir()
    rows = len(all_rows) + sum(t["rows"] for t in (*land.values(), *more.values()))
    snapshots = {
        "weekly": release_id,
        **({"land": land_snapshot["release_id"]} if land_snapshot else {}),
        "tables": more_snapshot["release_id"],
    }
    observed_at = {
        "weekly": observed,
        **({"land": land_snapshot["observed_at"]} if land_snapshot else {}),
        "tables": more_snapshot["observed_at"],
    }
    (stage / "manifests/release.json").write_bytes(
        json_bytes(
            {
                "schema_version": SCHEMA_TABLES,
                "dataset": f"{edition['namespace']}/rone-stats",
                "release_id": combined_id,
                "snapshots": snapshots,
                "observed_at": observed_at,
                "format": ext,
                "rows": rows,
                "files": sorted(files, key=lambda f: f["path"]),
            }
        )
    )
    return rows, ext


def render(
    raw,
    stage,
    card_data_revision=None,
    *,
    original_card=None,
    land_raw=None,
    tables_raw=None,
):
    if tables_raw is not None:
        return render_with_tables(
            raw,
            land_raw,
            tables_raw,
            stage,
            card_data_revision,
            original_card=original_card,
        )
    if land_raw is not None:
        return render_with_land(
            raw, land_raw, stage, card_data_revision, original_card=original_card
        )
    release_id, observed, weeks, tables, by_table = load_snapshot(raw)
    ext = "parquet"  # A runtime dependency; never silently change the release format.
    all_rows = [r for rows in by_table.values() for r in rows]
    files = []

    def record(rel, rows=None, table=None):
        current_tables = [table] if table else list(tables)
        files.append(
            {
                "path": rel,
                "sha256": digest((stage / rel).read_bytes()),
                "rows": rows,
                "period_start": weeks[0],
                "period_end": weeks[-1],
                "regions": list(REGIONS),
                "source_table_urls": [
                    tables[t]["source_table_url"] for t in current_tables
                ],
                "retrieved_on_kst": tables[current_tables[0]]["retrieved_on_kst"],
            }
        )

    for table, rows in by_table.items():
        rel = f"data/{table}/current.{ext}"
        path = stage / rel
        path.parent.mkdir(parents=True)
        write_parquet(path, rows, all_rows)
        record(rel, len(rows), table)
    (stage / "metadata").mkdir()
    (stage / "metadata/tables.json").write_bytes(
        json_bytes({"schema_version": SCHEMA, "tables": tables})
    )
    record("metadata/tables.json", len(tables))
    args = tables, release_id, weeks, ext, card_data_revision
    edition, card_bytes = choose_edition(
        WEEKLY_CARD_EDITIONS, lambda e: card(*args, **e).encode("utf-8"), original_card
    )
    namespace = edition["namespace"]
    (stage / "README.md").write_bytes(card_bytes)
    record("README.md")
    (stage / "manifests").mkdir()
    (stage / "manifests/release.json").write_bytes(
        json_bytes(
            {
                "schema_version": SCHEMA,
                "dataset": f"{namespace}/rone-stats",
                "release_id": release_id,
                "observed_at": observed,
                "format": ext,
                "rows": len(all_rows),
                "files": sorted(files, key=lambda f: f["path"]),
            }
        )
    )
    return len(all_rows), ext


def render_with_land(
    raw, land_raw, stage, card_data_revision=None, *, original_card=None
):
    """A release with the weekly tables (bytes unchanged) and the three monthly land tables."""
    from . import rone_land

    release_id, observed, weeks, tables, by_table = load_snapshot(raw)
    land_snapshot = rone_land.load(land_raw)
    combined_id = f"{release_id}+{land_snapshot['release_id']}"
    ext = "parquet"
    all_rows = [r for rows in by_table.values() for r in rows]
    files = []
    args = tables, combined_id, weeks, ext, card_data_revision
    land_for, shape = land_summaries(land_snapshot)
    # The card needs only metadata, so the edition (and with it the label policy) is fixed before writing data.
    edition, card_bytes = choose_edition(
        LAND_CARD_EDITIONS,
        lambda e: card(*args, land=land_for(e.get("curated_labels")), **e).encode(
            "utf-8"
        ),
        original_card,
    )
    land = land_for(edition.get("curated_labels"))

    def weekly_record(rel, rows, current_tables):
        files.append(
            {
                "path": rel,
                "sha256": digest((stage / rel).read_bytes()),
                "rows": rows,
                "period_start": weeks[0],
                "period_end": weeks[-1],
                "regions": list(REGIONS),
                "source_table_urls": [
                    tables[t]["source_table_url"] for t in current_tables
                ],
                "retrieved_on_kst": tables[current_tables[0]]["retrieved_on_kst"],
            }
        )

    for table, rows in by_table.items():
        rel = f"data/{table}/current.{ext}"
        (stage / rel).parent.mkdir(parents=True)
        write_parquet(
            stage / rel, rows, all_rows
        )  # Same rows and schema as a weekly-only release.
        weekly_record(rel, len(rows), [table])
    for table, summary in land.items():
        rel = f"data/{table}/current.{ext}"
        (stage / rel).parent.mkdir(parents=True)
        rone_land.write_parquet(
            stage / rel,
            land_snapshot,
            table,
            shape(),
            curated=edition.get("curated_labels"),
        )
        files.append(
            {
                "path": rel,
                "sha256": digest((stage / rel).read_bytes()),
                "rows": summary["rows"],
                "config": summary["config"],
                "period_start": summary["period_start"],
                "period_end": summary["period_end"],
                "source_table_urls": [summary["source_table_url"]],
                "retrieved_on_kst": summary["retrieved_on_kst"],
            }
        )
    all_tables = {**tables, **land}
    (stage / "metadata").mkdir()
    (stage / "metadata/tables.json").write_bytes(
        json_bytes({"schema_version": SCHEMA_LAND, "tables": all_tables})
    )
    weekly_record("metadata/tables.json", len(all_tables), list(tables))
    files[-1]["source_table_urls"] += [t["source_table_url"] for t in land.values()]
    (stage / "README.md").write_bytes(card_bytes)
    weekly_record("README.md", None, list(tables))
    files[-1].update(
        monthly_period_start=land_snapshot["months"][0],
        monthly_period_end=land_snapshot["months"][-1],
    )
    files[-1]["source_table_urls"] += [t["source_table_url"] for t in land.values()]
    (stage / "manifests").mkdir()
    rows = len(all_rows) + sum(t["rows"] for t in land.values())
    (stage / "manifests/release.json").write_bytes(
        json_bytes(
            {
                "schema_version": SCHEMA_LAND,
                "dataset": f"{edition['namespace']}/rone-stats",
                "release_id": combined_id,
                "snapshots": {
                    "weekly": release_id,
                    "land": land_snapshot["release_id"],
                },
                "observed_at": {
                    "weekly": observed,
                    "land": land_snapshot["observed_at"],
                },
                "format": ext,
                "rows": rows,
                "files": sorted(files, key=lambda f: f["path"]),
            }
        )
    )
    return rows, ext


def build(
    raw,
    output,
    *,
    verify=False,
    card_data_revision=None,
    land_raw=None,
    tables_raw=None,
):
    raw, output = checked_path(raw), checked_path(output)
    require(
        not raw.is_relative_to(output) and not output.is_relative_to(raw),
        "Private snapshot and public output must be separate trees",
    )
    others = [checked_path(p) for p in (land_raw, tables_raw) if p is not None]
    trees = [raw, output, *others]
    for n, first in enumerate(trees):
        for second in trees[n + 1 :]:
            require(
                not first.is_relative_to(second) and not second.is_relative_to(first),
                "Private snapshots and public output must be separate trees",
            )
    land_raw = checked_path(land_raw) if land_raw is not None else None
    tables_raw = checked_path(tables_raw) if tables_raw is not None else None
    require(
        output.is_dir() if verify else not output.exists(),
        "Expected existing output for verify, new output for build",
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".rone-build-", dir=output.parent) as temp:
        stage = Path(temp) / "complete"
        stage.mkdir()
        result = render(
            raw,
            stage,
            card_data_revision,
            original_card=read_existing_card(output) if verify else None,
            land_raw=land_raw,
            tables_raw=tables_raw,
        )
        if verify:
            verify_tree(stage, output)
        else:
            _install_directory(stage, output, replace=False)
    return result


def compare_windows(previous: Path, current: Path) -> dict:
    """Compare validated windows; do not label a source difference an approved correction."""
    _, _, old_weeks, old_tables, old_rows = load_snapshot(previous)
    _, _, new_weeks, new_tables, new_rows = load_snapshot(current)
    require(
        new_weeks[-1] >= old_weeks[-1] and set(old_weeks) & set(new_weeks),
        "Cannot compare backwards or disjoint windows",
    )
    dimensions = (
        "statbl_nm",
        "dtacycle_cd",
        "stat_id",
        "itm_id",
        "itm_nm",
        "unit_raw",
        "regions",
        "base_period",
    )
    for table in TABLES:
        require(
            all(old_tables[table][k] == new_tables[table][k] for k in dimensions)
            and Decimal(old_tables[table]["base_value"])
            == Decimal(new_tables[table]["base_value"]),
            "Series definition changed; manual review required",
        )

    def index(rows):
        return {
            (table, r["dtacycle_cd"], r["itm_id"], r["cls_id"], r["period_raw"]): (
                r["period_date"],
                r["value"],
                r["missing_reason"],
            )
            for table in TABLES
            for r in rows[table]
        }

    old, new = index(old_rows), index(new_rows)
    return {
        "entered_rows": len(new.keys() - old.keys()),
        "expired_rows": len(old.keys() - new.keys()),
        "revised_keys": sorted(k for k in old.keys() & new.keys() if old[k] != new[k]),
    }
