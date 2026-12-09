# SPDX-License-Identifier: AGPL-3.0-only
"""Build/verify the phase-1 public tree from a complete redacted R-ONE snapshot."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import tempfile

from ..dataset_card import LICENSE_METADATA, LICENSE_SCOPE, UNOFFICIAL_EN, UNOFFICIAL_KO
from kapa_runtime.storage.metadata import read_metadata

from .common import CARD_EDITIONS, checked_path, full_sha, read_existing_card, verify_tree
from .rone_collect import (
    DATA, KST, META, MISSING, NUMBER, PAGE_SIZE, REGIONS, TABLES, WEEK_COUNT, Invalid, NumberToken,
    base_reference, digest, discover, json_bytes, json_doc,
    page_count, parse_response, require, row_identity, scoped_identity, validate_end,
    validate_meta, week_date,
)

SCHEMA = "rone-weekly-stats/1"
TERMS = "https://www.reb.or.kr/r-one/portal/intro/userAgreementPage.do"
CATALOG = "https://www.data.go.kr/data/15134761/openapi.do"
SOURCE = "https://www.reb.or.kr/r-one/portal/stat/easyStatPage/"
CATALOG_TABLES = dict(zip(TABLES, ("15069873", "15069893")))
COLUMNS = ("statbl_id", "statbl_nm", "dtacycle_cd", "itm_id", "itm_nm", "itm_fullnm", "cls_id", "cls_nm", "cls_fullnm",
           "period_raw", "period_date", "value_raw", "value", "unit_raw", "base_period", "base_value", "missing_reason",
           "source_published_at", "observed_at", "release_id")


def read_pages(raw, refs, prefix, service, size, used, *, expected=None, identity=None):
    require(isinstance(refs, list) and bool(refs), "Missing raw page list")
    rows, count, seen = [], None, set()
    for page, ref in enumerate(refs, 1):
        name = f"{prefix}-{page:03d}.json"
        require(ref["name"] == name and name not in used, "Invalid or repeated raw filename")
        path = checked_path(raw / name)
        require(path.is_file() and path.resolve().parent == raw, "Invalid raw page path")
        payload = read_metadata(path, as_bytes=True)
        require(digest(payload) == ref["sha256"], "Raw page digest mismatch")
        total, batch = parse_response(payload.decode("utf-8"), service)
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
    require(len(raw) <= 128 and NUMBER.fullmatch(raw),
            "Unrecognized source value")
    value = Decimal(raw)
    exponent = value.as_tuple().exponent
    require(-76 <= exponent <= 76 and value.adjusted() < 76, "Source number exceeds supported decimal range")
    return raw, value, None


def load_snapshot(raw):
    raw = checked_path(raw)
    manifest_path = checked_path(raw / "snapshot.json")
    require(manifest_path.resolve().parent == raw, "Invalid raw snapshot path")
    manifest_raw = read_metadata(manifest_path, as_bytes=True)
    snapshot = json_doc(manifest_raw.decode("utf-8"))
    require(snapshot["schema_version"] == 1 and set(snapshot["tables"]) == set(TABLES), "Unexpected raw snapshot version/scope")
    observed = datetime.fromisoformat(snapshot["observed_at"])
    require(observed.utcoffset() == timedelta(0), "Snapshot observation timestamp is not UTC")
    observed_iso = observed.astimezone(timezone.utc).isoformat(timespec="seconds")
    end = snapshot["end_week"]
    weeks = validate_end(end, observed)
    used, tables, rows_by_table = {"snapshot.json"}, {}, {}
    kst_date = observed.astimezone(KST).date().isoformat()
    release_id = f"{end}-{digest(manifest_raw)[:20]}"
    for table in TABLES:
        spec = snapshot["tables"][table]
        meta, = read_pages(raw, spec["meta"], f"{table}-meta", META, 5, used, expected=1)
        validate_meta(meta, table)
        base_date, base_value = base_reference(meta.get("RPSTUI_NM"))
        require(date.fromisoformat(base_date) <= observed.astimezone(KST).date(), "Future table basis")
        discovery = read_pages(raw, spec["discovery"], f"{table}-discovery", DATA, PAGE_SIZE, used,
                               identity=lambda r: row_identity(r, table, [end]))
        item, regions = discover(discovery, table, end)
        require(set(spec["series"]) == set(REGIONS), "Raw regions disagree with scope")
        rows = []
        for index, region in enumerate(REGIONS, 1):
            source = regions[region]
            cls = source["cls_id"]
            series = read_pages(raw, spec["series"][region], f"{table}-series{index}", DATA, PAGE_SIZE, used,
                                expected=WEEK_COUNT, identity=lambda r: scoped_identity(r, table, weeks, item, cls))
            require({r["WRTTIME_IDTFR_ID"] for r in series} == set(weeks), "Missing week in series")
            for row in series:
                raw_week = row["WRTTIME_IDTFR_ID"]
                dt = week_date(raw_week)
                require(row.get("WRTTIME_DESC") == dt.isoformat(), "Investigation date disagrees with week")
                require(row.get("ITM_NM") == row.get("ITM_FULLNM") == row.get("UI_NM") == "지수",
                        "Item name or index unit changed or missing")
                require((row.get("CLS_NM"), row.get("CLS_FULLNM")) == (source["cls_nm"], source["cls_fullnm"]),
                        "Classification name changed for confirmed ID")
                require("DTA_VAL" in row, "Missing DTA_VAL field")
                raw_value, value, missing = exact_value(row["DTA_VAL"])
                require(raw_week != end or value is not None, "Latest requested week lacks a published index value")
                rows.append(dict(zip(COLUMNS, (
                    table, meta["STATBL_NM"], "WK", item, row["ITM_NM"], row["ITM_FULLNM"], cls, row["CLS_NM"],
                    row["CLS_FULLNM"], raw_week, dt, raw_value, value, row["UI_NM"], date.fromisoformat(base_date),
                    Decimal(base_value), missing, None, observed_iso, release_id,
                ), strict=True)))
        rows_by_table[table] = sorted(rows, key=lambda r: (r["period_raw"], r["cls_id"]))
        tables[table] = {
            "statbl_id": table, "statbl_nm": meta["STATBL_NM"], "dtacycle_cd": "WK", "stat_id": meta.get("STAT_ID"),
            "itm_id": item, "itm_nm": "지수", "unit_raw": "지수", "regions": regions, "first_observation": "unknown",
            "basis_raw": meta["RPSTUI_NM"], "base_period": base_date, "base_value": base_value,
            "source_table_url": f"{SOURCE}{table}.do",
            "source_catalog_url": f"https://www.data.go.kr/data/{CATALOG_TABLES[table]}/fileData.do",
            "retrieved_on_kst": kst_date,
        }
    require({p.name for p in raw.iterdir()} == used, "Unexpected files or missing files in private snapshot")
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
    types.update({column: decimal_type(pa, (row[column] for row in all_rows)) for column in ("value", "base_value")})
    # Source publication time is deliberately null until its semantics are verified.
    types["source_published_at"] = types["observed_at"] = pa.timestamp("s", tz="UTC")
    schema = pa.schema([(c, types.get(c, pa.string())) for c in COLUMNS])
    data = [{**row, "observed_at": datetime.fromisoformat(row["observed_at"])} for row in rows]
    pq.write_table(pa.Table.from_pylist(data, schema=schema), path, compression="NONE", use_dictionary=False)


# Compact coverage projections for the immutable market comparison links (not
# claims about head). Both releases have the full 25 districts after October.
MARKET_DISTRICTS = ("11110 11140 11170 11200 11215 11230 11260 11290 11305 11320 11350 11380 "
                    "11410 11440 11470 11500 11530 11545 11560").split()
MARKET_NEW_DISTRICTS = [*MARKET_DISTRICTS, "11590", "11620"]


def card(tables, release_id, weeks, ext, card_data_revision=None, *, namespace="kapanet-dev",
         legacy_license=False):
    configs = []
    attributions = []
    file_format = "Parquet" if ext == "parquet" else "CSV"
    for n, table in enumerate(TABLES):
        t = tables[table]
        configs.extend([f"- config_name: {'sale' if n == 0 else 'jeonse'}",
                        *(["  default: true"] if n == 0 else []), "  data_files:",
                        "  - split: train", f"    path: data/{table}/current.{ext}"])
        attributions.append(
            f'- 저작자·출처: 한국부동산원, R-ONE 부동산통계정보시스템, 전국주택가격동향조사 '
            f'「주간아파트동향 {TABLES[table]}(지역별)」(통계표 [{table}]({t["source_table_url"]}), '
            f'[공공데이터포털 원표 목록]({t["source_catalog_url"]})). 조회일: {t["retrieved_on_kst"]} (KST). '
            f'공표값·단위 유지, 형식만 {file_format} 변환. 한국부동산원 공식 배포본이 아님.')
    sale_id, jeonse_id = TABLES
    sale_meta = tables[sale_id]
    bases = {(t["base_period"], Decimal(t["base_value"])) for t in tables.values()}
    require(len(bases) == 1, "Cannot describe different index bases as one basis")
    basis_date, numeric_basis = bases.pop()
    basis_value = format(numeric_basis, "f")
    if "." in basis_value:
        basis_value = basis_value.rstrip("0").rstrip(".")
    first_week, last_week = (f"{w[:4]}년 {int(w[4:])}주" for w in (weeks[0], weeks[-1]))
    revision = full_sha(card_data_revision) if card_data_revision is not None else "main"
    hint = "인용할 때 HF 커밋 SHA를 함께 기록한다."
    edition, example_edition = ("같은 판의", "고정한 판") if card_data_revision else ("최신판", "최신판")
    citation_hint = "인용할 때는 고정 파일의 판본을 확인한다." if card_data_revision else hint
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
    front = f"---\nlanguage: [ko]\n{license_field}\nconfigs:\n" + "\n".join(configs) + "\n---\n"
    notice = "" if legacy_license else f"{UNOFFICIAL_KO}\n\n{UNOFFICIAL_EN}\n\n"
    license_section = "" if legacy_license else (
        f"## 라이선스\n\n{LICENSE_SCOPE}\n"
        "원본 한국부동산원 통계는 아래 R-ONE 서비스이용약관 및 출처 표시 조건을 따릅니다.\n\n"
    )
    return front + f"""# 한국부동산원 R-ONE 주간 아파트 가격지수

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


def render(raw, stage, card_data_revision=None, *, original_card=None):
    release_id, observed, weeks, tables, by_table = load_snapshot(raw)
    ext = "parquet"  # A runtime dependency; never silently change the release format.
    all_rows = [r for rows in by_table.values() for r in rows]
    files = []

    def record(rel, rows=None, table=None):
        current_tables = [table] if table else list(tables)
        files.append({"path": rel, "sha256": digest((stage / rel).read_bytes()), "rows": rows,
                      "period_start": weeks[0], "period_end": weeks[-1], "regions": list(REGIONS),
                      "source_table_urls": [tables[t]["source_table_url"] for t in current_tables],
                      "retrieved_on_kst": tables[current_tables[0]]["retrieved_on_kst"]})

    for table, rows in by_table.items():
        rel = f"data/{table}/current.{ext}"
        path = stage / rel
        path.parent.mkdir(parents=True)
        write_parquet(path, rows, all_rows)
        record(rel, len(rows), table)
    (stage / "metadata").mkdir()
    (stage / "metadata/tables.json").write_bytes(json_bytes({"schema_version": SCHEMA, "tables": tables}))
    record("metadata/tables.json", len(tables))
    namespace = CARD_EDITIONS[0][0]
    args = tables, release_id, weeks, ext, card_data_revision
    card_bytes = card(*args).encode("utf-8")
    if original_card is not None and card_bytes != original_card:
        for historical_namespace, historical_license in CARD_EDITIONS[1:]:
            candidate = card(*args, namespace=historical_namespace, legacy_license=historical_license).encode("utf-8")
            if candidate == original_card:
                namespace = historical_namespace
                card_bytes = candidate
                break
    (stage / "README.md").write_bytes(card_bytes)
    record("README.md")
    (stage / "manifests").mkdir()
    (stage / "manifests/release.json").write_bytes(json_bytes({
        "schema_version": SCHEMA, "dataset": f"{namespace}/rone-stats", "release_id": release_id,
        "observed_at": observed, "format": ext, "rows": len(all_rows), "files": sorted(files, key=lambda f: f["path"]),
    }))
    return len(all_rows), ext


def build(raw, output, *, verify=False, card_data_revision=None):
    raw, output = checked_path(raw), checked_path(output)
    require(not raw.is_relative_to(output) and not output.is_relative_to(raw),
            "Private snapshot and public output must be separate trees")
    require(output.is_dir() if verify else not output.exists(), "Expected existing output for verify, new output for build")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".rone-build-", dir=output.parent) as temp:
        stage = Path(temp) / "complete"
        stage.mkdir()
        result = render(raw, stage, card_data_revision, original_card=read_existing_card(output) if verify else None)
        if verify:
            verify_tree(stage, output)
        else:
            stage.rename(output)
    return result


def compare_windows(previous: Path, current: Path) -> dict:
    """Compare validated windows; do not label a source difference an approved correction."""
    _, _, old_weeks, old_tables, old_rows = load_snapshot(previous)
    _, _, new_weeks, new_tables, new_rows = load_snapshot(current)
    require(new_weeks[-1] >= old_weeks[-1] and set(old_weeks) & set(new_weeks),
            "Cannot compare backwards or disjoint windows")
    dimensions = ('statbl_nm', 'dtacycle_cd', 'stat_id', 'itm_id', 'itm_nm', 'unit_raw', 'regions',
                  'base_period')
    for table in TABLES:
        require(all(old_tables[table][k] == new_tables[table][k] for k in dimensions)
                and Decimal(old_tables[table]['base_value']) == Decimal(new_tables[table]['base_value']),
                "Series definition changed; manual review required")

    def index(rows):
        return {(table, r['dtacycle_cd'], r['itm_id'], r['cls_id'], r['period_raw']):
                (r['period_date'], r['value'], r['missing_reason']) for table in TABLES for r in rows[table]}

    old, new = index(old_rows), index(new_rows)
    return {'entered_rows': len(new.keys() - old.keys()), 'expired_rows': len(old.keys() - new.keys()),
            'revised_keys': sorted(k for k in old.keys() & new.keys() if old[k] != new[k])}
