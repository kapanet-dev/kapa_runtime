<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# 표준지 공간 정규화 (비활성, 로컬 전용)

공간자료의 수집 대상은 전국입니다. 첫 점검 지역은 서울 관악구이며, 현재 시범 자료는 로컬 전용입니다. 지역별 원천 판본과 이용 조건을 확인한 뒤 공개 범위를 결정합니다.

표준지공시지가 원장(CSV)과 표준지 공간정보(SHP)를 PNU·기준연도로 1:1 결합하고 필지 내부 대표점을 만드는
P1 파일럿의 승인된 규칙을 옮겨 둔 것이다. **수집기가 아니며 활성화하지 않는다.** CLI 명령, 상태 DB, snapshot,
MCP, HF 역할 어디에도 연결되어 있지 않고 네트워크를 쓰지 않는다. 평가액·추천·순위를 만들지 않으며
대표점 거리는 측량·경계 확정이 아니다.

| 구성 | 위치 | 의존성 |
|---|---|---|
| 결합·속성 정규화·격리 사유·커버리지·QA 표본·manifest·출력 검증 | [`kapa_runtime.spatial.standard_land`](../src/kapa_runtime/spatial/standard_land.py) | 표준 라이브러리 + pyarrow (잠금 파일 그대로) |
| 출처·판본·권리·좌표계·해시 기록 | [`provenance.json`](../src/kapa_runtime/spatial/provenance.json) | — |
| SHP/DBF 읽기, 다각형 복원, 대표점, EPSG:5186→5179/4326 변환 | [`tools/build_standard_points.py`](../tools/build_standard_points.py) | [`tools/spatial-requirements.txt`](../tools/spatial-requirements.txt)의 고정판, **별도 venv** |
| 합성 fixture와 기대값 | [`tests/fixtures/spatial/`](../tests/fixtures/spatial/README.md) | — |

기하 패키지(pyshp, shapely, pyproj)는 런타임 `uv.lock`에 넣지 않는다. 잠금 파일은 T4 아파트 기준선 골든의
입력이므로 바꾸면 골든 재생성 승인이 필요하다. 그래서 CI는 순수 규칙과 합성 fixture 재현을 항상 검사하고,
기하 도구 시험(`tests/test_spatial_points_tool.py`)은 기하 패키지가 있는 환경에서만 실행된다(없으면 skip).

## 권리와 보관 경계

- 원장 A(공공데이터포털 15004246): 이용허락범위 제한 없음, 출처·판 표시. 속성 공개는 P4 별도 승인 후보일 뿐 승인되지 않았다.
- 공간 B(VWorld dsId=17 D152): CC BY 2.0 KR. 저작권상 허용과 국외 반출은 별개다. 면·좌표·대표점은 국내 로컬 전용이며
  해외 HF·클라우드·CI에 두지 않는다. 연속지적도(dsId=30563, CC BY-NC-ND)와 VWorld API 응답은 쓰지 않거나 저장하지 않는다.
- 원자료, 추출본, 경계 파일, 산출물(Parquet·manifest·QA 표본)은 저장소에 넣지 않는다. 판본·크기·SHA-256만 `provenance.json`에 남긴다.
- 저장소 fixture는 전부 합성이다(가짜 PNU·가격·다각형, EPSG:5186 가원점 부근).

## 로컬 실행(운영자)

저장소 밖 국내 로컬 작업 폴더에서, 저장소와 별도의 venv를 만든다.

```sh
python -m venv ../_spatial-venv
../_spatial-venv/Scripts/python -m pip install -r tools/spatial-requirements.txt   # Linux/macOS: ../_spatial-venv/bin/python
../_spatial-venv/Scripts/python -I -B tools/build_standard_points.py --ledger <원장 추출 CSV> --shp <D152 .shp> --sigungu 11620 --district-boundary-wkt <EPSG:5179 WKT> --out <새 출력 폴더>
uv run --locked python -I -B -c "import json,sys; from pathlib import Path; from kapa_runtime.spatial.standard_land import check_outputs; print(json.dumps(check_outputs(Path(sys.argv[1])), indent=2))" <출력 폴더>
```

`check_outputs`는 다섯 산출 파일을 다시 읽어 행 수·키·CRS 메타·왕복 오차 한도를 대조하고 좌표 해시(1 mm·1e-8°
양자화)와 커버리지 해시, 파일 SHA-256을 돌려준다. 권리나 판본을 증명하지는 않는다. 같은 입력과 같은 고정판이면
다섯 파일이 바이트 단위로 같다. 이전 산출물과 비교할 때는 같은 고정판 venv를 쓴다.

복귀: 이 기능은 비활성이므로 되돌릴 운영 상태가 없다. 런타임 코드는 이전 커밋으로, 산출물은 이전 로컬 출력 폴더로 돌아간다.

## Ledger column mapping

The loader requires the following exact 43 source headers, in order. Output Parquet uses the documented snake_case names. PNU is text, exactly 19 characters; price columns are int64 in 원/㎡; area is float64 in ㎡. Remaining columns are text (preserving leading zeros and Korean labels). Numeric-looking identifiers remain strings.

| Source header | Output name | Type / unit |
|---|---|---|
| 일련번호 | serial_number | string |
| 토지대장번호(PNU) | pnu | 19-character string |
| 시군구 | sigungu_code | string |
| 읍면동리 | eupmyeondongri_code | string |
| 지번구분 | lot_type_code | string |
| 본번지 | main_lot_number | string |
| 부번지 | sub_lot_number | string |
| 시도명 | sido_name | string |
| 시군구명 | sigungu_name | string |
| 소재지 | address | string |
| 지목 | land_category | string |
| 면적 | area_m2 | float64, ㎡ |
| 용도지역1 | zoning_1 | string |
| 용도지역2 | zoning_2 | string |
| 용도지구1 | district_1 | string |
| 계획시설저촉여부 | planning_facility_conflict | string |
| 계획시설 | planning_facility | string |
| 기타제한1 | other_restriction_1 | string |
| 농지구분 | farmland_type | string |
| 경지정리 | land_consolidation | string |
| 임야구분 | forest_type | string |
| 이용상황 | land_use | string |
| 주위환경 | surrounding_environment | string |
| 주위환경_기타 | surrounding_environment_other | string |
| 지세 | terrain | string |
| 형상 | shape | string |
| 방위 | aspect | string |
| 도로거리 | road_distance | string |
| 도로교통 | road_access | string |
| 철도거리 | rail_distance | string |
| 하수거리 | sewer_distance | string |
| 전년지가 | previous_price_won_per_m2 | int64, 원/㎡ |
| 공시지가 | official_price_won_per_m2 | int64, 원/㎡ |
| 지리적위치1 | geographic_location_1 | string |
| 지리적위치2 | geographic_location_2 | string |
| 특수제한1 | special_restriction_1 | string |
| 특수제한2 | special_restriction_2 | string |
| 대규모_사업_방식 | large_project_method | string |
| 대규모_사업_단계 | large_project_stage | string |
| 도로구분 | road_type | string |
| 위험시설접근성 | hazard_facility_accessibility | string |
| 묘지소재불리여건 | cemetery_disadvantage | string |
| 중복지정용도지역 | overlapping_zoning | string |

A blank previous price is null; a malformed nonblank previous price is quarantined.
The current price and area are compared as exact decimals before storage. PNUs
must contain exactly 19 ASCII digits, with leading zeros intact. Ledger period
2026-01 is given by the approved edition, not a CSV field; D152 period is checked
on every match. The output includes only validated joins. For rejected keys,
`quarantine.parquet` holds one row per distinct key, its first failure, and the
number of scoped source rows on each side.

`standard_points_5179.parquet` stores `pnu` (string), `x`/`y` (float64 metres in
EPSG:5179, easting/northing), `lon`/`lat` (float64 degrees in EPSG:4326), and
`geometry` (2D point WKB with GeoParquet CRS metadata). D152 `A10`, `A11`, and
`A25`–`A28` are carried as nullable raw strings under their source names, with
no units or meanings inferred. These fields do not affect matching or QA.

### QA sample eligibility

- General residential: lot type `1`, actual-use label exactly `단독주택`, `다가구`,
  `다세대`, `연립주택`, or `아파트`. Mixed use and zoning alone do not qualify.
- Mountain lot: lot type `2` (`A3` matches ledger `지번구분`).
- Split/merge candidate: multiple polygon components or a nonzero numeric
  `부번지`. These are flags for review, not claims that a change occurred.
- Concave/multipart: more than one component or a concave exterior; a hole alone
  does not make a convex exterior concave.
- Near district boundary: representative point no more than 100 m from the
  boundary of the district (Multi)Polygon in EPSG:5179. Supply authorized local
  2D WKT with `--district-boundary-wkt`; WKT coordinates must already be in
  EPSG:5179. Without it, the manifest reports all five as short. The bounding box
  and spatial extent of standard parcels are not administrative boundaries.

QA selection uses the documented stratum order and reassigns overlapping
candidates when needed to fill more slots without changing earlier stratum
counts. No PNU is selected twice. Within each stratum rows sort by PNU, except
near boundary rows sort by ascending distance then PNU. The manifest records
eligible, selected, and shortfall counts, and all five output files are written
locally even when there are no accepted points. Use a fresh output directory for
every operator run.

### Grouped coverage in the manifest

`grouped_coverage.legal_dong` uses ledger `읍면동리`; for a SHP-only key,
use PNU digits 6–10 if it is a valid district PNU. Missing dong is `<unknown>`.
`grouped_coverage.residential_group` uses the exact residential labels above,
`주상용` for `mixed_residential_commercial`, `other_labeled` for other nonblank
labels, and `unknown` for blank labels or SHP-only keys. The four residential
buckets are always present. Legal dongs observed on either source are retained
with their zero counts even if every parcel is rejected.

`validated_join_keys` passes key, source uniqueness, period, and attribute
checks before geometry validation. `validated_join_rate` and
`spatial_coverage_rate` divide validated joins and accepted points respectively
by distinct ledger keys in the group, including rejected ledger keys.
`quarantine_rate` divides distinct quarantined keys by all distinct keys in that
group. A zero denominator yields `0.0`; refer to the stage counts to distinguish
no input from zero coverage on nonempty input. A conflicting duplicate is counted
once per group in which it was observed, so grouped key/SHP counts need not sum
to district totals; ledger row counts are attributed to their own source groups.

### Projection approval and PNU agreement

The production `APPROVED_PRJ` entry in `standard_land.py` pins the orchestrator-provided raw SHA-256
for the VWorld D152 Seoul edition. A reviewed normalized entry may instead pin
the SHA-256 after stripping a UTF-8 BOM, unifying line endings and trimming
trailing spaces/tabs per line and final blank lines. Exactly one entry must match;
never register both modes for the same file. An unapproved file is rejected
before PROJ parses it. Independently review any replacement WKT and its source
before adding its fingerprint, label and provenance to the table; matching
EPSG:5186 alone is not approval. The parsed CRS and two control projections are
then checked as independent safeguards.

PNU digits are district (1–5), legal dong (6–10), lot type (11), main lot
(12–15), and sub-lot (16–19). All five ledger fields must match exactly. DBF
`A24`, `A1`, and `A3` must match the district, the first ten digits, and the lot
type, respectively. Only lot types `1` and `2` are accepted. A mismatch triggers
quarantine and the key is excluded from QA. `ledger_valid_unique_keys` also
requires agreement between the ledger and PNU.

### Safety regression tests

In `tests/test_spatial_points_tool.py` (geometry environment) unless noted.

| Guard | Test that detects its removal |
|---|---|
| Exact .prj fingerprint allowlist | `test_prj_unknown_valid_crs_requires_reviewed_hash`; attack variants also tested by `test_prj_rejects_duplicate_wkt_keys` and `test_prj_rejects_multiple_complete_definitions` |
| Parsed CRS equivalence | `test_wrong_and_conflicting_projection_fails_even_if_hash_approved` |
| 1 mm actual-file control projection | `test_prj_control_point_checks_actual_file_projection` (injects a 2 mm file-only offset) |
| All five ledger and three DBF PNU-derived fields and valid lot type | `test_each_pnu_derived_field_and_invalid_lot_type_quarantined` |
| Strict original-polygon inclusion | `test_point_fault_in_donut_hole_is_quarantined` (injects a point in the hole) |
| 1 cm round-trip cutoff | `test_reverse_transform_fault_over_1_cm_stops_run` (injects a 2 cm reverse error while still inside) |
