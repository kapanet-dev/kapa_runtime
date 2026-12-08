<!-- SPDX-License-Identifier: AGPL-3.0-only -->
---
language: [ko]
configs:
- config_name: sale
  data_files: monthly_gu_sale.csv
- config_name: rent
  data_files: monthly_gu_rent.csv
- config_name: coverage
  data_files: coverage.csv
---
# 서울 아파트 매매·전월세 월별 실거래 요약

데이터셋 ID: `pacappkor/kapa-market-stats`

이 판의 실제 관측 범위: 계약 연월 매매: 2026-10(1개 구); 전월세: 관측 없음. `monthly_gu_sale.csv` 1행, `monthly_gu_rent.csv` 0행, `coverage.csv` 6,275행(2006-01~2026-11 × 25개 구).

## 세 데이터 비교

| 자료 | 한 행 · 지역 | 단위 | 이 판의 수록 기간과 한계 | 갱신 방식 |
|---|---|---|---|---|
| [개별 거래 · kapa-market-data](https://huggingface.co/datasets/pacappkor/kapa-market-data/tree/efa902db5ef6b3f2adc6377d97b1a011aeca7188) | 서울 아파트 매매·전월세 신고 1건(매매 해제 포함) | 거래금액·보증금: 원, 월세액: 원/월, 면적: ㎡ | `daily-20261203-2006`: 계약월 2025-10~2026-12. 2025-10은 21개 구, 최신 월은 잠정 | 수집한 관측을 누적하고 릴리스마다 선택분 갱신 |
| [구·월 요약 · kapa-market-stats](https://huggingface.co/datasets/pacappkor/kapa-market-stats/tree/main) | 서울 자치구 × 계약월(매매·전월세 별도 표) | 건, 만원, 만원/㎡, 만원/월 | 원본 `fixture`: 매매: **2026-10은 1개 구만**; 전월세: 관측 없음. 최신 월은 잠정이며 **0건 ≠ 거래 없음** | 고정한 원본 판본에서 재집계할 때 수동 갱신 |
| [주간 지수 · rone-stats](https://huggingface.co/datasets/pacappkor/rone-stats/tree/3367094df62f291dda0cbdf717e7343d1c0621cb) | 전국 또는 서울 × 조사 주차(매매·전세 별도 표) | 아파트 가격지수(2026-07-06=100) | 2025년 50주~2026년 49주(52주). **토지 지가변동률이 아니므로 시점수정에 대체 금지** | 한국부동산원 주간 공표값을 수동 갱신 |

## 범위와 해석의 한계

- **거래를 비교할 때는 먼저 판본을 맞춘다.** 서비스별 관측 구는 **구·월 요약에 사용한 원본 판본**의 범위다. 원본은 이후에도 누적된다. 원본에서 거래를 셀 때는 해당 리비전의 `manifests/release.json`이 선택한 파일만 사용한다. 모든 Parquet를 합치면 과거 관측분이 중복된다. 최신 계약월의 수치는 잠정치로, 추가 신고·해제에 따라 달라질 수 있다.
- **0건이나 빈칸은 ‘거래 없음’의 증거가 아니다.** 구·월 요약에서 행이 없으면 `coverage`의 상태로 미수집과 선언 범위 밖을 구분한다. 수록 기간 밖은 조회 대상이 아니다. 행이 있어도 해제 제외로 비해제 건수가 0일 수 있고, 가격·면적 조건에 맞는 표본이 없으면 지표는 빈칸이다.
- **주간 아파트 가격지수는 토지 지가변동률이 아니다.** 기준시점 2026-07-06의 지수 수준을 100으로 나타낸 값이지, 가격(원)이나 주간 변동률(%)이 아니다. 토지의 시점수정에 이 지수를 대신 쓰지 않는다. 거래 한 건, 구·월 중위가 또는 지역 지수를 개별 물건의 시가로 전용하지 않는다. 이 자료는 법적 정확성이나 가격 판단의 타당성을 보증하지 않는다.

## 설치 없이 읽기

[Dataset Viewer](https://huggingface.co/datasets/pacappkor/kapa-market-stats/viewer/sale/train)에서 `sale`(매매), `rent`(전월세), `coverage`(관측 상태) 중 하나와 `train`을 선택한다. 설치 없이 `year_month`와 `gu_name`으로 같은 구·월을 찾을 수 있다. 예를 들어 매매 중위가를 인용하기 전에 `coverage`에서 같은 구·월의 `sale_status`를 확인한다.

**브라우저에서 최신판 CSV 받기:** [매매](https://huggingface.co/datasets/pacappkor/kapa-market-stats/resolve/main/monthly_gu_sale.csv?download=true) · [전월세](https://huggingface.co/datasets/pacappkor/kapa-market-stats/resolve/main/monthly_gu_rent.csv?download=true) · [관측 상태](https://huggingface.co/datasets/pacappkor/kapa-market-stats/resolve/main/coverage.csv?download=true). 위 뷰어는 최신판을 표시할 수 있으므로, 인용할 때 HF 커밋 SHA를 함께 기록한다.

**pandas가 있는 경우** — 강남구의 2026년 10월 매매 중위가를 읽되, 관측되지 않은 구·월을 0으로 채우지 않는다.

```python
import pandas as pd

rev = "main"
base = f"https://huggingface.co/datasets/pacappkor/kapa-market-stats/resolve/{rev}/"
keys = ["year_month", "lawd_code", "gu_name"]
sale = pd.read_csv(base + "monthly_gu_sale.csv", dtype={"lawd_code": str})
coverage = pd.read_csv(base + "coverage.csv", dtype={"lawd_code": str})
rows = coverage.merge(sale, on=keys, how="left", validate="one_to_one")
print(rows.loc[(rows.year_month == "2026-10") & (rows.lawd_code == "11680"),
               ["gu_name", "sale_status", "sale_count", "price_median_manwon"]])
```

## 실무에서 인용할 때

> **인용 예:** 국토교통부 실거래가 공개시스템 · `pacappkor/kapa-market-stats` (인용할 때 HF 커밋 SHA를 함께 기록한다.) · `monthly_gu_sale.csv`(`sale`), `coverage.csv` · 서울 강남구 아파트, 2026-10 계약, 비해제 매매 중위가(만원). 이 구·월 매매 원자료 수집일: 2026-11-01(KST, [원본 매니페스트](https://huggingface.co/datasets/pacappkor/kapa-market-data/resolve/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/manifests/release.json)의 `fetched_at`). 조회일: {직접 읽은 날짜, KST}.
>
> 다른 구·월은 해당 관측의 수집일을 확인한다. 집계일은 `provenance.json`에 없으므로 수집일·조회일로 대신 쓰지 않는다. 이 자료는 시장 동향을 설명하는 참고 통계다. 법적 검증을 대신하지 않으며, 이것만으로 개별 물건의 가액을 결론 내리지 않는다.

## 출처

- 국토교통부 [실거래가 공개시스템](https://rt.molit.go.kr/) · 공공데이터포털 [아파트 매매 실거래가 자료 (15126469)](https://www.data.go.kr/data/15126469/openapi.do) · [아파트 전월세 실거래가 자료 (15126474)](https://www.data.go.kr/data/15126474/openapi.do)
- [원 데이터셋 pacappkor/kapa-market-data](https://huggingface.co/datasets/pacappkor/kapa-market-data/tree/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa), HF 커밋 `aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa`, 릴리스 `fixture`.
- [릴리스 매니페스트](https://huggingface.co/datasets/pacappkor/kapa-market-data/resolve/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/manifests/release.json)의 `selected_partitions[].files[]`에 있는 현재 선택분만 사용했다. 과거 리비전·비선택 관측을 합치거나 거래 행을 추가로 중복 제거하지 않았다.

## 계산 기준

- 서울 25개 구의 **계약 연월**과 5자리 시군구 코드로 집계했다.
- 매매 해제: 해제일이 있거나, 해제 상태를 공백 제거·대문자화한 값이 비어 있지 않고 `N`, `0`도 아니면 해제다. `cancelled_count`에만 세고 나머지 매매 통계에서는 제외했다. 해제 건수도 원계약 월 기준이다.
- 매매 거래금액은 양수인 `price_krw`만 사용한다. 전용면적당 중위가는 각 거래의 금액을 전용면적(`area_type=exclusive`, 양수인 `area_m2`)으로 나눈 값의 중위수다. 면적 누락·비양수·비전용은 이 지표에서만 제외한다. 금액·면적 지표에서 빠진 비해제 행도 `sale_count`에는 포함한다.
- 전월세: `monthly_rent_krw`가 0이면 전세, 양수면 월세다. 누락·음수 월세액은 전세로 바꾸지 않고 생성을 중단한다. 보증금은 유형별로 집계하며 누락·음수 값은 보증금 중위수에만 포함하지 않는다. 월세 중위수는 월세 행만 사용한다(전세의 0을 섞지 않음). 신규·갱신은 구분하지 않는다.
- 금액은 원본 원 단위 값을 10,000으로 나눈 만원이다. 사분위수와 중위수는 정렬된 값의 `(n-1)×p` 위치를 선형보간한다(`p` = 0.25, 0.50, 0.75). 평균은 산술평균이다. 수치 지표는 소수점 6자리까지 반올림하며 정확히 중간이면 짝수 방향으로 반올림한다. 적격 표본이 없으면 값은 빈칸이다.

## 열과 단위

| 파일 | 열 | 의미·단위 |
|---|---|---|
| 세 CSV 공통 | `year_month`, `lawd_code`, `gu_name` | 계약 연월 `YYYY-MM`, 5자리 시군구 코드, 구 이름 |
| `monthly_gu_sale.csv` | `sale_count`, `cancelled_count` | 비해제 매매와 해제 매매 건수(건) |
| 〃 | `price_q1_manwon`, `price_median_manwon`, `price_q3_manwon`, `price_mean_manwon` | 거래금액 1사분위·중위·3사분위·평균(만원) |
| 〃 | `price_per_m2_median_manwon` | 거래별 전용면적당 가격의 중위수(만원/㎡) |
| `monthly_gu_rent.csv` | `jeonse_count`, `wolse_count` | 전세·월세 건수(건) |
| 〃 | `jeonse_deposit_median_manwon`, `wolse_deposit_median_manwon` | 유형별 보증금 중위수(만원) |
| 〃 | `wolse_monthly_rent_median_manwon` | 월세 거래의 월세액 중위수(만원/월) |
| `coverage.csv` | `sale_status`, `rent_status` | 각 서비스의 관측 상태(아래 참조) |

같은 서비스 내에서 **연월 → 시군구 코드**로 오름차순 정렬했다. `provenance.json`은 원본 파일별 SHA-256·행 수와 검증 결과를 기록한다.

## 커버리지 주의

`coverage.csv`는 2006-01부터 매니페스트의 마지막 선언 월까지 25개 구를 표시한다. 매매·전월세 통계 CSV는 해당 서비스의 관측분만 담고, 미수집은 행을 만들지 않는다.

- `observed`: 매니페스트에서 수집했고 원천 행이 있다. 매매가 모두 해제된 경우 `sale_count`는 0이어도 `observed`다.
- `zero`: 매니페스트에서 수집했으나 원천 행이 0건이다. 통계 CSV에는 건수 0과 빈 수치 지표가 기록된다.
- `not_collected`: 매니페스트의 선언 범위에 속하나 미수집이다.
- `not_in_manifest`: 해당 구·월·서비스가 이 리비전의 선언 범위에 없다. 수집 또는 거래 0건의 근거가 아니다.

아직 누적 중인 데이터다. 이 파일을 서울 전체 기간의 전수 통계로 해석하지 않는다. 구·월마다 수집 시점이 다를 수 있고, 최신 월은 신고·해제 반영에 따라 바뀔 수 있다.
