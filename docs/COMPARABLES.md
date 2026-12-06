<!-- SPDX-License-Identifier: AGPL-3.0-only -->

# 서울 아파트 거래사례 비교표

로컬 데이터 MCP의 조회 결과와 감정평가사가 직접 작성한 판단을 표로 묶는다. 비교표 명령은 네트워크, 자격증명, 런타임 설정을 사용하지 않는다. 입력과 출력은 사건별 로컬 폴더에 보관한다.

1. `search_transactions`에서 서울 자치구 코드, `asset_type: "apartment"`, `transaction_type: "sale"` 또는 `"rent"`, 계약일 범위 등을 지정한다. 취소 거래는 기본 제외된다. 응답의 전체 JSON 객체(`schema_version`부터 `legal_verified`까지)를 `search.json`으로 저장한다. `data.rows`만 떼거나 MCP 전송용 바깥 객체를 포함하지 않는다. 조회 조건은 별도로 남긴다.
2. `data.rows`에서 `record_version_id`를 그대로 복사해 `decisions.json`에 판단과 사유를 적는다. 이 파일은 아래와 같은 JSON 배열이다. 보류도 사유를 적고, `notes`는 필요할 때만 넣는다. 아직 판단을 적지 않은 행은 `미결정`으로 표시한다. 모두 미결정이면 `[]`를 사용한다.
3. 비교표를 만든다. 여러 조회 페이지를 받았다면 페이지별로 원본과 해당 페이지의 판단 파일을 보관하고 각각 실행한다. `next_cursor`로 같은 조건의 다음 페이지를 조회한다. `next_cursor`가 없어도 입력 행 수가 전체 일치 건수보다 작으면 일부 페이지다.

판단 파일 예시(아래 ID·사유는 **합성**, 실제 조회에는 해당 응답 ID를 사용):

```json
[
  {"record_version_id": "synthetic-A", "decision": "채택", "reason": "대상과 전용면적이 같고 층 차이를 확인함"},
  {"record_version_id": "synthetic-B", "decision": "배제", "reason": "취소 사실 확인"},
  {"record_version_id": "synthetic-C", "decision": "보류", "reason": "특수 거래 여부 미확인", "notes": "원자료 대조 후 재검토"}
]
```

```sh
kapa-runtime compare-transactions --transactions search.json --decisions decisions.json --format markdown --output comparison.md
kapa-runtime compare-transactions --transactions search.json --decisions decisions.json --format csv --output comparison.csv
```

- 입력은 UTF-8 JSON이다(BOM 허용). 조회 실패, 서울 아파트가 아닌 행, 형식 오류, 알 수 없는 키(원자료 확장 필드 포함), 중복 ID, 조회에 없는 판단 ID는 거부한다. 출력은 새 파일에만 쓴다. Markdown은 UTF-8, CSV 파일은 Excel에서 한글을 읽기 쉽게 UTF-8 BOM을 붙인다. `--output`을 생략하면 표준 출력에 표시한다.
- 표의 순서는 조회 응답과 같다. CSV의 `구분` 열에서 `후보`와 `조회 정보`를 구별한다. 후보가 없어도 조회 정보와 유의사항을 남긴다. 수식처럼 읽힐 수 있는 텍스트에는 CSV에서 앞에 작은따옴표를 붙인다.
- 원자료 기재값, 출처, 저장소 판본, 관측 시각과 수집 필드를 표시한다. 빠진 값은 빈칸으로 남긴다. 수집 시각이나 수집 실행 ID는 해당 행에 대응하는 파티션 출처가 있을 때만 표시한다. 조회 응답 시각, 관측 시각, 수집 시각은 자료 공표 시각을 대신하지 않는다. 저장된 응답이나 판본을 다시 검증하지 않는다.
- 최신 수록 월은 잠정치다. 서울 시장자료의 2025년 10월은 일부 자치구(19개 구)만 수록됐다. 0행은 거래가 없었다는 뜻이 아니다. `get_data_coverage`로 해당 지역·월의 수집 범위를 따로 확인한다.
- 거래금액을 보정하지 않고, 보증금·월세를 합치지 않는다. 점수·순위·추천·평균을 내거나 평가액·추정가격을 산출하지 않는다. 판단과 근거 확인은 감정평가사가 한다.
