<!-- SPDX-License-Identifier: AGPL-3.0-only -->

# 서울 아파트 거래사례 비교표

실거래 자료는 서울부터 전국으로 수집 범위를 넓힙니다. 이 비교표의 현재 구현은 서울 아파트 행만 허용합니다. [다른 지역의 원자료 조회 방법](MARKET-DATA-GUIDE.md)을 참고하세요.

로컬 데이터 MCP의 조회 결과와 감정평가사가 직접 작성한 판단을 표로 묶는다. 비교표 명령은 네트워크, 자격증명, 런타임 설정을 사용하지 않는다. 입력과 출력은 사건별 로컬 폴더에 보관한다.

1. `search_transactions`에서 서울 자치구 코드, `asset_type: "apartment"`, `transaction_type: "sale"` 또는 `"rent"`, 계약일 범위 등을 지정한다. 취소 거래는 기본 제외된다. 응답의 전체 JSON 객체(`schema_version`부터 `legal_verified`까지)를 `search.json`으로 저장한다. `data.rows`만 떼거나 MCP 전송용 바깥 객체를 포함하지 않는다. 조회 조건은 별도로 남긴다.
2. `data.rows`에서 전체 `record_version_id`를 복사해 `decisions.json`에 판단과 사유를 적는다. 같은 ID가 한 페이지에 여러 번 나오면 해당 행의 전체 `source_payload_ref`도 함께 적는다. 보류도 사유를 적고, `notes`는 필요할 때만 넣는다. 아직 판단을 적지 않은 행은 `미결정`으로 표시한다. 모두 미결정이면 `[]`를 사용한다.
3. 비교표를 만든다. 여러 조회 페이지를 받았다면 페이지별로 원본과 해당 페이지의 판단 파일을 보관하고 각각 실행한다. `next_cursor`로 같은 조건의 다음 페이지를 조회한다. `next_cursor`가 없어도 입력 행 수가 전체 일치 건수보다 작으면 일부 페이지다.

판단 파일 예시(아래 ID·사유는 **합성**, 실제 조회에는 해당 응답 ID를 사용):

```json
[
  {"record_version_id": "synthetic-A", "decision": "채택", "reason": "대상과 전용면적이 같고 층 차이를 확인함"},
  {"record_version_id": "synthetic-B", "source_payload_ref": "synthetic-observation#page=1&item=2", "decision": "배제", "reason": "취소 사실 확인"},
  {"record_version_id": "synthetic-C", "decision": "보류", "reason": "특수 거래 여부 미확인", "notes": "원자료 대조 후 재검토"}
]
```

```sh
kapa-runtime compare-transactions --transactions search.json --decisions decisions.json --format markdown --output comparison.md
kapa-runtime compare-transactions --transactions search.json --decisions decisions.json --format csv --output comparison.csv
```

- 입력은 UTF-8 JSON이다(BOM 허용). 조회 실패, 서울 아파트가 아닌 행, 형식 오류, 알 수 없는 키, 조회 행과 맞지 않는 판단은 거부한다. 예외로 원자료의 `extra` 안에 있는 미등록 확장 필드는 출력하지 않고 경고만 남긴다. `--output`을 지정하면 새 파일에만 쓴다. 표준 출력의 CSV에는 BOM이 없다. Windows에서 Excel로 열려면 UTF-8 BOM을 붙이는 `--output`을 사용한다.
- Markdown 기본 표에는 비교 항목과 판단을 담고, 전체 레코드 ID와 출처는 표 아래에서 순번과 짧은 키로 찾는다. `--detail full`은 넓은 표를 출력한다. CSV는 항상 전체 열을 출력하며 `구분` 열로 후보와 조회 정보를 나눈다. 두 형식 모두 조회 순서를 유지한다. 수식처럼 읽힐 수 있는 텍스트에는 CSV에서 앞에 작은따옴표를 붙인다.
- 수집 정보는 해당 행과 일치하는 파티션을 확인할 수 있을 때만 표시한다. 출처가 서로 모순되면 응답을 거부한다. 조회 응답 시각, 관측 시각, 수집 시각은 공표 시각이 아니다. 저장된 응답이나 판본을 다시 검증하지 않는다.
- 최신 수록 월은 잠정치다. 2025-10 일부 자치구 누락 사례가 있었음(판본별로 다름). 0행은 거래가 없었다는 뜻이 아니다. `get_data_coverage`로 확인할 때는 이 도구가 **현재 ACTIVE** 스냅샷을 읽으므로, 응답의 `provenance.manifest_sha256`을 저장한 조회 응답과 먼저 대조한다. 다르면 그 수록 범위를 표에 적용하지 않는다.
- 거래금액을 보정하지 않고, 보증금·월세를 합치지 않는다. 점수·순위·추천·평균을 내거나 평가액·추정가격을 산출하지 않는다. 판단과 근거 확인은 감정평가사가 한다.
