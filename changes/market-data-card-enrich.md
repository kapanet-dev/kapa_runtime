<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- `kapa-market-data`(일일 누적) 카드 — v2 누적 카드(`accumulation._dataset_card`)와 레이아웃 S 카드(`releases/layout_s.card`) — 를 보강했다. YAML에 `pretty_name`(카드 제목)·`tags`(real-estate, korea, appraisal, statistics)·선택 행 수로 계산한 `size_categories`를 넣고, 본문에 이용 범위와 한계(감정평가 결과·공식 자료가 아님), 출처 표시(국토교통부 실거래가 공개시스템, 공공데이터포털), 갱신 주기(매일 02:30 KST 기준, 보장 없음), 무결성 확인(HF `blob_id`·LFS/Xet `sha256` ↔ 매니페스트), 인용(저장소 ID·커밋 SHA·릴리스 ID), 관련 데이터셋(`kapa-market-stats`, `rone-stats`), 문의·오류 신고(kapa_runtime 이슈)를 더했다. 공통 문구는 `dataset_card.py`에 두고, `ISSUES_URL`·`CARD_TAGS`·`size_category`도 그리로 옮겼다(`stats.common`은 그대로 다시 내보낸다).
- 공개 저장소 ID를 아는 빌드(`public_market_repo_id`)는 불러오기·무결성·인용 예시에 그 ID를 쓰고, 모르면 기존처럼 `OWNER/DATASET` 자리표시자를 쓴다. 관련 데이터셋은 식별자 링크만 두고 다른 저장소의 커밋·건수·기간은 적지 않는다.
- 판(edition)은 추가하지 않았다. 이 카드는 동결 시 매니페스트 `files[]`에 해시가 기록되고, 게시·재개·복구는 동결된 바이트(`accumulation/frozen/<job>/README.md`, S 스풀)를 쓴다. 이미 게시한 릴리스를 카드 재생성으로 검증하는 경로가 없으므로 이전 릴리스의 검증은 그대로다. 새 카드는 다음 새 릴리스부터 적용된다.
- T4 기준선을 다시 만들었다(docs/T4-APARTMENT-BASELINE.md 재생성 기록).
