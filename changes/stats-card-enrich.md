<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- `kapa-market-stats`·`rone-stats` 카드에 **보강 판**(`enriched`)을 새로 추가했다. 새 빌드는 이 판을 쓴다(`CARD_EDITIONS`, `LAND_CARD_EDITIONS`, `TABLES_CARD_EDITIONS`의 첫 판). YAML에 `pretty_name`·`tags`·계산한 `size_categories`·`split` 키를 넣고, 본문에 대상과 용도, 무결성 확인(해시), 인용(저장소 ID·커밋 SHA 고정), 관련 데이터셋, 갱신 주기, 문의·오류 신고(kapa_runtime 이슈)를 더했다. Market 카드에는 DuckDB 예시와 시점수정은 `rone-stats`의 `land_zoning`을 보라는 안내를, R-ONE 카드에는 열 형식 표, 지가변동률 pandas 예시, 이름이 확인되지 않은 분류(`unresolved`) 처리 안내, 다음 판의 첫 새 시점을 넣었다.
- 보강 판의 데이터 비교표는 다른 데이터셋의 릴리스 ID·커밋·기간을 문자열로 고정하지 않는다. Market 원본 행은 빌드 입력(고정한 원본 매니페스트)에서 만들고, 입력이 없는 다른 데이터셋은 해당 카드로 안내한다.
- 이전 판은 바이트 그대로 남아 이미 게시한 카드의 검증·둘째 커밋 복구가 계속 동작한다. 공개 `kapa-market-stats`(커밋 `e87c781`)의 손으로 고친 카드는 어느 판과도 같지 않아 `market-verify`·복구 대상이 아니며, 새 판으로 다시 게시해야 한다(docs/STATS.md `카드 판`).
