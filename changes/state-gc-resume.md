<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- 상태 GC가 과거 저장소 ID(pacappkor) 서명 인덱스를 재서명하다 커밋 직후 중단되면, 같은 `state gc` 재실행이 그 커밋을 채택한다. 조건: 첫 부모가 checkpoint 커밋, 제목 일치, 인덱스만 바뀜, 부모 인덱스가 재서명 대상(과거 ID HMAC), 새 인덱스가 `sign(부모 본문, 키, 현재 저장소)`와 바이트 단위로 같음. 다른 내용·과거 ID 서명 유지·팩 추가·혼합 커밋·push 모드 재개는 계속 `state_parent_changed`로 멈춘다([ADR-0014](../docs/adr/0014-resumable-publication-receipts.md) 6항).
- 중단된 push 재개(기록된 커밋·채택한 커밋 모두)가 이 전송을 시작한 부모 영수증의 검증된 범위 지도를 다시 쓴다. 같은 범위·같은 SHA-256 팩이면 희소 재사용 팩을 다시 스트리밍하지 않는다. 팩 SHA-256은 현재 HEAD에서 고정 LFS 메타데이터(없으면 한 번 다운로드)로 다시 증명하고, 인덱스가 바뀐 뒤면 기준 인덱스를 기준 HEAD에서 다시 읽어 HMAC·digest를 확인한다(같은 항 7).
- 전송 checkpoint에 선택 필드 `base`(시작 시점 부모 영수증)를 더했다. `base`가 없거나 영수증이 바뀌었으면 이전처럼 전체 범위 비교로 돌아간다. 이전 런타임은 `base`가 있는 checkpoint를 읽으면 `state_parent_changed`로 멈춘다(fail closed).
