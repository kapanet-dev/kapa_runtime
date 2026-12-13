<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- S 게시 delta 계획은 부모 커밋의 LFS/Xet SHA-256·크기로 바뀜 여부를 정해 부모 바이트를 내려받지 않는다. 비LFS·철회 승인 경로·불변 경로 충돌은 바이트로 확인한다. 계획은 게시 한 번에 한 번만 계산하고 커밋은 그 결정을 재사용한다(업로드 작업은 새로 만들고 커밋 직전 `_require_head(parent)`는 유지)([ADR-0016](../docs/adr/0016-invocation-plan-and-proof-reuse.md)).
- S 논리(행 단위) 검증은 같은 결속 내용이면 한 게시 안에서 한 번만 수행한다(6회 → 2회). 실패는 기억하지 않는다.
- 같은 고정 커밋의 트리·메타데이터를 한 writer 안에서 다시 읽지 않는다. 불일치 확인은 항상 새로 두 번 읽는다.
- 장부가 `.gitattributes` digest를 묶어 둔 저장소는 기대 digest로 읽어 같은 커밋 재읽기를 영수증으로 처리한다.
- 부모 기준선 검증은 신뢰된 S manifest 목록으로 미변경 LFS 경로를 메타데이터로 증명한다(매일 부모 트리 전체 재다운로드 제거).
- 게시 결과 `metrics`에 단계별 `logical_verifications`를 더했다.
