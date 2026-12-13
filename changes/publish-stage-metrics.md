<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- S 게시(`publish-batch`, `migrate-layout-s --apply`)의 `published` 결과에 `metrics`를 더했다. 단계별(A 부모 기준선, B 미리보기 delta, C 커밋, D 커밋 채택, E 고정 커밋 검증, 기타, 합계) Hub 호출·메타데이터 호출·다운로드 수·다운로드 바이트·커밋 수·CPU 초를 담는다. 측정 전용이며 검증 동작은 바뀌지 않는다.
- `tests/test_verification_profile.py`에 실제 S 경로(가짜 Hub, v2 이력 → S 전환 → 일일 배치 게시)를 N≈500/2000으로 재는 프로파일을 추가했다. 무거운 시험이라 `KAPA_S_PROFILE=1`일 때만 실행한다.
