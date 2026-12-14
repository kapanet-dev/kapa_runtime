<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- 손상이 확인된 커밋을 고치는 수리(forward repair)·되돌림 커밋은 손상된 부모의 검증 기록을 근거로 쓰지 않고 전체 바이트를 읽어 채택한다. 손상 커밋의 검증 영수증·다운로드 영수증은 수리 전에 폐기하고, 커밋 계획이 업로드한 경로는 부모 근거와 상관없이 항상 바이트로 읽는다([ADR-0017](../docs/adr/0017-integrity-review-repair-evidence.md)).
- 강제 표본 K개는 LFS/Xet 메타데이터로 증명되는 경로에서만 고르고, 채택·검증·다음 게시 baseline마다 다른 파일을 고른다. K 기본값(2)은 그대로다.
- 새 운영 명령 `kapa-runtime audit-remote --repo <id> --revision <sha>`: 게시된 커밋의 모든 파일을 내려받아 해시를 manifest 인벤토리·LFS 메타데이터와 비교한다(읽기 전용, 중단 후 이어서 실행). RUNBOOK에 주간·월간 점검으로 적었다.
- 병렬 다운로드에서 같은 내용의 파일이 HF 캐시 blob을 공유해도 충돌하지 않도록 같은 blob 요청을 차례로 받는다. 429 재시도는 ADR대로 파일당 최대 2회다.
