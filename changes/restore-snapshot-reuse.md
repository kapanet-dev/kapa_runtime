<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- 공개 저장소의 게시 전 복구에서 검증 캐시가 비었을 때 기존 소유 판본의 로컬 스냅샷을 재사용한다. 변경 없는 경로에 고정 커밋의 LFS SHA-256 증거가 있어야 하며 로컬 크기와 SHA-256을 확인한다. 강제 표본은 내려받고 누락·손상 시 기존 다운로드로 돌아간다. 스냅샷으로 다운로드 영수증을 발급하지 않는다. [ADR-0011](../docs/adr/0011-pinned-verification-cache.md)
