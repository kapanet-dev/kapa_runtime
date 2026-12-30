<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- Runtime 소스 판본을 읽을 때 한 번의 저장소 검사 후 `status`와 `HEAD`를 순서대로 확인한다. 호출마다 현재 권한으로 다시 검사하며 기존 오류 코드와 활성화·롤백 시 검사 순서를 유지한다. [ADR-0009](../docs/adr/0009-workspace-revision-guard.md)
