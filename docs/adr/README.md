<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# 아키텍처 결정 기록

> **적용 범위:** 원본 설계에서 무엇을 유지하거나 바꿨는지 확인하는 결정 기록이다.
>
> **주의:** 각 기록의 상태와 날짜를 먼저 확인한다. 제안이나 구현 기록은 운영 전환 승인이 아니다. 실제 작업은 [운영 절차](../RUNBOOK.md)를 따른다.

[원본 설계 v0.1](../design/README.md)은 역사적 사본이다. 아래 ADR은 `7e7b1f1`(P0 PR #1)의 코드와 [운영 절차](../RUNBOOK.md)를 기준으로 원본에서 유지·보완·변경한 결정을 기록하며, ADR-0001에는 PR #10의 data MCP 구현을 반영한다. ADR-0002의 provenance 공개 예외와 ADR-0008·0009의 workspace 소유권·revision guard는 `1f3f877`의 코드·운영 절차 및 2026-11-11 사용자 결정을 반영한다. 원본의 private-only, 미지 extra 보존, 공개 HFPublisher 계약을 현재 동작으로 해석하지 않는다. 실행은 운영 절차와 코드, 에이전트 작업은 [AGENTS](../../AGENTS.md)를 따른다. AGENTS의 P0 모듈 계약 중 역사적 설명보다 아래 변경 기록을 우선 확인한다.

| ADR | 결정 |
|---|---|
| 0001 | [저장소 책임 분리와 무자격증명 MCP 유지](0001-repository-boundaries.md) |
| 0002 | [HF market만 명시적으로 공개 허용](0002-hf-visibility.md) |
| 0003 | [Private 검증 후 공개 승격과 복구 journal](0003-staged-publication.md) |
| 0004 | [기본 거부 내부 HF writer와 파이프라인 intent](0004-internal-hf-writer.md) |
| 0005 | [운영 정책 파일과 보수적 호출 예산](0005-operator-policy.md) |
| 0006 | [데이터 스키마 v2와 기본 거부 extra 필드](0006-versioned-data-schema.md) |
| 0007 | [장부 결속 릴리스 신뢰와 경로 소유권](0007-publication-trust.md) |
| 0008 | [단일 신뢰 운영자 로컬 PC 위협 모델](0008-single-operator-threat-model.md) |
| 0009 | [Workspace revision 고정과 활성화 guard](0009-workspace-revision-guard.md) |
| 0010 | [누적 batch release와 manifest shard 계약 (2026-11-12, 운영 통합 전)](0010-cumulative-batch-releases.md) |
| 0011 | [Pinned verification proofs and disposable content cache](0011-pinned-verification-cache.md) |
| 0012 | [Simple S layout: immutable release packs, in-place migration, monthly current view (owner-selected; design only)](0012-xet-layout-v3.md) |
| 0013 | [Sharded continuation-state packs](0013-state-bundle-sharding.md) |
| 0014 | [Resumable publication: verified-pass and download receipts](0014-resumable-publication-receipts.md) |
| 0015 | [Prove unchanged files of a fresh S commit from parent evidence](0015-parent-proven-unchanged-files.md) |
| 0016 | [Reuse one invocation's delta plan, logical proof and pinned metadata; fetch-only parallel downloads](0016-invocation-plan-and-proof-reuse.md) |
| 0017 | [Integrity review: repair commits never adopt on damaged-parent evidence; varied samples; remote byte audit](0017-integrity-review-repair-evidence.md) |
| 0018 | [다중 사용자와 공간 분석 전환 판단 (M7 제안)](0018-multi-user-spatial.md) |

ADR-0018은 Runtime #35의 검토 기준을 제안한다. 초기 결정의 근거는 저장소 코드·RUNBOOK·AGENTS·Git 이력과 2026-11-10 세션/구조 검토 및 PR #1 검토 기록, 2026-11-11 사용자 결정에 한정한다. 외부 오케스트레이터 기록은 출처 이름만 남기고 필요한 결론을 각 ADR에 담았으므로 읽기 위해 별도 workspace가 필요하지 않다. 대안과 재검토 조건은 현재 결정을 설명하는 기록이며 미래 기능의 구현 약속이 아니다.
