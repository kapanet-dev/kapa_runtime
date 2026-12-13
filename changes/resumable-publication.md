<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- S 게시(`publish-batch`, `migrate-layout-s --apply`)를 같은 job ID로 재개할 때 이미 검증한 원격 상태를 파일 단위로 다시 내려받지 않는다([ADR-0014](../docs/adr/0014-resumable-publication-receipts.md)). 목적지 커밋의 전체 검증이 통과하면 journal에 `verified_receipts` 영수증(`phase`, `repo`, `sha`, `inventory_digest`)을 남기고, 재개 시 HEAD가 같은 SHA이고 영수증이 있으면 트리 목록과 일괄 메타데이터(LFS/Xet SHA-256·크기, 호출당 최대 100경로)로만 다시 확인한다. 증거가 없거나 어긋나면 기존 전체 비교로 돌아간다.
- 정확한 커밋에서 내려받아 SHA-256을 확인한 파일은 상태 장부의 `verified_downloads` 표에 기록한다(저장소별 최근 6개 커밋). 재시작한 프로세스는 `cache/verified-content` 또는 `publication-spool`의 바이트를 다시 해시·검사해 사용한다. 기존 상태 DB는 별도 이전 없이 첫 사용 때 표가 생긴다(`user_version` 변화 없음).
- S 검증의 선택 파일 해석 읽기와 파일 검사가 같은 다운로드를 공유한다.
- 상태 전송(`state push`/`gc`)이 `create_commit` 직후·체크포인트 전에 중단되면, 첫 부모가 체크포인트이고 전송 커밋 제목과 자체 작업 형태(계획된 팩 추가, 재개 계획과 같은 색인, 참조 없는 팩 삭제)가 맞는 커밋 하나만 채택해 이어서 끝낸다. 그 밖의 분기는 여전히 `state_parent_changed`로 멈춘다.
- T4 골든을 새 기준선으로 다시 만들었다(Hub·SQLite 추적 변경).
