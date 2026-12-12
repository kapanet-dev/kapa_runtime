<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- S 게시가 새 목적지 커밋을 채택할 때, journal이 부모에서 이미 검증한 바이트와 같은 경로는 고정 커밋의 LFS/Xet SHA-256·크기 메타데이터로 증명하고 바뀐 경로·비LFS 파일·강제 표본 K개만 내려받는다([ADR-0015](../docs/adr/0015-parent-proven-unchanged-files.md)). 어긋나면 기존 전체 바이트 비교·수리 경로를 그대로 따른다.
- 비전환 게시는 같은 커밋의 중복 `verify`를 하지 않는다(staging 1회, public 최종 envelope 1회). `verify`에는 현재 경로로 한정한 장부 소유 근거를 넘겨 삭제된 경로를 보존 파일로 요구하지 않는다.
- 상충 메타데이터로 다운로드 영수증을 지울 때 같은 SHA-256 영수증만 지운다.
- T4 골든을 새 기준선 `48005a2`로 다시 만들었다(S 스냅숏의 Hub·SQLite 추적만 변경, 커밋·트리·출력 파일은 동일).
