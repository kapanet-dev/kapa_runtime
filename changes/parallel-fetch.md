<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- 여러 파일을 바이트로 읽는 경로(콜드 캐시·영수증 없는 재개·새 커밋의 바뀐 경로·전체 바이트 비교·`verify` 파일 읽기·기준선 동결)는 받기 전용 작업자 풀(기본 4, 1~8, `_HubWriter(download_workers=…)`)로 내려받는다. 크기 확인·영수증·SHA-256·장부 기록·판정은 호출 스레드에서 요청 순서대로 하므로 결과와 오류 순서는 순차 경로와 같다([ADR-0016](../docs/adr/0016-invocation-plan-and-proof-reuse.md) 9항).
- 429를 받으면 대기 중 전송을 취소하고 Retry-After(0~60초)를 따른 뒤 남은 전송을 하나씩 처리한다(파일당 재시도 최대 2회).
- `force_download=True` 대체(g5)는 위험 대비 이득이 작아 하지 않았다.
