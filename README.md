<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# kapa_runtime

[![visitors](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/kapanet-dev/kapa_runtime/traffic/.traffic/badge-views.json)](https://github.com/kapanet-dev/kapa_runtime)
[![clones](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/kapanet-dev/kapa_runtime/traffic/.traffic/badge-clones.json)](https://github.com/kapanet-dev/kapa_runtime)

KAPA 공공데이터 수집·정규화·데이터 릴리스·업무 상태 런타임. 코드는 공개하며 운영 데이터와 자격증명은 저장소 밖에 둔다.

## 무엇을 하려는가?

1. **표 만들기/계산(자격 증명 없이)** — Python 3.12와 `uv`가 있으면 저장소에서 `uv sync --locked`로 준비한다. [시점수정 계산표](docs/TIME-ADJUSTMENT.md)의 합성 입력을 `case.json`으로 저장한 뒤 `uv run kapa-runtime time-adjustment --input case.json --format markdown`을 실행하면 지수 비율을 볼 수 있다. [거래사례 비교표](docs/COMPARABLES.md)는 저장한 조회 응답과 판단 파일이 필요하다. 두 명령 모두 ACTIVE 스냅샷이나 API 키가 필요 없다.
2. **로컬 검증 스냅샷 조회(kapa-data MCP)** — 검증된 로컬 ACTIVE 스냅샷과 대응 장부, 이를 가리키는 명시적 설정, stdio MCP 클라이언트가 필요하다. [로컬 데이터 조회 MCP](#로컬-데이터-조회-mcp)에서 연결한 뒤 수록 범위를 확인하고 거래를 조회한다. 조회 도구는 누락 데이터를 수집하지 않는다.
3. **수집 운영(운영자)** — 서비스 승인과 호출 예산, 저장소 밖의 운영 설정·자격 증명을 준비한 운영자만 [운영 절차의 사전 조건](docs/RUNBOOK.md#사전-조건)부터 확인한다. [무인 수집](docs/UNATTENDED.md)은 초기 설정과 감독하의 시험 실행을 마친 뒤에만 검토한다.

## 서울 아파트 거래사례 비교표

`kapa-runtime compare-transactions`는 저장한 `search_transactions` 응답과 감정평가사가 직접 작성한 판단 파일을 Markdown 또는 CSV 표로 묶는다. 네트워크 연결·자격증명·런타임 설정이 필요 없고 자동 채택, 순위, 평가액 산출을 하지 않는다. [비교표 사용법](docs/COMPARABLES.md)을 참고한다.

## 시점수정 계산표

`kapa-runtime time-adjustment`는 감정평가사가 선택·입력한 지수의 기준시점 값과 사례시점 값으로 비율을 계산한다. 지수를 추천·조회하거나 평가액을 산출하지 않는다. [시점수정 계산표 사용법](docs/TIME-ADJUSTMENT.md)을 참고한다.

## 로컬 데이터 조회 MCP

`uv sync --locked --extra mcp` 후 `KAPA_RUNTIME_CONFIG`에 명시적 JSON 설정 경로를 제공하고
`kapa-runtime-mcp` (또는 `python -I -B -m kapa_runtime.mcp.server`)를 실행한다.
stdio 전용이며 `list_data_capabilities`, `search_transactions`, `get_data_coverage` 읽기 도구를 제공한다.
ACTIVE manifest와 로컬 ledger에 결속된 snapshot만 읽고 자격증명·HF SDK를 불러오거나
네트워크 조회·수집·publish·activate하지 않는다. 토큰이 없는 전용 설정을 권장한다.
등록 예시, 허용 필터, 결과 상태는 [RUNBOOK](docs/RUNBOOK.md#로컬-조회-mcp-stdio)을 참고한다.
SDK 프로토콜 테스트: `uv run --locked --extra test --extra mcp python -I -B -m pytest -p no:cacheprovider -q tests/test_data_mcp.py`.

설계: [원본 설계안 v0.1](docs/design/README.md)(01–08)과 [실제 구현의 결정·차이(ADR)](docs/adr/README.md). 운영은 [RUNBOOK](docs/RUNBOOK.md)을 따른다.

2026-11-11 공개 정책에 따라 이 저장소는 공개 코드 경계이며, 로컬 운영 데이터는 저장소 밖의 `data_root`에 둔다. HF `pacappkor/kapa-market-data`는 공개 market 데이터셋이고 `pacappkor/kapa-market-data-staging`은 비공개 검증용이다. HF 설정 기본값은 여전히 private이며, 검토된 `market` 역할만 명시적 public 설정과 서비스별 이용조건 검토를 허용한다. 실제 가시성과 설정이 다르면 자동 변경 없이 거부한다. knowledge-index, evals, property, matters는 private을 유지하며 raw·로그·자격증명은 공개하지 않는다.

## Codespaces

GitHub 저장소의 **Code → Codespaces**에서 개발 환경을 열면 CI와 같은 Python 3.12 및 `uv.lock` 기반 테스트 환경이 설치됩니다.
긴 합성 테스트도 Codespace 터미널에서 `python -m uv run --locked --extra test python -I -B -m pytest -p no:cacheprovider`로 시작할 수 있습니다.
Hugging Face(HF)·데이터 API 자격증명과 운영 데이터는 제공되지 않으므로 합성 데이터로만 검증합니다.

## 이용 시 주의 및 보안

공개 코드와 데이터는 법적 정확성·완전성·최신성을 보장하지 않으며 법률 검증이나 공식 해석을 대신하지 않는다. 원자료 이용·재배포는 [공공데이터포털(data.go.kr)](https://www.data.go.kr/)의 해당 서비스 및 제공기관 이용조건을 따른다. 코드 라이선스가 원자료 이용조건을 대체하지 않는다. 취약점은 [SECURITY.md](SECURITY.md)의 비공개 신고 절차를 따른다.

## 라이선스

이 저장소의 자체 작성 코드와 문서에는 [AGPL-3.0-only](LICENSE)가 적용됩니다. 현재 MCP는 stdio 전용입니다. 수정본이 네트워크를 통해 사용자와 상호작용하도록 제공하는 경우, AGPL 제13조에 따라 그 사용자 모두에게 수정본의 대응 소스(Corresponding Source)를 네트워크로 무상으로 받을 수 있는 방법을 명확히 안내해야 합니다.
