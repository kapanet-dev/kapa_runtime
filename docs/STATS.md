<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# 공개 통계 후보 만들기

새 데이터셋 카드의 `license: agpl-3.0`은 KAPANET-DEV가 만든 산출물에 적용되며, 원천 자료는
각 제공기관의 이용조건과 출처 표시를 따릅니다. 이미 게시된 카드의 바이트는 변경하지
않습니다. 과거 판본을 검증하거나 중단된 카드 커밋을 이어 쓸 때는 알려진 템플릿과
카드 바이트가 정확히 일치해야 합니다.

`kapa-runtime stats`는 공개할 파일을 **로컬에 생성하고 검증**한다. Hub에 쓰거나 예약 작업을 등록하지 않는다. Python 3.12와 저장소의 잠긴 PyArrow 환경을 사용한다. 아래 예시는 PowerShell이다. `$private`는 저장소 밖에 있고 실행자만 접근할 수 있는 작업 디렉터리, `$out`은 이와 분리된 후보 디렉터리의 부모다. 빌드는 새 디렉터리에만 쓰고, 검증은 기존 후보를 수정하지 않는다.

## 서울 아파트 구·월 요약

운영자가 **활성화 완료를 확인한** `kapanet-dev/kapa-market-data` 공개 커밋의 전체 40자리 SHA를 `$source`로 지정한다. 공개 `main`의 HEAD나 매니페스트의 `published`만으로 활성화를 판정하지 않는다. 이 도구는 활성화 장부를 읽지 않는다.

```powershell
kapa-runtime stats market-build --revision $source --output-dir "$out/market-data" --workers 1
kapa-runtime stats market-verify --revision $source --output-dir "$out/market-data"
```

두 명령 모두 같은 SHA에서 익명으로 원본을 읽는다. `market-verify`도 원본을 읽어 별도 트리를 재생성하므로 네트워크가 필요하다. `kapa-runtime-release/2`의 루트·커버리지 조각이 **선택한** 파티션만 집계한다. `/3`(레이아웃 S) 또는 미지원 릴리스는 `unsupported_release_schema`로 중단한다. 과거 파일을 모두 합치거나 다른 SHA로 후퇴하지 않는다. 결과는 `monthly_gu_sale.csv`, `monthly_gu_rent.csv`, `coverage.csv`, `provenance.json`, `README.md`다. 미수집은 거래 0건이 아니며 해제 건은 비해제 매매 통계에 포함하지 않는다.

## R-ONE 주간 지수

공식 공표 자료에서 매매·전세 **모두 공표가 끝난 최신 공통 ISO 주차**를 확인해 `$week`에 넣는다(예: `202649`). 목요일 도달 여부는 필요조건이지 공표 근거가 아니다. 먼저 호출 계획을 확인한다.

```powershell
kapa-runtime stats rone-collect --end-week $week --dry-run
kapa-runtime stats rone-collect --end-week $week --max-calls 20 --raw-dir "$private/$week"
kapa-runtime stats rone-build --raw-dir "$private/$week" --output-dir "$out/rone-data"
kapa-runtime stats rone-verify --raw-dir "$private/$week" --output-dir "$out/rone-data"
```

- `--dry-run`은 키를 읽지도 API를 호출하지도 않는다. 실제 수집은 `RONE_API_KEY`를 사용한다. 환경변수가 **없을 때만** `--key-file <경로>`를 사용할 수 있다. 빈 환경변수나 잘못된 값은 오류이며 다른 파일을 탐색하지 않는다.
- 요청은 1회 실행당 최대 20회(설정 8~20), 순차, 직전 요청 종료 후 최소 1초 간격이며 리디렉션·재시도가 없다. 실패했다고 즉시 다시 호출하지 않는다. 투영·검증된 응답이라도 스냅샷은 비공개다. 공개 디렉터리, Git, 로그에 복사하지 않는다.
- 빌드·검증은 수집 키나 네트워크 없이 같은 비공개 스냅샷을 읽는다. 전국·서울 각각 연속 52주, 표당 104행이다. 공개 파일은 두 `data/<표ID>/current.parquet`, `metadata/tables.json`, `README.md`, `manifests/release.json`이다. 매니페스트는 README를 포함한 파일의 SHA-256을 기록한다.
- 이전 스냅샷이 있으면 `rone-verify`에 `--previous-raw-dir <이전 스냅샷>`을 추가한다. 결과의 `entered_rows`와 `expired_rows`는 창 이동, `revised_keys`는 겹치는 주차의 **값·결측 차이**다. 차이를 공식 정정으로 단정하지 말고 게시를 보류해 원표와 대조한다. 역행·공통 주차 없음·기준/분류 변경은 오류다. 창 안에서 기준이 개편되었다면 두 표의 소급 적용을 공식 근거로 확인한다.

## 데이터 → 카드: 두 커밋 계약

1. `--card-data-revision` 없이 빌드·검증한다. 운영자가 대상·가시성·트리를 확인하고 예상 부모 SHA를 `parent_commit`으로 지정해 데이터와 미고정 카드를 함께 게시한다. 반환받은 **데이터 커밋의 전체 SHA**를 `$dataSha`로 보관하고 그 SHA의 파일을 익명 검증한다.
2. 같은 원본 판본(또는 같은 비공개 스냅샷)으로 **새 디렉터리**에 다시 빌드하고 검증한다. 두 명령에 모두 `--card-data-revision $dataSha`를 붙인다. Market은 `README.md`만 바뀌어야 한다. R-ONE은 `README.md`와 `manifests/release.json`만 바뀌며 매니페스트 차이는 README의 `sha256`뿐이어야 한다. 둘째 커밋의 `parent_commit`은 `$dataSha`다. 카드 링크는 자기 자신이나 `main`이 아니라 **첫째 커밋**을 가리킨다.
3. 둘째 커밋만 누락됐다면 R-ONE을 다시 수집하지 않는다. 패키지의 `stats.card_commit.finish_card_commit`은 검증된 첫째 커밋의 파일을 읽어 둘째 변경분만 재구성한다(Market은 고정 원본 매니페스트도 읽음). 읽기와 조건부 커밋 함수는 호출자가 제공한다. 충돌·응답 유실 시 새 HEAD로 재시도하지 않는다. 먼저 운영자가 원격 부모·결과 SHA·파일 해시를 대조한다. CLI에는 게시 기능이 없다.

## 출처와 해석

- `kapanet-dev/kapa-market-stats`: 국토교통부 [실거래가 공개시스템](https://rt.molit.go.kr/), 공공데이터포털 [아파트 매매](https://www.data.go.kr/data/15126469/openapi.do)·[아파트 전월세](https://www.data.go.kr/data/15126474/openapi.do). 파생 통계를 인용할 때 원본 및 통계 데이터 커밋, 계약월, 단위와 관측 범위를 함께 기록한다.
- `kapanet-dev/rone-stats`: 한국부동산원 R-ONE 전국주택가격동향조사 [주간 매매가격지수](https://www.reb.or.kr/r-one/portal/stat/easyStatPage/T244183132827305.do)·[주간 전세가격지수](https://www.reb.or.kr/r-one/portal/stat/easyStatPage/T247713133046872.do). 지수·단위는 그대로 두고 형식만 변환한 비공식 배포본이다. 조사기준일·공표일·수집일을 구분한다. 이 지수는 토지 지가변동률이 아니며 토지 시점수정에 대체하지 않는다.
