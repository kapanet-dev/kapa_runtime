<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# 공개 통계 후보 만들기

전국 통계는 전국 집계와 지역별 계열을 나누어 제공합니다. 서울은 수집을 시작한 지역입니다. 2026년 10월 월간 아파트 매매·월세지수와 지가변동률 3종의 원자료에서 17개 시도 값을 확인했습니다. 주간 매매·전세의 기존 52주 시계열은 전국 집계와 서울에 한정됩니다. [전국 데이터 이용 가이드](MARKET-DATA-GUIDE.md)에서 수록 범위를 확인하세요.

새 데이터셋 카드의 `license: agpl-3.0`은 KAPANET-DEV가 만든 산출물에 적용되며, 원천 자료는
각 제공기관의 이용조건과 출처 표시를 따릅니다. 이미 게시된 카드의 바이트는 변경하지
않습니다. 과거 판본을 검증하거나 중단된 카드 커밋을 이어 쓸 때는 알려진 템플릿과
카드 바이트가 정확히 일치해야 합니다.

`kapa-runtime stats`는 공개할 파일을 **로컬에 생성하고 검증**한다. Hub에 쓰거나 예약 작업을 등록하지 않는다. Python 3.12와 저장소의 잠긴 PyArrow 환경을 사용한다. 아래 예시는 PowerShell이다. `$private`는 저장소 밖에 있고 실행자만 접근할 수 있는 작업 디렉터리, `$out`은 이와 분리된 후보 디렉터리의 부모다. 빌드는 새 디렉터리에만 쓰고, 검증은 기존 후보를 수정하지 않는다.

## 아파트 시군구·월 요약

원본이 서울만 선언하면 기존 25개 구의 출력 형식을 유지한다. 서울 외 지역이 하나라도 선언되면 미수집 지역이라도 전국 기준표 256개 지역으로 coverage.csv를 만든다. 이때 provenance.json의 regional_coverage는 기준표 규모, 선언 지역 수, 매매·임대별 응답 지역 수(0건 포함)를 구분한다. 현재 기준표는 과거 행정구역의 유효기간이나 실제 전국 수집 완료를 뜻하지 않는다.

운영자가 **활성화 완료를 확인한** `kapanet-dev/kapa-market-data` 공개 커밋의 전체 40자리 SHA를 `$source`로 지정한다. 공개 `main`의 HEAD나 매니페스트의 `published`만으로 활성화를 판정하지 않는다. 이 도구는 활성화 장부를 읽지 않는다.

```powershell
kapa-runtime stats market-build --revision $source --output-dir "$out/market-data" --workers 1
kapa-runtime stats market-verify --revision $source --output-dir "$out/market-data"
```

두 명령 모두 같은 SHA에서 익명으로 원본을 읽는다. `market-verify`도 원본을 읽어 별도 트리를 재생성하므로 네트워크가 필요하다. `kapa-runtime-release/2`의 루트·커버리지 조각이 **선택한** 파티션만 집계한다. `/3`(레이아웃 S) 또는 미지원 릴리스는 `unsupported_release_schema`로 중단한다. 과거 파일을 모두 합치거나 다른 SHA로 후퇴하지 않는다. 결과는 `monthly_gu_sale.csv`, `monthly_gu_rent.csv`, `coverage.csv`, `provenance.json`, `README.md`다. 미수집은 거래 0건이 아니며 해제 건은 비해제 매매 통계에 포함하지 않는다.

### 중단과 재개 (원본 Parquet 캐시)

두 명령에 런타임 설정을 **명시적으로** `--config <설정 JSON>`으로 넘기면, SHA-256 검증을 통과한 원본 Parquet를 `<data_root>/cache/stats-market/kapanet-dev--kapa-market-data/sha256/<앞 2자리>/<SHA-256>.parquet`에 보관한다. 환경변수 `KAPA_RUNTIME_CONFIG`는 읽지 않으며, `--config`가 없으면 지금처럼 캐시 없이 임시 파일만 쓴다.

```powershell
kapa-runtime stats market-build --revision $source --output-dir "$out/market-data" --workers 1 --config $config
```

- **키:** 고정 원본 매니페스트가 그 경로에 기록한 SHA-256. 저장소·리비전·경로는 캐시 누락 시 무엇을 받을지만 정하고 바이트 자체를 바꾸지 않으므로, 같은 파일은 빌드·검증·다음 리비전에서 공유된다. 캐시는 원본 저장소별 하위 디렉터리로 나눈다.
- **기록:** 다운로드 중 SHA-256을 확인한 뒤 fsync하고 원자적으로 이름을 바꿔 넣는다. 중단으로 남은 `.<SHA-256>.*.partial`은 같은 파일을 다시 받을 때 지운다.
- **재사용:** 쓸 때마다 SHA-256을 다시 계산한다. 다르면 지우고 다시 받는다. 따라서 중단 후 같은 명령을 다시 실행하면 이미 받은 파일은 재다운로드하지 않는다.
- **출력:** 출력 디렉터리는 여전히 **새 디렉터리**만 허용하고, 같은 볼륨의 임시 디렉터리에서 전부 검증한 뒤 한 번에 옮긴다. 중단되면 출력은 생기지 않으므로 같은 `--output-dir`로 다시 실행한다(부모에 `.hf-stats-*` 임시 디렉터리가 남았다면 지워도 된다). 집계 계산은 로컬 캐시에서 다시 하지만 비용이 작고, 부분 출력을 이어 쓰는 방식보다 결정성·검증이 단순하다. 캐시 유무와 관계없이 결과 바이트는 같다.
- 하나의 캐시 루트는 한 번에 하나의 빌드·검증 프로세스만 사용한다.

## R-ONE 주간 지수

공식 공표 자료에서 매매·전세 **모두 공표가 끝난 최신 공통 ISO 주차**를 확인해 `$week`에 넣는다(예: `202649`). 목요일 도달 여부는 필요조건이지 공표 근거가 아니다. 먼저 호출 계획을 확인한다.

```powershell
kapa-runtime stats rone-collect --end-week $week --dry-run
kapa-runtime stats rone-collect --end-week $week --max-calls 20 --raw-dir "$private/$week"
kapa-runtime stats rone-build --raw-dir "$private/$week" --output-dir "$out/rone-data"
kapa-runtime stats rone-verify --raw-dir "$private/$week" --output-dir "$out/rone-data"
```

- `--dry-run`은 키를 읽지도 API를 호출하지도 않는다. 실제 수집은 `RONE_API_KEY`를 사용한다. 환경변수가 **없을 때만** `--key-file <경로>`를 사용할 수 있다. 빈 환경변수나 잘못된 값은 오류이며 다른 파일을 탐색하지 않는다.
- 요청은 1회 실행당 최대 20회(설정 8~20), 순차, 직전 요청 종료 후 최소 1초 간격이며 리디렉션·재시도가 없다. 실패했다고 즉시 다시 호출하지 않는다(원인을 확인한 뒤 재실행하면 아래처럼 이어서 수집한다). 투영·검증된 응답이라도 스냅샷은 비공개다. 공개 디렉터리, Git, 로그에 복사하지 않는다.
- **중단과 재개:** 수집은 `--raw-dir`의 형제 디렉터리 `.<raw-dir 이름>.partial/`에서 진행한다. 요청 단위(표별 메타데이터, 분류 확인, 전국·서울 시계열)가 끝날 때마다 페이지 파일을 원자적으로 쓰고(fsync 후 rename), 단위별 요청 인자와 페이지 SHA-256을 `journal.json`에 원자적으로 기록한다. 중단·실패 후 **같은 `--end-week`와 `--raw-dir`**로 다시 실행하면 저널의 페이지를 해시와 투영 형식으로 재검증해 건너뛰고, 남은 단위만 호출한다(호출 상한·1초 간격은 이번 실행의 호출에 그대로 적용). 해시가 다르거나 없어진 단위는 다시 받는다. 단위는 내용 검증(메타데이터 기준시점, 전국·서울 분류 식별 등)을 통과한 뒤에만 저널에 기록하므로, 거부된 응답은 재개 때 재사용하지 않고 다시 요청한다. 재개 시 남은 단위가 있는 표는 먼저 **메타데이터를 다시 요청**한다(표당 1회 추가 호출). 표 정의나 기준시점이 중단 이후 바뀌었으면 그 표의 분류 확인·시계열 체크포인트를 버리고 표 전체를 새 기준으로 다시 수집하므로 옛 기준과 새 기준 값이 섞이지 않는다. 다른 주차·범위로 같은 `--raw-dir`을 재개하면 호출 없이 중단한다. 스냅샷의 `observed_at`은 첫 실행 시각을 유지하므로 결과 트리는 중단 없이 한 번에 수집한 경우와 바이트가 같다. 완료 시 저널을 지우고 `--raw-dir`로 옮긴다. 다른 범위로 새로 시작하려면 운영자가 `.partial` 디렉터리를 직접 지운다.
- 빌드·검증은 수집 키나 네트워크 없이 같은 비공개 스냅샷을 읽는다. 전국·서울 각각 연속 52주, 표당 104행이다. 공개 파일은 두 `data/<표ID>/current.parquet`, `metadata/tables.json`, `README.md`, `manifests/release.json`이다. 매니페스트는 README를 포함한 파일의 SHA-256을 기록한다.
- 이전 스냅샷이 있으면 `rone-verify`에 `--previous-raw-dir <이전 스냅샷>`을 추가한다. 결과의 `entered_rows`와 `expired_rows`는 창 이동, `revised_keys`는 겹치는 주차의 **값·결측 차이**다. 차이를 공식 정정으로 단정하지 말고 게시를 보류해 원표와 대조한다. 역행·공통 주차 없음·기준/분류 변경은 오류다. 창 안에서 기준이 개편되었다면 두 표의 소급 적용을 공식 근거로 확인한다.

## R-ONE 월간 지가변동률 3종

동결 목록 v0.1.0(`docs/data-targets/targets-0.1.0.json`)의 「(월) 지역별 지가변동률」(`A_2024_00903`), 「(월) 용도지역별 지가변동률」(`A_2024_00007`), 「(월) 이용상황별 지가변동률」(`A_2024_00008`)을 주기 `MM`, **200501부터 지정한 달까지 전체 지역·분류**로 수집한다. 항목은 변동률(`ITM_ID` 100001)만이며 지역별 표의 `누계`는 제외한다(동결 목록의 수록 범위). 단위는 %이고 지수가 아니므로 기준시점·기준값을 만들지 않는다. 메타데이터 헤더(`RPSTUI_NM`)가 비어 있거나 `%`·`지수` 이외(예: `기준시점 : …=100`)이면 지수 표로 보고 중단한다.

세 표 모두 공표된 최신 달을 `$month`(예: `202610`)에 넣는다. 그 달이 KST 기준으로 끝났는지는 필요조건일 뿐 공표 근거가 아니다.

```powershell
kapa-runtime stats rone-land-collect --end-month $month --dry-run
kapa-runtime stats rone-land-collect --end-month $month --max-calls 5000 --raw-dir "$private/land-$month"
kapa-runtime stats rone-build --raw-dir "$private/$week" --land-raw-dir "$private/land-$month" --output-dir "$out/rone-data"
kapa-runtime stats rone-verify --raw-dir "$private/$week" --land-raw-dir "$private/land-$month" --output-dir "$out/rone-data"
```

- **요청 단위:** 표 × 달 하나(그 달의 전 지역·분류, `pSize` 1,000 페이지). 표마다 메타데이터 1회 + 달마다 지역별 약 6, 용도지역별 약 7, 이용상황별 약 4페이지로 200501~202610 기준 약 4,450회다. 순차·1초 간격·리디렉션/재시도 없음은 주간 수집과 같다. `--max-calls`(1~5,000, 기본 500)는 **이번 실행**의 상한이다. 다음 단위를 끝낼 수 없으면 호출하지 않고 멈춘 뒤 `{"complete": false, "remaining_units": n}`을 출력한다(종료 코드 0). 같은 명령을 다시 실행하면 이어서 수집하고, 끝나면 `{"complete": true}`다. 재개 때 남은 표의 메타데이터 재확인과 한 단위를 합친 호출도 안 되는 상한이면 진전이 없으므로 오류로 멈춘다.
- **중단과 재개:** 주간 수집과 같은 저널(`.<raw-dir 이름>.partial/journal.json`)을 쓴다. 한 달의 모든 페이지를 원자적으로 쓰고 **내용 검증**(표·주기·달·항목 ID 일치, 단위 `%`, 항목명, 시점 표기, 페이지 간 중복 없는 키, `list_total_count` 일치, 전국 행 존재, 요청한 마지막 달의 전국 값 공표)을 통과한 뒤에만 저널에 기록한다. 재개 시 남은 달이 있는 표는 먼저 메타데이터를 다시 요청하고, 표 정의·헤더가 바뀌었으면 그 표의 달을 모두 버리고 다시 받는다. 시작·끝 달, 페이지 크기, 표·항목 범위가 다르면 호출 없이 중단한다. 결과 스냅샷은 중단 없이 한 번에 수집한 경우와 바이트가 같다(`observed_at`은 첫 실행 시각). 실행이 여러 날에 걸치면 그 사이 원표 정정은 섞일 수 있으므로 아래 비교로 확인한다.
- **이름이 빈 분류:** 원표가 일부 분류(예: 지역별 표 201210부터 나타나는 `CLS_ID` 510287·510288)의 `CLS_NM`·`CLS_FULLNM`(용도지역별·이용상황별 표는 `GRP_*`도)을 `null`로 줄 수 있다. 이 이름 필드만 `null`을 허용한다. ID·항목·단위·시점·값은 그대로 엄격히 검증한다. 그런 달이 있는 표는 그 표의 달을 모두 받은 뒤 R-ONE 분류 목록(키 없는 `https://www.reb.or.kr/r-one/portal/stat/statEasyItmJson.do`, POST `statblId=<표ID>&itmTag=C`, 지역이 그룹인 표는 `G`도; 2026-12-08 카탈로그 참조본을 만든 것과 같은 출처)을 **표당 한 번** 별도 단위(`<표ID>-classes`)로 받아 검증 후 저널에 기록하고 스냅샷의 `tables.<표ID>.classes`에 남긴다. 키는 보내지 않으며 호출 상한·1초 간격에 포함된다. 빌드는 그 ID의 이름이 목록에 **정확히 하나**일 때만 비어 있는 이름을 채우고 `cls_label_source`·`grp_label_source`를 `classification_list`로, 확인되지 않으면 이름을 비운 채 `unresolved`로 표시한다(원표 이름은 `source`). `metadata/tables.json`의 `labels_from_classification_list`·`labels_unresolved`와 카드에 건수가 나온다. 분류 목록은 수집 시점 명칭이라 과거 명칭과 다를 수 있다. 이름이 빈 행이 없는 스냅샷은 예전과 바이트가 같다.
- **추정 이름(`curated_inference`, 2026-12-15 사용자 결정):** 원표와 분류 목록 모두 이름을 준 적이 없는 지가변동률 분류 8개(표·축·ID: `A_2024_00903` `CLS` 510287·510288·510131·510073, `A_2024_00007`·`A_2024_00008` `GRP` 910285·910286)는 검토된 추정 이름표 `stats/rone_land.py::CURATED_LABELS`(판 `2026-12-15`)로 이름을 채우고 `*_label_source`를 `curated_inference`로 표시한다. 각 항목에 추정 이름, 근거(같은 표 안의 ID 위치·수록 기간, 이름 있는 이웃 분류와의 값 대조, 행정구역 변경), 검토일이 있다. 근거는 200501~202610 비공개 스냅샷에서 확인했다: 510287·510288·910285·910286 = 전남 시지역·군지역(다른 도의 시지역·군지역 쌍과 같은 위치·201210 시작, 값이 각각 전남 시·군 평균에 가깝다), 510131 = 세종(시도 세종과 109개월 값 동일), 510073 = 군위군 연결 계열(202306까지 경북>(구)군위군, 202307부터 대구>군위군과 값 동일; 2023-07-01 대구 편입). 우선순위는 원표 이름(`source`) > 분류 목록(`classification_list`, 목록에 ID가 있으면 이름이 모호해도 추정 이름을 쓰지 않음) > 추정 이름이며, 표에 없는 ID는 그대로 `unresolved`다. ID·값·단위·시점은 바꾸지 않는다. `metadata/tables.json`의 지가변동률 표에 `labels_curated_inference`와 `curated_labels_version`이 붙고, 추정 이름 수는 `labels_unresolved`에서 빠진다. 가격지수·동향·거래량 표에는 적용하지 않는다. 추정 이름표의 판은 고치지 않는다. 추정을 고치거나 더하려면 새 판(과 새 카드 판)을 만든다.
- **스키마 판:** `curated_inference`는 `*_label_source`에 값 하나를 더하는 변경이고 열·형식은 그대로이므로 `rone-stats/2`·`/3`을 올리지 않는다(이름 출처 열을 처음 넣은 #62도 `/2`를 유지했다). 이 값을 쓰는지는 카드 판이 정한다. 추정 이름 판(`LAND_CARD_EDITIONS`·`TABLES_CARD_EDITIONS`의 첫 판, `curated_labels`)으로 만든 릴리스만 추정 이름을 넣는다. 이전 판으로 게시한 릴리스는 `rone-verify`가 기존 카드에 맞는 판을 고른 뒤 추정 이름 없이 다시 만들어 데이터·메타데이터·카드가 바이트 단위로 같은지 확인하고, `finish_card_commit`도 그 판으로 복구한다.
- **기존 중단 작업 재개:** 저널 범위(scope)는 바뀌지 않았다. 이전 수집기가 이름 `null`로 거부해 멈춘 `.partial` 작업은 **같은 `--end-month`·`--raw-dir`로 새 런타임을 다시 실행**하면 이미 저널에 기록된 달을 오프라인 재검증으로 건너뛰고 거부되었던 달부터 이어간다. `.partial`을 지우지 않는다.
- **페이지 불안정:** 여러 페이지로 나뉜 요청에서 R-ONE가 같은 행을 다음 페이지에 다시 주는 일이 있다(`list_total_count`가 고정이므로 다른 행 하나가 빠진다). 이런 단위는 중복을 지워 받아들이지 않는다. 그 단위의 페이지를 모두 버리고 **단위 전체를 다시** 받는다. 최대 3회(`PAGE_ATTEMPTS`), 재시도 전 5초 대기(평소 1초 간격 대신), 재시도 호출도 `--max-calls`에 포함되며 남은 상한이 단위 예산보다 적으면 호출하지 않고 `complete:false`로 멈춘다. 중복 없이 고유 키 수가 `list_total_count`와 같은 시도만 저널에 기록한다. 3회 모두 불안정하면 `<표ID>-m<YYYYMM>`(주간은 `<표ID>-discovery` 등) 단위를 이름으로 밝힌 오류로 멈추고 저널은 그대로 두므로, 다시 실행하면 그 단위부터 이어서 받는다. 페이지 크기는 R-ONE 상한으로 알려진 1,000을 유지하고(옛 수집기 `SIZE = 1000`), 같은 단위의 페이지 사이에도 호출 간 1초 간격을 지킨다(이용 조건상 연속 호출을 몰아 보내지 않는다). 주간 수집도 같은 재시도를 쓰며, 정상 응답의 결과 바이트는 바뀌지 않는다.
- **빌드:** `--land-raw-dir`를 주면 주간 두 표와 함께 지가변동률 세 표(`data/A_2024_00903|00007|00008/current.parquet`, config `land_region`·`land_zoning`·`land_use`)를 한 릴리스로 만든다. 주간 Parquet 바이트는 지가변동률 없이 빌드할 때와 같다. 지가변동률 Parquet는 달 순서로 스트리밍해 쓰며(zstd), 열은 `statbl_id, statbl_nm, dtacycle_cd, itm_id, itm_nm, itm_fullnm, grp_id, grp_nm, grp_fullnm, cls_id, cls_nm, cls_fullnm, grp_label_source, cls_label_source, period_raw, period_month, period_desc_raw, value_raw, value, unit_raw, missing_reason, source_published_at, observed_at, release_id`다. 지역은 지역별 표에서 `cls_*`, 다른 두 표에서 `grp_*`다. `metadata/tables.json`과 매니페스트는 스키마 `rone-stats/2`, 릴리스 ID는 `<주간 ID>+<지가변동률 ID>`다. 카드는 새 판(`LAND_CARD_EDITIONS`)으로 단위·기간·축·개정·시점수정 주의를 설명한다. `--land-raw-dir` 없이 빌드하면 기존 주간 전용 릴리스와 카드가 그대로다.
- **비교:** 이전 지가변동률 스냅샷이 있으면 `rone-verify`에 `--previous-land-raw-dir <이전 스냅샷>`을 추가한다. 결과 `land_changes`의 `entered_rows`·`expired_rows`는 새·사라진 키, `revised_count`·`revised_keys`(최대 100개)는 겹치는 달의 값·결측 차이다. 차이를 공식 정정으로 단정하지 말고 게시를 보류해 원표와 대조한다. 표 정의가 바뀌면 오류다.
- 두 커밋 계약(아래)은 같다. 둘째 커밋 복구(`finish_card_commit`)도 `rone-stats/2` 릴리스를 읽는다.

## R-ONE 가격지수·동향·거래량 표 (동결 목록 B/D)

동결 목록 v0.1.0의 범주 B(가격지수·동향)와 D(거래량·시장) 중 R-ONE 통계표 ID와 카탈로그 주기·축이 있는 행을 표마다 수집한다. 주간 두 표(`T244183132827305`, `T247713133046872`)는 위 주간 수집기가 맡는다. 표 명세 `src/kapa_runtime/stats/rone_tables.json`은 `rone_tables.derive_specs`가 `docs/data-targets/targets-0.1.0.json`에서 기계적으로 만든다. 표 ID·이름·주기별 시작·끝 시점·항목(이름·단위)·축 개수는 목록 그대로이고 시험이 바이트 단위로 대조한다. 목록에 시점이 비어 있는 주기(예: 2026년3분기~ 수익률 표의 `YY`)는 수집하지 않고 `skipped_cycles`에 남긴다.

- **범위:** 234표 중 228표. 목록에서 「공개 보류」로 표시된 다른 기관 전재표 6개(주택도시보증공사 분양가격 `T247863134443498`·`T249233134451237`, 국토교통부 미분양·인허가·준공·착공 `T237973129847263`·`T235263129553687`·`T237273130004614`·`T233033129823134`)는 명세에 `hold`로 남지만 수집·게시하지 않는다. 계열별: 상업용부동산 임대동향 175, 오피스텔 18, 주택가격동향(월간) 12, 공동주택 지역별·규모별 지수·가격 10, 주택 전월세 전환율 7, 거래현황 6.
- **값의 종류:** 항목 단위로 정한다. `지수` → `index`(지수 72표), `%` → `rate`(비율 114표), 그 밖(호, 동(호)수, 천㎡, 만원/㎡, 천원/㎡) → `level`(42표). 한 표의 항목은 모두 같은 종류여야 한다. 지수 표는 메타데이터 헤더(`RPSTUI_NM`)가 `기준시점 : <시점> = <양수>`여야 하며 `basis_raw`·`base_period_raw`·`base_value`를 남긴다(기준 시점은 원 표기 그대로, 날짜로 바꾸지 않음). 비율·수준 표는 헤더에 `=`나 `기준`이 있으면 지수로 보고 중단하고 기준 열은 비운다. 지수 기준 헤더는 `기준시점 : …` 외에 오피스텔 표의 `기준월 : 2023.12.=100` 형식도 받는다.
- **검토된 헤더 예외(2026-12-14 실제 메타데이터 228표 조사):** 값의 종류는 동결 목록의 항목 단위가 정한다. (1) 항목 단위가 %인데 헤더에 지수 기준이 있는 11표(`rone_tables.RATE_WITH_BASIS_HEADER`: 지역별·규모별 전월세 전환율 `A_2024_00155`~`00161`, 오피스텔 전월세전환율·수익률 `A_2024_00634`~`00637`; 예 `기준월 : 2012.06.=100`)는 비율로 수집하고 기준 열을 채우지 않는다. `metadata/tables.json`에 `header_conflict: true`와 원 헤더 `source_header_raw`(주기별)를 남기고 카드에 표별 주의를 싣는다. (2) 헤더가 없는 지수 3표(`INDEX_WITHOUT_HEADER`: `A_2024_00186`, `T247493131863202`, `T247783131877418`)는 `basis_raw`·`base_period_raw`·`base_value`를 비우고 `basis_missing: true`, 카드에 같은 표·같은 계열 안의 비율로만 비교하라는 주의를 싣는다. 목록에 없는 표에서 같은 불일치가 나오면 여전히 메타데이터 단계에서 중단하므로 원천 변경을 놓치지 않는다. 예외가 없는 표의 출력은 바뀌지 않는다.
- **요청 단위:** 표 × 주기 × 연속 기간 묶음. 묶음 크기는 목록의 축 곱(항목 × 분류 × 그룹 수)으로 정한 최대 `--unit-rows`(기본 5,000)행이며 한 기간을 나누지 않는다. `START_WRTTIME`·`END_WRTTIME`에 묶음의 첫·끝 시점, `pSize` 1,000. 항목 필터(`ITM_ID`)는 쓰지 않고 응답 항목이 목록의 항목·단위와 정확히 같은지 검사한다. 시점 코드는 월 `YYYYMM`, 분기 `YYYYQQ`(01~04), 반기 `YYYYHH`(01·02), 연 `YYYY`(원천 4자리; 동결 목록·요청 단위 이름·저널은 `YYYY00`으로 적고 요청·검증 때 서로 바꾼다)이다. 주기별로 이 모양만 받고 다른 표기는 멈춘다.
- **호출 계획:** `--dry-run`이 키 없이 표별 요청 모양과 추정 호출 수를 출력한다. 기본 묶음에서 1,005단위, 목록 축의 조밀한 곱 기준 상한 **약 4,951회**(표 메타데이터 228회 포함; 실제 행이 적으면 더 적다). 기간 범위 조회가 기대와 다르게 동작하면 `--unit-rows 1`(기간 하나씩, 상한 약 12,796회)로 새 디렉터리에서 다시 수집한다.

```powershell
kapa-runtime stats rone-tables-collect --dry-run
kapa-runtime stats rone-tables-collect --max-calls 5000 --raw-dir "$private/tables-v0.1.0"
kapa-runtime stats rone-build --raw-dir "$private/$week" --land-raw-dir "$private/land-$month" --tables-raw-dir "$private/tables-v0.1.0" --output-dir "$out/rone-data"
kapa-runtime stats rone-verify --raw-dir "$private/$week" --land-raw-dir "$private/land-$month" --tables-raw-dir "$private/tables-v0.1.0" --output-dir "$out/rone-data"
```

- **검증·저널:** 지가변동률 수집과 같은 저널(`.<raw-dir 이름>.partial/journal.json`), 같은 규칙이다. 단위는 페이지를 원자적으로 쓰고 **내용 검증**(표·주기·기간 범위, 목록 항목·단위, 항목 ID와 이름의 일대일 대응, 시점 표기, 요청한 모든 기간의 존재, 표·주기의 마지막 기간에 공표값 존재, 페이지 간 중복 없는 키, `list_total_count`)을 통과한 뒤에만 기록한다. 메타데이터는 표의 주기마다 그 주기를 나열한 행이 정확히 하나여야 한다. `--max-calls`(1~10,000, 기본 1,000)는 이번 실행의 상한이고 부족하면 `{"complete": false}`로 멈춘다. 같은 명령으로 이어서 수집한다. 재개 시 남은 단위가 있는 표는 메타데이터를 다시 읽고 표 정의나 **기준시점 헤더가 바뀌었으면 그 표의 단위를 모두 버리고 새 기준으로 다시** 받는다(옛 기준과 새 기준을 섞지 않음). 표 목록·항목·묶음 크기·페이지 크기가 다른 `.partial`은 호출 없이 거부한다. 페이지 불안정 재수집(최대 3회, 5초 대기), 1초 간격, 리디렉션/재시도 없음, 이름이 빈 분류의 분류 목록 채움(그룹이 있는 표는 `G`·`C`)도 지가변동률과 같다.
- **빌드:** `--tables-raw-dir`를 주면 스키마 `rone-stats/3` 릴리스가 된다. 주간(과 `--land-raw-dir`가 있으면 지가변동률) Parquet 바이트는 그대로다. 표마다 `data/<표 ID>/current.parquet`(config 이름 = 표 ID 소문자, zstd), 열은 `statbl_id, statbl_nm, dtacycle_cd, itm_id, itm_nm, itm_fullnm, grp_id, grp_nm, grp_fullnm, cls_id, cls_nm, cls_fullnm, grp_label_source, cls_label_source, period_raw, period_start, period_desc_raw, value_raw, value, unit_raw, value_kind, basis_raw, base_period_raw, base_value, missing_reason, source_published_at, observed_at, release_id`다. `metadata/tables.json`에 표별 주기·기간·항목 ID·종류·기준 헤더·행/결측/이름 채움 건수·목록에 있으나 관측되지 않은 항목이 남는다. 릴리스 ID는 `<주간>[+<지가변동률>]+tables-<스냅샷 해시>`다. 카드는 **판 3**(`TABLES_CARD_EDITIONS`)으로 표 목록과 해석 주의(지수 ≠ 비율, 같은 표·같은 기준판 안에서만 지수 비율로 변동률 계산, 나뉜 임대동향·오피스텔 표를 잇지 않음, 이 표들과 주간 아파트 지수를 지가변동률 대신 시점수정에 쓰지 않음, 거래현황은 신고 건수)를 싣고, 표마다 출처·조회일을 표시한다. `--tables-raw-dir` 없이 빌드하면 기존 릴리스·카드와 바이트가 같다.
- **비교:** `rone-verify --previous-tables-raw-dir <이전 스냅샷>`은 `tables_changes`(`entered_rows`·`expired_rows`·`revised_count`·`revised_keys` 최대 100개)를 낸다. 표 정의·기준 헤더가 바뀌었으면 오류다.
- 두 커밋 계약과 둘째 커밋 복구(`finish_card_commit`)는 `rone-stats/3`도 읽는다. 지가변동률 포함·미포함 모두 판 3 카드를 메타데이터에서 다시 만든다.

## 카드 판(edition)

카드 템플릿은 판 목록으로 관리한다. 목록의 **첫 판**이 새 카드를 만들고, 나머지 판은 이미 게시한 카드를 바이트 단위로 다시 만들어 검증(`market-verify`, `rone-verify`)과 둘째 커밋 복구(`finish_card_commit`)에 쓴다. 게시한 판은 고치지 않고 새 판을 앞에 추가한다. 시험이 판마다 카드 SHA-256을 고정한다.

| 데이터셋 | 판 목록(최신 먼저) | 최신 판 |
|---|---|---|
| `kapa-market-stats` | `stats/common.py::CARD_EDITIONS` | `{"namespace": "kapanet-dev", "enriched": True}` |
| `rone-stats` 주간 전용(`rone-weekly-stats/1`) | `CARD_EDITIONS` | 위와 같음 |
| `rone-stats` + 지가변동률(`rone-stats/2`) | `stats/rone.py::LAND_CARD_EDITIONS` | `{"land_card": 2, "enriched": True, "curated_labels": "2026-12-15"}` |
| `rone-stats` + 가격지수·동향·거래량(`rone-stats/3`) | `stats/rone.py::TABLES_CARD_EDITIONS` | `{"tables_card": 3, "enriched": True, "curated_labels": "2026-12-15"}` |

**추정 이름 판(`curated_labels`)** 은 보강 판에 지가변동률 추정 이름을 더한다. 빌드가 그 판의 추정 이름표로 이름을 채우고, 카드는 `이름이 빈 분류` 문단에 추정 이름 건수를, 열 형식 표의 이름 출처에 `curated_inference`를, `추정 이름(curated_inference)` 절에 원천 미제공 안내와 근거 표(표·축·ID·추정 이름·근거·검토일)를 싣는다. 지가변동률이 없는 릴리스의 카드는 보강 판과 바이트가 같다. 이전 판은 추정 이름이 없는 데이터·메타데이터와 짝이다.

**보강 판(`enriched`)** 은 이전 판의 본문을 그대로 두고 다음을 더한다. YAML `pretty_name`, `tags`(real-estate, korea, appraisal, statistics), 전체 행 수로 계산한 `size_categories`, 모든 config의 `split: train`. 본문에는 `대상과 용도`, `무결성 확인(해시)`(HF 트리 `blob_id`·LFS/Xet `sha256`과 `provenance.json`·`manifests/release.json` 대조 코드), `인용`(실제 저장소 ID와 커밋 SHA 고정 방법), `관련 데이터셋`, `갱신 주기`, `문의·오류 신고`(https://github.com/kapanet-dev/kapa_runtime/issues)를 넣는다. Market 카드에는 DuckDB 예시와 시점수정은 `rone-stats`의 `land_zoning`을 보라는 안내가 붙는다. R-ONE 카드에는 열 형식 표, 지가변동률 pandas 예시(곱셈 누적, 요청한 달마다 한 행이 없으면 멈춤), 이름이 확인되지 않은 분류(`unresolved`) 처리 안내(행 유지, ID로 결합, 명칭 이력 없음), 다음 판의 첫 새 시점이 붙는다.

**다른 데이터셋의 사실을 고정하지 않는다.** 이전 판은 비교표에 다른 데이터셋의 릴리스 ID·커밋·기간을 문자열로 넣어 시간이 지나면 틀렸다. 보강 판의 비교표는 빌드 입력에서만 수치를 만든다. Market 카드의 원본 행은 `--revision`으로 고정한 원본 매니페스트(릴리스 ID, 커밋, 선택된 계약월·구 수)에서 생성한다. R-ONE 카드는 시장 데이터 입력이 없으므로 시장 데이터 행에 수치를 쓰지 않고 해당 카드로 안내한다. Market 카드도 R-ONE의 주차·기준시점은 쓰지 않고 안내만 한다.

**검증 동작.** `market-verify`와 `rone-verify`는 최신 판으로 다시 만든 카드가 기존 카드와 다르면 목록의 다른 판을 차례로 대조한다. 어느 판과도 바이트가 같지 않으면 실패한다(`{"error_code": "stats_operation_failed"}`, 종료 코드 1). 2026-12-13 기준 공개 `kapanet-dev/kapa-market-stats`(커밋 `e87c781`)의 카드는 손으로 고친 것이어서 어떤 판과도 같지 않다. 따라서 그 트리에 대한 `market-verify`는 데이터가 같아도 README 때문에 실패하고, `finish_card_commit`도 `not_the_expected_first_commit_card`로 멈춘다. 이 카드는 복구 대상이 아니다. 새 판으로 다시 게시(아래 두 커밋)하면 이후의 검증·복구가 다시 동작한다.

### 보강 판으로 다시 게시하기

CLI는 게시하지 않는다. 아래는 운영자가 쓰는 순서다. `$out`의 하위 디렉터리는 모두 새 디렉터리여야 한다.

**kapa-market-stats** — 원본을 바꾸지 않고 카드만 새 판으로 바꾸려면 현재 판의 원본 `7cdac82ae64f480e43f212fb406e044764bdc3d0`(`daily-20261130-2021`)을 쓴다. 더 최근 원본으로 갱신하려면 활성화가 확인된 다른 SHA를 쓴다(CSV도 바뀐다).

```powershell
$source = '7cdac82ae64f480e43f212fb406e044764bdc3d0'
kapa-runtime stats market-build  --revision $source --output-dir "$out/market-1" --workers 1 --config $config
kapa-runtime stats market-verify --revision $source --output-dir "$out/market-1" --config $config
# 첫째 커밋: $out/market-1 전체, parent_commit = 운영자가 확인한 현재 HEAD → $dataSha
kapa-runtime stats market-build  --revision $source --output-dir "$out/market-2" --workers 1 --config $config --card-data-revision $dataSha
kapa-runtime stats market-verify --revision $source --output-dir "$out/market-2" --config $config --card-data-revision $dataSha
# 둘째 커밋: $out/market-2/README.md 하나, parent_commit = $dataSha
```

**rone-stats** — 공개 판과 같은 비공개 스냅샷으로 다시 빌드하면 Parquet와 `metadata/tables.json`의 바이트는 그대로이고 `README.md`와 매니페스트의 README `sha256`만 바뀐다. 가격지수·동향·거래량 표를 함께 게시할 때만 `--tables-raw-dir`을 붙인다.

```powershell
$rone = @('--raw-dir', "$private/$week", '--land-raw-dir', "$private/land-$month")  # + '--tables-raw-dir', "$private/tables-v0.1.0"
kapa-runtime stats rone-build  @rone --output-dir "$out/rone-1"
kapa-runtime stats rone-verify @rone --output-dir "$out/rone-1"
# 첫째 커밋: $out/rone-1 전체, parent_commit = 운영자가 확인한 현재 HEAD → $dataSha
kapa-runtime stats rone-build  @rone --output-dir "$out/rone-2" --card-data-revision $dataSha
kapa-runtime stats rone-verify @rone --output-dir "$out/rone-2" --card-data-revision $dataSha
# 둘째 커밋: README.md와 manifests/release.json, parent_commit = $dataSha
```

두 커밋은 `huggingface_hub`의 `create_commit`으로 만든다. 원격 트리에서 새 후보에 없는 파일(`.gitattributes` 제외)은 같은 커밋에서 지운다.

```python
from pathlib import Path
from huggingface_hub import CommitOperationAdd, CommitOperationDelete, HfApi
from huggingface_hub.hf_api import RepoFile

def publish(repo, root, parent, message, only=None):
    api, root = HfApi(), Path(root)
    files = sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())
    keep = set(files) if only is None else set(only)
    ops = [CommitOperationAdd(path_in_repo=path, path_or_fileobj=str(root / path)) for path in sorted(keep)]
    if only is None:  # 첫째 커밋만 트리 전체를 맞춘다
        remote = {f.path for f in api.list_repo_tree(repo_id=repo, revision=parent, repo_type="dataset", recursive=True)
                  if isinstance(f, RepoFile)}
        ops += [CommitOperationDelete(path_in_repo=path) for path in sorted(remote - keep - {".gitattributes"})]
    return api.create_commit(repo_id=repo, operations=ops, commit_message=message, repo_type="dataset",
                             parent_commit=parent).oid

# data_sha = publish("kapanet-dev/kapa-market-stats", out_market_1, head, "data: ...")
# publish("kapanet-dev/kapa-market-stats", out_market_2, data_sha, "card: pin", only=["README.md"])
# data_sha = publish("kapanet-dev/rone-stats", out_rone_1, head, "data: ...")
# publish("kapanet-dev/rone-stats", out_rone_2, data_sha, "card: pin", only=["README.md", "manifests/release.json"])
```

각 커밋 뒤에는 그 SHA의 파일을 익명으로 받아 카드의 `무결성 확인(해시)` 코드로 대조한다. 둘째 커밋이 응답 없이 끊기면 다시 보내지 말고 원격 부모·결과 SHA를 먼저 확인한 뒤 `finish_card_commit`으로 이어 쓴다(아래).

## 데이터 → 카드: 두 커밋 계약

1. `--card-data-revision` 없이 빌드·검증한다. 운영자가 대상·가시성·트리를 확인하고 예상 부모 SHA를 `parent_commit`으로 지정해 데이터와 미고정 카드를 함께 게시한다. 반환받은 **데이터 커밋의 전체 SHA**를 `$dataSha`로 보관하고 그 SHA의 파일을 익명 검증한다.
2. 같은 원본 판본(또는 같은 비공개 스냅샷)으로 **새 디렉터리**에 다시 빌드하고 검증한다. 두 명령에 모두 `--card-data-revision $dataSha`를 붙인다. Market은 `README.md`만 바뀌어야 한다. R-ONE은 `README.md`와 `manifests/release.json`만 바뀌며 매니페스트 차이는 README의 `sha256`뿐이어야 한다. 둘째 커밋의 `parent_commit`은 `$dataSha`다. 카드 링크는 자기 자신이나 `main`이 아니라 **첫째 커밋**을 가리킨다.
3. 둘째 커밋만 누락됐다면 R-ONE을 다시 수집하지 않는다. 패키지의 `stats.card_commit.finish_card_commit`은 검증된 첫째 커밋의 파일을 읽어 둘째 변경분만 재구성한다(Market은 고정 원본 매니페스트도 읽음). 읽기와 조건부 커밋 함수는 호출자가 제공한다. 충돌·응답 유실 시 새 HEAD로 재시도하지 않는다. 먼저 운영자가 원격 부모·결과 SHA·파일 해시를 대조한다. CLI에는 게시 기능이 없다.

## 출처와 해석

- `kapanet-dev/kapa-market-stats`: 국토교통부 [실거래가 공개시스템](https://rt.molit.go.kr/), 공공데이터포털 [아파트 매매](https://www.data.go.kr/data/15126469/openapi.do)·[아파트 전월세](https://www.data.go.kr/data/15126474/openapi.do). 파생 통계를 인용할 때 원본 및 통계 데이터 커밋, 계약월, 단위와 관측 범위를 함께 기록한다.
- `kapanet-dev/rone-stats`: 한국부동산원 R-ONE 전국주택가격동향조사 [주간 매매가격지수](https://www.reb.or.kr/r-one/portal/stat/easyStatPage/T244183132827305.do)·[주간 전세가격지수](https://www.reb.or.kr/r-one/portal/stat/easyStatPage/T247713133046872.do). 지수·단위는 그대로 두고 형식만 변환한 비공식 배포본이다. 조사기준일·공표일·수집일을 구분한다. 이 지수는 토지 지가변동률이 아니며 토지 시점수정에 대체하지 않는다. 월간 지가변동률은 같은 데이터셋의 별도 config로, 한국부동산원 R-ONE 전국지가변동률조사 [(월) 지역별](https://www.reb.or.kr/r-one/portal/stat/easyStatPage/A_2024_00903.do)·[(월) 용도지역별](https://www.reb.or.kr/r-one/portal/stat/easyStatPage/A_2024_00007.do)·[(월) 이용상황별](https://www.reb.or.kr/r-one/portal/stat/easyStatPage/A_2024_00008.do) 지가변동률(%)을 형식만 변환한 비공식 배포본이다. 가격지수·동향·거래량 표는 표마다 한국부동산원 R-ONE 원표(`https://www.reb.or.kr/r-one/portal/stat/easyStatPage/<표 ID>.do`)를 출처로 카드에 표시한다. 다른 기관 전재표는 원출처 조건 확인 전까지 게시하지 않는다.
