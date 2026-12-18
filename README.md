<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# kapa_runtime

부동산 데이터의 수집 대상은 전국입니다. 서울부터 시작해 각 원천이 공표하는 시도·시군구와 하위 지역으로 범위를 넓힙니다. [전국 데이터 이용 가이드](docs/MARKET-DATA-GUIDE.md)에서 부산 거래, 지역별 월세지수와 지가변동률을 조회하는 방법과 판본별 범위를 확인하세요.

> **비공식 프로젝트입니다.** 한국산업인력공단(Q-Net), 국토교통부, 한국감정평가사협회와 무관하며, 이들 기관의 승인·후원을 받지 않았습니다. 공식 정답·법령 해석·감정평가 결과를 보증하지 않으니 중요한 판단은 원문과 공식 자료로 확인하세요.
>
> *Unofficial project — not affiliated with or endorsed by HRDK (Q-Net), the Ministry of Land, Infrastructure and Transport (MOLIT), or the Korea Association of Property Appraisers.*

[![visitors](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/kapanet-dev/kapa_runtime/traffic/.traffic/badge-views.json)](https://github.com/kapanet-dev/kapa_runtime)
[![clones](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/kapanet-dev/kapa_runtime/traffic/.traffic/badge-clones.json)](https://github.com/kapanet-dev/kapa_runtime)

KAPANET-DEV 공공데이터 수집·정규화·데이터 릴리스·업무 상태 런타임. 코드는 공개하며 운영 데이터와 자격증명은 저장소 밖에 둔다.

역할별 시작 경로와 공지는 [KAPANET-DEV 허브](https://kapanet-dev.github.io/)에서 고른다. 기출·법령을 AI 클라이언트에 연결하는 기본 `kapa` MCP의 설치와 문제 해결은 [kapa_mcp 안내](https://kapanet-dev.github.io/kapa_mcp/)이며, 이 저장소는 **선택 기능인 아파트 거래 조회 MCP `kapa-data`** 와 운영자용 수집을 담당한다.

## 무엇을 하려는가?

1. **표 만들기/계산(자격 증명 없이)** — Python 3.12와 `uv`가 있으면 저장소에서 `uv sync --locked`로 준비한다. [시점수정 계산표](docs/TIME-ADJUSTMENT.md)의 합성 입력을 `case.json`으로 저장한 뒤 `uv run kapa-runtime time-adjustment --input case.json --format markdown`을 실행하면 지수 비율을 볼 수 있다. [거래사례 비교표](docs/COMPARABLES.md)는 저장한 조회 응답과 판단 파일이 필요하다. 두 명령 모두 ACTIVE 스냅샷이나 API 키가 필요 없다.
2. **로컬 검증 스냅샷 조회(kapa-data MCP)** — 검증된 로컬 ACTIVE 스냅샷과 대응 장부, 이를 가리키는 명시적 설정, stdio MCP 클라이언트가 필요하다. [로컬 데이터 조회 MCP](#로컬-데이터-조회-mcp)에서 연결한 뒤 수록 범위를 확인하고 거래를 조회한다. 조회 도구는 누락 데이터를 수집하지 않는다.
3. **수집 운영(운영자)** — 서비스 승인과 호출 예산, 저장소 밖의 운영 설정·자격 증명을 준비한 운영자만 [운영 절차의 사전 조건](docs/RUNBOOK.md#사전-조건)부터 확인한다. [무인 수집](docs/UNATTENDED.md)은 초기 설정과 감독하의 시험 실행을 마친 뒤에만 검토한다.

## 아파트 거래사례 비교표

`kapa-runtime compare-transactions`는 저장한 `search_transactions` 응답과 감정평가사가 직접 작성한 판단 파일을 Markdown 또는 CSV 표로 묶는다. 네트워크 연결·자격증명·런타임 설정이 필요 없고 자동 채택, 순위, 평가액 산출을 하지 않는다. [비교표 사용법](docs/COMPARABLES.md)을 참고한다.

## 시점수정 계산표

`kapa-runtime time-adjustment`는 감정평가사가 선택·입력한 지수의 기준시점 값과 사례시점 값으로 비율을 계산한다. 지수를 추천·조회하거나 평가액을 산출하지 않는다. [시점수정 계산표 사용법](docs/TIME-ADJUSTMENT.md)을 참고한다.

## 로컬 데이터 조회 MCP

`kapa-data`는 **선택 기능**이다. 기본은 `kapa_mcp`의 로컬 `kapa` 하나이고, `kapa`는 `kapa-data` 없이 그대로 동작한다. `kapa-data`는 `kapa`와 함께 설치·활성화되지 않으며 같은 클라이언트에 **별도 로컬 stdio 서버로 따로 등록**한다(Claude Code·Codex는 각 호스트의 등록 절차를 따로 수행한다). 두 서버는 서로 호출하지 않고 자격증명을 공유하지 않는다. 거래 조회 결과는 `kapa`의 근거 묶음에 자동 편입되지 않으며, 공개 HEAD·네트워크 대체 조회나 공개 endpoint·터널은 없다. 외부 사용자에게 검증 스냅샷을 제공하는 일은 아직 예정 단계이다.

**결과 구별:** `no_data`는 검증된 ACTIVE 스냅샷에서 조건에 맞는 거래가 정상적으로 0건이라는 뜻이다. ACTIVE 포인터가 없으면 `no_active_release`, 스냅샷이 손상·미검증이면 `active_snapshot_unverified` 오류이며 둘은 0건이 아니라 조회 불가다. 설치 오류도 아니다([RUNBOOK](docs/RUNBOOK.md#로컬-조회-mcp-stdio)).

읽기 전용 stdio 서버는 `list_data_capabilities`, `search_transactions`, `get_data_coverage`를 제공한다. 서버는 `KAPA_RUNTIME_CONFIG`로 지정한 설정을 사용해 ACTIVE manifest와 로컬 장부에 결속된 스냅샷만 읽는다. 자격증명이나 HF SDK를 불러오지 않으며 네트워크 조회·수집·게시·활성화를 하지 않는다.

### 빠른 시작

로컬 조회 도구만 설치합니다. 운영자 자격증명이나 HF 접속은 필요 없습니다.

#### 도구 준비

Windows PowerShell (설치했다면 새 터미널을 여세요):

```powershell
if (-not (Get-Command git -ErrorAction SilentlyContinue)) { winget install --exact --id Git.Git --source winget --accept-package-agreements --accept-source-agreements }
if (-not (Get-Command uv -ErrorAction SilentlyContinue)) { winget install --exact --id astral-sh.uv --source winget --accept-package-agreements --accept-source-agreements }
```

macOS (Homebrew가 없으면 [공식 설치 안내](https://brew.sh/)를 먼저 따르세요):

```bash
brew install git uv
```

Ubuntu·Debian (sudo가 물으면 로그인 암호 입력):

```bash
sudo apt-get update && sudo apt-get install -y git curl
if ! command -v uv >/dev/null; then (set -e; d=$(mktemp -d); curl -fsSL https://astral.sh/uv/install.sh -o "$d/install.sh"; sh "$d/install.sh"); fi
export PATH="$HOME/.local/bin:$PATH"
```

#### 전용 복제본 열기

아래부터 같은 터미널을 사용하세요. 이미 복제했다면 기존 파일을 그대로 사용합니다. 다른 저장소이면 중단하세요.

Windows PowerShell:

```powershell
$repo = Join-Path $env:USERPROFILE 'KAPA-local/kapa_runtime'
$url = 'https://github.com/kapanet-dev/kapa_runtime.git'
if (-not (Test-Path -LiteralPath $repo)) { git clone --depth 1 $url $repo }
if ((git -C $repo remote get-url origin) -ne $url) { throw 'Unexpected checkout' }
Set-Location -LiteralPath $repo
```

macOS·Linux (bash/zsh):

```bash
repo="$HOME/KAPA-local/kapa_runtime"
url='https://github.com/kapanet-dev/kapa_runtime.git'
mkdir -p "$HOME/KAPA-local" && { test -d "$repo" || git clone --depth 1 "$url" "$repo"; } && test "$(git -C "$repo" remote get-url origin)" = "$url" && cd "$repo"
```

#### 설치 및 확인

잠금 파일대로 설치합니다. `usage: kapa-runtime`으로 시작하는 도움말이 보이면 CLI 준비가 끝났습니다.

Windows PowerShell:

```powershell
uv sync --locked --extra mcp --python 3.12
if ($LASTEXITCODE -ne 0) { throw "Installation failed" }
./.venv/Scripts/kapa-runtime.exe --help
```

macOS·Linux (bash/zsh):

```bash
uv sync --locked --extra mcp --python 3.12 && .venv/bin/kapa-runtime --help
```

[RUNBOOK의 조회 클라이언트 연결](docs/RUNBOOK.md#로컬-조회-mcp-stdio)에서 등록하고 연결을 확인하세요. 허용 필터와 결과 상태도 그곳에서 확인할 수 있습니다.

#### 사용 중지

먼저 [조회 클라이언트 등록 해제](docs/RUNBOOK.md#등록-해제)를 완료하세요. 도구를 닫고 아래를 실행하면 이 안내 전용 복제본이 `.saved`로 이동합니다. 원고·생성물은 보존합니다. 백업 이름이 이미 있으면 덮어쓰지 않습니다. 완전히 제거하려면 보존할 변경이 없는지 확인한 뒤 파일 관리자에서 이 `.saved` 폴더만 휴지통으로 옮기세요. 공유 도구는 제거하지 않습니다.

Windows PowerShell:

```powershell
Set-Location $env:USERPROFILE
$repo = Join-Path $env:USERPROFILE 'KAPA-local/kapa_runtime'
if ((Test-Path -LiteralPath $repo) -and -not (Test-Path -LiteralPath "$repo.saved")) { Move-Item -LiteralPath $repo -Destination "$repo.saved" }
```

macOS·Linux (bash/zsh):

```bash
cd "$HOME" && repo="$HOME/KAPA-local/kapa_runtime"
if [ -d "$repo" ] && [ ! -e "$repo.saved" ]; then mv "$repo" "$repo.saved"; fi
```

## Codespaces

GitHub 저장소의 **Code → Codespaces**에서 개발 환경을 열면 CI와 같은 Python 3.12 및 `uv.lock` 기반 테스트 환경이 설치됩니다.
긴 합성 테스트도 Codespace 터미널에서 `python -m uv run --locked --extra test python -I -B -m pytest -p no:cacheprovider`로 시작할 수 있습니다.
Hugging Face(HF)·데이터 API 자격증명과 운영 데이터는 제공되지 않으므로 합성 데이터로만 검증합니다.

## 이용 시 주의 및 보안

설계: [원본 설계안 v0.1](docs/design/README.md)(01–08)과 [실제 구현의 결정·차이(ADR)](docs/adr/README.md). 운영은 [RUNBOOK](docs/RUNBOOK.md)을 따른다. 동결된 [수집 대상 목록](docs/data-targets/README.md)과 비활성 [표준지 공간 정규화](docs/SPATIAL.md)는 문서·로컬 도구이며 수집을 켜지 않는다.

2026-11-11 공개 정책에 따라 이 저장소는 공개 코드 경계이며, 로컬 운영 데이터는 저장소 밖의 `data_root`에 둔다. HF `kapanet-dev/kapa-market-data`는 공개 market 데이터셋이고 `kapanet-dev/kapa-market-data-staging`은 비공개 검증용이다. HF 설정 기본값은 여전히 private이며, 검토된 `market` 역할만 명시적 public 설정과 서비스별 이용조건 검토를 허용한다. 실제 가시성과 설정이 다르면 자동 변경 없이 거부한다. knowledge-index, evals, property, matters는 private을 유지하며 raw·로그·자격증명은 공개하지 않는다.

공개 코드와 데이터는 법적 정확성·완전성·최신성을 보장하지 않으며 법률 검증이나 공식 해석을 대신하지 않는다. 원자료 이용·재배포는 [공공데이터포털(data.go.kr)](https://www.data.go.kr/)의 해당 서비스 및 제공기관 이용조건을 따른다. 코드 라이선스가 원자료 이용조건을 대체하지 않는다. 취약점은 [SECURITY.md](SECURITY.md)의 비공개 신고 절차를 따른다.

## Python 전체 검사

저장소 루트에서 uv와 Bash(Windows에서는 Git Bash)로 실행합니다.

```bash
bash tools/check-python.sh
uv run --locked --extra test python -I -B -m pytest -p no:cacheprovider
```

기존 CI의 Ubuntu 전체 작업과 같은 검사입니다. Ruff 0.14.10의 lint와 포맷 검사 모두 `--isolated --target-version py312`를 사용합니다. 수정할 때는 `uvx ruff@0.14.10 format --isolated --target-version py312 -- 경로`를 사용합니다. 미사용 import를 제거하기 전에 pytest fixture와 다른 모듈에서 가져가는 이름을 확인합니다.

Git이 추적하는 모든 `.py`와 `.pyi`를 경로와 변경 여부에 관계없이 검사합니다. lint는 예외 없이 실행합니다. 포맷만 [T4 동결 절차](docs/T4-APARTMENT-BASELINE.md)에 따라 `tests/test_t4_baseline.py`를 제외합니다. 이 파일 전체의 SHA-256이 `tests/fixtures/t4/golden.json`에 봉인되어 있습니다. 생성 데이터, 동결 기준값, 외부 원문과 해시 목록은 Python 코드가 아니므로 포맷 대상에 들어가지 않습니다. 생성기와 무결성 검증 코드는 검사합니다.

## 라이선스

이 저장소의 자체 작성 코드와 문서에는 [AGPL-3.0-only](LICENSE)가 적용됩니다. 현재 MCP는 stdio 전용입니다. 수정본이 네트워크를 통해 사용자와 상호작용하도록 제공하는 경우, AGPL 제13조에 따라 그 사용자 모두에게 수정본의 대응 소스(Corresponding Source)를 네트워크로 무상으로 받을 수 있는 방법을 명확히 안내해야 합니다.
