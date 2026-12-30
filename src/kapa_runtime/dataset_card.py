# SPDX-License-Identifier: AGPL-3.0-only
"""License and safe public links shared by the Hugging Face card templates."""

from datetime import datetime, timedelta, timezone
import json
import re

LICENSE_METADATA = "license: agpl-3.0"
LICENSE_SCOPE = "KAPANET-DEV의 수집·처리·스키마·매니페스트·카드는 AGPL-3.0-only입니다."
# Frozen wording of already-published stats cards; only for byte-exact recovery/verify.
LICENSE_SCOPE_KAPA = "KAPA의 수집·처리·스키마·매니페스트·카드는 AGPL-3.0-only입니다."
MOLIT_TERMS = (
    "원본 국토교통부 실거래가 공공데이터는 원천 이용조건(공공데이터포털 이용허락범위 / 출처 표시)을 따릅니다. "
    "[공공데이터포털 이용정책](https://www.data.go.kr/ugs/selectPortalPolicyView.do)을 확인하세요."
)
UNOFFICIAL_KO = (
    "> **비공식 프로젝트입니다.** 한국산업인력공단(Q-Net), 국토교통부, 한국감정평가사협회와 무관하며, "
    "이들 기관의 승인·후원을 받지 않았습니다. 공식 정답·법령 해석·감정평가 결과를 보증하지 않으니 "
    "중요한 판단은 원문과 공식 자료로 확인하세요."
)
UNOFFICIAL_EN = (
    "> *Unofficial project — not affiliated with or endorsed by HRDK (Q-Net), the Ministry of Land, "
    "Infrastructure and Transport (MOLIT), or the Korea Association of Property Appraisers.*"
)


def public_market_repo_id(settings):
    namespace = getattr(settings, "hf_namespace", None)
    if namespace and settings.hf_visibilities.get("market") == "public":
        market = settings.hf_repos.get("market")
        if market:
            return f"{namespace}/{market}"
    return None


def market_card_link(repo_id, *, edition=1):
    if isinstance(repo_id, str) and re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*", repo_id
    ):
        lines = [
            f"공개 데이터셋: [{repo_id}](https://huggingface.co/datasets/{repo_id})",
            "",
        ]
        if edition in (3, 4):
            if repo_id in (
                "kapanet-dev/kapa-market-data",
                "pacappkor/kapa-market-data",
            ):
                lines.extend(
                    [
                        "전국 아파트 매매·임대차(전월세) 신고 자료를 서울부터 수집합니다. 전국은 수집 목표입니다. "
                        "이 판의 실제 공개 범위는 아래 선택 목록에서 지역 코드·계약월·거래 유형을 함께 확인하세요. "
                        "누락된 조합은 거래 0건으로 해석할 수 없습니다."
                        + (
                            " 예를 들어 부산 해운대구(26350)는 해당 코드와 계약월의 수록 여부부터 확인하세요."
                            if edition == 4
                            else ""
                        ),
                        "",
                    ]
                )
            return lines
        # Only describe our collection policy on our public dataset, including
        # its original namespace. Other operators set their own coverage.
        if repo_id in ("kapanet-dev/kapa-market-data", "pacappkor/kapa-market-data"):
            scope = (
                "전국의 아파트 거래 수집이 목표이며 서울부터 시작했습니다. 실제 수록 범위는 아래에서 이 판의 선택 목록으로 확인하세요. "
                if edition == 2
                else "전국의 아파트 거래를 대상으로 서울부터 수집했습니다. 이 판의 지역과 계약월을 먼저 확인하세요. "
            )
            lines.extend(
                [
                    scope
                    + "예를 들어 부산 해운대구의 거래를 찾을 때는 해당 지역 코드와 계약월이 수록되어 있는지 확인합니다. "
                    "수집 범위 밖이라면 조회 결과가 비어 있어도 거래가 없었다고 판단할 수 없습니다.",
                    "",
                ]
            )
        return lines
    return []


# Shared by the market-data cards and the enriched stats cards.
ISSUES_URL = "https://github.com/kapanet-dev/kapa_runtime/issues"
CARD_TAGS = ("real-estate", "korea", "appraisal", "statistics")
# Product datasets the market-data card points to by identifier only: no revision,
# count or coverage of another repository is written, so the links cannot go stale.
RELATED_NAMESPACE = "kapanet-dev"
REPO_PLACEHOLDER = "OWNER/DATASET"


def size_category(rows: int) -> str:
    """Hugging Face ``size_categories`` bucket for a total row count."""
    if type(rows) is not int or rows < 0:
        raise ValueError("expected a non-negative row count")
    names = ("1K", "10K", "100K", "1M", "10M", "100M", "1B", "10B", "100B", "1T")
    if rows < 1000:
        return "n<1K"
    bound = 1000
    for low, high in zip(names, names[1:]):
        if rows < bound * 10:
            return f"{low}<n<{high}"
        bound *= 10
    return "n>1T"


def _valid_repo(repo_id):
    return (
        isinstance(repo_id, str)
        and re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*", repo_id
        )
        is not None
    )


def market_front_matter(pretty_name, rows):
    """YAML lines after ``language`` and before ``configs`` in the market-data cards."""
    return [
        f"pretty_name: {json.dumps(pretty_name, ensure_ascii=False)}",
        "tags:",
        *(f"- {tag}" for tag in CARD_TAGS),
        "size_categories:",
        f"- {size_category(rows)}",
    ]


MARKET_ATTRIBUTION = (
    "출처 표시: 국토교통부 실거래가 공개시스템 자료(공공데이터포털 "
    "[data.go.kr](https://www.data.go.kr) OpenAPI 제공), KAPANET-DEV가 비공식으로 수집·정규화."
)

MARKET_USE_LIMITS = [
    "## 이용 범위와 한계",
    "",
    "- **대상:** 아파트 거래 흐름과 개별 신고 사례를 확인하려는 감정평가 실무자, 감정평가사 수험생, 연구자.",
    "- **쓰기 좋은 곳:** 거래사례 후보 탐색, 시장 동향 설명을 위한 원자료 확인, 재현 가능한 집계·연구 입력.",
    "- **감정평가 결과가 아닙니다.** 금액은 신고된 거래 금액이며 감정평가액·시가·적정가격이 아닙니다. "
    "개별 물건의 가액 결론이나 감정평가서의 단독 근거로 쓰지 마세요.",
    "- **공식 자료가 아닙니다.** 국토교통부 원천 자료를 KAPANET-DEV가 비공식으로 수집·정규화한 사본이며, "
    "수집 이후의 신고·정정·해제가 반영되지 않았을 수 있습니다. 평가서·의견서에 인용할 사례는 "
    "국토교통부 실거래가 공개시스템 등 공식 원천에서 다시 확인하세요.",
    "- 사례 선정, 사정보정, 시점수정, 지역·개별요인 비교와 법령·감정평가 실무기준 적용은 평가자가 "
    "원문과 공식 자료로 판단합니다. 토지 시점수정에 쓰는 지가변동률은 이 데이터셋에 없습니다"
    "(아래 관련 데이터셋 참조).",
    "",
]


def market_subsets(snapshot, rows, repo_id):
    """Edition 4 only. Callers resolve v2 partitions or validate S current files first."""
    parts = snapshot["selected_partitions"]
    current_files = snapshot.get("current_files")
    groups = {"sale": [], "rent": []}
    if current_files is None:
        for part in parts:
            kind = part["service_id"].removeprefix("molit-apartment-")
            groups[kind].extend(part["files"])
    else:
        for ref in current_files:
            groups[ref["path"].split("/")[2]].append(ref)

    kst = timezone(timedelta(hours=9))
    created = datetime.fromisoformat(snapshot["created_at"]).astimezone(kst)
    dates = {
        datetime.fromisoformat(p["fetched_at"]).astimezone(kst).date() for p in parts
    }
    collected = f"{min(dates)} – {max(dates)}" if dates else "선택 없음"
    configs = []
    intro = [
        "## 거래 유형 선택",
        "",
        "매매는 `sale`, 전월세는 `rent`입니다. 파일이 있는 유형만 Subset에서 선택하세요. "
        "각 구성의 `train`은 이 판에서 선택한 해당 유형의 전체 신고 행입니다. 학습·평가용으로 나누지 않습니다.",
        "",
        "| 유형 | 국토교통부 원천 서비스 | 파일 수 | 행 수 | 관측 시군구 수 | 요청 계약월 범위 |",
        "| --- | --- | ---: | ---: | ---: | --- |",
    ]
    seen = set()
    examples = []
    previews = []
    repo = repo_id if _valid_repo(repo_id) else REPO_PLACEHOLDER
    for kind, refs in groups.items():
        service = f"molit-apartment-{kind}"
        paths = sorted(ref["path"] for ref in refs)
        count = rows[service]
        previous = len(seen)
        seen.update(paths)
        if (
            len(seen) != previous + len(paths)
            or sum(ref["rows"] for ref in refs) != count
        ):
            raise ValueError("Market subset file or row mismatch")
        selected = [p for p in parts if p["service_id"] == service]
        codes = {p["lawd_code"] for p in selected}
        months = {p["deal_ymd"] for p in selected}
        period = "선택 없음"
        if months:
            first, last = min(months), max(months)
            period = f"{first[:4]}-{first[4:]} – {last[:4]}-{last[4:]}"
        intro.append(
            f"| `{kind}` | `{service}` | {len(paths):,} | {count:,} | {len(codes):,} | {period} |"
        )
        if not paths:
            continue
        configs.extend(
            [f"- config_name: {kind}", "  data_files:", "  - split: train", "    path:"]
        )
        configs.extend("    - " + json.dumps(path) for path in paths)
        if count:
            examples.append(
                f'{kind} = load_dataset("{repo}", name="{kind}", split="train", '
                'revision="HF_COMMIT_SHA", streaming=True)'
            )
            previews.extend(
                [
                    f"for row in {kind}.take(3):",
                    '    print(row["transaction_type"], row["lawd_code"], row["contract_date"])',
                ]
            )
    if not configs:
        # datasets infers the format from the first config. An empty first config
        # hides populated ones, but omitting all configs auto-discovers archives.
        for kind in groups:
            configs.extend([f"- config_name: {kind}", "  data_files: []"])
    intro += [
        "",
        "관측 범위에는 확인된 0건도 포함합니다. 파일이 없는 유형에는 불러올 split이 없습니다. "
        "선택 목록에 없는 지역·계약월·서비스 조합은 0건으로 볼 수 없습니다.",
        "",
        f"릴리스 생성 시각은 {created:%Y-%m-%d %H:%M:%S} KST입니다. "
        f"선택 관측의 수집일 범위(KST)는 {collected}입니다. 계약월은 위 표에서 확인하세요.",
        "",
        "국토교통부 아파트 매매·전월세 실거래가 OpenAPI의 금액(만원)을 원 단위로 변환했습니다. "
        "매매가(`price_krw`)와 보증금(`deposit_krw`)은 원, 월세(`monthly_rent_krw`)는 원/월, "
        "전용면적(`area_m2`)은 ㎡입니다. 보증금과 월세를 합산하지 마세요.",
        "",
        "신고 후 정정·해제는 재수집한 판에 반영될 수 있습니다. 같은 지역·계약월·서비스의 "
        "선택 관측과 `fetched_at`을 두 판에서 비교하고, 이전 판과 합산하지 마세요. "
        "해제 여부는 `cancellation_status`와 `cancellation_date`로 확인하세요. "
        "원천 공표 시각이나 정정 반영 완료 여부는 수집시각만으로 판단할 수 없습니다.",
        "",
    ]
    loading = market_load_lines(repo_id, has_rows=False, edition=2)
    if examples:
        loading += [
            "공개판은 원천 API 키 없이 조회할 수 있습니다. 구판의 `default` 또는 구성명을 생략한 호출은 "
            "아래처럼 `name`을 지정하세요. 두 유형이 모두 필요하면 같은 SHA에서 각각 한 번씩 읽으세요. "
            "구판을 재현할 때는 기존 SHA와 당시 구성명을 유지하세요.",
            "",
            "```python",
            "from datasets import load_dataset",
            "",
            *examples,
            "",
            "# 파일 순서대로 유형별 최대 3행 미리보기",
            *previews,
            "```",
            "",
        ]
    else:
        loading += market_sample_lines(repo_id, 0)
    return configs, intro, loading


def market_load_lines(repo_id, *, has_rows=True, edition=1):
    """The load example, with the public repository ID when the build knows it."""
    repo = repo_id if _valid_repo(repo_id) else REPO_PLACEHOLDER
    lines = ["`HF_COMMIT_SHA`는 사용할 **HF 커밋 SHA**로 고정하세요.", ""]
    if edition == 1:
        # Preserve the legacy example and paragraph bytes, including zero-row releases.
        has_rows = True
        lines[0] += (
            " `train`은 이 리비전의 기본 선택 뷰 이름이며, 학습용 분할을 뜻하지 않습니다."
        )
    elif has_rows:
        lines += [
            "`train`은 이 리비전의 기본 선택 뷰 이름이며, 학습용 분할을 뜻하지 않습니다.",
            "",
        ]
    if repo == REPO_PLACEHOLDER:
        lines += [
            f"예시의 `{REPO_PLACEHOLDER}`을 데이터셋 페이지 상단의 저장소 ID로 바꾸세요.",
            "",
        ]
    lines += [
        "`main`은 새 릴리스마다 바뀝니다. 재현하거나 인용할 때는 40자리 커밋 SHA를 기록해 `revision`에 넣으세요. "
        f"SHA는 데이터셋 페이지의 **Files and versions → History**에서 고르거나 "
        f'`huggingface_hub.HfApi().dataset_info("{repo}").sha`로 현재 값을 확인할 수 있습니다.',
        "",
    ]
    if not has_rows:
        return lines
    return lines + [
        "```python",
        "from datasets import load_dataset",
        "",
        f'data = load_dataset("{repo}", split="train", revision="HF_COMMIT_SHA")',
        "```",
        "",
    ]


def market_sample_lines(repo_id, rows):
    """Preview real rows without embedding any transaction in the card."""
    if not rows:
        return [
            "이 판의 선택 거래 행은 0개입니다. 지역·월별 수집 상태는 아래 범위 안내에서 확인하세요.",
            "",
        ]
    repo = repo_id if _valid_repo(repo_id) else REPO_PLACEHOLDER
    return [
        "### 거래 행 샘플",
        "",
        "다음 예제는 같은 판의 기본 뷰에서 실제 거래 행을 최대 3개 출력합니다. "
        "파일 순서에 따른 미리보기이며 표본 통계에 사용하기에는 적합하지 않습니다.",
        "",
        "```python",
        "from datasets import load_dataset",
        "",
        f'data = load_dataset("{repo}", split="train", revision="HF_COMMIT_SHA", streaming=True)',
        'columns = ("lawd_code", "contract_date", "transaction_type", "area_m2",',
        '           "price_krw", "deposit_krw", "monthly_rent_krw",',
        '           "cancellation_status", "cancellation_date")',
        "for row in data.take(3):",
        "    print({name: row[name] for name in columns})",
        "```",
        "",
    ]


def market_extent_lines(months, codes):
    if not months:
        return ["이 판에 선택된 지역·요청월 관측이 없습니다.", ""]
    first, last = min(months), max(months)
    return [
        f"선택 관측의 요청 계약월은 **{first[:4]}-{first[4:]} ~ {last[:4]}-{last[4:]}**, "
        f"서로 다른 시군구 코드(`lawd_code`)는 **{len(codes):,}개**입니다. "
        "양 끝 월 사이에도 빠진 지역·월·서비스가 있을 수 있습니다.",
        "",
        "원하는 시군구의 5자리 `lawd_code`, 요청 계약월 `deal_ymd`(YYYYMM), "
        "매매 또는 전월세 서비스 조합을 아래 선택 목록에서 확인하세요. "
        "행을 조회할 때는 `lawd_code`, `contract_date`의 날짜 범위와 "
        "`transaction_type`(`sale` / `rent`)으로 필터링합니다.",
        "",
    ]


MARKET_CANCELLATION_RULE = (
    "런타임은 해제일이 있거나 해제 상태에서 공백을 제거한 값이 빈값·`N`·`n`·`0` 이외이면 "
    "해제로 분류합니다. 이전 관측에 있던 행이 사라졌다는 사실만으로 해제로 분류할 수 없습니다."
)


def market_cadence_lines(*, edition=1):
    if edition == 1:
        return [
            "**갱신 주기:** 매일 02:30(KST, Asia/Seoul) 예약 실행을 기준으로 누적합니다. 실행은 늦어지거나 "
            "건너뛸 수 있고, 공공데이터포털 API의 일일 호출 한도 안에서 수집 범위를 나눠 진행하므로 날마다 새 릴리스나 "
            "특정 지역·월의 갱신이 보장되지는 않습니다. 이 리비전의 생성 시각은 릴리스 매니페스트의 `created_at`을 확인하세요.",
            "",
        ]
    return [
        "**갱신 주기:** 일일 수집 계획으로 최근 월의 재수집과 과거 공백 보충을 진행합니다. "
        "공공데이터포털 API의 일일 호출 한도와 검증 결과에 따라 날마다 새 릴리스나 "
        "특정 지역·월의 갱신이 보장되지는 않습니다. 이 리비전의 생성 시각은 릴리스 매니페스트의 `created_at`을 확인하세요.",
        "",
    ]


# Code lines that build ``want`` (path -> manifest SHA-256) for each manifest layout.
V2_HASH_FIELDS = "`files[]`, `coverage_shards[]`, `selected_partitions[].files[]`(샤드 안의 선택 목록 포함)"
V2_WANT = [
    'shards = manifest.get("coverage_shards", [])',
    'parts = manifest["selected_partitions"] + [',
    '    p for s in shards for p in json.loads(read(s["path"]))["selected_partitions"]]',
    'want = {r["path"]: r["sha256"] for r in manifest["files"] + shards + [f for p in parts for f in p["files"]]}',
]
S_HASH_FIELDS = "`files[]`, `current_files[]`, `selection_files[]`, `release_packs[]`"
S_WANT = [
    'want = {r["path"]: r["sha256"] for key in ("files", "current_files", "selection_files", "release_packs")',
    "        for r in manifest[key]}",
]


def market_integrity_lines(repo_id, hash_fields, want_lines):
    """Hash check against the pinned manifest; LFS/Xet metadata avoids re-downloading Parquet."""
    repo = repo_id if _valid_repo(repo_id) else REPO_PLACEHOLDER
    return [
        "## 무결성 확인(해시)",
        "",
        "같은 커밋 SHA에서 받은 파일이 릴리스 매니페스트와 같은지 확인합니다.",
        "",
        "1. **매니페스트:** `manifests/release.json`은 일반 Git 파일입니다. HF 트리 API의 `blob_id`(Git blob SHA-1)와 "
        "내려받은 바이트의 Git blob 해시(`git hash-object --no-filters <파일>`과 같음)를 대조합니다.",
        f"2. **매니페스트가 나열한 파일:** {hash_fields}의 `sha256`을 같은 커밋의 LFS/Xet 메타데이터 `lfs.sha256`과 "
        "대조합니다. Parquet를 내려받지 않아도 됩니다. LFS가 아닌 파일(`README.md` 등)은 내려받아 SHA-256을 계산합니다.",
        "3. 매니페스트에 없는 경로는 이 릴리스의 검증 대상이 아닙니다. 해시가 맞아도 내용의 법적 정확성이나 "
        "최신성을 보증하지 않습니다.",
        "",
        "```python",
        "import hashlib, json",
        "from huggingface_hub import HfApi, hf_hub_download",
        "",
        f'api, repo, rev = HfApi(), "{repo}", "HF_COMMIT_SHA"',
        "",
        "def read(path):",
        '    with open(hf_hub_download(repo, path, repo_type="dataset", revision=rev), "rb") as f:',
        "        return f.read()",
        "",
        'raw = read("manifests/release.json")',
        '(info,) = api.get_paths_info(repo, ["manifests/release.json"], repo_type="dataset", revision=rev)',
        'assert hashlib.sha1(b"blob %d\\0" % len(raw) + raw).hexdigest() == info.blob_id',
        "manifest = json.loads(raw)",
        *want_lines,
        "paths = sorted(want)",
        "for i in range(0, len(paths), 100):",
        '    infos = api.get_paths_info(repo, paths[i:i + 100], repo_type="dataset", revision=rev)',
        '    assert len(infos) == len(paths[i:i + 100]), "missing path"',
        "    for info in infos:",
        "        got = info.lfs.sha256 if info.lfs is not None else hashlib.sha256(read(info.path)).hexdigest()",
        "        assert got == want[info.path], info.path",
        'print("ok:", len(want), "files")',
        "```",
        "",
    ]


def market_citation_lines(repo_id, title, release_id):
    repo = repo_id if _valid_repo(repo_id) else REPO_PLACEHOLDER
    return [
        "## 인용",
        "",
        f"> KAPANET-DEV. *{title}*(`{repo}`, 비공식). Hugging Face 데이터셋, 리비전 `HF_COMMIT_SHA`, "
        f"릴리스 `{release_id}`. 원천: 국토교통부 실거래가 공개시스템(공공데이터포털). "
        f"https://huggingface.co/datasets/{repo}/tree/HF_COMMIT_SHA · 조회일: {{직접 읽은 날짜, KST}}.",
        "",
        "- `HF_COMMIT_SHA`에는 `main`이 아닌 실제로 읽은 40자리 커밋 SHA를 적습니다. 같은 SHA를 `revision=`으로 주면 "
        "같은 바이트를 다시 얻습니다.",
        "- 개별 거래를 인용할 때는 지역 코드(`lawd_code`)·계약일·금액 단위(원)와 해제 여부, 수집시각(`fetched_at`)을 함께 적습니다.",
        "",
    ]


def market_related_lines(*, edition=1):
    scope = "아파트 지역별·월별" if edition == 2 else "서울 아파트 구·월"
    ns = RELATED_NAMESPACE
    return [
        "## 관련 데이터셋",
        "",
        f"- [{ns}/kapa-market-stats](https://huggingface.co/datasets/{ns}/kapa-market-stats): "
        f"이 데이터셋의 고정된 리비전에서 만든 {scope} 요약(건수·중위가). 사용한 원본 리비전은 그 카드와 "
        "`provenance.json`에서 확인하세요.",
        f"- [{ns}/rone-stats](https://huggingface.co/datasets/{ns}/rone-stats): 한국부동산원 공표 통계(주간 아파트 "
        "가격지수, 월간 지가변동률 등). 토지 시점수정에는 지가변동률을 쓰며, 아파트 지수나 이 데이터셋의 거래 금액으로 "
        "대신하지 않습니다.",
        "- 수록 범위와 갱신 시점은 각 데이터셋 카드와 매니페스트에서 확인하세요. 이 카드는 다른 데이터셋의 판을 고정하지 않습니다.",
        "",
    ]


MARKET_CONTACT = [
    "## 문의·오류 신고",
    "",
    f"수집·정규화 오류, 카드 내용 문의는 [kapa_runtime 이슈]({ISSUES_URL})에 남겨 주세요. "
    "원천 자료 자체의 오류는 국토교통부 실거래가 공개시스템에 문의해야 합니다. "
    "이슈에 API 키나 개인정보를 적지 마세요.",
    "",
]
