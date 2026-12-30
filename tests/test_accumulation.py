# SPDX-License-Identifier: AGPL-3.0-only
from dataclasses import replace
from datetime import datetime
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from huggingface_hub import DatasetCard
import httpx
import pytest

from kapa_runtime import accumulation as a, daily
from kapa_runtime.config import RuntimeSettings
from kapa_runtime.credentials import Secret
from kapa_runtime.planning import Budget, plan_day, ServiceRange
from kapa_runtime.releases.manifest import (
    GITHUB_ORG,
    LEGACY_GITHUB_ORGS,
    dump_manifest,
    manifest_digest,
)
from kapa_runtime.releases.manifest_v2 import coverage_for_partitions, resolve_snapshot
from kapa_runtime.storage.parquet import write_partition
from kapa_runtime.storage.state import StateStore
from test_manifest_v2 import root, partitions, sharded as shard_fixture

REAL_PLAN = a._plan
REAL_LAYOUT_GUARD = a._require_s_layout_for_new_job
NOW = datetime.fromisoformat("2026-11-12T12:00:00+09:00")
ZERO = b"<response><header><resultCode>000</resultCode></header><body><items/><totalCount>0</totalCount><pageNo>1</pageNo><numOfRows>1000</numOfRows></body></response>"


def freeze_adapter_clock(monkeypatch):
    # These pre-S fixtures intentionally exercise the frozen legacy job kernels.
    # The production new-job cutover guard has a separate, non-bypassed test.
    monkeypatch.setattr(a, "_require_s_layout_for_new_job", lambda parent: None)

    # Collection and the injected planning clock must share the same date, even
    # when these fixtures run months after their reviewed example day.
    class FixtureDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW.astimezone(tz) if tz is not None else NOW.replace(tzinfo=None)

    monkeypatch.setattr(a.adapter, "datetime", FixtureDateTime)


@pytest.fixture
def setup(tmp_path, monkeypatch):
    freeze_adapter_clock(monkeypatch)
    settings = RuntimeSettings(tmp_path, tmp_path / "runtime", required_repos=())
    settings.manifests_dir.mkdir(parents=True)
    parent = root()
    parent["files"] = []
    parent["selected_partitions"] = parts = partitions(zero=True)
    parent["coverage"] = coverage_for_partitions(
        parts,
        [{k: v[k] for k in ("lawd_code", "deal_ymd", "service_id")} for v in parts],
    )
    parent_root = settings.snapshots_dir / "A"
    for part in parts:
        scratch = tmp_path / part["service_id"]
        f = write_partition(
            [],
            scratch,
            asset_type="apartment",
            transaction_type=part["service_id"].rsplit("-", 1)[1],
            lawd_code="11110",
            contract_year=2025,
            contract_month=10,
        )[0]
        target = parent_root / part["files"][0]["path"]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(f.path.read_bytes())
        part["files"][0]["sha256"] = f.sha256
    dump_manifest(parent, settings.active_manifest)
    dump_manifest(parent, settings.manifests_dir / "A.json")
    with StateStore(settings.state_db) as store:
        store._connection.execute(
            "INSERT INTO releases VALUES (?,?,?,?)",
            (
                "A",
                "active",
                json.dumps(
                    [
                        {
                            "state": "published",
                            "evidence": {
                                "commit_reread": True,
                                "published_manifest_sha256": manifest_digest(parent),
                            },
                        }
                    ]
                ),
                NOW.isoformat(),
            ),
        )
    policy = {
        "accumulation_smoke_verified": True,
        "services": {
            s: {
                "max_requests": 3,
                "terms_reviewed": True,
                "terms_basis": "Catalog permission: free redistribution (https://www.data.go.kr/catalog/15126469/openapi.json); reviewed_at=2026-11-10",
            }
            for s in a.SERVICES
        },
        "fixture_evidence": {"passed": True, "github_revision": "a" * 40},
    }
    (settings.data_root / "operator-policy.json").write_text(json.dumps(policy))
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda settings: [Secret("test-only-secret")]
    )
    monkeypatch.setattr(a.p, "load_secret", lambda *args: Secret("test-only-secret"))
    monkeypatch.setattr(a.p, "_git_revision", lambda settings: "a" * 40)
    monkeypatch.setattr(a.p.workspace_guard, "capture", lambda settings: ({}, []))

    # MockTransport doesn't freeze the timestamps recorded by the adapter.
    class FixedAdapterDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW.astimezone(tz)

    monkeypatch.setattr(a.adapter, "datetime", FixedAdapterDatetime)
    original = a._plan

    def small(settings, store, resolved, policy, clock):
        _, budget, reference = original(settings, store, resolved, policy, clock)
        daily = plan_day(
            ["11110", "11140"],
            today=NOW,
            coverage={},
            sale=ServiceRange("202611"),
            rent=ServiceRange("202611"),
            budget=Budget(requests_per_pair=3, batch_cap=2),
        )
        return daily, budget, reference

    monkeypatch.setattr(a, "_plan", small)
    return settings


def client(response=None):
    return httpx.Client(
        transport=httpx.MockTransport(
            response or (lambda request: httpx.Response(200, content=ZERO))
        )
    )


def synthetic_card_manifest():
    release = "synthetic-card"
    parts = (
        partitions(release, "11110", "202510")
        + partitions(release, "11110", "202511")
        + partitions(release, "11140", "202511", zero=True)
    )
    for part, count in zip(parts, (30, 8, 63, 12, 0, 0)):
        part["rows"] = part["files"][0]["rows"] = count
    parts.sort(
        key=lambda part: (part["lawd_code"], part["deal_ymd"], part["service_id"])
    )
    pairs = sorted({(part["lawd_code"], part["deal_ymd"]) for part in parts})
    keys = [
        {k: part[k] for k in ("lawd_code", "deal_ymd", "service_id")} for part in parts
    ]
    manifest = root()
    manifest.update(
        release_id=release,
        github_revisions={f"{GITHUB_ORG}/kapa_runtime": "b" * 40},
        selected_partitions=parts,
        coverage=coverage_for_partitions(parts, keys),
        batch_scope={
            "declared_pairs": [dict(lawd_code=c, deal_ymd=m) for c, m in pairs]
        },
    )
    sale, rent = a.SERVICES
    manifest["quality"]["terms_evidence"] = {
        sale: {
            "terms_reviewed": True,
            "terms_basis": "합성 이용조건 검토 기록",
            "reviewed_at": "2026-10-01",
        },
        rent: {
            "terms_reviewed": True,
            "terms_basis": "합성 이용조건 검토 기록; reviewed_at=2026-10-02",
        },
    }
    return manifest


@pytest.mark.parametrize("sharded", [False, True])
@pytest.mark.parametrize("github_org", (GITHUB_ORG, *LEGACY_GITHUB_ORGS))
def test_dataset_card_uses_resolved_manifest_and_registry(
    monkeypatch, sharded, github_org
):
    manifest = synthetic_card_manifest()
    manifest["github_revisions"] = {f"{github_org}/kapa_runtime": "b" * 40}
    paths = sorted(
        file["path"]
        for part in manifest["selected_partitions"]
        for file in part["files"]
    )
    registry = a.ServiceRegistry.load()
    synthetic_registry = a.ServiceRegistry(
        [
            replace(registry.get(service), dataset_id=dataset_id)
            for service, dataset_id in zip(a.SERVICES, ("10001", "10002"))
        ]
    )
    monkeypatch.setattr(a.ServiceRegistry, "load", lambda: synthetic_registry)
    shards = {}
    if sharded:
        payload = json.dumps(
            dict(
                license="SPDX-License-Identifier: GPL-3.0-only",
                schema_version="kapa-runtime-coverage/1",
                selected_partitions=manifest["selected_partitions"],
                coverage=manifest["coverage"],
            )
        ).encode()
        sha = hashlib.sha256(payload).hexdigest()
        path = f"manifests/coverage/{sha}.json"
        shards[path] = payload
        entries = len(manifest["selected_partitions"]) + sum(
            len(keys)
            for name, keys in manifest["coverage"].items()
            if name != "complete"
        )
        manifest.update(
            selected_partitions=[],
            coverage=coverage_for_partitions([], []),
            coverage_shards=[dict(path=path, sha256=sha, entries=entries)],
        )
    card = a._dataset_card(manifest, shards.__getitem__)
    parsed = DatasetCard(card)
    assert parsed.data.license == "agpl-3.0"
    assert set(parsed.data.to_dict()) == {
        "license",
        "language",
        "pretty_name",
        "tags",
        "size_categories",
        "configs",
    }
    assert parsed.data.pretty_name == "서울 아파트 매매·전월세 실거래 관측"
    assert parsed.data.tags == ["real-estate", "korea", "appraisal", "statistics"]
    assert parsed.data.size_categories == ["n<1K"]
    if not sharded and github_org == GITHUB_ORG:
        assert (
            hashlib.sha256(card.encode("utf-8")).hexdigest()
            == "29aade882f7f1aecc2da49300e3244cbc526b2c644ba5fca839292402e247cf6"
        )
        # Only the license-scope organization name changed from the KAPA wording.
        from kapa_runtime.dataset_card import LICENSE_SCOPE, LICENSE_SCOPE_KAPA

        assert LICENSE_SCOPE in card and LICENSE_SCOPE_KAPA not in card
        with monkeypatch.context() as old_wording:
            old_wording.setattr(a, "LICENSE_SCOPE", LICENSE_SCOPE_KAPA)
            previous = a._dataset_card(manifest, shards.__getitem__)
        assert previous == card.replace(LICENSE_SCOPE, LICENSE_SCOPE_KAPA)
    assert parsed.data.language == ["ko"]
    assert parsed.data.to_dict()["configs"] == [
        {"config_name": "default", "data_files": [{"split": "train", "path": paths}]}
    ]
    _, header, body = card.split("---\n", 2)
    assert body.startswith("# 서울 아파트 매매·전월세 실거래 관측\n")
    assert all(path in header and path not in body for path in paths)
    assert "| 2025-10 | 1 | 1 / 1 |" in body
    assert "| 2025-11 | 2 | 2 / 2 |" in body  # Includes a confirmed zero pair.
    assert "총 **113행** (매매 20행, 전월세 93행)" in body
    assert (
        "[매매 (카탈로그 10001)](https://www.data.go.kr/data/10001/openapi.do)" in body
    )
    assert (
        "[전월세 (카탈로그 10002)](https://www.data.go.kr/data/10002/openapi.do)"
        in body
    )
    for text in (
        "검토일: 2026-10-01",
        "검토일 미기록",
        "`quality.terms_evidence`",
        "legal_verified=false",
        "## 라이선스",
        "AGPL-3.0-only",
        "공공데이터포털 이용허락범위 / 출처 표시",
        "https://www.data.go.kr/ugs/selectPortalPolicyView.do",
        "비공식 프로젝트입니다.",
        "not affiliated with or endorsed by HRDK",
        "예시의 `OWNER/DATASET`을 데이터셋 페이지 상단의 저장소 ID로 바꾸세요.\n\n`main`은",
        'load_dataset("OWNER/DATASET", split="train", revision="HF_COMMIT_SHA")',
        "selected_partitions[].files[].path",
        "coverage_shards",
        "빠진 구·월은 0건이 아닙니다",
        "fetched_at",
        "aptDong",
        "roadnmbonbun",
        "roadnmbubun",
        "`extra`에 추가 필드가 없으면 `NULL`이 아니라 JSON 문자열 `{}`입니다",
        "새 관측으로 대체되어 더 이상 선택되지 않은 이전 파일은 기본 뷰에 포함되지 않지만, "
        "이어받은 파티션의 이전 릴리스 파일은 포함됩니다",
        "익명성을 보장하는 자료가 아니며",
        "일괄 중복 제거하지 마세요",
        "manifests/release.json.quality",
        "이 누적 릴리스의 현행 검증 근거가 아닙니다",
        "synthetic-card",
        "b" * 40,
        "## 이용 범위와 한계",
        "**감정평가 결과가 아닙니다.**",
        "**공식 자료가 아닙니다.**",
        "출처 표시: 국토교통부 실거래가 공개시스템 자료(공공데이터포털",
        "매일 02:30(KST, Asia/Seoul) 예약 실행",
        "## 무결성 확인(해시)",
        "info.lfs.sha256",
        "info.blob_id",
        "coverage_shards",
        "## 인용",
        "> KAPANET-DEV. *서울 아파트 매매·전월세 실거래 관측*(`OWNER/DATASET`",
        "릴리스 `synthetic-card`",
        "## 관련 데이터셋",
        "[kapanet-dev/kapa-market-stats](https://huggingface.co/datasets/kapanet-dev/kapa-market-stats)",
        "[kapanet-dev/rone-stats](https://huggingface.co/datasets/kapanet-dev/rone-stats)",
        "## 문의·오류 신고",
        "(https://github.com/kapanet-dev/kapa_runtime/issues)",
    ):
        assert text in body
    # Peer datasets are linked by identifier only; no revision of another repository is pinned.
    assert "kapa-market-stats/tree/" not in body and "rone-stats/tree/" not in body
    assert "kapa-exam" not in body
    for forbidden in (
        "동/호는 미공개",
        "Partial addresses",
        "not duplicate current records",
        "pacappkor",
        "@",
        "/Users/",
        "/home/",
        "합성 이용조건 검토 기록",
        "2026-10-02",
    ):
        assert forbidden not in card

    split = a._dataset_card(
        manifest, shards.__getitem__, market_repo_id='invalid/repo"unsafe', edition=4
    )
    assert DatasetCard(split).data.to_dict()["configs"] == [
        {
            "config_name": kind,
            "data_files": [
                {
                    "split": "train",
                    "path": [p for p in paths if f"/transaction_type={kind}/" in p],
                }
            ],
        }
        for kind in ("sale", "rent")
    ]
    assert "| `sale` | `molit-apartment-sale` | 3 | 20 |" in split
    assert "| `rent` | `molit-apartment-rent` | 3 | 93 |" in split
    assert 'name="sale", split="train", revision="HF_COMMIT_SHA"' in split
    assert 'name="rent", split="train", revision="HF_COMMIT_SHA"' in split
    assert "unsafe" not in split and "합성 이용조건 검토 기록" not in split
    assert (
        "config_name: default" not in split and "subset(config) `default`" not in split
    )
    assert "2025-10 – 2025-11" in split and "원/월" in split
    assert "구판의 `default`" in split and "기본 HF 뷰" not in split
    assert "정정·해제" in split and "보증금(`deposit_krw`)" in split
    assert "10001/openapi.do" in split and "10002/openapi.do" in split
    assert "sale.take(3)" in split and "rent.take(3)" in split
    assert "릴리스 생성 시각은 2026-11-12 00:00:00 KST" in split
    assert "수집일 범위(KST)는 2026-11-12 – 2026-11-12" in split

    enhanced = a._dataset_card(manifest, shards.__getitem__, edition=2)
    guided = a._dataset_card(
        manifest,
        shards.__getitem__,
        market_repo_id="kapanet-dev/kapa-market-data",
        edition=3,
    )
    assert "전국은 수집 목표" in guided
    assert "서울 아파트 매매·전월세 실거래 관측" not in guided
    assert "subset(config) `default`" in guided
    assert (
        DatasetCard(guided).data.to_dict()["configs"]
        == DatasetCard(enhanced).data.to_dict()["configs"]
    )
    assert "아파트 지역별·월별 요약" in enhanced
    assert "서울 아파트 구·월 요약" not in enhanced
    assert "빠진 지역·월·서비스는 0건이 아닙니다" in enhanced
    assert (
        DatasetCard(enhanced).data.to_dict()["configs"]
        == parsed.data.to_dict()["configs"]
    )
    for token in (
        "요청 계약월은 **2025-10 ~ 2025-11**",
        "서로 다른 시군구 코드(`lawd_code`)는 **2개**",
        "거래 행 샘플",
        "data.take(3)",
        "## 파일 구성",
        "일일 수집 계획",
        "`coverage.not_collected`",
    ):
        assert token in enhanced


@pytest.mark.parametrize(
    "repo_id, expected",
    [
        ("kapanet-dev/kapa-market-data", "kapanet-dev/kapa-market-data"),
        (None, "OWNER/DATASET"),
        ('bad repo/x"y', "OWNER/DATASET"),
    ],
)
def test_dataset_card_uses_public_repo_id_for_load_integrity_and_citation(
    repo_id, expected
):
    card = a._dataset_card(synthetic_card_manifest(), None, market_repo_id=repo_id)
    for text in (
        f'load_dataset("{expected}", split="train", revision="HF_COMMIT_SHA")',
        f'HfApi().dataset_info("{expected}").sha',
        f'api, repo, rev = HfApi(), "{expected}", "HF_COMMIT_SHA"',
        f"(`{expected}`, 비공식)",
        f"https://huggingface.co/datasets/{expected}/tree/HF_COMMIT_SHA",
    ):
        assert text in card
    assert ("예시의 `OWNER/DATASET`을" in card) == (expected == "OWNER/DATASET")
    assert "bad repo" not in card
    assert ("부산 해운대구" in card) == (expected == "kapanet-dev/kapa-market-data")


def test_national_guidance_is_specific_to_the_market_publisher():
    for owner in ("pacappkor", "kapanet-dev", "other"):
        card = a._dataset_card(
            synthetic_card_manifest(), None, market_repo_id=f"{owner}/kapa-market-data"
        )
        assert ("전국의 아파트 거래" in card) == (owner != "other")
        split = a._dataset_card(
            synthetic_card_manifest(),
            None,
            market_repo_id=f"{owner}/kapa-market-data",
            edition=4,
        )
        assert ("전국은 수집 목표" in split) == (owner != "other")
        assert ("부산 해운대구" in split) == (owner != "other")


@pytest.mark.parametrize(
    "reviewed_at",
    [
        None,
        "2026-2-01",
        "2026-02-30",
        "20260201",
        "2026-02-01T09:00:00+09:00",
        {"date": "2026-02-01"},
    ],
)
def test_dataset_card_omits_free_text_and_invalid_review_dates(reviewed_at):
    manifest = synthetic_card_manifest()
    evidence = manifest["quality"]["terms_evidence"][a.SERVICES[0]]
    url = "https://example.invalid/demo-owner/private-repo"
    email = "person@example.invalid"
    evidence.update(
        terms_basis=f"Reviewed; evidence {url}; {email}; reviewed_at=2026-03-15",
        reviewed_at=reviewed_at,
    )
    card = a._dataset_card(manifest, None)
    assert card.count("검토일 미기록") == 2
    assert "검토일:" not in card
    for private_detail in (url, email, "Reviewed; evidence", "2026-03-15"):
        assert private_detail not in card


@pytest.mark.parametrize("visibility", ["public", "private"])
def test_single_release_card_describes_location_detail(visibility):
    settings = SimpleNamespace(hf_visibilities={"market": visibility})
    manifest = synthetic_card_manifest()
    meta = {
        "services": a.SERVICES,
        "lawd_code": "11110",
        "deal_ymd": "202510",
        "completed": {
            s: {"rows": 0, "fetched_at": NOW.isoformat()} for s in a.SERVICES
        },
    }
    card = a.p.dataset_card(settings, meta, manifest)
    assert "동/호는 미공개" not in card
    for text in (
        "지번·단지명·층",
        "`extra`",
        "건물 동",
        "도로명·건물번호",
        "익명성을 보장하지",
    ):
        assert text in card


def test_multi_pair_build(setup, monkeypatch):
    scanned_cards = []
    scan = a.scan_secret_payload

    def record_scan(payload, name, secrets):
        scan(payload, name, secrets)
        if name == "README.md":
            scanned_cards.append(payload)

    monkeypatch.setattr(a, "scan_secret_payload", record_scan)
    with client() as http:
        result = a.collect_batch(setup, job_id="batch", client=http, clock=lambda: NOW)
    assert result["state"] == "validated", result
    assert result["pairs"] == 2
    snapshot = setup.snapshots_dir / "batch"
    card = (snapshot / "README.md").read_bytes()
    assert scanned_cards == [card]
    manifest = a.p._read_manifest(setup.manifests_dir / "batch.json")
    assert {
        "path": "README.md",
        "sha256": hashlib.sha256(card).hexdigest(),
        "rows": 0,
    } in manifest["files"]
    assert not (snapshot / "quality" / "summary.json").exists()
    with StateStore(setup.state_db) as store:
        assert store._connection.execute("PRAGMA user_version").fetchone()[0] == 4
        assert (
            store._connection.execute(
                "SELECT count(*) FROM attempts WHERE state='complete'"
            ).fetchone()[0]
            == 4
        )
        assert store.reserved_requests(a.SERVICES[0], "2026-11-12") == 6
        observations = [
            json.loads(row[0])
            for row in store._connection.execute("SELECT data FROM observations")
        ]
        assert observations
        assert all(
            datetime.fromisoformat(obs["started_at"]) == NOW
            and datetime.fromisoformat(obs["fetched_at"]) == NOW
            for obs in observations
        )
    assert (
        json.loads(setup.active_manifest.read_text(encoding="utf-8"))["release_id"]
        == "A"
    )
    assert (
        a.collect_batch(setup, job_id="batch", client=None, clock=lambda: NOW)["state"]
        == "validated"
    )


def test_terms_contact_does_not_block_build_or_publication_spool(setup):
    from kapa_runtime.releases.batch import _snapshot_payloads
    from kapa_runtime.releases.hf import _HubWriter
    from kapa_runtime.releases.manifest import dumps_manifest
    from kapa_runtime.releases.spool import Spool, inventory_digest

    settings = replace(
        setup,
        hf_namespace="demo-owner",
        hf_repos={"market": "demo-market"},
        hf_visibilities={"market": "public"},
    )
    path = settings.data_root / "operator-policy.json"
    policy = json.loads(path.read_text(encoding="utf-8"))
    email = "person@example.invalid"
    basis = f"Reviewed; internal contact {email}"
    policy["services"][a.SERVICES[0]]["terms_basis"] = basis
    path.write_text(json.dumps(policy))
    with client() as http:
        result = a.collect_batch(
            settings, job_id="contact-terms", client=http, clock=lambda: NOW
        )
    assert result["state"] == "validated", result
    manifest = a.p._read_manifest(settings.manifests_dir / "contact-terms.json")
    terms = manifest["quality"]["terms_evidence"]
    assert terms == a._terms(policy)
    assert terms[a.SERVICES[0]]["terms_basis"] == basis

    # Exercise the local publication handoff and scans without running a Hub operation.
    snapshot = settings.snapshots_dir / "contact-terms"
    payloads = _snapshot_payloads(manifest, snapshot)
    payloads["manifests/release.json"] = dumps_manifest(manifest).encode("utf-8")
    writer = _HubWriter(
        object(),
        "demo-owner",
        "demo-market",
        role="market",
        expected_visibility="public",
        terms_evidence=terms,
        secret_values=lambda: [Secret("test-only-secret")],
    )
    spool = Spool(settings.data_root / "spool")
    entries = spool.freeze(payloads)
    replayed = spool.replay(entries, inventory_digest(entries), writer)
    assert replayed == payloads
    card = replayed["README.md"].decode("utf-8")
    assert email not in card
    assert (
        "[demo-owner/demo-market](https://huggingface.co/datasets/demo-owner/demo-market)"
        in card
    )
    assert (
        'load_dataset("demo-owner/demo-market", split="train", revision="HF_COMMIT_SHA")'
        in card
    )
    assert "OWNER/DATASET" not in card
    assert card.count("검토일 미기록") == 2

    enhanced = a._dataset_card(
        manifest, None, market_repo_id="demo-owner/demo-market", edition=2
    )
    assert "이 판의 선택 거래 행은 0개입니다" in enhanced
    assert "load_dataset(" not in enhanced
    parquet_paths = sorted(path for path in payloads if path.endswith(".parquet"))
    assert DatasetCard(enhanced).data.to_dict()["configs"] == [
        {
            "config_name": "default",
            "data_files": [{"split": "train", "path": parquet_paths}],
        }
    ]


def test_card_v4_inline_and_shard_preserve_all_selected_files():
    manifest, payload = shard_fixture()
    extra = partitions("A", "11140", zero=True)
    keys = [{k: p[k] for k in ("lawd_code", "deal_ymd", "service_id")} for p in extra]
    manifest.update(
        selected_partitions=extra, coverage=coverage_for_partitions(extra, keys)
    )
    manifest["batch_scope"]["declared_pairs"].append(
        dict(lawd_code="11140", deal_ymd="202510")
    )
    path = manifest["coverage_shards"][0]["path"]
    card = a._dataset_card(manifest, {path: payload}.__getitem__, edition=4)
    configs = DatasetCard(card).data.to_dict()["configs"]
    assert [c["config_name"] for c in configs] == ["sale", "rent"]
    for config in configs:
        kind = config["config_name"]
        assert config["data_files"][0]["path"] == sorted(
            f["path"]
            for p in extra + json.loads(payload)["selected_partitions"]
            if p["service_id"] == f"molit-apartment-{kind}"
            for f in p["files"]
        )
    with pytest.raises(ValueError, match="Shard digest mismatch"):
        a._dataset_card(manifest, lambda _: payload + b" ", edition=4)


@pytest.mark.parametrize("damage", ["service", "duplicate", "rows"])
def test_card_v4_rejects_wrong_selection(damage):
    manifest = root()
    part = manifest["selected_partitions"][0]
    ref = part["files"][0]
    if damage == "service":
        ref["path"] = ref["path"].replace(
            "transaction_type=rent", "transaction_type=sale"
        )
    elif damage == "duplicate":
        part["files"].append(dict(ref, rows=0))
    else:
        ref["rows"] += 1
    with pytest.raises(ValueError):
        a._dataset_card(manifest, None, edition=4)


def test_dry_run_and_lock(setup, monkeypatch):
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *_: pytest.fail("credentials accessed")
    )
    result = a.collect_batch(setup, dry_run=True, clock=lambda: NOW)
    assert result["reservations_per_service"] == 6
    parent = json.loads(setup.active_manifest.read_text(encoding="utf-8"))
    assert result["active_parent"] == {
        "release_id": "A",
        "digest": manifest_digest(parent),
    }
    with StateStore(setup.state_db):
        with pytest.raises(RuntimeError, match="lock"):
            a.plan(setup, clock=lambda: NOW)
    with StateStore(setup.state_db) as store:
        assert store.reserved_requests(a.SERVICES[0], "2026-11-12") == 0


@pytest.mark.parametrize(
    "body,code",
    [
        (
            b"<response><header><resultCode>30</resultCode></header></response>",
            "auth_blocked",
        ),
        (b"<wrong/>", "schema_blocked"),
    ],
)
def test_permanent_stop(setup, body, code):
    calls = []

    def respond(request):
        calls.append(1)
        return httpx.Response(200, content=body)

    with client(respond) as http:
        result = a.collect_batch(setup, job_id="bad", client=http, clock=lambda: NOW)
    assert result["error_code"] == code
    assert len(calls) == 1
    with pytest.raises(a.p.PipelineError, match="operator_intervention"):
        a.collect_batch(setup, job_id="tomorrow", clock=lambda: NOW)


def test_crash_resume_reuses_sibling(setup):
    calls = []

    def crash(request):
        calls.append(1)
        if len(calls) == 2:
            raise KeyboardInterrupt()
        return httpx.Response(200, content=ZERO)

    with client(crash) as http, pytest.raises(KeyboardInterrupt):
        a.collect_batch(setup, job_id="resume", client=http, clock=lambda: NOW)
    resumed = []
    with client(
        lambda request: (resumed.append(1), httpx.Response(200, content=ZERO))[1]
    ) as http:
        result = a.collect_batch(setup, job_id="resume", client=http, clock=lambda: NOW)
    assert result["state"] == "validated", result
    assert len(resumed) == 3
    with StateStore(setup.state_db) as store:
        assert (
            store._connection.execute(
                "SELECT count(*) FROM attempts WHERE state='interrupted'"
            ).fetchone()[0]
            == 1
        )


@pytest.mark.parametrize("cap, ticks", [(None, [0, 9, 10]), (1, [0, 1, 2])])
def test_pair_slice_resumes_before_next_reservation(setup, cap, ticks):
    calls = []

    def respond(request):
        calls.append(request.url.params["LAWD_CD"])
        return httpx.Response(200, content=ZERO)

    with client(respond) as http:

        def run(gate):
            return a.collect_batch(
                setup,
                job_id="slice",
                client=http,
                clock=lambda: NOW,
                can_start_pair=gate,
            )

        gate = daily._pair_gate(10, cap, iter(ticks).__next__)
        assert run(gate) == {
            "state": "paused",
            "error_code": "pair_slice_pause",
            "completed_pairs": 1,
        }
        with StateStore(setup.state_db) as store:
            assert all(
                store.reserved_requests(s, "2026-11-12") == 3 for s in a.SERVICES
            )
        assert len(calls) == 2
        assert run(daily._pair_gate(10, cap, lambda: 20))["state"] == "validated"
        assert len(calls) == 4
        assert calls[0] != calls[2]


def test_multiple_pairs_within_window(setup):
    with client() as http:
        gate = daily._pair_gate(10, None, iter([5, 6, 14]).__next__)
        result = a.collect_batch(
            setup, job_id="window", client=http, clock=lambda: NOW, can_start_pair=gate
        )
    assert result["state"] == "validated"
    with StateStore(setup.state_db) as store:
        assert all(store.reserved_requests(s, "2026-11-12") == 6 for s in a.SERVICES)


def test_quota_mid_job(setup):
    with StateStore(setup.state_db) as store:
        for service in a.SERVICES:
            store.record_run(
                service,
                service_id=service,
                quota_day="2026-11-12",
                reserved_requests=8997,
            )
    with client() as http:
        result = a.collect_batch(setup, job_id="quota", client=http, clock=lambda: NOW)
    assert result == {
        "state": "paused",
        "error_code": "quota_pause",
        "completed_pairs": 1,
    }
    with StateStore(setup.state_db) as store:
        assert all(store.reserved_requests(s, "2026-11-12") == 9000 for s in a.SERVICES)


def test_midnight_reserves_remaining_services(setup):
    current = [NOW]

    def respond(request):
        current[0] = datetime.fromisoformat("2026-11-13T00:00:01+09:00")
        return httpx.Response(200, content=ZERO)

    with client(respond) as http:
        assert (
            a.collect_batch(
                setup, job_id="midnight", client=http, clock=lambda: current[0]
            )["state"]
            == "validated"
        )
    with StateStore(setup.state_db) as store:
        for service in a.SERVICES:
            assert store.reserved_requests(service, "2026-11-12") == 3
        # The first pair's sale finished on 11-12, so the rollover reserves
        # only its rent again; the second pair reserves both on 11-13.
        assert store.reserved_requests(a.SERVICES[0], "2026-11-13") == 3
        assert store.reserved_requests(a.SERVICES[1], "2026-11-13") == 6


def _two_page_rent(setup):
    path = setup.data_root / "operator-policy.json"
    policy = json.loads(path.read_text(encoding="utf-8"))
    policy["services"]["molit-apartment-rent"]["max_requests"] = 6
    path.write_text(json.dumps(policy))
    item = b"<item><dealYear>2026</dealYear><dealMonth>11</dealMonth><dealDay>1</dealDay></item>"

    def respond(request):
        if "Rent" not in request.url.path:
            return httpx.Response(200, content=ZERO)
        page = int(request.url.params["pageNo"])
        payload = ZERO.replace(
            b"<items/>", b"<items>" + item * (1000 if page == 1 else 1) + b"</items>"
        )
        payload = payload.replace(
            b"<totalCount>0</totalCount>", b"<totalCount>1001</totalCount>"
        )
        payload = payload.replace(
            b"<pageNo>1</pageNo>", f"<pageNo>{page}</pageNo>".encode()
        )
        return httpx.Response(200, content=payload)

    return respond


def _pair_ledger(store, code="11110"):
    rows = [
        json.loads(v[0])
        for v in store._connection.execute("SELECT data FROM runs ORDER BY rowid")
    ]
    return [
        (
            r["service_id"],
            r["quota_day"],
            r["reserved_requests"],
            r.get("consumed_requests"),
        )
        for r in rows
        if "reserved_requests" in r and r.get("lawd_code") == code
    ]


def _final_rows(setup, job):
    manifest = a.p._read_manifest(setup.manifests_dir / (job + ".json"))
    parts = resolve_snapshot(
        manifest, lambda name: (setup.snapshots_dir / job / name).read_bytes()
    )["selected_partitions"]
    # The cumulative snapshot also selects the parent's 202510 partitions.
    return sorted(
        (v["lawd_code"], v["deal_ymd"], v["service_id"], v["rows"])
        for v in parts
        if v["deal_ymd"] == "202611"
    )


def test_kill_mid_service_resume_reuses_reservation(setup):
    respond = _two_page_rent(setup)
    calls = []

    def crash(request):
        calls.append(request)
        if "Rent" in request.url.path and request.url.params["pageNo"] == "2":
            raise KeyboardInterrupt()  # Hard kill after page 1 of the rent attempt.
        return respond(request)

    with client(crash) as http, pytest.raises(KeyboardInterrupt):
        a.collect_batch(setup, job_id="kill", client=http, clock=lambda: NOW)
    sale, rent = a.SERVICES
    with StateStore(setup.state_db) as store:
        # Counted before each request, including the one the kill interrupted.
        assert _pair_ledger(store) == [
            (sale, "2026-11-12", 3, 1),
            (rent, "2026-11-12", 6, 2),
        ]
    resumed = []
    with client(lambda request: (resumed.append(request), respond(request))[1]) as http:
        result = a.collect_batch(setup, job_id="kill", client=http, clock=lambda: NOW)
    assert result["state"] == "validated", result
    # No sale re-fetch; rent restarts at page 1 (no cross-process page checkpoint).
    assert [
        (("Rent" in r.url.path), r.url.params["pageNo"], r.url.params["LAWD_CD"])
        for r in resumed
    ] == [
        (True, "1", "11110"),
        (True, "2", "11110"),
        (False, "1", "11140"),
        (True, "1", "11140"),
        (True, "2", "11140"),
    ]
    with StateStore(setup.state_db) as store:
        # Only the 2 requests the interrupted attempt used are topped up (new
        # counts go to the newest row; only the sums matter); the completed
        # sale service is not reserved again.
        assert _pair_ledger(store) == [
            (sale, "2026-11-12", 3, 1),
            (rent, "2026-11-12", 6, 2),
            (rent, "2026-11-12", 2, 2),
        ]
        assert _pair_ledger(store, "11140") == [
            (sale, "2026-11-12", 3, 1),
            (rent, "2026-11-12", 6, 2),
        ]
        assert store.reserved_requests(sale, "2026-11-12") == 6
        assert store.reserved_requests(rent, "2026-11-12") == 14
        sent = calls + resumed
        for service, word in ((sale, "Trade"), (rent, "Rent")):
            consumed = sum(
                v[3]
                for code in ("11110", "11140")
                for v in _pair_ledger(store, code)
                if v[0] == service
            )
            assert consumed == sum(word in r.url.path for r in sent)
        assert (
            store._connection.execute(
                "SELECT count(*) FROM attempts WHERE state='interrupted'"
            ).fetchone()[0]
            == 1
        )
    assert _final_rows(setup, "kill") == [
        ("11110", "202611", rent, 1001),
        ("11110", "202611", sale, 0),
        ("11140", "202611", rent, 1001),
        ("11140", "202611", sale, 0),
    ]


def test_uninterrupted_two_page_rent_rows_match(setup):
    with client(_two_page_rent(setup)) as http:
        assert (
            a.collect_batch(setup, job_id="whole", client=http, clock=lambda: NOW)[
                "state"
            ]
            == "validated"
        )
    sale, rent = a.SERVICES
    assert _final_rows(setup, "whole") == [
        ("11110", "202611", rent, 1001),
        ("11110", "202611", sale, 0),
        ("11140", "202611", rent, 1001),
        ("11140", "202611", sale, 0),
    ]


def test_kill_between_services_resume_reserves_nothing(setup, monkeypatch):
    loads = []

    def load_secret(*args):
        loads.append(1)
        if len(loads) == 2:
            raise KeyboardInterrupt()  # After sale completed, before any rent request.
        return Secret("test-only-secret")

    monkeypatch.setattr(a.p, "load_secret", load_secret)
    with client() as http, pytest.raises(KeyboardInterrupt):
        a.collect_batch(setup, job_id="between", client=http, clock=lambda: NOW)
    with client() as http:
        assert (
            a.collect_batch(setup, job_id="between", client=http, clock=lambda: NOW)[
                "state"
            ]
            == "validated"
        )
    sale, rent = a.SERVICES
    with StateStore(setup.state_db) as store:
        assert _pair_ledger(store) == [
            (sale, "2026-11-12", 3, 1),
            (rent, "2026-11-12", 3, 1),
        ]
        assert all(store.reserved_requests(s, "2026-11-12") == 6 for s in a.SERVICES)


def test_resume_next_day_reserves_only_remaining_service(setup):
    respond = _two_page_rent(setup)

    def crash(request):
        if "Rent" in request.url.path:
            raise KeyboardInterrupt()
        return respond(request)

    with client(crash) as http, pytest.raises(KeyboardInterrupt):
        a.collect_batch(setup, job_id="nextday", client=http, clock=lambda: NOW)
    tomorrow = datetime.fromisoformat("2026-11-13T09:00:00+09:00")
    with client(respond) as http:
        assert (
            a.collect_batch(
                setup, job_id="nextday", client=http, clock=lambda: tomorrow
            )["state"]
            == "validated"
        )
    sale, rent = a.SERVICES
    with StateStore(setup.state_db) as store:
        # Yesterday's headroom is not today's quota: a full rent attempt is
        # reserved on 11-13, and the completed sale is not.
        assert _pair_ledger(store) == [
            (sale, "2026-11-12", 3, 1),
            (rent, "2026-11-12", 6, 1),
            (rent, "2026-11-13", 6, 2),
        ]


def test_headroom_treats_uncounted_rows_as_spent():
    assert a._headroom([("a", {"reserved_requests": 150})]) == 0
    assert (
        a._headroom(
            [
                ("a", {"reserved_requests": 150}),
                ("b", {"reserved_requests": 6, "consumed_requests": 2}),
            ]
        )
        == 4
    )


def test_batch_byte_cap(setup, monkeypatch):
    monkeypatch.setattr(a, "MAX_BATCH_BYTES", 1)
    with client() as http:
        result = a.collect_batch(setup, job_id="cap", client=http, clock=lambda: NOW)
    assert result["error_code"] == "batch_cap_exceeded"
    assert not (setup.manifests_dir / "cap.json").exists()


def test_city_exclusion_and_default_ledger(tmp_path):
    excluded, binding = a.lawd_reference()
    all_codes, other = a.lawd_reference(False)
    codes = {v["code"] for v in excluded}
    assert "41110" not in codes and {"41111", "41113"} <= codes
    assert "36110" in codes
    assert len(excluded) < len(all_codes) and binding == other
    with StateStore(tmp_path / "db") as store:
        assert store._connection.execute("PRAGMA user_version").fetchone()[0] == 2
        store.migrate_jobs()
    with StateStore(tmp_path / "db") as store:
        assert store._connection.execute("PRAGMA user_version").fetchone()[0] == 4


def test_quota_response_no_retry(setup):
    calls = []
    with client(lambda request: (calls.append(1), httpx.Response(429))[1]) as http:
        result = a.collect_batch(setup, job_id="rate", client=http, clock=lambda: NOW)
    assert result["state"] == "paused"
    assert len(calls) == 1


def test_reused_sibling_corruption_stops(setup):
    count = [0]

    def respond(request):
        count[0] += 1
        if count[0] == 2:
            raise KeyboardInterrupt()
        return httpx.Response(200, content=ZERO)

    with client(respond) as http, pytest.raises(KeyboardInterrupt):
        a.collect_batch(setup, job_id="corrupt", client=http, clock=lambda: NOW)
    file = next((setup.data_root / "accumulation").rglob("*.parquet"))
    file.write_bytes(b"broken")
    with client(lambda _: pytest.fail("network after corruption")) as http:
        result = a.collect_batch(
            setup, job_id="corrupt", client=http, clock=lambda: NOW
        )
    assert result["state"] == "blocked"


def test_partial_never_completes(setup):
    # A single full page promises a second page beyond the three-request cap.
    item = b"<item><dealYear>2026</dealYear><dealMonth>11</dealMonth><dealDay>1</dealDay></item>"
    payload = ZERO.replace(b"<items/>", b"<items>" + item * 1000 + b"</items>").replace(
        b"<totalCount>0</totalCount>", b"<totalCount>1001</totalCount>"
    )
    with client(lambda _: httpx.Response(200, content=payload)) as http:
        result = a.collect_batch(
            setup, job_id="partial", client=http, clock=lambda: NOW
        )
    assert result["error_code"] == "partition_blocked"
    with StateStore(setup.state_db) as store:
        assert (
            store._connection.execute(
                "SELECT count(*) FROM attempts WHERE state='partial'"
            ).fetchone()[0]
            == 1
        )
        assert (
            store._connection.execute(
                "SELECT count(*) FROM work_items WHERE state='complete'"
            ).fetchone()[0]
            == 0
        )


def test_quota_pair_atomic_and_no_stale_steal(tmp_path):
    path = tmp_path / "ledger"
    with StateStore(path) as store:
        store.record_run(
            "rent-full",
            service_id=a.SERVICES[1],
            quota_day="2026-11-12",
            reserved_requests=9000,
        )
        with pytest.raises(a.p.PipelineError, match="quota_pause"):
            a._reserve(store, "j", "11110", "202611", 150, "2026-11-12")
        assert store.reserved_requests(a.SERVICES[0], "2026-11-12") == 0
    path.with_name("ledger.lock").write_text("99999999")
    with pytest.raises(RuntimeError, match="lock"):
        StateStore(path)
    assert path.with_name("ledger.lock").exists()


def test_smoke_gate_and_plan_no_credential(setup, monkeypatch):
    policy = setup.data_root / "operator-policy.json"
    value = json.loads(policy.read_text(encoding="utf-8"))
    value.pop("accumulation_smoke_verified")
    policy.write_text(json.dumps(value))
    monkeypatch.setattr(a.p, "_loaded_secrets", lambda *_: pytest.fail("secret read"))
    with pytest.raises(a.p.PipelineError, match="operator_smoke_required"):
        a.collect_batch(setup, job_id="gate")
    assert a.collect_batch(setup, dry_run=True, clock=lambda: NOW)["state"] == "planned"


@pytest.mark.parametrize("job", ["test-only-secret", "prefix-test-only-secret"])
def test_job_identifier_secret_refused_before_persistence(setup, job):
    before = setup.state_db.read_bytes()
    with client(lambda _: pytest.fail("network before identifier validation")) as http:
        with pytest.raises(a.p.PipelineError) as error:
            a.collect_batch(setup, job_id=job, client=http, clock=lambda: NOW)
    assert str(error.value) == "identifier_scan_failed"
    assert setup.state_db.read_bytes() == before
    assert not (setup.data_root / "accumulation").exists()
    assert not (setup.snapshots_dir / job).exists()
    assert not (setup.manifests_dir / (job + ".json")).exists()


@pytest.mark.parametrize("service", a.SERVICES)
@pytest.mark.parametrize("budget", [None, True, "3", 3.0, 0, 2, 4, 151, 153])
def test_invalid_or_missing_pair_budget(setup, service, budget):
    path = setup.data_root / "operator-policy.json"
    policy = json.loads(path.read_text(encoding="utf-8"))
    if budget is None:
        policy["services"][service].pop("max_requests")
    else:
        policy["services"][service]["max_requests"] = budget
    path.write_text(json.dumps(policy))
    with client(lambda _: pytest.fail("network before budget validation")) as http:
        with pytest.raises(a.p.PipelineError, match="invalid_pair_budget"):
            a.collect_batch(setup, job_id="budget", client=http, clock=lambda: NOW)
    with StateStore(setup.state_db) as store:
        assert (
            store._connection.execute(
                "SELECT count(*) FROM collection_jobs"
            ).fetchone()[0]
            == 0
        )
        assert store._connection.execute("SELECT count(*) FROM runs").fetchone()[0] == 0


@pytest.mark.parametrize("service", a.SERVICES)
@pytest.mark.parametrize(
    "basis", [None, "", " \t\n", True, 1, ["review"], {"review": True}, "x" * 4097]
)
def test_invalid_terms_before_collection(setup, service, basis):
    path = setup.data_root / "operator-policy.json"
    policy = json.loads(path.read_text(encoding="utf-8"))
    policy["services"][service]["terms_basis"] = basis
    path.write_text(json.dumps(policy))
    before = setup.state_db.read_bytes()
    with client(lambda _: pytest.fail("network before terms validation")) as http:
        with pytest.raises(a.p.PipelineError, match="build_evidence_required"):
            a.collect_batch(setup, job_id="terms", client=http, clock=lambda: NOW)
    assert setup.state_db.read_bytes() == before


@pytest.mark.parametrize(
    "state,expected",
    [
        ("validated", 0),
        ("empty", 0),
        ("paused", 3),
        ("blocked", 1),
        ("running", 1),
        ("built", 1),
        ("planned", 1),
        ("partial", 1),
        ("failed", 1),
        ("quarantined", 1),
        ("unknown", 1),
        (None, 1),
    ],
)
def test_collect_batch_cli_exit_states(setup, monkeypatch, capsys, state, expected):
    from kapa_runtime import cli

    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda path: setup)
    monkeypatch.setattr(a, "collect_batch", lambda *args, **kwargs: {"state": state})
    assert (
        cli.main(["collect-batch", "--job-id", "job", "--config", "unused.json"])
        == expected
    )
    assert json.loads(capsys.readouterr().out)["state"] == state


def test_pair_cap():
    with pytest.raises(ValueError, match="60"):
        Budget(batch_cap=61)
    daily = plan_day(["11110", "11140"], today=NOW, coverage={})
    assert len(daily.items) <= 60


def test_secret_scan_failure_blocks(setup, monkeypatch):
    def refuse(*args):
        raise ValueError("synthetic private content must never be logged")

    monkeypatch.setattr(a, "scan_secret_payload", refuse)
    with client() as http:
        result = a.collect_batch(setup, job_id="scan", client=http, clock=lambda: NOW)
    assert result["state"] == "blocked"
    assert "synthetic" not in json.dumps(result)


def test_opt_in_cli_dry_run(setup, monkeypatch, capsys):
    from kapa_runtime import cli

    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda path: setup)
    monkeypatch.setattr(cli, "diagnose", lambda *_: {"status": "missing"})
    monkeypatch.setattr(
        cli, "load_secret", lambda *_: pytest.fail("unavailable credential loaded")
    )
    monkeypatch.setattr(
        a,
        "plan",
        lambda settings, **kwargs: {"state": "planned", "reservations_per_service": 6},
    )
    assert cli.main(["plan", "--config", "unused.json"]) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "planned"
    assert (
        cli.main(
            ["collect-batch", "--job-id", "dry", "--dry-run", "--config", "unused.json"]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["reservations_per_service"] == 6


@pytest.mark.parametrize(
    "command,args,state",
    [
        ("plan", [], "planned"),
        ("collect-batch", ["--job-id", "job"], "validated"),
    ],
)
def test_cli_redacts_accumulation_output(
    setup, monkeypatch, capsys, command, args, state
):
    from kapa_runtime import cli

    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda path: setup)
    value = "TESTKEY-not-real"

    def diagnostic(alias, settings):
        if alias == "rone":
            raise OSError("synthetic diagnostic error")
        return {"status": "ok" if alias == "data_go_kr" else "missing"}

    def load(alias, settings):
        assert alias == "data_go_kr"
        return Secret(value)

    monkeypatch.setattr(cli, "diagnose", diagnostic)
    monkeypatch.setattr(cli, "load_secret", load)
    monkeypatch.setattr(
        a,
        command.replace("-", "_"),
        lambda *args, **kwargs: {"state": state, "detail": value},
    )
    assert cli.main([command, *args, "--config", "unused.json"]) == 0
    assert json.loads(capsys.readouterr().out) == {"state": state, "detail": "***"}


def test_snapshot_record_retry_and_conflict(tmp_path):
    import copy

    manifest = root()
    with StateStore(tmp_path / "db") as store:
        store.record_snapshot(manifest)
        store.record_snapshot(manifest)
        changed = copy.deepcopy(manifest)
        changed["selected_partitions"][0]["run_id"] = "different"
        with pytest.raises(ValueError, match="conflict"):
            store.record_snapshot(changed)


def test_crash_after_snapshot_record_rebuilds_without_requests(setup, monkeypatch):
    original = a.materialize
    monkeypatch.setattr(
        a,
        "materialize",
        lambda *args, **kwargs: (_ for _ in ()).throw(KeyboardInterrupt()),
    )
    with client() as http, pytest.raises(KeyboardInterrupt):
        a.collect_batch(setup, job_id="freeze", client=http, clock=lambda: NOW)
    monkeypatch.setattr(a, "materialize", original)
    with client(lambda _: pytest.fail("completed pair recollected")) as http:
        result = a.collect_batch(setup, job_id="freeze", client=http, clock=lambda: NOW)
    assert result["state"] == "validated", result


def test_different_policy_cannot_resume(setup):
    with (
        client(lambda _: (_ for _ in ()).throw(KeyboardInterrupt())) as http,
        pytest.raises(KeyboardInterrupt),
    ):
        a.collect_batch(setup, job_id="bound", client=http, clock=lambda: NOW)
    policy = setup.data_root / "operator-policy.json"
    value = json.loads(policy.read_text(encoding="utf-8"))
    value["services"][a.SERVICES[0]]["max_requests"] = 6
    policy.write_text(json.dumps(value))
    with pytest.raises(a.p.PipelineError, match="job_binding_changed"):
        a.collect_batch(setup, job_id="bound", clock=lambda: NOW)


def _pause_job(setup, job):
    with (
        client(lambda _: (_ for _ in ()).throw(KeyboardInterrupt())) as http,
        pytest.raises(KeyboardInterrupt),
    ):
        a.collect_batch(setup, job_id=job, client=http, clock=lambda: NOW)


def _edit_policy(setup, change):
    path = setup.data_root / "operator-policy.json"
    value = json.loads(path.read_text(encoding="utf-8"))
    change(value)
    path.write_text(json.dumps(value))
    return value


def test_fixture_evidence_update_does_not_change_job_binding(setup):
    _pause_job(setup, "evidence")
    _edit_policy(
        setup,
        lambda v: v["fixture_evidence"].update(basis="retest after evidence update"),
    )
    with client() as http:
        result = a.collect_batch(
            setup, job_id="evidence", client=http, clock=lambda: NOW
        )
    assert result["state"] == "validated", result


def test_service_limit_change_still_changes_job_binding(setup):
    _pause_job(setup, "limit")
    _edit_policy(setup, lambda v: v["services"][a.SERVICES[0]].update(max_requests=6))
    _edit_policy(
        setup, lambda v: v["fixture_evidence"].update(github_revision="c" * 40)
    )
    with pytest.raises(a.p.PipelineError, match="job_binding_changed"):
        a.collect_batch(setup, job_id="limit", clock=lambda: NOW)


def test_legacy_full_policy_digest_job_resumes(setup):
    _pause_job(setup, "legacy")
    policy = json.loads(
        (setup.data_root / "operator-policy.json").read_text(encoding="utf-8")
    )
    assert a.binding_policy_digest(policy) != a.digest(policy)
    with StateStore(setup.state_db) as store:
        con = store._connection
        data = json.loads(
            con.execute(
                "SELECT data FROM collection_jobs WHERE job_id='legacy'"
            ).fetchone()[0]
        )
        assert data["policy_digest"] == a.binding_policy_digest(policy)
        data["policy_digest"] = a.digest(policy)
        con.execute(
            "UPDATE collection_jobs SET data=? WHERE job_id='legacy'",
            (json.dumps(data, sort_keys=True),),
        )
    with client() as http:
        result = a.collect_batch(setup, job_id="legacy", client=http, clock=lambda: NOW)
    assert result["state"] == "validated", result
    manifest = json.loads(
        (setup.manifests_dir / "legacy.json").read_text(encoding="utf-8")
    )
    assert manifest["quality"]["policy_digest"] == a.digest(policy)


def test_new_job_manifest_records_binding_policy_digest(setup):
    with client() as http:
        result = a.collect_batch(setup, job_id="fresh", client=http, clock=lambda: NOW)
    assert result["state"] == "validated", result
    policy = json.loads(
        (setup.data_root / "operator-policy.json").read_text(encoding="utf-8")
    )
    manifest = json.loads(
        (setup.manifests_dir / "fresh.json").read_text(encoding="utf-8")
    )
    assert manifest["quality"]["policy_digest"] == a.binding_policy_digest(policy)


def test_unknown_provider_field_stops_as_schema_drift(setup):
    item = (
        b"<item><dealYear>2026</dealYear><dealMonth>11</dealMonth><dealDay>1</dealDay>"
        b"<futureProviderField>unexpected</futureProviderField></item>"
    )
    payload = ZERO.replace(b"<items/>", b"<items>" + item + b"</items>").replace(
        b"<totalCount>0</totalCount>", b"<totalCount>1</totalCount>"
    )
    with client(lambda _: httpx.Response(200, content=payload)) as http:
        result = a.collect_batch(setup, job_id="drift", client=http, clock=lambda: NOW)
    assert result["state"] == "blocked"
    assert result["error_code"] == "schema_blocked"


@pytest.mark.parametrize(
    "where", ["active", "release", "snapshot_ledger", "manifest", "snapshot", "staging"]
)
def test_job_collision_before_requests(setup, where):
    job = "A" if where == "active" else "occupied"
    if where in ("manifest", "snapshot", "staging"):
        directory = {
            "manifest": setup.manifests_dir,
            "snapshot": setup.snapshots_dir,
            "staging": setup.staging_dir,
        }[where]
        directory.mkdir(parents=True, exist_ok=True)
        (directory / (job + ".json" if where == "manifest" else job)).touch()
    with StateStore(setup.state_db) as store:
        store.migrate_jobs()
        if where == "release":
            store._connection.execute(
                "INSERT INTO releases VALUES (?,?,?,?)",
                (job, "failed", "[]", NOW.isoformat()),
            )
        if where == "snapshot_ledger":
            store._connection.execute(
                "INSERT INTO snapshot_parents VALUES (?,?,?)", (job, "A", "a" * 64)
            )
    with client(lambda _: pytest.fail("adapter called")) as http:
        with pytest.raises(a.p.PipelineError, match="job_id_collision"):
            a.collect_batch(setup, job_id=job, client=http, clock=lambda: NOW)
    with StateStore(setup.state_db) as store:
        assert (
            store._connection.execute(
                "SELECT count(*) FROM collection_jobs"
            ).fetchone()[0]
            == 0
        )
        assert store._connection.execute("SELECT count(*) FROM runs").fetchone()[0] == 0


@pytest.mark.parametrize(
    "limit,value",
    [("MAX_SNAPSHOT_ENTRIES", 8), ("MAX_METADATA_BYTES", 4096), ("MAX_SHARDS", 1)],
)
def test_manifest_capacity_before_adapter(setup, monkeypatch, limit, value):
    from kapa_runtime.releases import manifest_v2 as v2

    monkeypatch.setattr(v2, limit, value)
    calls = []
    with client(
        lambda _: (calls.append(1), httpx.Response(200, content=ZERO))[1]
    ) as http:
        with pytest.raises(a.p.PipelineError, match="manifest_capacity_exceeded"):
            a.collect_batch(setup, job_id="capacity", client=http, clock=lambda: NOW)
    assert calls == []
    with StateStore(setup.state_db) as store:
        assert store._connection.execute("SELECT count(*) FROM runs").fetchone()[0] == 0
        assert (
            store._connection.execute(
                "SELECT count(*) FROM collection_jobs"
            ).fetchone()[0]
            == 0
        )


@pytest.mark.parametrize("service", a.SERVICES)
def test_daily_limit_below_attempt_rejected(setup, service):
    path = setup.data_root / "operator-policy.json"
    policy = json.loads(path.read_text(encoding="utf-8"))
    policy["services"][service]["daily_limit"] = 2
    path.write_text(json.dumps(policy))
    with client(lambda _: pytest.fail("adapter called")) as http:
        with pytest.raises(a.p.PipelineError, match="invalid_daily_quota"):
            a.collect_batch(setup, job_id="limit", client=http, clock=lambda: NOW)


@pytest.mark.parametrize("service", a.SERVICES)
def test_zero_capacity_pauses_and_resumes(setup, monkeypatch, service):
    # Restore the real planner (the fixture substitutes a fixed tiny plan).
    monkeypatch.setattr(a, "_plan", REAL_PLAN)
    monkeypatch.setattr(
        a,
        "lawd_reference",
        lambda exclude=True: (
            [
                {
                    "code": "11110",
                    "sido": "서울특별시",
                    "name": "서울특별시 종로구",
                    "active": True,
                }
            ],
            "test-reference",
        ),
    )
    with StateStore(setup.state_db) as store:
        store.record_run(
            "exhausted",
            service_id=service,
            quota_day="2026-11-12",
            reserved_requests=9000,
        )
    with client(lambda _: pytest.fail("adapter called")) as http:
        result = a.collect_batch(setup, job_id="paused", client=http, clock=lambda: NOW)
    assert result == {
        "state": "paused",
        "error_code": "quota_pause",
        "completed_pairs": 0,
    }
    with client() as http:
        result = a.collect_batch(
            setup,
            job_id="paused",
            client=http,
            clock=lambda: datetime.fromisoformat("2026-11-13T12:00:00+09:00"),
        )
    assert result["state"] == "validated", result


def test_no_backlog_is_empty_even_without_quota(setup, monkeypatch):
    monkeypatch.setattr(a, "_plan", REAL_PLAN)
    monkeypatch.setattr(a, "lawd_reference", lambda *_: ([], "empty-reference"))
    with StateStore(setup.state_db) as store:
        for service in a.SERVICES:
            store.record_run(
                service,
                service_id=service,
                quota_day="2026-11-12",
                reserved_requests=9000,
            )
    with client(lambda _: pytest.fail("adapter called")) as http:
        assert a.collect_batch(
            setup, job_id="empty", client=http, clock=lambda: NOW
        ) == {"state": "empty", "pairs": 0}


def test_sharded_parent_materializes_and_retries(setup):
    from kapa_runtime.releases import manifest_v2 as v2

    parent = json.loads(setup.active_manifest.read_text(encoding="utf-8"))
    block = dict(
        schema_version="kapa-runtime-coverage/1",
        license="SPDX-License-Identifier: GPL-3.0-only",
        selected_partitions=parent["selected_partitions"],
        coverage=parent["coverage"],
    )
    payload = json.dumps(block, sort_keys=True).encode()
    sha = hashlib.sha256(payload).hexdigest()
    name = f"manifests/coverage/{sha}.json"
    path = setup.snapshots_dir / "A" / name
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    ref = dict(path=name, sha256=sha, entries=8)
    parent.update(
        selected_partitions=[],
        coverage=v2.coverage_for_partitions([], []),
        coverage_shards=[ref],
    )
    dump_manifest(parent, setup.active_manifest)
    dump_manifest(parent, setup.manifests_dir / "A.json")
    with StateStore(setup.state_db) as store:
        evidence = [
            {
                "state": "published",
                "evidence": {
                    "commit_reread": True,
                    "published_manifest_sha256": manifest_digest(parent),
                },
            }
        ]
        store._connection.execute(
            "UPDATE releases SET guard_evidence=? WHERE release_id=?",
            (json.dumps(evidence), "A"),
        )
    with client() as http:
        result = a.collect_batch(
            setup, job_id="sharded", client=http, clock=lambda: NOW
        )
    assert result["state"] == "validated", result
    manifest = json.loads(
        (setup.manifests_dir / "sharded.json").read_text(encoding="utf-8")
    )
    assert ref in manifest["coverage_shards"]
    assert (setup.snapshots_dir / "sharded" / name).read_bytes() == payload
    from kapa_runtime.releases.manifest import dumps_manifest
    from kapa_runtime.storage.snapshot_query import SnapshotInventory
    from kapa_runtime.storage.query import SnapshotIntegrityError

    budget = len(dumps_manifest(manifest).encode("utf-8")) + sum(
        len((setup.snapshots_dir / "sharded" / r["path"]).read_bytes())
        for r in manifest["coverage_shards"]
    )
    inventory = SnapshotInventory(
        setup.snapshots_dir / "sharded", manifest, metadata_budget=budget
    )
    inventory.verify()
    assert inventory.metadata_bytes == budget
    with pytest.raises(SnapshotIntegrityError):
        SnapshotInventory(
            setup.snapshots_dir / "sharded", manifest, metadata_budget=budget - 1
        )
    with client(lambda _: pytest.fail("built job recollected")) as http:
        assert (
            a.collect_batch(setup, job_id="sharded", client=http, clock=lambda: NOW)[
                "state"
            ]
            == "validated"
        )


def test_asymmetric_allowances_two_page_rent(setup):
    path = setup.data_root / "operator-policy.json"
    policy = json.loads(path.read_text(encoding="utf-8"))
    policy["services"]["molit-apartment-rent"]["max_requests"] = 6
    path.write_text(json.dumps(policy))
    calls = []
    item = b"<item><dealYear>2026</dealYear><dealMonth>11</dealMonth><dealDay>1</dealDay></item>"

    def respond(request):
        calls.append(request)
        if "Rent" not in request.url.path:
            return httpx.Response(200, content=ZERO)
        page = int(request.url.params["pageNo"])
        payload = ZERO.replace(
            b"<items/>", b"<items>" + item * (1000 if page == 1 else 1) + b"</items>"
        )
        payload = payload.replace(
            b"<totalCount>0</totalCount>", b"<totalCount>1001</totalCount>"
        )
        payload = payload.replace(
            b"<pageNo>1</pageNo>", f"<pageNo>{page}</pageNo>".encode()
        )
        return httpx.Response(200, content=payload)

    with client(respond) as http:
        result = a.collect_batch(
            setup, job_id="asymmetric", client=http, clock=lambda: NOW
        )
    assert result["state"] == "validated", result
    assert len(calls) == 6
    with StateStore(setup.state_db) as store:
        assert store.reserved_requests("molit-apartment-sale", "2026-11-12") == 6
        assert store.reserved_requests("molit-apartment-rent", "2026-11-12") == 12
    assert (
        Budget(
            sale_requests=9,
            rent_requests=12,
            sale_requests_per_pair=3,
            rent_requests_per_pair=6,
        ).pair_capacity
        == 2
    )


@pytest.mark.parametrize("mocked", [False, True])
def test_dangling_job_manifest_refused(setup, monkeypatch, mocked):
    path = setup.manifests_dir / "dangling.json"
    if mocked:
        original = Path.lstat

        def lstat(self, *args, **kwargs):
            if self == path:
                return original(setup.active_manifest)
            return original(self, *args, **kwargs)

        monkeypatch.setattr(Path, "lstat", lstat)
    else:
        try:
            path.symlink_to(setup.workspace / "missing-target")
        except OSError:
            pytest.skip("symlink creation unavailable")
    with client(lambda _: pytest.fail("collection before collision check")) as http:
        with pytest.raises(a.p.PipelineError, match="job_id_collision"):
            a.collect_batch(setup, job_id="dangling", client=http, clock=lambda: NOW)


def test_reparse_ancestor_lstat_guard(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from kapa_runtime.storage.parquet import _safe_path

    original = Path.lstat

    def lstat(self, *args, **kwargs):
        if self == tmp_path:
            return SimpleNamespace(st_mode=0, st_file_attributes=0x400)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "lstat", lstat)
    with pytest.raises(ValueError, match="reparse"):
        _safe_path(tmp_path / "missing" / "file")


def test_reused_parent_shard_with_undeclared_observations(setup):
    from kapa_runtime.releases.manifest_v2 import resolve_snapshot

    parent = json.loads(setup.active_manifest.read_text(encoding="utf-8"))
    import copy

    origin_digest = manifest_digest(parent)
    parts = copy.deepcopy(parent["selected_partitions"])
    current = copy.deepcopy(parts)
    for part in parts:
        part["origin_digest"] = origin_digest
    for part in current:
        part["producer_release_id"] = "B"
        part["lawd_code"] = "11140"
        for file in part["files"]:
            original = setup.snapshots_dir / "A" / file["path"]
            file["path"] = file["path"].replace("lawd_code=11110", "lawd_code=11140")
            target = setup.snapshots_dir / "B" / file["path"]
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(original.read_bytes())
    for part in parts:
        for file in part["files"]:
            target = setup.snapshots_dir / "B" / file["path"]
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes((setup.snapshots_dir / "A" / file["path"]).read_bytes())
    block = dict(
        schema_version="kapa-runtime-coverage/1",
        selected_partitions=parts,
        coverage=coverage_for_partitions(parts, []),
        license="SPDX-License-Identifier: GPL-3.0-only",
    )
    payload = json.dumps(block).encode()
    sha = hashlib.sha256(payload).hexdigest()
    name = f"manifests/coverage/{sha}.json"
    target = setup.snapshots_dir / "B" / name
    target.parent.mkdir(parents=True)
    target.write_bytes(payload)
    parent.update(
        release_id="B",
        batch_scope={"declared_pairs": [dict(lawd_code="11140", deal_ymd="202510")]},
        selected_partitions=current,
        coverage=coverage_for_partitions(
            current,
            [
                {k: part[k] for k in ("lawd_code", "deal_ymd", "service_id")}
                for part in current
            ],
        ),
        coverage_shards=[dict(path=name, sha256=sha, entries=6)],
    )
    dump_manifest(parent, setup.active_manifest)
    dump_manifest(parent, setup.manifests_dir / "B.json")
    with StateStore(setup.state_db) as store:
        store._connection.execute(
            "INSERT INTO releases VALUES (?,?,?,?)",
            (
                "B",
                "active",
                json.dumps(
                    [
                        {
                            "state": "published",
                            "evidence": {
                                "commit_reread": True,
                                "published_manifest_sha256": manifest_digest(parent),
                            },
                        }
                    ]
                ),
                NOW.isoformat(),
            ),
        )
    with client() as http:
        result = a.collect_batch(
            setup, job_id="reuse-undeclared", client=http, clock=lambda: NOW
        )
    assert result["state"] == "validated", result
    manifest = json.loads(
        (setup.manifests_dir / "reuse-undeclared.json").read_text(encoding="utf-8")
    )
    resolved = resolve_snapshot(
        manifest,
        lambda name: (setup.snapshots_dir / "reuse-undeclared" / name).read_bytes(),
    )
    assert len(resolved["selected_partitions"]) == 8
    assert parent["coverage_shards"][0] in manifest["coverage_shards"]


def test_ownership_invariant_runs_before_collection(setup, monkeypatch):
    from kapa_runtime.releases import snapshot

    def reject(*args):
        raise ValueError("Pair must belong to a unique block")

    monkeypatch.setattr(snapshot, "check_pair_ownership", reject)
    with client(lambda _: pytest.fail("network before ownership preflight")) as http:
        with pytest.raises(ValueError, match="unique block"):
            a.collect_batch(
                setup, job_id="ownership-preflight", client=http, clock=lambda: NOW
            )
    with StateStore(setup.state_db) as store:
        assert all(store.reserved_requests(s, "2026-11-12") == 0 for s in a.SERVICES)


def test_terms_metadata_limits_before_collection(setup):
    path = setup.data_root / "operator-policy.json"
    policy = json.loads(path.read_text(encoding="utf-8"))
    policy["services"][a.SERVICES[0]]["review_note"] = "x" * 257
    path.write_text(json.dumps(policy))
    before = setup.state_db.read_bytes()
    with client(lambda _: pytest.fail("network before metadata validation")) as http:
        with pytest.raises(a.p.PipelineError, match="build_evidence_required"):
            a.collect_batch(
                setup, job_id="terms-length", client=http, clock=lambda: NOW
            )
    assert setup.state_db.read_bytes() == before


def test_terms_basis_maximum_builds(setup):
    path = setup.data_root / "operator-policy.json"
    policy = json.loads(path.read_text(encoding="utf-8"))
    for service in a.SERVICES:
        policy["services"][service]["terms_basis"] = "x" * 4096
        policy["services"][service]["review_note"] = "x" * 256
    path.write_text(json.dumps(policy))
    with client() as http:
        assert (
            a.collect_batch(
                setup, job_id="terms-boundary", client=http, clock=lambda: NOW
            )["state"]
            == "validated"
        )
    card = (setup.snapshots_dir / "terms-boundary" / "README.md").read_text(
        encoding="utf-8"
    )
    assert card.count("검토일 미기록") == 2
    assert "x" * 256 not in card
