# SPDX-License-Identifier: AGPL-3.0-only
from dataclasses import replace
from datetime import datetime, date, timezone
from decimal import Decimal
import hashlib
import json
from types import SimpleNamespace

import pytest
import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import CommitOperationAdd, CommitOperationDelete, DatasetCard

from kapa_runtime import accumulation as a
from kapa_runtime.credentials import Secret
from kapa_runtime.releases import layout_s as s
from kapa_runtime.releases.hf import _HubWriter, PublishError
from kapa_runtime.releases.manifest import (
    GITHUB_ORG,
    LEGACY_GITHUB_ORGS,
    build_manifest,
    dump_manifest,
    manifest_digest,
)
from kapa_runtime.releases.manifest_v2 import KEY
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.storage.parquet import schema_for
from kapa_runtime.storage.query import TransactionQuery
from kapa_runtime.storage.state import StateStore
from test_accumulation import NOW as NOW, client as client
from test_accumulation import setup as _setup_fixture, REAL_LAYOUT_GUARD
from test_manifest_v2 import partitions
from test_public_promotion import MultiRepoApi

setup = _setup_fixture


class SApi(MultiRepoApi):
    def __init__(self):
        super().__init__()
        self.tags = {}
        self.operations = []
        self.commit_info = {}

    def create_commit(self, repo_id, *, operations, **kwargs):
        assert (
            kwargs.get("parent_commit", self.repos[repo_id]["sha"])
            == self.repos[repo_id]["sha"]
        )
        operations = list(operations)
        self.operations.append((repo_id, operations))
        expanded = []
        for op in operations:
            if isinstance(op, CommitOperationDelete) and op.is_folder:
                expanded.extend(
                    CommitOperationDelete(path_in_repo=n)
                    for n in self.repos[repo_id]["files"]
                    if n.startswith(op.path_in_repo)
                )
            else:
                expanded.append(op)
        parent = self.repos[repo_id]["sha"]
        result = super().create_commit(repo_id, operations=expanded, **kwargs)
        self.commit_info[repo_id, result.oid] = parent, kwargs.get("commit_message")
        return result

    def list_repo_commits(self, repo_id, *, revision, **kwargs):
        result = []
        seen = set()
        while revision not in seen:
            seen.add(revision)
            entry = self.commit_info.get((repo_id, revision))
            result.append(
                SimpleNamespace(
                    commit_id=revision, title=entry[1] if entry else "Initial commit"
                )
            )
            if entry is None:
                break
            revision = entry[0]
        return result

    def list_repo_refs(self, repo_id, **kwargs):
        return SimpleNamespace(
            tags=[
                SimpleNamespace(name=n, target_commit=sha)
                for (repo, n), sha in self.tags.items()
                if repo == repo_id
            ]
        )

    def create_tag(self, repo_id, *, tag, revision, **kwargs):
        assert (repo_id, tag) not in self.tags
        self.tags[(repo_id, tag)] = revision

    def repo_info(self, repo_id, *, revision=None, **kwargs):
        if revision and ("^" in revision or "~" in revision):
            raise ValueError("Git parent expressions unsupported")
        if revision:
            return SimpleNamespace(
                private=self.repos[repo_id]["private"],
                sha=self.tags[(repo_id, revision.removeprefix("refs/tags/"))],
            )
        return super().repo_info(repo_id, **kwargs)


@pytest.fixture
def migration(setup, monkeypatch, request):
    namespace = getattr(request, "param", "owner")
    monkeypatch.setattr(a, "_require_s_layout_for_new_job", REAL_LAYOUT_GUARD)
    settings = replace(
        setup,
        hf_namespace=namespace,
        hf_repos={"market": "data"},
        hf_visibilities={"market": "public"},
    )
    api = SApi()
    parent = a.p._read_manifest(settings.active_manifest)
    payloads = {
        f["path"]: (settings.snapshots_dir / "A" / f["path"]).read_bytes()
        for p in parent["selected_partitions"]
        for f in p["files"]
    }
    payloads["README.md"] = b"fixture v2"
    parent["files"] = [
        dict(
            path="README.md",
            sha256=hashlib.sha256(payloads["README.md"]).hexdigest(),
            rows=0,
        )
    ]
    (settings.snapshots_dir / "A" / "README.md").write_bytes(payloads["README.md"])
    for repo, private in [
        (f"{namespace}/data", False),
        (f"{namespace}/data-staging", True),
    ]:
        api.create_repo(repo, private=private)
        api.create_commit(
            repo,
            operations=[
                CommitOperationAdd(path_in_repo=n, path_or_fileobj=b)
                for n, b in payloads.items()
            ],
        )
    parent.update(
        state="published",
        github_revisions={f"{GITHUB_ORG}/kapa_runtime": "a" * 40},
        hugging_face_revisions=[
            dict(
                repo_id=f"{namespace}/data",
                commit_sha=api.repos[f"{namespace}/data"]["sha"],
            )
        ],
        staging_revision=dict(
            repo_id=f"{namespace}/data-staging",
            commit_sha=api.repos[f"{namespace}/data-staging"]["sha"],
        ),
    )
    dump_manifest(parent, settings.active_manifest)
    dump_manifest(parent, settings.manifests_dir / "A.json")
    with StateStore(settings.state_db) as store:
        row = store.get_release("A")
        row["guard_evidence"][0].update(at="2020-01-01T00:00:00+00:00")
        row["guard_evidence"][0]["evidence"]["published_manifest_sha256"] = (
            manifest_digest(parent)
        )
        store._connection.execute(
            "UPDATE releases SET guard_evidence=? WHERE release_id=?",
            (json.dumps(row["guard_evidence"]), "A"),
        )

    def writer(settings, api=None, *, staging=False, **kwargs):
        return _HubWriter(
            api,
            settings.hf_namespace,
            a.p._market_repo_name(settings, staging=staging),
            role="market",
            expected_visibility="private" if staging else "public",
            terms_evidence=a._terms(a.p._policy(settings)),
            restoration=kwargs.get("restoration"),
            secret_values=lambda: [Secret("TESTKEY-not-real")],
        )

    monkeypatch.setattr(a.p, "_publisher", writer)
    monkeypatch.setattr(a.p, "_verify_workspace", lambda *args: None)
    return settings, api


def candidate():
    ps = partitions()
    observations = []
    for p in ps:
        row = {f.name: None for f in schema_for("kapa-runtime-data/2")}
        row.update(
            observation_id=p["observation_id"],
            record_version_id="v",
            fingerprint="f",
            asset_type="apartment",
            transaction_type=p["service_id"].rsplit("-", 1)[1],
            contract_date=date(2025, 10, 1),
            lawd_code=p["lawd_code"],
            address_visibility="partial",
            first_seen_at=datetime(2026, 11, 12, tzinfo=timezone.utc),
            last_seen_at=datetime(2026, 11, 12, tzinfo=timezone.utc),
            match_status="unresolved",
            extra="{}",
            area_m2=Decimal("84.0000"),
        )
        observations.append((p, [row]))
    ref, body, parts = s.make_pack("A", 2026, observations)
    template = build_manifest(
        release_id="A",
        state="validated",
        files=[],
        parser_version="parser/1",
        created_at="2026-11-12T00:00:00+09:00",
    )
    template.update(
        release_kind="batch",
        parent_snapshot=dict(release_id="parent", digest="c" * 64),
        batch_scope={"declared_pairs": [dict(lawd_code="11110", deal_ymd="202510")]},
    )
    m, payloads = s.build(
        template,
        parts,
        [{n: p[n] for n in KEY} for p in parts],
        [ref],
        {ref["path"]: body},
    )
    return m, payloads, observations


@pytest.mark.parametrize("github_org", (GITHUB_ORG, *LEGACY_GITHUB_ORGS))
def test_s_card_uses_only_bound_selection_for_coverage_and_current_files_for_loading(
    github_org,
):
    m, _, observations = candidate()
    m["github_revisions"] = {f"{github_org}/kapa_runtime": "c" * 40}
    # Asymmetric totals catch service-label swaps: manifest SERVICES is rent-first.
    part, rows = next(
        (p, rows) for p, rows in observations if p["service_id"].endswith("-sale")
    )
    part["rows"] = part["files"][0]["rows"] = 2
    rows.extend(rows[:])
    zero = partitions("A", "11140", "202511", zero=True)
    missing = partitions("A", "11680", "202512", zero=True)
    ref, body, parts = s.make_pack("A", 2026, observations + [(p, []) for p in zero])
    declared = [{n: p[n] for n in KEY} for p in parts + missing]
    sale, rent = a.SERVICES
    m["quality"].update(
        layout_s_migration_date="2026-11-10",
        terms_evidence={
            sale: {"reviewed_at": "2026-11-01", "terms_basis": "PRIVATE-POLICY-NOTE"},
            rent: {"terms_basis": "PRIVATE-POLICY-NOTE; reviewed_at=2026-11-02"},
        },
    )
    m["hugging_face_revisions"] = [
        {"repo_id": "demo-owner/demo-data", "commit_sha": "a" * 40}
    ]
    m, payloads = s.build(m, parts, declared, [ref], {ref["path"]: body})
    selection = {ref["path"]: payloads[ref["path"]] for ref in m["selection_files"]}
    rendered = s.card(m, selection.__getitem__).decode("utf-8")
    card = DatasetCard(rendered)
    assert card.data.license == "agpl-3.0"
    assert set(card.data.to_dict()) == {
        "license",
        "language",
        "pretty_name",
        "tags",
        "size_categories",
        "configs",
    }
    assert card.data.pretty_name == "서울 아파트 매매·전월세 실거래 관측"
    assert card.data.tags == ["real-estate", "korea", "appraisal", "statistics"]
    assert card.data.size_categories == ["n<1K"]
    if github_org == GITHUB_ORG:
        assert (
            hashlib.sha256(rendered.encode("utf-8")).hexdigest()
            == "868171e148ef70b87204df13480bc96a04e435348bd58490162f068e3a51ebde"
        )
        # Only the license-scope organization name changed from the KAPA wording.
        from unittest.mock import patch
        from kapa_runtime.dataset_card import LICENSE_SCOPE, LICENSE_SCOPE_KAPA

        assert LICENSE_SCOPE in rendered and LICENSE_SCOPE_KAPA not in rendered
        with patch.object(s, "LICENSE_SCOPE", LICENSE_SCOPE_KAPA):
            previous = s.card(m, selection.__getitem__)
        assert previous.decode("utf-8") == rendered.replace(
            LICENSE_SCOPE, LICENSE_SCOPE_KAPA
        )
    assert card.data.language == ["ko"]
    assert card.data.to_dict()["configs"] == [
        {
            "config_name": "default",
            "data_files": [
                {"split": "train", "path": [ref["path"] for ref in m["current_files"]]},
            ],
        }
    ]
    assert card.text.startswith("# 서울 아파트 매매·전월세 실거래 관측\n")
    assert f"`{'c' * 40}`" in card.text
    assert "| 2025-10 | 1 | 1 / 1 |" in card.text
    assert (
        "| 2025-11 | 1 | 1 / 1 |" in card.text
    )  # Confirmed zero pair, no current rows.
    assert "| 2025-12 |" not in card.text  # Declared but uncollected.
    assert "총 **3행** (매매 2행, 전월세 1행)" in card.text
    assert (
        "[매매 (카탈로그 15126469)](https://www.data.go.kr/data/15126469/openapi.do) — 검토일: 2026-11-01"
        in card.text
    )
    assert (
        "[전월세 (카탈로그 15126474)](https://www.data.go.kr/data/15126474/openapi.do) — 검토일 미기록"
        in card.text
    )
    for token in (
        'load_dataset("OWNER/DATASET", split="train", revision="HF_COMMIT_SHA")',
        "데이터셋 페이지 상단의 저장소 ID로 바꾸세요",
        "이전 날짜: 2026-11-10",
        "`v2-final`",
        s.RELEASE,
        s.DATA,
        "철회된 관측은 복원하지 않습니다",
        "current_files[].path",
        "manifests/selection/sido=NN.parquet",
        "data/**/*.parquet",
        "data/releases/YYYY/<release_id>.parquet",
        "get_data_coverage",
        "legal_verified=false",
        "aptDong",
        "roadnmbubun",
        "JSON 문자열 `{}`",
        "해제(취소)",
        "manifests/release.json.quality",
        "`quality/summary.json`은 레이아웃 S에서 퇴역",
        "## 라이선스",
        "AGPL-3.0-only",
        "공공데이터포털 이용허락범위 / 출처 표시",
        "https://www.data.go.kr/ugs/selectPortalPolicyView.do",
        "비공식 프로젝트입니다.",
        "not affiliated with or endorsed by HRDK",
        "## 이용 범위와 한계",
        "**감정평가 결과가 아닙니다.**",
        "**공식 자료가 아닙니다.**",
        "출처 표시: 국토교통부 실거래가 공개시스템 자료(공공데이터포털",
        "매일 02:30(KST, Asia/Seoul) 예약 실행",
        "## 무결성 확인(해시)",
        "info.lfs.sha256",
        "info.blob_id",
        '("files", "current_files", "selection_files", "release_packs")',
        "## 인용",
        f"릴리스 `{m['release_id']}`",
        "## 관련 데이터셋",
        "https://huggingface.co/datasets/kapanet-dev/kapa-market-stats)",
        "https://huggingface.co/datasets/kapanet-dev/rone-stats)",
        "(https://github.com/kapanet-dev/kapa_runtime/issues)",
    ):
        assert token in card.text
    public = s.card(
        m, selection.__getitem__, market_repo_id="kapanet-dev/kapa-market-data"
    ).decode("utf-8")
    assert (
        'load_dataset("kapanet-dev/kapa-market-data", split="train", revision="HF_COMMIT_SHA")'
        in public
    )
    assert "OWNER/DATASET" not in public
    assert "전국의 아파트 거래" in public and "부산 해운대구" in public
    for token in (
        "PRIVATE-POLICY-NOTE",
        "2026-11-02",
        "demo-owner/demo-data",
        ref["path"],
        "coverage_shards",
    ):
        assert token not in rendered
    with pytest.raises(ValueError, match="Selection bytes mismatch"):
        s.card(m, lambda _: b"corrupted selection")

    split = s.card(
        m, selection.__getitem__, market_repo_id="demo-owner/demo-data", edition=4
    ).decode()
    assert DatasetCard(split).data.to_dict()["configs"] == [
        {
            "config_name": kind,
            "data_files": [
                {
                    "split": "train",
                    "path": [
                        f["path"]
                        for f in m["current_files"]
                        if f["path"].startswith(f"data/current/{kind}/")
                    ],
                }
            ],
        }
        for kind in ("sale", "rent")
    ]
    assert "| `sale` | `molit-apartment-sale` | 1 | 2 |" in split
    assert "| `rent` | `molit-apartment-rent` | 1 | 1 |" in split
    assert split.count('load_dataset("demo-owner/demo-data", name=') == 2
    assert "PRIVATE-POLICY-NOTE" not in split and "config_name: default" not in split
    with pytest.raises(ValueError):
        s.card(m, lambda _: b"corrupted selection", edition=4)

    enhanced = s.card(
        m,
        selection.__getitem__,
        market_repo_id="kapanet-dev/kapa-market-data",
        edition=2,
    ).decode("utf-8")
    guided = s.card(
        m,
        selection.__getitem__,
        market_repo_id="kapanet-dev/kapa-market-data",
        edition=3,
    ).decode()
    assert "전국은 수집 목표" in guided
    assert "서울 아파트 매매·전월세 실거래 관측" not in guided
    assert "subset(config) `default`" in guided
    assert (
        DatasetCard(guided).data.to_dict()["configs"]
        == DatasetCard(enhanced).data.to_dict()["configs"]
    )
    assert "아파트 지역별·월별 요약" in enhanced
    assert "서울 아파트 구·월 요약" not in enhanced
    assert (
        DatasetCard(enhanced).data.to_dict()["configs"]
        == card.data.to_dict()["configs"]
    )
    for token in (
        "전국의 아파트 거래 수집이 목표",
        "요청 계약월은 **2025-10 ~ 2025-11**",
        "서로 다른 시군구 코드(`lawd_code`)는 **2개**",
        "거래 행 샘플",
        "data.take(3)",
        "## 파일 구성",
        "일일 수집 계획",
        "시군구 코드 앞 두 자리의 인덱스",
    ):
        assert token in enhanced


@pytest.mark.parametrize(
    "reviewed_at",
    [
        None,
        "2026-2-01",
        "2026-02-30",
        "20260201",
        "2026-11-01T00:00:00Z",
        "2026-11-01\n",
        20261101,
    ],
)
def test_s_card_omits_invalid_review_dates(reviewed_at):
    m, payloads, _ = candidate()
    m["quality"]["terms_evidence"] = {
        service: {"reviewed_at": reviewed_at} for service in a.SERVICES
    }
    rendered = s.card(m, payloads.__getitem__).decode("utf-8")
    assert rendered.count("검토일 미기록") == 2
    assert "검토일:" not in rendered


def test_s_pack_current_determinism_and_query(tmp_path):
    m, payloads, observations = candidate()
    other, other_payloads, _ = candidate()
    assert m == other and payloads == other_payloads
    assert len(m["current_files"]) == 2
    for ref in m["current_files"]:
        reader = pq.ParquetFile(pa.BufferReader(payloads[ref["path"]]))
        assert reader.num_row_groups == 1
    from kapa_runtime.releases.snapshot import materialize

    materialize(m, tmp_path / "s", payloads.__getitem__, enabled=True)
    q = TransactionQuery(tmp_path / "s", data_schema_version=s.DATA, manifest=m)
    result = q.search({}, limit=100)
    assert result["total"] == 2
    assert len(result["partition_provenance"]) == 2
    assert len({r["observation_id"] for r in result["rows"]}) == 2
    assert "producer_release_id" not in result["rows"][0]
    for p, rows in observations:
        enriched = [
            r
            for r in s._rows(
                payloads[m["release_packs"][0]["path"]], m["release_packs"][0]["path"]
            )[1]
            if r["observation_id"] == p["observation_id"]
        ]
        assert s.row_digest(p, enriched) == s.row_digest(p, list(reversed(enriched)))
        assert s.row_digest(p, enriched) != s.row_digest(p, enriched * 2)


@pytest.mark.parametrize("role", ["current_files", "selection_files", "release_packs"])
def test_s_tamper_closed(role):
    m, payloads, _ = candidate()
    name = m[role][0]["path"]
    payloads[name] = payloads[name][:-1] + bytes([payloads[name][-1] ^ 1])
    with pytest.raises(ValueError):
        s.verify(m, payloads.__getitem__, archive=True)


@pytest.mark.parametrize("edition", [1, 2, 4])
def test_migration_preview_and_apply(migration, edition):
    settings, api = migration
    settings = replace(settings, market_card_edition=edition)
    result = migrate_layout_s(settings, release_id="to-s", api=api)
    assert result["dry_run"] is True
    assert result["staging"]["cleanup"]["ops"] == 1
    assert len(api.commits) == 2 and not api.tags
    assert not (settings.manifests_dir / "to-s.json").exists()
    result = migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert result["state"] == "published"
    assert len(api.commits) == 6
    assert len(api.tags) == 2
    assert all(
        not n.startswith("data/observations/")
        for repo in api.repos.values()
        for n in repo["files"]
    )
    assert all(len(ops) <= 80 for _, ops in api.operations)
    m = a.p._read_manifest(settings.manifests_dir / "to-s.json")
    card = api.repos["owner/data"]["files"]["README.md"]
    assert {
        "path": "README.md",
        "sha256": hashlib.sha256(card).hexdigest(),
        "rows": 0,
    } in m["files"]
    names = ("sale", "rent") if edition == 4 else ("default",)
    assert DatasetCard(card.decode("utf-8")).data.to_dict()["configs"] == [
        {"config_name": name, "data_files": []} for name in names
    ]
    assert "총 **0행**" in card.decode("utf-8")
    if edition >= 2:
        assert "이 판의 선택 거래 행은 0개입니다" in card.decode("utf-8")
        assert b"load_dataset(" not in card
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)
    assert a.p.query(settings, filters={"lawd_code": "11110"})["total"] == 0


@pytest.mark.parametrize("migration", ["pacappkor"], indirect=True)
def test_migrate_layout_s_after_namespace_cutover(migration):
    settings, api = migration
    for repo in tuple(api.repos):
        current = repo.replace("pacappkor/", "kapanet-dev/", 1)
        api.repos[current] = api.repos.pop(repo)
        for (rid, sha), tree in list(api.history.items()):
            if rid == repo:
                api.history[(current, sha)] = tree
    settings = replace(settings, hf_namespace="kapanet-dev")
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert (
        a.p.activate(settings, release_id="to-s", cumulative=True, api=api)["state"]
        == "active"
    )
    assert (
        a.p._read_manifest(settings.active_manifest)["hugging_face_revisions"][0][
            "repo_id"
        ]
        == "kapanet-dev/data"
    )
    card = api.repos["kapanet-dev/data"]["files"]["README.md"]
    assert (
        b"[kapanet-dev/data](https://huggingface.co/datasets/kapanet-dev/data)" in card
    )


@pytest.mark.parametrize("migration", ["pacappkor"], indirect=True)
@pytest.mark.parametrize("apply", [False, True])
@pytest.mark.parametrize("wrong_role", ["public", "staging"])
def test_migration_rejects_wrong_role_even_when_other_role_matches(
    migration, apply, wrong_role
):
    settings, api = migration
    api.create_repo("kapanet-dev/wrong-public", private=False)
    api.create_repo("kapanet-dev/wrong-staging", private=True)
    # Keep the other role's configured repo equivalent to its old ledger ID.
    market_name = "wrong-public" if wrong_role == "public" else "data"
    stage_name = "wrong-staging" if wrong_role == "staging" else "data-staging"
    settings = replace(
        settings,
        hf_namespace="kapanet-dev",
        hf_repos={"market": market_name},
        hf_staging_names={"market": stage_name},
    )
    for name in ("data", "data-staging"):
        old, new = f"pacappkor/{name}", f"kapanet-dev/{name}"
        api.repos[new] = api.repos.pop(old)
        for (repo, sha), tree in list(api.history.items()):
            if repo == old:
                api.history[new, sha] = api.history.pop((repo, sha))
    before_downloads = list(api.downloads)
    with pytest.raises(
        a.p.PipelineError, match=f"layout_s_migration_{wrong_role}_target_mismatch"
    ):
        migrate_layout_s(settings, release_id="to-s", apply=apply, api=api)
    assert len(api.commits) == 2 and not api.tags
    assert (
        api.downloads == before_downloads
    )  # No baseline adoption or read on either role.
    assert not (settings.manifests_dir / "to-s.json").exists()
    with StateStore(settings.state_db) as store:
        assert not store._connection.execute(
            "SELECT 1 FROM collection_jobs WHERE job_id='to-s'"
        ).fetchone()


@pytest.mark.parametrize(
    "flags,apply", [([], False), (["--dry-run"], False), (["--apply"], True)]
)
def test_migration_cli_requires_explicit_apply(
    setup, monkeypatch, capsys, flags, apply
):
    from kapa_runtime import cli
    from kapa_runtime.releases import migrate_s

    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *args: setup)
    calls = []
    monkeypatch.setattr(
        migrate_s,
        "migrate_layout_s",
        lambda settings, **kwargs: calls.append(kwargs) or {"state": "planned"},
    )
    assert cli.main(["migrate-layout-s", "--release-id", "to-s", *flags]) == 0
    assert calls[0]["apply"] is apply and calls[0]["dry_run"] is True
    assert json.loads(capsys.readouterr().out)["state"] == "planned"


def test_sdk_folder_delete_is_one_operation():
    from huggingface_hub._commit_api import _prepare_commit_payload

    op = CommitOperationDelete(path_in_repo="data/observations/", is_folder=True)
    payload = list(_prepare_commit_payload([op], {}, "migration"))
    assert payload[1:] == [
        {"key": "deletedFolder", "value": {"path": "data/observations/"}}
    ]


def test_s_caps_and_prefix_delete_authority(tmp_path):
    api = SApi()
    api.create_repo("owner/data", private=True)
    w = _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
    )
    with pytest.raises(PublishError, match="cap"):
        w._delta_plan(
            {f"file-{i}": b"x" for i in range(81)},
            "a" * 40,
            tmp_path,
            folder_deletes={},
        )
    api.create_commit(
        "owner/data",
        operations=[
            CommitOperationAdd(
                path_in_repo=f"data/observations/{i}.json", path_or_fileobj=b"{}"
            )
            for i in range(214)
        ],
    )
    head = api.repos["owner/data"]["sha"]
    names = list(api.repos["owner/data"]["files"])
    ops, count = w._delta_plan(
        {}, head, tmp_path, names, folder_deletes={"data/observations/": names}
    )
    assert count["ops"] == 1 and ops[0].is_folder
    with pytest.raises(PublishError, match="inventory mismatch"):
        w._delta_plan(
            {}, head, tmp_path, names, folder_deletes={"data/observations/": names[:-1]}
        )


def test_pair_deferral_groups_and_bytes():
    from kapa_runtime.releases.s_accumulation import admit_pairs

    m, _, _ = candidate()
    items = [dict(lawd_code="11110", deal_ymd=f"{2000 + i}01") for i in range(60)]
    accepted, deferred = admit_pairs(items, m, pair_bytes=0)
    assert len(accepted) == 36 and accepted + deferred == items
    accepted, deferred = admit_pairs(items, m, pair_bytes=200 * 1024 * 1024)
    assert len(accepted) == 1 and len(deferred) == 59
    # Splitting one existing group into three objects costs two extra operations.
    m["current_files"] = [
        {
            "path": f"data/current/sale/sido=11/year=2000/bucket={i:02x}.parquet",
            "size": 100,
        }
        for i in range(3)
    ]
    accepted, deferred = admit_pairs(items, m, pair_bytes=0)
    assert len(accepted) == 35 and accepted + deferred == items


def test_s_parent_loads_selection_larger_than_json_limit(migration, monkeypatch):
    from kapa_runtime import accumulation as a
    import hashlib

    settings, _ = migration
    manifest, payloads, _ = candidate()
    ref = manifest["selection_files"][0]
    payload = payloads[ref["path"]]
    # Padding before the footer does not shift any data-page offsets.
    footer = len(payload) - 8 - int.from_bytes(payload[-8:-4], "little")
    payload = payload[:footer] + bytes(16 * 1024 * 1024) + payload[footer:]
    ref.update(size=len(payload), sha256=hashlib.sha256(payload).hexdigest())
    path = settings.snapshots_dir / manifest["release_id"] / ref["path"]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    monkeypatch.setattr(a.p, "_read_manifest", lambda path: manifest)
    monkeypatch.setattr(a, "check_parent", lambda *args, **kwargs: None)
    monkeypatch.setattr(a.p, "_verify_local", lambda *args: None)
    _, resolved, _ = a._parent(settings, None)
    assert len(resolved["selected_partitions"]) == 2


def test_s_admission_refuses_first_pair_outside_byte_budget():
    from kapa_runtime.releases.s_accumulation import admit_pairs

    pair = dict(lawd_code="11110", deal_ymd="202510")
    parent = {
        "selection_files": [],
        "current_files": [
            {
                "path": f"data/current/{kind}/sido=11/year=2025/bucket={bucket}.parquet",
                "size": 64 * 1024 * 1024,
            }
            for kind in ("sale", "rent")
            for bucket in ("00", "40", "80", "c0")
        ],
    }
    assert admit_pairs([], parent) == ([], [])
    with pytest.raises(ValueError, match="layout_s_pair_budget_exceeded"):
        admit_pairs([pair], parent)


def test_s_card_subsets_reject_inconsistent_current_counts():
    m, payloads, _ = candidate()
    m["current_files"][0]["rows"] += 1
    with pytest.raises(ValueError):
        s.card(m, payloads.__getitem__, edition=4)


def test_s_card_subsets_zero_selection_has_no_load_example():
    m, _, _ = candidate()
    zero = partitions(zero=True)
    ref, body, parts = s.make_pack("A", 2026, [(p, []) for p in zero])
    m, payloads = s.build(
        m,
        parts,
        [{n: p[n] for n in KEY} for p in parts],
        [ref],
        {ref["path"]: body},
    )
    card = s.card(m, payloads.__getitem__, edition=4).decode()
    assert DatasetCard(card).data.to_dict()["configs"] == [
        {"config_name": kind, "data_files": []} for kind in ("sale", "rent")
    ]
    assert "load_dataset(" not in card and "선택 거래 행은 0개" in card
    assert "| 0 | 0 | 1 | 2025-10 – 2025-10 |" in card


@pytest.mark.parametrize("empty_kind", ["sale", "rent"])
def test_s_card_only_advertises_current_service(empty_kind):
    m, _, observations = candidate()
    zero = next(
        p for p in partitions(zero=True) if p["service_id"].endswith(empty_kind)
    )
    (live,) = [
        (p, rows) for p, rows in observations if p["service_id"] != zero["service_id"]
    ]
    base = s.current_base(live[0])
    ref, body, parts = s.make_pack("A", 2026, [live, (zero, [])])
    m, payloads = s.build(
        m,
        parts,
        [{n: p[n] for n in KEY} for p in parts],
        [ref],
        {ref["path"]: body},
        routing={base: ["00", "80"]},
    )
    selection = {r["path"]: payloads[r["path"]] for r in m["selection_files"]}
    card = s.card(m, selection.__getitem__, edition=4).decode()
    kind = live[0]["service_id"].rsplit("-", 1)[1]
    path = m["current_files"][0]["path"]
    assert path.startswith(base + "/bucket=")
    assert DatasetCard(card).data.to_dict()["configs"] == [
        {"config_name": kind, "data_files": [{"split": "train", "path": [path]}]}
    ]
    assert f'name="{kind}"' in card and f'name="{empty_kind}"' not in card
    assert f"| `{empty_kind}` | `molit-apartment-{empty_kind}` | 0 | 0 | 1 |" in card
    assert "기본 HF 뷰" not in card and "기본 `data_files`" not in card
    m["current_files"][0]["path"] = base + "/bucket=ff.parquet"
    with pytest.raises(ValueError, match="current routing mismatch"):
        s.card(m, selection.__getitem__, edition=4)


@pytest.mark.parametrize(
    "field, replacement", [("sido=11", "sido=26"), ("year=2025", "year=2024")]
)
def test_s_card_rejects_misplaced_current_even_with_same_service_count(
    field, replacement
):
    m, payloads, _ = candidate()
    ref = m["current_files"][0]
    ref["path"] = ref["path"].replace(field, replacement)
    with pytest.raises(ValueError, match="current row mismatch"):
        s.card(m, payloads.__getitem__, edition=4)
