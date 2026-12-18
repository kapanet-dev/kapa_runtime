# SPDX-License-Identifier: AGPL-3.0-only

import pytest

from kapa_runtime import accumulation as a
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.releases.batch import publish_batch
from kapa_runtime.storage.state import StateStore
from test_layout_s import migration as _migration_fixture, setup as _setup_fixture
from test_accumulation import client, NOW

migration = _migration_fixture
setup = _setup_fixture


def test_new_v2_job_is_refused_before_any_provider_request(migration):
    settings, api = migration
    with client(
        lambda request: pytest.fail("provider request before S migration")
    ) as http:
        with pytest.raises(a.p.PipelineError, match="layout_s_migration_required"):
            a.collect_batch(settings, job_id="new-v2", client=http, clock=lambda: NOW)
    with StateStore(settings.state_db) as store:
        assert (
            store._connection.execute(
                "SELECT count(*) FROM collection_jobs"
            ).fetchone()[0]
            == 0
        )
        assert not store.reserved_requests(a.SERVICES[0], "2026-11-12")


def test_interrupted_local_preparation_resumes_from_bound_spool(migration, monkeypatch):
    from kapa_runtime.releases import migrate_s

    settings, api = migration
    original = migrate_s._atomic_write
    stopped = False

    def crash(path, payload):
        nonlocal stopped
        original(path, payload)
        if "frozen" in path.parts and not stopped:
            stopped = True
            raise KeyboardInterrupt()

    monkeypatch.setattr(migrate_s, "_atomic_write", crash)
    with pytest.raises(KeyboardInterrupt):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    with StateStore(settings.state_db) as store:
        assert (
            store._connection.execute(
                "SELECT state FROM collection_jobs WHERE job_id='to-s'"
            ).fetchone()[0]
            == "preparing"
        )
    assert len(api.commits) == 2 and not api.tags
    monkeypatch.setattr(migrate_s, "_atomic_write", original)
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert len(api.commits) == 6


def test_interrupted_ledger_finalization_records_retirements(migration, monkeypatch):
    from kapa_runtime.releases import publish_s

    settings, api = migration
    original = publish_s.finalize_retirements
    monkeypatch.setattr(
        publish_s,
        "finalize_retirements",
        lambda *args: (_ for _ in ()).throw(KeyboardInterrupt()),
    )
    with pytest.raises(KeyboardInterrupt):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    monkeypatch.setattr(publish_s, "finalize_retirements", original)
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert len(api.commits) == 6
    with StateStore(settings.state_db) as store:
        assert (
            store._connection.execute(
                "SELECT count(*) FROM layout_s_retirements"
            ).fetchone()[0]
            == 4
        )


@pytest.mark.parametrize("phase", [0, 1, 2, 3])
@pytest.mark.parametrize("lost_response", [False, True])
def test_migration_interruption_resume(migration, phase, lost_response):
    settings, api = migration
    original = api.create_commit
    calls = []

    def crash(repo, **kwargs):
        calls.append(repo)
        if len(calls) - 1 == phase:
            if lost_response:
                original(repo, **kwargs)
            raise KeyboardInterrupt()
        return original(repo, **kwargs)

    api.create_commit = crash
    with pytest.raises(KeyboardInterrupt):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    api.create_commit = original
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert len(api.commits) == 6
    assert len(api.tags) == 2


def test_s_daily_publish_after_migration(migration, monkeypatch):
    settings, api = migration
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)
    with client() as http:
        result = a.collect_batch(
            settings, job_id="s-day", client=http, clock=lambda: NOW
        )
    assert result["state"] == "validated", result
    m = a.p._read_manifest(settings.manifests_dir / "s-day.json")
    assert m["schema_version"] == "kapa-runtime-release/3"
    preview = publish_batch(settings, job_id="s-day", dry_run=True, api=api)
    assert preview["public"]["ops"] <= 80
    before = len(api.commits)
    assert publish_batch(settings, job_id="s-day", api=api)["state"] == "published"
    assert len(api.commits) == before + 2
    card = api.repos["owner/data"]["files"]["README.md"].decode("utf-8")
    assert "릴리스 ID: `s-day`" in card
    assert "[owner/data](https://huggingface.co/datasets/owner/data)" in card
    assert card.startswith("---\nlicense: agpl-3.0\n")
    license_section = card.split("## 라이선스", 1)[1].split("## 출처와 이용조건", 1)[0]
    assert "AGPL-3.0-only" in license_section
    assert "공공데이터포털 이용허락범위 / 출처 표시" in license_section
    assert "https://www.data.go.kr/ugs/selectPortalPolicyView.do" in license_section
    assert "| 2025-10 | 1 | 1 / 1 |" in card  # Inherited selection.
    assert "| 2026-11 | 2 | 2 / 2 |" in card  # New zero pairs.
    assert "검토일:" not in card and card.count("검토일 미기록") == 2
    a.p.activate(settings, release_id="s-day", cumulative=True, api=api)
    result = a.p.query(settings, filters={"lawd_code": "11110"})
    assert result["verification"]["archive_checked"] is False
    assert len(api.repos["owner/data"]["files"]) < 20
    old_packs = {
        n: body
        for n, body in api.repos["owner/data"]["files"].items()
        if n.startswith("data/releases/")
    }
    # A second daily build must not carry any inherited archive bytes.
    from pathlib import Path
    from kapa_runtime.releases import layout_s as layout

    original_build = layout.build

    def checked_build(template, selected, declared, refs, sources, **kwargs):
        assert len(old_packs) >= 2
        assert all(isinstance(sources[name], Path) for name in old_packs)
        result, outputs = original_build(
            template, selected, declared, refs, sources, **kwargs
        )
        assert all(outputs[name] == sources[name] for name in old_packs)
        return result, outputs

    monkeypatch.setattr(layout, "build", checked_build)
    with client() as http:
        result = a.collect_batch(
            settings, job_id="s-next", client=http, clock=lambda: NOW
        )
    assert result["state"] == "validated", result
    from kapa_runtime.releases import file_payload as fp
    from kapa_runtime.releases.hf import _HubWriter

    original_delta = _HubWriter._delta_plan
    seen = []

    def checked_delta(self, payloads, *args, **kwargs):
        assert all(isinstance(payloads[name], fp.FilePayload) for name in old_packs)
        operations, counts = original_delta(self, payloads, *args, **kwargs)
        for op in operations:
            if op.path_in_repo.startswith("data/releases/"):
                assert op.path_in_repo not in old_packs
                assert isinstance(op.path_or_fileobj, (str, Path))
        seen.append(self.repo_id)
        return operations, counts

    monkeypatch.setattr(_HubWriter, "_delta_plan", checked_delta)
    assert publish_batch(settings, job_id="s-next", api=api)["state"] == "published"
    assert frozenset(seen) == {"owner/data-staging", "owner/data"}
    for name, body in old_packs.items():
        assert api.repos["owner/data"]["files"][name] == body
    a.p.activate(settings, release_id="s-next", cumulative=True, api=api)
    assert a.p.query(settings, filters={"lawd_code": "11110"})["total"] == 0


@pytest.mark.parametrize("limit,value", [("MAX_OPS", 2), ("MAX_BYTES", 1)])
def test_migration_budget_refusal_precedes_tags_and_jobs(
    migration, monkeypatch, limit, value
):
    from kapa_runtime.releases import layout_s as s
    from kapa_runtime.releases.hf import PublishError

    settings, api = migration
    monkeypatch.setattr(s, limit, value)
    with pytest.raises(PublishError) as error:
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert error.value.reason == "layout_s_commit_cap", str(error.value)
    assert len(api.commits) == 2 and not api.tags
    assert not (settings.manifests_dir / "to-s.json").exists()
    with StateStore(settings.state_db) as store:
        assert store.get_release("to-s") is None
        assert (
            store._connection.execute(
                "SELECT count(*) FROM collection_jobs"
            ).fetchone()[0]
            == 0
        )


def test_tag_conflict_no_commits(migration):
    settings, api = migration
    api.tags[("owner/data-staging", "v2-final")] = "f" * 40
    with pytest.raises(Exception, match="tag conflict"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert len(api.commits) == 2


def test_daily_stops_with_first_pair_budget_diagnostic(migration, monkeypatch):
    from kapa_runtime import daily
    from kapa_runtime.releases import layout_s
    from test_accumulation import REAL_PLAN

    settings, api = migration
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)
    monkeypatch.setattr(a, "_plan", REAL_PLAN)
    monkeypatch.setattr(layout_s, "MAX_BYTES", 1)
    result = daily.daily_run(settings, clock=lambda: NOW)
    assert result["exit_code"] == 1
    assert result["error_code"] == "layout_s_pair_budget_exceeded"
    assert "layout_s_pair_budget_exceeded" in (
        settings.data_root / "daily/STOP"
    ).read_text(encoding="utf-8")
    with StateStore(settings.state_db) as store:
        assert (
            store._connection.execute("SELECT count(*) FROM attempts").fetchone()[0]
            == 0
        )
