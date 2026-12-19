# SPDX-License-Identifier: AGPL-3.0-only
from dataclasses import replace

import pytest

from test_layout_s_round4 import (
    migration as _migration_fixture,
    setup as _setup_fixture,
    go,
    PUBLIC,
    STAGE,
    NOW,
    client,
)
from kapa_runtime import accumulation as a, daily, state_bundle as bundle
from kapa_runtime.credentials import Secret
from kapa_runtime.releases.hf import PublishError
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.releases.batch import _load, publish_batch
from kapa_runtime.storage.state import StateStore

migration = _migration_fixture
setup = _setup_fixture


def test_one_truncated_pinned_history_resumes_landed(migration, monkeypatch):
    st, api = migration
    real = api.list_repo_commits
    seen = []

    def once(repo, **kwargs):
        rows = real(repo, **kwargs)
        seen.append((repo, kwargs["revision"]))
        return rows[:1] if len(seen) == 1 else rows

    monkeypatch.setattr(api, "list_repo_commits", once)
    with pytest.raises(PublishError) as error:
        go(st, api)
    assert error.value.reason == "layout_s_history_inconclusive"
    with StateStore(st.state_db) as store:
        j = _load(store, "to-s")
        assert not j.get("operator_review") and not j["staging"].get("sha")
    assert go(st, api)["state"] == "published" and len(api.commits) == 6


def test_daily_before_cutover_does_not_create_marker(migration):
    st, api = migration
    assert daily.daily_run(st, clock=lambda: NOW)["state"] == "failed"
    pending = st.data_root / "daily" / "pending-job.txt"
    assert not pending.exists()
    assert migrate_layout_s(st, release_id="to-s", api=api)["state"] == "planned"
    pending.write_text("old-orphan")
    plan = migrate_layout_s(st, release_id="to-s", api=api)
    assert (
        plan["blockers"][0]["state"] == "orphan"
        and plan["blockers"][0]["next_commands"] == []
    )
    with pytest.raises(a.p.PipelineError) as error:
        go(st, api)
    assert error.value.blockers == plan["blockers"] and not api.tags


def connect_daily(monkeypatch, api):
    collect = a.collect_batch

    def collecting(*args, **kwargs):
        with client() as http:
            return collect(*args, **kwargs, client=http)

    activate = a.p.activate
    monkeypatch.setattr(a, "collect_batch", collecting)
    monkeypatch.setattr(
        daily,
        "publish_batch",
        lambda settings, **kw: publish_batch(settings, api=api, **kw),
    )
    monkeypatch.setattr(
        a.p, "activate", lambda settings, **kw: activate(settings, api=api, **kw)
    )


@pytest.mark.parametrize("old_partial", [False, True])
def test_daily_interrupt_during_snapshot_materialization_recovers(
    migration, monkeypatch, old_partial
):
    st, api = migration
    go(st, api)
    a.p.activate(st, release_id="to-s", cumulative=True, api=api)
    connect_daily(monkeypatch, api)
    from importlib import import_module

    activate = import_module("kapa_runtime.releases.activate")
    atomic = activate._atomic_write

    def interrupt_first_snapshot_file(path, body):
        if path.is_relative_to(st.snapshots_dir):
            raise KeyboardInterrupt()
        return atomic(path, body)

    with monkeypatch.context() as fault:
        fault.setattr(activate, "_atomic_write", interrupt_first_snapshot_file)
        with pytest.raises(KeyboardInterrupt):
            daily.daily_run(st, clock=lambda: NOW)
    rid = (st.data_root / "daily" / "pending-job.txt").read_text(encoding="utf-8")
    assert not (st.snapshots_dir / rid).exists()
    if old_partial:
        (st.snapshots_dir / rid).mkdir()  # partial directory left by pre-fix runtime
    daily.clear_stop(st)
    assert daily.daily_run(st, clock=lambda: NOW)["state"] == "active"
    assert (st.snapshots_dir / rid).is_dir()


@pytest.mark.parametrize("durable", [False, True])
def test_cold_pull_after_stage_land(migration, monkeypatch, durable):
    st, api = migration
    options = {"checkpoint_publication": True, "state_api": api} if durable else {}
    go(st, api)
    a.p.activate(st, release_id="to-s", cumulative=True, api=api)
    st = replace(st, hf_repos={**st.hf_repos, "state": "state"})
    api.create_repo("owner/state", private=True)
    monkeypatch.setattr(
        bundle, "load_secret", lambda *args, **kw: Secret("TESTKEY-not-real")
    )
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kw: [Secret("TESTKEY-not-real")]
    )
    assert bundle.push(st, initial=True, api=api)["state"] == "saved"
    connect_daily(monkeypatch, api)
    send = api.create_commit

    def interrupt(repo, **kw):
        response = send(repo, **kw)
        if repo == "owner/state":
            return response
        assert repo == STAGE
        raise KeyboardInterrupt()

    with monkeypatch.context() as fault:
        fault.setattr(api, "create_commit", interrupt)
        with pytest.raises(KeyboardInterrupt):
            daily.daily_run(st, clock=lambda: NOW, **options)
    rid = (st.data_root / "daily" / "pending-job.txt").read_text(encoding="utf-8")
    with StateStore(st.state_db) as store:
        markers = _load(store, rid)["staging"]["markers"]
        assert markers
    cold = replace(st, data_root=st.data_root.parent / "cold-after-stage")
    assert bundle.pull(cold, api=api)["state"] == "restored"
    with StateStore(cold.state_db) as store:
        if durable:
            assert _load(store, rid)["staging"]["markers"] == markers
        else:
            assert _load(store, rid) is None
    if durable:
        stage_head = api.repo_info(STAGE).sha
        assert daily.daily_run(cold, clock=lambda: NOW, **options)["state"] == "active"
        assert api.repo_info(STAGE).sha == stage_head
        return
    assert daily.daily_run(cold, clock=lambda: NOW)["state"] == "failed"
    with pytest.raises(a.p.PipelineError, match="layout_s_baseline_unverified"):
        publish_batch(cold, api=api, job_id=rid)


def test_state_wrong_config_refuses_market_staging(migration, monkeypatch, tmp_path):
    import json
    from kapa_runtime.config import RuntimeSettings

    st, api = migration
    go(st, api)
    a.p.activate(st, release_id="to-s", cumulative=True, api=api)
    monkeypatch.setattr(
        bundle, "load_secret", lambda *args, **kw: Secret("TESTKEY-not-real")
    )
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kw: [Secret("TESTKEY-not-real")]
    )
    config = tmp_path / "alternate.json"
    config.write_text(
        json.dumps(
            dict(
                workspace=str(st.workspace),
                data_root=str(st.data_root),
                credential_files={},
                hf_namespace="owner",
                hf_repos={"state": "data-staging"},
            )
        )
    )
    wrong = RuntimeSettings.load(config)
    with StateStore(st.state_db) as store:
        assert store.s_bound(STAGE)
    before = len(api.commits)
    for operation in (
        lambda: bundle.push(wrong, initial=True, api=api),
        lambda: bundle.push(wrong, api=api),
        lambda: bundle.push(wrong, repack=True, api=api),
        lambda: bundle.gc(wrong, api=api),
    ):
        with pytest.raises(
            bundle.StateBundleError, match="state_market_destination_refused"
        ):
            operation()
    assert bundle.INDEX not in api.repos[STAGE]["files"] and len(api.commits) == before


def test_frozen_legacy_batch_can_still_finish_before_cutover(migration, monkeypatch):
    st, api = migration
    with monkeypatch.context() as preparation:
        preparation.setattr(a, "_require_s_layout_for_new_job", lambda *_: None)
        with client() as http:
            assert (
                a.collect_batch(
                    st, job_id="v2-original", client=http, clock=lambda: NOW
                )["state"]
                == "validated"
            )
    preview = migrate_layout_s(st, release_id="to-s", api=api)
    assert (
        preview["blockers"][0]["next_commands"][0]
        == "kapa-runtime publish-batch --job-id v2-original"
    )
    assert publish_batch(st, api=api, job_id="v2-original")["state"] == "published"
    assert (
        a.p.activate(st, release_id="v2-original", cumulative=True, api=api)["state"]
        == "active"
    )
    assert go(st, api)["state"] == "published"


def test_frozen_daily_can_publish_after_utc_new_year(migration, monkeypatch):
    from datetime import datetime, timezone
    from kapa_runtime.releases import s_accumulation, publish_s

    st, api = migration
    go(st, api)
    a.p.activate(st, release_id="to-s", cumulative=True, api=api)

    class December(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2031, 12, 31, 23, 59, tzinfo=timezone.utc)

    class January(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2032, 1, 1, tzinfo=timezone.utc)

    monkeypatch.setattr(s_accumulation, "datetime", December)
    with client() as http:
        assert (
            a.collect_batch(st, job_id="year-end", client=http, clock=lambda: NOW)[
                "state"
            ]
            == "validated"
        )
    monkeypatch.setattr(publish_s, "datetime", December)
    send = api.create_commit

    def lost(repo, **kwargs):
        result = send(repo, **kwargs)
        if repo == STAGE:
            raise KeyboardInterrupt()
        return result

    with monkeypatch.context() as fault:
        fault.setattr(api, "create_commit", lost)
        with pytest.raises(KeyboardInterrupt):
            publish_batch(st, job_id="year-end", api=api)
    monkeypatch.setattr(publish_s, "datetime", January)
    assert publish_batch(st, job_id="year-end", api=api)["state"] == "published"
    assert "data/releases/2031/year-end.parquet" in api.repos[PUBLIC]["files"]


def test_commit_prefix_does_not_consume_later_entries(monkeypatch):
    from huggingface_hub import hf_api

    head, parent = "1" * 40, "2" * 40

    def page(**kwargs):
        yield {"id": head, "title": "marked"}
        yield {"id": parent, "title": "parent"}
        pytest.fail("read beyond corroborating parent")

    monkeypatch.setattr(hf_api, "paginate", lambda *args, **kwargs: page())
    api = a.p._HubApi(Secret("TESTKEY-not-real"))
    result = api.commit_prefix(STAGE, revision=head, repo_type="dataset", token=False)
    assert [c.commit_id for c in result] == [head, parent]


@pytest.mark.parametrize("mode", ["initial", "push", "repack", "gc"])
def test_state_transfer_refuses_pinned_legacy_market_without_local_binding(
    migration, monkeypatch, mode
):
    st, api = migration
    st = replace(st, hf_repos={"state": "data-staging"})
    monkeypatch.setattr(
        bundle, "load_secret", lambda *args, **kw: Secret("TESTKEY-not-real")
    )
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kw: [Secret("TESTKEY-not-real")]
    )
    with StateStore(st.state_db) as store:
        assert not store.s_bound(STAGE)
        assert not store._connection.execute(
            "SELECT 1 FROM repository_evidence WHERE repo_id=?", (STAGE,)
        ).fetchone()
    with pytest.raises(
        bundle.StateBundleError, match="state_market_destination_refused"
    ):
        if mode == "gc":
            bundle.gc(st, api=api)
        else:
            bundle.push(st, initial=mode == "initial", repack=mode == "repack", api=api)
    assert len(api.commits) == 2


def test_state_write_refuses_ledger_binding_without_remote_market_paths(
    migration, monkeypatch
):
    st, api = migration
    st = replace(st, hf_repos={"state": "data-staging"})
    monkeypatch.setattr(
        bundle, "load_secret", lambda *args, **kw: Secret("TESTKEY-not-real")
    )
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kw: [Secret("TESTKEY-not-real")]
    )
    with StateStore(st.state_db) as store:
        store.bind_repository_attributes(STAGE, None)
    api.create_repo(STAGE, private=True)  # mock empty tree at the same identity
    with pytest.raises(
        bundle.StateBundleError, match="state_market_destination_refused"
    ):
        bundle.push(st, initial=True, api=api)
    assert not api.repos[STAGE]["files"]


def test_history_404_is_retryable(migration):
    import httpx

    st, api = migration
    read = api.list_repo_commits

    def missing(*args, **kwargs):
        req = httpx.Request("GET", "https://example.invalid")
        raise httpx.HTTPStatusError(
            "missing", request=req, response=httpx.Response(404, request=req)
        )

    api.list_repo_commits = missing
    with pytest.raises(PublishError) as error:
        go(st, api)
    assert error.value.reason == "hub_not_found"
    api.list_repo_commits = read
    assert go(st, api)["state"] == "published" and len(api.commits) == 6


def test_paused_legacy_blocker_names_resume_publish_activate(migration):
    st, api = migration
    with StateStore(st.state_db) as store:
        store.migrate_jobs()
        store._connection.execute(
            "INSERT INTO collection_jobs VALUES ('paused-v2','paused','{}')"
        )
    plan = migrate_layout_s(st, release_id="to-s", api=api)
    (block,) = plan["blockers"]
    assert (block["job_id"], block["kind"], block["state"]) == (
        "paused-v2",
        "legacy-batch",
        "paused",
    )
    assert block["next_commands"] == [
        "kapa-runtime collect-batch --job-id paused-v2",
        "kapa-runtime publish-batch --job-id paused-v2",
        "kapa-runtime activate --release-id paused-v2 --cumulative",
    ]
    with pytest.raises(a.p.PipelineError) as refusal:
        go(st, api)
    assert refusal.value.blockers == plan["blockers"] and not api.tags
