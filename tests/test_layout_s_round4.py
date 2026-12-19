# SPDX-License-Identifier: AGPL-3.0-only
from dataclasses import replace

import pytest
import httpx
from huggingface_hub import HfApi, CommitOperationAdd, CommitOperationDelete
from kapa_runtime import daily, state_bundle as bundle, accumulation as a
from kapa_runtime.credentials import Secret
from kapa_runtime.releases import s_recovery
from kapa_runtime.releases.batch import _load, publish_batch
from kapa_runtime.releases.hf import PublishError, _HubWriter
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.storage.state import StateStore
from test_layout_s import migration as _migration_fixture, setup as _setup_fixture
from test_layout_s_review import corrupt_stage_overlap
from test_accumulation import NOW, client

migration = _migration_fixture
setup = _setup_fixture

PUBLIC = "owner/data"
STAGE = PUBLIC + "-staging"


def go(st, api):
    return migrate_layout_s(st, release_id="to-s", apply=True, api=api)


def test_sdk_noop_foreign_stage_head_cannot_authorize_cleanup(migration, monkeypatch):
    st, api = migration
    sdk = HfApi(token="TESTKEY-not-real")
    monkeypatch.setattr(
        sdk,
        "repo_info",
        lambda repo_id, revision=None, **kw: api.repo_info(
            repo_id, revision=None if revision == "main" else revision, **kw
        ),
    )
    monkeypatch.setattr(sdk, "_validate_yaml", lambda *args, **kwargs: None)
    monkeypatch.setattr(sdk, "_duplicate_lfs_files", lambda *args, **kwargs: None)
    from huggingface_hub import _commit_api

    monkeypatch.setattr(
        _commit_api,
        "http_backoff",
        lambda *args, **kwargs: pytest.fail(
            "SDK unexpectedly attempted a network request"
        ),
    )
    actual = api.create_commit
    foreign = []

    def preupload(*, repo_id, additions, **kwargs):
        winner = actual(repo_id, operations=additions, commit_message="Foreign writer")
        foreign.append(winner.oid)
        for op in additions:
            op._upload_mode = "regular"
            op._remote_oid = op._local_oid

    monkeypatch.setattr(sdk, "preupload_lfs_files", preupload)

    def send(repo, **kw):
        if repo == STAGE and not foreign:
            return sdk.create_commit(repo, **kw)
        return actual(repo, **kw)

    api.create_commit = send
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        go(st, api)
    assert len(foreign) == 1 and not any(
        isinstance(op, CommitOperationDelete)
        for _, ops in api.operations[2:]
        for op in ops
    )


def test_daily_never_landed_ack_resumes_after_cold_pull(migration, monkeypatch):
    st, api = migration
    go(st, api)
    a.p.activate(st, release_id="to-s", cumulative=True, api=api)
    st = replace(st, hf_repos={**st.hf_repos, "state": "state"})
    api.create_repo("owner/state", private=True)
    monkeypatch.setattr(
        bundle, "load_secret", lambda *args, **kwargs: Secret("TESTKEY-not-real")
    )
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kwargs: [Secret("TESTKEY-not-real")]
    )
    collect = a.collect_batch

    def collecting(*args, **kwargs):
        with client() as http:
            return collect(*args, **kwargs, client=http)

    monkeypatch.setattr(a, "collect_batch", collecting)
    actual = api.create_commit
    refusals, publishing = [], []

    def refused(repo, **kw):
        if repo == PUBLIC:
            refusals.append(kw["commit_message"])
            request = httpx.Request("POST", "https://example.invalid")
            raise httpx.HTTPStatusError(
                "rate limited",
                request=request,
                response=httpx.Response(429, request=request),
            )
        return actual(repo, **kw)

    api.create_commit = refused

    def publish(*args, **kwargs):
        publishing.append(kwargs["job_id"])
        return publish_batch(*args, **kwargs, api=api)

    monkeypatch.setattr(daily, "publish_batch", publish)
    assert daily.daily_run(st, clock=lambda: NOW)["state"] == "failed"
    job = publishing[0]
    assert len(refusals) == 3
    with StateStore(st.state_db) as store:
        record = _load(store, job)["public"]
        assert (
            record["attempted"] and "sha" not in record and len(record["marker"]) == 32
        )
        assert record["marker"] in refusals[-1] and len(set(record["markers"])) == 3
    assert bundle.push(st, initial=True, api=api)["state"] == "saved"
    restored = replace(st, data_root=st.data_root.parent / "cold")
    assert bundle.pull(restored, api=api)["state"] == "restored"
    with StateStore(restored.state_db) as store:
        assert _load(store, job)["public"]["markers"] == record["markers"]
    assert daily.daily_run(restored, clock=lambda: NOW)["state"] == "stopped"
    daily.clear_stop(restored)
    api.create_commit = actual
    activate = a.p.activate
    monkeypatch.setattr(
        a.p,
        "activate",
        lambda settings, **kwargs: activate(settings, api=api, **kwargs),
    )
    # Existing frozen daily job resumes publication, not fresh collection.
    assert daily.daily_run(restored, clock=lambda: NOW)["state"] == "active"
    assert publishing == [job, job]


@pytest.mark.parametrize("window", ["before_request", "after_batch_receipt"])
def test_undo_receipt_boundaries_and_generic_guard(migration, monkeypatch, window):
    st, api = migration
    monkeypatch.setattr(s_recovery, "FORWARD_REPAIR_LIMIT", 0)
    corrupt_stage_overlap(api)
    if window == "before_request":
        base = _HubWriter._require_head
        calls = []

        def checked(self, expected):
            if self._restoration is not None:
                calls.append(expected)
                if len(calls) == 4:
                    raise KeyboardInterrupt()
            return base(self, expected)

        target, method, f = _HubWriter, "_require_head", checked
    else:
        target, method, f = (
            StateStore,
            "finish_promotion",
            lambda *args: (_ for _ in ()).throw(KeyboardInterrupt()),
        )
    with monkeypatch.context() as fault:
        fault.setattr(target, method, f)
        with pytest.raises(KeyboardInterrupt):
            go(st, api)
    n = len(api.commits)
    with StateStore(st.state_db) as store:
        j = _load(store, "to-s")
        undo = j["staging_undo"]
        assert undo["attempted"] and bool(undo.get("sha")) == (
            window == "after_batch_receipt"
        )
        assert store.pending_promotions() == ["to-s"]
        with pytest.raises(
            a.p.PipelineError, match="layout_s_resume_original_command_required"
        ):
            a.p._restore_public(st, store, "to-s", api)
        writer = a.p._publisher(
            st,
            api,
            staging=True,
            restoration=store._restoration_authority("to-s", STAGE),
        )
        with pytest.raises(PublishError, match="frozen S delete authority"):
            writer._restore_journal()
    with pytest.raises(a.p.PipelineError, match="layout_s_publication_rolled_back"):
        go(st, api)
    assert len(api.commits) == n + (window == "before_request")
    with StateStore(st.state_db) as store:
        assert not store.pending_promotions()


def test_legacy_publish_cannot_delete_s_after_migration(migration, monkeypatch):
    st, api = migration
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kwargs: [Secret("TESTKEY-not-real")]
    )
    monkeypatch.setattr(
        a.p, "load_secret", lambda *args, **kwargs: Secret("TESTKEY-not-real+/=")
    )
    from test_pipeline import collected

    collected(st, "old-queued")
    a.p.build(st, release_id="old-queued")
    preview = migrate_layout_s(st, release_id="to-s", api=api)
    assert preview["pending_legacy_releases"] == ["old-queued"]
    (block,) = preview["blockers"]
    assert (block["kind"], block["state"]) == ("legacy-release", "validated")
    assert "No approved retirement" in block["guidance"]
    assert block["next_commands"] == [
        "kapa-runtime publish --release-id old-queued",
        "kapa-runtime activate --release-id old-queued",
    ]
    with pytest.raises(
        a.p.PipelineError, match="layout_s_pending_legacy_releases"
    ) as refusal:
        go(st, api)
    assert refusal.value.blockers == preview["blockers"]
    assert not api.tags and len(api.commits) == 2
    with StateStore(st.state_db) as store:
        store.transition_release(
            "old-queued", "quarantined", {"reason": "fixture_retirement"}
        )
    go(st, api)
    a.p.activate(st, release_id="to-s", cumulative=True, api=api)
    collected(st, "wrong-command")
    a.p.build(st, release_id="wrong-command")
    before = len(api.commits)
    with pytest.raises(a.p.PipelineError, match="layout_s_legacy_writer_refused"):
        a.p.publish(st, release_id="wrong-command", api=api)
    for repo in (STAGE, PUBLIC):
        assert any(
            n.startswith("manifests/selection/") for n in api.repos[repo]["files"]
        )
    assert len(api.commits) == before


def test_cold_pull_after_manifest_before_ledger_finalization(migration, monkeypatch):
    st, api = migration
    st = replace(st, hf_repos={**st.hf_repos, "state": "state"})
    api.create_repo("owner/state", private=True)
    monkeypatch.setattr(
        bundle, "load_secret", lambda *args, **kwargs: Secret("TESTKEY-not-real")
    )
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kwargs: [Secret("TESTKEY-not-real")]
    )
    go(st, api)
    a.p.activate(st, release_id="to-s", cumulative=True, api=api)
    with client() as http:
        assert (
            a.collect_batch(st, job_id="day", client=http, clock=lambda: NOW)["state"]
            == "validated"
        )
    st.data_root.joinpath("daily").mkdir()
    st.data_root.joinpath("daily", "pending-job.txt").write_text("day")
    record_snapshot = StateStore.record_snapshot

    def fail(self, manifest, **kwargs):
        if manifest.get("release_id") == "day" and manifest.get("staging_revision"):
            raise KeyboardInterrupt()
        return record_snapshot(self, manifest, **kwargs)

    with monkeypatch.context() as fault:
        fault.setattr(StateStore, "record_snapshot", fail)
        with pytest.raises(KeyboardInterrupt):
            publish_batch(st, job_id="day", api=api)
    assert a.p._read_manifest(st.manifests_dir / "day.json")["state"] == "published"
    with StateStore(st.state_db) as store:
        assert store.get_release("day")["state"] == "validated"
        assert _load(store, "day")["final_manifest"]["state"] == "published"
    assert bundle.push(st, initial=True, api=api)["state"] == "saved"
    restored = replace(st, data_root=st.data_root.parent / "cold-finalization")
    assert bundle.pull(restored, api=api)["state"] == "restored"
    assert publish_batch(restored, job_id="day", api=api)["state"] == "published"


def test_cleanup_receipt_rebinds_unattempted_parent_after_overlap_repair(
    migration, monkeypatch
):
    st, api = migration
    replace_files = _HubWriter._replace_files
    blocked, submitted = [], []

    def fault(self, *args, **kwargs):
        if self.repo_id == STAGE and kwargs.get("folder_deletes"):
            if not blocked:
                blocked.append(kwargs["expected_parent"])
                raise PublishError("transient read", reason="hub_network")
            sha = replace_files(self, *args, **kwargs)
            submitted.append((sha, kwargs["expected_parent"]))
            raise KeyboardInterrupt()
        return replace_files(self, *args, **kwargs)

    monkeypatch.setattr(_HubWriter, "_replace_files", fault)
    with pytest.raises(PublishError, match="transient read"):
        go(st, api)
    sha = blocked[0]
    files = api.repos[STAGE]["files"]
    n = next(n for n in files if n.startswith("manifests/selection/"))
    files[n] = api.history[(STAGE, sha)][n] = b"corrupt"
    with pytest.raises(KeyboardInterrupt):
        go(st, api)
    with StateStore(st.state_db) as store:
        j = _load(store, "to-s")
        cleanup = j["staging_cleanup"]
        assert cleanup["parent"] == submitted[0][1] == j["staging_repair"]["sha"] != sha
        assert cleanup["attempted"] and not cleanup.get("sha")
    assert go(st, api)["state"] == "published"


def test_late_first_submission_wins_second_cas(migration):
    settings, api = migration
    actual = api.create_commit
    attempts = []

    def submit(repo, **kwargs):
        if repo == STAGE and len(attempts) < 2:
            attempts.append(kwargs)
            if len(attempts) == 1:
                raise KeyboardInterrupt()
            # First submission lands *after* attempt two has persisted its new
            # marker. CAS rejects the new submission. The old marker still wins.
            actual(repo, **attempts[0])
            raise PublishError("CAS conflict")
        return actual(repo, **kwargs)

    api.create_commit = submit
    with pytest.raises(KeyboardInterrupt):
        go(settings, api)
    assert go(settings, api)["state"] == "published"
    assert attempts[0]["commit_message"] != attempts[1]["commit_message"]
    assert attempts[0]["parent_commit"] == attempts[1]["parent_commit"]
    assert len(api.commits) == 6


def test_three_strikes_count_only_identical_category(tmp_path):
    from kapa_runtime.releases.batch import _save

    def category(reason):
        try:
            raise PublishError("one site", reason=reason)
        except PublishError as exc:
            return s_recovery.error_category(exc)

    with StateStore(tmp_path / "store") as store:
        store.migrate_jobs()
        store._connection.execute(
            "CREATE TABLE batch_publications (job_id TEXT PRIMARY KEY,data TEXT,digest TEXT)"
        )
        journal = {"kind": "layout-s"}
        _save(store, "job", journal)
        for reason in ("local_scan", "hub_metadata_invalid", "unknown"):
            s_recovery.verification_failure(
                store, "job", journal, "public", "a" * 40, category(reason)
            )
            assert journal["verification_failures"]["public"]["count"] == 1
        assert "operator_review" not in _load(store, "job")
        s_recovery.verification_failure(
            store, "job", journal, "public", "a" * 40, category("unknown")
        )
        with pytest.raises(
            a.p.PipelineError, match="layout_s_operator_review_required"
        ):
            s_recovery.verification_failure(
                store, "job", journal, "public", "a" * 40, category("unknown")
            )
        assert _load(store, "job")["operator_review"]


@pytest.mark.parametrize("layer", ["durable", "pinned-root"])
@pytest.mark.parametrize("staging", [False, True])
def test_generic_legacy_restore_rejects_s_binding(migration, layer, staging):
    settings, api = migration
    repo = STAGE if staging else PUBLIC
    with StateStore(settings.state_db) as store:
        if layer == "durable":
            store._connection.execute(
                "CREATE TABLE layout_s_destinations (repo_id TEXT PRIMARY KEY)"
            )
            store._connection.execute(
                "INSERT INTO layout_s_destinations VALUES (?)", (repo,)
            )
        else:
            api.create_commit(
                repo,
                operations=[
                    CommitOperationAdd(
                        path_in_repo="manifests/release.json",
                        path_or_fileobj=b'{"schema_version":"kapa-runtime-release/3"}',
                    )
                ],
            )
        sha = api.repos[repo]["sha"]
        store.save_promotion(
            "A", dict(repo_id=repo, public_commit_sha=sha, restore_payloads={})
        )
        authority = store._restoration_authority("A", repo)
        writer = a.p._publisher(settings, api, staging=staging, restoration=authority)
        with pytest.raises(PublishError) as error:
            writer._restore_journal()
        assert error.value.reason == "layout_s_legacy_writer_refused"
        if not staging:
            with pytest.raises(PublishError) as error:
                a.p._restore_public(settings, store, "A", api)
            assert error.value.reason == "layout_s_legacy_writer_refused"
        assert api.repos[repo]["sha"] == sha and store.pending_promotions() == ["A"]


@pytest.mark.parametrize(
    "shape", ["valid", "missing-parent", "wrong-head", "duplicate", "bad-id"]
)
def test_cas_marker_requires_well_formed_pinned_linear_history(tmp_path, shape):
    from types import SimpleNamespace
    from test_layout_s_round2 import simple_writer
    from kapa_runtime.releases.hf import _commit_title

    api, writer, _, head = simple_writer()
    parent, marker = "a" * 40, "d" * 32
    ids = dict(
        valid=[head, parent],
        **{
            "missing-parent": [head],
            "wrong-head": [parent, head],
            "duplicate": [head, parent, head],
            "bad-id": [head, parent, "invalid"],
        },
    )[shape]

    def commits(repo, *, revision, **kwargs):
        assert revision == head and repo == writer.repo_id
        return [
            SimpleNamespace(commit_id=oid, title=_commit_title(marker)) for oid in ids
        ]

    api.list_repo_commits = commits
    if shape in ("wrong-head", "missing-parent"):
        with pytest.raises(PublishError) as error:
            writer._proves_attempt(head, parent, [marker])
        assert error.value.reason == "layout_s_history_inconclusive"
    else:
        assert writer._proves_attempt(head, parent, [marker])  # tail ignored
    with pytest.raises(ValueError, match="unsupported"):
        api.repo_info(writer.repo_id, revision=head + "^1")


def test_unpublished_built_job_is_listed_before_cutover(migration):
    settings, api = migration
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        store._connection.execute(
            "INSERT INTO collection_jobs VALUES ('frozen-v2','built','{}')"
        )
    assert migrate_layout_s(settings, release_id="to-s", api=api)[
        "pending_legacy_releases"
    ] == ["frozen-v2"]
    with pytest.raises(a.p.PipelineError, match="layout_s_pending_legacy_releases"):
        go(settings, api)
    assert not api.tags and len(api.commits) == 2


def test_old_attempted_cleanup_parent_cannot_be_rebased(migration, monkeypatch):
    from kapa_runtime.releases.batch import _save

    settings, api = migration
    actual = api.create_commit

    def interrupted(repo, **kwargs):
        if repo == STAGE and any(
            isinstance(op, CommitOperationDelete) for op in kwargs["operations"]
        ):
            raise KeyboardInterrupt()
        return actual(repo, **kwargs)

    api.create_commit = interrupted
    with pytest.raises(KeyboardInterrupt):
        go(settings, api)
    with StateStore(settings.state_db) as store:
        journal = _load(store, "to-s")
        assert journal["staging_cleanup"]["attempted"]
        journal["staging_cleanup"]["parent"] = journal["staging"]["parent"]
        _save(store, "to-s", journal)
    api.create_commit = actual
    before = len(api.commits)
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        go(settings, api)
    with StateStore(settings.state_db) as store:
        assert (
            _load(store, "to-s")["operator_review"]["reason"]
            == "cleanup_parent_changed"
        )
    assert len(api.commits) == before
