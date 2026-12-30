# SPDX-License-Identifier: AGPL-3.0-only
from dataclasses import replace
import hashlib
import json
from unittest.mock import Mock

import pytest
from huggingface_hub import CommitOperationAdd

from kapa_runtime import accumulation as a
from kapa_runtime.credentials import Secret
from kapa_runtime.releases.batch import _observation_index, publish_batch
from kapa_runtime.releases.hf import _HubWriter, PublishError
from kapa_runtime.releases.manifest import dump_manifest, manifest_digest
from kapa_runtime.releases.spool import Spool, inventory_digest
from kapa_runtime.storage.state import StateStore
from test_accumulation import setup as _setup_fixture, client, NOW
from test_public_promotion import MultiRepoApi

setup = _setup_fixture


@pytest.fixture
def publication(setup, monkeypatch, request):
    namespace = getattr(request, "param", "owner")
    legacy_card = namespace == "legacy-card"
    edition = {"edition-2": 2, "edition-4": 4}.get(namespace, 1)
    if legacy_card or edition >= 2:
        namespace = "owner"
    settings = replace(
        setup,
        hf_namespace=namespace,
        hf_repos={"market": "data"},
        hf_visibilities={"market": "public"},
        market_card_edition=edition,
    )
    api = MultiRepoApi()
    for repo, private in [
        (f"{namespace}/data", False),
        (f"{namespace}/data-staging", True),
    ]:
        api.create_repo(repo, private=private)
    parent = a.p._read_manifest(settings.active_manifest)
    if namespace == "same-parser":
        parent["parser_version"] = a.adapter.PARSER_VERSION
    payloads = {
        f["path"]: (settings.snapshots_dir / "A" / f["path"]).read_bytes()
        for part in parent["selected_partitions"]
        for f in part["files"]
    }
    payloads["README.md"] = (
        b"---\nlicense: other\nlicense_name: data-go-kr-terms\n---\n# Legacy fixture\n"
    )
    parent["files"] = [
        dict(
            path="README.md",
            sha256=hashlib.sha256(payloads["README.md"]).hexdigest(),
            rows=0,
        )
    ]
    (settings.snapshots_dir / "A" / "README.md").write_bytes(payloads["README.md"])
    for repo in api.repos:
        api.create_commit(
            repo,
            operations=[
                CommitOperationAdd(path_in_repo=n, path_or_fileobj=b)
                for n, b in payloads.items()
            ],
        )
    parent["state"] = "published"
    parent["github_revisions"] = {"kapanet-dev/kapa_runtime": "a" * 40}
    parent["hugging_face_revisions"] = [
        dict(
            repo_id=f"{namespace}/data",
            commit_sha=api.repos[f"{namespace}/data"]["sha"],
        )
    ]
    parent["staging_revision"] = dict(
        repo_id=f"{namespace}/data-staging",
        commit_sha=api.repos[f"{namespace}/data-staging"]["sha"],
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
        name = settings.hf_repos["market"]
        return _HubWriter(
            api,
            settings.hf_namespace,
            settings.hf_staging_names.get("market", name + "-staging")
            if staging
            else name,
            role="market",
            expected_visibility="private" if staging else "public",
            terms_evidence=a._terms(a.p._policy(settings)),
            restoration=kwargs.get("restoration"),
            secret_values=lambda: [Secret("TESTKEY-not-real")],
        )

    monkeypatch.setattr(a.p, "_publisher", writer)
    with monkeypatch.context() as renderer, client() as http:
        if legacy_card:
            renderer.setattr(
                a,
                "_dataset_card",
                lambda *args, **kwargs: (
                    "# Cumulative market observations\n\nFrozen historical card fixture.\n"
                ),
            )
        result = a.collect_batch(settings, job_id="B", client=http, clock=lambda: NOW)
    assert result["state"] == "validated", result
    return settings, api


def test_frozen_batch_publication(publication):
    settings, api = publication
    result = publish_batch(settings, job_id="B", dry_run=True, api=api)
    assert result["staging"]["ops"] == 6
    assert result["public"]["ops"] == 6
    assert len(api.commits) == 2
    repo = f"{settings.hf_namespace}/data"
    prev_revision = api.repos[repo]["sha"]
    prev_card = api.history[(repo, prev_revision)]["README.md"]
    assert prev_card.startswith(b"---\nlicense: other\n")
    result = publish_batch(settings, job_id="B", api=api)
    assert result["state"] == "published"
    assert len(api.commits) == 4
    assert api.repos[repo]["files"]["README.md"].startswith(b"---\nlicense: agpl-3.0\n")
    assert api.history[(repo, prev_revision)]["README.md"] == prev_card
    with StateStore(settings.state_db) as store:
        assert store.get_release("B")["state"] == "published"
        assert (
            store._connection.execute(
                "SELECT state FROM collection_jobs WHERE job_id='B'"
            ).fetchone()[0]
            == "published"
        )
    assert publish_batch(settings, job_id="B", api=api) == result
    assert len(api.commits) == 4


def test_publication_journal_blob_verified(tmp_path):
    from kapa_runtime.releases.batch import _save, _load

    with StateStore(tmp_path / "state.sqlite") as store:
        store._connection.execute(
            "CREATE TABLE batch_publications "
            "(job_id TEXT PRIMARY KEY,data TEXT,digest TEXT)"
        )
        document = {
            "manifest": {
                "quality": {
                    "terms_basis": "Free redistribution: https://www.data.go.kr/catalog/15126469/openapi.json; reviewed_at=2026-11-10"
                }
            }
        }
        _save(store, "job", document)
        raw = store._connection.execute(
            "SELECT data FROM batch_publications"
        ).fetchone()[0]
        assert "https://" not in raw
        assert _load(store, "job") == document
        descriptor = json.loads(raw)["document_blob"]
        blob = store.path.parent / "publication-spool" / descriptor["sha256"]
        payload = blob.read_bytes()
        blob.write_bytes(b" " + payload[1:])
        with pytest.raises(PublishError, match="digest"):
            _load(store, "job")


def test_spool_corruption(tmp_path):
    spool = Spool(tmp_path / "spool")
    entries = spool.freeze({"README.md": b"hello"})
    api = MultiRepoApi()
    writer = _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
    )
    assert spool.replay(entries, inventory_digest(entries), writer) == {
        "README.md": b"hello"
    }
    (spool.root / entries[0]["sha256"]).write_bytes(b"other")
    with pytest.raises(PublishError, match="digest"):
        spool.replay(entries, inventory_digest(entries), writer)


def test_delta_refuses_rogue_and_tombstone(tmp_path):
    api = MultiRepoApi()
    api.create_repo("owner/data", private=True)
    api.create_commit(
        "owner/data",
        operations=[CommitOperationAdd(path_in_repo="rogue", path_or_fileobj=b"x")],
    )
    writer = _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
    )
    head = api.repos["owner/data"]["sha"]
    with pytest.raises(PublishError, match="tombstone required"):
        writer._delta_plan({}, head, tmp_path)
    with pytest.raises(PublishError, match="resurrection"):
        writer._delta_plan({"rogue": b"x"}, head, tmp_path, ["rogue"])
    ops, count = writer._delta_plan({"rogue": b"x"}, head, tmp_path)
    assert not ops and count == dict(bytes=0, ops=0, files=1)
    ops, count = writer._delta_plan({}, head, tmp_path, ["rogue"])
    assert len(ops) == 1


@pytest.mark.parametrize("crash", [False, True])
def test_lost_response(publication, crash):
    settings, api = publication
    original = api.create_commit
    fired = False

    def lost(repo, **kwargs):
        nonlocal fired
        result = original(repo, **kwargs)
        if repo == "owner/data" and not fired:
            fired = True
            if crash:
                raise KeyboardInterrupt()
            raise OSError("lost response")
        return result

    api.create_commit = lost
    if crash:
        with pytest.raises(KeyboardInterrupt):
            publish_batch(settings, job_id="B", api=api)
    result = publish_batch(settings, job_id="B", api=api)
    assert result["state"] == "published"
    assert len(api.commits) == 4


def forbid_hub_writes(api, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unexpected Hub write during recovery")

    for name in (
        "create_repo",
        "create_commit",
        "create_tag",
        "delete_tag",
        "delete_repo",
        "update_repo_settings",
    ):
        monkeypatch.setattr(api, name, forbidden, raising=False)


@pytest.mark.parametrize(
    "damage,code",
    [
        ("missing", "publication_target_unavailable"),
        ("renamed", "publication_target_changed"),
    ],
)
def test_v2_journal_never_creates_resume_targets(
    publication, monkeypatch, damage, code
):
    settings, api = publication

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    with monkeypatch.context() as fault:
        fault.setattr(api, "create_commit", interrupt)
        with pytest.raises(KeyboardInterrupt):
            publish_batch(settings, job_id="B", api=api)
    if damage == "missing":
        del api.repos["owner/data-staging"]
    else:
        settings = replace(settings, hf_staging_names={"market": "other-staging"})
    forbid_hub_writes(api, monkeypatch)
    with pytest.raises(a.p.PipelineError, match="^" + code + "$"):
        publish_batch(settings, job_id="B", api=api)


@pytest.mark.parametrize("method", ["repo_info", "list_repo_files"])
@pytest.mark.parametrize(
    "status,reason",
    [(429, "hub_rate_limited"), (503, "hub_server"), (None, "hub_network")],
)
def test_v2_target_preflight_preserves_transient_reason(
    tmp_path, monkeypatch, method, status, reason
):
    import httpx
    from kapa_runtime.releases.batch import _existing_v2_targets

    api = MultiRepoApi()
    api.create_repo("owner/staging", private=True)

    def secrets():
        return [Secret("TESTKEY-not-real")]

    staging = _HubWriter(api, "owner", "staging", role="market", secret_values=secrets)
    public = _HubWriter(api, "owner", "market", role="market", secret_values=secrets)
    journal = dict(staging=dict(repo=staging.repo_id), public=dict(repo=public.repo_id))

    def unavailable(*args, **kwargs):
        if status is None:
            raise httpx.ConnectTimeout("private diagnostic")
        request = httpx.Request("GET", "https://example.invalid")
        raise httpx.HTTPStatusError(
            "private diagnostic",
            request=request,
            response=httpx.Response(status, request=request),
        )

    monkeypatch.setattr(api, method, unavailable)
    forbid_hub_writes(api, monkeypatch)
    with (
        StateStore(tmp_path / "ledger.sqlite") as store,
        pytest.raises(PublishError) as error,
    ):
        _existing_v2_targets(store, journal, staging, public, tmp_path / "cache")
    assert (
        error.value.reason == reason
        and str(error.value) == "Publication target check failed"
    )


@pytest.mark.parametrize(
    "publication", ["owner", "legacy-card", "edition-2", "edition-4"], indirect=True
)
def test_rate_limit_stops_and_resumes(publication, monkeypatch):
    import httpx

    settings, api = publication
    original = api.create_commit
    calls, waits = [], []

    def limited(*args, **kwargs):
        calls.append(1)
        response = httpx.Response(
            429,
            headers={"Retry-After": "2"},
            request=httpx.Request("POST", "https://example.invalid"),
        )
        raise httpx.HTTPStatusError("rate", request=response.request, response=response)

    api.create_commit = limited
    with pytest.raises(PublishError, match="exhausted"):
        publish_batch(settings, job_id="B", api=api, sleep=waits.append)
    assert len(calls) == 3 and waits == [2, 2]
    api.create_commit = original
    path = settings.snapshots_dir / "B" / "README.md"
    frozen = path.read_bytes()
    assert ("## 파일 구성".encode("utf-8") in frozen) == (
        settings.market_card_edition >= 2
    )
    if settings.market_card_edition == 4:
        assert b"config_name: sale" in frozen and b"config_name: rent" in frozen
        assert b"load_dataset(" not in frozen and b"data_files: []" not in frozen
    path.write_bytes(frozen + b"changed")
    with pytest.raises(a.p.PipelineError, match="local_hash_mismatch"):
        publish_batch(settings, job_id="B", api=api)
    assert len(api.commits) == 2
    path.write_bytes(frozen)

    def no_render(*args, **kwargs):
        pytest.fail("resuming a frozen v2 publication must not render a new card")

    monkeypatch.setattr(a, "_dataset_card", no_render)
    resumed = replace(
        settings, market_card_edition=2 if settings.market_card_edition == 1 else 1
    )
    assert publish_batch(resumed, job_id="B", api=api)["state"] == "published"
    assert api.repos["owner/data"]["files"]["README.md"] == frozen


def test_journal_corruption_blocks_replay(publication):
    settings, api = publication
    original = api.create_commit
    api.create_commit = lambda *args, **kwargs: (_ for _ in ()).throw(
        KeyboardInterrupt()
    )
    with pytest.raises(KeyboardInterrupt):
        publish_batch(settings, job_id="B", api=api)
    with StateStore(settings.state_db) as store:
        store._connection.execute("UPDATE batch_publications SET data='{}'")
    api.create_commit = original
    with pytest.raises(PublishError, match="corrupt"):
        publish_batch(settings, job_id="B", api=api)
    assert len(api.commits) == 2


def test_parent_changed_before_commit(publication, monkeypatch):
    settings, api = publication
    from kapa_runtime.releases import batch

    original = batch.check_parent
    calls = []

    def check(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise ValueError("Parent changed")
        return original(*args, **kwargs)

    monkeypatch.setattr(batch, "check_parent", check)
    with pytest.raises(ValueError, match="Parent changed"):
        publish_batch(settings, job_id="B", api=api)
    assert len(api.commits) == 2


def test_operation_cap(tmp_path):
    api = MultiRepoApi()
    api.create_repo("owner/data", private=True)
    writer = _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
    )
    with pytest.raises(PublishError, match="cap"):
        writer._delta_plan(
            {f"files/{i}.txt": b"x" for i in range(501)}, "a" * 40, tmp_path
        )


def test_cached_publication_and_activation(publication, monkeypatch):
    from types import SimpleNamespace
    from kapa_runtime.releases.verification import VerificationSession

    settings, api = publication
    original_writer = a.p._publisher
    original_metadata = api.get_paths_info

    def cached_writer(settings, *args, **kwargs):
        result = original_writer(settings, *args, **kwargs)
        result.verification_session = VerificationSession(
            settings.cache_dir / "verified-content"
        )
        return result

    def metadata(repo, paths, **kwargs):
        infos = original_metadata(repo, paths, **kwargs)
        for info in infos:
            payload = api.history[(repo, kwargs["revision"])][info.path]
            info.lfs = SimpleNamespace(
                sha256=hashlib.sha256(payload).hexdigest(), size=len(payload)
            )
        return infos

    api.get_paths_info = metadata
    monkeypatch.setattr(a.p, "_publisher", cached_writer)
    monkeypatch.setattr(a.p, "_verify_workspace", lambda *args: None)
    parents = {repo: dict(state["files"]) for repo, state in api.repos.items()}
    publish_batch(settings, job_id="B", api=api)
    for repo, state in api.repos.items():
        changed = {
            name
            for name, value in state["files"].items()
            if parents[repo].get(name) != value
        }
        checked = {
            name
            for downloaded_repo, sha, name in api.downloads
            if downloaded_repo == repo and sha == state["sha"]
        }
        assert (
            changed <= checked
        )  # New content reread independently at BOTH exact commits.
        assert checked - changed <= set(parents[repo]) - changed
        assert len(checked - changed) <= 2  # Bounded default unchanged-file probes.
    api.downloads.clear()
    a.p.activate(settings, release_id="B", api=api, cumulative=True)
    assert (
        len(api.downloads) == 2
    )  # Fresh verify probes two; head check reuses pinned evidence.
    # An absent LFS proof in a fresh invocation takes the full-download path.
    api.get_paths_info = original_metadata
    a.p.activate(settings, release_id="B", api=api, cumulative=True)
    assert api.downloads


def test_publish_activate_reobserve_rollback(publication, monkeypatch):
    settings, api = publication
    monkeypatch.setattr(a.p, "_verify_workspace", lambda *args: None)
    publish_batch(settings, job_id="B", api=api)
    with StateStore(settings.state_db) as store:
        m = a.p._trusted_published_manifest(settings, store, "B")
        w = a.p._publisher(settings, api)
        report = w.verify(
            m["hugging_face_revisions"][0]["commit_sha"],
            m,
            settings.cache_dir / "debug",
            previous_files=a.p._previous_repo_files(
                settings, store, w.repo_id, as_of="B"
            ),
            evidence_store=store,
        )
        assert report.passed, report.errors
    a.p.activate(settings, release_id="B", api=api, cumulative=True)
    before = a.p._read_manifest(settings.active_manifest)
    with client() as http:
        assert (
            a.collect_batch(settings, job_id="C", client=http, clock=lambda: NOW)[
                "state"
            ]
            == "validated"
        )
    publish_batch(settings, job_id="C", api=api)
    a.p.activate(settings, release_id="C", api=api, cumulative=True)
    after = a.p._read_manifest(settings.active_manifest)
    assert before["coverage"] == after["coverage"]
    a.p.rollback(settings, api=api, cumulative=True)
    assert a.p._read_manifest(settings.active_manifest)["release_id"] == "B"


@pytest.mark.parametrize("restore_fails", [False, True])
def test_public_verification_failure_restores_or_blocks(
    publication, monkeypatch, restore_fails
):
    settings, api = publication
    original = _HubWriter.verify

    def failed(self, sha, manifest, *args, **kwargs):
        report = original(self, sha, manifest, *args, **kwargs)
        if self.repo_id == "owner/data" and manifest["release_id"] == "B":
            return replace(report, errors=("synthetic_failure",))
        return report

    monkeypatch.setattr(_HubWriter, "verify", failed)
    commit = api.create_commit

    def restoring(repo, **kwargs):
        if restore_fails and repo == "owner/data" and len(api.commits) >= 4:
            raise OSError("restore failed")
        return commit(repo, **kwargs)

    api.create_commit = restoring
    before = dict(api.repos["owner/data"]["files"])
    with pytest.raises((a.p.PipelineError, OSError)):
        publish_batch(settings, job_id="B", api=api)
    with StateStore(settings.state_db) as store:
        assert bool(store.pending_promotions()) == restore_fails
        assert (
            bool(
                store._connection.execute("SELECT 1 FROM batch_publications").fetchone()
            )
            == restore_fails
        )
    if not restore_fails:
        assert api.repos["owner/data"]["files"] == before


@pytest.fixture
def pending_batch_restore(publication, monkeypatch):
    settings, api = publication
    verify = _HubWriter.verify

    def failed(self, sha, manifest, *args, **kwargs):
        report = verify(self, sha, manifest, *args, **kwargs)
        if self.repo_id == "owner/data" and manifest["release_id"] == "B":
            return replace(report, errors=("fixture",))
        return report

    def interrupt(self):
        raise KeyboardInterrupt

    with monkeypatch.context() as fault:
        fault.setattr(_HubWriter, "verify", failed)
        fault.setattr(_HubWriter, "_restore_journal", interrupt)
        with pytest.raises(KeyboardInterrupt):
            publish_batch(settings, job_id="B", api=api)
    return settings, api


@pytest.mark.parametrize("command", ["publish", "activate"])
@pytest.mark.parametrize(
    "damage", ["missing_table", "missing_row", "wrong_inventory", "wrong_sha"]
)
def test_batch_restore_checks_journals_before_writing(
    pending_batch_restore, command, damage
):
    from kapa_runtime.releases.batch import _load, _save

    settings, api = pending_batch_restore
    with StateStore(settings.state_db) as store:
        promotion = store.promotion("B")
        release = store.get_release("B")
        if damage == "missing_table":
            store._connection.execute("DROP TABLE batch_publications")
        elif damage == "missing_row":
            store._connection.execute("DELETE FROM batch_publications")
        else:
            journal = _load(store, "B")
            if damage == "wrong_sha":
                journal["public"]["sha"] = "f" * 40
            else:
                journal.update(restore=[], restore_digest=inventory_digest([]))
            _save(store, "B", journal)
    active = settings.active_manifest.read_bytes()
    commits = len(api.commits)
    code = (
        "public_restore_batch_journal_required"
        if damage.startswith("missing")
        else "public_restore_journal_mismatch"
    )
    with pytest.raises(a.p.PipelineError, match="^" + code + "$"):
        getattr(a.p, command)(settings, release_id="B", api=api)
    assert len(api.commits) == commits
    assert settings.active_manifest.read_bytes() == active
    with StateStore(settings.state_db) as store:
        assert store.get_release("B") == release and store.promotion("B") == promotion
        assert (
            store._connection.execute(
                "SELECT state FROM collection_jobs WHERE job_id='B'"
            ).fetchone()[0]
            == "built"
        )


@pytest.mark.parametrize(
    "blocked", [False, True], ids=["built", "blocked-before-journal-cleanup"]
)
def test_old_restoration_receipt_requires_review(
    pending_batch_restore, monkeypatch, capsys, blocked
):
    from kapa_runtime import cli

    settings, api = pending_batch_restore
    # Reproduce the old checkpoint: actual restore CAS acknowledged, but only
    # the new HEAD (not the original candidate) was saved in the promotion.
    with StateStore(settings.state_db) as store:
        pending = store.promotion("B")
        authority = store._restoration_authority("B", pending["repo_id"])
        writer = a.p._publisher(settings, api, restoration=authority)
        pending["public_commit_sha"] = writer._restore_journal()
        store.save_promotion("B", pending)
        if blocked:
            store.transition_release(
                "B", "quarantined", {"reason": "public_verification_failed_restored"}
            )
            store._connection.execute(
                "UPDATE collection_jobs SET state='blocked' WHERE job_id='B'"
            )
        before = list(store._connection.iterdump())
    active = settings.active_manifest.read_bytes()
    forbid_hub_writes(api, monkeypatch)
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *args: settings)
    assert cli.main(["activate", "--release-id", "B"]) == 1
    assert json.loads(capsys.readouterr().out) == dict(
        status="error",
        error_code="public_restore_journal_mismatch",
        reason="public_restore_receipt_ambiguous",
    )
    with StateStore(settings.state_db) as store:
        assert list(store._connection.iterdump()) == before
    assert settings.active_manifest.read_bytes() == active


def test_blocked_batch_with_matching_candidate_cannot_restore(
    pending_batch_restore, monkeypatch
):
    settings, api = pending_batch_restore
    with StateStore(settings.state_db) as store:
        store._connection.execute(
            "UPDATE collection_jobs SET state='blocked' WHERE job_id='B'"
        )
        before = list(store._connection.iterdump())
    forbid_hub_writes(api, monkeypatch)
    with pytest.raises(
        a.p.PipelineError, match="^public_restore_journal_mismatch$"
    ) as error:
        a.p.activate(settings, release_id="B", api=api)
    assert not isinstance(error.value, a.p.AmbiguousRestoreReceipt)
    with StateStore(settings.state_db) as store:
        assert list(store._connection.iterdump()) == before


def test_batch_restore_cleanup_is_atomic(pending_batch_restore):
    import sqlite3

    settings, api = pending_batch_restore
    with StateStore(settings.state_db) as store:
        release = store.get_release("B")
        store._connection.execute(
            "CREATE TRIGGER cleanup_fault BEFORE DELETE ON batch_publications "
            "BEGIN SELECT RAISE(ABORT, 'cleanup fault'); END"
        )
    with pytest.raises(sqlite3.IntegrityError, match="cleanup fault"):
        a.p.activate(settings, release_id="B", api=api)
    count = len(api.commits)
    with StateStore(settings.state_db) as store:
        assert (
            store.promotion("B")["public_commit_sha"] == api.repos["owner/data"]["sha"]
        )
        assert store.get_release("B") == release
        assert (
            store._connection.execute(
                "SELECT state FROM collection_jobs WHERE job_id='B'"
            ).fetchone()[0]
            == "built"
        )
        assert store._connection.execute(
            "SELECT 1 FROM batch_publications WHERE job_id='B'"
        ).fetchone()
        store._connection.execute("DROP TRIGGER cleanup_fault")
    with pytest.raises(
        a.p.PipelineError, match="^public_promotion_restored_quarantined$"
    ):
        a.p.activate(settings, release_id="B", api=api)
    assert len(api.commits) == count
    with StateStore(settings.state_db) as store:
        assert (
            store.promotion("B") is None
            and store.get_release("B")["state"] == "quarantined"
        )
        assert (
            store._connection.execute(
                "SELECT state FROM collection_jobs WHERE job_id='B'"
            ).fetchone()[0]
            == "blocked"
        )
        assert not store._connection.execute(
            "SELECT 1 FROM batch_publications WHERE job_id='B'"
        ).fetchone()


def test_private_visibility_refusal(publication):
    settings, api = publication
    api.repos["owner/data-staging"]["private"] = False
    with pytest.raises(PublishError, match="visibility"):
        publish_batch(settings, job_id="B", api=api)
    assert len(api.commits) == 2


def test_commit_operation_counts_and_full_verification(publication):
    settings, api = publication
    original = api.create_commit
    counts = []

    def commit(repo, *, operations, **kwargs):
        counts.append((repo, len(operations)))
        return original(repo, operations=operations, **kwargs)

    api.create_commit = commit
    result = publish_batch(settings, job_id="B", api=api)
    assert counts == [("owner/data-staging", 6), ("owner/data", 6)]
    sha = result["commit_sha"]
    downloaded = {
        name for repo, rev, name in api.downloads if repo == "owner/data" and rev == sha
    }
    assert downloaded == set(api.repos["owner/data"]["files"])


@pytest.mark.parametrize(
    "name,payload", [("TESTKEY-not-real.txt", b"ok"), ("file.txt", b"TESTKEY-not-real")]
)
def test_delta_secret_refusal(tmp_path, name, payload):
    api = MultiRepoApi()
    api.create_repo("owner/data", private=True)
    writer = _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
    )
    with pytest.raises(PublishError):
        writer._delta_plan({name: payload}, "a" * 40, tmp_path)
    assert not api.commits


def test_delta_byte_cap(tmp_path):
    class AdvertisedBytes(bytes):
        def __len__(self):
            return 512 * 1024 * 1024 + 1

    api = MultiRepoApi()
    api.create_repo("owner/data", private=True)
    writer = _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
    )
    with pytest.raises(PublishError, match="cap"):
        writer._delta_plan({"large.txt": AdvertisedBytes(b"x")}, "a" * 40, tmp_path)


def test_remote_head_race(publication):
    settings, api = publication

    def race(repo, *, parent_commit, **kwargs):
        assert parent_commit == api.repos[repo]["sha"]
        api.repos[repo]["sha"] = "f" * 40
        api.history[(repo, "f" * 40)] = {"rogue.txt": b"other writer"}
        raise OSError("parent changed")

    api.create_commit = race
    with pytest.raises(PublishError):
        publish_batch(settings, job_id="B", api=api)
    assert len(api.commits) == 2


@pytest.mark.parametrize("publication", ["pacappkor"], indirect=True)
def test_pending_batch_journal_refuses_namespace_switch_before_hub_calls(
    publication, monkeypatch
):
    settings, api = publication

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    with monkeypatch.context() as fault:
        fault.setattr(api, "create_commit", interrupt)
        with pytest.raises(KeyboardInterrupt):
            publish_batch(settings, job_id="B", api=api)
    switched = replace(settings, hf_namespace="kapanet-dev")

    def unexpected(*args, **kwargs):
        pytest.fail("target refusal must precede all Hub calls")

    with monkeypatch.context() as fault:
        forbid_hub_writes(api, fault)
        fault.setattr(api, "repo_info", unexpected)
        with pytest.raises(a.p.PipelineError, match="^publication_target_changed$"):
            publish_batch(switched, job_id="B", api=api)
    assert publish_batch(settings, job_id="B", api=api)["state"] == "published"


@pytest.mark.parametrize("publication", ["pacappkor", "kapanet-dev"], indirect=True)
def test_frozen_batch_card_uses_configured_namespace(publication):
    settings, api = publication
    assert publish_batch(settings, job_id="B", api=api)["state"] == "published"
    repo_id = f"{settings.hf_namespace}/data"
    readme = api.repos[repo_id]["files"]["README.md"]
    assert f"[{repo_id}](https://huggingface.co/datasets/{repo_id})".encode() in readme
    published = a.p._read_manifest(settings.manifests_dir / "B.json")
    assert (
        next(
            entry["sha256"]
            for entry in published["files"]
            if entry["path"] == "README.md"
        )
        == hashlib.sha256(readme).hexdigest()
    )


@pytest.mark.parametrize("publication", ["pacappkor"], indirect=True)
def test_after_cutover_baselines_activation_publication_and_rollback(
    publication, monkeypatch
):
    from kapa_runtime.releases.publish_s import _baseline

    settings, api = publication
    monkeypatch.setattr(a.p, "_verify_workspace", lambda *args: None)
    published = publish_batch(settings, job_id="B", api=api)
    before = (settings.manifests_dir / "B.json").read_bytes()
    for repo in tuple(api.repos):
        new_repo = repo.replace("pacappkor/", "kapanet-dev/", 1)
        api.repos[new_repo] = api.repos.pop(repo)
        for (rid, sha), tree in list(api.history.items()):
            if rid == repo:
                api.history[(new_repo, sha)] = tree
    settings = replace(settings, hf_namespace="kapanet-dev")
    assert (
        publish_batch(settings, job_id="B", api=api) == published
    )  # completed read, not replay
    assert (
        a.p.activate(settings, release_id="B", api=api, cumulative=True)["state"]
        == "active"
    )
    assert settings.active_manifest.read_bytes() == before
    with StateStore(settings.state_db) as store:
        for staging in (False, True):
            writer = a.p._publisher(settings, api, staging=staging)
            tree, head, _ = _baseline(settings, store, writer)
            assert tree == api.repos[writer.repo_id]["files"]
            assert head == api.repos[writer.repo_id]["sha"]
    with client() as http:
        assert (
            a.collect_batch(settings, job_id="C", client=http, clock=lambda: NOW)[
                "state"
            ]
            == "validated"
        )
    assert publish_batch(settings, job_id="C", api=api)["state"] == "published"
    assert (
        a.p.activate(settings, release_id="C", api=api, cumulative=True)["state"]
        == "active"
    )
    assert (
        a.p._read_manifest(settings.active_manifest)["hugging_face_revisions"][0][
            "repo_id"
        ]
        == "kapanet-dev/data"
    )
    assert a.p.rollback(settings, api=api, cumulative=True)["release_id"] == "B"
    assert settings.active_manifest.read_bytes() == before


def test_observation_index_preserves_first_match_and_missing():
    first = {"observation_id": "a", "value": 1}
    last = {"observation_id": "b"}
    index = _observation_index([first, dict(first, value=2), last])
    assert index["a"] is first
    assert index["b"] is last
    assert index.get("missing") is None
    assert _observation_index([]) == {}


def test_observation_index_reads_each_id_once():
    reads = []

    class Partition(dict):
        def __getitem__(self, key):
            reads.append(key)
            return super().__getitem__(key)

    parts = [Partition(observation_id=str(i)) for i in range(1000)]
    index = _observation_index(parts)
    for i in reversed(range(len(parts))):
        assert index[str(i)] is parts[i]
    assert reads == ["observation_id"] * len(parts)


def test_restore_captures_verified_bytes_without_cache(publication):
    settings, api = publication
    writer = a.p._publisher(settings, api)
    writer.verification_session = None
    api.downloads.clear()
    with StateStore(settings.state_db) as store:
        restored, revision = a.p._public_restore_inventory(settings, store, writer)
    assert restored == api.history[(writer.repo_id, revision)]
    assert sorted(api.downloads) == sorted(
        (writer.repo_id, revision, name) for name in restored
    )


@pytest.mark.parametrize(
    "persist,dry_run", [(True, False), (False, False), (True, True)]
)
def test_restore_resume_uses_pinned_receipts(
    publication, monkeypatch, persist, dry_run
):
    from kapa_runtime.releases.verification import VerificationSession

    settings, api = publication
    factory = a.p._publisher
    restore = a.p._public_restore_inventory
    reads = []

    def writer(*args, **kwargs):
        result = factory(*args, **kwargs)
        result.verification_session = VerificationSession(
            settings.cache_dir / "verified"
        )
        return result

    def interrupt(*args):
        api.downloads.clear()
        restore(*args)
        reads.append(list(api.downloads))
        raise RuntimeError("stop before journal")

    monkeypatch.setattr(a.p, "_publisher", writer)
    monkeypatch.setattr(a.p, "_public_restore_inventory", interrupt)
    for _ in range(2):
        with pytest.raises(RuntimeError, match="stop before journal"):
            publish_batch(
                settings,
                job_id="B",
                api=api,
                persist_v2_downloads=persist,
                dry_run=dry_run,
            )
    assert reads[0]
    if persist and not dry_run:
        assert not reads[1]
    else:
        assert sorted(reads[1]) == sorted(reads[0])
    assert len(api.commits) == 2


def test_v2_shard_receipt_reused_even_when_other_files_missing(publication):
    from kapa_runtime.releases.verification import VerificationSession
    from test_manifest_v2 import sharded

    settings, api = publication
    writer = a.p._publisher(settings, api)
    writer.verification_session = VerificationSession(settings.cache_dir / "verified")
    manifest, payload = sharded()
    path = manifest["coverage_shards"][0]["path"]
    api.create_commit(
        writer.repo_id,
        operations=[CommitOperationAdd(path_in_repo=path, path_or_fileobj=payload)],
    )
    revision = api.repos[writer.repo_id]["sha"]
    manifest["hugging_face_revisions"] = [
        dict(repo_id=writer.repo_id, commit_sha=revision)
    ]
    api.get_paths_info = Mock(wraps=api.get_paths_info)
    report = writer.verify(revision, manifest, settings.cache_dir / "shard")
    assert sum(path in call.args[1] for call in api.get_paths_info.call_args_list) == 1
    assert not report.passed
    assert path in report.checked_files
    assert api.downloads.count((writer.repo_id, revision, path)) == 1


def test_v2_batches_shard_metadata_but_rejects_duplicate_ownership(publication):
    from test_manifest_v2 import sharded

    settings, api = publication
    writer = a.p._publisher(settings, api)
    manifest, payload = sharded()
    files = {}
    for body in (payload, payload + b" "):
        digest = hashlib.sha256(body).hexdigest()
        files[f"manifests/coverage/{digest}.json"] = body
    manifest["coverage_shards"] = [
        dict(path=name, sha256=hashlib.sha256(body).hexdigest(), entries=6)
        for name, body in sorted(files.items())
    ]
    api.create_commit(
        writer.repo_id,
        operations=[
            CommitOperationAdd(path_in_repo=name, path_or_fileobj=body)
            for name, body in files.items()
        ],
    )
    revision = api.repos[writer.repo_id]["sha"]
    manifest["hugging_face_revisions"] = [
        dict(repo_id=writer.repo_id, commit_sha=revision)
    ]
    api.get_paths_info = Mock(wraps=api.get_paths_info)
    report = writer.verify(revision, manifest, settings.cache_dir / "duplicate")
    assert report.errors == ("snapshot_resolution_failed",)
    assert all((writer.repo_id, revision, name) in api.downloads for name in files)
    assert api.get_paths_info.call_count == 1
    assert api.get_paths_info.call_args.args[1] == sorted(files)


def test_snapshot_payloads_reuse_only_current_verified_shard(tmp_path, monkeypatch):
    from pathlib import Path

    from kapa_runtime.releases.batch import _snapshot_payloads
    from kapa_runtime.releases.manifest import ManifestError
    from test_manifest_v2 import sharded

    manifest, payload = sharded()
    name = manifest["coverage_shards"][0]["path"]
    path = tmp_path / name
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    reads = []
    original = Path.read_bytes

    def read(file):
        if file == path:
            reads.append(file)
            return original(file)
        return b"data"

    monkeypatch.setattr(Path, "read_bytes", read)
    assert _snapshot_payloads(manifest, tmp_path)[name] == payload
    assert reads == [path]
    path.write_bytes(payload + b" ")
    with pytest.raises(ManifestError, match="Shard digest mismatch"):
        _snapshot_payloads(manifest, tmp_path)


def test_snapshot_shard_budget_falls_back_to_checked_load(tmp_path, monkeypatch):
    from kapa_runtime.releases import batch, manifest_v2

    manifest = {"coverage_shards": [{"path": "one"}, {"path": "two"}]}
    reads = []

    def load(root, name):
        reads.append(name)
        return name.encode()

    def resolve(m, loader):
        for ref in m["coverage_shards"]:
            loader(ref["path"])
        return []

    monkeypatch.setattr(manifest_v2, "MAX_METADATA_BYTES", 3)
    monkeypatch.setattr(batch, "resolve_snapshot_inventory", resolve)
    monkeypatch.setattr(a, "_load", load)
    assert batch._snapshot_payloads(manifest, tmp_path) == {
        "one": b"one",
        "two": b"two",
    }
    assert reads == ["one", "two", "two"]


@pytest.mark.parametrize("mode", ["cold", "corrupt", "missing", "sample", "git"])
def test_restore_snapshot_reuse(publication, mode):
    from types import SimpleNamespace

    from kapa_runtime.releases.verification import VerificationSession

    settings, api = publication
    writer = a.p._publisher(settings, api)
    session = VerificationSession(settings.cache_dir / "empty")
    writer.verification_session = session
    writer.unchanged_sample_size = 1 if mode == "sample" else 0
    original = api.get_paths_info

    def metadata(repo, paths, **kwargs):
        infos = original(repo, paths, **kwargs)
        for info in infos:
            payload = api.history[(repo, kwargs["revision"])][info.path]
            if mode != "git":
                info.lfs = SimpleNamespace(
                    sha256=hashlib.sha256(payload).hexdigest(), size=len(payload)
                )
        return infos

    api.get_paths_info = metadata
    card = settings.snapshots_dir / "A" / "README.md"
    if mode == "corrupt":
        card.write_bytes(b"x" * card.stat().st_size)
    elif mode == "missing":
        card.unlink()
    api.downloads.clear()
    with StateStore(settings.state_db) as store:
        restored, revision = a.p._public_restore_inventory(settings, store, writer)
    assert restored == api.history[(writer.repo_id, revision)]
    assert not session._restore_paths
    names = [name for _, _, name in api.downloads]
    if mode == "git":
        assert sorted(names) == sorted(restored)
    elif mode == "sample":
        assert len(names) == 1
    else:
        assert names == ([] if mode == "cold" else ["README.md"])


def test_restore_snapshot_download_budget(tmp_path):
    from types import SimpleNamespace

    from test_hf_publish import FakeHfApi, FakeSecret, manifest_for

    from kapa_runtime.releases.verification import VerificationSession

    api = FakeHfApi()
    api.files = {f"case{i:04}.json": str(i).encode() for i in range(120)}
    manifest = manifest_for(api.files)
    paths = {}
    for entry in manifest["files"]:
        name = entry["path"]
        path = tmp_path / name
        path.write_bytes(api.files[name])
        paths[name, entry["sha256"]] = path
    original = api.get_paths_info

    def metadata(repo, names, **kwargs):
        infos = original(repo, names, **kwargs)
        for info in infos:
            info.lfs = SimpleNamespace(
                sha256=hashlib.sha256(api.files[info.path]).hexdigest(), size=info.size
            )
        return infos

    api.get_paths_info = Mock(side_effect=metadata)
    for index, sources in enumerate(({}, paths)):
        session = VerificationSession(tmp_path / f"verified{index}")
        writer = _HubWriter(
            api,
            "owner",
            "data",
            role="market",
            secret_values=lambda: [FakeSecret()],
            verification_session=session,
        )
        api.downloads.clear()
        api.get_paths_info.reset_mock()
        captured = {}
        with session.restore_paths(sources):
            report = writer.verify(
                "b" * 40,
                manifest,
                tmp_path / f"cache{index}",
                previous_files=manifest["files"],
                _restore_candidate=True,
                _capture_verified=captured.__setitem__,
            )
        assert report.passed and captured == api.files
        assert len(api.downloads) == (2 if sources else 120)
        assert api.get_paths_info.call_count == 2


@pytest.mark.parametrize("publication", ["same-parser"], indirect=True)
def test_verified_parent_selection(publication, monkeypatch):
    from kapa_runtime.releases import batch

    settings, api = publication
    original = batch._snapshot_payloads
    seen = []

    def prepare(manifest, root, *, verified_files, restore):
        seen.extend(verified_files)
        return original(manifest, root, verified_files=verified_files, restore=restore)

    monkeypatch.setattr(batch, "_snapshot_payloads", prepare)
    publish_batch(settings, job_id="B", dry_run=True, api=api)
    assert len(seen) == 2


def test_metadata_and_restore_must_match(monkeypatch, tmp_path):
    from kapa_runtime.releases import batch

    raw = b"verified"
    entry = dict(path="one.parquet", sha256=hashlib.sha256(raw).hexdigest(), rows=1)
    part = dict(schema="data", parser_version="p", files=[entry])
    old = dict(
        schema_version="v2",
        data_schema_version="data",
        parser_version="p",
        selected_partitions=[part],
    )
    for field in ("schema_version", "data_schema_version", "parser_version"):
        assert not batch._unchanged_files(old, dict(old, **{field: "other"}))
    for change in (dict(rows=2), dict(path="other"), dict(sha256="a" * 64)):
        changed = dict(part, files=[dict(entry, **change)])
        assert not batch._unchanged_files(old, dict(old, selected_partitions=[changed]))
    assert not batch._unchanged_files(
        old, dict(old, selected_partitions=[dict(part, parser_version="new")])
    )
    verified = batch._unchanged_files(old, old)
    monkeypatch.setattr(batch, "resolve_snapshot_inventory", lambda m, load: [entry])
    reads = []

    def load(root, name):
        reads.append(name)
        return raw

    monkeypatch.setattr(a, "_load", load)
    for value in (raw, b"corrupt", None):
        result = batch._snapshot_payloads(
            old, tmp_path, verified_files=verified, restore={entry["path"]: value}
        )
        assert result == {entry["path"]: raw}
    assert reads == [entry["path"]] * 2
