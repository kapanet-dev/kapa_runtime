# SPDX-License-Identifier: AGPL-3.0-only
import pytest
from huggingface_hub import (
    CommitOperationAdd,
    CommitOperationDelete,
    file_download as fd,
)
from kapa_runtime import accumulation as a
from kapa_runtime.releases import publish_s as pub, s_recovery, layout_s
from kapa_runtime.releases.batch import _load, _save, _commit, publish_batch
from kapa_runtime.releases.hf import (
    PublishError,
    InventoryMismatch,
    _HubWriter,
    VerificationReport,
    _commit_title,
)
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.storage.state import StateStore
from test_accumulation import client, NOW
from test_layout_s import setup as _setup_fixture, migration as _migration_fixture
from test_layout_s_review import corrupt_public_cleanup, corrupt_stage_overlap
from test_layout_s_round2 import simple_writer, rolled_back
from kapa_runtime.releases.retire_s import retire_layout_s_migration

setup = _setup_fixture
migration = _migration_fixture


def go(st, api):
    return migrate_layout_s(st, release_id="to-s", apply=True, api=api)


def test_restore_ack(migration, monkeypatch):
    st, api = migration
    repo = "owner/data"
    old = dict(api.repos[repo]["files"])
    monkeypatch.setattr(s_recovery, "FORWARD_REPAIR_LIMIT", 0)
    corrupt_stage_overlap(api)
    replace = _HubWriter._replace_files

    def lost(self, *args, **kwargs):
        result = replace(self, *args, **kwargs)
        if self._restoration is not None:
            raise KeyboardInterrupt()  # restore landed; receipt not saved
        return result

    monkeypatch.setattr(_HubWriter, "_replace_files", lost)
    with pytest.raises(KeyboardInterrupt):
        go(st, api)
    monkeypatch.setattr(_HubWriter, "_replace_files", replace)
    before = len(api.commits)
    with pytest.raises(a.p.PipelineError, match="layout_s_publication_rolled_back"):
        go(st, api)
    assert len(api.commits) == before
    assert all((v["files"] == old for v in api.repos.values()))
    with StateStore(st.state_db) as store:
        assert _load(store, "to-s")["rolled_back"] and (not store.pending_promotions())


def test_exhaustion_preserves_unowned_path(migration):
    st, api = migration
    orig = api.create_commit
    damaged = []
    repo = "owner/data"

    def inject(r, **kw):
        result = orig(r, **kw)
        files = api.repos[r]["files"]
        if r == repo and (not any((n.startswith("data/observations/") for n in files))):
            name = next((n for n in files if n.startswith("manifests/selection/")))
            damaged.append(result.oid)
            files[name] = api.history[r, result.oid][name] = b"bad"
            if len(damaged) == 3:
                files["unowned.bin"] = api.history[r, result.oid]["unowned.bin"] = (
                    b"untouched external file"
                )
        return result

    api.create_commit = inject
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        go(st, api)
    assert "unowned.bin" in api.repos[repo]["files"]
    assert len(damaged) == 3 and (
        not any(
            (
                isinstance(op, CommitOperationDelete)
                and op.path_in_repo == "unowned.bin"
                for r, ops in api.operations
                if r == repo
                for op in ops
            )
        )
    )


def test_delayed_public_ack(migration, monkeypatch):
    st, api = migration
    orig = api.create_commit
    repo = "owner/data"
    stage = repo + "-staging"
    delayed = []

    def submit(r, **kw):
        if r == repo and (not delayed):
            delayed.append(kw)
            raise KeyboardInterrupt()
        return orig(r, **kw)

    api.create_commit = submit
    with pytest.raises(KeyboardInterrupt):
        go(st, api)
    files = api.repos[stage]["files"]
    sha = api.repos[stage]["sha"]
    n = next((n for n in files if n.startswith("manifests/selection/")))
    files[n] = api.history[stage, sha][n] = b"bad"

    # Repair staging while the public CAS is still pending. The first public
    # submission can land late, but never justifies v2 rollback or overwrite.
    def finish_delayed(repo_id, **kwargs):
        if repo_id == stage and delayed:
            orig(repo, **delayed.pop())
        return orig(repo_id, **kwargs)

    api.create_commit = finish_delayed
    assert go(st, api)["state"] == "published"
    assert not delayed
    with StateStore(st.state_db) as store:
        assert not _load(store, "to-s") and not store.pending_promotions()


@pytest.mark.parametrize(
    "evidence", ["wrong-parent", "wrong-title", "unresolved-parent"]
)
def test_foreign_same_tree_adopt(tmp_path, evidence):
    api, w, payloads, ours = simple_writer()
    parent = "a" * 40
    api.create_commit(
        w.repo_id,
        operations=[
            CommitOperationAdd(
                path_in_repo="README.md", path_or_fileobj=b"foreign edit"
            )
        ],
    )
    foreign = api.create_commit(
        w.repo_id,
        operations=[
            CommitOperationAdd(
                path_in_repo="README.md", path_or_fileobj=payloads["README.md"]
            )
        ],
    ).oid
    with StateStore(tmp_path / "db") as store:
        store._connection.execute(
            "CREATE TABLE batch_publications (job_id TEXT PRIMARY KEY,data TEXT,digest TEXT)"
        )
        j = {
            "kind": "layout-s",
            "public": dict(repo=w.repo_id, parent=parent, attempted=True),
        }
        store.migrate_jobs()
        j["public"]["marker"] = "b" * 32
        _save(store, "job", j)
        if evidence == "wrong-parent":
            api.commit_info[w.repo_id, foreign] = (
                api.commit_info[w.repo_id, foreign][0],
                _commit_title("b" * 32),
            )
        elif evidence == "wrong-title":
            api.commit_info[w.repo_id, foreign] = parent, _commit_title("f" * 32)
        else:
            del api.commit_info[w.repo_id, foreign]
        with pytest.raises(
            a.p.PipelineError, match="layout_s_operator_review_required"
        ):
            _commit(
                store, "job", j, "public", w, payloads, parent, tmp_path, lambda: None
            )
        assert not _load(store, "job")["public"].get("sha")


def test_review_stale_stage(migration, monkeypatch):
    st, api = migration
    orig = _HubWriter.verify

    def fail(self, sha, m, *args, **kw):
        if m.get("release_id") == "to-s" and m.get("staging_revision"):
            return VerificationReport("", (), (), ("stable",))
        return orig(self, sha, m, *args, **kw)

    monkeypatch.setattr(_HubWriter, "verify", fail)
    for i in range(3):
        with pytest.raises(PublishError if i < 2 else a.p.PipelineError):
            go(st, api)
    original = _HubWriter._verify_inventory_bytes
    changed = []

    def intervene(self, *args, **kw):
        if self.repo_id == "owner/data" and (not changed):
            changed.append(
                api.create_commit(
                    "owner/data-staging",
                    operations=[
                        CommitOperationAdd(
                            path_in_repo="foreign.json", path_or_fileobj=b"{}"
                        )
                    ],
                )
            )
        return original(self, *args, **kw)

    monkeypatch.setattr(_HubWriter, "_verify_inventory_bytes", intervene)
    with pytest.raises(PublishError, match="head changed"):
        s_recovery.resume_layout_s_review(st, release_id="to-s", apply=True, api=api)
    with StateStore(st.state_db) as store:
        assert _load(store, "to-s")["operator_review"]
    assert "foreign.json" in api.repos["owner/data-staging"]["files"]


def test_retire_rechecks_staging_after_public_scan(migration, monkeypatch):
    settings, api = rolled_back(migration, monkeypatch)
    original = _HubWriter._verify_inventory
    moved = []

    def verify(self, *args, **kwargs):
        if self.repo_id == "owner/data" and not moved:
            moved.append(
                api.create_commit(
                    "owner/data-staging",
                    operations=[
                        CommitOperationAdd(
                            path_in_repo="foreign.json", path_or_fileobj=b"{}"
                        )
                    ],
                )
            )
        return original(self, *args, **kwargs)

    monkeypatch.setattr(_HubWriter, "_verify_inventory", verify)
    with pytest.raises(PublishError, match="head changed"):
        retire_layout_s_migration(settings, release_id="to-s", apply=True, api=api)
    with StateStore(settings.state_db) as store:
        assert (
            _load(store, "to-s") and store.get_release("to-s")["state"] == "validated"
        )


def test_repeat_tree_duplicate(tmp_path):
    api, w, expected, sha = simple_writer()
    orig = api.list_repo_files

    def duplicate(*args, **kw):
        return orig(*args, **kw) * 2

    api.list_repo_files = duplicate
    with pytest.raises(PublishError) as e:
        w._verify_inventory_bytes(sha, expected, tmp_path)
    assert e.value.reason == "hub_metadata_invalid" and (
        not isinstance(e.value, InventoryMismatch)
    )


def test_repair_moved_head(migration, monkeypatch):
    st, api = migration
    r = "owner/data"
    corrupt_public_cleanup(api)
    real = pub.acknowledge_unknowns
    rewinds = []
    writes = []
    replace = _HubWriter._replace_files

    def rewind(store, job, journal, *args):
        old = journal["public"]["sha"]
        failed = journal["public_cleanup"]["damaged_sha"]
        assert failed == api.repos[r]["sha"]
        api.repos[r].update(sha=old, files=dict(api.history[r, old]))
        rewinds.append((old, failed))
        return real(store, job, journal, *args)

    def captured(self, *args, **kw):
        if kw.get("_repair"):
            writes.append(kw["expected_parent"])
        return replace(self, *args, **kw)

    monkeypatch.setattr(pub, "acknowledge_unknowns", rewind)
    monkeypatch.setattr(_HubWriter, "_replace_files", captured)
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        go(st, api)
    assert len(rewinds) == 1 and (not writes)


def test_no_symlink_one_bad_transfer_recovers(tmp_path, monkeypatch):
    api, writer, expected, sha = simple_writer()
    good = expected["README.md"]
    calls = []
    monkeypatch.setattr(
        fd,
        "_get_metadata_or_catch_error",
        lambda **kw: (
            "https://example.invalid/not-called",
            "d" * 40,
            sha,
            len(good),
            None,
            None,
        ),
    )

    def mock_get(url, file, **kwargs):
        calls.append(1)
        file.write(b"X" + good[1:] if len(calls) == 1 else good)

    monkeypatch.setattr(fd, "http_get", mock_get)
    # Exercise the installed SDK on the Windows regular-snapshot-copy path.
    monkeypatch.setattr(fd, "are_symlinks_supported", lambda *args: False)

    def sdk(repo_id, filename, revision, cache_dir, **kwargs):
        return fd._hf_hub_download_to_cache_dir(
            repo_id=repo_id,
            filename=filename,
            repo_type="dataset",
            revision=revision,
            cache_dir=str(cache_dir),
            endpoint=None,
            etag_timeout=5,
            headers={},
            token=False,
            local_files_only=False,
            force_download=True,
            tqdm_class=None,
            dry_run=False,
        )

    api.hf_hub_download = sdk
    with pytest.raises(PublishError) as e:
        writer._verify_inventory_bytes(sha, expected, tmp_path)
    assert e.value.reason == "layout_s_read_inconsistent"
    writer._verify_inventory_bytes(sha, expected, tmp_path)
    assert len(calls) == 3


def test_repaired_batch_finalization(migration, monkeypatch):
    st, api = migration
    r = "owner/data"
    migrate_layout_s(st, release_id="to-s", apply=True, api=api)
    a.p.activate(st, release_id="to-s", cumulative=True, api=api)
    with client() as http:
        assert (
            a.collect_batch(st, job_id="day", client=http, clock=lambda: NOW)["state"]
            == "validated"
        )
    real = api.create_commit
    fired = []

    def fault(repo, **kw):
        result = real(repo, **kw)
        if r == repo and (not fired):
            files = api.repos[r]["files"]
            n = next((n for n in files if n.startswith("manifests/selection/")))
            files[n] = api.history[r, result.oid][n] = b"bad"
            fired.append(n)
        return result

    api.create_commit = fault

    def crash(*args):
        raise KeyboardInterrupt()

    monkeypatch.setattr(pub, "finalize_retirements", crash)
    with pytest.raises(KeyboardInterrupt):
        publish_batch(st, job_id="day", api=api)
    with StateStore(st.state_db) as store:
        j = _load(store, "day")
        assert store.get_release("day")["state"] == "published"
        assert (
            j["public_repair"]["sha"]
            == api.repos[r]["sha"]
            != j["public"]["damaged_sha"]
        )
    assert publish_batch(st, job_id="day", api=api)["commit_sha"] == api.repos[r]["sha"]


@pytest.mark.parametrize("reason", ["hub_network", "hub_rate_limited"])
def test_baseline_preserves_transient_reason(migration, monkeypatch, reason):
    settings, api = migration

    def unavailable(*args):
        raise PublishError("unavailable", reason=reason)

    monkeypatch.setattr(pub, "_verify_s_baseline", unavailable)
    with pytest.raises(PublishError) as error:
        go(settings, api)
    assert error.value.reason == reason and (not api.tags) and (len(api.commits) == 2)


def test_failed_repair_plan_is_remeasured_then_stops_at_cap(migration, monkeypatch):
    settings, api = migration
    corrupt_public_cleanup(api)
    original = _HubWriter._delta_plan
    measures = []

    def measured(self, *args, **kwargs):
        if kwargs.get("_repair"):
            measures.append(1)
            if len(measures) == 1:
                raise PublishError("transient", reason="hub_network")
            with monkeypatch.context() as small:
                small.setattr(layout_s, "MAX_BYTES", 1)
                return original(self, *args, **kwargs)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(_HubWriter, "_delta_plan", measured)
    with pytest.raises(PublishError) as error:
        go(settings, api)
    assert error.value.reason == "hub_network"
    with StateStore(settings.state_db) as store:
        assert "public_repair" not in _load(store, "to-s")
    writes = len(api.commits)
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        go(settings, api)
    with StateStore(settings.state_db) as store:
        journal = _load(store, "to-s")
        assert journal["operator_review"]["reason"] == "forward_repair_cap"
        assert "public_repair" not in journal and (not store.pending_promotions())
    assert len(measures) == 2 and len(api.commits) == writes


def test_error_category_separates_reasons_but_not_values():
    def category(reason, message):
        try:
            raise PublishError(message, reason=reason)
        except PublishError as exc:
            return s_recovery.error_category(exc)

    assert category("local_scan", "value A") == category("local_scan", "value B")
    assert category("local_scan", "A") != category("hub_metadata_invalid", "A")
