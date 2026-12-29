# SPDX-License-Identifier: AGPL-3.0-only
"""Publish-speedup PR2 (ADR-0016): one plan, one logical proof, pinned caches."""

import hashlib
from types import SimpleNamespace

import pytest

from kapa_runtime.releases import layout_s as s, metrics
from kapa_runtime.releases.batch import publish_batch
from kapa_runtime.releases.hf import PublishError, InventoryMismatch
from test_layout_s_resume import day as _day_fixture, final_state
from test_layout_s import migration as _migration_fixture, setup as _setup_fixture
from test_verification_cache import LfsApi, commit, writer as plain_writer

day = _day_fixture
migration = _migration_fixture
setup = _setup_fixture


def writer(api, tmp_path, **kwargs):
    # The S publication writer shape: pinned reads reused within the invocation.
    w = plain_writer(api, tmp_path, **kwargs)
    w.reuse_pinned_reads = True
    return w


def _sha(body):
    return hashlib.sha256(body).hexdigest()


# --- design (b): delta plan from pinned parent metadata, once per publication --


def test_delta_plan_decides_lfs_paths_by_metadata_and_is_reused(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    old = {"data/a.json": b"a", "data/b.json": b"b", "data/c.json": b"c"}
    parent = commit(api, old)
    w = metrics.counted(writer(api, tmp_path))
    new = {"data/a.json": b"a", "data/b.json": b"B", "data/d.json": b"d"}
    with metrics.metering() as meter:
        operations, counts = w._delta_plan(
            new, parent, tmp_path / "wire", ["data/c.json"]
        )
        first = meter.snapshot()["total"]
    # No parent bytes are read: unchanged and changed are decided by LFS metadata.
    assert not api.downloads
    assert [(type(op).__name__, op.path_in_repo) for op in operations] == [
        ("CommitOperationAdd", "data/b.json"),
        ("CommitOperationAdd", "data/d.json"),
        ("CommitOperationDelete", "data/c.json"),
    ]
    assert counts == dict(bytes=2, ops=3, files=3)
    with metrics.metering() as meter:
        again, recount = w._delta_plan(new, parent, tmp_path / "wire", ["data/c.json"])
        second = meter.snapshot()["total"]
    # The remembered plan still re-proves the head and re-lists nothing else; the
    # operations are rebuilt, never the earlier objects.
    assert (
        recount == counts and second["metadata_calls"] == 2 and second["downloads"] == 0
    )
    assert first["metadata_calls"] > second["metadata_calls"]
    assert [(type(op).__name__, op.path_in_repo) for op in again] == [
        (type(op).__name__, op.path_in_repo) for op in operations
    ]
    assert not any(a is b for a, b in zip(again, operations))
    # A different inventory or tombstone set is a different plan.
    _, other = w._delta_plan({**new, "data/c.json": b"c"}, parent, tmp_path / "wire")
    assert other["ops"] == 2


def test_replace_files_reuses_plan_with_head_check_before_commit(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    parent = commit(api, {"data/a.json": b"a", "data/b.json": b"b"})
    w = writer(api, tmp_path)
    new = {"data/a.json": b"a", "data/b.json": b"B"}
    w._delta_plan(new, parent, tmp_path / "wire")
    calls = []
    original_info, original_commit = api.repo_info, api.create_commit

    def repo_info(*args, expand=None, **kwargs):
        assert expand == ["sha", "private"]
        calls.append("repo_info")
        return original_info(*args, **kwargs)

    def create_commit(repo_id, **kwargs):
        calls.append("create_commit")
        assert [op.path_in_repo for op in kwargs["operations"]] == ["data/b.json"]
        return original_commit(repo_id, **kwargs)

    api.repo_info, api.create_commit = repo_info, create_commit
    paths_before = len(api.metadata_calls)
    sha = w._replace_files(
        new, delta=True, expected_parent=parent, cache_dir=tmp_path / "wire"
    )
    assert api.history[("owner/data", sha)]["data/b.json"] == b"B"
    assert len(api.metadata_calls) == paths_before and not api.downloads
    # _require_head(parent) immediately precedes the commit request.
    assert calls[-2:] == ["repo_info", "create_commit"]


def test_moved_head_is_not_hidden_by_a_remembered_plan(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    parent = commit(api, {"data/a.json": b"a"})
    w = writer(api, tmp_path)
    new = {"data/a.json": b"A"}
    w._delta_plan(new, parent, tmp_path / "wire")
    commit(api, {"data/a.json": b"x"})
    with pytest.raises(PublishError) as error:
        w._delta_plan(new, parent, tmp_path / "wire")
    assert error.value.reason == "layout_s_foreign_head"


@pytest.mark.parametrize("mode", ["missing", "malformed", "size"])
def test_delta_plan_without_valid_lfs_proof_compares_bytes(tmp_path, mode):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    parent = commit(api, {"data/a.json": b"a", "data/b.json": b"b"})
    api.metadata_mode = mode
    w = writer(api, tmp_path)
    operations, _ = w._delta_plan(
        {"data/a.json": b"a", "data/b.json": b"B"}, parent, tmp_path / "wire"
    )
    assert [op.path_in_repo for op in operations] == ["data/b.json"]
    assert {f for _, rev, f in api.downloads if rev == parent} == {
        "data/a.json",
        "data/b.json",
    }


def test_immutable_conflict_keeps_byte_evidence(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    name = "data/observations/o1/part.json"
    parent = commit(api, {name: b"pack"})
    w = writer(api, tmp_path)
    with pytest.raises(PublishError, match="Immutable path conflict"):
        w._delta_plan({name: b"other"}, parent, tmp_path / "wire")
    assert api.downloads == [("owner/data", parent, name)]
    # Metadata that falsely claims a change is overruled by identical bytes.
    api.metadata_mode = "tampered"
    other = writer(api, tmp_path)
    api.downloads.clear()
    assert other._delta_plan({name: b"pack"}, parent, tmp_path / "wire")[0] == []
    assert api.downloads == [("owner/data", parent, name)]


# --- design g3: pinned tree and metadata reuse --------------------------------


def test_pinned_metadata_and_tree_are_read_once_per_commit(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {f"data/{i:03}.json": str(i).encode() for i in range(150)}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    w._prefetch_metadata(sha, files)
    assert len(api.metadata_calls) == 2
    w._prefetch_metadata(sha, files)
    assert len(api.metadata_calls) == 2
    listed = []
    original = api.list_repo_files

    def list_repo_files(*args, **kwargs):
        listed.append(kwargs.get("revision"))
        return original(*args, **kwargs)

    api.list_repo_files = list_repo_files
    assert w._list_files(sha) == w._list_files(sha) and listed == [sha]
    assert w._list_files(sha, fresh=True) and listed == [sha, sha]


def test_inventory_mismatch_still_rereads_the_tree(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/a.json": b"a"}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    w._list_files(sha)  # Cached listing of the true tree.
    original = api.list_repo_files
    reads = []

    def listing(*args, **kwargs):
        reads.append(1)
        values = original(*args, **kwargs)
        return values + ["data/rogue.json"] if len(reads) % 2 else values

    api.list_repo_files = listing
    wanted = {**files, "data/extra.json": b"x"}
    # A cached listing never concludes a mismatch: two fresh reads are made,
    # and disagreeing fresh reads stay a read inconsistency, not corruption.
    with pytest.raises(PublishError) as error:
        w._verify_inventory_bytes(sha, wanted, tmp_path / "wire")
    assert not isinstance(error.value, InventoryMismatch)
    assert error.value.reason == "layout_s_read_inconsistent" and len(reads) == 2
    api.list_repo_files = lambda *args, **kwargs: (
        reads.append(1),
        original(*args, **kwargs),
    )[1]
    with pytest.raises(InventoryMismatch) as error:
        w._verify_inventory_bytes(sha, wanted, tmp_path / "wire")
    assert error.value.confirmed and len(reads) == 4


# --- design g4: receipt-served .gitattributes ---------------------------------


def test_gitattributes_read_is_receipt_served_with_bound_digest(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    body = b"*.parquet filter=lfs diff=lfs merge=lfs -text\n"
    sha = commit(api, {".gitattributes": body})
    w = writer(api, tmp_path)
    bound = SimpleNamespace(
        repository_evidence=lambda repo: {"gitattributes_sha256": _sha(body)}
    )
    assert w._attributes(sha, tmp_path / "wire", bound) == body
    assert w._attributes(sha, tmp_path / "wire", bound) == body
    assert len(api.downloads) == 1
    # Without a bound digest every read is still a download, as before.
    assert w._attributes(sha, tmp_path / "wire", None) == body
    assert len(api.downloads) == 2
    # A different bound digest never turns other bytes into a receipt.
    wrong = SimpleNamespace(
        repository_evidence=lambda repo: {"gitattributes_sha256": "0" * 64}
    )
    assert w._attributes(sha, tmp_path / "wire", wrong) == body
    assert w._attributes(sha, tmp_path / "wire", wrong) == body
    assert len(api.downloads) == 4


# --- design g2: logical verification once per bound content ------------------


def test_publication_counts_with_plan_and_proof_reuse(day):
    from kapa_runtime import pipeline as p

    settings, api = day
    candidate = p._read_manifest(settings.manifests_dir / "day.json")
    start = len(api.downloads)
    parents = {
        repo: api.repos[repo]["sha"] for repo in ("owner/data-staging", "owner/data")
    }
    result = publish_batch(settings, job_id="day", api=api)
    assert result["state"] == "published"
    final_state(settings, api)
    stages = result["metrics"]
    # Local, both parents, both destination commits and local-after: two contents.
    assert stages["total"]["logical_verifications"] == 2
    assert stages["total"]["commits"] == 2
    # The commit reuses the preview plan: no planning reads at the parent.
    assert stages["C_commit"]["downloads"] == 0
    fresh = api.downloads[start:]
    for repo, parent in parents.items():
        at_parent = [
            f
            for r, rev, f in fresh
            if (r, rev) == (repo, parent) and f.endswith(".json")
        ]
        # Only the K=2 forced baseline samples read LFS bytes at the parent.
        assert len(at_parent) <= 2
    final = p._read_manifest(settings.manifests_dir / "day.json")
    assert final["state"] != candidate["state"]
    assert s._logical_key(final, True, None) == s._logical_key(candidate, True, None)


def test_logical_memo_is_scoped_and_skips_only_repeated_success(day, monkeypatch):
    settings, _ = day
    from kapa_runtime import pipeline as p

    m = p._read_manifest(settings.manifests_dir / "day.json")
    root = settings.snapshots_dir / "day"

    def load(name):
        return root / name

    runs = []
    original = s._verify_rows
    monkeypatch.setattr(
        s,
        "_verify_rows",
        lambda *args, **kwargs: (runs.append(1), original(*args, **kwargs)),
    )
    s.verify(m, load, archive=True)
    s.verify(m, load, archive=True)
    assert len(runs) == 2  # No memo outside a publication invocation.
    with s.verification_memo():
        s.verify(m, load, archive=True)
        envelope = dict(
            m,
            state="published",
            hugging_face_revisions=[dict(repo_id="owner/data", commit_sha="f" * 40)],
        )
        s.verify(envelope, load, archive=True)
        assert len(runs) == 3
        s.verify(m, load, archive=False)  # Another proof scope is another key.
        assert len(runs) == 4
        role = "current_files" if m["current_files"] else "release_packs"
        broken = dict(m, **{role: [dict(m[role][0], sha256="0" * 64)] + m[role][1:]})
        for _ in range(2):
            with pytest.raises(Exception):
                s.verify(broken, load, archive=True)
        assert len(runs) == 6  # Failures are never remembered.
    s.verify(m, load, archive=True)
    assert len(runs) == 7
