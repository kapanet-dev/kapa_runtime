# SPDX-License-Identifier: AGPL-3.0-only
"""Independent-review regressions, bounded probes and Windows reparse coverage."""

import copy
import hashlib
import sys
from types import SimpleNamespace

import pytest

from kapa_runtime import pipeline as p
from kapa_runtime.credentials import Secret
from kapa_runtime.releases.hf import _HubWriter, PublishError, download_bytes
from kapa_runtime.releases.verification import VerificationSession
from test_verification_cache import LfsApi, commit, manifest, writer
from test_parquet import record, write


def test_lfs_receipt_cannot_satisfy_download_required_read(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    sha = commit(api, files)
    digest = hashlib.sha256(b"one").hexdigest()
    session = VerificationSession(tmp_path / "verified")
    session.blobs.put(b"one")  # Blob presence alone confers no commit receipt.
    info = api.get_paths_info("owner/data", list(files), revision=sha, expand=True)[0]
    key = ("owner/data", sha, "data/one.json", digest)
    assert session.read(key, info, unchanged=True) == b"one"
    assert key in session.pins and key not in session.downloaded
    assert session.read(key, info, unchanged=False) is None
    assert (
        download_bytes(
            api,
            "owner/data",
            key[2],
            revision=sha,
            cache_dir=tmp_path / "wire",
            token=api.token,
            expected_sha256=digest,
            verification_session=session,
        )
        == b"one"
    )
    assert len(api.downloads) == 1
    assert key in session.downloaded
    assert session.read(key, info, unchanged=False) == b"one"


def test_delta_noop_parent_still_requires_download_receipt(tmp_path, monkeypatch):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    first = commit(api, files)
    w = writer(api, tmp_path)
    assert w.verify(first, manifest(files, first), tmp_path / "wire").passed
    parent = commit(api, files)
    api.downloads.clear()
    assert w._delta_plan(files, parent, tmp_path / "wire")[0] == []
    assert not api.downloads
    monkeypatch.setattr(
        api, "create_commit", lambda *args, **kwargs: SimpleNamespace(oid=parent)
    )
    assert (
        w._replace_files(
            files, delta=True, expected_parent=parent, cache_dir=tmp_path / "wire"
        )
        == parent
    )
    assert not api.downloads
    assert w.verify(parent, manifest(files, parent), tmp_path / "wire").passed
    assert api.downloads == [("owner/data", parent, "data/one.json")]


def test_conflicting_current_evidence_disables_only_shortcut(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one", "data/two.json": b"two"}
    first = commit(api, files)
    old = manifest(files, first)
    w = writer(api, tmp_path)
    assert w.verify(first, old, tmp_path / "wire").passed
    second = commit(api, files)
    current = manifest(files, second)
    good = old["files"][0]
    conflict = {**good, "sha256": "0" * 64}
    # A -> B -> A must not re-enable the shortcut after the conflict.
    previous = [good, conflict, good, old["files"][1]]
    api.downloads.clear()
    assert w.verify(second, current, tmp_path / "wire", previous_files=previous).passed
    assert api.downloads == [("owner/data", second, good["path"])]
    third = commit(api, {**files, good["path"]: b"bad"})
    report = w.verify(
        third, manifest(files, third), tmp_path / "wire", previous_files=previous
    )
    assert report.errors == ("hash_mismatch",)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows junction test")
@pytest.mark.parametrize("target", ["blob", "root"])
def test_windows_junction_cache_falls_back(tmp_path, target):
    import _winapi

    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    sha = commit(api, files)
    m = manifest(files, sha)
    w = writer(api, tmp_path)
    assert w.verify(sha, m, tmp_path / "wire").passed
    root = w.verification_session.blobs.root
    outside = tmp_path / "outside"
    if target == "blob":
        outside.mkdir()
        (outside / "sentinel").write_bytes(b"keep")
        junction = root / m["files"][0]["sha256"]
        junction.unlink()
    else:
        root.rename(outside)
        junction = root
    try:
        _winapi.CreateJunction(str(outside), str(junction))
    except OSError as exc:
        pytest.skip(f"Junction unavailable (Windows error {exc.winerror})")
    try:
        api.downloads.clear()
        assert w.verify(sha, m, tmp_path / "wire").passed
        assert api.downloads == [("owner/data", sha, "data/one.json")]
        if target == "blob":
            assert (outside / "sentinel").read_bytes() == b"keep"
        else:
            # A new invocation also refuses the reparse root before any write.
            with pytest.raises(ValueError):
                VerificationSession(root)
    finally:
        junction.rmdir()  # Remove the junction, never recursively remove its target.
        if target == "root":
            outside.rename(root)


def test_target_head_honest_lfs_changed_expected_sha_refuses(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    payload = write([record(extra={})], tmp_path / "source").path.read_bytes()
    files = {"data/one.parquet": payload}
    sha = commit(api, files)
    m = manifest(files, sha, rows=1)
    w = writer(api, tmp_path)
    assert w.verify(sha, m, tmp_path / "wire").passed
    changed = copy.deepcopy(m)
    changed["files"][0]["sha256"] = "0" * 64
    api.downloads.clear()
    settings = SimpleNamespace(
        snapshots_dir=tmp_path / "snapshots", cache_dir=tmp_path / "wire"
    )
    with pytest.raises(p.PipelineError, match="^active_target_not_served_at_head$"):
        p._require_target_served_at_head(settings, None, w, changed)
    assert api.downloads == [("owner/data", sha, "data/one.parquet")]


@pytest.mark.parametrize("size", [-1, 33, True, 1.5, None])
def test_sample_configuration_is_bounded(tmp_path, size):
    with pytest.raises(PublishError, match="Unchanged sample size"):
        writer(LfsApi(), tmp_path, samples=size)


@pytest.mark.parametrize("size", [0, 1, 2, 32])
def test_sample_download_count_and_determinism(tmp_path, size):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {f"data/{i:02}.json": str(i).encode() for i in range(35)}
    first = commit(api, files)
    old = manifest(files, first)
    initial = writer(api, tmp_path)
    assert initial.verify(first, old, tmp_path / "wire").passed
    second = commit(api, files)
    current = manifest(files, second)
    sampled = writer(api, tmp_path, samples=size)
    api.downloads.clear()
    assert sampled.verify(
        second, current, tmp_path / "wire", previous_files=old["files"]
    ).passed
    names = [name for _, revision, name in api.downloads if revision == second]
    assert len(names) == size
    assert set(names) == sampled._unchanged_sample(second, list(reversed(list(files))))
    api.downloads.clear()
    # Even existing exact-commit download receipts do not suppress fresh probes.
    assert sampled.verify(
        second, current, tmp_path / "wire", previous_files=old["files"][::-1]
    ).passed
    assert [name for _, _, name in api.downloads] == names


def test_default_sample_size_is_two(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {f"data/{i}.json": str(i).encode() for i in range(4)}
    sha = commit(api, files)
    m = manifest(files, sha)
    initial = writer(api, tmp_path)
    assert initial.verify(sha, m, tmp_path / "wire").passed
    default = _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
        verification_session=VerificationSession(tmp_path / "verified"),
    )
    assert default.unchanged_sample_size == 2
    api.downloads.clear()
    assert default.verify(sha, m, tmp_path / "wire", previous_files=m["files"]).passed
    assert len(api.downloads) == 2


@pytest.mark.parametrize("retained", [False, True])
def test_sample_detects_false_lfs_claim_using_existing_error(tmp_path, retained):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    first = commit(api, files)
    old = manifest(files, first)
    initial = writer(api, tmp_path)
    assert initial.verify(first, old, tmp_path / "wire").passed
    remote = {"data/one.json": b"bad"}
    desired = files
    if retained:
        remote["README.md"] = b"fixture"
        desired = {"README.md": b"fixture"}
    second = commit(api, remote)
    honest_info = api.get_paths_info

    def falsely_claimed(repo, paths, **kwargs):
        infos = honest_info(repo, paths, **kwargs)
        for info in infos:
            if info.path == "data/one.json":
                info.lfs.sha256 = old["files"][0]["sha256"]
        return infos

    api.get_paths_info = falsely_claimed
    sampled = writer(api, tmp_path, samples=1)
    api.downloads.clear()
    report = sampled.verify(
        second,
        manifest(desired, second),
        tmp_path / "wire",
        previous_files=old["files"],
    )
    assert report.errors == (
        ("retained_file_mismatch" if retained else "hash_mismatch"),
    )
    assert ("owner/data", second, "data/one.json") in api.downloads
