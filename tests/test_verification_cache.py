# SPDX-License-Identifier: AGPL-3.0-only
"""Offline proofs use the existing revision-aware fake Hub, never a real client."""

import copy
import hashlib
from types import SimpleNamespace

import pytest
from huggingface_hub import CommitOperationAdd

from kapa_runtime.credentials import Secret
from kapa_runtime.releases.hf import _HubWriter, download_bytes, PublishError
from kapa_runtime.releases.verification import VerificationSession
from test_hf_publish import manifest_for
from test_public_promotion import MultiRepoApi
from test_parquet import record, write


class LfsApi(MultiRepoApi):
    metadata_mode = "valid"

    def __init__(self):
        super().__init__()
        self.metadata_calls = []

    def get_paths_info(self, repo_id, paths, *, revision, expand, **kwargs):
        assert len(revision) == 40 and expand is True
        self.metadata_calls.append((repo_id, revision, tuple(paths)))
        result = super().get_paths_info(
            repo_id, paths, revision=revision, expand=expand, **kwargs
        )
        for info in result:
            payload = self.history[(repo_id, revision)][info.path]
            info.lfs = SimpleNamespace(
                sha256=hashlib.sha256(payload).hexdigest(), size=len(payload)
            )
            if self.metadata_mode == "missing":
                info.lfs = None
            elif self.metadata_mode == "tampered":
                info.lfs.sha256 = "0" * 64
            elif self.metadata_mode == "malformed":
                info.lfs.sha256 = True
            elif self.metadata_mode == "size":
                info.lfs.size += 1
            elif self.metadata_mode == "dict":
                info.lfs = vars(info.lfs)
        return result


def commit(api, files, repo="owner/data"):
    return api.create_commit(
        repo,
        operations=[
            CommitOperationAdd(path_in_repo=n, path_or_fileobj=p)
            for n, p in files.items()
        ],
    ).oid


def manifest(files, sha, rows=0, repo="owner/data"):
    result = manifest_for(files)
    result["hugging_face_revisions"] = [dict(repo_id=repo, commit_sha=sha)]
    for entry in result["files"]:
        if entry["path"].endswith(".parquet"):
            entry["rows"] = rows
    return result


def writer(api, tmp_path, *, session=None, secret="TESTKEY-not-real", samples=0):
    # Mechanism/count tests disable probes explicitly; sampling has separate tests.
    return _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [Secret(secret)],
        verification_session=session or VerificationSession(tmp_path / "verified"),
        unchanged_sample_size=samples,
    )


@pytest.mark.slow
@pytest.mark.parametrize("count", [100, 500, 2000])
def test_growing_inventory_download_counts(tmp_path, count):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {f"data/{i:05}.json": str(i).encode() for i in range(count)}
    first = commit(api, files)
    old = manifest(files, first)
    w = writer(api, tmp_path)
    assert w.verify(first, old, tmp_path / "wire").passed
    assert len(api.downloads) == count
    # Two files have genuinely new content. Both MUST be reread at the new SHA.
    files["data/00000.json"] = b"changed-0"
    files["data/00001.json"] = b"changed-1"
    second = commit(api, files)
    new = manifest(files, second)
    api.downloads.clear()
    assert w.verify(second, new, tmp_path / "wire", previous_files=old["files"]).passed
    assert len(api.downloads) == 2
    assert {revision for _, revision, _ in api.downloads} == {second}
    assert {name for _, _, name in api.downloads} == {
        "data/00000.json",
        "data/00001.json",
    }
    # Metadata fetches are bounded batches, not one API request per retained file.
    assert len(api.metadata_calls) == 2 * ((count + 99) // 100)
    api.downloads.clear()
    assert w.verify(second, new, tmp_path / "wire", previous_files=old["files"]).passed
    assert (
        not api.downloads
    )  # Download receipts for new content; unchanged proofs for old.


@pytest.mark.parametrize("mode", ["missing", "tampered", "malformed", "size", "dict"])
def test_lfs_fallbacks(tmp_path, mode):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    assert w.verify(sha, manifest(files, sha), tmp_path / "wire").passed
    old = manifest(files, sha)
    sha = commit(api, files)
    api.metadata_mode = mode
    api.downloads.clear()
    assert w.verify(
        sha, manifest(files, sha), tmp_path / "wire", previous_files=old["files"]
    ).passed
    assert len(api.downloads) == (0 if mode == "dict" else 1)


def test_tampered_content_and_metadata_does_not_pass(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    old = manifest(files, sha)
    assert w.verify(sha, old, tmp_path / "wire").passed
    sha = commit(api, {"data/one.json": b"bad"})
    api.metadata_mode = "tampered"
    report = w.verify(
        sha, manifest(files, sha), tmp_path / "wire", previous_files=old["files"]
    )
    assert report.errors == ("hash_mismatch",)


@pytest.mark.parametrize("poison", ["content", "truncated", "symlink", "fifo"])
def test_poisoned_disk_cache_falls_back(tmp_path, poison):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    old = manifest(files, sha)
    assert w.verify(sha, old, tmp_path / "wire").passed
    path = w.verification_session.blobs.root / old["files"][0]["sha256"]
    if poison == "fifo":
        import os

        if not hasattr(os, "mkfifo"):
            pytest.skip("FIFOs unavailable on this platform")
        path.unlink()
        os.mkfifo(path)
    elif poison == "symlink":
        outside = tmp_path / "outside"
        outside.write_bytes(b"one")
        path.unlink()
        try:
            path.symlink_to(outside)
        except OSError:
            pytest.skip("OS does not grant symlink creation")
    else:
        path.write_bytes(b"bad" if poison == "content" else b"o")
    api.downloads.clear()
    # The cache receipt does not authorize skipping the content hash.
    assert w.verify(sha, old, tmp_path / "wire").passed
    assert len(api.downloads) == 1
    if poison == "symlink":
        assert outside.read_bytes() == b"one"


def test_different_commit_repo_and_new_path_require_download(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    assert w.verify(sha, manifest(files, sha), tmp_path / "wire").passed
    second = commit(api, files)
    api.downloads.clear()
    # Identical bytes alone are NOT an exact-commit receipt or ledger proof.
    assert w.verify(second, manifest(files, second), tmp_path / "wire").passed
    assert api.downloads == [("owner/data", second, "data/one.json")]
    api.create_repo("other/data", private=True)
    third = commit(api, files, "other/data")
    other = _HubWriter(
        api,
        "other",
        "data",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
        verification_session=w.verification_session,
    )
    assert other.verify(
        third, manifest(files, third, repo="other/data"), tmp_path / "wire"
    ).passed
    assert api.downloads[-1] == ("other/data", third, "data/one.json")
    files["data/two.json"] = b"one"
    fourth = commit(api, files)
    api.downloads.clear()
    assert w.verify(
        fourth,
        manifest(files, fourth),
        tmp_path / "wire",
        previous_files=manifest({"data/one.json": b"one"}, second)["files"],
    ).passed
    assert api.downloads == [("owner/data", fourth, "data/two.json")]


def test_cache_root_link_rejected_before_directory_creation(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    link = tmp_path / "link"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("OS does not grant symlink creation")
    with pytest.raises(ValueError):
        VerificationSession(link / "must-not-create")
    assert not (outside / "must-not-create").exists()


def test_unpinned_ref_rejected_before_cache(tmp_path):
    api = LfsApi()
    w = writer(api, tmp_path)
    with pytest.raises(PublishError, match="Pinned revision"):
        download_bytes(
            api,
            "owner/data",
            "data/one.json",
            revision="main",
            cache_dir=tmp_path,
            token="fake",
            expected_sha256="a" * 64,
            verification_session=w.verification_session,
        )
    assert not api.downloads and not api.metadata_calls


def test_row_and_secret_evidence_is_content_and_context_bound(tmp_path, monkeypatch):
    from kapa_runtime.releases import hf

    payload = write([record(extra={})], tmp_path / "source").path.read_bytes()
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.parquet": payload}
    sha = commit(api, files)
    m = manifest(files, sha, rows=1)
    w = writer(api, tmp_path)
    calls = []
    scan = hf.scan_secret_payload

    def counted(payload, name, secrets, **kwargs):
        if name.endswith(".parquet"):
            calls.append(name)
        return scan(payload, name, secrets, **kwargs)

    monkeypatch.setattr(hf, "scan_secret_payload", counted)
    assert w.verify(sha, m, tmp_path / "wire").passed
    assert w.verify(sha, m, tmp_path / "wire").passed
    assert calls == ["data/one.parquet"]
    changed = copy.deepcopy(m)
    changed["files"][0]["rows"] = 2
    assert w.verify(sha, changed, tmp_path / "wire").errors == ("row_count_mismatch",)
    # A different secret set must rescan decoded strings, even on a byte-cache hit.
    other = writer(
        api, tmp_path, session=w.verification_session, secret="Synthetic apartment"
    )
    assert other.verify(sha, m, tmp_path / "wire").errors == (
        "file_verification_failed",
    )
    assert len(calls) == 2
    # No decoded scan receipt survives the writer-lock/invocation boundary.
    fresh = writer(api, tmp_path)
    assert fresh.verify(sha, m, tmp_path / "wire", previous_files=m["files"]).passed
    assert len(calls) == 3


def test_conflicting_metadata_invalidates_exact_commit_receipt(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    m = manifest(files, sha)
    assert w.verify(sha, m, tmp_path / "wire").passed
    api.downloads.clear()
    api.metadata_mode = "tampered"
    assert w.verify(sha, m, tmp_path / "wire").passed
    assert api.downloads == [("owner/data", sha, "data/one.json")]


def test_cache_poison_plus_remote_corruption_still_refuses(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    m = manifest(files, sha)
    assert w.verify(sha, m, tmp_path / "wire").passed
    (w.verification_session.blobs.root / m["files"][0]["sha256"]).write_bytes(b"bad")
    api.history[("owner/data", sha)]["data/one.json"] = b"bad"
    assert w.verify(sha, m, tmp_path / "wire").errors == ("hash_mismatch",)


def test_scan_limit_change_does_not_reuse_prior_pass(tmp_path, monkeypatch):
    from kapa_runtime.releases import hf

    payload = write([record(extra={})], tmp_path / "source").path.read_bytes()
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.parquet": payload}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    m = manifest(files, sha, rows=1)
    assert w.verify(sha, m, tmp_path / "wire").passed
    monkeypatch.setattr(hf, "MAX_DECODED_ROWS", 0)
    assert w.verify(sha, m, tmp_path / "wire").errors == ("file_verification_failed",)


def test_incomplete_metadata_never_authorizes_a_cache_hit(tmp_path):
    api = LfsApi()
    api.create_repo("owner/data", private=True)
    files = {"data/one.json": b"one"}
    sha = commit(api, files)
    w = writer(api, tmp_path)
    m = manifest(files, sha)
    assert w.verify(sha, m, tmp_path / "wire").passed
    api.get_paths_info = lambda *args, **kwargs: []
    assert w.verify(sha, m, tmp_path / "wire").errors == ("file_verification_failed",)
