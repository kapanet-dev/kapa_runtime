# SPDX-License-Identifier: AGPL-3.0-only
import hashlib

from kapa_runtime.releases.hf import _HubWriter
from test_hf_publish import FakeHfApi, FakeSecret, manifest_for


class CountedList(list):
    def __init__(self, values):
        super().__init__(values)
        self.contains_calls = 0

    def __contains__(self, value):
        self.contains_calls += 1
        return super().__contains__(value)


def make_writer():
    return _HubWriter(
        FakeHfApi(),
        "owner",
        "data",
        role="market",
        secret_values=lambda: [FakeSecret()],
        download_workers=1,
    )


def test_delta_uses_index_for_each_payload(tmp_path, monkeypatch):
    parent = "b" * 40
    paths = [f"data/{i:04}.json" for i in range(200)]
    remote = CountedList(paths + ["data/deleted.json"])
    writer = make_writer()
    monkeypatch.setattr(writer, "_require_head", lambda sha: None)
    monkeypatch.setattr(writer, "_head_tree", lambda: (parent, remote))
    monkeypatch.setattr(writer, "_prefetch_metadata", lambda *args: None)
    monkeypatch.setattr(writer, "_lfs_changed", lambda *args: False)
    payloads = {name: b"{}" for name in reversed(paths)}
    payloads["data/new.json"] = b"{}"
    operations, _ = writer._delta_plan(
        payloads, parent, tmp_path, ["data/deleted.json"]
    )
    assert [(op.path_in_repo, type(op).__name__) for op in operations] == [
        ("data/new.json", "CommitOperationAdd"),
        ("data/deleted.json", "CommitOperationDelete"),
    ]
    assert remote.contains_calls <= 1


def test_verify_retained_membership_is_indexed(tmp_path, monkeypatch):
    api = FakeHfApi()
    api.files = {
        "current.json": b"{}",
        **{f"data/{i:04}.json": b"{}" for i in range(100)},
    }
    remote = CountedList(reversed(list(api.files)))
    writer = _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [FakeSecret()],
        download_workers=1,
    )
    monkeypatch.setattr(writer, "_list_files", lambda sha: remote)
    digest = hashlib.sha256(b"{}").hexdigest()
    previous = [
        {"path": name, "sha256": digest, "rows": 0}
        for name in api.files
        if name != "current.json"
    ]
    previous.append({"path": "data/missing.json", "sha256": digest, "rows": 0})
    report = writer.verify(
        "b" * 40,
        manifest_for({"current.json": b"{}"}),
        tmp_path,
        previous_files=previous,
    )
    assert report.errors == ("retained_file_missing",)
    assert report.checked_files == ("current.json",)
    assert remote.contains_calls <= 1
