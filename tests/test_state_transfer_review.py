# SPDX-License-Identifier: AGPL-3.0-only
"""Final transfer review: immutable index, temp races and receipt provenance."""

import json
from pathlib import Path

import pytest

from kapa_runtime import state_bundle as b
from test_daily_state import state as _state_fixture

state = _state_fixture


def test_index_committed_as_bytes_and_reread_before_receipt(state, monkeypatch):
    settings, api = state
    original_commit, original_finish = api.create_commit, b._finish_transfer
    committed = []

    def commit(repo, **kwargs):
        for op in kwargs["operations"]:
            if op.path_in_repo == b.INDEX:
                assert type(op.path_or_fileobj) is bytes
        result = original_commit(repo, **kwargs)
        if any(op.path_in_repo == b.INDEX for op in kwargs["operations"]):
            committed.append(result.oid)
        return result

    def finish(settings, writer, head, index):
        assert committed == [head]
        assert (writer.repo_id, head, b.INDEX) in api.downloads
        assert not (settings.data_root / b.RECEIPT).exists()
        return original_finish(settings, writer, head, index)

    monkeypatch.setattr(api, "create_commit", commit)
    monkeypatch.setattr(b, "_finish_transfer", finish)
    b.push(settings, initial=True, api=api)
    assert (
        json.loads((settings.data_root / b.RECEIPT).read_bytes())["head"]
        == committed[0]
    )


@pytest.mark.parametrize("corruption", ["byte", "size"])
def test_index_readback_failure_never_writes_receipt(state, monkeypatch, corruption):
    settings, api = state
    original = api.create_commit

    def commit(repo, **kwargs):
        result = original(repo, **kwargs)
        if any(op.path_in_repo == b.INDEX for op in kwargs["operations"]):
            payload = api.history[(repo, result.oid)][b.INDEX]
            payload = b"x" + payload[1:] if corruption == "byte" else payload + b"x"
            api.history[(repo, result.oid)][b.INDEX] = payload
        return result

    monkeypatch.setattr(api, "create_commit", commit)
    with pytest.raises(b.StateBundleError, match="^state_content_corrupt$"):
        b.push(settings, initial=True, api=api)
    assert not (settings.data_root / b.RECEIPT).exists()
    assert (settings.data_root / b.CHECKPOINT).exists()


@pytest.mark.parametrize("when", ["before_operation", "during_upload"])
def test_pack_temp_mutation_cannot_publish_index(state, monkeypatch, when):
    settings, api = state
    if when == "before_operation":
        original = b._verify_reused_ranges

        def change(*args, **kwargs):
            original(*args, **kwargs)
            uploads = args[5]
            path = next(iter(uploads.values()))
            with path.open("r+b") as stream:
                stream.write(b"X")

        monkeypatch.setattr(b, "_verify_reused_ranges", change)
    else:
        original = api.create_commit

        def change(repo, **kwargs):
            for op in kwargs["operations"]:
                if op.path_in_repo != b.INDEX:
                    with Path(op.path_or_fileobj).open("r+b") as stream:
                        stream.write(b"X")
            return original(repo, **kwargs)

        monkeypatch.setattr(api, "create_commit", change)
    with pytest.raises(b.StateBundleError, match="^state_content_corrupt$"):
        b.push(settings, initial=True, api=api)
    assert b.INDEX not in api.repos["owner/state"]["files"]
    assert not (settings.data_root / b.RECEIPT).exists()
    assert bool(api.commits) == (when == "during_upload")


@pytest.mark.parametrize("field", ["index_digest", "repo", "head"])
def test_mismatched_shaped_receipt_cannot_prove_sparse_ranges(
    state, monkeypatch, field
):
    settings, api = state
    root = settings.data_root / "accumulation/raw"
    root.mkdir(parents=True)
    (root / "one").write_bytes(b"first")
    (root / "two").write_bytes(b"other")
    b.push(settings, initial=True, api=api)
    previous = b.validate_index(api.repos["owner/state"]["files"][b.INDEX])
    receipt = settings.data_root / b.RECEIPT
    bound = json.loads(receipt.read_bytes())
    bound[field] = {"index_digest": "0" * 64, "head": "f" * 40, "repo": "other/state"}[
        field
    ]
    receipt.write_bytes(b.encoded(bound))
    writer = b._writer(settings, api)
    head = api.repos["owner/state"]["sha"]
    assert not b._trusted_ranges(settings, writer, head, previous)
    (root / "two").unlink()
    # A legitimate acknowledged checkpoint permits transfer restart, but must
    # not promote a wrong-shaped-content receipt into verified range proof.
    (settings.data_root / b.CHECKPOINT).write_bytes(
        b.encoded({"repo": writer.repo_id, "head": head, "mode": "push"})
    )
    seen = []
    original = b._remote_stream

    def remote(writer, settings, head, name, expected, **kwargs):
        seen.append((name, kwargs))
        return original(writer, settings, head, name, expected, **kwargs)

    monkeypatch.setattr(b, "_remote_stream", remote)
    b.push(settings, api=api)
    pack = previous["blobs"][b.digest(b"first")]["pack"]
    # metadata fallback and independent sparse-range check: no trusted shortcut
    assert (pack, {}) in seen
    assert (pack, {"error_code": "state_remote_blob_corrupt"}) in seen


def test_compact_pack_order_must_be_canonical(state):
    settings, api = state
    root = settings.data_root / "accumulation/raw"
    root.mkdir(parents=True)
    (root / "one").write_bytes(b"evidence")
    b.push(settings, initial=True, api=api)
    value = json.loads(api.repos["owner/state"]["files"][b.INDEX])
    assert len(value["packs"]) == 2
    value["packs"].reverse()
    for ref in value["blobs"].values():
        ref["pack"] = 1 - ref["pack"]
    value["digest"] = b.index_digest(value)
    with pytest.raises(b.StateBundleError, match="^state_pack_index_invalid$"):
        b.validate_index(b.encoded(value))
