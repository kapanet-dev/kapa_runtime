# SPDX-License-Identifier: AGPL-3.0-only
"""A resumed push reuses its base receipt's verified ranges (no re-stream)."""

import hashlib
import json
import re
from types import SimpleNamespace

import pytest

from kapa_runtime import state_bundle as b
from test_daily_state import state as _state_fixture, copy_settings
from test_state_resume import Stop, kill_after, checkpoint

state = _state_fixture

KEY = "2b" * 32


def is_index(ops):
    return b.INDEX in {op.path_in_repo for op in ops}


class LfsApi:
    """Report pinned LFS SHA-256 metadata, as the Hub does for binary packs."""

    def __init__(self, api):
        self._api = api

    def __getattr__(self, name):
        return getattr(self._api, name)

    def get_paths_info(self, repo_id, paths, *, revision, expand, **kwargs):
        files = self._api.history[(repo_id, revision)]
        return [
            SimpleNamespace(
                path=name,
                size=len(files[name]),
                blob_id=hashlib.sha1(files[name]).hexdigest(),
                lfs={
                    "sha256": hashlib.sha256(files[name]).hexdigest(),
                    "size": len(files[name]),
                },
            )
            for name in paths
        ]


def sparse_resume(settings, api, monkeypatch, *, when):
    """Kill a push that reuses a sparse immutable pack; return that pack."""
    root = settings.data_root / "accumulation/raw"
    root.mkdir(parents=True)
    (root / "one").write_bytes(b"first")
    (root / "two").write_bytes(b"other")
    b.push(settings, initial=True, api=api)
    pack = b.validate_index(
        b.state_auth.verify_migrating(
            api.repos["owner/state"]["files"][b.INDEX],
            b.state_auth.key(b.StateBundleError),
            "owner/state",
            b.StateBundleError,
        )[0]
    )["blobs"][b.digest(b"first")]["pack"]
    (root / "two").unlink()
    for number in range(3):
        (root / f"new-{number}").write_bytes(f"<page>{number}</page>".encode())
    kill_after(api, monkeypatch, when=when)
    with pytest.raises(Stop):
        b.push(settings, api=api)
    assert "base" in checkpoint(settings)
    return pack


def streams(monkeypatch):
    seen = []
    original = b._remote_stream

    def remote(writer, settings, head, name, expected, **kwargs):
        seen.append((name, kwargs.get("error_code")))
        return original(writer, settings, head, name, expected, **kwargs)

    monkeypatch.setattr(b, "_remote_stream", remote)
    return seen


@pytest.mark.parametrize("lfs", [False, True])
@pytest.mark.parametrize("auth", [False, True])
@pytest.mark.parametrize("kill", ["pack", "index"])
def test_resume_reuses_base_receipt_ranges(state, monkeypatch, lfs, auth, kill):
    settings, api = state
    if auth:
        monkeypatch.setenv(b.state_auth.ENV, KEY)
    if lfs:
        api = LfsApi(api)
    pack = sparse_resume(
        settings,
        api,
        monkeypatch,
        when=(lambda ops: not is_index(ops)) if kill == "pack" else is_index,
    )
    seen = streams(monkeypatch)
    assert b.push(settings, api=api)["state"] == "saved"
    reads = [code for name, code in seen if name == pack]
    # Never the second, range-comparison stream; the pack SHA-256 is proven
    # once by a download unless pinned LFS metadata already proves it.
    assert reads == ([] if lfs else ["state_remote_blob_corrupt"])
    assert not (settings.data_root / b.CHECKPOINT).exists()
    assert b.pull(copy_settings(settings, "resumed"), api=api)["state"] == "restored"


def test_carried_ranges_never_skip_the_pack_hash_proof(state, monkeypatch):
    settings, api = state
    pack = sparse_resume(settings, api, monkeypatch, when=lambda ops: not is_index(ops))
    head = api.repos["owner/state"]["sha"]
    api.history[("owner/state", head)][pack] = b"x" * len(
        api.history[("owner/state", head)][pack]
    )
    with pytest.raises(b.StateBundleError, match="^state_remote_blob_corrupt$"):
        b.push(settings, api=api)


@pytest.mark.parametrize("doubt", ["receipt_changed", "base_index_mac", "no_base"])
def test_carried_ranges_need_the_unchanged_base_receipt(state, monkeypatch, doubt):
    settings, api = state
    monkeypatch.setenv(b.state_auth.ENV, KEY)
    pack = sparse_resume(settings, api, monkeypatch, when=is_index)
    bound = checkpoint(settings)
    if doubt == "receipt_changed":
        receipt = settings.data_root / b.RECEIPT
        receipt.write_bytes(
            b.encoded(dict(json.loads(receipt.read_bytes()), index_digest="0" * 64))
        )
    elif doubt == "base_index_mac":
        files = api.history[("owner/state", bound["base"]["head"])]
        files[b.INDEX] = re.sub(
            rb'"state_hmac":"[0-9a-f]{64}"',
            b'"state_hmac":"' + b"0" * 64 + b'"',
            files[b.INDEX],
        )
    else:
        del bound["base"]
        (settings.data_root / b.CHECKPOINT).write_bytes(b.encoded(bound))
    seen = streams(monkeypatch)
    assert b.push(settings, api=api)["state"] == "saved"
    # Without a trusted base, the sparse pack takes the independent range check.
    assert (pack, None) in seen
