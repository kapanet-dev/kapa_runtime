# SPDX-License-Identifier: AGPL-3.0-only
"""Interrupted GC re-sign: adopt only the writer's own planned index commit."""

from dataclasses import replace
import json

from huggingface_hub import CommitOperationAdd
import pytest

from kapa_runtime import state_bundle as b
from test_daily_state import state as _state_fixture, copy_settings
from test_state_resume import Stop, kill_after, checkpoint

state = _state_fixture

KEY = "2b" * 32
REPO = "kapanet-dev/state"


def is_index(ops):
    return b.INDEX in {op.path_in_repo for op in ops}


def interrupt_next_commit(api, monkeypatch):
    """Fail the next commit before the server sees it; return the real commit."""
    original = api.create_commit

    def interrupt(repo, **kwargs):
        monkeypatch.setattr(api, "create_commit", original)
        raise Stop()

    monkeypatch.setattr(api, "create_commit", interrupt)
    return original


def renamed(settings, api, monkeypatch, *, stale):
    """A pacappkor-signed state moved to kapanet-dev, optionally with GC work."""
    monkeypatch.setenv(b.state_auth.ENV, KEY)
    old = replace(settings, hf_namespace="pacappkor")
    api.create_repo("pacappkor/state", private=True)
    b.push(old, initial=True, api=api)
    if stale:
        (old.data_root / "operator-policy.json").write_bytes(b'{"changed":true}')
        b.push(old, api=api)
        b.push(old, repack=True, api=api)
    api.repos[REPO] = api.repos.pop("pacappkor/state")
    for (repo, sha), tree in list(api.history.items()):
        if repo == "pacappkor/state":
            api.history[(REPO, sha)] = tree
    return replace(old, hf_namespace="kapanet-dev")


def unreferenced(api):
    files = api.repos[REPO]["files"]
    index = b.validate_index(
        b.state_auth.verify_migrating(
            files[b.INDEX], bytes.fromhex(KEY), REPO, b.StateBundleError
        )[0]
    )
    return {name for name in files if b._managed_object(name)} - set(index["packs"])


@pytest.mark.parametrize("stale", [False, True])
def test_kill_after_gc_resign_commit_adopts_it(state, monkeypatch, stale):
    settings, api = state
    settings = renamed(settings, api, monkeypatch, stale=stale)
    key = bytes.fromhex(KEY)
    old_signed = api.repos[REPO]["files"][b.INDEX]
    body = b.state_auth.verify(old_signed, key, "pacappkor/state", b.StateBundleError)
    garbage = unreferenced(api)
    assert bool(garbage) == stale
    parent = api.repos[REPO]["sha"]
    kill_after(api, monkeypatch, when=is_index)
    with pytest.raises(Stop):
        b.gc(settings, api=api)
    landed = api.repos[REPO]["sha"]
    assert checkpoint(settings)["head"] == parent != landed
    count = len(api.commits)
    result = b.gc(settings, api=api)
    # No second re-sign: only the deletion batch (if any) is new.
    assert len(api.commits) == count + (1 if stale else 0)
    assert result["deleted"] == len(garbage)
    signed = api.repos[REPO]["files"][b.INDEX]
    assert b.state_auth.verify(signed, key, REPO, b.StateBundleError) == body
    assert not garbage & set(api.repos[REPO]["files"])
    receipt = json.loads((settings.data_root / b.RECEIPT).read_bytes())
    assert receipt["repo"] == REPO and receipt["head"] == api.repos[REPO]["sha"]
    assert not (settings.data_root / b.CHECKPOINT).exists()
    assert b.pull(copy_settings(settings, "after-gc"), api=api)["state"] == "restored"


def test_kill_after_delete_following_resign_resumes(state, monkeypatch):
    settings, api = state
    settings = renamed(settings, api, monkeypatch, stale=True)
    garbage = unreferenced(api)
    kill_after(api, monkeypatch, when=lambda ops: not is_index(ops))
    with pytest.raises(Stop):
        b.gc(settings, api=api)
    count = len(api.commits)
    assert b.gc(settings, api=api)["deleted"] == 0
    assert len(api.commits) == count
    assert not garbage & set(api.repos[REPO]["files"])
    assert (
        b.pull(copy_settings(settings, "after-delete"), api=api)["state"] == "restored"
    )


@pytest.mark.parametrize(
    "foreign", ["other_bytes", "still_legacy", "pack_added", "mixed"]
)
def test_gc_resign_adoption_refuses_anything_but_the_planned_index(
    state, monkeypatch, foreign
):
    settings, api = state
    settings = renamed(settings, api, monkeypatch, stale=False)
    key = bytes.fromhex(KEY)
    body = b.state_auth.verify(
        api.repos[REPO]["files"][b.INDEX], key, "pacappkor/state", b.StateBundleError
    )
    original = interrupt_next_commit(api, monkeypatch)
    with pytest.raises(Stop):
        b.gc(settings, api=api)
    parent = checkpoint(settings)["head"]
    assert parent == api.repos[REPO]["sha"]
    # A leading space keeps a valid, authenticated index with different bytes.
    payload = {
        "other_bytes": b.state_auth.sign(b" " + body, key, REPO),
        "still_legacy": b.state_auth.sign(b" " + body, key, "pacappkor/state"),
        "mixed": b.state_auth.sign(body, key, REPO),
    }.get(foreign)
    operations = (
        [CommitOperationAdd(path_in_repo=b.pack_path("ab" * 32), path_or_fileobj=b"x")]
        if foreign in ("pack_added", "mixed")
        else []
    )
    if payload is not None:
        operations.append(
            CommitOperationAdd(path_in_repo=b.INDEX, path_or_fileobj=payload)
        )
    original(REPO, operations=operations, commit_message=b.COMMIT_TITLE)
    count = len(api.commits)
    with pytest.raises(b.StateBundleError, match="^state_parent_changed$"):
        b.gc(settings, api=api)
    assert len(api.commits) == count
    assert checkpoint(settings)["head"] == parent


@pytest.mark.parametrize("auth", [False, True])
def test_gc_index_only_commit_without_migration_refuses(state, monkeypatch, auth):
    settings, api = state
    if auth:
        monkeypatch.setenv(b.state_auth.ENV, KEY)
    b.push(settings, initial=True, api=api)
    secret = b.state_auth.key(b.StateBundleError)
    body = b.state_auth.verify(
        api.repos["owner/state"]["files"][b.INDEX],
        secret,
        "owner/state",
        b.StateBundleError,
    )
    parent = api.repos["owner/state"]["sha"]
    # The pre-commit checkpoint a lost GC acknowledgement leaves behind.
    (settings.data_root / b.CHECKPOINT).write_bytes(
        b.encoded({"repo": "owner/state", "head": parent, "mode": "gc"})
    )
    api.create_commit(
        "owner/state",
        operations=[
            CommitOperationAdd(
                path_in_repo=b.INDEX,
                path_or_fileobj=b.state_auth.sign(b" " + body, secret, "owner/state"),
            )
        ],
        commit_message=b.COMMIT_TITLE,
    )
    count = len(api.commits)
    with pytest.raises(b.StateBundleError, match="^state_parent_changed$"):
        b.gc(settings, api=api)
    assert len(api.commits) == count
    assert checkpoint(settings)["head"] == parent


def test_gc_resign_landed_is_never_adopted_by_push(state, monkeypatch):
    settings, api = state
    settings = renamed(settings, api, monkeypatch, stale=False)
    kill_after(api, monkeypatch, when=is_index)
    with pytest.raises(Stop):
        b.gc(settings, api=api)
    with pytest.raises(b.StateBundleError, match="^state_parent_changed$"):
        b.push(settings, api=api)
    assert b.gc(settings, api=api)["state"] == "collected"
