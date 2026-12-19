# SPDX-License-Identifier: AGPL-3.0-only
"""State transfer killed between create_commit and its post-commit checkpoint."""

import json

from huggingface_hub import CommitOperationAdd
import pytest

from kapa_runtime import state_bundle as b
from test_daily_state import state as _state_fixture, copy_settings
from test_state_sharding import add_files, strict_commits

state = _state_fixture


class Stop(BaseException):
    """A process kill after the server accepted the commit."""


def kill_after(api, monkeypatch, *, when):
    original = api.create_commit

    def commit(repo, **kwargs):
        result = original(repo, **kwargs)
        if when(kwargs["operations"]):
            monkeypatch.setattr(api, "create_commit", original)
            raise Stop()
        return result

    monkeypatch.setattr(api, "create_commit", commit)


def checkpoint(settings):
    return json.loads((settings.data_root / b.CHECKPOINT).read_bytes())


@pytest.mark.parametrize("initial", [True, False])
def test_kill_after_pack_commit_resumes_without_duplicates(state, monkeypatch, initial):
    settings, api = state
    if not initial:
        b.push(settings, initial=True, api=api)
    add_files(settings, 40)
    monkeypatch.setattr(b, "PACK_TARGET", 1)
    kill_after(
        api,
        monkeypatch,
        when=lambda ops: b.INDEX not in {op.path_in_repo for op in ops},
    )
    parent = api.repos["owner/state"]["sha"]
    with pytest.raises(Stop):
        b.push(settings, initial=initial, api=api)
    assert checkpoint(settings)["head"] == parent != api.repos["owner/state"]["sha"]
    landed = set(api.history[("owner/state", api.repos["owner/state"]["sha"])]) - set(
        api.history[("owner/state", parent)]
    )
    calls = strict_commits(api, monkeypatch)
    assert b.push(settings, initial=initial, api=api)["state"] == "saved"
    uploaded = [op.path_in_repo for ops in calls for op in ops]
    assert landed and not landed & set(uploaded) and uploaded[-1] == b.INDEX
    assert not (settings.data_root / b.CHECKPOINT).exists()
    count = len(api.commits)
    b.push(settings, api=api)
    assert len(api.commits) == count
    assert b.pull(copy_settings(settings, "resumed"), api=api)["state"] == "restored"


def test_kill_after_index_commit_finishes_without_a_new_commit(state, monkeypatch):
    settings, api = state
    kill_after(
        api, monkeypatch, when=lambda ops: b.INDEX in {op.path_in_repo for op in ops}
    )
    with pytest.raises(Stop):
        b.push(settings, initial=True, api=api)
    count = len(api.commits)
    assert b.push(settings, initial=True, api=api)["state"] == "saved"
    assert len(api.commits) == count
    receipt = json.loads((settings.data_root / b.RECEIPT).read_bytes())
    assert receipt["head"] == api.repos["owner/state"]["sha"]
    assert b.pull(copy_settings(settings, "resumed"), api=api)["state"] == "restored"


def test_index_that_differs_from_the_resumed_plan_is_refused(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    add_files(settings, 3)
    kill_after(
        api, monkeypatch, when=lambda ops: b.INDEX in {op.path_in_repo for op in ops}
    )
    with pytest.raises(Stop):
        b.push(settings, api=api)
    (settings.data_root / "accumulation/raw/new.xml").write_bytes(
        b"<page>changed after kill</page>"
    )
    count = len(api.commits)
    with pytest.raises(b.StateBundleError, match="^state_parent_changed$"):
        b.push(settings, api=api)
    assert len(api.commits) == count


@pytest.mark.parametrize(
    "foreign", ["title", "unmanaged", "unplanned_pack", "two_commits", "mixed"]
)
def test_any_other_divergence_still_refuses(state, monkeypatch, foreign):
    settings, api = state
    b.push(settings, initial=True, api=api)
    add_files(settings, 3)
    original = api.create_commit

    def interrupt(repo, **kwargs):
        monkeypatch.setattr(api, "create_commit", original)
        raise Stop()

    monkeypatch.setattr(api, "create_commit", interrupt)
    with pytest.raises(Stop):
        b.push(settings, api=api)
    parent = checkpoint(settings)["head"]
    assert parent == api.repos["owner/state"]["sha"]
    title = {"commit_message": b.COMMIT_TITLE}
    pack = b.pack_path("ab" * 32)
    if foreign == "title":
        original(
            "owner/state",
            operations=[CommitOperationAdd(path_in_repo=pack, path_or_fileobj=b"x")],
        )
    elif foreign == "unmanaged":
        original(
            "owner/state",
            operations=[
                CommitOperationAdd(path_in_repo="other.bin", path_or_fileobj=b"x")
            ],
            **title,
        )
    elif foreign == "unplanned_pack":
        original(
            "owner/state",
            operations=[CommitOperationAdd(path_in_repo=pack, path_or_fileobj=b"x")],
            **title,
        )
    elif foreign == "mixed":
        original(
            "owner/state",
            operations=[
                CommitOperationAdd(path_in_repo=pack, path_or_fileobj=b"x"),
                CommitOperationAdd(path_in_repo=b.INDEX, path_or_fileobj=b"{}"),
            ],
            **title,
        )
    else:
        for _ in range(2):
            original(
                "owner/state",
                operations=[
                    CommitOperationAdd(path_in_repo=pack, path_or_fileobj=b"x")
                ],
                **title,
            )
    count = len(api.commits)
    with pytest.raises(b.StateBundleError, match="^state_parent_changed$"):
        b.push(settings, api=api)
    assert len(api.commits) == count
    assert checkpoint(settings)["head"] == parent


def test_mode_switch_never_adopts(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    add_files(settings, 3)
    kill_after(
        api,
        monkeypatch,
        when=lambda ops: b.INDEX not in {op.path_in_repo for op in ops},
    )
    with pytest.raises(Stop):
        b.push(settings, api=api)
    with pytest.raises(b.StateBundleError, match="^state_parent_changed$"):
        b.push(settings, repack=True, api=api)
    with pytest.raises(b.StateBundleError, match="^state_parent_changed$"):
        b.gc(settings, api=api)
    assert b.push(settings, api=api)["state"] == "saved"


def test_kill_after_gc_delete_commit_resumes(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    (settings.data_root / "operator-policy.json").write_bytes(b'{"changed":true}')
    b.push(settings, api=api)
    b.push(settings, repack=True, api=api)
    index = b.validate_index(api.repos["owner/state"]["files"][b.INDEX])
    stale = {
        n for n in api.repos["owner/state"]["files"] if b._managed_object(n)
    } - set(index["packs"])
    assert stale
    kill_after(api, monkeypatch, when=lambda ops: True)
    with pytest.raises(Stop):
        b.gc(settings, api=api)
    count = len(api.commits)
    assert b.gc(settings, api=api) == {
        "state": "collected",
        "commit_sha": api.repos["owner/state"]["sha"],
        "deleted": 0,
    }
    assert len(api.commits) == count
    assert not stale & set(api.repos["owner/state"]["files"])
    assert b.pull(copy_settings(settings, "collected"), api=api)["state"] == "restored"


def test_recovery_requires_exact_recorded_head(state, monkeypatch):
    settings, api = state
    head = b.push(settings, initial=True, api=api)["commit_sha"]
    target = copy_settings(settings, "recovery")
    with monkeypatch.context() as patch:
        patch.setattr(b, "_read", lambda *args: pytest.fail("unexpected index read"))
        for wrong in ("", head[:-1], "f" * len(head)):
            with pytest.raises(b.StateBundleError, match="state_parent_changed"):
                b.pull(target, api=api, expected_head=wrong)
            assert not target.data_root.exists()
    assert b.pull(target, api=api, expected_head=head)["commit_sha"] == head
