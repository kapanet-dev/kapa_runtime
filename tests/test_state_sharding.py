# SPDX-License-Identifier: AGPL-3.0-only
"""Offline state format, transactional publication, and explicit GC regressions."""

from collections import Counter
import json

from huggingface_hub import CommitOperationAdd, CommitOperationDelete
import pytest

from kapa_runtime import cli, state_bundle as b
from kapa_runtime.releases.hf import PublishError
from test_daily_state import state as _state_fixture, copy_settings

state = _state_fixture


def strict_commits(api, monkeypatch):
    original = api.create_commit
    calls = []

    def commit(repo, *, operations, **kwargs):
        assert kwargs["parent_commit"] == api.repos[repo]["sha"]
        assert 0 < len(operations) <= 90
        calls.append(list(operations))
        return original(repo, operations=operations, **kwargs)

    monkeypatch.setattr(api, "create_commit", commit)
    return calls


def add_files(settings, count=200):
    root = settings.data_root / "accumulation/raw"
    root.mkdir(parents=True, exist_ok=True)
    for number in range(count):
        (root / f"{number}.xml").write_bytes(f"<page>{number}</page>".encode())


def index(api):
    return b.validate_index(api.repos["owner/state"]["files"][b.INDEX])


def legacy(settings, api):
    files, operations = {}, []
    for name in ("operator-policy.json", "state/runtime.sqlite3"):
        payload = (settings.data_root / name).read_bytes()
        sha = b.digest(payload)
        files[name] = {"sha256": sha, "size": len(payload)}
        operations.append(
            CommitOperationAdd(path_in_repo="blobs/" + sha, path_or_fileobj=payload)
        )
    old = {
        "format": "kapa-state/1",
        "files": files,
        "digest": b.digest(b.encoded(files)),
    }
    operations.append(
        CommitOperationAdd(path_in_repo=b.INDEX, path_or_fileobj=b.encoded(old))
    )
    api.create_commit("owner/state", operations=operations)
    return old


def test_two_byte_fanout():
    # Exercise every possible prefix, not just probabilistically distinct hashes.
    paths = [b.pack_path(f"{prefix:04x}" + "0" * 60) for prefix in range(65536)]
    folders = Counter("/".join(path.split("/")[:3]) for path in paths)
    assert len(folders) == 65536 and max(folders.values()) == 1
    assert len({path.split("/")[1] for path in paths}) == 256
    for path in paths:
        assert b._managed_object(path)
    assert not b._managed_object("blobs/ff/ff/" + "0" * 64 + ".pack")
    assert not b._managed_object("blobs/00/00/../../secret.pack")


def test_many_blobs_one_pack_roundtrip(state):
    settings, api = state
    add_files(settings)
    # Pack both file types; duplicate bytes and empty files have valid ranges.
    from kapa_runtime.storage.parquet import write_partition
    from test_parquet import record

    write_partition(
        [record()],
        settings.data_root / "staging",
        asset_type="apartment",
        transaction_type="sale",
        lawd_code="11110",
        contract_year=2026,
        contract_month=10,
    )
    (settings.data_root / "daily").mkdir()
    (settings.data_root / "daily/STOP").write_bytes(b"")
    (settings.data_root / "daily/example.json").write_bytes(b"{}")
    result = b.push(settings, initial=True, api=api)
    value = index(api)
    assert value["format"] == "kapa-state/2"
    assert result["packs"] == 2  # immutable evidence and mutable continuation
    assert len(value["blobs"]) < len(value["files"])  # duplicate policy/pending bytes
    assert b.CHECKPOINT not in value["files"] and b.RECEIPT not in value["files"]
    restored = copy_settings(settings, "restored")
    b.pull(restored, api=api)
    for name in value["files"]:
        if name != "state/runtime.sqlite3":  # reconstruction can migrate the ledger
            assert (restored.data_root / name).read_bytes() == (
                settings.data_root / name
            ).read_bytes()


def test_incremental_keeps_old_pack_and_no_automatic_delete(state):
    settings, api = state
    b.push(settings, initial=True, api=api)
    before = index(api)
    (settings.data_root / "operator-policy.json").write_bytes(b'{"changed":true}')
    b.push(settings, api=api)
    after = index(api)
    old_db = before["blobs"][before["files"]["state/runtime.sqlite3"]["sha256"]]
    assert after["blobs"][after["files"]["state/runtime.sqlite3"]["sha256"]] == old_db
    assert len(after["packs"]) == 2
    assert set(before["packs"]) <= set(api.repos["owner/state"]["files"])
    count = len(api.commits)
    b.push(settings, api=api)
    assert len(api.commits) == count


@pytest.mark.parametrize(
    "change",
    [
        "digest",
        "offset",
        "length",
        "pack_path",
        "pack_sha",
        "blob_sha",
        "boolean",
        "missing_blob",
        "extra_pack",
    ],
)
def test_tampered_index_refused(state, change):
    settings, api = state
    b.push(settings, initial=True, api=api)
    value = index(api)
    sha = next(iter(value["blobs"]))
    ref = value["blobs"][sha]
    pack = ref["pack"]
    if change == "digest":
        value["digest"] = "0" * 64
    else:
        if change == "offset":
            ref["offset"] = value["packs"][pack]["size"] + 1
        elif change == "length":
            ref["length"] += 1
        elif change == "pack_path":
            ref["pack"] = "blobs/../outside"
        elif change == "pack_sha":
            value["packs"][pack]["sha256"] = "f" * 64
        elif change == "blob_sha":
            ref["sha256"] = "f" * 64
        elif change == "boolean":
            ref["offset"] = True
        elif change == "missing_blob":
            del value["blobs"][sha]
        else:
            value["packs"][b.pack_path("f" * 64)] = {"sha256": "f" * 64, "size": 0}
        value["digest"] = b.index_digest(value)
    api.create_commit(
        "owner/state",
        operations=[
            CommitOperationAdd(path_in_repo=b.INDEX, path_or_fileobj=b.encoded(value))
        ],
    )
    target = copy_settings(settings, "tampered")
    code = {"digest": "state_index_invalid", "length": "state_pack_overlap"}.get(
        change, "state_pack_index_invalid"
    )
    with pytest.raises(b.StateBundleError, match="^" + code + "$"):
        b.pull(target, api=api)
    assert not target.state_db.exists()


def test_valid_pack_hash_cannot_replace_individual_hash_check(state):
    settings, api = state
    b.push(settings, initial=True, api=api)
    value = index(api)
    old_name = next(iter(value["packs"]))
    payload = bytearray(api.repos["owner/state"]["files"][old_name])
    payload[-1] ^= 1
    payload = bytes(payload)
    sha = b.digest(payload)
    new_name = b.pack_path(sha)
    value["packs"] = {new_name: {"sha256": sha, "size": len(payload)}}
    for ref in value["blobs"].values():
        ref["pack"] = new_name
    value["digest"] = b.index_digest(value)
    api.create_commit(
        "owner/state",
        operations=[
            CommitOperationAdd(path_in_repo=new_name, path_or_fileobj=payload),
            CommitOperationAdd(path_in_repo=b.INDEX, path_or_fileobj=b.encoded(value)),
        ],
    )
    with pytest.raises(b.StateBundleError, match="state_content_corrupt"):
        b.pull(copy_settings(settings, "individual-hash"), api=api)


def test_missing_pack_refuses_pull_and_push(state):
    settings, api = state
    b.push(settings, initial=True, api=api)
    head = api.repos["owner/state"]["sha"]
    pack = next(iter(index(api)["packs"]))
    # Simulate unavailable content at an unchanged pinned revision.
    del api.history[("owner/state", head)][pack]
    del api.repos["owner/state"]["files"][pack]
    with pytest.raises(b.StateBundleError, match="^state_pack_missing$"):
        b.pull(copy_settings(settings, "missing"), api=api)
    with pytest.raises(b.StateBundleError, match="state_pack_missing"):
        b.push(settings, api=api)


def test_operation_cap_and_index_last(state, monkeypatch):
    settings, api = state
    add_files(settings)
    monkeypatch.setattr(b, "PACK_TARGET", 1)
    calls = strict_commits(api, monkeypatch)
    b.push(settings, initial=True, api=api)
    assert [len(ops) for ops in calls] == [90, 90, 22, 1]
    for _repo, _head, tree in api.commits[:-1]:
        assert b.INDEX not in tree
    assert [op.path_in_repo for op in calls[-1]] == [b.INDEX]
    assert all(isinstance(op, CommitOperationAdd) for ops in calls for op in ops)
    assert b.pull(copy_settings(settings, "capped"), api=api)["state"] == "restored"


@pytest.mark.parametrize("initial", [False, True])
def test_interrupted_push_resume_idempotent(state, monkeypatch, initial):
    settings, api = state
    if not initial:
        b.push(settings, initial=True, api=api)
    old_index = api.repos["owner/state"]["files"].get(b.INDEX)
    add_files(settings)
    monkeypatch.setattr(b, "PACK_TARGET", 1)
    calls = strict_commits(api, monkeypatch)
    original = api.create_commit
    attempts = 0

    def interrupt(repo, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            raise RuntimeError("synthetic interruption before commit")
        return original(repo, **kwargs)

    monkeypatch.setattr(api, "create_commit", interrupt)
    with pytest.raises(RuntimeError):
        b.push(settings, initial=initial, api=api)
    assert api.repos["owner/state"]["files"].get(b.INDEX) == old_index
    first_paths = {op.path_in_repo for op in calls[0]}
    assert (
        json.loads((settings.data_root / b.CHECKPOINT).read_bytes())["head"]
        == api.repos["owner/state"]["sha"]
    )
    if not initial:
        assert (
            b.pull(copy_settings(settings, "old-complete"), api=api)["state"]
            == "restored"
        )
    monkeypatch.setattr(api, "create_commit", original)
    b.push(settings, initial=initial, api=api)
    assert not first_paths.intersection(
        op.path_in_repo for ops in calls[1:] for op in ops
    )
    assert not (settings.data_root / b.CHECKPOINT).exists()
    count = len(calls)
    b.push(settings, api=api)
    assert len(calls) == count
    b.pull(copy_settings(settings, "resumed"), api=api)


def test_concurrent_change_between_batches_refused(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    old_index = api.repos["owner/state"]["files"][b.INDEX]
    add_files(settings)
    monkeypatch.setattr(b, "PACK_TARGET", 1)
    original = api.create_commit
    count = 0

    def race(repo, **kwargs):
        nonlocal count
        count += 1
        if count == 2:
            original(
                repo,
                operations=[
                    CommitOperationAdd(path_in_repo="unrelated", path_or_fileobj=b"x")
                ],
            )
        if kwargs["parent_commit"] != api.repos[repo]["sha"]:
            raise ValueError("expected parent mismatch")
        return original(repo, **kwargs)

    monkeypatch.setattr(api, "create_commit", race)
    with pytest.raises(ValueError, match="expected parent mismatch"):
        b.push(settings, api=api)
    assert api.repos["owner/state"]["files"][b.INDEX] == old_index
    with pytest.raises(b.StateBundleError, match="state_parent_changed"):
        b.push(settings, api=api)


def test_lost_commit_ack_is_adopted_only_as_part_of_the_same_plan(state, monkeypatch):
    # The lost response is indistinguishable from a kill between create_commit
    # and the post-commit checkpoint. The proven own commit is adopted (no
    # duplicate pack upload); without provable lineage the transfer refuses.
    settings, api = state
    original = api.create_commit

    def lost(repo, **kwargs):
        original(repo, **kwargs)
        raise OSError("response lost after server committed")

    monkeypatch.setattr(api, "create_commit", lost)
    with pytest.raises(OSError):
        b.push(settings, initial=True, api=api)
    monkeypatch.setattr(api, "create_commit", original)
    assert b.INDEX not in api.repos["owner/state"]["files"]
    lineage = dict(api.lineage)
    api.lineage.clear()
    with pytest.raises(b.StateBundleError, match="state_parent_changed"):
        b.push(settings, initial=True, api=api)
    api.lineage.update(lineage)
    calls = strict_commits(api, monkeypatch)
    b.push(settings, initial=True, api=api)
    assert [[op.path_in_repo for op in ops] for ops in calls] == [[b.INDEX]]
    assert not (settings.data_root / b.CHECKPOINT).exists()
    assert b.pull(copy_settings(settings, "adopted"), api=api)["state"] == "restored"


def test_resume_after_final_index_checkpoint(state, monkeypatch):
    settings, api = state
    original = b._finish_transfer
    monkeypatch.setattr(
        b,
        "_finish_transfer",
        lambda *args: (_ for _ in ()).throw(RuntimeError("crash")),
    )
    with pytest.raises(RuntimeError):
        b.push(settings, initial=True, api=api)
    count = len(api.commits)
    monkeypatch.setattr(b, "_finish_transfer", original)
    b.push(settings, initial=True, api=api)
    assert len(api.commits) == count
    assert not (settings.data_root / b.CHECKPOINT).exists()


def test_legacy_pull_migrate_and_gc(state):
    settings, api = state
    old = legacy(settings, api)
    restored = copy_settings(settings, "legacy")
    b.pull(restored, api=api)
    assert (restored.data_root / "operator-policy.json").read_bytes() == b"{}"
    b.push(restored, api=api)
    value = index(api)
    assert value["format"] == "kapa-state/2"
    flat = {"blobs/" + entry["sha256"] for entry in old["files"].values()}
    assert flat <= set(api.repos["owner/state"]["files"])
    b.pull(copy_settings(settings, "migrated"), api=api)
    assert b.gc(restored, api=api)["deleted"] == len(flat)
    assert not flat.intersection(api.repos["owner/state"]["files"])
    assert set(value["packs"]) <= set(api.repos["owner/state"]["files"])
    b.pull(copy_settings(settings, "collected"), api=api)


def test_repack_then_explicit_gc_keeps_live_and_unknown(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    old = set(index(api)["packs"])
    (settings.data_root / "operator-policy.json").write_bytes(b'{"changed":true}')
    b.push(settings, api=api)
    b.push(settings, repack=True, api=api)
    assert len(index(api)["packs"]) == 1
    assert old <= set(api.repos["owner/state"]["files"])
    live = set(index(api)["packs"])
    # Insert recognized orphans and unknown files before a fresh pinned pull.
    ops = [
        CommitOperationAdd(
            path_in_repo=b.pack_path(b.digest(str(i).encode())),
            path_or_fileobj=str(i).encode(),
        )
        for i in range(200)
    ]
    ops.append(
        CommitOperationAdd(path_in_repo="blobs/unknown", path_or_fileobj=b"keep")
    )
    api.create_commit("owner/state", operations=ops)
    restored = copy_settings(settings, "gc")
    b.pull(restored, api=api)
    calls = strict_commits(api, monkeypatch)
    result = b.gc(restored, api=api)
    assert result["deleted"] >= 200
    assert all(isinstance(op, CommitOperationDelete) for batch in calls for op in batch)
    assert live <= set(api.repos["owner/state"]["files"])
    assert "blobs/unknown" in api.repos["owner/state"]["files"]
    assert b.gc(restored, api=api)["deleted"] == 0


def test_gc_refuses_broken_current_bundle(state):
    settings, api = state
    b.push(settings, initial=True, api=api)
    pack = next(iter(index(api)["packs"]))
    api.history[("owner/state", api.repos["owner/state"]["sha"])][pack] = b"bad"
    before = len(api.commits)
    with pytest.raises(b.StateBundleError, match="^state_content_corrupt$"):
        b.gc(settings, api=api)
    assert len(api.commits) == before


def test_limits_logical_and_physical_stay_bounded(state, monkeypatch):
    settings, api = state
    monkeypatch.setattr(b, "MAX_FILES", 1)
    with pytest.raises(b.StateBundleError, match="oversize"):
        b.push(settings, initial=True, api=api)
    assert not api.commits
    monkeypatch.setattr(b, "MAX_FILES", 100000)
    b.push(settings, initial=True, api=api)
    value = index(api)
    monkeypatch.setattr(
        b, "MAX_TOTAL", sum(e["size"] for e in value["files"].values()) - 1
    )
    with pytest.raises(b.StateBundleError, match="oversize"):
        b.validate_index(b.encode_index(value))
    monkeypatch.setattr(b, "MAX_TOTAL", 2 * 1024**3)
    monkeypatch.setattr(b, "MAX_INDEX", len(b.encode_index(value)) - 1)
    with pytest.raises(b.StateBundleError, match="index_oversize"):
        b.validate_index(b.encode_index(value))


def test_sparse_pack_budget_requires_repack(state, monkeypatch):
    settings, api = state
    huge = settings.data_root / "daily/large"
    huge.parent.mkdir()
    huge.write_bytes(b"a" * 100000)
    b.push(settings, initial=True, api=api)
    original_bytes = sum(entry["size"] for entry in index(api)["files"].values())
    huge.unlink()
    (settings.data_root / "operator-policy.json").write_bytes(
        b.encoded({"changed": "x" * 10000})
    )
    # Old/current logical state fit; old dead ranges plus new bytes do not.
    monkeypatch.setattr(b, "MAX_TOTAL", original_bytes + 1000)
    b.push(settings, api=api)
    value = index(api)
    assert sum(entry["size"] for entry in value["packs"].values()) < original_bytes
    b.push(settings, repack=True, api=api)


@pytest.mark.parametrize(
    "action,flag", [("pull", "--repack"), ("gc", "--repack"), ("gc", "--initial")]
)
def test_cli_restricts_push_flags(state, monkeypatch, capsys, action, flag):
    settings, _ = state
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *args: settings)
    assert cli.main(["state", action, flag]) == 1
    assert json.loads(capsys.readouterr().out)["error_code"].endswith("only_on_push")


def test_cli_gc_and_repack_dispatch(state, monkeypatch, capsys):
    settings, _ = state
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *args: settings)
    calls = []

    def push(settings, **kwargs):
        calls.append(kwargs)
        return {"state": "saved"}

    monkeypatch.setattr(b, "push", push)
    monkeypatch.setattr(b, "gc", lambda settings: {"state": "collected"})
    assert cli.main(["state", "push", "--repack"]) == 0
    assert calls == [{"initial": False, "repack": True}]
    assert cli.main(["state", "gc"]) == 0


def test_remote_file_ceiling_counts_orphans(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    old_head = api.repos["owner/state"]["sha"]
    (settings.data_root / "operator-policy.json").write_bytes(b'{"new":true}')
    monkeypatch.setattr(b, "MAX_FILES", len(api.repos["owner/state"]["files"]))
    with pytest.raises(b.StateBundleError, match="state_remote_file_limit_gc_required"):
        b.push(settings, api=api)
    assert api.repos["owner/state"]["sha"] == old_head


def test_casefold_and_overlap_rejected(state):
    settings, api = state
    b.push(settings, initial=True, api=api)
    value = index(api)
    # Use an allowed root, so the collision itself is what refuses.
    value["files"]["state/RUNTIME.sqlite3"] = value["files"]["state/runtime.sqlite3"]
    value["digest"] = b.index_digest(value)
    with pytest.raises(b.StateBundleError, match="state_path_collision"):
        b.validate_index(b.encode_index(value))
    value = index(api)
    for ref in value["blobs"].values():
        ref["offset"] = 0
    value["digest"] = b.index_digest(value)
    with pytest.raises(b.StateBundleError, match="state_pack_overlap"):
        b.validate_index(b.encode_index(value))


def test_gc_interruption_resume_and_public_refusal(state, monkeypatch):
    settings, api = state
    legacy(settings, api)
    restored = copy_settings(settings, "legacy-gc")
    b.pull(restored, api=api)
    b.push(restored, api=api)
    monkeypatch.setattr(b, "MAX_OPERATIONS", 1)
    original = api.create_commit
    count = 0

    def interrupted(repo, **kwargs):
        nonlocal count
        count += 1
        if count == 2:
            raise RuntimeError("interrupted GC")
        assert kwargs["parent_commit"] == api.repos[repo]["sha"]
        return original(repo, **kwargs)

    monkeypatch.setattr(api, "create_commit", interrupted)
    with pytest.raises(RuntimeError):
        b.gc(restored, api=api)
    monkeypatch.setattr(api, "create_commit", original)
    assert b.gc(restored, api=api)["deleted"] == 1
    api.repos["owner/state"]["private"] = False
    with pytest.raises(
        PublishError, match="^Dataset visibility differs from explicit configuration$"
    ):
        b.gc(restored, api=api)


@pytest.mark.parametrize("sparse", [False, True])
def test_push_reused_ranges_bound_to_local_content(state, sparse):
    settings, api = state
    root = settings.data_root / "daily"
    root.mkdir()
    (root / "a").write_bytes(b"first")
    (root / "b").write_bytes(b"other")
    (root / "dead").write_bytes(b"gap")
    b.push(settings, initial=True, api=api)
    if sparse:
        (root / "dead").unlink()
    value = index(api)
    first, other = (
        value["blobs"][b.digest(payload)] for payload in (b"first", b"other")
    )
    first["offset"], other["offset"] = other["offset"], first["offset"]
    value["digest"] = b.index_digest(value)
    # Fault injection into the pinned object; CAS is separately covered above.
    encoded = b.encoded(value)
    api.repos["owner/state"]["files"][b.INDEX] = encoded
    api.history[("owner/state", api.repos["owner/state"]["sha"])][b.INDEX] = encoded
    count = len(api.commits)
    with pytest.raises(b.StateBundleError, match="state_content_corrupt"):
        b.push(settings, api=api)
    assert len(api.commits) == count
