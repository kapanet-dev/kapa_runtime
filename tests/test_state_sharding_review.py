# SPDX-License-Identifier: AGPL-3.0-only
"""Independent-review regressions: long-running state cost and bounded resources."""

import json
import sqlite3

from huggingface_hub import CommitOperationAdd
import pytest

from kapa_runtime import state_bundle as b
from kapa_runtime.releases.hf import PublishError
from test_daily_state import state as _state_fixture, copy_settings

state = _state_fixture


def lfs_metadata(api, monkeypatch):
    original = api.get_paths_info

    def info(repo, paths, **kwargs):
        entries = original(repo, paths, **kwargs)
        for entry in entries:
            payload = api.history[(repo, kwargs["revision"])][entry.path]
            entry.lfs = {"sha256": b.digest(payload), "size": len(payload)}
        return entries

    monkeypatch.setattr(api, "get_paths_info", info)


def current(api):
    return b.validate_index(api.repos["owner/state"]["files"][b.INDEX])


@pytest.mark.parametrize("lfs", [False, True])
def test_twelve_days_constant_downloads_and_bounded_dead_bytes(state, monkeypatch, lfs):
    settings, api = state
    if lfs:
        lfs_metadata(api, monkeypatch)
    b.push(settings, initial=True, api=api)
    settings = copy_settings(settings, "runner")
    b.pull(settings, api=api)
    root = settings.data_root / "accumulation/data/observations"
    root.mkdir(parents=True, exist_ok=True)
    counts = []
    for day in range(12):
        path = root / f"obs-{day}/raw"
        path.mkdir(parents=True)
        (path / "page.xml").write_bytes((f"<page>{day}</page>" * 100).encode())
        with sqlite3.connect(settings.state_db) as db:
            db.execute("CREATE TABLE IF NOT EXISTS sharding_test(day INTEGER)")
            db.execute("INSERT INTO sharding_test VALUES (?)", (day,))
        daily = settings.data_root / "daily"
        daily.mkdir(exist_ok=True)
        (daily / "summary.json").write_bytes(b.encoded({"day": day}))
        api.downloads.clear()
        b.push(settings, api=api)
        counts.append(sum(name.endswith(".pack") for _, _, name in api.downloads))
        value = current(api)
        classes = {}
        for name, entry in value["files"].items():
            ref = value["blobs"][entry["sha256"]]
            classes.setdefault(ref["pack"], set()).add(b._immutable(name))
        assert all(len(kinds) == 1 for kinds in classes.values())
        physical = sum(entry["size"] for entry in value["packs"].values())
        live = sum(ref["length"] for ref in value["blobs"].values())
        mutable_live = sum(
            ref["length"]
            for ref in value["blobs"].values()
            if classes[ref["pack"]] == {False}
        )
        assert physical - live <= mutable_live / 3
        assert len(value["packs"]) <= day + 3
    assert max(counts) <= 2, counts  # one new evidence pack and one mutable pack
    assert counts[-1] == counts[0]
    b.pull(copy_settings(settings, "verified-final"), api=api)


@pytest.mark.parametrize("bound_receipt", [False, True])
def test_receipt_bound_sparse_ranges_need_no_download(
    state, monkeypatch, bound_receipt
):
    settings, api = state
    root = settings.data_root / "accumulation/raw"
    root.mkdir(parents=True)
    (root / "one.xml").write_bytes(b"first")
    (root / "two.xml").write_bytes(b"other")
    lfs_metadata(api, monkeypatch)
    b.push(settings, initial=True, api=api)
    settings = copy_settings(settings, "pulled")
    b.pull(settings, api=api)
    receipt = settings.data_root / b.RECEIPT
    bound = json.loads(receipt.read_bytes())
    assert bound["index_digest"] == current(api)["digest"]
    if not bound_receipt:
        del bound["index_digest"]  # legacy receipts remain valid, but confer no proof
        receipt.write_bytes(b.encoded(bound))
    (settings.data_root / "accumulation/raw/two.xml").unlink()
    api.downloads.clear()
    b.push(settings, api=api)
    evidence = next(
        ref["pack"]
        for sha, ref in current(api)["blobs"].items()
        if sha == b.digest(b"first")
    )
    reads = [name for _, _, name in api.downloads]
    assert (evidence in reads) is not bound_receipt


def test_compact_index_measured_cost_and_legacy_expanded_read(tmp_path):
    files, payloads = {}, {}
    for number in range(1000):
        payload = f"raw-{number}".encode()
        sha = b.digest(payload)
        files[
            f"accumulation/raw/service=molit-apartment-sale/lawd_code=11110/deal_ymd=202611/run={number:08d}/page-0001.xml"
        ] = {"sha256": sha, "size": len(payload)}
        payloads[sha] = payload
    sha = b.digest(b"db")
    payloads[sha] = b"db"
    files["state/runtime.sqlite3"] = files["operator-policy.json"] = {
        "sha256": sha,
        "size": 2,
    }
    sources = {}
    for sha, payload in payloads.items():
        sources[sha] = tmp_path / sha
        sources[sha].write_bytes(payload)
    value, _ = b._pack_index(files, sources, directory=tmp_path)
    wire = b.encode_index(value)
    compact = json.loads(wire)
    assert isinstance(compact["packs"], list)
    assert all(
        set(ref) == {"pack", "offset", "length"} and type(ref["pack"]) is int
        for ref in compact["blobs"].values()
    )
    old = dict(value, digest=b.index_digest(value))
    old_wire = b.encoded(old)
    v1 = b.encoded(
        {"format": "kapa-state/1", "files": files, "digest": b.digest(b.encoded(files))}
    )
    per_file = len(wire) / len(files)
    print(
        f"index bytes/file: v1={len(v1) / len(files):.2f}, expanded-v2={len(old_wire) / len(files):.2f}, compact-v2={per_file:.2f}; 16MiB files={b.MAX_INDEX / per_file:.0f}; days={b.MAX_INDEX / per_file / 240:.1f}"
    )
    assert len(wire) < len(old_wire) * 0.70
    assert b.validate_index(old_wire)["files"] == b.validate_index(wire)["files"]


@pytest.mark.parametrize(
    "change", ["negative", "boolean", "out_of_range", "redundant_sha", "duplicate_pack"]
)
def test_compact_ordinal_validation(state, change):
    settings, api = state
    b.push(settings, initial=True, api=api)
    value = json.loads(api.repos["owner/state"]["files"][b.INDEX])
    ref = next(iter(value["blobs"].values()))
    if change == "negative":
        ref["pack"] = -1
    elif change == "boolean":
        ref["pack"] = False
    elif change == "out_of_range":
        ref["pack"] = len(value["packs"])
    elif change == "redundant_sha":
        ref["sha256"] = "a" * 64
    else:
        value["packs"].append(value["packs"][0])
    value["digest"] = b.index_digest(value)
    with pytest.raises(b.StateBundleError, match="^state_pack_index_invalid$"):
        b.validate_index(b.encoded(value))


def test_index_eighty_percent_warning_is_value_free(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    size = len(api.repos["owner/state"]["files"][b.INDEX])
    monkeypatch.setattr(b, "MAX_INDEX", size * 5 // 4)
    assert b.push(settings, api=api)["warnings"] == ["state_index_near_limit"]
    assert b.pull(copy_settings(settings, "warning"), api=api)["warnings"] == [
        "state_index_near_limit"
    ]
    monkeypatch.setattr(b, "MAX_INDEX", size * 5 // 4 + 2)
    assert not b._warnings(current(api))


def test_total_preflight_precedes_content_scans_and_commits(state, monkeypatch):
    settings, api = state
    monkeypatch.setattr(b, "MAX_TOTAL", 1)

    def forbidden(*args, **kwargs):
        pytest.fail("payload scan must not start before logical-size preflight")

    monkeypatch.setattr(b, "scan_secret_payload", forbidden)
    with pytest.raises(b.StateBundleError, match="^state_bundle_oversize$"):
        b.push(settings, initial=True, api=api)
    assert not api.commits
    assert not (settings.data_root / b.CHECKPOINT).exists()


@pytest.mark.parametrize(
    "name",
    ["daily/LOCK", "state/a.LOCK", "state/a-WAL", "state/a-ShM", "state/a-JOURNAL"],
)
def test_casefold_exclusions(state, name):
    settings, api = state
    path = settings.data_root / name
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(b"never bundle transient data")
    b.push(settings, initial=True, api=api)
    assert name not in current(api)["files"]
    with pytest.raises(b.StateBundleError, match="^state_path_refused$"):
        b.allowed(name)


def test_pre_review_mixed_pack_is_split_and_no_remote_delete(state):
    settings, api = state
    evidence = settings.data_root / "accumulation/raw/one.xml"
    evidence.parent.mkdir(parents=True)
    evidence.write_bytes(b"raw page")
    files, payloads = {}, {}
    for name in (
        "operator-policy.json",
        "state/runtime.sqlite3",
        "accumulation/raw/one.xml",
    ):
        payload = (settings.data_root / name).read_bytes()
        sha = b.digest(payload)
        files[name] = {"sha256": sha, "size": len(payload)}
        payloads[sha] = payload
    packed = b"".join(payloads[sha] for sha in sorted(payloads))
    pack_sha = b.digest(packed)
    pack = b.pack_path(pack_sha)
    blobs, offset = {}, 0
    for sha in sorted(payloads):
        blobs[sha] = {
            "pack": pack,
            "sha256": sha,
            "offset": offset,
            "length": len(payloads[sha]),
        }
        offset += len(payloads[sha])
    old = dict(
        format="kapa-state/2",
        files=files,
        blobs=blobs,
        packs={pack: {"sha256": pack_sha, "size": len(packed)}},
    )
    old["digest"] = b.index_digest(old)
    api.create_commit(
        "owner/state",
        operations=[
            CommitOperationAdd(path_in_repo=pack, path_or_fileobj=packed),
            CommitOperationAdd(path_in_repo=b.INDEX, path_or_fileobj=b.encoded(old)),
        ],
    )
    restored = copy_settings(settings, "old-expanded")
    b.pull(restored, api=api)
    b.push(restored, api=api)
    value = current(api)
    assert len(value["packs"]) == 2
    assert pack not in value["packs"]
    assert pack in api.repos["owner/state"]["files"]
    b.pull(copy_settings(settings, "new-compact"), api=api)


def test_checkpoint_records_oid_before_postcommit_race_refusal(state, monkeypatch):
    settings, api = state
    original = api.create_commit
    acknowledged = []

    def race(repo, **kwargs):
        result = original(repo, **kwargs)
        acknowledged.append(result.oid)
        original(
            repo,
            operations=[CommitOperationAdd(path_in_repo="other", path_or_fileobj=b"x")],
        )
        return result

    monkeypatch.setattr(api, "create_commit", race)
    with pytest.raises(PublishError, match="^Default-branch head changed$"):
        b.push(settings, initial=True, api=api)
    checkpoint = json.loads((settings.data_root / b.CHECKPOINT).read_bytes())
    assert checkpoint["head"] == acknowledged[0]
    assert checkpoint["head"] != api.repos["owner/state"]["sha"]
    with pytest.raises(b.StateBundleError, match="^state_parent_changed$"):
        b.push(settings, initial=True, api=api)
