# SPDX-License-Identifier: AGPL-3.0-only
"""Disk-backed fake Hub and bounded-memory state transfer regressions."""

import base64
from io import BytesIO
from pathlib import Path
import shutil
from types import SimpleNamespace
import tracemalloc
from urllib.parse import quote

from huggingface_hub import CommitOperationDelete
import pytest

from kapa_runtime import state_bundle as b
from kapa_runtime.credentials import Secret
from kapa_runtime.releases.hf import PublishError
from test_daily_state import state as _state_fixture, copy_settings
from test_public_promotion import MultiRepoApi

state = _state_fixture


class DiskApi(MultiRepoApi):
    """Keep remote payloads on disk so the fake does not dominate tracemalloc."""

    def __init__(self, root):
        super().__init__()
        self.root = root
        self.uploaded_paths = []

    def create_commit(self, repo_id, *, operations, **kwargs):
        repo = self.repos[repo_id]
        assert kwargs["parent_commit"] == repo["sha"]
        files = dict(repo["files"])
        sha = format(len(self.commits) + 1, "040x")
        for operation in operations:
            if isinstance(operation, CommitOperationDelete):
                files.pop(operation.path_in_repo, None)
                continue
            target = self.root / sha / operation.path_in_repo
            target.parent.mkdir(parents=True, exist_ok=True)
            if operation.path_in_repo == b.INDEX:
                assert isinstance(operation.path_or_fileobj, bytes), (
                    "index must be immutable bytes"
                )
                target.write_bytes(operation.path_or_fileobj)
            else:
                assert isinstance(operation.path_or_fileobj, (str, Path)), (
                    "packs must be file-backed"
                )
                source = Path(operation.path_or_fileobj)
                assert source.is_file()
                self.uploaded_paths.append(source)
                shutil.copyfile(source, target)
            files[operation.path_in_repo] = target
        repo.update(files=files, sha=sha)
        self.history[(repo_id, sha)] = dict(files)
        self.commits.append((repo_id, sha, dict(files)))
        return SimpleNamespace(oid=sha)

    def get_paths_info(self, repo_id, paths, *, revision, expand, **kwargs):
        assert expand
        files = self.history[(repo_id, revision)]
        return [
            SimpleNamespace(
                path=name, size=files[name].stat().st_size, blob_id="b" * 40
            )
            for name in paths
        ]

    def hf_hub_download(self, repo_id, filename, *, revision, cache_dir, **kwargs):
        assert kwargs["force_download"]
        self.downloads.append((repo_id, revision, filename))
        target = Path(cache_dir) / filename
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self.history[(repo_id, revision)][filename], target)
        return str(target)


def test_state_above_old_scaled_budget_has_fixed_memory_peak(
    state, monkeypatch, tmp_path
):
    settings, _ = state
    api = DiskApi(tmp_path / "fake-hub")
    api.create_repo("owner/state", private=True)
    monkeypatch.setattr(b, "IO_BUFFER", 64 * 1024)
    monkeypatch.setattr(b, "MAX_FILE", 16 * 1024 * 1024)
    monkeypatch.setattr(b, "PACK_TARGET", 16 * 1024 * 1024)
    monkeypatch.setattr(b, "MAX_TOTAL", 32 * 1024 * 1024)
    # Scale the old 512 MiB / 2 GiB ratio to 8 MiB / 32 MiB. The
    # 20 MiB input exceeds that old budget by 2.5x, using <=512 KiB files.
    old_scaled_budget = b.MAX_TOTAL // 4
    root = settings.data_root / "accumulation/raw"
    root.mkdir(parents=True)
    for number in range(40):
        with (root / f"{number}.xml").open("wb") as output:
            output.write(number.to_bytes(4, "big"))
            for _ in range(8):
                output.write(b"x" * (64 * 1024 - 1))
    total = sum(path.stat().st_size for path in root.iterdir())
    assert total > old_scaled_budget
    assert not hasattr(b, "MAX_MEMORY_INPUT")
    # Whole-file input reads are forbidden independently of the peak assertion.
    original = Path.read_bytes

    def bounded_read(path):
        if (
            path.is_relative_to(settings.data_root)
            and path.stat().st_size > b.IO_BUFFER
        ):
            pytest.fail("large continuation payload was read into memory")
        return original(path)

    monkeypatch.setattr(Path, "read_bytes", bounded_read)
    tracemalloc.start()
    try:
        result = b.push(settings, initial=True, api=api)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    print(f"streamed logical payload={total}, tracemalloc peak={peak}")
    assert peak < 8 * 1024 * 1024  # fixed bound, far below 20 MiB input/40 MiB copies
    assert result["state"] == "saved"
    assert all(not path.exists() for path in api.uploaded_paths)
    assert not list((settings.cache_dir / "state-transfer").glob("push-*"))
    monkeypatch.setattr(Path, "read_bytes", original)
    index = b.validate_index(api.repos["owner/state"]["files"][b.INDEX].read_bytes())
    # Any implementation buffering a full pack must fail the fixed 8 MiB bound.
    assert max(entry["size"] for entry in index["packs"].values()) > 15 * 1024 * 1024
    restored = copy_settings(settings, "restored-large")
    for operation in (
        lambda: b.pull(restored, api=api),
        lambda: b.gc(restored, api=api),
    ):
        tracemalloc.start()
        try:
            operation()
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        print(f"streamed pull/GC peak={peak}")
        assert peak < 8 * 1024 * 1024
    assert (restored.data_root / "accumulation/raw/39.xml").stat().st_size > 500000


def _boundary_forms(secret):
    raw = secret.encode()

    def percent(value):
        return "".join(f"%{byte:02X}" for byte in value).encode()

    forms = {
        "raw": raw,
        "utf16le": secret.encode("utf-16-le"),
        "utf16be": secret.encode("utf-16-be"),
        "hex": raw.hex().encode(),
        "upperhex": raw.hex().upper().encode(),
        "base64": base64.b64encode(raw),
        "quoted": quote(secret, safe="").encode(),
    }
    return {
        **forms,
        **{"percent_" + key: percent(value) for key, value in forms.items()},
    }


def _boundary_equivalence(secret, forms):
    secrets = (Secret(secret),)
    max_span = max(map(len, forms.values()))
    mismatches = []
    for label, wire in forms.items():
        for offset in range(1024 - max_span, 1025):
            payload = b"a" * offset + wire + b"z" * 1024
            try:
                b.scan_secret_payload(payload, "state-bytes", secrets)
                whole_refused = False
            except PublishError:
                whole_refused = True
            try:
                b._stage_stream(BytesIO(payload), BytesIO(), secrets)
                streamed_refused = False
            except PublishError:
                streamed_refused = True
            if streamed_refused != whole_refused:
                mismatches.append((label, offset))
    return mismatches


def test_all_secret_boundary_offsets_match_whole_scanner(monkeypatch):
    monkeypatch.setattr(b, "IO_BUFFER", 1024)
    secret = "테스트🔑+/not-real"
    assert not _boundary_equivalence(secret, _boundary_forms(secret))


def test_boundary_regression_detects_three_byte_overlap_mutant(monkeypatch):
    monkeypatch.setattr(b, "IO_BUFFER", 1024)
    monkeypatch.setattr(b, "_scan_overlap", lambda secrets: 3)
    secret = "테스트🔑+/not-real"
    # Mutation check: precisely the same exhaustive oracle must find misses.
    assert _boundary_equivalence(secret, _boundary_forms(secret))


def test_streamed_parquet_keeps_schema_and_decoded_secret_checks(state):
    from kapa_runtime.storage.parquet import write_partition
    from test_parquet import record

    settings, api = state
    write_partition(
        [record(building_name="TESTKEY-not-real")],
        settings.data_root / "staging",
        asset_type="apartment",
        transaction_type="sale",
        lawd_code="11110",
        contract_year=2026,
        contract_month=10,
    )
    import pyarrow.parquet as pq

    for path in (settings.data_root / "staging").rglob("*.parquet"):
        table = pq.ParquetFile(path).read()
        pq.write_table(
            table,
            path,
            compression="gzip",
            use_dictionary=False,
            write_statistics=False,
        )
        assert b"TESTKEY-not-real" not in path.read_bytes()
    with pytest.raises(PublishError, match="Upload contains a configured secret"):
        b.push(settings, initial=True, api=api)
    assert not api.commits
    assert not list((settings.cache_dir / "state-transfer").glob("push-*"))


def test_streamed_parquet_rejects_unknown_schema(state):
    import pyarrow as pa
    import pyarrow.parquet as pq

    settings, api = state
    path = settings.data_root / "staging/unknown.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"not_a_runtime_field": [1]}), path)
    with pytest.raises(
        PublishError, match="^Parquet schema outside runtime allowlist$"
    ):
        b.push(settings, initial=True, api=api)
    assert not api.commits


def test_frozen_source_change_before_pack_refuses(state, monkeypatch):
    settings, api = state
    original = b._pack_index

    def corrupt(files, sources, *args, **kwargs):
        source = next(iter(sources.values()))
        with source.open("r+b") as output:
            output.write(b"X")
        return original(files, sources, *args, **kwargs)

    monkeypatch.setattr(b, "_pack_index", corrupt)
    with pytest.raises(b.StateBundleError, match="^state_content_corrupt$"):
        b.push(settings, initial=True, api=api)
    assert not api.commits
    assert not list((settings.cache_dir / "state-transfer").glob("push-*"))


def test_reused_dense_and_sparse_ranges_are_streamed(state, monkeypatch):
    settings, api = state
    root = settings.data_root / "accumulation/raw"
    root.mkdir(parents=True)
    (root / "a").write_bytes(b"a" * 100000)
    (root / "b").write_bytes(b"b" * 100000)
    b.push(settings, initial=True, api=api)
    # Force legacy/unproven sparse verification; forbid the bytes download path.
    import json

    receipt = settings.data_root / b.RECEIPT
    bound = json.loads(receipt.read_bytes())
    del bound["index_digest"]
    receipt.write_bytes(b.encoded(bound))
    (root / "b").unlink()
    original = b._read

    def index_only(writer, settings, head, name):
        assert name == b.INDEX
        return original(writer, settings, head, name)

    monkeypatch.setattr(b, "_read", index_only)
    b.push(settings, api=api)


def test_remote_stream_corruption_and_escape_refuse(state, monkeypatch, tmp_path):
    settings, api = state
    b.push(settings, initial=True, api=api)
    value = b.validate_index(api.repos["owner/state"]["files"][b.INDEX])
    name, entry = next(iter(value["packs"].items()))
    writer = b._writer(settings, api)
    head = api.repos["owner/state"]["sha"]
    payload = api.history[(writer.repo_id, head)][name]
    api.history[(writer.repo_id, head)][name] = bytes([payload[0] ^ 1]) + payload[1:]
    with pytest.raises(b.StateBundleError, match="^state_content_corrupt$"):
        with b._remote_stream(writer, settings, head, name, entry):
            pytest.fail("corrupt pack was yielded")
    outside = tmp_path / "outside"
    outside.write_bytes(payload)
    monkeypatch.setattr(api, "hf_hub_download", lambda *args, **kwargs: str(outside))
    with pytest.raises(b.StateBundleError, match="^state_download_path_refused$"):
        with b._remote_stream(writer, settings, head, name, entry):
            pytest.fail("outside path was yielded")
    assert outside.read_bytes() == payload
