# SPDX-License-Identifier: AGPL-3.0-only
"""Private, bounded content-addressed continuation state; no snapshot backups."""

from __future__ import annotations

from contextlib import contextmanager, nullcontext
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import tempfile
import threading

from huggingface_hub import CommitOperationAdd, CommitOperationDelete

from . import pipeline as p, state_auth
from .credentials import Secret, load_secret
from .releases.activate import _atomic_write
from .releases import hf as hub
from .releases.hf import _HubWriter, download_bytes, scan_secret_payload
from .releases.manifest import (
    historical_hf_repo_alias,
    historical_hf_revision,
    manifest_digest,
    relative_path,
)
from .releases.manifest_v2 import resolve_snapshot, resolve_snapshot_inventory
from .releases.snapshot import _install_directory, materialize
from .storage.parquet import _safe_path
from .storage.state import StateStore

MAX_FILE = 256 * 1024 * 1024
MAX_TOTAL = 2 * 1024 * 1024 * 1024
MAX_FILES = 100_000
MAX_INDEX = 16 * 1024 * 1024
PACK_TARGET = 64 * 1024 * 1024
# Payload buffers are independent of the 2 GiB logical-state budget.
IO_BUFFER = 1024 * 1024
MUTABLE_DEAD_FRACTION = 0.25
MAX_OPERATIONS = 90
CHECKPOINT = ".state-transfer.json"
PACK_PATH = re.compile(r"blobs/([0-9a-f]{2})/([0-9a-f]{2})/([0-9a-f]{64})\.pack")
ROOTS = {"state", "accumulation", "staging", "manifests", "daily"}
INDEX = "state-index.json"
RECEIPT = ".state-parent.json"
COMMIT_TITLE = "Save private continuation state"


class StateBundleError(p.PipelineError):
    """Static bundle codes survive the CLI envelope without exposing input values."""


def encoded(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def pack_path(sha):
    return f"blobs/{sha[:2]}/{sha[2:4]}/{sha}.pack"


def index_digest(index):
    content = (
        index["files"]
        if index["format"] == "kapa-state/1"
        else {key: index[key] for key in ("files", "blobs", "packs")}
    )
    return digest(encoded(content))


def encode_index(index):
    """Compact wire v2; expanded maps remain an implementation detail."""
    if index["format"] == "kapa-state/1" or isinstance(index["packs"], list):
        return encoded(index)
    names = sorted(index["packs"])
    ordinals = {name: ordinal for ordinal, name in enumerate(names)}
    wire = dict(
        format="kapa-state/2",
        files=index["files"],
        packs=[index["packs"][name] for name in names],
        blobs={
            sha: {
                "pack": ordinals[ref["pack"]],
                "offset": ref["offset"],
                "length": ref["length"],
            }
            for sha, ref in index["blobs"].items()
        },
    )
    wire["digest"] = index_digest(wire)
    return encoded(wire)


def _expand_index(index):
    if index["format"] != "kapa-state/2" or not isinstance(index["packs"], list):
        return index
    packs = {}
    names = []
    for entry in index["packs"]:
        if (
            not isinstance(entry, dict)
            or set(entry) != {"sha256", "size"}
            or not isinstance(entry["sha256"], str)
            or not re.fullmatch("[0-9a-f]{64}", entry["sha256"])
        ):
            raise StateBundleError("state_pack_index_invalid")
        name = pack_path(entry["sha256"])
        if name in packs:
            raise StateBundleError("state_pack_index_invalid")
        names.append(name)
        packs[name] = entry
    if names != sorted(names) or not isinstance(index["blobs"], dict):
        raise StateBundleError("state_pack_index_invalid")
    blobs = {}
    for sha, ref in index["blobs"].items():
        if (
            not isinstance(ref, dict)
            or set(ref) != {"pack", "offset", "length"}
            or type(ref["pack"]) is not int
            or not 0 <= ref["pack"] < len(names)
        ):
            raise StateBundleError("state_pack_index_invalid")
        blobs[sha] = dict(ref, pack=names[ref["pack"]], sha256=sha)
    return dict(index, packs=packs, blobs=blobs)


def excluded(name):
    folded = name.casefold()
    return folded == "daily/lock" or folded.endswith(
        (".lock", "-wal", "-shm", "-journal")
    )


def allowed(name):
    relative_path(name)
    if (
        name != "operator-policy.json"
        and name.split("/")[0] not in ROOTS
        or excluded(name)
    ):
        raise StateBundleError("state_path_refused")
    return name


_transfer_owner = threading.local()


@contextmanager
def exclusive(settings):
    root = settings.data_root
    _safe_path(root)
    root.parent.mkdir(parents=True, exist_ok=True)
    lock = root.with_name(root.name + ".transfer.lock")
    _safe_path(lock)
    fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    previous = getattr(_transfer_owner, "root", None)
    try:
        _transfer_owner.root = root
        yield
    finally:
        _transfer_owner.root = previous
        os.close(fd)
        lock.unlink()


def _writer(settings, api):
    if settings.hf_visibilities.get("state", "private") != "private":
        raise StateBundleError("state_must_be_private")
    namespace, name = settings.hf_namespace, settings.hf_repos["state"]
    if (
        namespace in ("pacappkor", "kapanet-dev")
        and historical_hf_repo_alias(f"{namespace}/{name}") is None
    ):
        raise StateBundleError("state_repository_id_invalid")
    secret = load_secret("hugging_face_write", settings)
    token = secret.reveal()
    return _HubWriter(
        api if api is not None else p._HubApi(secret),
        namespace,
        name,
        role="state",
        write_token=token,
        read_token=token,
        secret_values=lambda: p._loaded_secrets(settings, hf=True),
    )


def _read(writer, settings, sha, name):
    """Read only bounded index bytes; never allocate the generic 256 MiB buffer."""
    if name != INDEX:
        raise StateBundleError("state_index_invalid")
    entries = writer.api.get_paths_info(
        writer.repo_id,
        [name],
        repo_type="dataset",
        revision=sha,
        expand=True,
        token=writer._read_token,
    )
    if len(entries) != 1 or getattr(entries[0], "path", None) != name:
        raise StateBundleError("state_index_invalid")
    size = getattr(entries[0], "size", None)
    if type(size) is not int or not 0 <= size <= MAX_INDEX:
        raise StateBundleError("state_index_oversize")
    with _remote_stream(
        writer, settings, sha, name, {"size": size, "sha256": None}
    ) as stream:
        return stream.read(size + 1)


@contextmanager
def _local_stream(path):
    """Bounded regular no-link source, with identity/change checks around use."""
    path = Path(path)
    _safe_path(path)
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_size > MAX_FILE:
        raise StateBundleError("state_file_oversize_or_special")

    def identity(info):
        return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        if identity(os.fstat(stream.fileno())) != identity(before):
            raise StateBundleError("state_content_corrupt")
        yield stream
        _safe_path(path)
        if identity(os.fstat(stream.fileno())) != identity(before) or identity(
            path.lstat()
        ) != identity(before):
            raise StateBundleError("state_content_corrupt")


def _copy_checked(path, expected, *, target=None, hasher=None, compare=None):
    """Hash/copy/compare one file without allocating its full payload."""
    own, size = hashlib.sha256(), 0
    with _local_stream(path) as source:
        while chunk := source.read(IO_BUFFER):
            size += len(chunk)
            if size > expected["size"]:
                raise StateBundleError("state_content_corrupt")
            own.update(chunk)
            if hasher is not None:
                hasher.update(chunk)
            if target is not None:
                target.write(chunk)
            if compare is not None and compare.read(len(chunk)) != chunk:
                raise StateBundleError("state_content_corrupt")
    if size != expected["size"] or own.hexdigest() != expected["sha256"]:
        raise StateBundleError("state_content_corrupt")


@contextmanager
def _remote_stream(
    writer, settings, head, name, expected, *, error_code="state_content_corrupt"
):
    """Pinned bounded download, streamed SHA-256, then seekable verified ranges."""
    if not isinstance(head, str) or not re.fullmatch("[0-9a-f]{40}", head):
        raise StateBundleError("state_revision_invalid")
    relative_path(name)
    cache = settings.cache_dir / "state-transfer"
    _safe_path(cache)
    cache = cache.resolve()
    downloaded = info = None
    try:
        entries = writer.api.get_paths_info(
            writer.repo_id,
            [name],
            repo_type="dataset",
            revision=head,
            expand=True,
            token=writer._read_token,
        )
        if len(entries) != 1 or getattr(entries[0], "path", None) != name:
            raise StateBundleError(error_code)
        info = entries[0]
        size = getattr(info, "size", None)
        if (
            type(size) is not int
            or not 0 <= size <= MAX_FILE
            or size != expected["size"]
        ):
            raise StateBundleError(error_code)
        downloaded = writer.api.hf_hub_download(
            writer.repo_id,
            name,
            repo_type="dataset",
            revision=head,
            cache_dir=cache,
            token=writer._read_token,
            force_download=True,
        )
        path = Path(downloaded).resolve(strict=True)
        if path == cache or not path.is_relative_to(cache):
            raise StateBundleError("state_download_path_refused")
        with _local_stream(path) as stream:
            hasher, count = hashlib.sha256(), 0
            while chunk := stream.read(IO_BUFFER):
                count += len(chunk)
                if count > size:
                    raise StateBundleError(error_code)
                hasher.update(chunk)
            # An index has no prior content address on first pull; its own
            # canonical digest is checked by validate_index after this read.
            if (
                count != size
                or (expected["sha256"] is None and name != INDEX)
                or (
                    expected["sha256"] is not None
                    and hasher.hexdigest() != expected["sha256"]
                )
            ):
                raise StateBundleError(error_code)
            stream.seek(0)
            yield stream
    finally:
        # This dedicated transfer cache is disposable, not publication-spool.
        hub._clean_download(cache, writer.repo_id, head, name, info, downloaded)


def _scan_parquet(path, secrets, name=None):
    """Reuse the release scanner's schema/expansion limits, decoding one batch."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from .storage.parquet import runtime_schema_version

    try:
        with _local_stream(path) as source:
            reader = pq.ParquetFile(source)
            s_name = None
            if isinstance(name, str) and name.startswith("accumulation/frozen/"):
                for prefix in (
                    "data/current/",
                    "data/releases/",
                    "manifests/selection/",
                ):
                    marker = "/" + prefix
                    if marker in name:
                        s_name = prefix + name.split(marker, 1)[1]
                        break
            if s_name is not None:
                from .releases.layout_s import physical_schema

                valid = physical_schema(s_name, reader.schema_arrow)
                for value in (reader.schema_arrow.metadata or {}).values():
                    scan_secret_payload(value, "state-parquet-metadata", secrets)
            else:
                valid = runtime_schema_version(reader.schema_arrow) is not None
            if not valid:
                raise hub.PublishError(
                    "Parquet schema outside runtime allowlist", reason="local_scan"
                )
            hub._check_parquet_expansion(reader.metadata)
            rows = string_bytes = 0
            for batch in reader.iter_batches(batch_size=hub.PARQUET_BATCH_ROWS):
                rows += batch.num_rows
                if rows > hub.MAX_DECODED_ROWS:
                    raise hub.PublishError(
                        "Parquet decoded limits exceeded", reason="local_scan"
                    )
                for column in batch.columns:
                    if pa.types.is_string(column.type) or pa.types.is_large_string(
                        column.type
                    ):
                        for scalar in column:
                            value = scalar.as_py()
                            if value is not None:
                                payload = value.encode("utf-8")
                                string_bytes += len(payload)
                                if string_bytes > hub.MAX_DECODED_STRING_BYTES:
                                    raise hub.PublishError(
                                        "Parquet decoded limits exceeded",
                                        reason="local_scan",
                                    )
                                scan_secret_payload(payload, "state-string", secrets)
    except hub.PublishError:
        raise
    except Exception:
        raise hub.PublishError(
            "Parquet secret inspection failed", reason="local_scan"
        ) from None


def _scan_overlap(secrets):
    # Every supported scan pattern is <=3*UTF8-secret length (+base64 padding).
    # One percent-decoding view expands its possible wire span by at most 3.
    # Overlap also covers split %xx and UTF-16/base64/hex encodings.
    return max(
        (9 * len(secret.reveal().encode("utf-8")) + 16 for secret in secrets),
        default=16,
    )


def _stage_source(source, target, name, secrets):
    """Freeze and scan one file; retain only its path, size and hash in memory."""
    with _local_stream(source) as stream, target.open("xb") as output:
        result = _stage_stream(stream, output, secrets)
    if name.casefold().endswith(".parquet"):
        _scan_parquet(target, secrets, name)
    return result


def _stage_stream(stream, output, secrets):
    overlap = _scan_overlap(secrets)
    block = max(IO_BUFFER, overlap)
    tail, size, hasher = b"", 0, hashlib.sha256()
    while chunk := stream.read(block):
        size += len(chunk)
        if size > MAX_FILE:
            raise StateBundleError("state_file_oversize_or_special")
        scan_secret_payload(tail + chunk, "state-bytes", secrets)
        hasher.update(chunk)
        output.write(chunk)
        tail = (tail + chunk)[-overlap:]
    return {"sha256": hasher.hexdigest(), "size": size}


def validate_index(payload):
    if len(payload) > MAX_INDEX:
        raise StateBundleError("state_index_oversize")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise StateBundleError("duplicate_state_key")
            result[key] = value
        return result

    index = json.loads(payload, object_pairs_hook=unique)
    if not isinstance(index, dict) or index.get("format") not in (
        "kapa-state/1",
        "kapa-state/2",
    ):
        raise StateBundleError("state_index_invalid")
    keys = {"format", "files", "digest"}
    if index["format"] == "kapa-state/2":
        keys |= {"blobs", "packs"}
    if set(index) != keys:
        raise StateBundleError("state_index_invalid")
    files = index["files"]
    if (
        not isinstance(files, dict)
        or len(files) > MAX_FILES
        or index_digest(index) != index["digest"]
    ):
        raise StateBundleError("state_index_invalid")
    total = 0
    folded = set()
    for name, entry in files.items():
        allowed(name)
        if name.casefold() in folded:
            raise StateBundleError("state_path_collision")
        folded.add(name.casefold())
        if (
            not isinstance(entry, dict)
            or set(entry) != {"sha256", "size"}
            or not isinstance(entry["sha256"], str)
            or not re.fullmatch("[0-9a-f]{64}", entry["sha256"])
            or type(entry["size"]) is not int
            or not 0 <= entry["size"] <= MAX_FILE
        ):
            raise StateBundleError("state_file_invalid")
        total += entry["size"]
    if total > MAX_TOTAL:
        raise StateBundleError("state_bundle_oversize")
    if "state/runtime.sqlite3" not in files or "operator-policy.json" not in files:
        raise StateBundleError("state_required_file_missing")
    index = _expand_index(index)
    if index["format"] == "kapa-state/2":
        _validate_packs(index)
    return index


def _validate_packs(index):
    blobs, packs = index["blobs"], index["packs"]
    hashes = {entry["sha256"] for entry in index["files"].values()}
    if (
        not isinstance(blobs, dict)
        or not isinstance(packs, dict)
        or set(blobs) != hashes
        or len(packs) > MAX_FILES
    ):
        raise StateBundleError("state_pack_index_invalid")
    for name, entry in packs.items():
        match = PACK_PATH.fullmatch(name)
        if (
            not match
            or name != pack_path(match[3])
            or not isinstance(entry, dict)
            or set(entry) != {"sha256", "size"}
            or entry["sha256"] != match[3]
            or type(entry["size"]) is not int
            or not 0 <= entry["size"] <= MAX_FILE
        ):
            raise StateBundleError("state_pack_index_invalid")
    if sum(entry["size"] for entry in packs.values()) > MAX_TOTAL:
        raise StateBundleError("state_packs_oversize_repack_required")
    ranges = {}
    for sha, entry in blobs.items():
        if (
            not isinstance(entry, dict)
            or set(entry) != {"pack", "offset", "length", "sha256"}
            or entry["sha256"] != sha
            or not isinstance(entry["pack"], str)
            or entry["pack"] not in packs
            or type(entry["offset"]) is not int
            or entry["offset"] < 0
            or type(entry["length"]) is not int
            or not 0 <= entry["length"] <= MAX_FILE
            or entry["offset"] + entry["length"] > packs[entry["pack"]]["size"]
        ):
            raise StateBundleError("state_pack_index_invalid")
        ranges.setdefault(entry["pack"], []).append((entry["offset"], entry["length"]))
    if set(ranges) != set(packs):
        raise StateBundleError("state_pack_index_invalid")
    for entries in ranges.values():
        end = 0
        for offset, length in sorted(entries):
            if offset < end:
                raise StateBundleError("state_pack_overlap")
            end = offset + length
    for entry in index["files"].values():
        if entry["size"] != blobs[entry["sha256"]]["length"]:
            raise StateBundleError("state_pack_index_invalid")


def _checked(payload, entry):
    if len(payload) != entry["size"] or digest(payload) != entry["sha256"]:
        raise StateBundleError("state_content_corrupt")
    return payload


def _checked_range(stream, entry, target=None):
    """Stream one indexed range to an optional file; always verify its own hash."""
    remaining, hasher = entry["size"], hashlib.sha256()
    while remaining:
        chunk = stream.read(min(IO_BUFFER, remaining))
        if not chunk:
            raise StateBundleError("state_content_corrupt")
        remaining -= len(chunk)
        hasher.update(chunk)
        if target is not None:
            target.write(chunk)
    if hasher.hexdigest() != entry["sha256"]:
        raise StateBundleError("state_content_corrupt")


def _contents(writer, settings, head, index, *, destination=None):
    """Stream verified files into an isolated pull root, or discard for GC."""
    members = {}
    for name, entry in index["files"].items():
        if index["format"] == "kapa-state/1":
            pack, offset, pack_entry = "blobs/" + entry["sha256"], 0, entry
        else:
            ref = index["blobs"][entry["sha256"]]
            pack, offset = ref["pack"], ref["offset"]
            pack_entry = index["packs"][pack]
        members.setdefault(pack, (pack_entry, []))[1].append((name, entry, offset))
    for pack, (pack_entry, entries) in members.items():
        with _remote_stream(writer, settings, head, pack, pack_entry) as stream:
            for name, entry, offset in entries:
                stream.seek(offset)
                if destination is None:
                    _checked_range(stream, entry)
                else:
                    target = destination / name
                    _safe_path(target)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    # The entire isolated pull root is installed only after all
                    # hashes and reconstruction checks succeed, or removed.
                    with target.open("xb") as output:
                        _checked_range(stream, entry, output)


def _frozen_bytes(settings, rid, name, expected_sha256):
    """Shared names (notably README/shards) are candidates, never identities."""
    for base in (
        settings.data_root / "accumulation" / "frozen" / rid,
        settings.data_root / "accumulation",
        *sorted(settings.snapshots_dir.glob("*")),
    ):
        candidate = base / relative_path(name)
        _safe_path(candidate)
        if candidate.is_file():
            payload = candidate.read_bytes()
            if digest(payload) == expected_sha256:
                return payload
    raise StateBundleError("pending_snapshot_evidence_missing")


def _reconstruct(settings, api):
    """Restore working selections, plus metadata needed for retained ownership."""
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        # Old ACTIVE rows remain active in the ledger. They are not all roots.
        roots = {
            row["release_id"]
            for row in store.list_releases()
            if row["state"] == "published"
        }
        for path in (
            settings.active_manifest,
            settings.active_manifest.with_name("previous.json"),
        ):
            if path.exists():
                pointer = p._read_manifest(path)
                rid = p._id(pointer["release_id"])
                trusted = p._trusted_published_manifest(settings, store, rid, path=path)
                canonical = p._trusted_published_manifest(settings, store, rid)
                p._require(trusted == canonical, "published_manifest_untrusted")
                roots.add(rid)
        pending = settings.data_root / "daily" / "pending-job.txt"
        if pending.exists():
            rid = p._id(pending.read_text(encoding="utf-8").strip())
            row = store.get_release(rid)
            if row and row["state"] in ("published", "active"):
                roots.add(rid)

        rebuilt = {}

        def published(rid):
            rid = p._id(rid)
            if rid in rebuilt:
                return rebuilt[rid]
            manifest = p._trusted_published_manifest(settings, store, rid)
            publisher = p._publisher(settings, api, read_only=True)
            ref = historical_hf_revision(
                manifest["hugging_face_revisions"], publisher.repo_id
            )
            p._require(ref is not None, "state_market_revision_missing")
            cache = settings.cache_dir / rid

            def load(name):
                return download_bytes(
                    publisher.api,
                    publisher.repo_id,
                    name,
                    revision=ref["commit_sha"],
                    cache_dir=cache,
                    token=publisher._read_token,
                )

            target = settings.snapshots_dir / rid
            try:
                if not target.exists():
                    materialize(manifest, target, load, enabled=True)
                p._verify_local(target, manifest)
            finally:
                if cache.exists():
                    shutil.rmtree(cache)
            rebuilt[rid] = manifest
            return manifest

        def producers(manifest, load):
            if manifest["schema_version"] == "kapa-runtime-release/3":
                # S explicitly carries all retained producer packs. Publication
                # bindings still come from the restored trusted manifests/ledger;
                # do not recursively materialize every historical daily root.
                return set()
            resolved = resolve_snapshot(manifest, load)
            return {
                part["producer_release_id"]
                for part in resolved.get("selected_partitions", [])
                if part["producer_release_id"] != manifest["release_id"]
            }

        needed = set()
        for rid in sorted(roots):
            manifest = published(rid)
            needed.update(
                producers(
                    manifest,
                    lambda name: (
                        settings.snapshots_dir / rid / relative_path(name)
                    ).read_bytes(),
                )
            )
        for rid in sorted(needed):
            published(rid)

        # Pending jobs bind the unpublished manifest, including terminal review
        # jobs whose explicit resume must retain the exact frozen snapshot. A
        # committed publication may remain built until journal finalization.
        for row in store._connection.execute(
            "SELECT job_id,data FROM collection_jobs WHERE state IN ('built','operator-review')"
        ):
            rid, data = p._id(row[0]), json.loads(row[1])
            if rid in rebuilt:
                continue
            manifest = p._read_manifest(settings.manifests_dir / (rid + ".json"))
            final_candidate = None
            if manifest_digest(manifest) != data["snapshot_digest"]:
                # Final envelope installed but ledger still at validated: the
                # frozen journal must bind BOTH documents, not just this ID.
                from .releases.batch import _load

                # A built job need not have begun publication. In a fresh ledger
                # even the journal table is absent, so no exception is authorized.
                p._require(
                    store._connection.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='batch_publications'"
                    ).fetchone(),
                    "frozen_manifest_changed",
                )
                journal = _load(store, rid)
                schema = manifest["schema_version"]
                frozen = journal.get("manifest") if journal else None
                final = journal.get("final_manifest") if journal else None
                p._require(
                    isinstance(frozen, dict)
                    and isinstance(final, dict)
                    and frozen.get("release_id") == manifest["release_id"] == rid
                    and frozen.get("schema_version") == schema
                    and (
                        (schema == "kapa-runtime-release/2" and "kind" not in journal)
                        or (
                            schema == "kapa-runtime-release/3"
                            and journal.get("kind") == "layout-s"
                        )
                    )
                    and manifest_digest(final) == manifest_digest(manifest)
                    and manifest_digest(frozen) == data["snapshot_digest"],
                    "frozen_manifest_changed",
                )
                if schema == "kapa-runtime-release/2":
                    from .releases.batch import _v2_final_pins
                    from .releases.manifest import dumps_manifest

                    _v2_final_pins(journal, final)
                    # Rebuild the *final* local snapshot, including its hash-bound
                    # candidate file, so publishing need not rewrite either manifest.
                    final_candidate = dumps_manifest(frozen).encode()
                else:
                    manifest = frozen
            hashes = {
                ref["path"]: ref["sha256"]
                for ref in manifest.get("coverage_shards", [])
                + manifest.get("selection_files", [])
            }
            if manifest["schema_version"] == "kapa-runtime-release/3":
                hashes.update(
                    {
                        entry["path"]: entry["sha256"]
                        for entry in resolve_snapshot_inventory(
                            manifest,
                            lambda name: _frozen_bytes(
                                settings, rid, name, hashes[name]
                            ),
                        )
                    }
                )

            def load(name):
                if final_candidate is not None and name == "manifests/release.json":
                    return final_candidate
                return _frozen_bytes(settings, rid, name, hashes[name])

            for producer in sorted(producers(manifest, load)):
                published(producer)
            hashes.update(
                {
                    entry["path"]: entry["sha256"]
                    for entry in resolve_snapshot_inventory(manifest, load)
                }
            )
            target = settings.snapshots_dir / rid
            if not target.exists():
                materialize(manifest, target, load, enabled=True)
            p._verify_local(target, manifest)

        # _retained_owners resolves every historical manifest and its origins to
        # validate tombstones and immutable paths. Only their flat coverage shards
        # are needed, not old README/parquet inventories or recursive full copies.
        for row in store.list_releases():
            rid = p._id(row["release_id"])
            if rid in rebuilt or not any(
                e["state"] == "published" and e["evidence"].get("commit_reread") is True
                for e in row["guard_evidence"]
            ):
                continue
            manifest = p._trusted_published_manifest(settings, store, rid)
            refs = manifest.get("coverage_shards", [])
            if not refs:
                continue
            publisher = p._publisher(settings, api, read_only=True)
            ref = historical_hf_revision(
                manifest["hugging_face_revisions"], publisher.repo_id
            )
            p._require(ref is not None, "state_market_revision_missing")
            cache = settings.cache_dir / rid
            target = settings.snapshots_dir / rid
            hashes = {entry["path"]: entry["sha256"] for entry in refs}

            def load(name):
                payload = download_bytes(
                    publisher.api,
                    publisher.repo_id,
                    name,
                    revision=ref["commit_sha"],
                    cache_dir=cache,
                    token=publisher._read_token,
                )
                p._require(digest(payload) == hashes[name], "local_hash_mismatch")
                path = target / relative_path(name)
                _safe_path(path)
                path.parent.mkdir(parents=True, exist_ok=True)
                _atomic_write(path, payload)
                return payload

            try:
                resolve_snapshot(manifest, load)
                p._verify_local(
                    target,
                    {
                        "files": [
                            dict(path=r["path"], sha256=r["sha256"], rows=0)
                            for r in refs
                        ]
                    },
                )
            finally:
                if cache.exists():
                    shutil.rmtree(cache)


def verify(settings, *, api=None):
    """Authenticate and rehearse restore without installing continuation state."""
    approved = os.environ.get("KAPA_APPROVED_RUNTIME_SHA", "")
    if not re.fullmatch("[0-9a-f]{40}", approved):
        raise StateBundleError("state_approved_revision_required")
    state_auth.key(StateBundleError, required=True)
    with tempfile.TemporaryDirectory(prefix="kapa-verify-") as directory:
        isolated = replace(settings, data_root=Path(directory) / "restore")
        result = pull(isolated, api=api)
        try:
            policy = json.loads(
                (isolated.data_root / "operator-policy.json").read_bytes()
            )
        except (OSError, ValueError):
            raise StateBundleError("state_fixture_evidence_invalid") from None
        evidence = policy.get("fixture_evidence") if isinstance(policy, dict) else None
        if (
            not isinstance(evidence, dict)
            or evidence.get("passed") is not True
            or evidence.get("github_revision") != approved
        ):
            raise StateBundleError("state_fixture_evidence_invalid")
    return {"state": "verified", "warnings": result["warnings"]}


def pull(settings, *, api=None, expected_head=None):
    with exclusive(settings):
        root = settings.data_root
        # Never overwrite a working ledger or allow a partial restore to be saved.
        if root.exists() and any(root.iterdir()):
            raise StateBundleError("state_pull_requires_empty_root")
        auth = state_auth.key(
            StateBundleError, required=settings.hf_namespace == "kapanet-dev"
        )
        writer = _writer(settings, api)
        writer._private()
        head, tree = writer._head_tree()
        if expected_head is not None and expected_head != head:
            raise StateBundleError("state_parent_changed")
        if INDEX not in tree:
            raise StateBundleError("state_not_initialized")
        root.parent.mkdir(parents=True, exist_ok=True)
        temp = Path(tempfile.mkdtemp(prefix="state-pull-", dir=root.parent))
        staged = replace(settings, data_root=temp)
        try:
            index_payload = _read(writer, staged, head, INDEX)
            body, _ = state_auth.verify_migrating(
                index_payload, auth, writer.repo_id, StateBundleError
            )
            index = validate_index(body)
            if not _referenced(index) <= set(tree):
                raise StateBundleError("state_pack_missing")
            _contents(writer, staged, head, index, destination=temp)
            con = sqlite3.connect(temp / "state/runtime.sqlite3")
            try:
                if con.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise StateBundleError("state_ledger_corrupt")
            finally:
                con.close()
            _reconstruct(staged, api)
            writer._require_head(head)
            _atomic_write(
                temp / RECEIPT,
                encoded(
                    {
                        "repo": writer.repo_id,
                        "head": head,
                        "index_digest": index["digest"],
                    }
                ),
            )
            if root.exists():
                root.rmdir()
            _install_directory(temp, root)
        finally:
            if temp.exists():
                shutil.rmtree(temp)
        return {
            "state": "restored",
            "commit_sha": head,
            "warnings": ["state_index_near_limit"]
            if len(index_payload) * 5 >= MAX_INDEX * 4
            else [],
        }


def _remote_blob_matches(writer, settings, head, name, expected, *, verified=False):
    """Use pinned LFS or an exact-head verified bundle receipt, never SHA-1 as SHA-256."""
    entries = writer.api.get_paths_info(
        writer.repo_id,
        [name],
        repo_type="dataset",
        revision=head,
        expand=True,
        token=writer._read_token,
    )
    if len(entries) == 1 and getattr(entries[0], "path", None) == name:
        info = entries[0]
        size = getattr(info, "size", None)
        lfs = getattr(info, "lfs", None)
        sha = (
            lfs.get("sha256") if isinstance(lfs, dict) else getattr(lfs, "sha256", None)
        )
        lfs_size = (
            lfs.get("size") if isinstance(lfs, dict) else getattr(lfs, "size", None)
        )
        if type(size) is int and size >= 0 and size != expected["size"]:
            raise StateBundleError("state_remote_blob_corrupt")
        if (
            verified
            and lfs is None
            and type(size) is int
            and size == expected["size"]
            and isinstance(getattr(info, "blob_id", None), str)
            and re.fullmatch("[0-9a-f]{40}", info.blob_id)
        ):
            # The local receipt binds the fully verified pack inventory to this
            # immutable repo/head/index. SHA-1 only identifies ordinary git
            # metadata here; it is NOT compared to or substituted for SHA-256.
            return True
        if (
            isinstance(sha, str)
            and re.fullmatch("[0-9a-f]{64}", sha)
            and type(size) is int
            and size >= 0
            and (lfs_size is None or (type(lfs_size) is int and lfs_size == size))
        ):
            if sha != expected["sha256"] or size != expected["size"]:
                raise StateBundleError("state_remote_blob_corrupt")
            return True
    with _remote_stream(
        writer, settings, head, name, expected, error_code="state_remote_blob_corrupt"
    ):
        pass
    return True


def _load_checkpoint(settings):
    path = settings.data_root / CHECKPOINT
    _safe_path(path)
    if not path.exists():
        return None
    bound = json.loads(path.read_bytes())
    if not isinstance(bound, dict) or set(bound) not in (
        {"repo", "head", "mode"},
        {"repo", "head", "mode", "base"},
    ):
        raise StateBundleError("state_parent_changed")
    return bound


def _receipt_binding(settings, writer):
    """The exact local parent receipt when it is fully bound to this repo."""
    path = settings.data_root / RECEIPT
    _safe_path(path)
    if not path.exists():
        return None
    bound = json.loads(path.read_bytes())
    if (
        isinstance(bound, dict)
        and set(bound) == {"repo", "head", "index_digest"}
        and bound["repo"] == writer.repo_id
        and isinstance(bound["head"], str)
        and re.fullmatch("[0-9a-f]{40}", bound["head"])
        and isinstance(bound["index_digest"], str)
        and re.fullmatch("[0-9a-f]{64}", bound["index_digest"])
    ):
        return bound
    return None


def _checkpoint(settings, writer, head, mode):
    path = settings.data_root / CHECKPOINT
    _safe_path(path)
    value = {"repo": writer.repo_id, "head": head, "mode": mode}
    # ``base`` is the parent receipt this transfer started from. The first
    # checkpoint fixes it and every later one carries it unchanged until
    # _finish_transfer, so a resume can bind trusted ranges to this transfer.
    previous = _load_checkpoint(settings)
    if previous is not None:
        if (
            "base" in previous
            and previous["repo"] == writer.repo_id
            and previous["mode"] == mode
        ):
            value["base"] = previous["base"]
    else:
        base = _receipt_binding(settings, writer)
        if base is not None and base["head"] == head:
            value["base"] = base
    _atomic_write(path, encoded(value))


def _write_head(settings, writer, mode, *, auth=None, locked=None):
    # Configuration may omit the market roles. Historical repo evidence and
    # the pinned remote tree are independent fences, including on initial push.
    market = settings.hf_repos.get("market")
    if market and writer.repo_id in {
        f"{settings.hf_namespace}/{n}"
        for n in (market, settings.hf_staging_names.get("market", market + "-staging"))
    }:
        raise StateBundleError("state_market_destination_refused")
    head, tree = writer._head_tree()  # includes the private visibility check
    if "manifests/release.json" in tree or any(
        n.startswith(("data/", "manifests/coverage/", "manifests/selection/"))
        for n in tree
    ):
        raise StateBundleError("state_market_destination_refused")
    legacy_repo = state_auth.legacy_signing_repo(writer.repo_id)
    pending = _start_transfer(
        settings,
        writer,
        head,
        tree,
        mode,
        legacy_repo=legacy_repo if auth is not None and INDEX in tree else None,
    )
    _safe_path(settings.state_db)
    if not settings.state_db.is_file():
        raise StateBundleError("state_local_ledger_required")
    with (
        nullcontext(locked) if locked is not None else StateStore(settings.state_db)
    ) as store:
        if (
            store.s_bound(writer.repo_id)
            or store._connection.execute(
                "SELECT 1 FROM repository_evidence WHERE repo_id IN (?,?)",
                (writer.repo_id, historical_hf_repo_alias(writer.repo_id)),
            ).fetchone()
        ):
            raise StateBundleError("state_market_destination_refused")
    return head, tree, pending


def _unrecorded_commit(settings, writer, parent, head, tree, mode):
    """Identify the single commit a run made after its pre-commit checkpoint.

    A process killed between ``create_commit`` and the post-commit checkpoint
    leaves the checkpoint at the parent. Only a head whose first parent is that
    exact checkpoint, carrying this writer's commit title and shaped like one
    of its own operations (content-addressed packs added, or the index alone,
    or unreferenced packs deleted by GC), is a candidate. The caller still
    binds it to the resumed plan before adopting it; anything else refuses.
    """
    refused = StateBundleError("state_parent_changed")
    try:
        read = (
            getattr(writer.api, "commit_prefix", None) or writer.api.list_repo_commits
        )
        first, second = read(
            writer.repo_id, revision=head, repo_type="dataset", token=writer._read_token
        )[:2]
        before = writer.api.list_repo_files(
            writer.repo_id,
            repo_type="dataset",
            revision=parent,
            token=writer._read_token,
        )
    except Exception:
        raise refused from None
    if (
        getattr(first, "commit_id", None) != head
        or getattr(first, "title", None) != COMMIT_TITLE
        or getattr(second, "commit_id", None) != parent
        or not isinstance(before, list)
        or len(set(before)) != len(before)
    ):
        raise refused
    added, removed = set(tree) - set(before) - {INDEX}, set(before) - set(tree)
    index_changed = INDEX in tree and (
        INDEX not in before
        or _read(writer, settings, parent, INDEX)
        != _read(writer, settings, head, INDEX)
    )
    if not all(_managed_object(name) for name in added | removed):
        raise refused
    shapes = [bool(added), bool(removed), index_changed]
    # Push modes never delete and GC never adds. GC's index-only shape is its
    # MAC-only re-sign; the caller binds that index byte-for-byte to its plan.
    if (
        shapes.count(True) != 1
        or (removed and mode != "gc")
        or (added and mode == "gc")
    ):
        raise refused
    return {
        "parent": parent,
        "head": head,
        "added": sorted(added),
        "removed": sorted(removed),
        "index": index_changed,
    }


def _adopt_unrecorded(
    settings,
    writer,
    pending,
    mode,
    *,
    planned_packs=(),
    index_settled=False,
    referenced=(),
):
    """Adopt the interrupted commit only if it is exactly part of the resumed plan."""
    if pending is None:
        return
    if (
        not set(pending["added"]) <= set(planned_packs)
        or (pending["index"] and not index_settled)
        or set(pending["removed"]) & set(referenced)
    ):
        raise StateBundleError("state_parent_changed")
    _checkpoint(settings, writer, pending["head"], mode)


def _start_transfer(settings, writer, head, tree, mode, *, legacy_repo=None):
    receipt = settings.data_root / RECEIPT
    _safe_path(receipt)
    bound = _load_checkpoint(settings)
    if bound is not None:
        if bound["repo"] != writer.repo_id or bound["mode"] != mode:
            raise StateBundleError("state_parent_changed")
        if bound["head"] == head:
            return None
        if isinstance(bound["head"], str) and re.fullmatch(
            "[0-9a-f]{40}", bound["head"]
        ):
            return _unrecorded_commit(settings, writer, bound["head"], head, tree, mode)
        raise StateBundleError("state_parent_changed")
    if mode == "initial":
        if INDEX in tree or receipt.exists():
            raise StateBundleError("state_already_initialized")
    else:
        bound = json.loads(receipt.read_bytes()) if receipt.exists() else {}
        if (
            not isinstance(bound, dict)
            or set(bound) not in ({"repo", "head"}, {"repo", "head", "index_digest"})
            or (
                bound["repo"] != writer.repo_id
                and (legacy_repo is None or bound["repo"] != legacy_repo)
            )
            or bound["head"] != head
        ):
            raise StateBundleError("state_parent_changed")
    # Do not create a checkpoint until all local and remote preflights pass.
    return None


def _commit(settings, writer, head, operations, mode):
    if not operations or len(operations) > MAX_OPERATIONS:
        raise StateBundleError("state_commit_operation_limit")
    writer._require_head(head)
    _checkpoint(settings, writer, head, mode)
    result = writer.api.create_commit(
        writer.repo_id,
        repo_type="dataset",
        operations=operations,
        parent_commit=head,
        token=writer._token,
        commit_message=COMMIT_TITLE,
    )
    if not isinstance(result.oid, str) or not re.fullmatch("[0-9a-f]{40}", result.oid):
        raise StateBundleError("state_commit_invalid")
    _checkpoint(settings, writer, result.oid, mode)
    writer._require_head(result.oid)
    return result.oid


def _finish_transfer(settings, writer, head, index):
    writer._require_head(head)
    receipt = settings.data_root / RECEIPT
    _safe_path(receipt)
    _atomic_write(
        receipt,
        encoded(
            {"repo": writer.repo_id, "head": head, "index_digest": index["digest"]}
        ),
    )
    checkpoint = settings.data_root / CHECKPOINT
    _safe_path(checkpoint)
    checkpoint.unlink(missing_ok=True)


def _immutable(name):
    # Only write-once observation evidence is assumed immutable. Everything
    # else (including frozen metadata, manifests and staging) is conservative.
    return name.startswith(("accumulation/data/observations/", "accumulation/raw/"))


def _pack_index(files, sources, previous=None, *, directory):
    """Stream frozen sources into separate immutable/mutable on-disk packs."""
    sizes = {entry["sha256"]: entry["size"] for entry in files.values()}
    blobs, packs, uploads = {}, {}, {}
    immutable = {entry["sha256"] for name, entry in files.items() if _immutable(name)}
    mutable = {entry["sha256"] for name, entry in files.items() if not _immutable(name)}
    immutable -= mutable  # Shared bytes go to the conservative mutable class.
    if previous and previous["format"] == "kapa-state/2":
        old_classes = {}
        for name, entry in previous["files"].items():
            ref = previous["blobs"][entry["sha256"]]
            old_classes.setdefault(ref["pack"], set()).add(_immutable(name))
        live = {}
        for sha in sources.keys() & previous["blobs"].keys():
            ref = previous["blobs"][sha]
            live.setdefault(ref["pack"], []).append(sha)
        for name, hashes in live.items():
            classes = old_classes[name] | {sha in immutable for sha in hashes}
            size = previous["packs"][name]["size"]
            occupied = sum(sizes[sha] for sha in hashes)
            # Also split legacy mixed packs once. No remote deletion occurs.
            if len(classes) != 1 or (
                False in classes
                and size
                and (size - occupied) / size >= MUTABLE_DEAD_FRACTION
            ):
                continue
            for sha in hashes:
                ref = previous["blobs"][sha]
                if sizes[sha] != ref["length"]:
                    raise StateBundleError("state_content_corrupt")
                blobs[sha] = ref
                packs[name] = previous["packs"][name]
        # Approaching the physical bound must not strand an otherwise valid
        # logical state: compact all reused mutable packs before validation.
        new_bytes = sum(sizes[sha] for sha in sources.keys() - blobs.keys())
        if sum(entry["size"] for entry in packs.values()) + new_bytes > MAX_TOTAL:
            for sha in list(blobs):
                if sha not in immutable:
                    del blobs[sha]
            used = {ref["pack"] for ref in blobs.values()}
            packs = {name: entry for name, entry in packs.items() if name in used}
    output, temporary, hasher = None, None, hashlib.sha256()
    offsets, size, sequence = [], 0, 0

    def flush():
        nonlocal output, offsets, size, hasher
        if output is None:
            return
        output.close()
        output = None
        sha = hasher.hexdigest()
        name = pack_path(sha)
        target = directory / ("pack-" + sha)
        os.replace(temporary, target)
        packs[name] = {"sha256": sha, "size": size}
        uploads[name] = target
        for blob_sha, offset, length in offsets:
            blobs[blob_sha] = {
                "pack": name,
                "offset": offset,
                "length": length,
                "sha256": blob_sha,
            }
        offsets, size, hasher = [], 0, hashlib.sha256()

    try:
        for group in (immutable, mutable):
            for sha in sorted(group - blobs.keys()):
                if output is not None and size + sizes[sha] > PACK_TARGET:
                    flush()
                if output is None:
                    temporary = directory / f"pack-{sequence}.tmp"
                    sequence += 1
                    output = temporary.open("xb")
                offsets.append((sha, size, sizes[sha]))
                _copy_checked(
                    sources[sha],
                    {"sha256": sha, "size": sizes[sha]},
                    target=output,
                    hasher=hasher,
                )
                size += sizes[sha]
            flush()
        index = dict(format="kapa-state/2", files=files, blobs=blobs, packs=packs)
        index = validate_index(encode_index(index))
        return index, uploads
    finally:
        if output is not None:
            output.close()


def _trusted_ranges(settings, writer, head, previous):
    receipt = settings.data_root / RECEIPT
    _safe_path(receipt)
    if previous is None or not receipt.exists():
        return False
    return json.loads(receipt.read_bytes()) == {
        "repo": writer.repo_id,
        "head": head,
        "index_digest": previous["digest"],
    }


def _carried_ranges(settings, writer, head, previous, auth):
    """Range refs proven by the receipt this interrupted transfer started from.

    The checkpoint's ``base`` must equal the unchanged local receipt, which a
    pull, push or GC writes only after verifying every range of that exact
    index against packs of the indexed SHA-256. A resumed head reached by this
    transfer's own (recorded or adopted) commits keeps those ranges valid for
    any pack whose content SHA-256 is proven again at the current head. When
    the index itself has moved, the base index is re-read at the base head and
    must pass the HMAC check and equal the receipt digest. Any doubt returns
    no trust, which only selects the slower full range comparison.
    """
    checkpoint = _load_checkpoint(settings)
    base = checkpoint.get("base") if checkpoint is not None else None
    if (
        previous is None
        or previous["format"] != "kapa-state/2"
        or base is None
        or checkpoint["repo"] != writer.repo_id
        or base != _receipt_binding(settings, writer)
        or base["head"] == head
    ):
        return {}
    if base["index_digest"] == previous["digest"]:
        old = previous
    else:
        try:
            body, _ = state_auth.verify_migrating(
                _read(writer, settings, base["head"], INDEX),
                auth,
                writer.repo_id,
                StateBundleError,
            )
            old = validate_index(body)
        except StateBundleError:
            return {}
        if old["format"] != "kapa-state/2" or old["digest"] != base["index_digest"]:
            return {}
    return {sha: (ref, old["packs"][ref["pack"]]) for sha, ref in old["blobs"].items()}


def _warnings(index):
    return (
        ["state_index_near_limit"]
        if len(encode_index(index)) * 5 >= MAX_INDEX * 4
        else []
    )


def _verify_reused_ranges(
    writer, settings, head, index, sources, uploads, *, trusted=False, carried=None
):
    """Bind an old range map to local bytes, not merely to a remote pack hash.

    ``carried`` maps blob SHA-256 to its (ref, pack entry) from a base receipt
    of this resumed transfer; the caller has proven the pack's content SHA-256
    at ``head`` (pinned LFS or a full download, never the blob-id shortcut).
    """
    carried = carried or {}
    members = {}
    for sha, ref in index["blobs"].items():
        if ref["pack"] not in uploads:
            members.setdefault(ref["pack"], []).append((ref["offset"], sha))
    for name, ranges in members.items():
        entry = index["packs"][name]
        position, hasher = 0, hashlib.sha256()
        for offset, sha in sorted(ranges):
            if offset != position:
                break
            size = index["blobs"][sha]["length"]
            _copy_checked(sources[sha], {"sha256": sha, "size": size}, hasher=hasher)
            position += size
        else:
            if position == entry["size"]:
                if hasher.hexdigest() != entry["sha256"]:
                    raise StateBundleError("state_content_corrupt")
                continue
        if trusted:
            # The exact receipt-bound index was verified on pull/prior push;
            # local payload hashes were freshly scanned above. Remote pack
            # metadata was checked against pinned LFS or exact-head receipt proof.
            continue
        if all(carried.get(sha) == (index["blobs"][sha], entry) for _, sha in ranges):
            # Same ranges of a pack with the same SHA-256 that the base receipt
            # verified; local payload hashes were freshly scanned above.
            continue
        # Sparse live packs contain discarded ranges absent from local state.
        # Hash the complete pinned object, then compare each reused live range.
        with _remote_stream(writer, settings, head, name, entry) as packed:
            for offset, sha in ranges:
                packed.seek(offset)
                _copy_checked(
                    sources[sha],
                    {"sha256": sha, "size": index["blobs"][sha]["length"]},
                    compare=packed,
                )


def _snapshot_sources(settings, directory, secrets, *, locked=None):
    """Freeze a coherent on-disk snapshot under the ledger lock, never all bytes."""
    files, sources, total = {}, {}, 0
    with (
        nullcontext(locked) if locked is not None else StateStore(settings.state_db)
    ) as store:
        backup = directory / "ledger.sqlite3"
        destination = sqlite3.connect(backup)
        try:
            store._connection.backup(destination)
            if destination.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                raise StateBundleError("state_ledger_corrupt")
        finally:
            destination.close()
        candidates = [settings.data_root / "operator-policy.json"]
        for name in sorted(ROOTS):
            base = settings.data_root / name
            _safe_path(base)
            if base.exists():
                for parent, dirs, names in os.walk(base, followlinks=False):
                    for child in dirs + names:
                        _safe_path(Path(parent) / child)
                    candidates.extend(Path(parent) / name for name in names)
        selected, estimated = [], 0
        for path in candidates:
            name = path.relative_to(settings.data_root).as_posix()
            if excluded(name):
                continue
            allowed(name)
            _safe_path(path)
            source = backup if path == settings.state_db else path
            if not source.is_file() or source.stat().st_size > MAX_FILE:
                raise StateBundleError("state_file_oversize_or_special")
            estimated += source.stat().st_size
            selected.append((name, source))
            if estimated > MAX_TOTAL or len(selected) > MAX_FILES:
                raise StateBundleError("state_bundle_oversize")
        for number, (name, source) in enumerate(selected):
            scan_secret_payload(name.encode(), "state-path", secrets)
            target = directory / f"input-{number}"
            entry = _stage_source(source, target, name, secrets)
            files[name] = entry
            total += entry["size"]
            if total > MAX_TOTAL:
                raise StateBundleError("state_bundle_oversize")
            if entry["sha256"] in sources:
                target.unlink()
            else:
                sources[entry["sha256"]] = target
    return files, sources


def push(settings, *, initial=False, repack=False, api=None):
    return _push(settings, initial=initial, repack=repack, api=api)


def checkpoint_publication(settings, store, job, journal, *, api=None):
    """Persist the attempted journal under the existing publication writer lock."""
    from .releases.batch import _journal_pointer, _load

    if (
        store.path != settings.state_db
        or store._connection.in_transaction
        or _load(store, job) != journal
    ):
        raise StateBundleError("publication_intent_mismatch")
    digest = _journal_pointer(store, job)["document_blob"]["sha256"]
    ledger = store.path.relative_to(settings.data_root)
    required = {
        ledger.as_posix(): None,
        (ledger.parent / "publication-spool" / digest).as_posix(): digest,
        "daily/pending-job.txt": hashlib.sha256(p._id(job).encode()).hexdigest(),
    }
    return _push(settings, locked=store, required=required, api=api)


def _push(
    settings, *, initial=False, repack=False, api=None, locked=None, required=None
):
    # Only a synchronous publication checkpoint may borrow daily_run's lock.
    borrowed = (
        locked is not None
        and getattr(_transfer_owner, "root", None) == settings.data_root
    )
    with nullcontext() if borrowed else exclusive(settings):
        auth = state_auth.key(
            StateBundleError, required=settings.hf_namespace == "kapanet-dev"
        )
        writer = _writer(settings, api)
        if initial and repack:
            raise StateBundleError("state_initial_repack_refused")
        mode = "initial" if initial else "repack" if repack else "push"
        head, tree, pending = _write_head(
            settings, writer, mode, auth=auth, locked=locked
        )
        previous, resign = None, False
        if INDEX in tree:
            body, resign = state_auth.verify_migrating(
                _read(writer, settings, head, INDEX),
                auth,
                writer.repo_id,
                StateBundleError,
            )
            previous = validate_index(body)
        secrets = tuple(writer.secret_values())
        if auth is not None:
            secrets += (Secret(auth.hex()),)
        transfer = settings.cache_dir / "state-transfer"
        _safe_path(transfer)
        transfer.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="push-", dir=transfer) as temporary:
            directory = Path(temporary)
            files, sources = _snapshot_sources(
                settings, directory, secrets, locked=locked
            )
            for name, digest in (required or {}).items():
                if name not in files or (digest and files[name]["sha256"] != digest):
                    raise StateBundleError("publication_intent_incomplete")
            index, uploads = _pack_index(
                files, sources, None if repack else previous, directory=directory
            )
            encoded_index = state_auth.sign(encode_index(index), auth, writer.repo_id)
            if len(encoded_index) > MAX_INDEX:
                raise StateBundleError("state_index_oversize")
            scan_secret_payload(encoded_index, INDEX, secrets)
            # An interrupted commit must be exactly a part of this same plan.
            _adopt_unrecorded(
                settings,
                writer,
                pending,
                mode,
                planned_packs=index["packs"],
                index_settled=not resign and previous == index,
            )
            tree = set(tree)
            if len(tree | index["packs"].keys() | {INDEX}) > MAX_FILES:
                raise StateBundleError("state_remote_file_limit_gc_required")
            operations = []
            trusted = _trusted_ranges(settings, writer, head, previous)
            verified_packs = _referenced(previous) if trusted else set()
            carried = (
                {}
                if trusted
                else _carried_ranges(settings, writer, head, previous, auth)
            )
            for name, entry in sorted(index["packs"].items()):
                if name in tree:
                    _remote_blob_matches(
                        writer,
                        settings,
                        head,
                        name,
                        entry,
                        verified=name in verified_packs,
                    )
                elif name in uploads:
                    operations.append(name)
                else:
                    raise StateBundleError("state_pack_missing")
            _verify_reused_ranges(
                writer,
                settings,
                head,
                index,
                sources,
                uploads,
                trusted=trusted,
                carried=carried,
            )
            # Frozen inputs are no longer needed; packs live through the commit calls.
            for source in sources.values():
                source.unlink()
            for start in range(0, len(operations), MAX_OPERATIONS):
                batch = []
                for name in operations[start : start + MAX_OPERATIONS]:
                    # Recheck immediately before SDK operation construction;
                    # exact-commit verification below catches later mutation.
                    _copy_checked(uploads[name], index["packs"][name])
                    batch.append(
                        CommitOperationAdd(
                            path_in_repo=name, path_or_fileobj=uploads[name]
                        )
                    )
                head = _commit(settings, writer, head, batch, mode)
                for operation in batch:
                    with _remote_stream(
                        writer,
                        settings,
                        head,
                        operation.path_in_repo,
                        index["packs"][operation.path_in_repo],
                    ):
                        pass
            if resign or previous != index:
                head = _commit_index(settings, writer, head, encoded_index, mode)
            _finish_transfer(settings, writer, head, index)
            return {
                "state": "saved",
                "commit_sha": head,
                "files": len(files),
                "packs": len(index["packs"]),
                "warnings": _warnings(index),
            }


def _commit_index(settings, writer, head, payload, mode):
    head = _commit(
        settings,
        writer,
        head,
        [CommitOperationAdd(path_in_repo=INDEX, path_or_fileobj=payload)],
        mode,
    )
    _checked(
        _read(writer, settings, head, INDEX),
        {"sha256": digest(payload), "size": len(payload)},
    )
    return head


def _referenced(index):
    if index["format"] == "kapa-state/1":
        return {"blobs/" + entry["sha256"] for entry in index["files"].values()}
    return set(index["packs"])


def _managed_object(name):
    if re.fullmatch(r"blobs/[0-9a-f]{64}", name):
        return True
    match = PACK_PATH.fullmatch(name)
    return bool(match and name == pack_path(match[3]))


def _gc_resign_landed(settings, writer, pending, auth):
    """Whether the unrecorded index commit is exactly this GC's planned re-sign.

    GC re-signs only an index still authenticated for the historical repo ID,
    preserving its authenticated body. The adopted head must therefore hold
    byte-for-byte ``sign(parent_body, key, repo)`` for the checkpointed parent.
    """
    if pending is None or not pending["index"] or auth is None:
        return False
    try:
        parent = _read(writer, settings, pending["parent"], INDEX)
        body, resign = state_auth.verify_migrating(
            parent, auth, writer.repo_id, StateBundleError
        )
        validate_index(body)
        landed = _read(writer, settings, pending["head"], INDEX)
    except StateBundleError:
        return False
    return resign and landed == state_auth.sign(body, auth, writer.repo_id)


def gc(settings, *, api=None):
    """Explicit current-tree GC only; never delete an index-referenced object."""
    with exclusive(settings):
        auth = state_auth.key(
            StateBundleError, required=settings.hf_namespace == "kapanet-dev"
        )
        writer = _writer(settings, api)
        head, tree, pending = _write_head(settings, writer, "gc", auth=auth)
        if INDEX not in tree:
            raise StateBundleError("state_not_initialized")
        body, resign = state_auth.verify_migrating(
            _read(writer, settings, head, INDEX), auth, writer.repo_id, StateBundleError
        )
        index = validate_index(body)
        _adopt_unrecorded(
            settings,
            writer,
            pending,
            "gc",
            referenced=_referenced(index),
            index_settled=_gc_resign_landed(settings, writer, pending, auth),
        )
        if not _referenced(index) <= set(tree):
            raise StateBundleError("state_pack_missing")
        # A broken current bundle must not authorize destruction of recovery bytes.
        _contents(writer, settings, head, index)
        if resign:
            # Preserve the exact authenticated body; only replace its repo-bound MAC.
            head = _commit_index(
                settings,
                writer,
                head,
                state_auth.sign(body, auth, writer.repo_id),
                "gc",
            )
        referenced = _referenced(index)
        operations = [
            CommitOperationDelete(path_in_repo=name)
            for name in sorted(tree)
            if _managed_object(name) and name not in referenced
        ]
        for start in range(0, len(operations), MAX_OPERATIONS):
            head = _commit(
                settings, writer, head, operations[start : start + MAX_OPERATIONS], "gc"
            )
        _finish_transfer(settings, writer, head, index)
        return {"state": "collected", "commit_sha": head, "deleted": len(operations)}
