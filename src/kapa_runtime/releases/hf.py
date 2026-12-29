# SPDX-License-Identifier: AGPL-3.0-only
"""Private-only, injected HF publishing and revision-pinned verification."""

from __future__ import annotations

import base64
import contextvars
import hashlib
import inspect
import json
import os
import time
from collections import deque
from concurrent.futures import CancelledError, ThreadPoolExecutor, wait
from contextlib import contextmanager
from urllib.parse import quote, quote_plus, unquote_to_bytes

import pyarrow as pa
import httpx
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable

import pyarrow.parquet as pq
from huggingface_hub import CommitOperationAdd, CommitOperationDelete
from huggingface_hub.errors import RepositoryNotFoundError

from . import file_payload as fp
from .manifest import (
    SHA,
    _parse_manifest_json,
    historical_hf_repo_alias,
    manifest_digest,
    relative_path,
    validate_manifest,
)


class PublishError(ValueError):
    """Safe publication failure with a fixed, non-sensitive reason category."""

    REASONS = frozenset(
        {
            "hub_metadata_invalid",
            "hub_auth",
            "hub_not_found",
            "hub_rate_limited",
            "hub_server",
            "hub_network",
            "local_scan",
            "unknown",
            "layout_s_commit_cap",
            "layout_s_tree_cap",
            "layout_s_tag_conflict",
            "layout_s_tag_unverified",
            "layout_s_verification_incomplete",
            "layout_s_read_inconsistent",
            "layout_s_baseline_verification_failed",
            "layout_s_foreign_head",
            "layout_s_unowned_path",
            "layout_s_ack_pending",
            "layout_s_history_inconclusive",
            "layout_s_legacy_writer_refused",
            "legacy_root_not_found",
            "legacy_root_invalid",
        }
    )

    def __init__(self, message, *, reason="unknown"):
        super().__init__(message)
        self.reason = reason if reason in self.REASONS else "unknown"


class InventoryMismatch(PublishError):
    """A difference confirmed by independent pinned reads, never an inspect error."""

    def __init__(self, message, *, repo_id=None, commit_sha=None, confirmed=False):
        super().__init__(message)
        self.repo_id, self.commit_sha = repo_id, commit_sha
        self.confirmed = confirmed


def _error_reason(exc):
    """Inspect only type/status, except the Hub's fixed metadata sentinel.

    No upstream message, URL, response body or headers leave this boundary.
    """
    if isinstance(exc, PublishError):
        return exc.reason
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if status in (401, 403):
        return "hub_auth"
    if status == 404 or isinstance(exc, RepositoryNotFoundError):
        return "hub_not_found"
    if status == 429:
        return "hub_rate_limited"
    if isinstance(status, int) and 500 <= status < 600:
        return "hub_server"
    if isinstance(exc, httpx.TransportError):
        return "hub_network"
    # huggingface_hub raises this plain ValueError before HTTP commit creation.
    if isinstance(exc, ValueError) and str(exc).startswith(
        "Invalid metadata in README.md"
    ):
        return "hub_metadata_invalid"
    return "unknown"


@dataclass(frozen=True)
class VerificationReport:
    manifest_sha256: str
    revisions: tuple[tuple[str, str], ...]
    checked_files: tuple[str, ...]
    errors: tuple[str, ...] = ()
    # Entire pinned tree, separate from the candidate manifest's checked files.
    verified_inventory: tuple[tuple[str, str, str], ...] = ()

    @property
    def passed(self) -> bool:
        return not self.errors and bool(self.revisions) and bool(self.checked_files)

    @classmethod
    def combine(cls, *reports: VerificationReport) -> VerificationReport:
        if not reports or len({r.manifest_sha256 for r in reports}) != 1:
            raise PublishError("Reports must verify the same manifest")
        return cls(
            reports[0].manifest_sha256,
            tuple(sorted({ref for r in reports for ref in r.revisions})),
            tuple(sorted({f for r in reports for f in r.checked_files})),
            tuple(e for r in reports for e in r.errors),
        )


def _no_links(path: Path) -> None:
    from ..path_safety import checked_path

    try:
        checked_path(path)
    except ValueError:
        raise PublishError("Symlinks and reparse points are forbidden") from None


MAX_DECODED_ROWS = 2_000_000
MAX_DECODED_STRING_BYTES = 256 * 1024 * 1024
MAX_PARQUET_UNCOMPRESSED_BYTES = 256 * 1024 * 1024
MAX_ROW_GROUP_UNCOMPRESSED_BYTES = 32 * 1024 * 1024
MAX_COLUMN_UNCOMPRESSED_BYTES = 16 * 1024 * 1024
MAX_DICTIONARY_PAGE_BYTES = 8 * 1024 * 1024
PARQUET_BATCH_ROWS = 128


def _check_parquet_expansion(metadata):
    """Reject advertised expansion before Arrow decodes any data pages."""
    from ..storage.parquet_limits import check_expansion

    try:
        check_expansion(
            metadata,
            rows=MAX_DECODED_ROWS,
            total_bytes=MAX_PARQUET_UNCOMPRESSED_BYTES,
            group_bytes=MAX_ROW_GROUP_UNCOMPRESSED_BYTES,
            column_bytes=MAX_COLUMN_UNCOMPRESSED_BYTES,
            dictionary_bytes=MAX_DICTIONARY_PAGE_BYTES,
        )
    except ValueError:
        raise PublishError(
            "Parquet decoded limits exceeded", reason="local_scan"
        ) from None


def scan_secret_payload(
    payload: bytes,
    name: str,
    secrets: Iterable,
    *,
    schema_version="kapa-runtime-data/2",
) -> None:
    """Scan wire encodings and decoded strings; None accepts only frozen runtime schemas."""
    patterns = set()
    hex_patterns = set()
    for secret in secrets:
        value = secret.reveal()
        raw = value.encode("utf-8")
        if not raw:
            raise PublishError("Empty secret scan value")
        hex_patterns.add(raw.hex().encode())
        patterns.update(
            (
                raw,
                quote(value, safe="").encode(),
                quote_plus(value, safe="").encode(),
                value.encode("utf-16-le"),
                value.encode("utf-16-be"),
                raw.hex().encode(),
                raw.hex().upper().encode(),
                base64.b64encode(raw),
                base64.urlsafe_b64encode(raw),
                base64.b64encode(raw).rstrip(b"="),
                base64.urlsafe_b64encode(raw).rstrip(b"="),
            )
        )
    patterns.update(unquote_to_bytes(pattern) for pattern in tuple(patterns))
    patterns = {
        re.sub(rb"%[0-9a-fA-F]{2}", lambda m: m[0].upper(), pattern)
        for pattern in patterns
    }

    def check(data):
        canonical = re.sub(rb"%[0-9a-fA-F]{2}", lambda m: m[0].upper(), data)
        views = (data, canonical, unquote_to_bytes(canonical))
        if any(pattern in view for view in views for pattern in patterns) or any(
            pattern in view.lower() for view in views for pattern in hex_patterns
        ):
            raise PublishError(
                "Upload contains a configured secret", reason="local_scan"
            )

    check(payload)
    if name.lower().endswith(".parquet"):
        try:
            from ..storage.parquet import runtime_schema_version, schema_for

            reader = pq.ParquetFile(pa.BufferReader(payload))
            if name.startswith(
                ("data/current/", "data/releases/", "manifests/selection/")
            ):
                from .layout_s import physical_schema

                valid_schema = physical_schema(name, reader.schema_arrow)
                for value in (reader.schema_arrow.metadata or {}).values():
                    check(value)
            else:
                valid_schema = (
                    runtime_schema_version(reader.schema_arrow) is not None
                    if schema_version is None
                    else reader.schema_arrow.equals(
                        schema_for(schema_version), check_metadata=True
                    )
                )
            if not valid_schema:
                raise PublishError(
                    "Parquet schema outside runtime allowlist", reason="local_scan"
                )
            _check_parquet_expansion(reader.metadata)
            rows = string_bytes = 0
            for batch in reader.iter_batches(batch_size=PARQUET_BATCH_ROWS):
                rows += batch.num_rows
                if rows > MAX_DECODED_ROWS:
                    raise PublishError(
                        "Parquet decoded limits exceeded", reason="local_scan"
                    )
                for column in batch.columns:
                    if pa.types.is_string(column.type) or pa.types.is_large_string(
                        column.type
                    ):
                        for scalar in column:
                            value = scalar.as_py()
                            if value is not None:
                                encoded = value.encode("utf-8")
                                string_bytes += len(encoded)
                                if string_bytes > MAX_DECODED_STRING_BYTES:
                                    raise PublishError(
                                        "Parquet decoded limits exceeded",
                                        reason="local_scan",
                                    )
                                check(encoded)
        except PublishError:
            raise
        except Exception:
            raise PublishError(
                "Parquet secret inspection failed", reason="local_scan"
            ) from None


MAX_DOWNLOAD_BYTES = 256 * 1024 * 1024


def _clean_download(
    cache, repo_id, revision, name, info, downloaded, *, keep_blob=False
):
    """Best-effort removal of this file's snapshot, blob and partial cache entries.

    ``keep_blob`` (ADR-0017): another outstanding request shares this file's HF
    cache blob (identical bytes), so only this path's own snapshot entry goes;
    the shared blob stays for that request and is removed with its last user.
    """
    repo = cache / ("datasets--" + repo_id.replace("/", "--"))
    candidates = [cache / name, repo / "snapshots" / revision / name]
    if keep_blob:
        for candidate in candidates:
            try:
                if candidate.is_symlink():
                    candidate.unlink(missing_ok=True)  # The link only, never its blob.
                elif (
                    candidate.is_file()
                    and candidate.resolve().is_relative_to(cache)
                    and not candidate.resolve().is_relative_to(repo / "blobs")
                ):
                    candidate.unlink(
                        missing_ok=True
                    )  # A private copy (no symlink support).
            except (OSError, ValueError, RuntimeError):
                pass
        return
    if downloaded is not None:
        candidates.append(Path(downloaded))
    blob_id = getattr(getattr(info, "lfs", None), "sha256", None) or getattr(
        info, "blob_id", None
    )
    if isinstance(getattr(info, "lfs", None), dict):
        blob_id = info.lfs.get("sha256") or blob_id
    if isinstance(blob_id, str) and re.fullmatch(
        r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", blob_id
    ):
        candidates.extend(
            [repo / "blobs" / blob_id, repo / "blobs" / (blob_id + ".incomplete")]
        )
    for candidate in candidates:
        try:
            target = candidate.resolve()
            if target != cache and target.is_relative_to(cache):
                target.unlink(missing_ok=True)
            if (
                candidate.parent.resolve().is_relative_to(cache)
                and candidate.is_symlink()
            ):
                candidate.unlink(missing_ok=True)
        except (OSError, ValueError, RuntimeError):
            pass


# Fetch-only download workers (publish-speedup PR3, ADR-0016 item 8). Only the
# network transfer runs on a worker; preflight, hashing, receipts and ledger
# writes stay on the calling thread, in request order.
DOWNLOAD_WORKERS = 4
MAX_DOWNLOAD_WORKERS = 8
RATE_LIMIT_RETRIES = 2


def _download_info(api, repo_id, name, *, revision, token, _path_info=None):
    """The pinned expanded metadata entry for exactly ``name``."""
    entries = (
        [_path_info]
        if _path_info is not None
        else api.get_paths_info(
            repo_id,
            [name],
            repo_type="dataset",
            revision=revision,
            expand=True,
            token=token,
        )
    )
    if len(entries) != 1 or getattr(entries[0], "path", None) != name:
        raise PublishError("Pinned file size metadata required")
    return entries[0]


def _download_preflight(
    info,
    repo_id,
    name,
    *,
    revision,
    expected_sha256=None,
    verification_session=None,
    unchanged=False,
    _force_download=False,
    _probe=False,
):
    """Pinned size bound and receipt lookup: ``(size, key, cached_payload)``."""
    size = getattr(info, "size", None)
    if type(size) is not int or size < 0 or size > MAX_DOWNLOAD_BYTES:
        raise PublishError("Download requires a bounded regular file")
    key = None
    if expected_sha256 is not None:
        if not isinstance(expected_sha256, str) or not re.fullmatch(
            "[0-9a-f]{64}", expected_sha256
        ):
            raise PublishError("Expected SHA-256 required")
        key = (repo_id, revision, name, expected_sha256)
        if verification_session is not None and not _force_download:
            cached = verification_session.read(
                key, info, unchanged=unchanged, probe=_probe
            )
            if cached is not None:
                return size, key, cached
    return size, key, None


def _blob_identity(info, digest, revision, name):
    """The HF cache blob a transfer writes: LFS SHA-256, else git blob id, else the request."""
    lfs = getattr(info, "lfs", None)
    oid = lfs.get("sha256") if isinstance(lfs, dict) else getattr(lfs, "sha256", None)
    blob = getattr(info, "blob_id", None)
    for value in (oid, blob, digest):
        if isinstance(value, str) and value:
            return value
    return (revision, name)


def _download_fetch(api, repo_id, name, *, revision, cache_dir, token):
    """The network transfer alone; safe on a worker (no hashing, no ledger)."""
    return api.hf_hub_download(
        repo_id,
        name,
        repo_type="dataset",
        revision=revision,
        cache_dir=cache_dir,
        token=token,
        force_download=True,
    )


def _download_read(cache, downloaded, size, key, expected_sha256, verification_session):
    """Bounded no-follow read of a fetched file, then the receipt (caller's thread)."""
    path = Path(downloaded).resolve(strict=True)
    if path == cache or not path.is_relative_to(cache):
        raise PublishError("Download target must stay inside cache")
    checked = path.lstat()
    if not stat.S_ISREG(checked.st_mode) or checked.st_size > MAX_DOWNLOAD_BYTES:
        raise PublishError("Download requires a bounded regular file")
    flags = (
        os.O_RDONLY
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
        | getattr(os, "O_BINARY", 0)
    )
    with os.fdopen(os.open(path, flags), "rb") as stream:
        opened = os.fstat(stream.fileno())
        identity = (checked.st_dev, checked.st_ino)
        if (
            not stat.S_ISREG(opened.st_mode)
            or (opened.st_dev, opened.st_ino) != identity
        ):
            raise PublishError("Download changed during open")
        # BufferedReader allocates the requested size even for a tiny file.
        # The extra byte detects growth beyond the pinned metadata size.
        payload = stream.read(size + 1)
        current = path.lstat()
        if (
            len(payload) > MAX_DOWNLOAD_BYTES
            or path.resolve(strict=True) != path
            or (current.st_dev, current.st_ino) != identity
            or len(payload) != size
        ):
            raise PublishError("Download changed during read")
    if (
        key is not None
        and verification_session is not None
        and hashlib.sha256(payload).hexdigest() == expected_sha256
    ):
        verification_session.remember(key, payload)
    return payload


def download_bytes(
    api,
    repo_id,
    name,
    *,
    revision,
    cache_dir,
    token,
    expected_sha256=None,
    verification_session=None,
    unchanged=False,
    _path_info=None,
    _force_download=False,
):
    """Preflight pinned size, then read a bounded regular cache blob."""
    if (
        not isinstance(revision, str)
        or not SHA.fullmatch(revision)
        or cache_dir is None
    ):
        raise PublishError("Pinned revision and explicit cache required")
    relative_path(name)
    cache = Path(cache_dir).resolve()
    downloaded = info = None
    try:
        info = _download_info(
            api, repo_id, name, revision=revision, token=token, _path_info=_path_info
        )
        size, key, cached = _download_preflight(
            info,
            repo_id,
            name,
            revision=revision,
            expected_sha256=expected_sha256,
            verification_session=verification_session,
            unchanged=unchanged,
            _force_download=_force_download,
        )
        if cached is not None:
            return cached
        downloaded = _download_fetch(
            api, repo_id, name, revision=revision, cache_dir=cache_dir, token=token
        )
        return _download_read(
            cache, downloaded, size, key, expected_sha256, verification_session
        )
    except Exception:
        _clean_download(cache, repo_id, revision, name, info, downloaded)
        raise


def _status(exc):
    return getattr(getattr(exc, "response", None), "status_code", None)


def _raise(exc):
    def result():
        raise exc

    return result


_PROMOTION_SEAL = object()


class _VerifiedPromotion:
    def __init__(self, seal, repo_id, payloads):
        if seal is not _PROMOTION_SEAL:
            raise PublishError("Verified promotion intent required")
        self._repo_id = repo_id
        self._hashes = fp.hashes(payloads)

    def _matches(self, repo_id, payloads):
        return self._repo_id == repo_id and self._hashes == fp.hashes(payloads)


def _verified_promotion(repo_id, staging, report, manifest, payloads):
    from .manifest_v2 import resolve_snapshot_inventory

    selected = resolve_snapshot_inventory(
        manifest, lambda name: fp.read(payloads[name])
    )
    selected += [
        dict(path=r["path"], sha256=r["sha256"], rows=0)
        for r in manifest.get("coverage_shards", [])
    ]
    if (
        not staging.expected_private
        or not report.passed
        or report.manifest_sha256 != manifest_digest(manifest)
        or set(report.revisions)
        != {(r["repo_id"], r["commit_sha"]) for r in manifest["hugging_face_revisions"]}
        or any(repo != staging.repo_id for repo, _ in report.revisions)
        or set(report.checked_files) != {f["path"] for f in selected}
        or {name: digest for name, digest, _ in report.verified_inventory}
        != fp.hashes(payloads)
        or not {f["path"] for f in manifest["files"]} <= set(payloads)
        or any(
            fp.identity(payloads[f["path"]])[1] != f["sha256"]
            for f in manifest["files"]
        )
    ):
        raise PublishError("Complete private verification required for promotion")
    return _VerifiedPromotion(_PROMOTION_SEAL, repo_id, payloads)


class _VerifiedSBaseline:
    def __init__(self, seal, repo, revision, payloads):
        if seal is not _PROMOTION_SEAL:
            raise PublishError("Verified baseline authority required")
        self.repo, self.revision = repo, revision
        self.hashes = fp.hashes(payloads)

    def matches(self, repo, revision, payloads):
        return (self.repo, self.revision, self.hashes) == (
            repo,
            revision,
            fp.hashes(payloads),
        )


def _verify_s_baseline(writer, parent, baseline, cache):
    writer._verify_inventory(parent, baseline, cache)
    return _VerifiedSBaseline(_PROMOTION_SEAL, writer.repo_id, parent, baseline)


def _verified_s_overlay(
    public,
    staging,
    report,
    manifest,
    selected,
    overlay,
    baseline,
    parent,
    cache,
    *,
    baseline_proof=None,
):
    """Private-verified S plus a baseline proven BEFORE any cleanup this invocation."""
    _verified_promotion(public.repo_id, staging, report, manifest, selected)
    if type(baseline_proof) is not _VerifiedSBaseline or not baseline_proof.matches(
        public.repo_id, parent, baseline
    ):
        raise PublishError(
            "Prior baseline proof required",
            reason="layout_s_baseline_verification_failed",
        )
    if any(
        name not in selected
        and (name not in baseline or not fp.equal(baseline[name], body))
        for name, body in overlay.items()
    ) or any(not fp.equal(overlay.get(n), b) for n, b in selected.items()):
        raise PublishError("S overlay differs from verified destination baseline")
    return _VerifiedPromotion(_PROMOTION_SEAL, public.repo_id, overlay)


_REPAIR_SEAL = object()


class _SRepairIntent:
    def __init__(self, seal, repo, parent, payloads):
        if seal is not _REPAIR_SEAL:
            raise PublishError("Frozen S repair authority required")
        self.repo, self.parent = repo, parent
        self.paths = None
        self.hashes = fp.hashes(payloads)

    def matches(self, repo, parent, payloads):
        return (self.repo, self.parent, self.hashes) == (
            repo,
            parent,
            fp.hashes(payloads),
        )


def _s_repair_intent(store, job, phase, writer, record, payloads):
    from .batch import _load
    from .spool import Spool, inventory_digest

    journal = _load(store, job)
    if (
        journal is None
        or journal.get("kind") != "layout-s"
        or journal.get(phase + "_repair") != record
        or record["repo"] != writer.repo_id
    ):
        raise PublishError("Journal-bound repair required")
    entries = (
        journal["inventory"]
        if record["target"] == "selected"
        else journal["overlaps"][phase]
    )
    expected = Spool(store.path.parent / "publication-spool").replay(
        entries, inventory_digest(entries), writer, file_backed=True
    )
    if fp.hashes(payloads) != fp.hashes(expected):
        raise PublishError("Repair differs from frozen inventory")
    intent = _SRepairIntent(_REPAIR_SEAL, writer.repo_id, record["parent"], payloads)
    if journal.get("withdrawal"):
        intent.paths = frozenset(journal["withdrawal_paths"])
    return intent


def _commit_title(marker=None):
    title = "Replace verified release inventory"
    if marker is not None:
        if not isinstance(marker, str) or not re.fullmatch("[0-9a-f]{32}", marker):
            raise PublishError("Invalid publication marker")
        title += " [" + marker + "]"
    return title


_WITHDRAWAL_SEAL = object()


class _SWithdrawalIntent:
    def __init__(
        self, seal, repo, parent, changes, *, job, phase, paths, preview=False
    ):
        if seal is not _WITHDRAWAL_SEAL:
            raise PublishError("Journal-bound withdrawal required")
        self.repo, self.parent, self.changes = repo, parent, changes
        self.paths = frozenset(paths)
        self.phase_key = (job, phase)
        self.preview = preview

    def allows(self, repo, parent, name, old, new):
        return (repo, parent) == (self.repo, self.parent) and self.changes.get(
            name
        ) == (fp.identity(old)[1], fp.identity(new)[1])


def _s_withdrawal_intent(
    store, job, phase, writer, parent, proof, *, preview=False, paths=None
):
    if not preview:
        from .batch import _load

        journal = _load(store, job)
        if (
            not journal
            or journal.get("migration")
            or journal.get("withdrawal") != proof
            or journal[phase]["repo"] != writer.repo_id
            or journal[phase]["parent"] != parent
            or journal["manifest"]["quality"].get("layout_s_withdrawal") != proof
        ):
            raise PublishError("Journal-bound withdrawal required")
        paths = journal["withdrawal_paths"]
    return _SWithdrawalIntent(
        _WITHDRAWAL_SEAL,
        writer.repo_id,
        parent,
        {
            v["old"]["path"]: (v["old"]["sha256"], v["new"]["sha256"])
            for v in proof["packs"]
        },
        job=job,
        phase=phase,
        paths=paths,
        preview=preview,
    )


class _HubWriter:
    def __init__(
        self,
        api,
        namespace: str,
        repo_name: str,
        *,
        role: str,
        terms_evidence=None,
        secret_values: Callable[[], Iterable] = lambda: (),
        expected_visibility="private",
        restoration=None,
        read_token=None,
        write_token=None,
        verification_session=None,
        unchanged_sample_size=2,
        download_workers=None,
    ):
        if (
            type(unchanged_sample_size) is not int
            or not 0 <= unchanged_sample_size <= 32
        ):
            raise PublishError(
                "Unchanged sample size must be an integer between 0 and 32"
            )
        self.unchanged_sample_size = unchanged_sample_size
        download_workers = (
            DOWNLOAD_WORKERS if download_workers is None else download_workers
        )
        if (
            type(download_workers) is not int
            or not 1 <= download_workers <= MAX_DOWNLOAD_WORKERS
        ):
            raise PublishError("Download workers must be an integer between 1 and 8")
        # Trusted Python configuration, like the sample size: transfers only.
        self.download_workers = download_workers
        self._sleep = time.sleep
        if not all(
            isinstance(v, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", v)
            for v in (namespace, repo_name)
        ):
            raise PublishError("Explicit namespace and repository name required")
        if expected_visibility not in ("private", "public"):
            raise PublishError("Explicit valid visibility required")
        if not isinstance(role, str) or not role.strip():
            raise PublishError("Explicit repository role required")
        restore_payloads = None
        if restoration is not None:
            from ..storage.state import _RestorationAuthority

            if type(restoration) is not _RestorationAuthority:
                raise PublishError("State-store restoration authority required")
            restore_payloads, _ = restoration._inventory(f"{namespace}/{repo_name}")
        self._restoration = restoration
        if expected_visibility == "public" and (
            role != "market"
            or restore_payloads is None
            and (
                not isinstance(terms_evidence, dict)
                or not terms_evidence
                or any(
                    not isinstance(entry, dict)
                    or entry.get("terms_reviewed") is not True
                    or not isinstance(entry.get("terms_basis"), str)
                    or not entry["terms_basis"].strip()
                    for entry in terms_evidence.values()
                )
            )
        ):
            raise PublishError(
                "Public market publication requires reviewed terms evidence"
            )
        from ..credentials import Secret

        self._token = (
            getattr(api, "token", False) if write_token is None else write_token
        )
        if hasattr(api, "token") and (
            not isinstance(self._token, str) or not self._token.strip()
        ):
            raise PublishError(
                "API must carry an explicit token, not ambient credentials"
            )
        self._read_token = self._token if read_token is None else read_token
        if not (
            self._read_token is False
            or isinstance(self._read_token, str)
            and self._read_token.strip()
        ):
            raise PublishError("Explicit valid read token required")
        loaded_secrets = tuple(secret_values())
        if not loaded_secrets:
            raise PublishError("Nonempty secret scan set required", reason="local_scan")
        # An injected API can carry another credential even when explicit role
        # tokens override it for calls. Retain that value in the scan set too.
        api_token = getattr(api, "token", False)
        if isinstance(api_token, str):
            loaded_secrets += (Secret(api_token),)
        if isinstance(self._token, str):
            loaded_secrets += (Secret(self._token),)
        if isinstance(self._read_token, str):
            loaded_secrets += (Secret(self._read_token),)
        # Validate every needle now, including empty values, before any Hub call.
        scan_secret_payload(b"", "scan-validation", loaded_secrets)
        for identifier in (namespace, repo_name, f"{namespace}/{repo_name}"):
            scan_secret_payload(
                identifier.encode("utf-8"), "repository-identifier", loaded_secrets
            )
        self._restore_payloads = (
            dict(restore_payloads) if restore_payloads is not None else None
        )
        self.expected_private = expected_visibility == "private"
        self.api = api
        self.repo_id = f"{namespace}/{repo_name}"
        self.secret_values = lambda: loaded_secrets
        self.verification_session = verification_session
        # Per-(repo, commit) caches for this writer's invocation only (design
        # g3). A commit is immutable, so its tree and expanded metadata do not
        # change; independent re-reads on a mismatch still bypass the cache.
        # Enabled only by an S publication invocation (publish_s): other
        # writers keep re-reading every commit exactly as before.
        self.reuse_pinned_reads = False
        self._path_infos = {}
        self._trees = {}
        # Delta plans computed in this invocation (design b), keyed by the
        # immutable parent commit and the exact frozen inventory (_plan_key).
        self._plans = {}

    def _list_files(self, sha, *, fresh=False):
        """Pinned tree listing; a well-formed listing of a full SHA is cached."""
        if (
            not fresh
            and self.reuse_pinned_reads
            and isinstance(sha, str)
            and sha in self._trees
        ):
            return list(self._trees[sha])
        values = self.api.list_repo_files(
            self.repo_id, repo_type="dataset", revision=sha, token=self._read_token
        )
        # An independent confirming read never replaces the first listing.
        if (
            not fresh
            and self.reuse_pinned_reads
            and isinstance(sha, str)
            and SHA.fullmatch(sha)
            and isinstance(values, list)
            and all(isinstance(n, str) for n in values)
            and len(set(values)) == len(values)
        ):
            self._trees[sha] = tuple(values)
        return values

    def _prefetch_metadata(self, revision, names, *, keep=False):
        """Batch expanded metadata at one pinned commit; incomplete replies fall back.

        Entries already fetched for this exact commit are reused, not re-read.
        """
        if not isinstance(revision, str) or not SHA.fullmatch(revision):
            raise PublishError("Pinned metadata revision required")
        if not self.reuse_pinned_reads and not keep:
            self._path_infos = {}
        names = sorted({n for n in names if (revision, n) not in self._path_infos})
        for start in range(0, len(names), 100):
            chunk = names[start : start + 100]
            try:
                entries = self.api.get_paths_info(
                    self.repo_id,
                    chunk,
                    repo_type="dataset",
                    revision=revision,
                    expand=True,
                    token=self._read_token,
                )
                paths = [getattr(entry, "path", None) for entry in entries]
                if len(paths) != len(chunk) or set(paths) != set(chunk):
                    continue
                self._path_infos.update(
                    ((revision, entry.path), entry) for entry in entries
                )
            except Exception:
                # Metadata cannot prove anything on an incomplete/failed response.
                # The ordinary bounded download preflight still has to succeed.
                continue

    def _metadata(self, revision, name):
        """Pinned expanded metadata of one path: the batch entry, else a kept per-path read.

        ADR-0017: the per-path fallback entry a download relies on is kept, so
        sampling, LFS comparison and blob identity all see the same metadata.
        """
        info = self._path_infos.get((revision, name))
        if info is None:
            info = _download_info(
                self.api, self.repo_id, name, revision=revision, token=self._read_token
            )
            if isinstance(revision, str) and SHA.fullmatch(revision):
                self._path_infos[(revision, name)] = info
        return info

    def _ensure_metadata(self, revision, names):
        """Batch metadata, then a per-path read for every path the batch left out."""
        names = sorted(set(names))
        # Keep entries already read for this commit (also outside S reuse mode).
        self._prefetch_metadata(revision, names, keep=True)
        for name in names:
            if (revision, name) not in self._path_infos:
                try:
                    self._metadata(revision, name)
                except Exception:
                    continue  # Unproven: excluded from shortcuts; the read decides.

    def _download(
        self,
        name,
        revision,
        cache_dir,
        digest=None,
        *,
        unchanged=False,
        full_download=False,
    ):
        try:
            info = (
                self._metadata(revision, name)
                if isinstance(revision, str) and SHA.fullmatch(revision)
                else None
            )
        except Exception:
            info = None  # download_bytes repeats the read and raises its own error.
        return download_bytes(
            self.api,
            self.repo_id,
            name,
            revision=revision,
            cache_dir=cache_dir,
            token=self._read_token,
            expected_sha256=digest,
            verification_session=self.verification_session,
            unchanged=unchanged,
            _path_info=info,
            _force_download=full_download,
        )

    def _attributes(self, revision, cache_dir, store):
        """Read ``.gitattributes`` at a pinned commit (design g4).

        When the ledger already binds this repository's attributes digest, the
        read carries it as the expected SHA-256 so an exact-commit download
        receipt can serve a repeated read. ``.gitattributes`` has no LFS proof,
        so the first read at every commit is still a download. Callers keep
        binding the actual digest, so a different file still refuses.
        """
        expected = None
        if store is not None and self.reuse_pinned_reads:
            try:
                alias = historical_hf_repo_alias(self.repo_id)
                for identifier in (
                    (self.repo_id,) if alias is None else (self.repo_id, alias)
                ):
                    evidence = store.repository_evidence(identifier)
                    if isinstance(evidence, dict):
                        expected = evidence.get("gitattributes_sha256")
                        break
            except Exception:
                expected = None
        if not isinstance(expected, str) or not re.fullmatch("[0-9a-f]{64}", expected):
            return download_bytes(
                self.api,
                self.repo_id,
                ".gitattributes",
                revision=revision,
                cache_dir=cache_dir,
                token=self._read_token,
            )
        return self._download(".gitattributes", revision, cache_dir, expected)

    @contextmanager
    def _downloads(self, requests, cache_dir, *, release=False):
        """Pinned reads of ``(name, revision, digest, unchanged, full_download)`` in order.

        Yields ``(request, result)`` pairs; ``result()`` returns the bytes or
        raises that request's own error, at the same position as ``_download``
        in a sequential loop. Preflight (pinned size, receipt lookup), the
        bounded read, SHA-256 and receipt/ledger writes run on this thread in
        request order. Only ``hf_hub_download`` transfers run on up to
        ``download_workers`` threads (ADR-0016 item 9). A 429 cancels queued
        transfers, honours Retry-After and continues one at a time.

        ``release=True`` removes each file's HF cache entry as soon as its bytes
        are read (bounded disk for whole-tree reads such as the remote audit). A
        blob shared with an outstanding request is kept until its last user.
        """
        requests = list(requests)
        if self.download_workers == 1 or len(requests) < 2:

            def read(r):
                try:
                    return self._download(
                        r[0], r[1], cache_dir, r[2], unchanged=r[3], full_download=r[4]
                    )
                finally:
                    if release and cache_dir is not None:
                        _clean_download(
                            Path(cache_dir).resolve(),
                            self.repo_id,
                            r[1],
                            r[0],
                            self._path_infos.get((r[1], r[0])),
                            None,
                        )

            def sequential():
                for r in requests:
                    yield r, (lambda r=r: read(r))

            yield sequential()
            return
        pool = ThreadPoolExecutor(
            max_workers=self.download_workers, thread_name_prefix="kapa-fetch"
        )
        try:
            yield self._pooled(
                requests,
                cache_dir,
                pool,
                {"workers": self.download_workers, "release": release},
            )
        finally:
            pool.shutdown(wait=True, cancel_futures=True)

    def _pooled(self, requests, cache_dir, pool, state):
        pending = deque()
        source = iter(requests)
        cache = None if cache_dir is None else Path(cache_dir).resolve()

        def prepare(request):
            name, revision, digest, unchanged, full = request
            item = dict(request=request, info=None)
            try:
                if (
                    not isinstance(revision, str)
                    or not SHA.fullmatch(revision)
                    or cache is None
                ):
                    raise PublishError("Pinned revision and explicit cache required")
                relative_path(name)
                item["info"] = self._metadata(revision, name)
                # Probe only: a queued cache hit stays a descriptor (request,
                # metadata, size, key); its bytes are loaded when it is settled.
                size, key, cached = _download_preflight(
                    item["info"],
                    self.repo_id,
                    name,
                    revision=revision,
                    expected_sha256=digest,
                    verification_session=self.verification_session,
                    unchanged=unchanged,
                    _force_download=full,
                    _probe=True,
                )
                item.update(
                    size=size,
                    key=key,
                    blob=_blob_identity(item["info"], digest, revision, name),
                )
                if cached is not None:
                    item["deferred"] = True
                elif state["workers"] > 1 and not any(
                    other.get("blob") == item["blob"] for other in pending
                ):
                    # Identical bytes share one HF cache blob. A second concurrent
                    # force_download would replace it while an earlier request is
                    # read ("Download changed during read"), so a same-blob request
                    # is transferred only when settled, after the earlier read.
                    # The worker sees this thread's metering context, nothing else.
                    item["future"] = pool.submit(
                        contextvars.copy_context().run,
                        _download_fetch,
                        self.api,
                        self.repo_id,
                        name,
                        revision=revision,
                        cache_dir=cache_dir,
                        token=self._read_token,
                    )
            except Exception as exc:
                if cache is not None:
                    _clean_download(
                        cache,
                        self.repo_id,
                        revision,
                        name,
                        item["info"],
                        None,
                        keep_blob=shared(item["info"], digest, revision, name),
                    )
                item["error"] = exc
            return item

        def shared(info, digest, revision, name):
            # An earlier prepared request may be fetching or holding this blob.
            blob = _blob_identity(info, digest, revision, name)
            return any(other.get("blob") == blob for other in pending)

        def fill():
            while len(pending) < 2 * state["workers"]:
                request = next(source, None)
                if request is None:
                    return
                pending.append(prepare(request))

        fill()
        while pending:
            item = pending.popleft()
            result = self._settle(item, cache, cache_dir, pending, state)
            if state.get("release") and "error" not in item:
                # The bytes are in memory; the cache entry goes before any later
                # same-blob request is submitted by fill().
                name, revision, digest = item["request"][:3]
                _clean_download(
                    cache,
                    self.repo_id,
                    revision,
                    name,
                    item["info"],
                    None,
                    keep_blob=shared(item["info"], digest, revision, name),
                )
            fill()
            yield item["request"], result

    def _settle(self, item, cache, cache_dir, pending, state):
        if "error" in item:
            return _raise(item["error"])
        name, revision, digest, unchanged, full = item["request"]
        downloaded = None
        if item.pop("deferred", False):
            try:
                _, _, cached = _download_preflight(
                    item["info"],
                    self.repo_id,
                    name,
                    revision=revision,
                    expected_sha256=digest,
                    verification_session=self.verification_session,
                    unchanged=unchanged,
                    _force_download=full,
                )
            except Exception as exc:
                _clean_download(
                    cache,
                    self.repo_id,
                    revision,
                    name,
                    item["info"],
                    None,
                    keep_blob=self._shared(item, pending),
                )
                return _raise(exc)
            if cached is not None:
                return lambda: cached
            # The blob vanished or failed its check: transfer it here instead.
        try:
            downloaded = self._transfer(item, cache_dir, pending, state)
            payload = _download_read(
                cache,
                downloaded,
                item["size"],
                item["key"],
                digest,
                self.verification_session,
            )
        except Exception as exc:
            _clean_download(
                cache,
                self.repo_id,
                revision,
                name,
                item["info"],
                downloaded,
                keep_blob=self._shared(item, pending),
            )
            return _raise(exc)
        return lambda: payload

    @staticmethod
    def _shared(item, pending):
        blob = item.get("blob")
        return blob is not None and any(other.get("blob") == blob for other in pending)

    def _transfer(self, item, cache_dir, pending, state):
        name, revision = item["request"][:2]
        future = item.pop("future", None)
        retries = 0  # A rate-limited file is retried at most RATE_LIMIT_RETRIES times.
        if future is not None:
            try:
                return future.result()
            except CancelledError:
                pass
            except Exception as exc:
                if _status(exc) != 429:
                    raise
                self._throttle(exc, pending, state)
                retries = 1
        while True:
            try:
                return _download_fetch(
                    self.api,
                    self.repo_id,
                    name,
                    revision=revision,
                    cache_dir=cache_dir,
                    token=self._read_token,
                )
            except Exception as exc:
                if _status(exc) != 429 or retries >= RATE_LIMIT_RETRIES:
                    raise
                self._throttle(exc, pending, state)
                retries += 1

    def _throttle(self, exc, pending, state):
        """Rate limited: no new parallel transfers; wait as the Hub asks.

        Queued transfers are cancelled; transfers already running cannot be
        stopped, so they are drained (their results stay with their requests)
        before the wait, and no retry overlaps them: concurrency is then 1.
        """
        from .batch import _retry_after

        state["workers"] = 1
        running = []
        for other in pending:
            future = other.get("future")
            if future is not None and future.cancel():
                other.pop("future")
            elif future is not None:
                running.append(future)
        wait(running)
        self._sleep(_retry_after(exc))

    @staticmethod
    def _same_file(prior, entry, version):
        return (
            prior.get("sha256") == entry["sha256"]
            and prior.get("rows") == entry["rows"]
            and prior.get("data_schema_version", "kapa-runtime-data/2") == version
        )

    def _unchanged_sample(self, commit_sha, names, purpose="verify"):
        """Bounded deterministic probes, not protection from a targeted writer.

        ADR-0017: the ranking is seeded by repository, commit and ``purpose``
        (``adopt``, ``verify``, ``baseline``), so adoption, verification and the
        next publication's baseline read of one commit probe different files.
        Callers pass only metadata-proven LFS paths: other paths are byte-read
        anyway and must not consume a sample slot.
        """
        if not self.unchanged_sample_size:
            return set()

        def rank(name):
            identity = f"{self.repo_id}\0{commit_sha}\0{purpose}\0{name}".encode(
                "utf-8"
            )
            return hashlib.sha256(identity).digest(), name

        return set(sorted(names, key=rank)[: self.unchanged_sample_size])

    def _lfs_proven(self, revision, name):
        """Valid pinned LFS/Xet metadata (64-hex SHA-256, consistent size) for ``name``."""
        info = self._path_infos.get((revision, name))
        lfs = getattr(info, "lfs", None)
        if info is None or lfs is None:
            return False
        oid = (
            lfs.get("sha256") if isinstance(lfs, dict) else getattr(lfs, "sha256", None)
        )
        lfs_size = (
            lfs.get("size") if isinstance(lfs, dict) else getattr(lfs, "size", None)
        )
        size = getattr(info, "size", None)
        return (
            type(size) is int
            and isinstance(oid, str)
            and re.fullmatch("[0-9a-f]{64}", oid) is not None
            and lfs_size in (None, size)
        )

    def _inspect(self, payload, name, *, schema_version="kapa-runtime-data/2"):
        """Reuse decoded scan/row evidence only within this trusted invocation.

        Bytes are hashed again, including cache hits. No secret-set fingerprint,
        scan receipt or row count is trusted from the disposable disk cache.
        """
        session = self.verification_session
        key = None
        if session is not None:
            role = (
                "S-selection"
                if name.startswith("manifests/selection/")
                else "S-pack"
                if name.startswith("data/releases/")
                else "S-current"
                if name.startswith("data/current/")
                else name.lower().endswith(".parquet")
            )
            key = (
                hashlib.sha256(payload).digest(),
                role,
                schema_version,
                frozenset(s.reveal() for s in self.secret_values()),
                MAX_DECODED_ROWS,
                MAX_DECODED_STRING_BYTES,
                MAX_PARQUET_UNCOMPRESSED_BYTES,
                MAX_ROW_GROUP_UNCOMPRESSED_BYTES,
                MAX_COLUMN_UNCOMPRESSED_BYTES,
                MAX_DICTIONARY_PAGE_BYTES,
                PARQUET_BATCH_ROWS,
            )
            if key in session.inspections:
                return session.inspections[key]
        scan_secret_payload(
            payload, name, self.secret_values(), schema_version=schema_version
        )
        rows = (
            pq.read_metadata(pa.BufferReader(payload)).num_rows
            if name.lower().endswith(".parquet")
            else 0
        )
        if session is not None:
            session.inspections[key] = rows
        return rows

    def _head_info(self):
        # Older Hub clients lack expand. Never retry a failed request with weaker checks.
        info = self.api.repo_info
        params = inspect.signature(info).parameters
        options = {}
        if "expand" in params or any(p.kind == p.VAR_KEYWORD for p in params.values()):
            options["expand"] = ["sha", "private"]
        return info(
            self.repo_id, repo_type="dataset", token=self._read_token, **options
        )

    def _private(self) -> None:
        info = self._head_info()
        if getattr(info, "private", None) is not self.expected_private:
            raise PublishError("Dataset visibility differs from explicit configuration")

    def ensure_private_repo(self) -> None:
        if self._restore_payloads is not None:
            raise PublishError("Restore-only publisher cannot create repositories")
        try:
            self._private()
        except RepositoryNotFoundError as exc:
            # HF also uses this error for inaccessible repos; only a genuine 404
            # permits a create attempt. exist_ok=False prevents a race from hiding it.
            if exc.response is None or exc.response.status_code != 404:
                raise PublishError(
                    "Dataset access could not be established", reason=_error_reason(exc)
                ) from None
            try:
                self.api.create_repo(
                    self.repo_id,
                    repo_type="dataset",
                    private=self.expected_private,
                    exist_ok=False,
                    token=self._token,
                )
                self._private()
            except Exception as exc:
                raise PublishError(
                    "Dataset creation failed", reason=_error_reason(exc)
                ) from None
        except PublishError:
            raise
        except Exception as exc:
            raise PublishError(
                "Dataset visibility check failed", reason=_error_reason(exc)
            ) from None

    def upload_candidate(
        self,
        staging_dir: Path,
        allowlist: list[str],
        *,
        exact_inventory=False,
        evidence_store=None,
        cache_dir=None,
        previous_files=(),
        repair_retained=None,
    ) -> str:
        if not self.expected_private or self._restore_payloads is not None:
            raise PublishError("Candidate uploads require a private publication writer")
        if not allowlist or len(set(allowlist)) != len(allowlist):
            raise PublishError("A nonempty unique allowlist is required")
        staging = Path(staging_dir).absolute()
        operations = []
        try:
            _no_links(staging)
            parent = self._default_head() if not exact_inventory else None
            secrets = list(self.secret_values())
            for name in sorted(allowlist):
                self._scan_path(name)
                path = staging.joinpath(*name.split("/"))
                _no_links(path)
                if (
                    not path.resolve().is_relative_to(staging.resolve())
                    or not path.is_file()
                ):
                    raise PublishError("Upload must be a regular file inside staging")
                payload = path.read_bytes()
                scan_secret_payload(payload, name, secrets)
                # Commit the scanned bytes, never reopen a mutable path at upload time.
                operations.append(
                    CommitOperationAdd(path_in_repo=name, path_or_fileobj=payload)
                )
            if exact_inventory:
                if evidence_store is None:
                    raise PublishError(
                        "Ledger required for exact legacy writer",
                        reason="layout_s_legacy_writer_refused",
                    )
                payloads = {op.path_in_repo: op.path_or_fileobj for op in operations}
                parent, remote = self._head_tree()
                self._require_legacy_target(
                    evidence_store, cache_dir, pinned=(parent, remote)
                )
                retained = {}
                payload_versions = {}
                for entry in previous_files:
                    if (
                        not isinstance(entry, dict)
                        or set(entry)
                        not in (
                            {"path", "sha256", "rows"},
                            {"path", "sha256", "rows", "data_schema_version"},
                        )
                        or not isinstance(entry["sha256"], str)
                        or not re.fullmatch(r"[0-9a-f]{64}", entry["sha256"])
                        or type(entry["rows"]) is not int
                        or entry["rows"] < 0
                    ):
                        raise PublishError("Retained files require manifest evidence")
                    self._scan_path(entry["path"])
                    if entry["path"] not in payloads:
                        if entry["path"] in retained and retained[entry["path"]] != [
                            entry
                        ]:
                            raise PublishError("Ambiguous retained path ownership")
                        retained[entry["path"]] = [entry]
                for name, entries in retained.items():
                    payload = None
                    try:
                        candidate = download_bytes(
                            self.api,
                            self.repo_id,
                            name,
                            revision=parent,
                            token=self._read_token,
                            cache_dir=cache_dir,
                        )
                        digest = hashlib.sha256(candidate).hexdigest()
                        owner = next(
                            (e for e in entries if e["sha256"] == digest), None
                        )
                        if owner is None:
                            raise PublishError("Retained file mismatch")
                        version = owner.get(
                            "data_schema_version", "kapa-runtime-data/2"
                        )
                        scan_secret_payload(
                            candidate, name, secrets, schema_version=version
                        )
                        digest = hashlib.sha256(candidate).hexdigest()
                        rows = (
                            pq.read_metadata(pa.BufferReader(candidate)).num_rows
                            if name.lower().endswith(".parquet")
                            else 0
                        )
                        if any(
                            e["sha256"] == digest and e["rows"] == rows for e in entries
                        ):
                            payload = candidate
                    except Exception:
                        pass
                    if payload is None:
                        if repair_retained is None:
                            raise PublishError("Retained file mismatch")
                        payload = repair_retained(name, entries)
                    if payload is not None:
                        digest = hashlib.sha256(payload).hexdigest()
                        owner = next(
                            (e for e in entries if e["sha256"] == digest), None
                        )
                        if owner is None:
                            raise PublishError("Local restoration evidence mismatch")
                        version = owner.get(
                            "data_schema_version", "kapa-runtime-data/2"
                        )
                        scan_secret_payload(
                            payload, name, secrets, schema_version=version
                        )
                        payload_versions[name] = version
                        digest = hashlib.sha256(payload).hexdigest()
                        rows = (
                            pq.read_metadata(pa.BufferReader(payload)).num_rows
                            if name.lower().endswith(".parquet")
                            else 0
                        )
                        if not any(
                            e["sha256"] == digest and e["rows"] == rows for e in entries
                        ):
                            raise PublishError("Local restoration evidence mismatch")
                        payloads[name] = payload
                return self._replace_files(
                    payloads,
                    expected_parent=parent,
                    payload_versions=payload_versions,
                    evidence_store=evidence_store,
                    cache_dir=cache_dir,
                )
            self._require_head(parent)
            result = self.api.create_commit(
                self.repo_id,
                operations=operations,
                repo_type="dataset",
                token=self._token,
                parent_commit=parent,
                commit_message="Upload validated release candidate",
            )
            if not isinstance(result.oid, str) or not SHA.fullmatch(result.oid):
                raise PublishError("Hub did not return a full commit SHA")
            return result.oid
        except PublishError:
            raise
        except Exception as exc:
            raise PublishError(
                "Candidate upload failed", reason=_error_reason(exc)
            ) from None

    def _proves_attempt(self, head, parent, markers):
        # The opaque marker identifies OUR submitted CAS request. The linear
        # history corroborates that receipt; history ordering alone is not proof.
        titles = {_commit_title(marker) for marker in markers if marker is not None}
        try:
            read = (
                getattr(self.api, "commit_prefix", None) or self.api.list_repo_commits
            )
            first, *rest = read(
                self.repo_id, revision=head, repo_type="dataset", token=self._read_token
            )[:2]
            if getattr(first, "commit_id", None) == head:
                title = getattr(first, "title", None)
                if isinstance(title, str) and title and title not in titles and titles:
                    return False
                if (
                    rest
                    and isinstance(rest[0].commit_id, str)
                    and SHA.fullmatch(rest[0].commit_id)
                ):
                    if rest[0].commit_id != parent:
                        return False
                    if head != parent and isinstance(title, str) and title:
                        return title in titles
        except Exception as exc:
            reason = _error_reason(exc)
            if reason in (
                "hub_network",
                "hub_rate_limited",
                "hub_auth",
                "hub_server",
                "hub_not_found",
            ):
                raise PublishError(
                    "Commit evidence unavailable", reason=reason
                ) from None
        raise PublishError(
            "Commit evidence incomplete", reason="layout_s_history_inconclusive"
        )

    def _scan_path(self, name):
        relative_path(name)
        for value in (name, quote(name, safe=""), quote_plus(name, safe="")):
            scan_secret_payload(
                value.encode("utf-8"), "upload-path", self.secret_values()
            )
        if re.search(r"key|token|secret|\.env", name, re.IGNORECASE):
            raise PublishError(
                "Credential-like filenames are forbidden", reason="local_scan"
            )

    def _require_head(self, expected):
        info = self._head_info()
        if getattr(info, "private", None) is not self.expected_private:
            raise PublishError("Dataset visibility differs from explicit configuration")
        if getattr(info, "sha", None) != expected:
            raise PublishError(
                "Default-branch head changed", reason="layout_s_foreign_head"
            )

    def _default_head(self):
        info = self._head_info()
        if getattr(info, "private", None) is not self.expected_private:
            raise PublishError("Dataset visibility differs from explicit configuration")
        sha = getattr(info, "sha", None)
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise PublishError("Full default-branch head SHA required")
        return sha

    def _head_tree(self):
        sha = self._default_head()
        remote = self._list_files(sha)
        if not isinstance(remote, list) or len(set(remote)) != len(remote):
            raise PublishError("Complete remote inventory required")
        for name in remote:
            relative_path(name)
        return sha, remote

    def _require_legacy_target(self, store, cache, *, pinned=None):
        """Old exact writers must not retire S, even with a stale local ledger."""
        if store is not None and store.s_bound(self.repo_id):
            raise PublishError(
                "Destination is S-bound", reason="layout_s_legacy_writer_refused"
            )
        head, paths = pinned or self._head_tree()
        if any(
            n.startswith(("data/current/", "data/releases/", "manifests/selection/"))
            for n in paths
        ):
            raise PublishError(
                "Destination is S-bound", reason="layout_s_legacy_writer_refused"
            )
        if "manifests/release.json" in paths:
            if cache is None and store is not None:
                cache = store.path.parent / "legacy-target-check"
            try:
                body = download_bytes(
                    self.api,
                    self.repo_id,
                    "manifests/release.json",
                    revision=head,
                    cache_dir=cache,
                    token=self._read_token,
                )
            except Exception as exc:
                reason = _error_reason(exc)
                if reason == "hub_not_found":
                    raise PublishError(
                        "Listed root not found at pinned head; legacy write refused",
                        reason="legacy_root_not_found",
                    ) from None
                raise PublishError(
                    "Legacy destination not proven: pinned root read failed",
                    reason=reason
                    if reason != "unknown"
                    else "layout_s_legacy_writer_refused",
                ) from None
            try:
                root = _parse_manifest_json(body.decode("utf-8"))
                # A declaration suffices to refuse S, never to authorize legacy.
                if (
                    isinstance(root, dict)
                    and root.get("schema_version") == "kapa-runtime-release/3"
                ):
                    raise PublishError(
                        "Destination declares S",
                        reason="layout_s_legacy_writer_refused",
                    )
                root = validate_manifest(root)
            except PublishError:
                raise
            except (ValueError, TypeError, KeyError, RecursionError):
                raise PublishError(
                    "Invalid manifest at pinned head; legacy write refused",
                    reason="legacy_root_invalid",
                ) from None
            if root["schema_version"] not in (
                "kapa-runtime-release/1",
                "kapa-runtime-release/2",
            ):
                raise PublishError(
                    "Legacy destination not proven",
                    reason="layout_s_legacy_writer_refused",
                )
        self._require_head(head)

    def _require_s_write(self, store, phase_key, parent, payloads):
        # A public nonce identifies an attempt; it is NOT a legacy-gate bypass.
        from .batch import _load

        if store is None or not phase_key:
            raise PublishError("Frozen S write authority required")
        job, name = phase_key
        journal = _load(store, job)
        phase, _, action = name.partition("_")
        record = journal.get(name, {}) if journal else {}
        if (
            not journal
            or journal.get("kind") != "layout-s"
            or journal.get("operator_review")
            or phase not in ("staging", "public")
            or action not in ("", "cleanup", "repair", "undo")
            or record.get("repo") != self.repo_id
            or record.get("parent") != parent
        ):
            raise PublishError("Frozen S write authority required")
        if action == "undo":
            if self._restoration is None:
                raise PublishError("Pre-cleanup undo requires restoration authority")
            entries = journal[phase + "_restore"]
        elif journal.get("migration") and (
            not action or action == "repair" and record["target"] == "overlap"
        ):
            entries = journal.get("overlaps", {}).get(phase, journal.get("overlap"))
        else:
            entries = journal["inventory"]
        if {e["path"]: e["sha256"] for e in entries} != fp.hashes(payloads):
            raise PublishError("Write differs from frozen S inventory")

    def _promote_verified(
        self,
        staging,
        report,
        manifest,
        payloads,
        *,
        expected_parent,
        evidence_store,
        cache_dir,
    ):
        intent = _verified_promotion(self.repo_id, staging, report, manifest, payloads)
        return self._replace_files(
            payloads,
            expected_parent=expected_parent,
            evidence_store=evidence_store,
            cache_dir=cache_dir,
            _promotion=intent,
            payload_versions={
                name: version for name, _, version in report.verified_inventory
            },
        )

    def _journal_schema(self, payload, name):
        if name.startswith(("data/current/", "data/releases/", "manifests/selection/")):
            return "kapa-runtime-data/3"
        if self._restoration is not None and name.lower().endswith(".parquet"):
            from ..storage.parquet import schema_for

            version = (
                (pq.read_schema(pa.BufferReader(payload)).metadata or {})
                .get(b"schema_version", b"")
                .decode()
            )
            schema_for(version)
            return version
        return "kapa-runtime-data/2"

    def _restore_journal(self):
        if self._restoration is None:
            raise PublishError("State-store restoration authority required")
        payloads, parent = self._restoration._inventory(self.repo_id)
        return self._replace_files(
            payloads, preserve_attributes=False, expected_parent=parent
        )

    def _replace_files(
        self,
        payloads: dict[str, bytes],
        *,
        preserve_attributes=True,
        evidence_store=None,
        cache_dir=None,
        expected_parent=None,
        _promotion=None,
        payload_versions=None,
        delta=False,
        tombstones=(),
        before_commit=None,
        folder_deletes=None,
        _repair=None,
        marker=None,
        _s_phase=None,
        _withdrawal=None,
    ) -> str:
        """Replace the enumerated tree, refusing concurrent default-branch changes."""
        payloads = dict(payloads)
        if _repair is not None and (
            type(_repair) is not _SRepairIntent
            or not _repair.matches(self.repo_id, expected_parent, payloads)
        ):
            raise PublishError("Repair authority differs from frozen intent")
        if _withdrawal is not None and (
            type(_withdrawal) is not _SWithdrawalIntent
            or _withdrawal.preview
            or marker is None
            or _s_phase != _withdrawal.phase_key
            or not delta
            or _repair is not None
            or self._restoration is not None
            or (_withdrawal.repo, _withdrawal.parent) != (self.repo_id, expected_parent)
        ):
            raise PublishError("Journal-bound withdrawal required")
        if not self.expected_private and self._restoration is None:
            if type(_promotion) is not _VerifiedPromotion or not _promotion._matches(
                self.repo_id, payloads
            ):
                raise PublishError(
                    "Public writes require private-verified promotion intent"
                )
        if self._restoration is not None:
            journaled, parent = self._restoration._inventory(self.repo_id)
            if fp.hashes(payloads) != fp.hashes(journaled) or expected_parent != parent:
                raise PublishError("Restoration differs from persisted journal")
            allowed = self._restoration._s_undo_deletes(self.repo_id)
            if allowed is not None and (
                not delta or folder_deletes != {} or set(tombstones) != allowed
            ):
                raise PublishError("Restoration exceeds frozen S delete authority")
        if self._restore_payloads is not None and (
            payloads != self._restore_payloads or preserve_attributes
        ):
            raise PublishError(
                "Restore-only publisher requires exact journaled inventory"
            )
        for name, payload in payloads.items():
            self._scan_path(name)
            body = fp.read(payload)
            self._inspect(
                body,
                name,
                schema_version=(payload_versions or {}).get(
                    name, self._journal_schema(body, name)
                ),
            )
        if expected_parent is not None:
            # One head read (visibility and head == expected), then the pinned
            # tree of that exact commit; no second repo_info (ADR-0016 item 7).
            self._require_head(expected_parent)
            parent, remote = expected_parent, self._list_files(expected_parent)
            if not isinstance(remote, list) or len(set(remote)) != len(remote):
                raise PublishError("Complete remote inventory required")
            for name in remote:
                relative_path(name)
        else:
            parent, remote = self._head_tree()
        if _s_phase is not None:
            self._require_s_write(evidence_store, _s_phase, parent, payloads)
        else:
            store = (
                self._restoration._store
                if self._restoration is not None
                else evidence_store
            )
            self._require_legacy_target(store, cache_dir, pinned=(parent, remote))
        if preserve_attributes:
            digest = None
            if ".gitattributes" in remote:
                if evidence_store is None:
                    raise PublishError("Durable repository evidence required")
                payload = self._attributes(parent, cache_dir, evidence_store)
                scan_secret_payload(payload, ".gitattributes", self.secret_values())
                digest = hashlib.sha256(payload).hexdigest()
            if evidence_store is not None:
                evidence_store.bind_repository_attributes(self.repo_id, digest)
        if delta:
            extra = {"_withdrawal": _withdrawal} if _withdrawal is not None else {}
            operations, _ = self._delta_plan(
                payloads,
                parent,
                cache_dir,
                tombstones,
                folder_deletes=folder_deletes,
                _repair=_repair,
                _pinned_remote=remote,
                **extra,
            )
        else:
            operations = [
                CommitOperationDelete(path_in_repo=name)
                for name in remote
                if name not in payloads
                and not (preserve_attributes and name == ".gitattributes")
            ]
            operations.extend(
                CommitOperationAdd(
                    path_in_repo=name, path_or_fileobj=fp.upload(payload)
                )
                for name, payload in sorted(payloads.items())
            )
        if not delta:
            self._private()
        # A delta write re-checks head and visibility with _require_head(parent)
        # below, before any acknowledgement is persisted or a commit is sent.
        if delta and not operations:
            self._require_head(parent)
            return parent  # no request to acknowledge
        if before_commit is not None:
            if delta:
                # The journal records which paths this exact plan uploads, so
                # adoption never proves them by parent evidence (ADR-0017).
                before_commit(
                    uploads=sorted(
                        op.path_in_repo
                        for op in operations
                        if isinstance(op, CommitOperationAdd)
                    )
                )
            else:
                before_commit()
        if delta:
            self._require_head(parent)
        result = self.api.create_commit(
            self.repo_id,
            operations=operations,
            repo_type="dataset",
            token=self._token,
            parent_commit=parent,
            commit_message=_commit_title(marker),
        )
        if not isinstance(result.oid, str) or not SHA.fullmatch(result.oid):
            raise PublishError("Hub did not return a full commit SHA")
        return result.oid

    def _delta_plan(
        self,
        payloads,
        parent,
        cache_dir,
        tombstones=(),
        *,
        folder_deletes=None,
        preview_tree=None,
        _repair=None,
        _withdrawal=None,
        _pinned_remote=None,
    ):
        """Plan the delta from the pinned ``parent`` tree to ``payloads``.

        Design (b): a path with valid pinned parent LFS/Xet metadata is unchanged
        exactly when the parent SHA-256 and size equal the new payload's, so no
        parent bytes are read. Paths without LFS proof, withdrawal-authorized
        paths and an immutable-path conflict are still decided by bytes. The
        decision for an ordinary plan is remembered for this invocation, keyed
        by the immutable parent commit and the exact inventory; upload
        operations are always rebuilt from the current payloads.
        """
        repair_valid = type(_repair) is _SRepairIntent and _repair.matches(
            self.repo_id, parent, payloads
        )
        if _repair is not None and not repair_valid:
            raise PublishError("Frozen repair authority required")
        memo = None
        if (
            self.reuse_pinned_reads
            and preview_tree is None
            and _repair is None
            and _withdrawal is None
            and self._restoration is None
            and isinstance(parent, str)
            and SHA.fullmatch(parent)
        ):
            memo = self._plan_key(parent, payloads, tombstones, folder_deletes)
        plan = self._plans.get(memo) if memo is not None else None
        if plan is not None:
            if _pinned_remote is None:
                self._require_head(parent)
                revision, remote = self._head_tree()
                if revision != parent:
                    raise PublishError(
                        "Default-branch head changed", reason="layout_s_foreign_head"
                    )
            else:
                remote = _pinned_remote  # The caller has just required head == parent.
            if tuple(sorted(remote)) == plan["remote"]:
                operations = self._plan_operations(payloads, plan)
                return operations, self._plan_counts(
                    payloads, plan, operations, folder_deletes
                )
        self._require_head(parent)
        revision, remote = self._head_tree()
        if revision != parent:
            raise PublishError(
                "Default-branch head changed", reason="layout_s_foreign_head"
            )
        if preview_tree is not None:
            # Read-only hypothetical second boundary. The actual commit path never
            # supplies this argument and always enumerates its real pinned tree.
            remote = sorted(preview_tree)
        remote_set = set(remote)
        removed = remote_set - set(payloads)
        if not removed <= set(tombstones):
            raise PublishError(
                "Unowned remote path; explicit tombstone required",
                reason="layout_s_unowned_path",
            )
        if set(tombstones) & set(payloads):
            raise PublishError("Tombstone resurrection refused")
        if _withdrawal is not None and (
            type(_withdrawal) is not _SWithdrawalIntent
            or not set(_withdrawal.changes) <= remote_set & payloads.keys()
        ):
            raise PublishError("Withdrawal baseline lacks an authorized pack")
        changed = []
        changed_bytes = 0
        if preview_tree is None:
            self._prefetch_metadata(parent, set(payloads).intersection(remote_set))
        for name, payload in sorted(payloads.items()):
            self._scan_path(name)
            body = fp.read(payload)
            self._inspect(body, name, schema_version=self._journal_schema(body, name))
            if name in remote_set:
                size, digest = fp.identity(payload)
                authorized = _withdrawal is not None and name in _withdrawal.changes
                decided = (
                    None
                    if preview_tree is not None or authorized
                    else self._lfs_changed(parent, name, size, digest)
                )
                if decided is False:
                    continue  # Pinned parent SHA-256 and size equal the frozen payload.
                if decided is None:
                    previous = (
                        preview_tree[name]
                        if preview_tree is not None
                        else self._download(
                            name, parent, cache_dir, digest, unchanged=True
                        )
                    )
                    if authorized and not _withdrawal.allows(
                        self.repo_id, parent, name, previous, payload
                    ):
                        raise PublishError(
                            "Withdrawal pack differs from pinned transition"
                        )
                    if fp.equal(previous, payload):
                        continue
                if (
                    self._restoration is None
                    and not repair_valid
                    and not authorized
                    and name.startswith(("data/observations/", "data/releases/"))
                ):
                    if decided is True:
                        # Refusal keeps its byte evidence: confirm the conflict
                        # with the pinned parent bytes, exactly as before.
                        previous = self._download(
                            name, parent, cache_dir, digest, unchanged=True
                        )
                        if fp.equal(previous, payload):
                            continue
                    raise PublishError("Immutable path conflict")
            changed_bytes += fp.identity(payload)[0]
            changed.append(name)
        deletes = []
        covered = set()
        for prefix, descendants in sorted((folder_deletes or {}).items()):
            # Prefix deletion is exceptional layout retirement, not withdrawal.
            # Authorize the complete pinned descendant set; never a listing guess.
            if prefix not in (
                "data/observations/",
                "manifests/coverage/",
                "data/asset_type=apartment/",
            ):
                raise PublishError("Folder retirement prefix refused")
            actual = {name for name in remote if name.startswith(prefix)}
            if (
                not actual
                or actual != set(descendants)
                or not actual <= removed
                or covered & actual
            ):
                raise PublishError("Folder retirement inventory mismatch")
            for name in actual:
                self._scan_path(name)
            covered.update(actual)
            deletes.append((prefix, True))
        for name in sorted(removed - covered):
            self._scan_path(name)
            deletes.append((name, False))
        plan = dict(
            remote=tuple(sorted(remote)),
            changed=tuple(changed),
            deletes=tuple(deletes),
            changed_bytes=changed_bytes,
        )
        operations = self._plan_operations(payloads, plan)
        allowed = (
            _withdrawal.paths
            if _withdrawal is not None
            else _repair.paths
            if repair_valid
            else None
        )
        if (
            allowed is not None
            and not {op.path_in_repo for op in operations} <= allowed
        ):
            raise PublishError(
                "Withdrawal delta exceeds its physical scope",
                reason="layout_s_unowned_path",
            )
        counts = self._plan_counts(payloads, plan, operations, folder_deletes)
        if memo is not None:
            self._plans[memo] = plan
        return operations, counts

    def _plan_key(self, parent, payloads, tombstones, folder_deletes):
        # None and {} plan the same operations; caps are re-applied per call.
        folders = sorted(
            (prefix, sorted(paths)) for prefix, paths in (folder_deletes or {}).items()
        )
        body = json.dumps(
            [
                self.repo_id,
                parent,
                sorted(fp.hashes(payloads).items()),
                sorted(tombstones),
                folders,
            ],
            separators=(",", ":"),
        )
        return hashlib.sha256(body.encode()).hexdigest()

    def _lfs_changed(self, revision, name, size, digest):
        """True/False from valid pinned LFS/Xet metadata; None means read bytes."""
        info = self._path_infos.get((revision, name))
        lfs = getattr(info, "lfs", None)
        if info is None or lfs is None:
            return None
        oid = (
            lfs.get("sha256") if isinstance(lfs, dict) else getattr(lfs, "sha256", None)
        )
        lfs_size = (
            lfs.get("size") if isinstance(lfs, dict) else getattr(lfs, "size", None)
        )
        info_size = getattr(info, "size", None)
        if (
            type(info_size) is not int
            or not isinstance(oid, str)
            or not re.fullmatch("[0-9a-f]{64}", oid)
            or lfs_size is not None
            and lfs_size != info_size
        ):
            return None
        if oid != digest:
            return True
        return False if info_size == size else None  # Contradictory: decide by bytes.

    @staticmethod
    def _plan_operations(payloads, plan):
        operations = []
        for name in plan["changed"]:
            payload = payloads[name]
            operation = CommitOperationAdd(
                path_in_repo=name, path_or_fileobj=fp.upload(payload)
            )
            if isinstance(payload, fp.FilePayload) and (
                operation.upload_info.size,
                operation.upload_info.sha256.hex(),
            ) != fp.identity(payload):
                raise PublishError("Publication source changed", reason="local_scan")
            operations.append(operation)
        for path, folder in plan["deletes"]:
            operations.append(
                CommitOperationDelete(path_in_repo=path, is_folder=True)
                if folder
                else CommitOperationDelete(path_in_repo=path)
            )
        return operations

    @staticmethod
    def _plan_counts(payloads, plan, operations, folder_deletes):
        changed_bytes = plan["changed_bytes"]
        is_s = folder_deletes is not None or any(
            n.startswith(("data/current/", "data/releases/", "manifests/selection/"))
            for n in payloads
        )
        if is_s:
            from .layout_s import MAX_BYTES, MAX_OPS

            max_bytes, max_ops = MAX_BYTES, MAX_OPS
        else:
            max_bytes, max_ops = 512 * 1024 * 1024, 500
        if changed_bytes > max_bytes or len(operations) > max_ops:
            raise PublishError(
                "Batch commit cap exceeded",
                reason="layout_s_commit_cap" if is_s else "unknown",
            )
        if is_s:
            # Include directory entries, not just files, in the head safety margin.
            children = {}
            for name in payloads:
                bits = name.split("/")
                for i, child in enumerate(bits):
                    children.setdefault("/".join(bits[:i]), set()).add(child)
            if len(payloads) >= 80_000 or any(
                len(v) >= 8_000 for v in children.values()
            ):
                raise PublishError(
                    "S repository capacity exceeded", reason="layout_s_tree_cap"
                )
        counts = dict(bytes=changed_bytes, ops=len(operations), files=len(payloads))
        if is_s and len(payloads) >= 60_000:
            counts["warnings"] = ["layout_s_tree_near_limit"]
        return counts

    def _verify_inventory(self, sha, payloads, cache_dir):
        return self._check_inventory(sha, payloads, cache_dir, inspect_content=True)

    def _verify_inventory_bytes(self, sha, payloads, cache_dir):
        """Physical comparison only; matching bytes confer no scan/policy approval."""
        return self._check_inventory(sha, payloads, cache_dir, inspect_content=False)

    def _verify_inventory_metadata(self, sha, payloads, cache_dir):
        """Recheck a commit already byte-verified under a journal receipt.

        Complete tree enumeration plus batched pinned metadata: each LFS/Xet path
        must report the expected SHA-256 and size. A path without LFS proof is
        compared by bytes (exact-commit receipts first). Any missing proof or
        disagreement takes the full physical comparison, keeping its outcomes.
        """
        return self._prove_inventory(sha, payloads, cache_dir, unchanged=None)

    def _verify_inventory_fresh(self, sha, payloads, cache_dir, unchanged):
        """Adopt a fresh commit whose ``unchanged`` paths keep parent-verified bytes.

        ADR-0015: unchanged LFS/Xet paths are proven by pinned SHA-256 and size;
        changed paths, paths without LFS metadata and K forced samples are read
        as bytes at this commit. Any missing proof or disagreement takes the full
        physical comparison, keeping its outcomes and repair behaviour.
        """
        return self._prove_inventory(
            sha, payloads, cache_dir, unchanged=frozenset(unchanged)
        )

    def _prove_inventory(self, sha, payloads, cache_dir, *, unchanged):
        self._private()
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise PublishError("Full restoration revision required")
        values = self._list_files(sha)
        if (
            not isinstance(values, list)
            or not all(isinstance(n, str) for n in values)
            or len(set(values)) != len(values)
            or set(values) != set(payloads)
        ):
            return self._verify_inventory_bytes(sha, payloads, cache_dir)
        for name in values:
            relative_path(name)
        # A path the batch left out gets its per-path entry, so it can still be
        # proven and sampled (ADR-0017) instead of silently losing its probe.
        self._ensure_metadata(sha, payloads)
        # Receipt mode (unchanged=None) proves every LFS path by metadata. Fresh
        # mode proves only parent-unchanged LFS paths and reads all new bytes.
        sampled = (
            self._unchanged_sample(
                sha,
                {
                    n
                    for n in unchanged.intersection(payloads)
                    if self._lfs_proven(sha, n)
                },
                "adopt",
            )
            if unchanged is not None
            else set()
        )
        unproven = []
        for name, expected in sorted(payloads.items()):
            size, digest = fp.identity(expected)
            info = self._path_infos.get((sha, name))
            lfs = getattr(info, "lfs", None)
            oid = (
                lfs.get("sha256")
                if isinstance(lfs, dict)
                else getattr(lfs, "sha256", None)
            )
            lfs_size = (
                lfs.get("size") if isinstance(lfs, dict) else getattr(lfs, "size", None)
            )
            if info is None or getattr(info, "size", None) != size:
                return self._verify_inventory_bytes(sha, payloads, cache_dir)
            if (
                lfs is None
                or unchanged is not None
                and (name not in unchanged or name in sampled)
            ):
                if lfs is not None and (oid != digest or lfs_size not in (None, size)):
                    return self._verify_inventory_bytes(sha, payloads, cache_dir)
                unproven.append(name)
            elif oid != digest or lfs_size not in (None, size):
                return self._verify_inventory_bytes(sha, payloads, cache_dir)
        requests = [
            (name, sha, fp.identity(payloads[name])[1], False, name in sampled)
            for name in unproven
        ]
        with self._downloads(requests, cache_dir) as fetched:
            for (name, *_), result in fetched:
                try:
                    actual = result()
                except PublishError:
                    break
                if fp.identity(actual) != fp.identity(payloads[name]):
                    break
            else:
                return None
        return self._verify_inventory_bytes(sha, payloads, cache_dir)

    def _check_inventory(self, sha, payloads, cache_dir, *, inspect_content):
        self._private()
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise PublishError("Full restoration revision required")

        def tree(fresh=False):
            # The first listing may come from this invocation's pinned cache; the
            # confirming re-read on a mismatch is always an independent request.
            values = self._list_files(sha, fresh=fresh)
            if (
                not isinstance(values, list)
                or not all(isinstance(n, str) for n in values)
                or len(set(values)) != len(values)
            ):
                raise PublishError(
                    "Inventory read incomplete", reason="hub_metadata_invalid"
                )
            return tuple(sorted(relative_path(n) for n in values))

        expected_tree = tuple(sorted(payloads))
        cached = sha in self._trees
        remote = tree()
        if remote != expected_tree and cached:
            # A mismatch is concluded only from two reads made for this check.
            remote = tree(fresh=True)
        if remote != expected_tree:
            confirmed = tree(fresh=True)
            if confirmed != remote:
                raise PublishError(
                    "Independent inventory reads disagree",
                    reason="layout_s_read_inconsistent",
                )
            raise InventoryMismatch(
                "Restoration inventory mismatch",
                repo_id=self.repo_id,
                commit_sha=sha,
                confirmed=True,
            )
        self._prefetch_metadata(sha, payloads)
        for name in payloads:
            relative_path(name)
        requests = [
            (name, sha, fp.identity(expected)[1], False, False)
            for name, expected in payloads.items()
        ]
        with self._downloads(requests, cache_dir) as fetched:
            for (name, *_), result in fetched:
                self._check_one(
                    sha, name, payloads[name], result, cache_dir, inspect_content
                )

    def _check_one(self, sha, name, expected, result, cache_dir, inspect_content):
        if inspect_content:
            self._scan_path(name)
        payload = result()
        actual = fp.identity(payload)
        wanted = fp.identity(expected)
        if actual != wanted:
            # No invocation receipt, cached LFS proof, prefetched metadata or
            # first download location can corroborate a suspect read.
            cache = Path(cache_dir).resolve()
            # A Windows snapshot can be a regular copy, not a symlink:
            # force_download refreshes the blob but can return the old copy.
            _clean_download(
                cache, self.repo_id, sha, name, self._path_infos.get((sha, name)), None
            )
            with tempfile.TemporaryDirectory(dir=cache) as fresh:
                second = download_bytes(
                    self.api,
                    self.repo_id,
                    name,
                    revision=sha,
                    cache_dir=Path(fresh),
                    token=self._read_token,
                    _force_download=True,
                )
            if fp.identity(second) != actual:
                raise PublishError(
                    "Independent content reads disagree",
                    reason="layout_s_read_inconsistent",
                )
            raise InventoryMismatch(
                "Restoration hash mismatch",
                repo_id=self.repo_id,
                commit_sha=sha,
                confirmed=True,
            )
        # Byte-identical inspection failures may be allocation/Arrow/scanner
        # faults or a changed local policy. They are NOT integrity evidence.
        if inspect_content:
            self._inspect(
                payload, name, schema_version=self._journal_schema(payload, name)
            )

    def verify(
        self,
        commit_sha: str,
        manifest: dict,
        cache_dir: Path,
        *,
        previous_files=(),
        evidence_store=None,
        historical=False,
        sample_purpose="verify",
        _capture_verified=None,
        _restore_candidate=False,
    ) -> VerificationReport:
        """Verify a pinned tree; only historical readers may use the renamed ID.

        Captured bytes have passed their individual checks. The caller must
        discard the captured inventory unless the whole report passes.
        Restore only consumes passing reports, so a rejected candidate can
        stop early. Other callers retain exhaustive diagnostics.
        """
        m = validate_manifest(manifest)
        from ..storage.parquet import schema_for

        schema_for(m["data_schema_version"])
        if not isinstance(commit_sha, str) or not SHA.fullmatch(commit_sha):
            raise PublishError("Verification requires a full commit SHA")
        refs = {(r["repo_id"], r["commit_sha"]) for r in m["hugging_face_revisions"]}
        bound_ref = (self.repo_id, commit_sha)
        if bound_ref not in refs:
            alias = (
                historical_hf_repo_alias(self.repo_id) if historical is True else None
            )
            bound_ref = (alias, commit_sha)
            if bound_ref not in refs:
                raise PublishError("Revision is not bound to this manifest")
        checked, errors = [], []
        inventory = {}
        is_s = m["schema_version"] == "kapa-runtime-release/3"
        try:
            self._private()
        except Exception:
            return VerificationReport(
                manifest_digest(m), (), (), ("privacy_check_failed",)
            )
        from .manifest_v2 import resolve_snapshot_inventory

        # Bind resolver reads to the manifest digest so the file check
        # can reuse the exact-commit receipt for S selections and v2 shards.
        references = m.get("selection_files" if is_s else "coverage_shards", [])
        bound = {r["path"]: r["sha256"] for r in references}
        # A selection file whose every prior owner entry names the same digest may
        # use the pinned-LFS unchanged shortcut (ADR-0011 item 3, ADR-0015); the
        # file check below still enforces hash, rows and schema evidence.
        prior = {}
        for entry in previous_files:
            if isinstance(entry, dict) and isinstance(entry.get("path"), str):
                prior.setdefault(entry["path"], set()).add(entry.get("sha256"))

        def load(name):
            if name in bound:
                return self._download(
                    name,
                    commit_sha,
                    cache_dir,
                    bound[name],
                    unchanged=is_s and prior.get(name) == {bound[name]},
                )
            return download_bytes(
                self.api,
                self.repo_id,
                name,
                revision=commit_sha,
                cache_dir=cache_dir,
                token=self._read_token,
            )

        if is_s:
            # One batched metadata read for the whole bound S inventory serves the
            # selection resolver and the file checks below (design g3).
            from .layout_s import inventory as s_inventory

            self._prefetch_metadata(commit_sha, [r["path"] for r in s_inventory(m)])
        elif bound:
            # Batch pinned v2 shard preflights before resolving their contents.
            # Missing entries still require the normal per-path preflight.
            self._prefetch_metadata(commit_sha, bound)
        try:
            selected = resolve_snapshot_inventory(m, load)
            selected = selected + [
                dict(path=r["path"], sha256=r["sha256"], rows=0)
                for r in m.get("coverage_shards", [])
            ]
        except Exception:
            return VerificationReport(
                manifest_digest(m), (), (), ("snapshot_resolution_failed",)
            )
        retained = {}
        unchanged = {}
        conflicting_current = set()
        remote = []
        tree_enumerated = False
        try:
            current_paths = {entry["path"] for entry in selected}
            # Paths alone are not evidence: require complete trusted file entries.
            for entry in previous_files:
                if (
                    not isinstance(entry, dict)
                    or set(entry)
                    not in (
                        {"path", "sha256", "rows"},
                        {"path", "sha256", "rows", "data_schema_version"},
                    )
                    or not isinstance(entry["sha256"], str)
                    or not re.fullmatch(r"[0-9a-f]{64}", entry["sha256"])
                    or type(entry["rows"]) is not int
                    or entry["rows"] < 0
                ):
                    raise PublishError("Retained files require manifest evidence")
                name = relative_path(entry["path"])
                if name in current_paths:
                    if name in conflicting_current:
                        continue
                    if name in unchanged and unchanged[name] != entry:
                        # The current manifest remains authoritative. Conflicting
                        # historical evidence disables ONLY its unchanged shortcut.
                        unchanged.pop(name)
                        conflicting_current.add(name)
                    else:
                        unchanged[name] = entry
                else:
                    if name in retained and retained[name] != [entry]:
                        raise PublishError("Ambiguous retained path ownership")
                    retained[name] = [entry]
            allowed = current_paths | set(retained) | {".gitattributes"}
            remote = self._list_files(commit_sha)
            if not isinstance(remote, list):
                raise PublishError("Complete remote inventory required")
            tree_enumerated = True
            if any(relative_path(name) not in allowed for name in remote):
                errors.append("unexpected_remote_path")
        except Exception:
            errors.append("remote_tree_verification_failed")
            remote = []
        remote_set = set(remote)
        # Bind both presence and bytes: disappearance after an initial baseline
        # is also a change. Never accept attributes without durable repo evidence.
        try:
            if not tree_enumerated:
                raise PublishError("Tree enumeration required before attribute binding")
            digest = None
            if ".gitattributes" in remote_set:
                payload = self._attributes(commit_sha, cache_dir, evidence_store)
                scan_secret_payload(payload, ".gitattributes", self.secret_values())
                digest = hashlib.sha256(payload).hexdigest()
                inventory[".gitattributes"] = (digest, m["data_schema_version"])
            if evidence_store is None:
                if digest is not None:
                    raise PublishError("Durable repository evidence required")
            else:
                evidence_store.bind_repository_attributes(self.repo_id, digest)
        except Exception:
            errors.append("gitattributes_verification_failed")
        else:
            if _capture_verified is not None and not errors and digest is not None:
                _capture_verified(".gitattributes", payload)

        def report():
            return VerificationReport(
                manifest_digest(m),
                (bound_ref,),
                tuple(checked),
                tuple(errors),
                tuple(
                    (name, digest, version)
                    for name, (digest, version) in sorted(inventory.items())
                ),
            )

        # Preserve attribute binding and diagnostics before skipping speculative I/O.
        if _restore_candidate and errors:
            return report()

        sample_candidates = {
            entry["path"]
            for entry in selected
            if self._same_file(
                unchanged.get(entry["path"], {}), entry, m["data_schema_version"]
            )
        }
        sample_candidates.update(retained)
        self._prefetch_metadata(
            commit_sha,
            [entry["path"] for entry in selected] + list(retained),
            keep=bool(bound) and not is_s,
        )
        # Paths the batch left out still use a fallback LFS proof when read, so
        # they must stay eligible for the forced samples (ADR-0017).
        self._ensure_metadata(commit_sha, sample_candidates.intersection(remote_set))
        sampled = self._unchanged_sample(
            commit_sha,
            {
                n
                for n in sample_candidates.intersection(remote_set)
                if self._lfs_proven(commit_sha, n)
            },
            sample_purpose,
        )
        # Required owner paths must be present, not merely verified if listed.
        present = [name for name in sorted(retained) if name in remote_set]
        with self._downloads(
            [
                (name, commit_sha, retained[name][0]["sha256"], True, name in sampled)
                for name in present
            ],
            cache_dir,
        ) as fetched:
            fetched = iter(fetched)
            for name in sorted(retained):
                if _restore_candidate and errors:
                    break
                if name not in remote_set:
                    errors.append("retained_file_missing")
                    continue
                try:
                    _, result = next(fetched)
                    payload = result()
                    digest = hashlib.sha256(payload).hexdigest()
                    owner = next(
                        (e for e in retained[name] if e["sha256"] == digest), None
                    )
                    if owner is None:
                        errors.append("retained_file_mismatch")
                        continue
                    rows = self._inspect(
                        payload,
                        name,
                        schema_version=owner.get(
                            "data_schema_version", "kapa-runtime-data/2"
                        ),
                    )
                    if not any(
                        entry["sha256"] == digest and entry["rows"] == rows
                        for entry in retained[name]
                    ):
                        errors.append("retained_file_mismatch")
                        continue
                    inventory[name] = (
                        digest,
                        retained[name][0].get(
                            "data_schema_version", "kapa-runtime-data/2"
                        ),
                    )
                except Exception:
                    errors.append("retained_file_verification_failed")
                else:
                    if _capture_verified is not None and not errors:
                        _capture_verified(name, payload)
        from ..storage.s_stream import proof_sources

        def request(entry):
            try:
                same = self._same_file(
                    unchanged.get(entry["path"], {}), entry, m["data_schema_version"]
                )
                return (
                    entry["path"],
                    commit_sha,
                    entry["sha256"],
                    same,
                    entry["path"] in sampled,
                )
            except Exception:
                return None

        requests = [request(entry) for entry in selected]
        with (
            proof_sources(cache_dir, is_s) as sources,
            self._downloads(
                [r for r in requests if r is not None], cache_dir
            ) as fetched,
        ):
            fetched = iter(fetched)
            for entry, wanted in zip(selected, requests):
                if _restore_candidate and errors:
                    break
                try:
                    if wanted is None:
                        raise PublishError("Invalid selected file entry")
                    _, result = next(fetched)
                    payload = result()
                    if hashlib.sha256(payload).hexdigest() != entry["sha256"]:
                        errors.append("hash_mismatch")
                        continue
                    rows = self._inspect(
                        payload, entry["path"], schema_version=m["data_schema_version"]
                    )
                    if (
                        entry["path"].lower().endswith(".parquet")
                        and rows != entry["rows"]
                    ):
                        errors.append("row_count_mismatch")
                        continue
                    checked.append(entry["path"])
                    inventory[entry["path"]] = (
                        entry["sha256"],
                        m["data_schema_version"],
                    )
                    if sources is not None:
                        sources.put(entry["path"], payload)
                except Exception:
                    errors.append("file_verification_failed")
                else:
                    if _capture_verified is not None and not errors:
                        _capture_verified(entry["path"], payload)
                    del payload
            if not errors and sources is not None:
                try:
                    from .layout_s import verify

                    verify(m, sources.__getitem__, archive=True)
                except Exception:
                    errors.append("layout_s_logical_verification_failed")
        if not errors and set(inventory) != remote_set:
            errors.append("incomplete_verified_inventory")
        return report()
