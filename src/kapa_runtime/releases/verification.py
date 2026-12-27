# SPDX-License-Identifier: AGPL-3.0-only
"""Disposable byte cache; remote proofs and trusted expected hashes confer trust."""

from __future__ import annotations

import re
import sqlite3
from contextlib import contextmanager

# Exact-commit download receipts kept per repository (ADR-0014). One S job
# writes at most add/repair/cleanup commits per destination; older commits are
# never resumed, so their receipts are pruned when a new commit is recorded.
RECEIPT_COMMITS_KEPT = 6
_LEDGER_DDL = (
    "CREATE TABLE IF NOT EXISTS verified_downloads (repo_id TEXT NOT NULL, "
    "commit_sha TEXT NOT NULL, path TEXT NOT NULL, sha256 TEXT NOT NULL, "
    "size INTEGER NOT NULL, PRIMARY KEY (repo_id, commit_sha, path))"
)


class VerificationSession:
    """One writer-lock lifetime; no scan decisions persist.

    Persisted blobs are untrusted and are hash-checked on every use. Receipts are
    issued only after downloading/hash-checking that exact repo/commit/path, or
    after an unchanged-file LFS proof. Only the separate downloaded set can
    satisfy a caller requiring a download receipt. There is no branch-name key.

    When bound to the state ledger (``bind_ledger``), exact-commit *download*
    receipts — never LFS-proven, scan or row receipts — are also persisted, so a
    restarted writer can reuse bytes it already downloaded and hash-checked at
    that immutable commit. A persisted receipt never replaces the local SHA-256
    check of the cached bytes, nor the per-invocation inspection.
    """

    def __init__(self, root, *, sources=()):
        from pathlib import Path
        from ..storage.parquet import _safe_path
        from .spool import Spool

        _safe_path(Path(root).absolute())
        self.blobs = Spool(root)
        # Additional read-only content-addressed stores (for example the durable
        # publication spool). Every read is still size- and SHA-256-checked.
        self.sources = tuple(sources)
        self._restore_paths = {}
        self.pins = set()
        self.downloaded = set()
        self.inspections = {}
        self._ledger = None
        self._recorded_commits = set()

    @contextmanager
    def restore_paths(self, paths):
        """Offer untrusted snapshot bytes only during public baseline verification."""
        previous = self._restore_paths
        self._restore_paths = paths
        try:
            yield
        finally:
            self._restore_paths = previous

    def bind_ledger(self, store, *, sources=()):
        """Persist exact-commit download receipts in the held state ledger."""
        try:
            store._connection.execute(_LEDGER_DDL)
        except sqlite3.Error:
            return  # Receipts are an optimization; the full path remains.
        self._ledger = store._connection
        self.sources = (*self.sources, *(s for s in sources if s not in self.sources))

    def _persisted(self, key, size):
        """Restore an exact-commit download receipt issued by an earlier invocation."""
        if self._ledger is None:
            return False
        repo, commit, name, digest = key
        try:
            row = self._ledger.execute(
                "SELECT sha256,size FROM verified_downloads "
                "WHERE repo_id=? AND commit_sha=? AND path=?",
                (repo, commit, name),
            ).fetchone()
        except sqlite3.Error:
            return False
        if row is None or (row[0], row[1]) != (digest, size):
            return False
        self.pins.add(key)
        self.downloaded.add(key)
        return True

    def _forget(self, key):
        self.pins.discard(key)
        self.downloaded.discard(key)
        if self._ledger is not None:
            # Only the receipt for the digest being disproven is revoked. A caller
            # proving another expected digest says nothing about this receipt.
            try:
                self._ledger.execute(
                    "DELETE FROM verified_downloads WHERE repo_id=? AND commit_sha=? "
                    "AND path=? AND sha256=?",
                    key,
                )
            except sqlite3.Error:
                pass

    def forget_commit(self, repo, commit):
        """Revoke every receipt of one commit (a confirmed-damaged commit, ADR-0017)."""
        for key in [
            k for k in (*self.pins, *self.downloaded) if k[:2] == (repo, commit)
        ]:
            self.pins.discard(key)
            self.downloaded.discard(key)
        if self._ledger is not None:
            try:
                self._ledger.execute(
                    "DELETE FROM verified_downloads WHERE repo_id=? AND commit_sha=?",
                    (repo, commit),
                )
            except sqlite3.Error:
                pass

    def _record(self, key, size):
        if self._ledger is None:
            return
        repo, commit, name, digest = key
        try:
            self._ledger.execute(
                "INSERT OR REPLACE INTO verified_downloads VALUES (?,?,?,?,?)",
                (repo, commit, name, digest, size),
            )
            if (repo, commit) not in self._recorded_commits:
                self._recorded_commits.add((repo, commit))
                self._ledger.execute(
                    "DELETE FROM verified_downloads WHERE repo_id=? AND commit_sha NOT IN "
                    "(SELECT commit_sha FROM verified_downloads WHERE repo_id=? GROUP BY commit_sha "
                    "ORDER BY MAX(rowid) DESC LIMIT ?)",
                    (repo, repo, RECEIPT_COMMITS_KEPT),
                )
        except sqlite3.Error:
            pass

    def _blob(self, digest, size):
        for source in (self.blobs, *self.sources):
            try:
                return source.read({"sha256": digest, "size": size})
            except (OSError, ValueError):
                continue
        return None

    def _has_blob(self, digest, size):
        """Untrusted presence hint only; ``read`` still size- and hash-checks."""
        import stat as _stat

        for source in (self.blobs, *self.sources):
            root = getattr(source, "root", None)
            try:
                status = (root / digest).lstat() if root is not None else None
            except (OSError, TypeError, ValueError):
                continue
            if (
                status is not None
                and _stat.S_ISREG(status.st_mode)
                and status.st_size == size
            ):
                return True
        return False

    def read(self, key, info, *, unchanged=False, probe=False):
        """Bytes for an exact-commit receipt or LFS proof, else None.

        ``probe=True`` performs every proof check but only reports whether a
        content blob appears present, without loading it: queued parallel
        reads keep descriptors, and the bytes are read (and hash-checked) by a
        later non-probe call when that request is settled.
        """
        from .hf import MAX_DOWNLOAD_BYTES

        repo, commit, name, digest = key
        size = getattr(info, "size", None)
        if type(size) is not int or not 0 <= size <= MAX_DOWNLOAD_BYTES:
            return None
        lfs = getattr(info, "lfs", None)
        oid = (
            lfs.get("sha256") if isinstance(lfs, dict) else getattr(lfs, "sha256", None)
        )
        lfs_size = (
            lfs.get("size") if isinstance(lfs, dict) else getattr(lfs, "size", None)
        )
        # Conflicting metadata invalidates even an exact-commit receipt. Missing
        # LFS data is allowed ONLY with an already-issued exact-commit receipt.
        valid_lfs = (
            isinstance(oid, str)
            and re.fullmatch("[0-9a-f]{64}", oid)
            and oid == digest
            and (lfs_size is None or type(lfs_size) is int and lfs_size == size)
        )
        if lfs is not None and not valid_lfs:
            self._forget(key)
            return None
        # A metadata-proven receipt must never become a download receipt merely
        # because a later caller reuses the same commit (including no-op commits).
        if (
            not unchanged
            and key not in self.downloaded
            and not self._persisted(key, size)
        ):
            return None
        # Deliberately do not equate a Git SHA-1 blob oid with SHA-256.
        if (
            key not in self.pins
            and not (unchanged and valid_lfs)
            and not self._persisted(key, size)
        ):
            return None
        path = (
            self._restore_paths.get((name, digest)) if unchanged and valid_lfs else None
        )
        if probe:
            if self._has_blob(digest, size):
                return True
            if path is not None:
                from ..path_safety import checked_path

                try:
                    if checked_path(path).st_size == size:
                        return True
                except (OSError, ValueError):
                    pass
            return None
        payload = self._blob(digest, size)
        if payload is None and path is not None:
            from .file_payload import FilePayload

            try:
                payload = FilePayload(path, size, digest).read()
            except (OSError, ValueError):
                pass  # Missing or damaged snapshot: fetch from the pinned revision.
        if payload is None:
            self.pins.discard(key)
            self.downloaded.discard(key)
            return None
        self.pins.add(key)
        return payload

    def remember(self, key, payload):
        # The caller hash-checked these downloaded bytes against the expected
        # digest at this exact commit. The receipt does not depend on the cache.
        self._record(key, len(payload))
        # Optional cache failures never convert a valid remote read into failure.
        # A corrupt preexisting blob is not adopted or overwritten.
        try:
            self.blobs.put(payload)
        except (OSError, ValueError):
            return
        self.pins.add(key)
        self.downloaded.add(key)
