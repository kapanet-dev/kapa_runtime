# SPDX-License-Identifier: AGPL-3.0-only
"""Disposable byte cache; remote proofs and trusted expected hashes confer trust."""
from __future__ import annotations

import re


class VerificationSession:
    """One writer-lock lifetime; no scan decisions or pinned receipts persist.

    Persisted blobs are untrusted and are hash-checked on every use. Receipts are
    issued only after downloading/hash-checking that exact repo/commit/path, or
    after an unchanged-file LFS proof. Only the separate downloaded set can
    satisfy a caller requiring a download receipt. There is no branch-name key.
    """

    def __init__(self, root):
        from pathlib import Path
        from ..storage.parquet import _safe_path
        from .spool import Spool
        _safe_path(Path(root).absolute())
        self.blobs = Spool(root)
        self.pins = set()
        self.downloaded = set()
        self.inspections = {}

    def read(self, key, info, *, unchanged=False):
        from .hf import MAX_DOWNLOAD_BYTES
        repo, commit, name, digest = key
        size = getattr(info, 'size', None)
        if type(size) is not int or not 0 <= size <= MAX_DOWNLOAD_BYTES:
            return None
        lfs = getattr(info, 'lfs', None)
        oid = lfs.get('sha256') if isinstance(lfs, dict) else getattr(lfs, 'sha256', None)
        lfs_size = lfs.get('size') if isinstance(lfs, dict) else getattr(lfs, 'size', None)
        # Conflicting metadata invalidates even an exact-commit receipt. Missing
        # LFS data is allowed ONLY with an already-issued exact-commit receipt.
        valid_lfs = (isinstance(oid, str) and re.fullmatch('[0-9a-f]{64}', oid)
                     and oid == digest and (lfs_size is None or type(lfs_size) is int and lfs_size == size))
        if lfs is not None and not valid_lfs:
            self.pins.discard(key)
            self.downloaded.discard(key)
            return None
        # A metadata-proven receipt must never become a download receipt merely
        # because a later caller reuses the same commit (including no-op commits).
        if not unchanged and key not in self.downloaded:
            return None
        # Deliberately do not equate a Git SHA-1 blob oid with SHA-256.
        if key not in self.pins and not (unchanged and valid_lfs):
            return None
        try:
            payload = self.blobs.read({'sha256': digest, 'size': size})
        except (OSError, ValueError):
            self.pins.discard(key)
            self.downloaded.discard(key)
            return None
        self.pins.add(key)
        return payload

    def remember(self, key, payload):
        # Optional cache failures never convert a valid remote read into failure.
        # A corrupt preexisting blob is not adopted or overwritten.
        try:
            self.blobs.put(payload)
        except (OSError, ValueError):
            return
        self.pins.add(key)
        self.downloaded.add(key)
