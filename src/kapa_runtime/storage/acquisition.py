# SPDX-License-Identifier: AGPL-3.0-only
"""Local-only receipt outbox. Never grants API quota or publication authority."""

import re
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from .parquet import _safe_path


def _digest(value):
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("expected sha256")
    return value


class AcquisitionQueue:
    """One isolated spool directory, one active publication, many short appends.

    Each receipt binds both services, region, month and observation identity.
    Producers persist and verify immutable objects before offering their hash.
    Never perform network or object I/O under the database transaction.
    """

    def __init__(self, directory: Path):
        self.path = directory.absolute() / "acquisition.sqlite3"
        _safe_path(directory)
        if not directory.is_dir():
            raise ValueError("missing spool")
        with self._write() as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS batches (id TEXT PRIMARY KEY NOT NULL, verified TEXT)"
            )
            db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS one_active ON batches((1)) WHERE verified IS NULL"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS receipts (seq INTEGER PRIMARY KEY, digest TEXT UNIQUE NOT NULL, batch TEXT REFERENCES batches(id))"
            )
            db.execute("CREATE INDEX IF NOT EXISTS by_batch ON receipts(batch, seq)")

    @contextmanager
    def _write(self):
        for suffix in ("", "-journal", "-wal", "-shm"):
            _safe_path(self.path.with_name(self.path.name + suffix))
        with closing(sqlite3.connect(self.path, timeout=5, isolation_level=None)) as db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def offer(self, receipt: str) -> bool:
        return self.offer_many((receipt,)) == 1

    def offer_many(self, receipts: tuple[str, ...]) -> int:
        """Append an ordered receipt set atomically, including on retry."""
        rows = tuple((_digest(item),) for item in receipts)
        with self._write() as db:
            return db.executemany(
                "INSERT INTO receipts(digest) VALUES (?) ON CONFLICT(digest) DO NOTHING",
                rows,
            ).rowcount

    @staticmethod
    def _items(db, batch):
        return tuple(
            r[0]
            for r in db.execute(
                "SELECT digest FROM receipts WHERE batch=? ORDER BY seq", (batch,)
            )
        )

    def freeze(self, batch: str, limit: int) -> tuple[str, ...]:
        """Use a stable SHA-256 job identity. Retry returns the original set."""
        _digest(batch)
        if type(limit) is not int or not 1 <= limit <= 60:
            raise ValueError("invalid limit")
        with self._write() as db:
            row = db.execute(
                "SELECT verified FROM batches WHERE id=?", (batch,)
            ).fetchone()
            if row:
                if row[0] is not None:
                    raise ValueError("already verified")
                return self._items(db, batch)
            if db.execute("SELECT 1 FROM batches WHERE verified IS NULL").fetchone():
                raise RuntimeError("resume outstanding batch")
            if not db.execute(
                "SELECT 1 FROM receipts WHERE batch IS NULL LIMIT 1"
            ).fetchone():
                return ()
            db.execute("INSERT INTO batches(id) VALUES (?)", (batch,))
            db.execute(
                "UPDATE receipts SET batch=? WHERE seq IN (SELECT seq FROM receipts WHERE batch IS NULL ORDER BY seq LIMIT ?)",
                (batch, limit),
            )
            return self._items(db, batch)

    def record_verified(self, batch: str, receipts: tuple[str, ...], proof: str):
        """Caller must first verify public revision, journal and active snapshot."""
        _digest(batch)
        _digest(proof)
        with self._write() as db:
            if not receipts or receipts != self._items(db, batch):
                raise ValueError("receipt mismatch")
            if (
                db.execute(
                    "UPDATE batches SET verified=? WHERE id=? AND (verified IS NULL OR verified=?)",
                    (proof, batch, proof),
                ).rowcount
                != 1
            ):
                raise ValueError("conflicting proof")
