# SPDX-License-Identifier: AGPL-3.0-only
"""Credential-free checked Parquet streams and disk-backed multiset digests."""

from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import sqlite3
import stat
import struct
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from .parquet import _safe_path
from .parquet_limits import check_expansion


@contextmanager
def checked_source(source, *, maximum=256 * 1024 * 1024):
    if isinstance(source, bytes):
        if len(source) > maximum:
            raise ValueError("S file size limit")
        with pa.BufferReader(source) as stream:
            yield stream, len(source)
        return
    path = Path(source).absolute()
    _safe_path(path)
    before = os.lstat(path)
    if not stat.S_ISREG(before.st_mode) or before.st_size > maximum:
        raise ValueError("S bounded regular file required")
    flags = (
        os.O_RDONLY
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
        | getattr(os, "O_BINARY", 0)
    )
    with os.fdopen(os.open(path, flags), "rb") as stream:
        opened = os.fstat(stream.fileno())
        identity = (opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns)
        if not stat.S_ISREG(opened.st_mode) or identity != (
            before.st_dev,
            before.st_ino,
            before.st_size,
            before.st_mtime_ns,
        ):
            raise ValueError("S file changed during open")
        _safe_path(path)
        yield stream, opened.st_size
        after = os.lstat(path)
        _safe_path(path)
        if identity != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            raise ValueError("S file changed during read")


@contextmanager
def parquet_source(source, name, expected=None):
    from ..releases.layout_s import physical_schema, require

    with checked_source(source) as (stream, size):
        if expected is not None:
            h = hashlib.sha256()
            while block := stream.read(1024 * 1024):
                h.update(block)
            require(
                h.hexdigest() == expected["sha256"] and size == expected["size"],
                "S physical bytes mismatch",
            )
            stream.seek(0)
        reader = pq.ParquetFile(stream)
        require(physical_schema(name, reader.schema_arrow), "S schema mismatch")
        check_expansion(reader.metadata)
        yield reader


def rows(reader, *, selection=False, row_groups=None):
    from datetime import timezone
    from ..releases import layout_s as s

    decoded = 0
    for batch in reader.iter_batches(
        batch_size=128, use_threads=False, row_groups=row_groups
    ):
        for field in batch.schema:
            if pa.types.is_timestamp(field.type):
                index = batch.schema.get_field_index(field.name)
                batch = batch.set_column(
                    index, field.name, batch.column(index).cast(pa.timestamp("us"))
                )
        for row in batch.to_pylist():
            for field in reader.schema_arrow:
                if pa.types.is_timestamp(field.type) and row[field.name] is not None:
                    row[field.name] = row[field.name].replace(tzinfo=timezone.utc)
            decoded += (
                len(s._json(row).encode()) if selection else len(s.canonical_row(row))
            )
            s.require(
                decoded <= (s.MAX_SELECTION if selection else s.MAX_CURRENT_LOGICAL),
                "S per-file decoded payload limit",
            )
            yield row


@contextmanager
def proof_sources(cache_dir, enabled):
    if not enabled:
        yield None
        return
    cache_dir = Path(cache_dir)
    _safe_path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="s-verified-", dir=cache_dir) as temporary:

        class Sources(dict):
            def put(self, name, body):
                path = Path(temporary) / hashlib.sha256(body).hexdigest()
                if not path.exists():
                    path.write_bytes(body)
                self[name] = path

        yield Sources()


class CurrentGroups:
    """Spill selected transactions while deriving one current base at a time."""

    def __enter__(self):
        self.directory = tempfile.TemporaryDirectory(prefix="kapa-current-build-")
        self.db = sqlite3.connect(str(Path(self.directory.name) / "groups.sqlite"))
        self.db.executescript(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE; "
            "PRAGMA cache_size=-2048; CREATE TABLE data (base TEXT, body TEXT);"
        )
        return self

    def add(self, base, row):
        import json

        self.db.execute(
            "INSERT INTO data VALUES (?,?)",
            (base, json.dumps(row, default=str, ensure_ascii=False)),
        )

    def items(self):
        import json
        from datetime import date, datetime
        from decimal import Decimal
        from .parquet import schema_for

        self.db.execute("CREATE INDEX base_order ON data(base)")
        for (base,) in self.db.execute("SELECT DISTINCT base FROM data ORDER BY base"):
            values = []
            for (body,) in self.db.execute(
                "SELECT body FROM data WHERE base=?", (base,)
            ):
                row = json.loads(body)
                for field in schema_for("kapa-runtime-data/3"):
                    value = row[field.name]
                    if value is not None:
                        if pa.types.is_timestamp(field.type):
                            row[field.name] = datetime.fromisoformat(value)
                        elif pa.types.is_date(field.type):
                            row[field.name] = date.fromisoformat(value)
                        elif pa.types.is_decimal(field.type):
                            row[field.name] = Decimal(value)
                values.append(row)
            yield base, values

    def __exit__(self, *args):
        self.db.close()
        self.directory.cleanup()


class DigestRows:
    """Exact sorted canonical rows spill to SQLite, not a snapshot-sized Python list."""

    def __enter__(self):
        self.directory = tempfile.TemporaryDirectory(prefix="kapa-row-proof-")
        self.db = sqlite3.connect(str(Path(self.directory.name) / "rows.sqlite"))
        self.db.executescript(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE; "
            "PRAGMA cache_size=-2048; CREATE TABLE rows (oid TEXT, raw BLOB);"
        )
        return self

    def add(self, oid, raw):
        self.db.execute("INSERT INTO rows VALUES (?,?)", (oid, raw))

    def verify(self, parts):
        from ..releases import layout_s as s

        self.db.execute("CREATE INDEX IF NOT EXISTS row_order ON rows(oid,raw)")
        for part in parts:
            count = self.db.execute(
                "SELECT count(*) FROM rows WHERE oid=?", (part["observation_id"],)
            ).fetchone()[0]
            s.require(count == part["rows"], "Current row count mismatch")
            domain = s._json(
                ["kapa-observation-rows/1", s.DATA, list(s.key(part)), count]
            ).encode()
            h = hashlib.sha256(struct.pack(">Q", len(domain)) + domain)
            for (raw,) in self.db.execute(
                "SELECT raw FROM rows WHERE oid=? ORDER BY raw",
                (part["observation_id"],),
            ):
                h.update(struct.pack(">Q", len(raw)))
                h.update(raw)
            s.require(
                h.hexdigest() == part["logical_digest"],
                "Current logical digest mismatch",
            )

    def __exit__(self, *args):
        self.db.close()
        self.directory.cleanup()
