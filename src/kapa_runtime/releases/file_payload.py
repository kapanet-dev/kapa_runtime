# SPDX-License-Identifier: AGPL-3.0-only
"""Checked single-file payloads for publication without retaining archive bytes."""

from dataclasses import dataclass
import hashlib
from pathlib import Path

from ..storage.s_stream import checked_source


@dataclass(frozen=True)
class FilePayload:
    path: Path
    size: int
    sha256: str

    @classmethod
    def checked(cls, path, expected=None):
        with checked_source(path) as (stream, size):
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if expected is not None and digest != expected:
            raise ValueError("Publication source hash mismatch")
        return cls(path.absolute(), size, digest)

    def read(self):
        with checked_source(self.path, maximum=self.size) as (stream, size):
            body = stream.read(size + 1)
        if identity(body) != (self.size, self.sha256):
            raise ValueError("Publication source changed")
        return body


def read(body):
    return body.read() if isinstance(body, FilePayload) else body


def identity(body):
    if isinstance(body, FilePayload):
        return body.size, body.sha256
    return len(body), hashlib.sha256(body).hexdigest()


def hashes(payloads):
    return {name: identity(body)[1] for name, body in payloads.items()}


def equal(left, right):
    return left is right or (
        left is not None and right is not None and identity(left) == identity(right)
    )


def upload(body):
    return body.path if isinstance(body, FilePayload) else body
