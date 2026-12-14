# SPDX-License-Identifier: AGPL-3.0-only
"""Invariants shared by the two standalone build contracts."""
import contextlib
from hashlib import file_digest
import os
from pathlib import Path
import re
import tempfile
from kapa_runtime.dataset_card import LICENSE_SCOPE_KAPA
from kapa_runtime.storage.metadata import read_metadata
from kapa_runtime.storage.parquet import _safe_path


# Card template keyword arguments, newest first. The first edition renders new
# cards; the rest reproduce already-published cards byte-exactly for recovery and
# verification. No other template is eligible for recovery.
CARD_EDITIONS = (
    # Enriched card: YAML pretty_name/tags/size_categories, audience, integrity, citation,
    # related datasets and issue links; peer facts come only from build inputs.
    {"namespace": "kapanet-dev", "enriched": True},
    {"namespace": "kapanet-dev"},  # organization named KAPANET-DEV in the license scope
    {"namespace": "kapanet-dev", "license_scope": LICENSE_SCOPE_KAPA},  # published before the KAPANET-DEV wording
    {"namespace": "kapanet-dev", "legacy_license": True},
    {"namespace": "pacappkor", "legacy_license": True},
)


ISSUES_URL = "https://github.com/kapanet-dev/kapa_runtime/issues"
CARD_TAGS = ("real-estate", "korea", "appraisal", "statistics")


def size_category(rows: int) -> str:
    """Hugging Face ``size_categories`` bucket for a total row count."""
    if type(rows) is not int or rows < 0:
        raise ValueError("expected a non-negative row count")
    names = ("1K", "10K", "100K", "1M", "10M", "100M", "1B", "10B", "100B", "1T")
    if rows < 1000:
        return "n<1K"
    bound = 1000
    for low, high in zip(names, names[1:]):
        if rows < bound * 10:
            return f"{low}<n<{high}"
        bound *= 10
    return "n>1T"


def card_front_matter(pretty_name: str, rows: int) -> str:
    """YAML lines shared by the enriched stats cards (inserted before ``configs:``)."""
    tags = "".join(f"- {tag}\n" for tag in CARD_TAGS)
    return f'pretty_name: "{pretty_name}"\ntags:\n{tags}size_categories:\n- {size_category(rows)}\n'


def read_existing_card(root: Path) -> bytes | None:
    path = checked_path(root / "README.md")
    return read_metadata(path, as_bytes=True) if path.is_file() else None


class UnsupportedReleaseSchema(ValueError):
    """The release layout must be supported before interpreting any entries."""


def full_sha(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-fA-F]{40}", value):
        raise ValueError("expected a full 40-digit HF commit SHA")
    return value.lower()


def checked_path(path: Path) -> Path:
    """Check before resolving: a link or Windows junction cannot define a work root."""
    path = path.absolute()
    if '..' in path.parts:
        raise ValueError('Unexpected parent path component')
    _safe_path(path)
    return path


def verify_tree(expected: Path, actual: Path) -> None:
    def inventory(root):
        return {checked_path(p).relative_to(root) for p in root.rglob('*')}

    paths = inventory(expected)
    if paths != inventory(actual):
        raise ValueError('Public file tree differs')
    for rel in paths:
        left, right = expected / rel, actual / rel
        if left.is_dir() and right.is_dir():
            continue
        if not left.is_file() or not right.is_file():
            raise ValueError('Public file tree differs')
        with left.open('rb') as a, right.open('rb') as b:
            if file_digest(a, 'sha256').digest() != file_digest(b, 'sha256').digest():
                raise ValueError('Public file digest/bytes differ')


def atomic_write(path: Path, data: bytes) -> None:
    """Write via a same-directory temporary file, fsync, then replace.

    A kill leaves either the previous file or the complete new one, plus at most an
    orphan ``.<name>.*.tmp`` file that resumable callers ignore and remove.
    """
    fd, temp = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temp)
        raise
