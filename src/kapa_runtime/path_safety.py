# SPDX-License-Identifier: AGPL-3.0-only
"""Lexical, root-first no-link checks; never resolve a path before inspection."""
from pathlib import Path
import os
import stat


def checked_path(path: Path, *, allow_missing: bool = False):
    """Return leaf lstat metadata, refusing links/reparse points in every component.

    Inspect ancestors first: even lstat of a child would traverse a junction in
    its parent. Preserve lexical '..' components rather than resolving them away.
    Only missing components may be tolerated for prospective write paths; all
    other inspection failures propagate. This is not an adversarial-writer lock.
    """
    path = Path(path)
    if not path.is_absolute():
        path = Path.cwd() / path
    leaf = None
    for component in (*reversed(path.parents), path):
        try:
            # Patch/test this explicit no-follow boundary, not Path.stat:
            # CPython 3.14 stopped implementing lstat via self.stat(False).
            info = component.lstat()
        except FileNotFoundError:
            if allow_missing:
                continue
            raise
        if (stat.S_ISLNK(info.st_mode)
                or getattr(info, 'st_file_attributes', 0)
                   & getattr(stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0x400)
                or getattr(info, 'st_reparse_tag', 0)
                or getattr(os.path, 'isjunction', lambda _: False)(component)
                or component.is_symlink()):
            raise ValueError('linked or reparse paths are forbidden')
        if component == path:
            leaf = info
    return leaf
