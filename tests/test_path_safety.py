# SPDX-License-Identifier: AGPL-3.0-only
"""No-follow seam and real-junction regressions, on supported Python versions."""

import builtins
import os
from pathlib import Path
import stat
import sys
from types import SimpleNamespace

import pytest

from kapa_runtime.path_safety import checked_path
from kapa_runtime.storage.metadata import read_metadata
from kapa_runtime.storage.parquet import _safe_path
from kapa_runtime.releases.hf import _no_links, PublishError
from kapa_runtime.releases.spool import Spool
from kapa_runtime.releases.workspace import _is_link
from kapa_runtime.credentials.loader import _read_file


def refuse(kind, path):
    if kind == "storage":
        with pytest.raises(ValueError, match="reparse"):
            _safe_path(path)
    elif kind == "publisher":
        with pytest.raises(PublishError, match="reparse"):
            _no_links(path)
    elif kind == "workspace":
        assert _is_link(path)
    else:
        assert _read_file(path) == (None, "unsafe_link")


@pytest.mark.parametrize("kind", ["storage", "publisher", "workspace", "credential"])
@pytest.mark.parametrize("marker", ["symlink-mode", "attributes", "tag", "junction"])
@pytest.mark.parametrize("ancestor", [False, True])
def test_markers_refused_before_descendant_probe_or_open(
    tmp_path, monkeypatch, kind, marker, ancestor
):
    parent = tmp_path / "parent"
    parent.mkdir()
    path = parent / "file.json"
    path.write_text("{}")
    blocked = parent if ancestor else path
    original_lstat = Path.lstat
    original_isjunction = getattr(os.path, "isjunction", lambda _: False)

    def lstat(component):
        if ancestor and component != blocked and component.is_relative_to(blocked):
            pytest.fail("descendant lstat before ancestor reparse refusal")
        if component == blocked:
            return SimpleNamespace(
                st_mode=stat.S_IFLNK if marker == "symlink-mode" else stat.S_IFREG,
                st_file_attributes=0x400 if marker == "attributes" else 0,
                st_reparse_tag=0xA0000003 if marker == "tag" else 0,
            )
        return original_lstat(component)

    def isjunction(component):
        if Path(component) == blocked:
            return marker == "junction"
        return original_isjunction(component)

    monkeypatch.setattr(Path, "lstat", lstat)
    monkeypatch.setattr(os.path, "isjunction", isjunction, raising=False)

    # Safety must finish before any payload open, including the credential boundary.
    def no_open(*args, **kwargs):
        pytest.fail("payload opened before link refusal")

    monkeypatch.setattr(os, "open", no_open)
    refuse(kind, path)


@pytest.mark.parametrize("kind", ["storage", "publisher", "workspace", "credential"])
def test_unknown_path_metadata_fails_closed(tmp_path, monkeypatch, kind):
    parent = tmp_path / "parent"
    parent.mkdir()
    path = parent / "file"
    path.write_bytes(b"{}")
    original = Path.lstat

    def denied(component):
        if component == parent:
            raise PermissionError("synthetic metadata denial")
        if component == path:
            pytest.fail("descendant probed after failed ancestor inspection")
        return original(component)

    monkeypatch.setattr(Path, "lstat", denied)
    if kind == "credential":
        assert _read_file(path) == (None, "file_read_error")
    else:
        call = {"storage": _safe_path, "publisher": _no_links, "workspace": _is_link}[
            kind
        ]
        with pytest.raises(PermissionError):
            call(path)


def test_missing_write_path_allowed_but_read_paths_refuse(tmp_path):
    path = tmp_path / "new" / "subdir" / "file"
    assert checked_path(path, allow_missing=True) is None
    _safe_path(path)
    with pytest.raises(FileNotFoundError):
        _no_links(path)
    with pytest.raises(FileNotFoundError):
        _is_link(path)


def test_relative_ancestor_rejected(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    original = Path.lstat

    def marked(component):
        if component == tmp_path:
            return SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400)
        if component.is_relative_to(tmp_path):
            pytest.fail("relative descendant probed before cwd guard")
        return original(component)

    monkeypatch.setattr(Path, "lstat", marked)
    with pytest.raises(ValueError, match="reparse"):
        _safe_path(Path("missing") / "leaf")


def test_lexical_parent_components_not_resolved_away(tmp_path, monkeypatch):
    blocked = tmp_path / "junction"
    original = Path.lstat

    def marked(component):
        if component == blocked:
            return SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400)
        if component != blocked and component.is_relative_to(blocked):
            pytest.fail("lexical junction traversed or normalized away")
        return original(component)

    monkeypatch.setattr(Path, "lstat", marked)
    with pytest.raises(ValueError, match="reparse"):
        _safe_path(blocked / ".." / "file")


@pytest.mark.skipif(sys.platform != "win32", reason="Windows real junction")
@pytest.mark.parametrize("dangling", [False, True])
def test_real_junction_rejected_without_target_io(tmp_path, monkeypatch, dangling):
    import _winapi

    outside = tmp_path / "outside"
    outside.mkdir()
    payload = outside / "file.json"
    payload.write_text("{}")
    link = tmp_path / "junction"
    try:
        _winapi.CreateJunction(str(outside), str(link))
    except OSError as exc:
        pytest.skip(f"Junction unavailable (Windows error {exc.winerror})")
    try:
        info = link.lstat()
        assert info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT
        assert info.st_reparse_tag != 0
        assert os.path.isjunction(link)
        if dangling:
            payload.unlink()
            outside.rmdir()
        with monkeypatch.context() as patch:
            original = Path.lstat

            def ancestor_first(component):
                if component != link and component.is_relative_to(link):
                    pytest.fail("junction target metadata probed")
                return original(component)

            def no_open(*args, **kwargs):
                pytest.fail("junction target opened")

            patch.setattr(Path, "lstat", ancestor_first)
            patch.setattr(os, "open", no_open)
            patch.setattr(builtins, "open", no_open)
            for kind in ["storage", "publisher", "workspace", "credential"]:
                refuse(kind, link / "file.json")
            with pytest.raises(ValueError, match="reparse"):
                read_metadata(link / "file.json")
            with pytest.raises(ValueError, match="reparse"):
                Spool(link / "new-spool")
        if not dangling:
            assert payload.read_text(encoding="utf-8") == "{}"
            assert not (outside / "new-spool").exists()
    finally:
        link.rmdir()  # Delete junction only, never its target recursively.


@pytest.mark.parametrize("ancestor", [False, True])
def test_real_symlink_rejected(tmp_path, ancestor):
    outside = tmp_path / "outside"
    outside.mkdir()
    payload = outside / "file.json"
    payload.write_text("{}")
    link = tmp_path / "symlink"
    try:
        link.symlink_to(outside if ancestor else payload, target_is_directory=ancestor)
    except OSError:
        pytest.skip("symlink creation unavailable")
    path = link / "file.json" if ancestor else link
    for kind in ["storage", "publisher", "workspace", "credential"]:
        refuse(kind, path)
