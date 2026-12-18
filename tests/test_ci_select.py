# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise the exact PR merge tree and conservative fallbacks."""

import os
from pathlib import Path
import runpy
import subprocess
import sys
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "tools/ci_select.py"
api = runpy.run_path(str(SCRIPT))
EDIT = ":100644 100644 aaaaaaa bbbbbbb M"
DELETE = ":100644 000000 aaaaaaa 0000000 D"


@pytest.mark.parametrize(
    ("entries", "expected"),
    [
        (None, "full"),
        ([], "smoke"),
        (
            [
                (EDIT, "src/kapa_runtime/comparables.py"),
                (EDIT, "tests/test_comparables.py"),
            ],
            "smoke",
        ),
        ([("", "docs/design/layout.md"), ("", "changes/summary.md")], "smoke"),
        ([(EDIT, "src/kapa_runtime/normalization/rtms.py")], "full"),
        ([(EDIT, "tests/test_t4_baseline.py")], "full"),
        (
            [(EDIT, "src/kapa_runtime/planning.py"), (EDIT, "tests/test_planning.py")],
            "full",
        ),
        ([(DELETE, "src/kapa_runtime/comparables.py")], "full"),
        ([(EDIT, "src/kapa_runtime/releases/workspace.py")], "full"),
        ([(EDIT, "src/kapa_runtime/storage/state.py")], "full"),
        ([(EDIT, "src/kapa_runtime/path_safety.py")], "full"),
        ([(EDIT, "tests/test_workspace_guard.py")], "full"),
        ([(EDIT, "tests/fixtures/new.json")], "full"),
        ([(EDIT, "pyproject.toml")], "full"),
        ([(EDIT, "uv.lock")], "full"),
        ([(EDIT, ".github/workflows/ci.yml")], "full"),
        ([(EDIT, "new-file")], "full"),
    ],
)
def test_selection(entries, expected):
    assert api["windows_suite"](entries) == expected


@pytest.mark.parametrize("event", ["push", "workflow_dispatch", "schedule", ""])
def test_non_pr_always_defaults_to_full(event):
    assert api["pr_diff"]({"CI_EVENT": event}, ROOT) is None


def test_git_failure_and_invalid_output_fail_open():
    env = {"CI_EVENT": "pull_request", "CI_BASE": "a" * 40, "CI_PR_HEAD": "b" * 40}
    with patch.object(subprocess, "check_output", side_effect=OSError("missing git")):
        assert api["pr_diff"](env, ROOT) is None
    parents = b"c" * 40 + b" " + b"a" * 40 + b" " + b"b" * 40
    for raw in (b"broken", b"broken\0", b":100644 100644 a b M\0\xff\0"):
        with patch.object(subprocess, "check_output", side_effect=[parents, raw]):
            assert api["pr_diff"](env, ROOT) is None


def test_shallow_pr_merge_diff_catches_renamed_critical_path(tmp_path):
    source, clone = tmp_path / "source", tmp_path / "shallow"
    source.mkdir()
    critical = "src/kapa_runtime/releases/workspace.py"
    renamed = "docs/a guide.md"
    script = source / "tools/ci_select.py"
    script.parent.mkdir()
    script.write_bytes(SCRIPT.read_bytes())

    def git(*args, cwd=source):
        return subprocess.check_output(["git", *args], cwd=cwd).decode("utf-8").strip()

    def commit(message):
        git(
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            message,
        )
        return git("rev-parse", "HEAD")

    git("init", "-q", "-b", "base")
    (source / critical).parent.mkdir(parents=True)
    (source / critical).write_text("test", encoding="utf-8")
    git("add", ".")
    base = commit("base")
    git("switch", "-qc", "pr")
    (source / renamed).parent.mkdir(parents=True, exist_ok=True)
    git("mv", critical, renamed)
    head = commit("rename")
    git("switch", "-q", "base")
    git(
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@example.invalid",
        "-c",
        "commit.gpgsign=false",
        "merge",
        "--no-ff",
        "-qm",
        "merged PR",
        "pr",
    )
    git("clone", "--quiet", "--depth=2", source.as_uri(), str(clone))
    git("sparse-checkout", "set", "--no-cone", "/tools/ci_select.py", cwd=clone)
    git("config", "diff.renames", "true", cwd=clone)
    assert git("rev-parse", "--is-shallow-repository", cwd=clone) == "true"
    assert not (clone / renamed).exists()
    env = {"CI_EVENT": "pull_request", "CI_BASE": base, "CI_PR_HEAD": head}
    entries = dict((path, meta[-1]) for meta, path in api["pr_diff"](env, clone))
    assert entries == {critical: "D", renamed: "A"}
    output = tmp_path / "output"
    subprocess.run(
        [sys.executable, "-I", "-B", str(clone / "tools/ci_select.py")],
        cwd=clone,
        env=os.environ | env | {"GITHUB_OUTPUT": str(output)},
        check=True,
    )
    assert output.read_text(encoding="utf-8") == "windows_suite=full\n"
    assert api["pr_diff"](env | {"CI_PR_HEAD": base}, clone) is None
