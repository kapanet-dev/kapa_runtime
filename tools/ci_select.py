# SPDX-License-Identifier: AGPL-3.0-only
"""Select PR CI work; unresolved or unrecognized inputs run the full job."""

import os
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]


def pr_diff(env, root):
    """Return raw diff records for the exact tested PR merge, or None if uncertain."""
    if env.get("CI_EVENT") != "pull_request":
        return None
    base, head = (env.get(key, "") for key in ("CI_BASE", "CI_PR_HEAD"))
    if not all(re.fullmatch("[0-9a-f]{40}", sha) for sha in (base, head)):
        return None

    def git(*args):
        return subprocess.check_output(["git", "--no-replace-objects", *args], cwd=root)

    try:
        parents = (
            git("rev-list", "--parents", "-n", "1", "HEAD").decode("ascii").split()
        )
        if parents[1:] != [base, head]:
            return None
        raw = git(
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--raw",
            "-z",
            base,
            "HEAD",
            "--",
        ).decode("utf-8")
        if not raw:
            return []
        if not raw.endswith("\0"):
            return None
        fields = raw[:-1].split("\0")
        return list(zip(fields[::2], fields[1::2], strict=True))
    except (OSError, subprocess.CalledProcessError, UnicodeError, ValueError):
        return None


# Default to full for every new module/test and for all workspace, path,
# storage, release, configuration, and lockfile changes. These existing
# exceptions are pure rendering and analysis code and synthetic unit tests.
PORTABLE = {
    "src/kapa_runtime/comparables.py",
    "tests/test_comparables.py",
    "src/kapa_runtime/time_adjustment.py",
    "tests/test_time_adjustment.py",
}


def windows_suite(entries):
    def portable(path):
        return path in PORTABLE or re.fullmatch(r"(?:docs/.+|changes/[^/]+)\.md", path)

    # Adding, deleting, renaming, or changing the mode of a portable code
    # file can still affect imports and packaging. Only ordinary edits qualify.
    if entries is not None and all(
        portable(path)
        and (
            path.endswith(".md")
            or metadata.split()[:2] == [":100644", "100644"]
            and metadata.endswith(" M")
        )
        for metadata, path in entries
    ):
        return "smoke"
    return "full"


def pr_impact():
    entries = pr_diff(os.environ, ROOT)
    value = windows_suite(entries)
    print(f"PR impact: windows_suite={value}")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print(f"windows_suite={value}", file=output)


if __name__ == "__main__":
    pr_impact()
