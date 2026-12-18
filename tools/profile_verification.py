# SPDX-License-Identifier: AGPL-3.0-only
"""Offline production-kernel profile against an explicitly pinned local baseline.

Requires a source checkout and the test extra. No runtime config, credentials,
real Hub client or network is used. --work-dir must be an isolated scratch folder.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from types import ModuleType


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--baseline", required=True, help="Full trusted local 40-hex commit SHA"
    )
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--sizes", nargs="+", type=int, default=[100, 500, 2000])
    args = parser.parse_args()
    if not re.fullmatch("[0-9a-f]{40}", args.baseline) or any(
        n < 3 for n in args.sizes
    ):
        parser.error("Full baseline SHA and inventory sizes >= 3 required")
    if not args.work_dir.is_dir():
        parser.error("--work-dir must be an existing isolated scratch directory")
    repo = Path(__file__).resolve().parents[1]
    # Test helpers are local trusted code, explicitly loaded even under python -I.
    sys.path.insert(0, str(repo / "tests"))
    from _pytest.monkeypatch import MonkeyPatch
    from test_verification_profile import profile
    from kapa_runtime.releases import hf

    git_env = {**os.environ, "GIT_NO_LAZY_FETCH": "1", "GIT_TERMINAL_PROMPT": "0"}
    source = subprocess.run(
        [
            "git",
            "--no-pager",
            "-c",
            "protocol.allow=never",
            "-C",
            str(repo),
            "show",
            f"{args.baseline}:src/kapa_runtime/releases/hf.py",
        ],
        env=git_env,
        check=True,
        capture_output=True,
        timeout=30,
    ).stdout.decode("utf-8")
    # This runs only trusted repository code at the caller's explicit local pin.
    baseline = ModuleType("kapa_runtime.releases._profile_baseline")
    baseline.__package__ = "kapa_runtime.releases"
    sys.modules[baseline.__name__] = baseline
    exec(compile(source, "<pinned baseline hf.py>", "exec"), baseline.__dict__)
    results = []
    for count in args.sizes:
        result = {"inventory_files": count}
        for label, optimized, module in [
            ("before", False, baseline),
            ("after", True, hf),
        ]:
            with (
                tempfile.TemporaryDirectory(dir=args.work_dir) as work,
                MonkeyPatch.context() as patch,
            ):
                result[label] = profile(
                    Path(work), patch, count, optimized=optimized, module=module
                )
        results.append(result)
    print(
        json.dumps(
            {"baseline_commit": args.baseline, "profiles": results},
            sort_keys=True,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
