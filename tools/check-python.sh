#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
export RAYON_NUM_THREADS=1
ruff=(uvx ruff@0.14.10)
for mode in check format; do
    args=("$mode" --isolated --target-version py312)
    paths=('*.py' '*.pyi')
    if [[ $mode == format ]]; then
        args+=(--check)
        # golden.json seals the exact harness bytes. Keep lint enabled.
        paths+=(':(top,exclude,literal)tests/test_t4_baseline.py')
    fi
    git ls-files -z -- "${paths[@]}" |
        xargs -0 -r "${ruff[@]}" "${args[@]}" --
done
