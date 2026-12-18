#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
export RAYON_NUM_THREADS=1
ruff=(uvx ruff@0.14.10)
for mode in check format; do
    args=("$mode" --isolated --target-version py312)
    if [[ $mode == format ]]; then
        args+=(--check)
    fi
    git ls-files -z -- '*.py' '*.pyi' |
        xargs -0 -r "${ruff[@]}" "${args[@]}" --
done
