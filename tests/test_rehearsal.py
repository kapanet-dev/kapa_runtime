# SPDX-License-Identifier: AGPL-3.0-only
from pathlib import Path

import yaml


def test_rehearsal():
    root = Path(__file__).parents[1] / ".github/workflows"
    raw = (root / "rehearse.yml").read_text()
    workflow = yaml.safe_load(raw)
    daily = yaml.safe_load((root / "accumulate.yml").read_text())
    assert workflow["on"] == {"workflow_dispatch": None}
    assert workflow["permissions"] == {"contents": "read"}
    assert workflow["concurrency"] == daily["concurrency"]
    assert list(workflow["jobs"]) == ["verify"]
    job = workflow["jobs"]["verify"]
    assert job["if"] == (
        "github.event_name == 'workflow_dispatch' && "
        "github.repository == 'kapanet-dev/kapa_runtime' && "
        "github.ref_protected && github.ref == 'refs/heads/main' && "
        "vars.KAPA_ACCUMULATE_MODE == 'rehearse' && "
        "vars.KAPA_APPROVED_RUNTIME_SHA == github.sha"
    )
    steps = job["steps"]
    setup = daily["jobs"]["collect"]["steps"]
    assert steps[:-1] == yaml.safe_load(
        yaml.safe_dump(
            setup[: next(i for i, s in enumerate(setup) if s.get("id") == "pull")]
        ).replace("accumulate.yml", "rehearse.yml")
    )
    assert job["environment"] == "collector"
    assert steps[-1]["run"].splitlines()[:2] == [
        "set -euo pipefail",
        "exec >/dev/null 2>&1",
    ]
    assert steps[-1]["run"].splitlines()[-1] == (
        '.venv/bin/kapa-runtime state verify --config "$RUNNER_TEMP/runtime.json"'
    )
    assert raw.count("secrets.") == 3
    assert steps[-1]["env"]["KAPA_HF_TOKEN"] == "${{ secrets.KAPA_HF_TOKEN }}"
    assert " state verify --config " in steps[-1]["run"]
    assert all(
        x not in raw
        for x in ("daily-run", "state push", "state pull", "state gc", "publish")
    )
