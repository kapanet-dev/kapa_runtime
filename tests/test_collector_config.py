# SPDX-License-Identifier: AGPL-3.0-only
import os
import runpy
from pathlib import Path
from unittest.mock import patch

from kapa_runtime.config import RuntimeSettings


def test_actions_collector_market_card(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    temp = tmp_path / "runner"
    temp.mkdir()
    script = Path(__file__).resolve().parents[1] / "tools" / "collector_config.py"
    env = {"GITHUB_WORKSPACE": str(workspace), "RUNNER_TEMP": str(temp)}
    with patch.dict(os.environ, env, clear=True):
        with patch.object(os, "geteuid", return_value=1001, create=True):
            runpy.run_path(str(script), run_name="__main__")
        settings = RuntimeSettings.load(temp / "runtime.json")
    assert settings.market_card_edition == 2
    assert settings.data_root == temp / "kapa-state"
    assert settings.hf_namespace == "kapanet-dev"
