# SPDX-License-Identifier: AGPL-3.0-only
import pytest

from kapa_runtime import cli, daily


def test_daily_options_are_opt_in(monkeypatch):
    calls = []
    monkeypatch.setattr(cli, "diagnose", lambda *a: {"status": "missing"})
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *a: object())

    def run(settings, **kwargs):
        calls.append(kwargs)
        return {"state": "paused"}

    monkeypatch.setattr(daily, "daily_run", run)
    assert cli.main(["daily-run"]) == 0
    assert calls == [{"fixture_revision": None}]
    assert (
        cli.main(
            [
                "daily-run",
                "--checkpoint-publication",
                "--budget-seconds",
                "60",
                "--pair-cap",
                "2",
            ]
        )
        == 0
    )
    assert calls[-1] == dict(
        fixture_revision=None,
        checkpoint_publication=True,
        budget_seconds=60,
        pair_cap=2,
    )


@pytest.mark.parametrize("flag", ["--budget-seconds", "--pair-cap"])
@pytest.mark.parametrize("value", ["0", "-1", "1.5"])
def test_invalid_limit_before_config(monkeypatch, flag, value):
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *a: pytest.fail("config"))
    with pytest.raises(SystemExit) as error:
        cli.main(["daily-run", flag, value])
    assert error.value.code == 2


def test_budget_overflow_before_config(monkeypatch):
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *a: pytest.fail("config"))
    with pytest.raises(SystemExit) as error:
        cli.main(["daily-run", "--budget-seconds", "9" * 310])
    assert error.value.code == 2


def test_budget_overflow_before_timer():
    with pytest.raises(ValueError, match="invalid collection budget"):
        daily._pair_gate(10**309, None, lambda: pytest.fail("timer"))
