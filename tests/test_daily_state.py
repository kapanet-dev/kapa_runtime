# SPDX-License-Identifier: AGPL-3.0-only
from contextlib import contextmanager
from dataclasses import replace
import json
from pathlib import Path
import re
import subprocess
import sys
from types import SimpleNamespace

import pytest
import yaml
from huggingface_hub import CommitOperationAdd

from kapa_runtime import cli, daily, state_bundle as b
from kapa_runtime.config import RuntimeSettings, ConfigurationError
from kapa_runtime.credentials import load_secret, redact, diagnose
from kapa_runtime.releases import batch, owners
from kapa_runtime.releases.hf import _HubWriter, PublishError
from kapa_runtime.credentials import Secret
from kapa_runtime.storage.state import StateStore
from test_public_promotion import MultiRepoApi
from test_accumulation import setup as _setup_fixture, NOW
from test_batch_publish import publication as _publication_fixture

setup = _setup_fixture
publication = _publication_fixture


@pytest.fixture
def state(tmp_path, monkeypatch):
    monkeypatch.setenv("KAPA_TEST_KEY", "TESTKEY-not-real")
    monkeypatch.setenv("KAPA_TEST_HF", "TESTHF-not-real")
    settings = RuntimeSettings(
        tmp_path,
        tmp_path / "local",
        hf_namespace="owner",
        hf_repos={"state": "state"},
        credential_env={"data_go_kr": "KAPA_TEST_KEY", "hugging_face": "KAPA_TEST_HF"},
    )
    with StateStore(settings.state_db):
        pass
    (settings.data_root / "operator-policy.json").write_text("{}")
    api = MultiRepoApi()
    api.create_repo("owner/state", private=True)
    return settings, api


def copy_settings(settings, name):
    return replace(settings, data_root=settings.data_root.parent / name)


def test_pull_daily_push_roundtrip_and_stop(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    restored = copy_settings(settings, "runner")
    b.pull(restored, api=api)
    monkeypatch.setattr(daily.accumulation, "plan", lambda *a, **k: {})
    ids = []

    def collect(*args, job_id, **kwargs):
        assert kwargs["can_start_pair"](255)
        ids.append(job_id)
        return {"state": "paused"}

    monkeypatch.setattr(daily.accumulation, "collect_batch", collect)
    assert daily.daily_run(restored, clock=lambda: NOW)["exit_code"] == 0
    b.push(restored, api=api)
    tomorrow = copy_settings(settings, "tomorrow")
    b.pull(tomorrow, api=api)
    assert daily.daily_run(tomorrow, clock=lambda: NOW)["state"] == "paused"
    assert ids[0] == ids[1]
    monkeypatch.setattr(
        daily.accumulation, "collect_batch", lambda *a, **k: {"state": "blocked"}
    )
    assert daily.daily_run(tomorrow)["exit_code"] == 1
    b.push(tomorrow, api=api)
    later = copy_settings(settings, "later")
    b.pull(later, api=api)
    assert daily.daily_run(later)["exit_code"] == 4
    daily.clear_stop(later)
    assert (later.data_root / "daily/pending-job.txt").exists()
    assert not (later.data_root / "daily/STOP").exists()


@pytest.mark.parametrize("checkpoint", [False, True])
@pytest.mark.parametrize("persist", [False, True])
def test_daily_defers_new_publication_at_deadline(
    state, monkeypatch, persist, checkpoint
):
    settings, _ = state
    job = "daily-20261112-120000"
    pending = settings.data_root / "daily/pending-job.txt"
    plans, published = [], []
    monkeypatch.setattr(daily.accumulation, "plan", lambda *a, **k: plans.append(True))
    ticks = 1
    attempts = []

    def collect(*args, job_id, can_start_pair, **kwargs):
        nonlocal ticks
        attempts.append(job_id)
        assert can_start_pair(1) and not can_start_pair(2)
        ticks += 9
        assert can_start_pair(1)
        if len(attempts) <= 2:
            ticks += 1
            assert not can_start_pair(0)
        return {"state": "validated"}

    @contextmanager
    def checkpoint_stub(current, *, state_api):
        assert current is settings
        published.append("enter")
        yield
        published.append("leave")

    monkeypatch.setattr(daily.accumulation, "collect_batch", collect)
    monkeypatch.setattr(batch, "durable_publication", checkpoint_stub)

    def publish(settings, *, job_id, **kwargs):
        assert kwargs == ({"persist_v2_downloads": True} if persist else {})
        published.append(job_id)
        return {"state": "published"}

    monkeypatch.setattr(daily, "publish_batch", publish)
    monkeypatch.setattr(daily.p, "activate", lambda *a, **k: {"state": "active"})
    monkeypatch.setattr(daily.p, "query", lambda *a, **k: {"snapshot_id": job})

    original = daily.daily_run

    def run(current, **kwargs):
        stamp = NOW.replace(minute=len(attempts))
        result = original(current, clock=lambda: stamp, timer=lambda: ticks, **kwargs)
        expected = "paused" if len(attempts) <= 2 else "active"
        assert result == {"state": expected, "job_id": job, "exit_code": 0}
        return result

    monkeypatch.setattr(cli, "diagnose", lambda *a: {"status": "missing"})
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *a, **k: settings)
    monkeypatch.setattr(daily, "daily_run", run)
    args = [
        "daily-run",
        "--budget-seconds",
        "10",
        "--pair-cap",
        "2",
        *(["--checkpoint-publication"] if checkpoint else []),
        *(["--persist-v2-downloads"] if persist else []),
    ]
    for _ in range(2):
        assert cli.main(args) == 0
        assert pending.read_text() == job and not published
    assert cli.main(args) == 0
    assert attempts == [job] * 3 and plans == [True]
    assert published == (["enter", job, "leave"] if checkpoint else [job])
    assert not pending.exists()


def test_daily_success_and_query_mismatch(state, monkeypatch):
    settings, _ = state
    monkeypatch.setattr(daily.accumulation, "plan", lambda *a, **k: {})
    monkeypatch.setattr(
        daily.accumulation, "collect_batch", lambda *a, **k: {"state": "validated"}
    )
    monkeypatch.setattr(daily, "publish_batch", lambda *a, **k: {"state": "published"})
    monkeypatch.setattr(daily.p, "activate", lambda *a, **k: {"state": "active"})
    monkeypatch.setattr(
        daily.p, "query", lambda *a, **k: {"snapshot_id": "daily-20261112-120000"}
    )
    assert daily.daily_run(settings, clock=lambda: NOW)["state"] == "active"
    assert not (settings.data_root / "daily/pending-job.txt").exists()
    monkeypatch.setattr(daily.p, "query", lambda *a, **k: {"snapshot_id": "wrong"})
    assert daily.daily_run(settings, clock=lambda: NOW)["state"] == "failed"


def test_concurrent_pushes_refuse_second(state):
    settings, api = state
    b.push(settings, initial=True, api=api)
    one, two = (copy_settings(settings, n) for n in ("one", "two"))
    b.pull(one, api=api)
    b.pull(two, api=api)
    (one.data_root / "operator-policy.json").write_text('{"changed":true}')
    b.push(one, api=api)
    with pytest.raises(ValueError, match="parent_changed"):
        b.push(two, api=api)


def test_commit_parent_closes_race(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    (settings.data_root / "operator-policy.json").write_text('{"changed":true}')
    original = api.create_commit

    def race(repo, **kwargs):
        original(
            repo,
            operations=[CommitOperationAdd(path_in_repo="race", path_or_fileobj=b"x")],
        )
        if kwargs.get("parent_commit") != api.repos[repo]["sha"]:
            raise ValueError("expected parent mismatch")
        return original(repo, **kwargs)

    monkeypatch.setattr(api, "create_commit", race)
    with pytest.raises(Exception):
        b.push(settings, api=api)


def mutate_index(api, change):
    tree = api.repos["owner/state"]["files"]
    index = json.loads(tree[b.INDEX])
    change(index)
    index["digest"] = b.index_digest(index)
    api.create_commit(
        "owner/state",
        operations=[
            CommitOperationAdd(path_in_repo=b.INDEX, path_or_fileobj=b.encoded(index))
        ],
    )


def test_corrupt_bundle(state):
    settings, api = state
    b.push(settings, initial=True, api=api)
    files = api.repos["owner/state"]["files"]
    blob = next(n for n in files if n.startswith("blobs/"))
    api.create_commit(
        "owner/state",
        operations=[CommitOperationAdd(path_in_repo=blob, path_or_fileobj=b"bad")],
    )
    target = copy_settings(settings, "corrupt")
    with pytest.raises(ValueError, match="corrupt"):
        b.pull(target, api=api)
    assert not target.state_db.exists()
    assert not (target.data_root / b.RECEIPT).exists()


@pytest.mark.parametrize(
    "name,size",
    [
        ("../escape", 1),
        ("state/../../escape", 1),
        ("state/x", b.MAX_FILE + 1),
        ("state/X", -1),
    ],
)
def test_traversal_and_oversize(state, name, size):
    settings, api = state
    b.push(settings, initial=True, api=api)
    mutate_index(
        api,
        lambda index: index["files"].update({name: {"sha256": "a" * 64, "size": size}}),
    )
    with pytest.raises(ValueError):
        b.pull(copy_settings(settings, "invalid"), api=api)


def test_index_total_limit_and_duplicate():
    files = {
        "state/runtime.sqlite3": {"sha256": "a" * 64, "size": 1},
        "operator-policy.json": {"sha256": "a" * 64, "size": 1},
    }
    files.update(
        {f"staging/{i}": {"sha256": "a" * 64, "size": b.MAX_FILE} for i in range(9)}
    )
    with pytest.raises(ValueError, match="oversize"):
        b.validate_index(
            b.encoded(
                {
                    "format": "kapa-state/1",
                    "files": files,
                    "digest": b.digest(b.encoded(files)),
                }
            )
        )
    with pytest.raises(ValueError):
        b.validate_index(b'{"format":1,"format":1}')


def test_incremental_and_sqlite_backup(state):
    settings, api = state
    b.push(settings, initial=True, api=api)
    count = len(api.commits)
    b.push(settings, api=api)
    assert len(api.commits) == count
    index = json.loads(api.repos["owner/state"]["files"][b.INDEX])
    assert not any(
        n.startswith("snapshots/") or n.endswith(".lock") for n in index["files"]
    )
    with pytest.raises(ValueError, match="already_initialized"):
        b.push(settings, initial=True, api=api)


def test_public_state_refused(state):
    settings, api = state
    api.repos["owner/state"]["private"] = False
    with pytest.raises(PublishError, match="visibility"):
        b.push(settings, initial=True, api=api)
    with pytest.raises(ConfigurationError):
        replace(settings, hf_visibilities={"state": "public"})


def test_snapshot_reconstruction_and_frozen_pending(publication, monkeypatch):
    settings, api = publication
    api.create_repo("owner/state", private=True)
    settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
    writer = _HubWriter(
        api,
        "owner",
        "state",
        role="state",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
    )
    monkeypatch.setattr(b, "_writer", lambda *a: writer)
    b.push(settings, initial=True, api=api)
    restored = copy_settings(settings, "restore-published")
    b.pull(restored, api=api)
    from kapa_runtime import pipeline as p

    for rid in ("A", "B"):
        manifest = p._read_manifest(restored.manifests_dir / (rid + ".json"))
        p._verify_local(restored.snapshots_dir / rid, manifest)
    assert (
        restored.active_manifest.read_bytes() == settings.active_manifest.read_bytes()
    )
    assert not any(
        n.startswith("snapshots/")
        for n in json.loads(api.repos["owner/state"]["files"][b.INDEX])["files"]
    )


def test_env_credentials_and_scan(state):
    settings, api = state
    secret = load_secret("data_go_kr", settings)
    assert redact("TESTKEY-not-real", [secret]) == "***"
    assert "TESTKEY" not in str(secret)
    assert diagnose("hugging_face_write", settings)["source"] == "env"
    (settings.data_root / "operator-policy.json").write_text(
        '{"leak":"TESTKEY-not-real"}'
    )
    with pytest.raises(PublishError, match="secret"):
        b.push(settings, initial=True, api=api)
    with pytest.raises(ConfigurationError):
        replace(settings, credential_files={"data_go_kr": Path("not-read")})


def test_posix_owner_ids(tmp_path, monkeypatch):
    monkeypatch.setattr(
        owners, "os", SimpleNamespace(name="posix", geteuid=lambda: 1001)
    )
    path = SimpleNamespace(stat=lambda: SimpleNamespace(st_uid=1001))
    assert owners.owner_ids(path) == frozenset({"uid:1001"})
    assert owners.current_owner_ids() == frozenset({"uid:1001"})


def test_workflow_contract():
    root = Path(__file__).parents[1]
    workflow = yaml.safe_load(
        (root / ".github/workflows/accumulate.yml").read_text(encoding="utf-8")
    )
    assert workflow["on"] == {
        "schedule": [{"cron": "40 17 * * *"}],
        "workflow_dispatch": None,
    }
    assert workflow["permissions"] == {"contents": "read"}
    assert workflow["concurrency"] == {
        "group": "accumulate",
        "cancel-in-progress": False,
    }
    assert not {"env", "environment"} & workflow.keys()
    jobs = workflow["jobs"]
    assert set(jobs) == {"disarmed", "test", "collect"}
    main = "github.ref == 'refs/heads/main'"
    mode = "vars.KAPA_ACCUMULATE_MODE"
    publish = f"{mode} == 'publish'"
    dry_run = f"{mode} == 'dry-run'"
    # GitHub supplies an empty string for an unset variable. Only the summary
    # job then runs on main; none of the jobs run for a non-main dispatch.
    assert (
        jobs["disarmed"]["if"]
        == f"{main} && {mode} != 'publish' && {mode} != 'dry-run'"
    )
    assert jobs["test"]["if"] == f"{main} && ({publish} || {dry_run})"
    assert jobs["collect"]["if"] == f"{main} && {publish}"
    assert jobs["disarmed"]["permissions"] == {}
    assert jobs["disarmed"]["steps"] == [
        {
            "name": "Report skipped accumulation",
            "run": "echo 'accumulation disarmed: set KAPA_ACCUMULATE_MODE' >> \"$GITHUB_STEP_SUMMARY\"",
        }
    ]
    assert jobs["collect"]["needs"] == "test"
    assert jobs["collect"]["environment"] == "collector"
    for name, job in jobs.items():
        if name != "collect":
            assert "environment" not in job
            assert "secrets." not in json.dumps(job)
            assert "kapa-runtime" not in json.dumps(job)
        if name != "disarmed":
            assert "permissions" not in job  # inherit repository contents read only
        assert job["timeout-minutes"] > 0
        for step in job["steps"]:
            if "uses" in step:
                assert re.fullmatch(r"[^@]+@[a-f0-9]{40}", step["uses"])
                if step["uses"].startswith("actions/checkout@"):
                    assert step["with"]["persist-credentials"] is False
    preflight, checkout, *_, fixtures = jobs["test"]["steps"]
    assert preflight["if"] == publish
    assert (
        preflight["env"]["APPROVED_RUNTIME_SHA"]
        == "${{ vars.KAPA_APPROVED_RUNTIME_SHA }}"
    )
    assert '"$APPROVED_RUNTIME_SHA" != "$GITHUB_SHA"' in preflight["run"]
    assert "exit 1" in preflight["run"]
    assert checkout["with"]["ref"] == "${{ github.sha }}"
    assert fixtures["run"].startswith("uv run --offline --no-sync ")
    assert fixtures["env"] == {"HF_HUB_OFFLINE": "1"}

    steps = jobs["collect"]["steps"]
    _, checkout, revision, *_ = steps
    assert checkout["with"]["ref"] == "${{ github.sha }}"
    assert revision["env"] == {
        "APPROVED_RUNTIME_SHA": "${{ vars.KAPA_APPROVED_RUNTIME_SHA }}"
    }
    assert "git rev-parse --verify HEAD" in revision["run"]
    assert '"$actual_sha" != "$APPROVED_RUNTIME_SHA"' in revision["run"]
    assert "exit 1" in revision["run"]
    assert next(i for i, step in enumerate(steps) if "secrets." in json.dumps(step)) > 2
    assert [step.get("id") for step in steps[-4:-2]] == ["pull", "evidence"]
    assert "--fixture-revision" not in json.dumps(workflow)
    assert (
        steps[-2]["run"]
        == 'uv run --locked kapa-runtime daily-run --config "$RUNNER_TEMP/runtime.json"'
    )
    assert (
        steps[-1]["if"]
        == "always() && steps.pull.outcome == 'success' && steps.evidence.outcome == 'success'"
    )
    save = steps[-1]["run"]
    assert "receipt=$(uv run --locked kapa-runtime state push" in save
    assert 'python -I tools/checkpoint_summary.py >> "$GITHUB_STEP_SUMMARY"' in save
    pins = json.loads((root / "tools/collector-pins.json").read_text(encoding="utf-8"))
    assert all(
        re.fullmatch("[a-f0-9]{40}", pins[n]) for n in ("kapa_knowledge", "kapa_skills")
    )


@pytest.mark.parametrize(
    "evidence, allowed",
    [
        ({"passed": True, "github_revision": "a" * 40}, True),
        ({"passed": True, "github_revision": "b" * 40}, False),
        ({"passed": False, "github_revision": "a" * 40}, False),
        ({"passed": 1, "github_revision": "a" * 40}, False),
        (None, False),
    ],
)
def test_workflow_checks_fixture_evidence_without_rewriting(
    tmp_path, evidence, allowed
):
    root = Path(__file__).parents[1]
    workflow = yaml.safe_load(
        (root / ".github/workflows/accumulate.yml").read_text(encoding="utf-8")
    )
    step = next(
        s for s in workflow["jobs"]["collect"]["steps"] if s.get("id") == "evidence"
    )
    assert step["env"] == {
        "APPROVED_RUNTIME_SHA": "${{ vars.KAPA_APPROVED_RUNTIME_SHA }}"
    }
    script = step["run"].split("python -I - <<'PY'\n", 1)[1].split("\nPY", 1)[0]
    state = tmp_path / "state"
    state.mkdir()
    policy = state / "operator-policy.json"
    original = json.dumps({"fixture_evidence": evidence}).encode()
    policy.write_bytes(original)
    (tmp_path / "runtime.json").write_text(
        json.dumps({"data_root": str(state)}), encoding="utf-8"
    )
    result = subprocess.run(
        [sys.executable, "-I", "-c", script],
        cwd=tmp_path,
        capture_output=True,
        env={"RUNNER_TEMP": str(tmp_path), "APPROVED_RUNTIME_SHA": "a" * 40},
    )
    assert (result.returncode == 0) is allowed, result.stderr
    assert policy.read_bytes() == original


@pytest.mark.parametrize(
    "case",
    [
        "checked_in",
        "metadata",
        "missing_knowledge",
        "missing_skills",
        "unknown",
        "short",
        "uppercase",
        "nonhex",
        "nonstring",
        "not_object",
        "malformed",
    ],
)
def test_workflow_pin_validation(tmp_path, case):
    root = Path(__file__).parents[1]
    workflow = yaml.safe_load(
        (root / ".github/workflows/accumulate.yml").read_text(encoding="utf-8")
    )
    step = next(
        s for s in workflow["jobs"]["collect"]["steps"] if s.get("id") == "pins"
    )
    script = step["run"].split("python -I - <<'PY'\n", 1)[1].split("\nPY", 1)[0]
    original = (root / "tools/collector-pins.json").read_text(encoding="utf-8")
    pins = json.loads(original)
    if case == "metadata":
        pins["_extra"] = {"arbitrary": [1, None]}
    elif case.startswith("missing_"):
        del pins["kapa_" + case.removeprefix("missing_")]
    elif case == "unknown":
        pins["unexpected"] = "a" * 40
    elif case == "short":
        pins["kapa_knowledge"] = "a" * 39
    elif case == "uppercase":
        pins["kapa_skills"] = "A" * 40
    elif case == "nonhex":
        pins["kapa_knowledge"] = "g" * 40
    elif case == "nonstring":
        pins["kapa_skills"] = 123
    elif case == "not_object":
        pins = []
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "collector-pins.json").write_text(
        original
        if case == "checked_in"
        else "{"
        if case == "malformed"
        else json.dumps(pins),
        encoding="utf-8",
    )
    output = tmp_path / "output"
    result = subprocess.run(
        [sys.executable, "-I", "-c", script],
        cwd=tmp_path,
        env={"GITHUB_OUTPUT": str(output)},
        capture_output=True,
        text=True,
    )
    if case in {"checked_in", "metadata"}:
        assert result.returncode == 0, result.stderr
        assert output.read_text(encoding="utf-8").splitlines() == [
            f"{name}={pins[name]}" for name in ("kapa_knowledge", "kapa_skills")
        ]
    else:
        assert result.returncode != 0
        assert not output.exists()
        if case != "malformed":
            assert "invalid_collector_pins" in result.stderr


def test_bundle_refuses_symlinks(state, tmp_path):
    settings, api = state
    target = tmp_path / "outside"
    target.write_bytes(b"not-state")
    link = settings.data_root / "staging" / "linked"
    link.parent.mkdir()
    try:
        link.symlink_to(target)
    except OSError:
        pytest.skip("symlink creation not permitted")
    with pytest.raises(ValueError, match="link"):
        b.push(settings, initial=True, api=api)


@pytest.mark.parametrize("frozen", [False, True])
def test_daily_recovery_after_publication(state, monkeypatch, frozen):
    settings, _ = state
    root = settings.data_root / "daily"
    root.mkdir()
    (root / "pending-job.txt").write_text("published-job")
    with StateStore(settings.state_db) as store:
        db = store._connection
        if frozen:
            db.execute("CREATE TABLE batch_publications (job_id TEXT PRIMARY KEY)")
            db.execute("INSERT INTO batch_publications VALUES (?)", ("published-job",))
        else:
            db.execute(
                "INSERT INTO releases VALUES (?,?,?,?)",
                ("published-job", "published", "[]", NOW.isoformat()),
            )
    monkeypatch.setattr(
        daily.accumulation, "collect_batch", lambda *a, **k: pytest.fail("recollected")
    )
    monkeypatch.setattr(daily, "publish_batch", lambda *a, **k: {"state": "published"})
    monkeypatch.setattr(daily.p, "activate", lambda *a, **k: {"state": "active"})
    monkeypatch.setattr(
        daily.p, "query", lambda *a, **k: {"snapshot_id": "published-job"}
    )
    ticks = iter([0, 10])
    result = daily.daily_run(settings, budget_seconds=10, timer=lambda: next(ticks, 10))
    assert result == {"state": "active", "job_id": "published-job", "exit_code": 0}
    assert not (root / "pending-job.txt").exists()


def test_pending_policy_not_rebound(state, monkeypatch):
    settings, _ = state
    root = settings.data_root / "daily"
    root.mkdir()
    (root / "pending-job.txt").write_text("pending")
    original = (settings.data_root / "operator-policy.json").read_bytes()
    monkeypatch.setattr(daily.p, "_git_revision", lambda *a: "a" * 40)
    assert daily.daily_run(settings, fixture_revision="a" * 40)["state"] == "failed"
    assert (settings.data_root / "operator-policy.json").read_bytes() == original


@pytest.mark.parametrize(
    "arguments,expected",
    [
        (["state", "pull"], "restored"),
        (["state", "push", "--initial"], "saved"),
        (["daily-run"], "paused"),
        (["clear-stop"], "cleared"),
    ],
)
def test_cli_commands(state, monkeypatch, capsys, arguments, expected):
    from kapa_runtime import cli

    settings, _ = state
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *a: settings)
    monkeypatch.setattr(b, "pull", lambda *a: {"state": "restored"})
    monkeypatch.setattr(b, "push", lambda *a, **k: {"state": "saved"})
    monkeypatch.setattr(
        daily, "daily_run", lambda *a, **k: {"state": "paused", "exit_code": 0}
    )
    assert cli.main(arguments) == 0
    assert json.loads(capsys.readouterr().out)["state"] == expected


def test_config_load_env_source(tmp_path):
    path = tmp_path / "config.json"
    path.write_text(
        json.dumps(
            {
                "workspace": ".",
                "credential_env": {"data_go_kr": "CUSTOM_KEY"},
                "hf_namespace": "owner",
                "hf_repos": {"state": "private-state"},
            }
        )
    )
    settings = RuntimeSettings.load(path)
    assert settings.credential_env == {"data_go_kr": "CUSTOM_KEY"}
    assert (
        load_secret("data_go_kr", settings, {"CUSTOM_KEY": "TESTKEY-not-real"}).reveal()
        == "TESTKEY-not-real"
    )
    with pytest.raises(Exception):
        load_secret("data_go_kr", settings, {"CUSTOM_KEY": ""})


def test_posix_explicit_trust_decision(tmp_path, monkeypatch):
    from kapa_runtime.releases import workspace

    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    monkeypatch.setattr(workspace, "current_owner_ids", lambda: frozenset({"uid:1000"}))
    monkeypatch.setattr(workspace, "owner_ids", lambda path: frozenset({"uid:1001"}))
    workspace._trusted_owner(repo, ("uid:1001",))
    with pytest.raises(workspace.WorkspaceError, match="untrusted_owner"):
        workspace._trusted_owner(repo, ())


def test_production_state_adapter_roundtrip(state, monkeypatch):
    settings, api = state

    class BareApi:
        create_commit = staticmethod(api.create_commit)
        create_repo = staticmethod(api.create_repo)
        repo_info = staticmethod(api.repo_info)
        list_repo_files = staticmethod(api.list_repo_files)
        get_paths_info = staticmethod(api.get_paths_info)

    monkeypatch.setattr(b.p, "HfApi", lambda **kwargs: BareApi())
    monkeypatch.setattr(b, "HfApi", lambda **kwargs: BareApi(), raising=False)
    monkeypatch.setattr(b.p, "hf_hub_download", api.hf_hub_download)
    b.push(settings, initial=True)
    restored = copy_settings(settings, "production-adapter")
    assert b.pull(restored)["state"] == "restored"
    (restored.data_root / "operator-policy.json").write_text('{"changed": true}')
    b.push(restored)
    assert api.downloads


def test_scan_aliases_ignore_unmapped_default_environment(state, monkeypatch):
    settings, api = state
    monkeypatch.setenv("RONE_API_KEY", "unmapped-ambient-example")
    assert "rone" not in b.p._secret_aliases(settings, hf=True)
    b.push(settings, initial=True, api=api)
    legacy = replace(settings, credential_env={})
    assert "rone" in b.p._secret_aliases(legacy)


@pytest.mark.parametrize("case", ["v1", "v2", "secret_v1", "unknown", "wrong_shape"])
def test_state_scan_historical_parquet(state, case):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from kapa_runtime.storage.parquet import schema_for

    settings, api = state
    path = settings.staging_dir / "historical" / "part.parquet"
    path.parent.mkdir(parents=True)
    schema = schema_for(
        "kapa-runtime-data/2" if case == "v2" else "kapa-runtime-data/1"
    )
    if case == "unknown":
        schema = schema.with_metadata({b"schema_version": b"unknown-version"})
    elif case == "wrong_shape":
        schema = schema.remove(0)
    row = {name: None for name in schema.names}
    row["extra"] = json.dumps(
        {"legacy": "TESTKEY-not-real" if case == "secret_v1" else "safe"}
    )
    pq.write_table(pa.Table.from_pylist([row], schema=schema), path, compression="gzip")
    if case in ("secret_v1", "unknown", "wrong_shape"):
        message = (
            "configured secret"
            if case == "secret_v1"
            else "schema outside runtime allowlist"
        )
        with pytest.raises(PublishError, match=message):
            b.push(settings, initial=True, api=api)
    else:
        b.push(settings, initial=True, api=api)
        restored = copy_settings(settings, "restored-historical")
        b.pull(restored, api=api)
        assert (
            restored.staging_dir / "historical" / "part.parquet"
        ).read_bytes() == path.read_bytes()


@pytest.mark.parametrize("change_final", [False, True])
def test_state_restores_journal_bound_built_snapshot(
    publication, monkeypatch, change_final
):
    from importlib import import_module
    from kapa_runtime.releases import batch

    activate = import_module("kapa_runtime.releases.activate")
    from kapa_runtime.releases.manifest import manifest_digest

    settings, api = publication
    api.create_repo("owner/state", private=True)
    settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
    writer = _HubWriter(
        api,
        "owner",
        "state",
        role="state",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
    )
    monkeypatch.setattr(b, "_writer", lambda *a: writer)
    canonical = settings.manifests_dir / "B.json"
    frozen = b.p._read_manifest(canonical)
    original = activate._atomic_write

    def interrupt(path, payload):
        original(path, payload)
        if path == canonical:
            raise RuntimeError("interrupted final manifest install")

    with monkeypatch.context() as patch:
        patch.setattr(activate, "_atomic_write", interrupt)
        with pytest.raises(RuntimeError, match="interrupted final manifest install"):
            batch.publish_batch(settings, job_id="B", api=api)
    assert manifest_digest(b.p._read_manifest(canonical)) != manifest_digest(frozen)
    with StateStore(settings.state_db) as store:
        assert (
            store._connection.execute(
                "SELECT state FROM collection_jobs WHERE job_id='B'"
            ).fetchone()[0]
            == "built"
        )
    if change_final:
        final = b.p._read_manifest(canonical)
        final["github_revisions"]["kapanet-dev/kapa_runtime"] = "b" * 40
        from kapa_runtime.releases.manifest import dump_manifest

        dump_manifest(final, canonical)
    b.push(settings, initial=True, api=api)
    restored = copy_settings(settings, "restore-interrupted")
    if change_final:
        with pytest.raises(ValueError, match="frozen_manifest_changed"):
            b.pull(restored, api=api)
        assert not restored.data_root.exists()
    else:
        assert b.pull(restored, api=api)["state"] == "restored"
        assert (
            restored.manifests_dir / "B.json"
        ).read_bytes() == canonical.read_bytes()
        assert (
            batch.publish_batch(restored, job_id="B", api=api)["state"] == "published"
        )


def test_authenticated_state_roundtrip_and_wrong_key_rejected(state, monkeypatch):
    settings, api = state
    monkeypatch.setenv(b.state_auth.ENV, "ab" * 32)
    b.push(settings, initial=True, api=api)
    target = copy_settings(settings, "authenticated")
    b.pull(target, api=api)
    b.push(target, api=api)
    monkeypatch.setenv(b.state_auth.ENV, "cd" * 32)
    api.downloads.clear()
    refused = copy_settings(settings, "wrong-key")
    with pytest.raises(b.StateBundleError, match="state_index_authentication_failed"):
        b.pull(refused, api=api)
    assert [name for _, _, name in api.downloads] == [b.INDEX]
    assert not refused.data_root.exists()


def test_authenticated_reader_refuses_unsigned_state(state, monkeypatch):
    settings, api = state
    monkeypatch.delenv(b.state_auth.ENV, raising=False)
    b.push(settings, initial=True, api=api)
    monkeypatch.setenv(b.state_auth.ENV, "ab" * 32)
    with pytest.raises(b.StateBundleError, match="state_index_authentication_failed"):
        b.pull(copy_settings(settings, "unsigned"), api=api)


def test_state_authentication_binds_index_and_repository():
    key = bytes.fromhex("ab" * 32)
    signed = b.state_auth.sign(b'{"format":1}', key, "owner/state")
    assert (
        b.state_auth.verify(signed, key, "owner/state", b.StateBundleError)
        == b'{"format":1}'
    )
    for payload, repo in (
        (signed.replace(b'"format":1', b'"format":2'), "owner/state"),
        (signed, "other/state"),
    ):
        with pytest.raises(
            b.StateBundleError, match="state_index_authentication_failed"
        ):
            b.state_auth.verify(payload, key, repo, b.StateBundleError)


@pytest.fixture
def renamed_signed_state(state, monkeypatch):
    settings, api = state
    key = bytes.fromhex("2b" * 32)
    monkeypatch.setenv(b.state_auth.ENV, key.hex())
    old = replace(settings, hf_namespace="pacappkor")
    api.create_repo("pacappkor/state", private=True)
    b.push(old, initial=True, api=api)
    api.repos["kapanet-dev/state"] = api.repos.pop("pacappkor/state")
    for (repo, sha), tree in list(api.history.items()):
        if repo == "pacappkor/state":
            api.history[("kapanet-dev/state", sha)] = tree
    return replace(old, hf_namespace="kapanet-dev"), api, key


@pytest.mark.parametrize(
    "operation,pull_first", [("push", False), ("gc", False), ("gc", True)]
)
def test_authenticated_namespace_migration_resigns_unchanged_index(
    renamed_signed_state, operation, pull_first
):
    settings, api, key = renamed_signed_state
    repo = "kapanet-dev/state"
    old_signed = api.repos[repo]["files"][b.INDEX]
    body = b.state_auth.verify(old_signed, key, "pacappkor/state", b.StateBundleError)
    with pytest.raises(b.StateBundleError, match="state_index_authentication_failed"):
        b.state_auth.verify(old_signed, key, repo, b.StateBundleError)
    if pull_first:
        settings = copy_settings(settings, "switched")
        assert b.pull(settings, api=api)["state"] == "restored"
    commits = len(api.commits)
    getattr(b, operation)(settings, api=api)
    assert len(api.commits) == commits + 1
    signed = api.repos[repo]["files"][b.INDEX]
    assert b.state_auth.verify(signed, key, repo, b.StateBundleError) == body
    with pytest.raises(b.StateBundleError, match="state_index_authentication_failed"):
        b.state_auth.verify(signed, key, "pacappkor/state", b.StateBundleError)
    assert json.loads((settings.data_root / b.RECEIPT).read_bytes())["repo"] == repo
    getattr(b, operation)(settings, api=api)
    assert len(api.commits) == commits + 1


@pytest.mark.parametrize("damage", ["tampered", "unsigned", "different_repo"])
def test_authenticated_namespace_migration_refuses_untrusted_index(
    renamed_signed_state, damage
):
    settings, api, key = renamed_signed_state
    repo = "kapanet-dev/state"
    signed = api.repos[repo]["files"][b.INDEX]
    body = b.state_auth.verify(signed, key, "pacappkor/state", b.StateBundleError)
    bad = {
        "tampered": signed.replace(b"kapa-state/2", b"kapa-state/1"),
        "unsigned": body,
        "different_repo": b.state_auth.sign(body, key, "pacappkor/other"),
    }[damage]
    head = api.repos[repo]["sha"]
    api.history[(repo, head)][b.INDEX] = bad
    commits = len(api.commits)
    target = copy_settings(settings, "bad-migration")
    with pytest.raises(b.StateBundleError, match="state_index_authentication_failed"):
        b.pull(target, api=api)
    assert not target.data_root.exists()
    for method in (b.push, b.gc):
        with pytest.raises(
            b.StateBundleError, match="state_index_authentication_failed"
        ):
            method(settings, api=api)
    assert len(api.commits) == commits
    assert not (settings.data_root / b.CHECKPOINT).exists()


@pytest.mark.parametrize("name", ["", "extra/path", "a b", "..", "a\\b"])
def test_authenticated_namespace_migration_rejects_malformed_alias(name):
    old, new = f"pacappkor/{name}", f"kapanet-dev/{name}"
    key = bytes.fromhex("3c" * 32)
    signed = b.state_auth.sign(b'{"format":"fixture"}', key, old)
    with pytest.raises(b.StateBundleError, match="state_index_authentication_failed"):
        b.state_auth.verify_migrating(signed, key, new, b.StateBundleError)


def test_state_namespace_migration_does_not_alias_in_flight_checkpoint(
    renamed_signed_state,
):
    settings, api, _ = renamed_signed_state
    repo = "kapanet-dev/state"
    head = api.repos[repo]["sha"]
    checkpoint = settings.data_root / b.CHECKPOINT
    original = b.encoded({"repo": "pacappkor/state", "head": head, "mode": "push"})
    checkpoint.write_bytes(original)
    commits = len(api.commits)
    with pytest.raises(b.StateBundleError, match="state_parent_changed"):
        b.push(settings, api=api)
    assert checkpoint.read_bytes() == original
    assert len(api.commits) == commits


def test_state_malformed_rename_target_refuses_before_hub_calls(state, monkeypatch):
    settings, _ = state
    monkeypatch.setenv(b.state_auth.ENV, "2b" * 32)
    settings = replace(
        settings, hf_namespace="kapanet-dev", hf_repos={"state": "invalid..name"}
    )
    with pytest.raises(b.StateBundleError, match="state_repository_id_invalid"):
        b.push(settings, initial=True, api=object())


def test_state_namespace_cutover_requires_auth_key(renamed_signed_state, monkeypatch):
    settings, _, _ = renamed_signed_state
    monkeypatch.delenv(b.state_auth.ENV)
    target = copy_settings(settings, "missing-auth")
    for method, config in ((b.pull, target), (b.push, settings), (b.gc, settings)):
        with pytest.raises(b.StateBundleError, match="state_auth_key_required"):
            method(config, api=object())


@pytest.mark.parametrize("passed", [True, False, 1])
def test_isolated_verify(state, monkeypatch, passed):
    import secrets

    settings, api = state
    monkeypatch.setenv("KAPA_APPROVED_RUNTIME_SHA", "a" * 40)
    monkeypatch.setenv("KAPA_STATE_AUTH_KEY", secrets.token_hex(32))
    policy = settings.data_root / "operator-policy.json"
    policy.write_text(
        json.dumps(
            {"fixture_evidence": {"passed": passed, "github_revision": "a" * 40}}
        )
    )
    b.push(settings, initial=True, api=api)
    monkeypatch.setattr(
        api, "create_commit", lambda **kw: pytest.fail("unexpected write")
    )
    policy.write_text("{}")
    roots = []
    original = b.pull

    def track(target, **kwargs):
        roots.append(target.data_root)
        return original(target, **kwargs)

    monkeypatch.setattr(b, "pull", track)
    if passed is True:
        assert b.verify(settings, api=api) == {"state": "verified", "warnings": []}
    else:
        with pytest.raises(b.StateBundleError, match="state_fixture_evidence_invalid"):
            b.verify(settings, api=api)
    assert policy.read_text() == "{}"
    assert len(roots) == 1 and not roots[0].parent.exists()
    monkeypatch.delenv("KAPA_STATE_AUTH_KEY")
    with pytest.raises(b.StateBundleError, match="state_auth_key_required"):
        b.verify(settings, api=api)
    assert len(roots) == 1


@pytest.mark.parametrize(
    "payload, valid",
    [
        (json.dumps(dict(state="saved", commit_sha="a" * 40, warnings=["omit"])), True),
        (json.dumps(dict(state="restored", commit_sha="a" * 40)), False),
        (json.dumps(dict(state="saved", commit_sha="a" * 39)), False),
        (json.dumps(dict(state="saved", commit_sha="a" * 40 + "\n")), False),
        ("{", False),
    ],
)
def test_checkpoint_summary(payload, valid):
    script = Path(__file__).parents[1] / "tools/checkpoint_summary.py"
    result = subprocess.run(
        [sys.executable, "-I", str(script)],
        input=payload,
        text=True,
        capture_output=True,
    )
    assert (result.returncode == 0) == valid
    assert result.stdout == (
        "Saved state checkpoint: " + "a" * 40 + "\n" if valid else ""
    )
