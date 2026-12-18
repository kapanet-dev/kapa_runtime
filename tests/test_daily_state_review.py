# SPDX-License-Identifier: AGPL-3.0-only
"""Offline regressions for unattended collection's pre-review findings."""

import copy
from dataclasses import replace
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest
import yaml
from huggingface_hub import CommitOperationAdd

from kapa_runtime import cli, daily, pipeline as p, state_bundle as b
from kapa_runtime.credentials import CredentialError, Secret, diagnose, load_secret
from kapa_runtime.credentials.loader import ENV_NAMES
from kapa_runtime.releases.hf import _HubWriter
from kapa_runtime.releases.manifest import dump_manifest, manifest_digest
from kapa_runtime.releases.manifest_v2 import coverage_for_partitions
from kapa_runtime.storage.state import StateStore
from test_daily_state import state as _state_fixture, copy_settings, mutate_index
from test_accumulation import setup as _setup_fixture, NOW
from test_batch_publish import publication as _publication_fixture

state = _state_fixture
setup = _setup_fixture
publication = _publication_fixture


@pytest.mark.parametrize(
    "interruption", [KeyboardInterrupt, lambda: SystemExit(0), lambda: SystemExit(7)]
)
def test_interruption_stops_before_reraise(state, monkeypatch, interruption):
    settings, _ = state

    def interrupt(*args, **kwargs):
        raise interruption()

    monkeypatch.setattr(daily.accumulation, "plan", interrupt)
    with pytest.raises((KeyboardInterrupt, SystemExit)):
        daily.daily_run(settings)
    assert (settings.data_root / "daily/STOP").read_text(encoding="utf-8") == (
        "daily_run_interrupted; operator investigation required\n"
    )
    assert not (settings.data_root / "daily/lock").exists()
    assert not settings.data_root.with_name(
        settings.data_root.name + ".transfer.lock"
    ).exists()
    assert daily.daily_run(settings)["exit_code"] == 4


@pytest.mark.parametrize(
    "job_state", ["preparing", "running", "paused", "built", "operator-review"]
)
def test_stranded_job_preserves_policy(state, monkeypatch, job_state):
    settings, _ = state
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        store._connection.execute(
            "INSERT INTO collection_jobs VALUES (?,?,?)",
            ("stranded-private-id", job_state, "{}"),
        )
    policy = settings.data_root / "operator-policy.json"
    before = policy.read_bytes()
    monkeypatch.setattr(p, "_git_revision", lambda *a: "a" * 40)
    monkeypatch.setattr(
        daily.accumulation, "plan", lambda *a, **k: pytest.fail("planned")
    )
    assert daily.daily_run(settings, fixture_revision="a" * 40)["state"] == "failed"
    assert policy.read_bytes() == before
    assert (settings.data_root / "daily/STOP").read_text(encoding="utf-8") == (
        "daily_run_failed; operator investigation required\n"
    )
    assert not (settings.data_root / "daily/pending-job.txt").exists()


@pytest.mark.parametrize("suffix", ["-journal", "-wal", "-shm", ".lock"])
def test_transient_files_excluded_and_rejected(state, suffix):
    settings, api = state
    name = "state/transient" + suffix
    (settings.data_root / name).write_bytes(b"not-continuation")
    b.push(settings, initial=True, api=api)
    index = json.loads(api.repos["owner/state"]["files"][b.INDEX])
    assert name not in index["files"]
    mutate_index(
        api,
        lambda index: index["files"].update({name: {"sha256": "a" * 64, "size": 0}}),
    )
    restored = copy_settings(settings, "invalid")
    with pytest.raises(b.StateBundleError, match="state_path_refused"):
        b.pull(restored, api=api)
    assert not restored.state_db.exists()


@pytest.mark.parametrize("alias", list(ENV_NAMES))
def test_explicit_env_map_never_reads_unmapped_defaults(state, alias, monkeypatch):
    settings, _ = state
    settings = replace(settings, credential_env={"data_go_kr": "CUSTOM_ONLY"})
    for name in ENV_NAMES.values():
        monkeypatch.setenv(name, "TESTKEY-default-must-not-be-used")
    monkeypatch.delenv("CUSTOM_ONLY", raising=False)
    assert diagnose(alias, settings)["source"] == "missing"
    with pytest.raises(CredentialError, match="not_configured"):
        load_secret(alias, settings)


def test_explicit_legacy_env_fallback_ignores_default_role(state, monkeypatch):
    settings, _ = state
    monkeypatch.setenv("HF_TOKEN_WRITE", "TESTKEY-unmapped")
    monkeypatch.setenv("HF_TOKEN_READ", "TESTKEY-unmapped")
    assert load_secret("hugging_face_write", settings).reveal() == "TESTHF-not-real"
    assert load_secret("hugging_face_read", settings).reveal() == "TESTHF-not-real"
    assert (
        diagnose("hugging_face_write", settings)["warning"]
        == "legacy_hugging_face_used_for_write"
    )


def test_frozen_loader_skips_wrong_shared_names(state):
    settings, _ = state
    bases = [
        settings.data_root / "accumulation/frozen/B",
        settings.data_root / "accumulation",
        settings.snapshots_dir / "A",
    ]
    for base, payload in zip(bases, (b"wrong-card", b"also-wrong", b"right-card")):
        base.mkdir(parents=True, exist_ok=True)
        (base / "README.md").write_bytes(payload)
    assert (
        b._frozen_bytes(settings, "B", "README.md", b.digest(b"right-card"))
        == b"right-card"
    )
    with pytest.raises(b.StateBundleError, match="pending_snapshot_evidence_missing"):
        b._frozen_bytes(settings, "B", "README.md", b.digest(b"absent"))


def test_push_uses_pinned_lfs_metadata_and_loads_secrets_once(state, monkeypatch):
    settings, api = state
    b.push(settings, initial=True, api=api)
    api.downloads.clear()
    head = api.repos["owner/state"]["sha"]
    original_info = api.get_paths_info
    calls = []

    def info(repo, paths, **kwargs):
        assert kwargs["revision"] == head
        calls.extend(paths)
        entries = original_info(repo, paths, **kwargs)
        for entry in entries:
            payload = api.history[(repo, head)][entry.path]
            entry.lfs = SimpleNamespace(sha256=b.digest(payload), size=len(payload))
        return entries

    monkeypatch.setattr(api, "get_paths_info", info)
    original_secrets = p._loaded_secrets
    secret_calls = []

    def secrets(*args, **kwargs):
        secret_calls.append(1)
        return original_secrets(*args, **kwargs)

    monkeypatch.setattr(p, "_loaded_secrets", secrets)
    b.push(settings, api=api)
    assert secret_calls == [1]
    assert any(name.startswith("blobs/") for name in calls)
    assert [name for _, _, name in api.downloads] == [b.INDEX]


@pytest.mark.parametrize(
    "metadata",
    ["missing", "invalid_hash", "inconsistent_size", "duplicate", "wrong_path"],
)
@pytest.mark.parametrize("bound_receipt", [False, True])
def test_push_ambiguous_metadata_falls_back_to_bytes(
    state, monkeypatch, metadata, bound_receipt
):
    settings, api = state
    b.push(settings, initial=True, api=api)
    if not bound_receipt:
        receipt = settings.data_root / b.RECEIPT
        bound = json.loads(receipt.read_bytes())
        del bound["index_digest"]
        receipt.write_bytes(b.encoded(bound))
    api.downloads.clear()
    original = api.get_paths_info
    seen = set()

    def info(repo, paths, **kwargs):
        entries = original(repo, paths, **kwargs)
        name = paths[0]
        if name.startswith("blobs/") and name not in seen:
            seen.add(name)
            if metadata == "missing":
                return entries
            if metadata == "duplicate":
                return entries * 2
            if metadata == "wrong_path":
                entries[0].path = "other"
            else:
                payload = api.history[(repo, kwargs["revision"])][name]
                entries[0].lfs = {
                    "sha256": "invalid"
                    if metadata == "invalid_hash"
                    else b.digest(payload),
                    "size": len(payload) + 1,
                }
        return entries

    monkeypatch.setattr(api, "get_paths_info", info)
    b.push(settings, api=api)
    downloaded = {name for _, _, name in api.downloads}
    if metadata == "missing" and bound_receipt:
        assert not seen.intersection(downloaded)
    else:
        assert seen <= downloaded


@pytest.mark.parametrize("corrupt", ["sha256", "size", "bytes"])
def test_push_remote_blob_mismatch_never_trusted(state, monkeypatch, corrupt):
    settings, api = state
    b.push(settings, initial=True, api=api)
    original = api.get_paths_info

    def info(repo, paths, **kwargs):
        entries = original(repo, paths, **kwargs)
        for entry in entries:
            if entry.path.startswith("blobs/") and corrupt != "bytes":
                payload = api.history[(repo, kwargs["revision"])][entry.path]
                entry.lfs = {
                    "sha256": "f" * 64 if corrupt == "sha256" else b.digest(payload)
                }
                if corrupt == "size":
                    entry.size += 1
        return entries

    monkeypatch.setattr(api, "get_paths_info", info)
    if corrupt == "bytes":
        blob = next(
            n for n in api.repos["owner/state"]["files"] if n.startswith("blobs/")
        )
        api.history[("owner/state", api.repos["owner/state"]["sha"])][blob] = b"bad"
    count = len(api.commits)
    with pytest.raises(b.StateBundleError, match="state_remote_blob_corrupt"):
        b.push(settings, api=api)
    assert len(api.commits) == count


@pytest.mark.parametrize(
    "code",
    [
        "state_parent_changed",
        "state_pull_requires_empty_root",
        "state_content_corrupt",
        "state_remote_blob_corrupt",
    ],
)
def test_cli_preserves_value_free_state_codes(state, monkeypatch, capsys, code):
    settings, _ = state
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *a: settings)

    def fail(*args, **kwargs):
        raise b.StateBundleError(code)

    monkeypatch.setattr(b, "pull", fail)
    assert cli.main(["state", "pull"]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "error",
        "error_code": code,
    }


def workflow(path=None):
    path = path or Path(__file__).parents[1] / ".github/workflows/accumulate.yml"
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def test_workflow_reads_non_ascii_as_utf8(tmp_path):
    path = tmp_path / "workflow.yml"
    path.write_text('name: "각"\n', encoding="utf-8")
    assert workflow(path)["name"] == "각"


def test_workflow_identity_guard_precedes_secret_steps():
    steps = workflow()["jobs"]["collect"]["steps"]
    guard = steps[0]
    assert guard["env"] == {
        "WORKFLOW_REF": "${{ github.workflow_ref }}",
        "EXPECTED_WORKFLOW_REF": "${{ github.repository }}/.github/workflows/accumulate.yml@refs/heads/main",
    }
    assert guard["working-directory"] == "${{ github.workspace }}"
    assert guard["run"] == 'test "$WORKFLOW_REF" = "$EXPECTED_WORKFLOW_REF"'
    assert "secrets." not in json.dumps(guard)
    assert next(i for i, step in enumerate(steps) if "secrets." in json.dumps(step)) > 0
    docs = (Path(__file__).parents[1] / "docs/UNATTENDED.md").read_text(
        encoding="utf-8"
    )
    assert "[ ] `collector` permits deployments from main only" in docs
    assert "main protection is enabled" in docs


@pytest.mark.parametrize(
    "pin",
    [
        "a" * 40,
        "A" * 40,
        "a" * 39,
        "a" * 41,
        "a" * 40 + "\nevil=value",
        "main",
        None,
        42,
    ],
)
def test_workflow_validates_pins_before_any_output(tmp_path, pin):
    script = next(
        step["run"]
        for step in workflow()["jobs"]["collect"]["steps"]
        if step.get("id") == "pins"
    )
    # Execute the exact Python body, without a shell or any network.
    code = script.split("<<'PY'\n", 1)[1].rsplit("\nPY", 1)[0]
    (tmp_path / "tools").mkdir()
    (tmp_path / "tools/collector-pins.json").write_text(
        json.dumps({"kapa_knowledge": "b" * 40, "kapa_skills": pin})
    )
    output = tmp_path / "output"
    output.write_text("existing=output\n")
    result = subprocess.run(
        [sys.executable, "-I", "-c", code],
        cwd=tmp_path,
        env={**os.environ, "GITHUB_OUTPUT": str(output)},
        capture_output=True,
    )
    if pin == "a" * 40:
        assert result.returncode == 0
        assert (
            output.read_text(encoding="utf-8")
            == "existing=output\nkapa_knowledge="
            + "b" * 40
            + "\nkapa_skills="
            + pin
            + "\n"
        )
    else:
        assert result.returncode != 0
        assert output.read_text(encoding="utf-8") == "existing=output\n"


def register_history(settings, api, rid, *, producer=None, sharded=False):
    """Real hash-bound v2 manifests with fixture parquet, no remote service."""
    original = p._read_manifest(settings.active_manifest)
    manifest = copy.deepcopy(original)
    manifest["release_id"] = rid
    if producer:
        manifest["release_kind"] = "bootstrap"
    manifest["hugging_face_revisions"] = []
    manifest.pop("staging_revision", None)
    card = ("Historical fixture " + rid).encode()
    manifest["files"] = [{"path": "README.md", "sha256": b.digest(card), "rows": 0}]
    payloads = {"README.md": card}
    for part in manifest["selected_partitions"]:
        part["producer_release_id"] = producer or rid
        part["origin_digest"] = manifest_digest(original) if producer else None
        if not producer:
            part["observation_id"] = part["observation_id"].replace("A-", rid + "-", 1)
            part["run_id"] = part["run_id"].replace("A-", rid + "-", 1)
        for entry in part["files"]:
            payload = (settings.snapshots_dir / "A" / entry["path"]).read_bytes()
            if not producer:
                entry["path"] = entry["path"].replace(
                    "observations/A-", "observations/" + rid + "-", 1
                )
            payloads[entry["path"]] = payload
    manifest["coverage_shards"] = []
    if sharded:
        shard = {
            "schema_version": "kapa-runtime-coverage/1",
            "selected_partitions": manifest["selected_partitions"],
            "coverage": manifest["coverage"],
            "license": "SPDX-License-Identifier: GPL-3.0-only",
        }
        payload = b.encoded(shard)
        name = "manifests/coverage/" + b.digest(payload) + ".json"
        payloads[name] = payload
        entries = len(shard["selected_partitions"]) + sum(
            len(v) for v in shard["coverage"].values() if isinstance(v, list)
        )
        manifest["coverage_shards"] = [
            {"path": name, "sha256": b.digest(payload), "entries": entries}
        ]
        manifest["selected_partitions"] = []
        manifest["coverage"] = coverage_for_partitions([], [])
    result = api.create_commit(
        "owner/data",
        operations=[
            CommitOperationAdd(path_in_repo=name, path_or_fileobj=payload)
            for name, payload in payloads.items()
        ],
    )
    manifest["hugging_face_revisions"] = [
        {"repo_id": "owner/data", "commit_sha": result.oid}
    ]
    dump_manifest(manifest, settings.manifests_dir / (rid + ".json"))
    evidence = [
        {
            "state": "published",
            "at": "2020-01-01T00:00:00+00:00",
            "evidence": {
                "commit_reread": True,
                "published_manifest_sha256": manifest_digest(manifest),
            },
        }
    ]
    with StateStore(settings.state_db) as store:
        store._connection.execute(
            "INSERT INTO releases VALUES (?,?,?,?)",
            (rid, "active", json.dumps(evidence), NOW.isoformat()),
        )
    return manifest


@pytest.mark.parametrize("current_producer", ["A", None])
def test_restore_only_needed_snapshots_and_historical_shards(
    publication, monkeypatch, current_producer
):
    settings, api = publication
    # A is needed either via C's shard or only by the built B selection.
    current = register_history(
        settings, api, "C", producer=current_producer, sharded=True
    )
    previous = register_history(settings, api, "previous", sharded=True)
    old = register_history(settings, api, "old", sharded=True)
    register_history(settings, api, "obsolete")
    dump_manifest(current, settings.active_manifest)
    dump_manifest(previous, settings.active_manifest.with_name("previous.json"))
    api.create_repo("owner/state", private=True)
    settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
    monkeypatch.setattr(
        b,
        "_writer",
        lambda *a: _HubWriter(
            api,
            "owner",
            "state",
            role="state",
            secret_values=lambda: [Secret("TESTKEY-not-real")],
        ),
    )
    b.push(settings, initial=True, api=api)
    api.downloads.clear()
    restored = copy_settings(settings, "restore-selective")
    b.pull(restored, api=api)
    for rid in ("A", "B", "C", "previous"):
        p._verify_local(
            restored.snapshots_dir / rid,
            p._read_manifest(restored.manifests_dir / (rid + ".json")),
        )
        assert not (restored.cache_dir / rid).exists()
    assert not (restored.snapshots_dir / "obsolete").exists()
    old_paths = {
        path.relative_to(restored.snapshots_dir / "old").as_posix()
        for path in (restored.snapshots_dir / "old").rglob("*")
        if path.is_file()
    }
    assert old_paths == {ref["path"] for ref in old["coverage_shards"]}
    assert not (restored.cache_dir / "old").exists()
    old_revision = old["hugging_face_revisions"][0]["commit_sha"]
    assert {
        name
        for repo, revision, name in api.downloads
        if repo == "owner/data" and revision == old_revision
    } == old_paths
    # This is the publication/activation path that needs historical shards but
    # does not need historical full snapshots. No missing-shard regression.
    with StateStore(restored.state_db) as store:
        owners, active = p._retained_owners(restored, store, "owner/data")
    assert active == "C"
    assert any(name.startswith("data/observations/old-") for name in owners)


@pytest.mark.parametrize(
    "tamper", ["published_manifest", "frozen_manifest", "published_bytes"]
)
def test_restore_verification_is_not_weakened(publication, monkeypatch, tamper):
    settings, api = publication
    api.create_repo("owner/state", private=True)
    settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
    monkeypatch.setattr(
        b,
        "_writer",
        lambda *a: _HubWriter(
            api,
            "owner",
            "state",
            role="state",
            secret_values=lambda: [Secret("TESTKEY-not-real")],
        ),
    )
    if tamper.endswith("manifest"):
        path = settings.manifests_dir / (
            "A.json" if tamper == "published_manifest" else "B.json"
        )
        manifest = p._read_manifest(path)
        manifest["quality"]["test_tampered"] = True
        dump_manifest(manifest, path)
    else:
        manifest = p._read_manifest(settings.active_manifest)
        revision = manifest["hugging_face_revisions"][0]["commit_sha"]
        api.history[("owner/data", revision)]["README.md"] = b"corrupt"
    b.push(settings, initial=True, api=api)
    restored = copy_settings(settings, "restore-rejected")
    with pytest.raises(ValueError) as error:
        b.pull(restored, api=api)
    if tamper == "frozen_manifest":
        assert isinstance(error.value, p.PipelineError)
        assert error.value.error_code == "frozen_manifest_changed"
    assert not restored.state_db.exists()
    assert not (restored.data_root / b.RECEIPT).exists()


@pytest.fixture
def saved_v2_final_journal(publication, monkeypatch):
    from kapa_runtime.releases import batch

    settings, api = publication
    save = batch._save

    def interrupt(store, job, journal):
        save(store, job, journal)
        if "final_manifest" in journal:
            raise KeyboardInterrupt

    with monkeypatch.context() as fault:
        fault.setattr(batch, "_save", interrupt)
        with pytest.raises(KeyboardInterrupt):
            batch.publish_batch(settings, job_id="B", api=api)
    with StateStore(settings.state_db) as store:
        journal = batch._load(store, "B")
    return settings, api, journal


@pytest.mark.parametrize("cold", [False, True], ids=["warm", "cold"])
def test_v2_final_journal_checkpoint_installs_exact_local_envelope(
    saved_v2_final_journal, monkeypatch, cold
):
    from kapa_runtime.releases import batch
    from kapa_runtime.releases.manifest import dumps_manifest
    from test_batch_publish import forbid_hub_writes

    settings, api, journal = saved_v2_final_journal
    if cold:
        api.create_repo("owner/state", private=True)
        settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
        monkeypatch.setattr(
            b,
            "_writer",
            lambda *args: _HubWriter(
                api,
                "owner",
                "state",
                role="state",
                secret_values=lambda: [Secret("TESTKEY-not-real")],
            ),
        )
        b.push(settings, initial=True, api=api)
        settings = copy_settings(settings, "before-final-install")
        b.pull(settings, api=api)
    forbid_hub_writes(api, monkeypatch)
    path = settings.manifests_dir / "B.json"
    candidate = settings.snapshots_dir / "B/manifests/release.json"
    frozen = dumps_manifest(journal["manifest"]).encode()
    assert path.read_bytes() == frozen
    assert not candidate.exists()
    # Neither local install is allowed before both pinned inventories pass.
    stage = journal["staging"]
    tree = api.history[stage["repo"], stage["sha"]]
    with monkeypatch.context() as fault:
        fault.setitem(tree, "README.md", b"corrupt")
        with pytest.raises(p.PipelineError, match="^v2_final_inventory_unverified$"):
            batch.publish_batch(settings, job_id="B", api=api)
    assert path.read_bytes() == frozen and not candidate.exists()
    assert batch.publish_batch(settings, job_id="B", api=api) == dict(
        state="published", release_id="B", commit_sha=journal["public"]["sha"]
    )
    assert path.read_bytes() == dumps_manifest(journal["final_manifest"]).encode()
    assert candidate.read_bytes() == frozen
    with StateStore(settings.state_db) as store:
        assert (
            store.get_release("B")["state"] == "published"
            and batch._load(store, "B") is None
        )


@pytest.mark.parametrize(
    "status,reason",
    [(429, "hub_rate_limited"), (503, "hub_server"), (None, "hub_network")],
)
def test_final_head_read_reports_transient_without_install(
    saved_v2_final_journal, monkeypatch, capsys, status, reason
):
    from functools import partial
    from importlib import import_module
    import httpx
    from kapa_runtime.releases import batch
    from test_batch_publish import forbid_hub_writes

    settings, api, journal = saved_v2_final_journal
    verify, info = _HubWriter.verify, api.repo_info
    verified, last_reads = [], []

    def track(writer, sha, *args, **kwargs):
        report = verify(writer, sha, *args, **kwargs)
        assert report.passed
        verified.append((writer.repo_id, sha))
        return report

    def fail_last(repo, **kwargs):
        if len(verified) == 2:
            last_reads.append(repo)
            if repo == journal["public"]["repo"] and last_reads.count(repo) == 1:
                if status is None:
                    raise httpx.ConnectTimeout("private upstream diagnostic")
                request = httpx.Request("GET", "https://example.invalid")
                raise httpx.HTTPStatusError(
                    "private upstream diagnostic",
                    request=request,
                    response=httpx.Response(status, request=request),
                )
        return info(repo, **kwargs)

    with StateStore(settings.state_db) as store:
        ledger = list(store._connection.iterdump())
    path = settings.manifests_dir / "B.json"
    before = path.read_bytes()
    forbid_hub_writes(api, monkeypatch)
    monkeypatch.setattr(
        import_module("kapa_runtime.releases.activate"),
        "_atomic_write",
        lambda *args: pytest.fail("attempted local install after failed HEAD read"),
    )
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *args: settings)
    monkeypatch.setattr(batch, "publish_batch", partial(batch.publish_batch, api=api))
    monkeypatch.setattr(_HubWriter, "verify", track)
    monkeypatch.setattr(api, "repo_info", fail_last)
    assert cli.main(["publish-batch", "--job-id", "B"]) == 1
    assert json.loads(capsys.readouterr().out) == dict(
        status="error", error_code="publish_error", reason=reason
    )
    assert verified == [
        (journal[k]["repo"], journal[k]["sha"]) for k in ("staging", "public")
    ]
    assert last_reads == [
        repo for repo, _ in verified
    ]  # One request each; no automatic retry.
    assert (
        path.read_bytes() == before
        and not (settings.snapshots_dir / "B/manifests/release.json").exists()
    )
    with StateStore(settings.state_db) as store:
        assert list(store._connection.iterdump()) == ledger


@pytest.fixture
def interrupted_v2_final(publication, monkeypatch):
    from kapa_runtime.releases.batch import publish_batch

    settings, api = publication
    transition = StateStore.transition_release

    def interrupt(store, rid, state, evidence):
        if rid == "B" and state == "published":
            raise KeyboardInterrupt
        return transition(store, rid, state, evidence)

    with monkeypatch.context() as fault:
        fault.setattr(StateStore, "transition_release", interrupt)
        with pytest.raises(KeyboardInterrupt):
            publish_batch(settings, job_id="B", api=api)
    api.create_repo("owner/state", private=True)
    settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
    monkeypatch.setattr(
        b,
        "_writer",
        lambda *a: _HubWriter(
            api,
            "owner",
            "state",
            role="state",
            secret_values=lambda: [Secret("TESTKEY-not-real")],
        ),
    )
    return settings, api


@pytest.mark.parametrize("tamper", [None, "manifest", "final_manifest", "kind"])
def test_cold_resume_v2_final_envelope_before_published(
    interrupted_v2_final, monkeypatch, tamper
):
    from kapa_runtime.releases.batch import _load, _save, publish_batch
    from test_batch_publish import forbid_hub_writes

    settings, api = interrupted_v2_final
    with StateStore(settings.state_db) as store:
        journal = _load(store, "B")
        assert journal["final_manifest"] == p._read_manifest(
            settings.manifests_dir / "B.json"
        )
        assert store.get_release("B")["state"] == "uploaded-candidate"
        if tamper:
            if tamper == "kind":
                journal["kind"] = "layout-s"
            else:
                journal[tamper]["quality"]["test_tampered"] = True
            _save(
                store, "B", journal
            )  # Valid journal/spool hashes, inconsistent contents.

    b.push(settings, initial=True, api=api)
    forbid_hub_writes(api, monkeypatch)
    restored = copy_settings(settings, "restore-v2-final")
    count = len(api.commits)
    if tamper:
        with pytest.raises(p.PipelineError, match="^frozen_manifest_changed$"):
            b.pull(restored, api=api)
        assert not restored.state_db.exists()
        assert not (restored.data_root / b.RECEIPT).exists()
    else:
        b.pull(restored, api=api)
        from importlib import import_module

        monkeypatch.setattr(
            import_module("kapa_runtime.releases.activate"),
            "_atomic_write",
            lambda *args: pytest.fail("finalization rewrote a manifest"),
        )
        result = publish_batch(restored, job_id="B", api=api)
        assert result == dict(
            state="published", release_id="B", commit_sha=journal["public"]["sha"]
        )
        p._verify_local(restored.snapshots_dir / "B", journal["final_manifest"])
    assert len(api.commits) == count


@pytest.mark.parametrize("phase", ["staging", "public"])
@pytest.mark.parametrize("head", ["identical_tree", "cas_parent"])
def test_v2_final_never_adopts_or_recommits(
    interrupted_v2_final, monkeypatch, phase, head
):
    from kapa_runtime.releases.batch import _load, _save, publish_batch
    from test_batch_publish import forbid_hub_writes

    settings, api = interrupted_v2_final
    b.push(settings, initial=True, api=api)
    restored = copy_settings(settings, "final-pins")
    b.pull(restored, api=api)
    with StateStore(restored.state_db) as store:
        journal = _load(store, "B")
        entry = journal[phase]
        repo = entry["repo"]
    if head == "identical_tree":
        api.create_commit(repo, operations=[])
    else:
        api.repos[repo].update(
            sha=entry["parent"], files=dict(api.history[repo, entry["parent"]])
        )
    forbid_hub_writes(api, monkeypatch)
    path = restored.manifests_dir / "B.json"
    local_root = restored.snapshots_dir / "B/manifests/release.json"
    original = (
        path.read_bytes(),
        local_root.read_bytes(),
        restored.active_manifest.read_bytes(),
    )
    # With or without a recorded receipt, neither moved head may be adopted.
    for missing in (False, True):
        with StateStore(restored.state_db) as store:
            if missing:
                del entry["sha"]
                assert entry["attempted"]
                _save(store, "B", journal)
            before = list(store._connection.iterdump())
        if missing:
            with pytest.raises(p.PipelineError, match="^v2_final_receipt_mismatch$"):
                publish_batch(restored, job_id="B", api=api)
        else:
            from kapa_runtime.releases.hf import PublishError

            with pytest.raises(PublishError) as error:
                publish_batch(restored, job_id="B", api=api)
            assert error.value.reason == "layout_s_foreign_head"
        with StateStore(restored.state_db) as store:
            assert list(store._connection.iterdump()) == before
        assert (
            path.read_bytes(),
            local_root.read_bytes(),
            restored.active_manifest.read_bytes(),
        ) == original


@pytest.mark.parametrize(
    "damage,code",
    [
        ("missing_staging", "publication_target_unavailable"),
        ("renamed_staging", "publication_target_changed"),
        ("bad_staging_bytes", "v2_final_inventory_unverified"),
        ("bad_public_bytes", "v2_final_inventory_unverified"),
    ],
)
def test_cold_v2_final_requires_both_original_targets(
    interrupted_v2_final, monkeypatch, damage, code
):
    from kapa_runtime.releases.batch import publish_batch
    from test_batch_publish import forbid_hub_writes

    settings, api = interrupted_v2_final
    b.push(settings, initial=True, api=api)
    restored = copy_settings(settings, "final-targets")
    b.pull(restored, api=api)
    if damage == "missing_staging":
        del api.repos["owner/data-staging"]
    elif damage == "renamed_staging":
        restored = replace(restored, hf_staging_names={"market": "other-staging"})
    else:
        repo = "owner/data" if damage == "bad_public_bytes" else "owner/data-staging"
        api.history[repo, api.repos[repo]["sha"]]["README.md"] = b"different bytes"
    forbid_hub_writes(api, monkeypatch)
    with StateStore(restored.state_db) as store:
        before = list(store._connection.iterdump())
    with pytest.raises(p.PipelineError, match="^" + code + "$"):
        publish_batch(restored, job_id="B", api=api)
    with StateStore(restored.state_db) as store:
        assert list(store._connection.iterdump()) == before


def test_cold_pull_rejects_v2_final_without_receipt(interrupted_v2_final, monkeypatch):
    from kapa_runtime.releases.batch import _load, _save
    from test_batch_publish import forbid_hub_writes

    settings, api = interrupted_v2_final
    with StateStore(settings.state_db) as store:
        journal = _load(store, "B")
        del journal["public"]["sha"]
        _save(store, "B", journal)
    b.push(settings, initial=True, api=api)
    forbid_hub_writes(api, monkeypatch)
    restored = copy_settings(settings, "missing-final-pin")
    with pytest.raises(p.PipelineError, match="^v2_final_receipt_mismatch$"):
        b.pull(restored, api=api)
    assert not restored.state_db.exists()
    assert not (restored.manifests_dir / "B.json").exists()


def test_restore_published_job_awaiting_activation(publication, monkeypatch):
    from kapa_runtime.releases.batch import publish_batch

    settings, api = publication
    assert publish_batch(settings, job_id="B", api=api)["state"] == "published"
    api.create_repo("owner/state", private=True)
    settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
    monkeypatch.setattr(
        b,
        "_writer",
        lambda *a: _HubWriter(
            api,
            "owner",
            "state",
            role="state",
            secret_values=lambda: [Secret("TESTKEY-not-real")],
        ),
    )
    b.push(settings, initial=True, api=api)
    restored = copy_settings(settings, "restore-awaiting-activation")
    b.pull(restored, api=api)
    for rid in ("A", "B"):
        p._verify_local(
            restored.snapshots_dir / rid,
            p._read_manifest(restored.manifests_dir / (rid + ".json")),
        )
        assert not (restored.cache_dir / rid).exists()
    assert publish_batch(restored, job_id="B", api=api)["state"] == "published"
