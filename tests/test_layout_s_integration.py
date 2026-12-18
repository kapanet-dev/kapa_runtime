# SPDX-License-Identifier: AGPL-3.0-only
from dataclasses import replace
import json
import subprocess
import sys

import pytest

from kapa_runtime import accumulation as a, state_bundle as b
from kapa_runtime.credentials import Secret
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.releases.manifest import dump_manifest, manifest_digest
from huggingface_hub import CommitOperationAdd
from kapa_runtime.storage.active import coverage_active, search_active
from kapa_runtime.storage.state import StateStore
from test_layout_s import migration as _migration_fixture, setup as _setup_fixture

migration = _migration_fixture
setup = _setup_fixture


def test_s_mcp_adapter_envelope_and_no_matching_coverage(migration, monkeypatch):
    # Exercise the real tool functions without requiring the optional transport SDK.
    # Existing official-SDK protocol tests retain their separate optional dependency.
    import importlib.util
    from pathlib import Path
    from types import ModuleType

    settings, api = migration
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)

    class Server:
        def __init__(self, *args, **kwargs):
            self.tools = {}

        def tool(self, **kwargs):
            def register(fn):
                self.tools[fn.__name__] = fn
                return fn

            return register

    sdk = ModuleType("mcp.server.mcpserver")
    sdk.MCPServer = Server
    types = ModuleType("mcp.types")
    types.ToolAnnotations = lambda **kwargs: kwargs
    monkeypatch.setitem(sys.modules, "mcp.server.mcpserver", sdk)
    monkeypatch.setitem(sys.modules, "mcp.types", types)
    path = Path(a.__file__).parent / "mcp" / "server.py"
    spec = importlib.util.spec_from_file_location(
        "kapa_runtime.mcp._s_adapter_test", path
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    server = module.create_server(settings)
    searched = server.tools["search_transactions"]({})
    assert searched["status"] == "no_data" and set(searched["data"]) == {
        "rows",
        "total",
    }
    assert searched["coverage"]["release"]["scope"] == "digest-bound-exact-sets"
    assert searched["verification"]["scope"] == "query-current-files-pre-post"
    covered = server.tools["get_data_coverage"]({"lawd_code": "99999"})
    assert covered["status"] == "no_data" and covered["data"]["total"] == 0
    assert covered["legal_verified"] is False


def test_migration_explicitly_retires_legacy_quality_metadata(migration):
    import hashlib

    settings, api = migration
    parent = a.p._read_manifest(settings.active_manifest)
    body = b'{"legal_verified":false}'
    name = "quality/summary.json"
    path = settings.snapshots_dir / "A" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    parent["files"].append(
        dict(path=name, sha256=hashlib.sha256(body).hexdigest(), rows=0)
    )
    parent["files"].sort(key=lambda f: f["path"])
    for repo in api.repos:
        api.create_commit(
            repo,
            operations=[CommitOperationAdd(path_in_repo=name, path_or_fileobj=body)],
        )
    parent["hugging_face_revisions"][0]["commit_sha"] = api.repos["owner/data"]["sha"]
    parent["staging_revision"]["commit_sha"] = api.repos["owner/data-staging"]["sha"]
    dump_manifest(parent, settings.active_manifest)
    dump_manifest(parent, settings.manifests_dir / "A.json")
    with StateStore(settings.state_db) as store:
        row = store.get_release("A")
        row["guard_evidence"][0]["evidence"]["published_manifest_sha256"] = (
            manifest_digest(parent)
        )
        store._connection.execute(
            "UPDATE releases SET guard_evidence=? WHERE release_id=?",
            (json.dumps(row["guard_evidence"]), "A"),
        )
    preview = migrate_layout_s(settings, release_id="to-s", api=api)
    assert (
        preview["public"]["cleanup"]["ops"] == 2
    )  # one folder + one explicit metadata file
    assert preview["retired_files"] == 3
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert all(name not in repo["files"] for repo in api.repos.values())


def test_s_cold_state_restore(migration, monkeypatch):
    settings, api = migration
    settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
    api.create_repo("owner/state", private=True)
    monkeypatch.setattr(
        b, "load_secret", lambda *args, **kwargs: Secret("TESTKEY-not-real")
    )
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kwargs: [Secret("TESTKEY-not-real")]
    )
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)
    assert b.push(settings, initial=True, api=api)["state"] == "saved"
    restored = replace(settings, data_root=settings.data_root.parent / "cold-s")
    assert b.pull(restored, api=api)["state"] == "restored"
    m, result = search_active(restored, {})
    assert m["schema_version"] == "kapa-runtime-release/3"
    assert result["total"] == 0
    assert coverage_active(restored)[1]["total"] == 2


def test_operator_review_frozen_snapshot_survives_cold_state_restore(
    migration, monkeypatch
):
    from kapa_runtime.releases import s_recovery
    from kapa_runtime.releases.hf import _HubWriter, PublishError, VerificationReport

    settings, api = migration
    settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
    api.create_repo("owner/state", private=True)
    monkeypatch.setattr(
        b, "load_secret", lambda *args, **kwargs: Secret("TESTKEY-not-real")
    )
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kwargs: [Secret("TESTKEY-not-real")]
    )
    original = _HubWriter.verify

    def fail_final(self, sha, manifest, *args, **kwargs):
        if manifest.get("release_id") == "to-s" and manifest.get("staging_revision"):
            return VerificationReport("", (), (), ("synthetic_final_verifier_failure",))
        return original(self, sha, manifest, *args, **kwargs)

    monkeypatch.setattr(_HubWriter, "verify", fail_final)
    for _ in range(2):
        with pytest.raises(PublishError):
            migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    with pytest.raises(a.p.PipelineError, match="^layout_s_operator_review_required$"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    monkeypatch.setattr(_HubWriter, "verify", original)
    assert b.push(settings, initial=True, api=api)["state"] == "saved"
    restored = replace(settings, data_root=settings.data_root.parent / "cold-review")
    assert b.pull(restored, api=api)["state"] == "restored"
    assert (restored.snapshots_dir / "to-s").is_dir()
    with StateStore(restored.state_db) as store:
        assert (
            store._connection.execute(
                "SELECT state FROM collection_jobs WHERE job_id='to-s'"
            ).fetchone()[0]
            == "operator-review"
        )
    with pytest.raises(a.p.PipelineError, match="^layout_s_operator_review_required$"):
        migrate_layout_s(restored, release_id="to-s", apply=True, api=api)
    s_recovery.resume_layout_s_review(restored, release_id="to-s", apply=True, api=api)
    assert (
        migrate_layout_s(restored, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )


def test_s_query_process_never_imports_credentials_or_hub(migration, tmp_path):
    settings, api = migration
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)
    code = """import sys
from pathlib import Path
from kapa_runtime.config import RuntimeSettings
from kapa_runtime.storage.active import search_active, coverage_active
settings = RuntimeSettings(Path(sys.argv[1]), Path(sys.argv[2]), required_repos=())
def audit(event, args):
    if event in {"socket.connect", "subprocess.Popen", "os.system"}:
        raise AssertionError("outside read-only boundary")
sys.addaudithook(audit)
assert search_active(settings, {})[1]['total'] == 0
assert coverage_active(settings)[1]['total'] == 2
assert not any(n == 'huggingface_hub' or n.startswith('huggingface_hub.') or
    n == 'kapa_runtime.credentials' or n.startswith('kapa_runtime.credentials.') for n in sys.modules)
"""
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-B",
            "-c",
            code,
            str(settings.workspace),
            str(settings.data_root),
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("cleanup", [False, True])
def test_integrity_stop_after_either_destination_attempts_cleanup(
    migration, monkeypatch, cleanup
):
    from kapa_runtime.releases import s_recovery

    monkeypatch.setattr(s_recovery, "FORWARD_REPAIR_LIMIT", 0)
    settings, api = migration
    baseline = {repo: dict(value["files"]) for repo, value in api.repos.items()}
    original = api.create_commit
    commits = 0

    def tamper(repo, **kwargs):
        nonlocal commits
        result = original(repo, **kwargs)
        if repo == "owner/data":
            commits += 1
            if commits == (2 if cleanup else 1):
                files = api.history[(repo, result.oid)]
                name = next(n for n in files if n.startswith("manifests/selection/"))
                files[name] = b"invalid"
                api.repos[repo]["files"][name] = b"invalid"
        return result

    api.create_commit = tamper
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    for repo in api.repos:
        assert api.repos[repo]["files"] != baseline[repo]
    with StateStore(settings.state_db) as store:
        assert not store.pending_promotions()
    assert (
        json.loads(settings.active_manifest.read_text(encoding="utf-8"))["release_id"]
        == "A"
    )


def test_new_withdrawal_blocks_routine_s_publication(migration):
    settings, api = migration
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)
    with StateStore(settings.state_db) as store:
        row = store.get_release("A")
        row["guard_evidence"].append(
            {
                "state": "active",
                "at": "2026-11-15T00:00:00+00:00",
                "evidence": {
                    "reason": "observation_withdrawn",
                    "observation_id": "A-11110-rent",
                },
            }
        )
        store._connection.execute(
            "UPDATE releases SET guard_evidence=? WHERE release_id=?",
            (json.dumps(row["guard_evidence"]), "A"),
        )
    # The maintenance rewrite is deliberately not exposed through an ordinary publish command.
    from kapa_runtime.releases.publish_s import publish_s

    m = a.p._read_manifest(settings.manifests_dir / "to-s.json")
    with (
        StateStore(settings.state_db) as store,
        pytest.raises(a.p.PipelineError, match="maintenance_required"),
    ):
        publish_s(
            settings,
            store,
            job_id="to-s",
            manifest=m,
            root=settings.snapshots_dir / "to-s",
            dry_run=True,
            api=api,
            migration=True,
        )
