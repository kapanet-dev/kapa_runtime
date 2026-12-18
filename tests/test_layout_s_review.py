# SPDX-License-Identifier: AGPL-3.0-only
import copy
import json

import pytest

from kapa_runtime import accumulation as a
from kapa_runtime.releases.batch import _load
from kapa_runtime.releases.hf import PublishError, VerificationReport
from kapa_runtime.releases.migrate_s import migrate_layout_s, assert_legacy_equivalence
from kapa_runtime.releases.retire_s import retire_layout_s_migration
from kapa_runtime.storage.state import StateStore
from test_layout_s import migration as _migration_fixture, setup as _setup_fixture

migration = _migration_fixture
setup = _setup_fixture


@pytest.mark.parametrize("phase", ["staging", "public"])
@pytest.mark.parametrize("fault", ["raise", "report", "download", "head"])
def test_post_cleanup_transient_rolls_forward(migration, monkeypatch, phase, fault):
    from kapa_runtime.releases import hf

    settings, api = migration
    repo = "owner/data-staging" if phase == "staging" else "owner/data"
    fired = []

    def cleaned():
        return len(api.commits) > 2 and not any(
            n.startswith("data/observations/") for n in api.repos[repo]["files"]
        )

    original_verify = hf._HubWriter.verify

    def verify(self, sha, manifest, *args, **kwargs):
        if (
            self.repo_id == repo
            and sha == api.repos[repo]["sha"]
            and cleaned()
            and not fired
            and fault in ("raise", "report")
        ):
            fired.append(1)
            if fault == "raise":
                raise PublishError("transient", reason="hub_network")
            return VerificationReport("", (), (), ("file_verification_failed",))
        return original_verify(self, sha, manifest, *args, **kwargs)

    monkeypatch.setattr(hf._HubWriter, "verify", verify)
    original_download = api.hf_hub_download

    def download(repo_id, *args, **kwargs):
        if repo_id == repo and cleaned() and not fired and fault == "download":
            fired.append(1)
            raise PublishError("transient", reason="hub_network")
        return original_download(repo_id, *args, **kwargs)

    api.hf_hub_download = download
    original_info = api.repo_info

    def info(repo_id, **kwargs):
        if repo_id == repo and cleaned() and not fired and fault == "head":
            fired.append(1)
            raise PublishError("transient", reason="hub_rate_limited")
        return original_info(repo_id, **kwargs)

    api.repo_info = info
    try:
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    except PublishError:
        pass
    assert fired
    assert cleaned()
    with StateStore(settings.state_db) as store:
        journal = _load(store, "to-s")
        if journal is not None:
            assert not journal.get("rollback_requested")
            assert (
                store._connection.execute(
                    "SELECT state FROM collection_jobs WHERE job_id='to-s'"
                ).fetchone()[0]
                == "built"
            )
            assert not store.pending_promotions()
    tags = dict(api.tags)
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert len(api.commits) == 6 and api.tags == tags


def corrupt_public_cleanup(api):
    original = api.create_commit

    def corrupt(repo, **kwargs):
        result = original(repo, **kwargs)
        if repo == "owner/data" and not any(
            n.startswith("data/observations/") for n in api.repos[repo]["files"]
        ):
            files = api.history[(repo, result.oid)]
            name = next(
                (n for n in files if n.startswith("manifests/selection/")), None
            )
            if name:
                files[name] = b"corrupt"
                api.repos[repo]["files"][name] = b"corrupt"
                api.create_commit = original
        return result

    api.create_commit = corrupt


def corrupt_stage_overlap(api):
    original = api.create_commit

    def first(repo, **kwargs):
        result = original(repo, **kwargs)
        if repo.endswith("-staging"):
            files = api.repos[repo]["files"]
            name = next(n for n in files if n.startswith("manifests/selection/"))
            files[name] = api.history[(repo, result.oid)][name] = b"corrupt"
            api.create_commit = original
        return result

    api.create_commit = first


def test_retire_verified_rollback_then_new_id_reuses_same_original_tags(
    migration, monkeypatch
):
    from kapa_runtime.releases import s_recovery

    monkeypatch.setattr(s_recovery, "FORWARD_REPAIR_LIMIT", 0)
    settings, api = migration
    corrupt_stage_overlap(api)
    with pytest.raises(a.p.PipelineError, match="layout_s_integrity_failure_restored"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    tags = dict(api.tags)
    assert retire_layout_s_migration(settings, release_id="to-s", api=api)["dry_run"]
    assert (
        retire_layout_s_migration(settings, release_id="to-s", apply=True, api=api)[
            "state"
        ]
        == "retired"
    )
    with StateStore(settings.state_db) as store:
        assert _load(store, "to-s") is None
        assert (
            store._connection.execute(
                "SELECT count(*) FROM layout_s_retired_jobs"
            ).fetchone()[0]
            == 1
        )
    assert (
        migrate_layout_s(settings, release_id="to-s-2", apply=True, api=api)["state"]
        == "published"
    )
    assert api.tags == tags


@pytest.mark.parametrize(
    "flags,apply", [([], False), (["--dry-run"], False), (["--apply"], True)]
)
def test_retire_cli_requires_explicit_apply(setup, monkeypatch, capsys, flags, apply):
    from kapa_runtime import cli
    from kapa_runtime.releases import retire_s

    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *args: setup)
    calls = []
    monkeypatch.setattr(
        retire_s,
        "retire_layout_s_migration",
        lambda settings, **kwargs: (calls.append(kwargs) or {"state": "planned"}),
    )
    assert cli.main(["retire-layout-s-migration", "--release-id", "to-s", *flags]) == 0
    assert calls[0]["apply"] is apply
    assert json.loads(capsys.readouterr().out)["state"] == "planned"


def test_retire_refuses_changed_original_tag(migration, monkeypatch):
    from kapa_runtime.releases import s_recovery

    monkeypatch.setattr(s_recovery, "FORWARD_REPAIR_LIMIT", 0)
    settings, api = migration
    corrupt_stage_overlap(api)
    with pytest.raises(a.p.PipelineError):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    api.tags[("owner/data", "v2-final")] = "f" * 40
    with pytest.raises(a.p.PipelineError, match="layout_s_tag_conflict"):
        retire_layout_s_migration(settings, release_id="to-s", apply=True, api=api)


def test_preview_runs_folder_descendant_authorization(migration, monkeypatch):
    from kapa_runtime.releases import publish_s

    settings, api = migration
    original = publish_s._folders
    calls = []

    def wrong(names):
        calls.append(1)
        values = original(names)
        return (
            values
            if len(calls) == 1
            else {prefix: descendants[:-1] for prefix, descendants in values.items()}
        )

    monkeypatch.setattr(publish_s, "_folders", wrong)
    with pytest.raises(PublishError, match="Folder retirement inventory mismatch"):
        migrate_layout_s(settings, release_id="to-s", api=api)
    assert len(api.commits) == 2 and not api.tags


def test_preview_keeps_destination_legacy_overlaps_separate(
    migration, monkeypatch, tmp_path
):
    from kapa_runtime.releases import publish_s, migrate_s
    from huggingface_hub import CommitOperationAdd

    settings, api = migration
    with StateStore(settings.state_db) as store:
        store._connection.execute(
            "CREATE TABLE batch_publications (job_id TEXT PRIMARY KEY,data TEXT,digest TEXT)"
        )
        parent = a.p._read_manifest(settings.active_manifest)
        manifest = migrate_s.prepare(
            settings, store, parent, tmp_path / "candidate", release_id="to-s", api=api
        )
        # A pure delta-planner fixture supplies an already ownership-verified
        # asymmetric control baseline; no origin/ownership rule is bypassed in IO.
        old_baselines = {}
        for phase, repo in [
            ("staging", "owner/data-staging"),
            ("public", "owner/data"),
        ]:
            name = f"schemas/{phase}-only.json"
            api.create_commit(
                repo,
                operations=[
                    CommitOperationAdd(path_in_repo=name, path_or_fileobj=b"{}")
                ],
            )
            old_baselines[phase] = dict(api.repos[repo]["files"])

        def baseline(settings, store, writer, *, source_spool=None):
            phase = "staging" if writer.expected_private else "public"
            body = old_baselines[phase]
            return body, api.repos[writer.repo_id]["sha"], []

        monkeypatch.setattr(publish_s, "_baseline", baseline)
        captured = []
        from kapa_runtime.releases.hf import _HubWriter

        delta = _HubWriter._delta_plan

        def plan(self, payloads, *args, **kwargs):
            captured.append((self.repo_id, set(payloads), kwargs.get("preview_tree")))
            return delta(self, payloads, *args, **kwargs)

        monkeypatch.setattr(_HubWriter, "_delta_plan", plan)
        result = publish_s.publish_s(
            settings,
            store,
            job_id="to-s",
            manifest=manifest,
            root=tmp_path / "candidate",
            dry_run=True,
            api=api,
            migration=True,
        )
        assert result["public"]["cleanup"]["ops"] == 2
        for repo, paths, preview in captured:
            other = "public" if repo.endswith("-staging") else "staging"
            assert f"schemas/{other}-only.json" not in paths
            if preview is not None:
                assert f"schemas/{other}-only.json" not in preview


def test_active_and_release_s_queries_verify_only_needed_files(migration):
    from test_layout_s_scale import install

    settings, api = migration
    install(settings, api, "A", [11110])
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)
    manifest = a.p._read_manifest(settings.active_manifest)
    rent = next(ref for ref in manifest["current_files"] if "/rent/" in ref["path"])
    (settings.snapshots_dir / "to-s" / rent["path"]).write_bytes(b"unrelated tamper")
    for release in (None, "to-s"):
        result = a.p.query(
            settings, release_id=release, filters={"transaction_type": "sale"}
        )
        assert result["total"] == 1
        assert result["verification"]["scope"] == "query-current-files-pre-post"
        assert result["verification"]["files_checked"] == 1
        with pytest.raises(ValueError):
            a.p.query(
                settings, release_id=release, filters={"transaction_type": "rent"}
            )
    from kapa_runtime.storage.active import coverage_active

    coverage = coverage_active(settings)[1]
    assert coverage["verification"]["scope"] == "selection-metadata-pre-post"
    assert coverage["verification"]["rows_verified"] is False


def test_batch_missing_selected_observation_is_value_free(migration, monkeypatch):
    from kapa_runtime.releases import batch
    from test_accumulation import client, NOW

    settings, api = migration
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)
    with client() as http:
        assert (
            a.collect_batch(settings, job_id="day", client=http, clock=lambda: NOW)[
                "state"
            ]
            == "validated"
        )
    original = batch.resolve_snapshot

    def missing(manifest, loader):
        result = original(manifest, loader)
        return {**result, "selected_partitions": []}

    monkeypatch.setattr(batch, "resolve_snapshot", missing)
    with pytest.raises(a.p.PipelineError) as error:
        batch.publish_batch(settings, job_id="day", dry_run=True, api=api)
    assert error.value.error_code == "layout_s_batch_observation_missing"


@pytest.mark.parametrize(
    "kind", ["declared", "observed", "zero", "not_collected", "previous", "time"]
)
def test_independent_migration_equivalence_checks(kind):
    from test_manifest_v2 import root

    legacy = root()
    converted = copy.deepcopy(legacy)
    bindings = {"A": "a" * 64}
    for p in converted["selected_partitions"]:
        p["origin_digest"] = bindings["A"]
    if kind in ("declared", "observed", "zero", "not_collected"):
        converted["coverage"][kind] = (
            [] if converted["coverage"][kind] else [legacy["selected_partitions"][0]]
        )
    elif kind == "previous":
        converted["selected_partitions"][0]["previous_observation"] = {
            "observation_id": "forged"
        }
    else:
        converted["selected_partitions"][0]["fetched_at"] = "2000-01-01T00:00:00+00:00"
    with pytest.raises(
        a.p.PipelineError, match="layout_s_(coverage|provenance)_equivalence_failed"
    ):
        assert_legacy_equivalence(legacy, converted, bindings)
