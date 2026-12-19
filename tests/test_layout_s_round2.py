# SPDX-License-Identifier: AGPL-3.0-only
from contextlib import contextmanager
import hashlib
import json
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from huggingface_hub import CommitOperationAdd, CommitOperationDelete

from kapa_runtime import accumulation as a
from kapa_runtime.credentials import Secret
from kapa_runtime.releases import hf, layout_s as s, s_recovery
from kapa_runtime.releases.batch import _load, _save, _commit
from kapa_runtime.releases.hf import (
    PublishError,
    InventoryMismatch,
    VerificationReport,
    _HubWriter,
)
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.releases.retire_s import retire_layout_s_migration
from kapa_runtime.releases.spool import Spool, inventory_digest
from kapa_runtime.storage.state import StateStore
from test_layout_s import (
    migration as _migration_fixture,
    setup as _setup_fixture,
    SApi,
    candidate,
)
from test_layout_s_review import corrupt_stage_overlap

migration = _migration_fixture
setup = _setup_fixture


def cleaned(api, repo):
    return not any(n.startswith("data/observations/") for n in api.repos[repo]["files"])


@pytest.mark.parametrize("phase", ["staging", "public"])
@pytest.mark.parametrize("fault", ["memory", "arrow", "scan"])
def test_matching_bytes_scan_fault_after_cleanup_is_resumable(
    migration, monkeypatch, phase, fault
):
    settings, api = migration
    monkeypatch.setattr(s, "MAX_OPS", 5)
    repo = "owner/data-staging" if phase == "staging" else "owner/data"
    state = {"verify": False, "scan": False, "armed": False}
    original = _HubWriter.verify

    def verify(self, sha, manifest, *args, **kwargs):
        if (
            self.repo_id == repo
            and len(api.commits) > 2
            and cleaned(api, repo)
            and not state["verify"]
        ):
            state.update(verify=True, armed=True)
            return VerificationReport("", (), (), ("file_verification_failed",))
        return original(self, sha, manifest, *args, **kwargs)

    monkeypatch.setattr(_HubWriter, "verify", verify)
    original_pf = hf.pq.ParquetFile

    def flaky(*args, **kwargs):
        if state["armed"] and not state["scan"]:
            state["scan"] = True
            if fault == "memory":
                raise MemoryError()
            if fault == "arrow":
                raise OSError("synthetic Arrow read fault")
            raise PublishError("synthetic scanner fault", reason="local_scan")
        return original_pf(*args, **kwargs)

    monkeypatch.setattr(hf.pq, "ParquetFile", flaky)
    with pytest.raises(PublishError):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert state["verify"] and state["scan"]
    assert cleaned(api, repo)
    with StateStore(settings.state_db) as store:
        journal = _load(store, "to-s")
        assert not journal.get("rollback_requested") and not journal.get(
            phase + "_repair"
        )
        assert not store.pending_promotions()
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert len(api.commits) == 6


@pytest.mark.parametrize("small_cap", [False, True])
def test_parent_read_failure_precedes_cleanup_and_never_restores(
    migration, monkeypatch, small_cap
):
    settings, api = migration
    if small_cap:
        monkeypatch.setattr(s, "MAX_OPS", 5)
    parent = api.repos["owner/data"]["sha"]
    original = _HubWriter._verify_inventory
    fired = []

    def fault(self, sha, payloads, cache):
        if self.repo_id == "owner/data" and sha == parent and not fired:
            fired.append(1)
            raise InventoryMismatch("confirmed parent mismatch", confirmed=True)
        return original(self, sha, payloads, cache)

    monkeypatch.setattr(_HubWriter, "_verify_inventory", fault)
    with pytest.raises(
        a.p.PipelineError, match="^layout_s_baseline_verification_failed$"
    ):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert len(api.commits) == 2 and not api.tags
    with StateStore(settings.state_db) as store:
        assert not _load(store, "to-s").get("rollback_requested")
        assert not store.pending_promotions()
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert len(api.commits) == 6


def simple_writer():
    api = SApi()
    api.create_repo("owner/private", private=True)
    body = {"README.md": b"frozen bytes"}
    api.create_commit(
        "owner/private",
        operations=[
            CommitOperationAdd(path_in_repo=n, path_or_fileobj=b)
            for n, b in body.items()
        ],
    )
    writer = _HubWriter(
        api,
        "owner",
        "private",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
    )
    return api, writer, body, api.repos["owner/private"]["sha"]


@pytest.mark.parametrize("different_size", [False, True])
def test_one_suspect_read_is_not_definitive(tmp_path, monkeypatch, different_size):
    api, writer, body, sha = simple_writer()
    original = writer._download
    fired = []

    def bad(*args, **kwargs):
        value = original(*args, **kwargs)
        if not fired:
            fired.append(1)
            return value + b"x" if different_size else bytes([value[0] ^ 1]) + value[1:]
        return value

    monkeypatch.setattr(writer, "_download", bad)
    with pytest.raises(PublishError) as error:
        writer._verify_inventory(sha, body, tmp_path)
    assert not isinstance(error.value, InventoryMismatch)
    assert error.value.reason == "layout_s_read_inconsistent"
    assert len(api.downloads) == 2
    writer._verify_inventory(sha, body, tmp_path)


def test_one_incomplete_inventory_read_is_not_definitive(tmp_path):
    api, writer, body, sha = simple_writer()
    original = api.list_repo_files
    calls = []

    def flaky(*args, **kwargs):
        calls.append(1)
        return [] if len(calls) == 1 else original(*args, **kwargs)

    api.list_repo_files = flaky
    with pytest.raises(PublishError) as error:
        writer._verify_inventory(sha, body, tmp_path)
    assert not isinstance(error.value, InventoryMismatch)
    assert error.value.reason == "layout_s_read_inconsistent" and len(calls) == 2


def test_same_wrong_bytes_and_inventory_need_two_independent_reads(tmp_path):
    api, writer, body, sha = simple_writer()
    api.history[(writer.repo_id, sha)]["README.md"] = b"broken bytes"
    with pytest.raises(InventoryMismatch) as error:
        writer._verify_inventory(sha, body, tmp_path)
    assert error.value.confirmed and len(api.downloads) == 2
    count = []
    original = api.list_repo_files

    def listed(*args, **kwargs):
        count.append(1)
        return original(*args, **kwargs)

    api.list_repo_files = listed
    with pytest.raises(InventoryMismatch) as error:
        writer._verify_inventory(sha, {}, tmp_path)
    assert error.value.confirmed and len(count) == 2


@pytest.mark.parametrize("phase", ["staging", "public"])
@pytest.mark.parametrize("kind", ["selection", "pack"])
def test_confirmed_own_s_corruption_repairs_forward_within_cap(
    migration, monkeypatch, phase, kind
):
    settings, api = migration
    monkeypatch.setattr(s, "MAX_OPS", 5)
    repo = "owner/data-staging" if phase == "staging" else "owner/data"
    original = api.create_commit
    fired = []

    def corrupt(repo_id, **kwargs):
        result = original(repo_id, **kwargs)
        if repo_id == repo and cleaned(api, repo) and not fired:
            prefix = "manifests/selection/" if kind == "selection" else "data/releases/"
            name = next(
                (n for n in api.repos[repo]["files"] if n.startswith(prefix)), None
            )
            if name:
                fired.append(name)
                api.history[(repo, result.oid)][name] = b"corrupt"
                api.repos[repo]["files"][name] = b"corrupt"
        return result

    api.create_commit = corrupt
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert fired and len(api.commits) == 7
    assert all(cleaned(api, r) for r in api.repos)
    assert all(len(ops) <= 5 for _, ops in api.operations)
    with StateStore(settings.state_db) as store:
        assert not store.pending_promotions() and _load(store, "to-s") is None


def test_forward_repair_reuses_complete_legacy_folder_authority(migration, monkeypatch):
    settings, api = migration
    monkeypatch.setattr(s, "MAX_OPS", 5)
    original = api.create_commit
    skipped = []

    def missed_delete(repo, **kwargs):
        operations = list(kwargs["operations"])
        if (
            repo == "owner/data"
            and not skipped
            and any(
                isinstance(op, CommitOperationDelete) and op.is_folder
                for op in operations
            )
        ):
            skipped.append(1)
            kwargs["operations"] = [
                op for op in operations if not isinstance(op, CommitOperationDelete)
            ]
        return original(repo, **kwargs)

    api.create_commit = missed_delete
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert skipped and len(api.commits) == 7
    assert all(cleaned(api, repo) for repo in api.repos)
    assert any(
        isinstance(op, CommitOperationDelete) and op.is_folder
        for op in api.operations[-1][1]
    )


def test_exhausted_forward_repairs_stop_without_restore(migration, monkeypatch):
    settings, api = migration
    monkeypatch.setattr(s, "MAX_OPS", 5)
    original = api.create_commit
    damaged = []

    def corrupt(repo, **kwargs):
        result = original(repo, **kwargs)
        if repo == "owner/data" and cleaned(api, repo):
            name = next(
                n
                for n in api.repos[repo]["files"]
                if n.startswith("manifests/selection/")
            )
            damaged.append(result.oid)
            api.repos[repo]["files"][name] = api.history[(repo, result.oid)][name] = (
                b"corrupt"
            )
        return result

    api.create_commit = corrupt
    with pytest.raises(a.p.PipelineError, match="^layout_s_operator_review_required$"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert len(damaged) == 3  # cleanup + two bounded forward-repair attempts
    before = len(api.commits)
    with pytest.raises(a.p.PipelineError, match="^layout_s_operator_review_required$"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert len(api.commits) == before
    with StateStore(settings.state_db) as store:
        assert not store.pending_promotions()
        assert (
            _load(store, "to-s")["operator_review"]["reason"]
            == "forward_repair_exhausted"
        )


def rolled_back(migration, monkeypatch):
    settings, api = migration
    monkeypatch.setattr(s_recovery, "FORWARD_REPAIR_LIMIT", 0)
    corrupt_stage_overlap(api)
    with pytest.raises(a.p.PipelineError, match="layout_s_integrity_failure_restored"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    return settings, api


def test_unknown_ack_destination_is_adopted_before_post_cleanup_stop(
    migration, monkeypatch
):
    settings, api = migration
    baseline = {r: dict(v["files"]) for r, v in api.repos.items()}
    original = api.create_commit
    fired = []

    def lost(repo, **kwargs):
        result = original(repo, **kwargs)
        if repo == "owner/data" and not fired:
            fired.append(1)
            raise KeyboardInterrupt()
        return result

    api.create_commit = lost
    with pytest.raises(KeyboardInterrupt):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    api.create_commit = original
    with StateStore(settings.state_db) as store:
        journal = _load(store, "to-s")
        assert journal["public"]["attempted"] and not journal["public"].get("sha")
    repo = "owner/data-staging"
    sha = api.repos[repo]["sha"]
    name = next(
        n for n in api.repos[repo]["files"] if n.startswith("manifests/selection/")
    )
    api.repos[repo]["files"][name] = api.history[(repo, sha)][name] = b"corrupt"
    monkeypatch.setattr(s_recovery, "FORWARD_REPAIR_LIMIT", 0)
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert all(api.repos[r]["files"] != baseline[r] for r in baseline)
    with StateStore(settings.state_db) as store:
        journal = _load(store, "to-s")
        assert not store.pending_promotions() and not journal.get("rolled_back")
        assert journal["public"]["sha"] == api.repos["owner/data"]["sha"]


@pytest.mark.parametrize("phase", ["staging", "public"])
def test_repeated_byte_identical_verify_failure_requires_operator_review(
    migration, monkeypatch, phase
):
    settings, api = migration
    repo = "owner/data-staging" if phase == "staging" else "owner/data"
    original = _HubWriter.verify

    def deterministic(self, sha, manifest, *args, **kwargs):
        if self.repo_id == repo and len(api.commits) > 2 and cleaned(api, repo):
            return VerificationReport("", (), (), ("synthetic_verifier_failure",))
        return original(self, sha, manifest, *args, **kwargs)

    monkeypatch.setattr(_HubWriter, "verify", deterministic)
    for _ in range(2):
        with pytest.raises(PublishError, match="verification incomplete"):
            migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    with pytest.raises(a.p.PipelineError, match="^layout_s_operator_review_required$"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    before = len(api.commits)
    with pytest.raises(a.p.PipelineError, match="^layout_s_operator_review_required$"):
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    assert len(api.commits) == before
    with StateStore(settings.state_db) as store:
        journal = _load(store, "to-s")
        assert journal["operator_review"] and not journal.get("rollback_requested")
        assert (
            store._connection.execute(
                "SELECT state FROM collection_jobs WHERE job_id='to-s'"
            ).fetchone()[0]
            == "operator-review"
        )
    monkeypatch.setattr(_HubWriter, "verify", original)
    assert s_recovery.resume_layout_s_review(settings, release_id="to-s", api=api)[
        "dry_run"
    ]
    assert (
        s_recovery.resume_layout_s_review(
            settings, release_id="to-s", apply=True, api=api
        )["state"]
        == "resumable"
    )
    assert (
        migrate_layout_s(settings, release_id="to-s", apply=True, api=api)["state"]
        == "published"
    )
    assert len(api.commits) == 6


@pytest.mark.parametrize(
    "flags,apply", [([], False), (["--dry-run"], False), (["--apply"], True)]
)
def test_review_resume_cli_requires_explicit_apply(
    setup, monkeypatch, capsys, flags, apply
):
    from kapa_runtime import cli

    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *args: setup)
    calls = []
    monkeypatch.setattr(
        s_recovery,
        "resume_layout_s_review",
        lambda settings, **kwargs: (calls.append(kwargs) or {"state": "planned"}),
    )
    assert cli.main(["resume-layout-s-review", "--release-id", "to-s", *flags]) == 0
    assert calls[0]["apply"] is apply
    assert json.loads(capsys.readouterr().out)["state"] == "planned"


def test_batch_final_failure_is_bounded_despite_successful_intermediate(
    migration, monkeypatch
):
    from kapa_runtime.releases.batch import publish_batch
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
    original = _HubWriter.verify

    def final_only(self, sha, manifest, *args, **kwargs):
        if (
            self.repo_id == "owner/data"
            and manifest.get("release_id") == "day"
            and manifest.get("staging_revision")
        ):
            return VerificationReport("", (), (), ("synthetic_final_envelope_failure",))
        return original(self, sha, manifest, *args, **kwargs)

    monkeypatch.setattr(_HubWriter, "verify", final_only)
    for _ in range(2):
        with pytest.raises(PublishError):
            publish_batch(settings, job_id="day", api=api)
    with pytest.raises(a.p.PipelineError, match="^layout_s_operator_review_required$"):
        publish_batch(settings, job_id="day", api=api)
    monkeypatch.setattr(_HubWriter, "verify", original)
    s_recovery.resume_layout_s_review(settings, release_id="day", apply=True, api=api)
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"


@pytest.mark.parametrize("pending", [False, True])
def test_retire_requires_both_destinations_restored(migration, monkeypatch, pending):
    settings, api = rolled_back(migration, monkeypatch)
    repo = "owner/data-staging"
    with StateStore(settings.state_db) as store:
        journal = _load(store, "to-s")
        spool = Spool(settings.state_db.parent / "publication-spool")
        payloads = {entry["path"]: spool.read(entry) for entry in journal["inventory"]}
        operations = [
            CommitOperationDelete(path_in_repo=n)
            for n in api.repos[repo]["files"]
            if n not in payloads
        ]
        operations += [
            CommitOperationAdd(path_in_repo=n, path_or_fileobj=b)
            for n, b in payloads.items()
        ]
        sha = api.create_commit(repo, operations=operations).oid
        if pending:
            entries = journal["staging_restore"]
            store.save_promotion(
                "to-s",
                dict(
                    repo_id=repo,
                    public_commit_sha=sha,
                    restore_inventory=entries,
                    restore_digest=inventory_digest(entries),
                    layout_s=True,
                ),
            )
    with pytest.raises((PublishError, a.p.PipelineError)):
        retire_layout_s_migration(settings, release_id="to-s", apply=True, api=api)
    with StateStore(settings.state_db) as store:
        assert _load(store, "to-s") is not None
        assert store.get_release("to-s")["state"] == "validated"


def test_retirement_quarantine_and_metadata_are_one_transaction(migration, monkeypatch):
    settings, api = rolled_back(migration, monkeypatch)
    with StateStore(settings.state_db) as store:
        before = store.get_release("to-s")
    original = StateStore.transition_release

    def interrupted(self, rid, state, evidence, **kwargs):
        result = original(self, rid, state, evidence, **kwargs)
        if evidence.get("reason") == "layout_s_migration_retired":
            raise KeyboardInterrupt()
        return result

    monkeypatch.setattr(StateStore, "transition_release", interrupted)
    with pytest.raises(KeyboardInterrupt):
        retire_layout_s_migration(settings, release_id="to-s", apply=True, api=api)
    with StateStore(settings.state_db) as store:
        assert store.get_release("to-s") == before
        assert _load(store, "to-s") is not None
        assert (
            store._connection.execute(
                "SELECT count(*) FROM layout_s_retired_jobs"
            ).fetchone()[0]
            == 0
        )
        assert (
            store._connection.execute(
                "SELECT count(*) FROM layout_s_tag_reuse"
            ).fetchone()[0]
            == 0
        )
    monkeypatch.setattr(StateStore, "transition_release", original)
    assert (
        retire_layout_s_migration(settings, release_id="to-s", apply=True, api=api)[
            "state"
        ]
        == "retired"
    )


def test_retire_refuses_journal_repo_configuration_mismatch(migration, monkeypatch):
    settings, api = rolled_back(migration, monkeypatch)
    with StateStore(settings.state_db) as store:
        journal = _load(store, "to-s")
        journal["staging"]["repo"] = "another/repository"
        _save(store, "to-s", journal)
    before = len(api.downloads)
    with pytest.raises(a.p.PipelineError, match="^publication_target_changed$"):
        retire_layout_s_migration(settings, release_id="to-s", apply=True, api=api)
    assert len(api.downloads) == before


def test_foreign_head_during_commit_adoption_is_not_acknowledged(tmp_path, monkeypatch):
    api, writer, payloads, landed = simple_writer()
    with StateStore(tmp_path / "state.sqlite") as store:
        store._connection.execute(
            "CREATE TABLE batch_publications (job_id TEXT PRIMARY KEY,data TEXT,digest TEXT)"
        )
        journal = dict(
            kind="layout-s",
            public=dict(
                repo=writer.repo_id, parent="a" * 40, attempted=True, marker="c" * 32
            ),
        )
        api.commit_info[writer.repo_id, landed] = "a" * 40, hf._commit_title("c" * 32)
        _save(store, "job", journal)
        original = writer._verify_inventory_bytes

        def changed(sha, expected, cache):
            original(sha, expected, cache)
            api.create_commit(
                writer.repo_id,
                operations=[
                    CommitOperationAdd(
                        path_in_repo="foreign.txt", path_or_fileobj=b"foreign"
                    )
                ],
            )

        monkeypatch.setattr(writer, "_verify_inventory_bytes", changed)
        store.migrate_jobs()
        with pytest.raises(
            a.p.PipelineError, match="layout_s_operator_review_required"
        ):
            _commit(
                store,
                "job",
                journal,
                "public",
                writer,
                payloads,
                "a" * 40,
                tmp_path,
                lambda: None,
            )
        assert not _load(store, "job")["public"].get("sha")
    assert len(api.commits) == 2


def replace_file(manifest, payloads, name, body):
    payloads[name] = body
    ref = next(r for r in manifest["current_files"] if r["path"] == name)
    ref.update(sha256=hashlib.sha256(body).hexdigest(), size=len(body))


def test_mid_scan_selected_corruption_keeps_integrity_error_scope(
    migration, monkeypatch
):
    from test_layout_s_scale import install
    from kapa_runtime.storage.snapshot_query import SnapshotInventory

    settings, api = migration
    install(settings, api, "A", [11110])
    migrate_layout_s(settings, release_id="to-s", apply=True, api=api)
    a.p.activate(settings, release_id="to-s", cumulative=True, api=api)
    manifest = a.p._read_manifest(settings.active_manifest)
    name = next(r["path"] for r in manifest["current_files"] if "/sale/" in r["path"])
    original = SnapshotInventory.dataset

    def changed(self, partitions):
        result = original(self, partitions)
        (settings.snapshots_dir / "to-s" / name).write_bytes(b"bad")
        return result

    monkeypatch.setattr(SnapshotInventory, "dataset", changed)
    with pytest.raises(a.p.PipelineError, match="^active_snapshot_unverified$"):
        a.p.query(settings, filters={"transaction_type": "sale"})


def test_missing_row_group_statistics_fails_closed():
    manifest, payloads, _ = candidate()
    name = manifest["current_files"][0]["path"]
    table = pq.ParquetFile(pa.BufferReader(payloads[name])).read()
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, write_statistics=False)
    replace_file(manifest, payloads, name, sink.getvalue().to_pybytes())
    with pytest.raises(ValueError, match="Monthly row group"):
        s.verify(manifest, payloads.__getitem__)


def test_forged_month_statistics_do_not_override_decoded_rows(monkeypatch):
    from kapa_runtime.storage import s_stream

    manifest, payloads, _ = candidate()
    original = s_stream.parquet_source

    @contextmanager
    def forged(source, name, expected=None):
        with original(source, name, expected) as reader:
            if name.startswith("data/current/"):
                index = reader.schema_arrow.get_field_index("deal_ymd")

                class Group:
                    def __init__(self, actual):
                        self.actual = actual

                    def column(self, i):
                        if i == index:
                            return SimpleNamespace(
                                statistics=SimpleNamespace(
                                    has_min_max=True,
                                    min="202509",
                                    max="202509",
                                    null_count=0,
                                )
                            )
                        return self.actual.column(i)

                metadata = SimpleNamespace(
                    row_group=lambda i: Group(reader.metadata.row_group(i))
                )

                class Reader:
                    def __getattr__(self, key):
                        return getattr(reader, key)

                proxy = Reader()
                proxy.metadata = metadata
                yield proxy
            else:
                yield reader

    monkeypatch.setattr(s_stream, "parquet_source", forged)
    with pytest.raises(ValueError, match="Monthly row group"):
        s.verify(manifest, payloads.__getitem__)


def test_out_of_order_month_groups_fail_closed():
    from test_layout_s_streaming import rows_for, template
    from test_manifest_v2 import partitions

    observations = []
    for month in ("202509", "202510"):
        for p in partitions():
            p["deal_ymd"] = month
            p["observation_id"] += "-" + month
            p["run_id"] += "-" + month
            row = next(rows_for(p, 1))
            row["contract_date"] = None
            observations.append((p, [row]))
    ref, body, parts = s.make_pack("A", 2026, observations)
    manifest, payloads = s.build(
        template(),
        parts,
        [{n: p[n] for n in s.KEY} for p in parts],
        [ref],
        {ref["path"]: body},
    )
    name = manifest["current_files"][0]["path"]
    reader, rows = s._rows(payloads[name], name)
    sink = pa.BufferOutputStream()
    pq.write_table(
        pa.Table.from_pylist(list(reversed(rows)), schema=reader.schema_arrow),
        sink,
        row_group_size=1,
    )
    replace_file(manifest, payloads, name, sink.getvalue().to_pybytes())
    with pytest.raises(ValueError, match="Month-aligned"):
        s.verify(manifest, payloads.__getitem__)
