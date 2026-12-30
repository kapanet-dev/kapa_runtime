# SPDX-License-Identifier: AGPL-3.0-only
import hashlib
from dataclasses import replace
from types import SimpleNamespace

import pytest
import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import CommitOperationAdd

from kapa_runtime.releases.batch import _envelope, _load, record_verified
from kapa_runtime.releases.manifest import loads_manifest
from kapa_runtime.releases.hf import PublishError, _HubWriter, _commit_title
from kapa_runtime.releases.legacy_attempt import record_recovery_attempt, recovery_step
from kapa_runtime.releases.spool import Spool
from kapa_runtime.storage.state import StateStore
from kapa_runtime.credentials import Secret
import test_legacy_recovery as legacy
from test_public_promotion import MultiRepoApi


inputs = legacy.inputs


class RecoveryHub(MultiRepoApi):
    def create_commit(self, *args, **kwargs):
        pytest.fail("recovery APIs must not create remote commits")

    def apply_then_lose_response(self, repo, *, parent, marker, uploads):
        assert self.repos[repo]["sha"] == parent
        operations = [
            CommitOperationAdd(path_in_repo=path, path_or_fileobj=body)
            for path, body in uploads.items()
        ]
        super().create_commit(
            repo,
            operations=operations,
            parent_commit=parent,
            commit_message=_commit_title(marker),
        )
        raise TimeoutError("synthetic commit response lost")


@pytest.fixture
def recovery(inputs, tmp_path):
    path = tmp_path / "recovery" / "state.db"
    baseline = inputs.base_files
    with StateStore(path) as store:
        frozen = legacy._freeze(inputs, store)

    intent = frozen["intent"]
    spool = Spool(path.parent / "publication-spool")
    uploads = {entry["path"]: spool.read(entry) for entry in intent["entries"]}
    api = RecoveryHub()
    for phase, pin in intent["pins"].items():
        repo, parent = pin["repo"], pin["parent"]
        api.create_repo(repo, private=phase == "staging")
        api.repos[repo].update(sha=parent, files=dict(baseline))
        api.history[repo, parent] = dict(baseline)

    return SimpleNamespace(
        path=path,
        job=intent["plan"]["recovery_id"],
        intent=intent,
        markers=frozen["markers"],
        uploads=uploads,
        baseline=baseline,
        target=baseline | uploads,
        api=api,
        cache=tmp_path / "cache",
    )


def _writers(case):
    return {
        phase: _HubWriter(
            case.api,
            *pin["repo"].split("/"),
            role="market",
            expected_visibility="private" if phase == "staging" else "public",
            terms_evidence={
                "synthetic": {
                    "terms_reviewed": True,
                    "terms_basis": "test fixture bytes only",
                }
            },
            secret_values=lambda: [Secret("TESTKEY-not-real")],
            download_workers=1,
        )
        for phase, pin in case.intent["pins"].items()
    }


def _heads(case):
    return {
        phase: case.api.repos[pin["repo"]]["sha"]
        for phase, pin in case.intent["pins"].items()
    }


def _record(case, store, phase, **overrides):
    options = dict(
        journal=_load(store, case.job),
        heads=_heads(case),
        uploads=sorted(case.uploads),
        target=case.target,
        marker=case.markers[phase],
    )
    return record_recovery_attempt(
        store,
        case.job,
        phase,
        _writers(case),
        case.baseline,
        case.cache,
        **(options | overrides),
    )


def _step(case, store):
    return recovery_step(store, case.job, _writers(case), case.baseline, case.cache)


def _commit_without_response(case, phase, attempt):
    with pytest.raises(TimeoutError, match="synthetic commit response lost"):
        case.api.apply_then_lose_response(
            attempt["repo"],
            parent=attempt["parents"][phase],
            marker=attempt["marker"],
            uploads=case.uploads,
        )


def _verify_and_save(case, store, phase):
    writer = _writers(case)[phase]
    sha = _heads(case)[phase]
    raw = case.target["manifests/release.json"]
    staging = case.intent["pins"]["staging"]
    envelope = _envelope(
        loads_manifest(raw.decode()),
        writer.repo_id,
        sha,
        hashlib.sha256(raw).hexdigest(),
        None
        if phase == "staging"
        else {"repo_id": staging["repo"], "commit_sha": _heads(case)["staging"]},
    )
    previous = [
        {
            "path": k,
            "sha256": hashlib.sha256(v).hexdigest(),
            "rows": pq.read_metadata(pa.BufferReader(v)).num_rows
            if k.endswith(".parquet")
            else 0,
        }
        for k, v in case.baseline.items()
    ]
    report = writer.verify(
        sha, envelope, case.cache, previous_files=previous, evidence_store=store
    )
    assert report.passed, report.errors
    before = _load(store, case.job)
    for bad in (
        {"errors": ("file_verification_failed",)},
        {"revisions": ((writer.repo_id, "0" * 40),)},
    ):
        rejected = replace(report, **bad)
        assert not record_verified(
            store, case.job, before, phase, writer, sha, case.target, rejected
        )
        assert _load(store, case.job) == before

    assert record_verified(
        store, case.job, _load(store, case.job), phase, writer, sha, case.target, report
    )


def test_recovery_attempt_survives_lost_responses_and_reopens(recovery):
    case = recovery
    parents = _heads(case)
    for index, phase in enumerate(("staging", "public")):
        with StateStore(case.path) as store:
            assert _step(case, store) == f"prepare-{phase}"
            heads = _heads(case)
            attempt = _record(case, store, phase)
            assert {
                "repo": case.intent["pins"][phase]["repo"],
                "marker": case.markers[phase],
                "heads": heads,
                "parents": parents,
                "files": {e["path"]: e["sha256"] for e in case.intent["entries"]},
                "expected_digest": case.intent["expected_digest"],
                "inventory_digest": case.intent["inventory_digest"],
            }.items() <= attempt.items()
            assert not store._connection.in_transaction
            assert _heads(case) == heads
            assert len(case.api.commits) == index

        with StateStore(case.path) as store:
            before = _load(store, case.job)
            assert before["recovery_attempts"][phase] == attempt
            with pytest.raises(PublishError):
                _step(case, store)
            with pytest.raises(PublishError):
                _record(case, store, phase)
            assert _load(store, case.job) == before

        _commit_without_response(case, phase, attempt)

        with StateStore(case.path) as store:
            assert _step(case, store) == f"verify-{phase}"
            if phase == "staging":
                stale = _load(store, case.job)
                with pytest.raises(PublishError):
                    _record(case, store, "public")
                assert _load(store, case.job) == stale
            _verify_and_save(case, store, phase)
            if phase == "staging":
                with pytest.raises(PublishError):
                    _record(case, store, "public", journal=stale)
            assert len(case.api.commits) == index + 1

    with StateStore(case.path) as store:
        assert _step(case, store) == "verified"
        receipts = _load(store, case.job)["verified_receipts"]
        assert [(r["phase"], r["repo"], r["sha"]) for r in receipts] == [
            (phase, case.intent["pins"][phase]["repo"], _heads(case)[phase])
            for phase in ("staging", "public")
        ]
        assert not store.list_releases()
    assert len(case.api.commits) == 2


@pytest.mark.parametrize("fault", ["target", "uploads", "marker"])
def test_invalid_attempt_does_not_change_frozen_journal(recovery, fault):
    case = recovery
    overrides = {
        "target": {
            "target": case.target | {"README.md": case.target["README.md"] + b" "}
        },
        "uploads": {"uploads": sorted(case.uploads)[:-1]},
        "marker": {"marker": case.markers["public"]},
    }
    with StateStore(case.path) as store:
        before = _load(store, case.job)
        with pytest.raises(PublishError):
            _record(case, store, "staging", **overrides[fault])
        assert _load(store, case.job) == before
        assert _step(case, store) == "prepare-staging"
    assert not case.api.commits


def test_writer_race_during_pinned_tree_read_is_rejected(recovery, monkeypatch):
    case = recovery
    repo = case.intent["pins"]["public"]["repo"]
    parent = case.intent["pins"]["public"]["parent"]
    list_files = case.api.list_repo_files

    def move_after_read(repo_id, *, revision=None, **kwargs):
        paths = list_files(repo_id, revision=revision, **kwargs)
        if (
            repo_id == repo
            and revision == parent
            and case.api.repos[repo]["sha"] == parent
        ):
            with pytest.raises(TimeoutError, match="synthetic commit response lost"):
                case.api.apply_then_lose_response(
                    repo, parent=parent, marker=case.markers["staging"], uploads={}
                )
        return paths

    monkeypatch.setattr(case.api, "list_repo_files", move_after_read)
    with StateStore(case.path) as store:
        before = _load(store, case.job)
        with pytest.raises(PublishError):
            _record(case, store, "staging")
        assert _load(store, case.job) == before
        assert not store._connection.in_transaction
    assert [commit[0] for commit in case.api.commits] == [repo]


def test_precommit_failure_rolls_back_the_pointer(recovery, monkeypatch):
    from kapa_runtime.releases import legacy_attempt

    case = recovery
    original = legacy_attempt._save

    def fail_after_save(*args):
        original(*args)
        raise OSError("synthetic interruption before commit")

    with StateStore(case.path) as store:
        before = _load(store, case.job)
        with pytest.raises(RuntimeError, match="writer lock is held"):
            StateStore(case.path)
        with monkeypatch.context() as m:
            m.setattr(legacy_attempt, "_save", fail_after_save)
            with pytest.raises(OSError, match="synthetic interruption"):
                _record(case, store, "staging")
        assert not store._connection.in_transaction
    with StateStore(case.path) as store:
        assert before == _load(store, case.job)
        assert _step(case, store) == "prepare-staging"
        _record(case, store, "staging")
    assert not case.api.commits


def test_matching_commit_without_prior_attempt_is_not_owned(recovery):
    case = recovery
    pin = case.intent["pins"]["staging"]
    with pytest.raises(TimeoutError):
        case.api.apply_then_lose_response(
            pin["repo"],
            parent=pin["parent"],
            marker=case.markers["staging"],
            uploads=case.uploads,
        )
    with StateStore(case.path) as store:
        with pytest.raises(PublishError):
            _step(case, store)
        assert "recovery_attempts" not in _load(store, case.job)
