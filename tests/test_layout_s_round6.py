# SPDX-License-Identifier: AGPL-3.0-only
from dataclasses import replace
from datetime import timedelta

import pytest

from kapa_runtime import accumulation as a, state_bundle as bundle
from kapa_runtime.releases.batch import _commit, _load, _save, publish_batch
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.storage.state import StateStore
from test_layout_s_round2 import simple_writer
from test_layout_s_round4 import (
    migration as _migration_fixture,
    setup as _setup_fixture,
    go,
    NOW,
    client,
)
from test_daily_state import state as _state_fixture

migration = _migration_fixture
setup = _setup_fixture
state = _state_fixture


def test_markerless_complete_receipt_goes_to_review(tmp_path):
    api, writer, body, head = simple_writer()
    parent = api.commit_info[writer.repo_id, head][0]
    api.commit_info[writer.repo_id, head] = parent, "Unmarked commit"
    with StateStore(tmp_path / "ledger.sqlite3") as store:
        store.migrate_jobs()
        store._connection.execute(
            "CREATE TABLE batch_publications (job_id TEXT PRIMARY KEY,data TEXT,digest TEXT)"
        )
        journal = dict(kind="layout-s", staging=dict(parent=parent, attempted=True))
        _save(store, "old", journal)
        with pytest.raises(
            a.p.PipelineError, match="layout_s_operator_review_required"
        ):
            _commit(
                store,
                "old",
                journal,
                "staging",
                writer,
                body,
                parent,
                tmp_path / "cache",
                lambda: None,
            )
        assert (
            _load(store, "old")["operator_review"]["reason"]
            == "unacknowledged_foreign_head"
        )
        assert len(api.commits) == 1


def test_snapshot_root_file_is_preserved(migration):
    st, api = migration
    go(st, api)
    a.p.activate(st, release_id="to-s", cumulative=True, api=api)
    with StateStore(st.state_db) as store:
        store.record_run(
            "exhausted",
            service_id=a.SERVICES[0],
            quota_day=NOW.date().isoformat(),
            reserved_requests=9000,
        )
    job = "paused-s"
    with client(lambda _: pytest.fail("adapter called with exhausted quota")) as http:
        result = a.collect_batch(st, job_id=job, client=http, clock=lambda: NOW)
    assert result["state"] == "paused" and result["error_code"] == "quota_pause", result
    root = st.snapshots_dir / job
    assert not root.exists()
    name = root
    name.parent.mkdir(parents=True, exist_ok=True)
    name.write_bytes(b"unrelated operator bytes")
    with client() as http:
        result = a.collect_batch(
            st, job_id=job, client=http, clock=lambda: NOW + timedelta(days=1)
        )
    surviving = name.read_bytes() if name.is_file() else None
    assert surviving == b"unrelated operator bytes"
    assert result["state"] == "blocked", result


def test_failed_state_push_does_not_prevent_cold_pull(state):
    settings, api = state
    assert bundle.push(settings, initial=True, api=api)["state"] == "saved"
    cold = replace(settings, data_root=settings.data_root.parent / "cold")
    with pytest.raises(bundle.StateBundleError, match="state_parent_changed"):
        bundle.push(cold, api=api)
    assert not cold.state_db.exists()
    assert bundle.pull(cold, api=api)["state"] == "restored"


def test_cutover_guidance_requires_publish_recovery_before_activate(
    migration, monkeypatch
):
    st, api = migration
    rid = "v2-journal-pending"
    with monkeypatch.context() as prior:
        prior.setattr(a, "_require_s_layout_for_new_job", lambda *_: None)
        with client() as http:
            assert (
                a.collect_batch(st, job_id=rid, client=http, clock=lambda: NOW)["state"]
                == "validated"
            )
    transition = StateStore.transition_release

    def interrupt_after_published(self, release_id, state, *args, **kw):
        result = transition(self, release_id, state, *args, **kw)
        if release_id == rid and state == "published":
            raise KeyboardInterrupt()
        return result

    with monkeypatch.context() as fault:
        fault.setattr(StateStore, "transition_release", interrupt_after_published)
        with pytest.raises(KeyboardInterrupt):
            publish_batch(st, api=api, job_id=rid)
    with StateStore(st.state_db) as store:
        assert (
            _load(store, rid)["final_manifest"]
            and store.get_release(rid)["state"] == "published"
        )
    plan = migrate_layout_s(st, release_id="to-s", api=api)
    (block,) = plan["blockers"]
    assert block["next_commands"] == [
        f"kapa-runtime publish-batch --job-id {rid}",
        f"kapa-runtime activate --release-id {rid} --cumulative",
    ]
    with pytest.raises(a.p.PipelineError, match="batch_publication_recovery_required"):
        a.p.activate(st, release_id=rid, cumulative=True, api=api)
    assert publish_batch(st, api=api, job_id=rid)["state"] == "published"
    assert (
        a.p.activate(st, release_id=rid, cumulative=True, api=api)["state"] == "active"
    )
