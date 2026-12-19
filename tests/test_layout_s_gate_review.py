# SPDX-License-Identifier: AGPL-3.0-only
from dataclasses import replace
import json

import pytest

from kapa_runtime import accumulation as a
from kapa_runtime.releases import layout_s as s, s_accumulation as admission, withdraw_s
from kapa_runtime.releases.batch import publish_batch
from kapa_runtime.storage.state import StateStore
from test_layout_s_gates import _cutover, _withdraw, _real_scope, _actual_cap
from test_layout_s import (
    NOW,
    client,
    migration as _migration_fixture,
    setup as _setup_fixture,
)

migration = _migration_fixture
setup = _setup_fixture


def collect(settings, job):
    with client() as http:
        return a.collect_batch(settings, job_id=job, client=http, clock=lambda: NOW)


def publish(settings, api, job):
    publish_batch(settings, job_id=job, api=api)
    a.p.activate(settings, release_id=job, api=api, cumulative=True)


def seed(settings, api, patch):
    _real_scope(settings, patch)
    with patch.context() as fault:
        _actual_cap(fault, 4)
        assert collect(settings, "first")["pairs"] == 1
    publish(settings, api, "first")


@pytest.mark.parametrize("withdraw_at", [None, "before-activate", "after-head-check"])
def test_published_s_batch_activation_rechecks_current_withdrawals(
    migration, monkeypatch, withdraw_at
):
    settings, api = _cutover(migration)
    _real_scope(settings, monkeypatch, codes=("11110",), start="202611", cap=1)
    assert collect(settings, "day")["state"] == "validated"
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    manifest = a.p._read_manifest(settings.manifests_dir / "day.json")
    assert "layout_s_withdrawal" not in manifest["quality"]
    root = settings.snapshots_dir / "day"
    selected = s.resolve(manifest, lambda name: (root / name).read_bytes())[
        "selected_partitions"
    ]
    oid = next(
        part["observation_id"]
        for part in selected
        if part["producer_release_id"] == "day"
    )
    active = settings.active_manifest.read_bytes()
    previous_path = settings.active_manifest.with_name("previous.json")
    previous = previous_path.read_bytes()
    commits = len(api.commits)
    if withdraw_at == "before-activate":
        _withdraw(settings, oid)
    if withdraw_at == "after-head-check":
        check = a.p._require_target_served_at_head

        def check_then_withdraw(settings, store, publisher, manifest):
            check(settings, store, publisher, manifest)
            # Inject through the held writer to exercise the last check without
            # opening a competing StateStore or weakening its lock.
            evidence = store.get_release("A")["guard_evidence"]
            evidence.append(
                {
                    "state": "active",
                    "at": NOW.isoformat(),
                    "evidence": {
                        "reason": "observation_withdrawn",
                        "observation_id": oid,
                    },
                }
            )
            store._connection.execute(
                "UPDATE releases SET guard_evidence=? WHERE release_id=?",
                (json.dumps(evidence), "A"),
            )

        monkeypatch.setattr(a.p, "_require_target_served_at_head", check_then_withdraw)
    if withdraw_at is None:
        assert (
            a.p.activate(settings, release_id="day", api=api, cumulative=True)["state"]
            == "active"
        )
        assert a.p._read_manifest(settings.active_manifest) == manifest
    else:
        with pytest.raises(
            a.p.PipelineError, match="^layout_s_withdrawal_reconciliation_required$"
        ):
            a.p.activate(settings, release_id="day", api=api, cumulative=True)
        assert settings.active_manifest.read_bytes() == active
        assert previous_path.read_bytes() == previous
        with StateStore(settings.state_db) as store:
            assert store.get_release("day")["state"] == "published"
    assert len(api.commits) == commits


def test_s_rollback_refuses_withdrawn_observation_in_previous_selection(
    migration, monkeypatch
):
    settings, api = _cutover(migration)
    _real_scope(settings, monkeypatch, codes=("11110",), start="202611", cap=1)
    assert collect(settings, "day")["state"] == "validated"
    publish(settings, api, "day")
    active = settings.active_manifest.read_bytes()
    previous_path = settings.active_manifest.with_name("previous.json")
    previous = previous_path.read_bytes()
    manifest = a.p._read_manifest(previous_path)
    assert (
        manifest["release_id"] == "to-s"
        and "layout_s_withdrawal" not in manifest["quality"]
    )
    root = settings.snapshots_dir / "to-s"
    selected = s.resolve(manifest, lambda name: (root / name).read_bytes())[
        "selected_partitions"
    ]
    _withdraw(settings, selected[0]["observation_id"])
    commits = len(api.commits)
    with pytest.raises(
        a.p.PipelineError, match="^layout_s_withdrawal_reconciliation_required$"
    ):
        a.p.rollback(settings, api=api, cumulative=True)
    assert settings.active_manifest.read_bytes() == active
    assert previous_path.read_bytes() == previous
    assert len(api.commits) == commits


def test_withdrawal_supersedes_published_s_batch_without_activating_it(
    migration, monkeypatch
):
    settings, api = _cutover(migration)
    _real_scope(settings, monkeypatch, codes=("11110", "26110"), start="202611", cap=2)
    with monkeypatch.context() as limits:
        _actual_cap(limits, 4)  # One pair plus the updated dataset card.
        assert collect(settings, "day")["pairs"] == 1
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    marker = settings.data_root / "daily" / "pending-job.txt"
    marker.parent.mkdir()
    marker.write_text("day")
    active = settings.active_manifest.read_bytes()
    old = a.p._read_manifest(settings.manifests_dir / "day.json")
    root = settings.snapshots_dir / "day"
    parts = s.resolve(old, lambda name: (root / name).read_bytes())[
        "selected_partitions"
    ]
    oid = next(
        part["observation_id"] for part in parts if part["producer_release_id"] == "day"
    )
    _withdraw(settings, oid)
    with pytest.raises(
        a.p.PipelineError, match="^layout_s_withdrawal_reconciliation_required$"
    ):
        a.p.activate(settings, release_id="day", api=api, cumulative=True)
    with pytest.raises(ValueError, match="Published-but-not-active release exists"):
        collect(settings, "premature")
    commits = len(api.commits)
    for repo in ("owner/data-staging", "owner/data"):
        target = api.repos[repo]
        sha = target["sha"]
        # Byte-identical content at an unacknowledged SHA is not authority.
        foreign = "f" * 40
        api.history[repo, foreign] = dict(target["files"])
        target["sha"] = foreign
        try:
            with pytest.raises(
                a.p.PipelineError, match="^layout_s_parent_head_changed$"
            ):
                withdraw_s.withdraw_layout_s(
                    settings, release_id="remove", api=api, apply=True
                )
        finally:
            target["sha"] = sha
    with StateStore(settings.state_db) as store:
        assert store.get_release("day")["state"] == "published"
        assert store.get_release("remove") is None
    assert withdraw_s.withdraw_layout_s(settings, release_id="remove", api=api)[
        "dry_run"
    ]
    assert (
        len(api.commits) == commits and settings.active_manifest.read_bytes() == active
    )
    assert marker.read_text(encoding="utf-8") == "day"

    # Interrupt after exchanging ACTIVE but before committing either ledger state.
    transition = StateStore.transition_release

    def interrupt(store, rid, to_state, *args, **kw):
        if rid == "day" and to_state == "quarantined":
            raise KeyboardInterrupt
        return transition(store, rid, to_state, *args, **kw)

    with monkeypatch.context() as failure:
        failure.setattr(StateStore, "transition_release", interrupt)
        with pytest.raises(KeyboardInterrupt):
            withdraw_s.withdraw_layout_s(
                settings, release_id="remove", api=api, apply=True
            )
    assert len(api.commits) == commits + 2
    final = a.p._read_manifest(settings.active_manifest)
    assert (
        final["release_id"] == "remove"
        and final["parent_snapshot"]["release_id"] == "day"
    )
    assert oid in final["withdrawn_observations"] and marker.exists()
    with StateStore(settings.state_db) as store:
        assert (
            store.get_release("day")["state"]
            == store.get_release("remove")["state"]
            == "published"
        )
    assert (
        withdraw_s.withdraw_layout_s(
            settings, release_id="remove", api=api, apply=True
        )["state"]
        == "active"
    )
    assert len(api.commits) == commits + 2 and not marker.exists()
    assert settings.active_manifest.with_name("previous.json").read_bytes() == active
    with StateStore(settings.state_db) as store:
        row = store.get_release("day")
        assert row["state"] == "quarantined"
        assert (
            row["guard_evidence"][-1]["evidence"]["replacement_release_id"] == "remove"
        )
        assert all(event["state"] != "active" for event in row["guard_evidence"])
    for repo in ("owner/data-staging", "owner/data"):
        observed = s.verify(final, api.repos[repo]["files"].__getitem__, archive=True)[
            "selected_partitions"
        ]
        assert oid not in {part["observation_id"] for part in observed}
    assert collect(settings, "next")["pairs"] == 1
    publish(settings, api, "next")
    assert a.p._read_manifest(settings.active_manifest)["release_id"] == "next"


def test_s_rollback_without_withdrawals_still_requires_head_inventory(
    migration, monkeypatch
):
    settings, api = _cutover(migration)
    _real_scope(settings, monkeypatch, codes=("11110",), start="202611", cap=1)
    assert collect(settings, "day")["state"] == "validated"
    publish(settings, api, "day")
    active = settings.active_manifest.read_bytes()
    previous = settings.active_manifest.with_name("previous.json")
    before = previous.read_bytes()
    assert not a.p._read_manifest(previous)["withdrawn_observations"]
    with pytest.raises(a.p.PipelineError, match="^active_target_not_served_at_head$"):
        a.p.rollback(settings, api=api, cumulative=True)
    assert (
        settings.active_manifest.read_bytes() == active
        and previous.read_bytes() == before
    )


@pytest.mark.parametrize("completed", [False, True])
def test_stale_withdrawal_requires_new_intent(migration, monkeypatch, completed):
    settings, api = _cutover(migration)
    _withdraw(settings, "A-11110-rent")
    if completed:
        withdraw_s.withdraw_layout_s(settings, release_id="old", apply=True, api=api)
    else:

        def never_landed(*args, **kw):
            raise KeyboardInterrupt

        with monkeypatch.context() as fault:
            fault.setattr(api, "create_commit", never_landed)
            with pytest.raises(KeyboardInterrupt):
                withdraw_s.withdraw_layout_s(
                    settings, release_id="old", apply=True, api=api
                )
    _withdraw(settings, "A-11110-sale")
    before = len(api.operations)
    with pytest.raises(
        a.p.PipelineError, match="layout_s_withdrawal_reconciliation_required"
    ):
        withdraw_s.withdraw_layout_s(settings, release_id="old", apply=True, api=api)
    assert len(api.operations) == before
    assert (
        withdraw_s.withdraw_layout_s(settings, release_id="new", apply=True, api=api)[
            "state"
        ]
        == "active"
    )
    assert a.p._read_manifest(settings.active_manifest)["withdrawn_observations"] == [
        "A-11110-rent",
        "A-11110-sale",
    ]


@pytest.mark.parametrize("landed", [False, True], ids=["unwritten", "staging-landed"])
def test_stale_withdrawal_intent_on_published_parent(migration, monkeypatch, landed):
    from kapa_runtime.releases.batch import _load

    settings, api = _cutover(migration)
    active = settings.active_manifest.read_bytes()
    _real_scope(settings, monkeypatch, codes=("11110", "26110"), start="202611", cap=2)
    with monkeypatch.context() as limits:
        _actual_cap(limits, 4)  # One pair plus the updated dataset card.
        assert collect(settings, "day")["pairs"] == 1
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    old = a.p._read_manifest(settings.manifests_dir / "day.json")
    root = settings.snapshots_dir / "day"
    parts = s.resolve(old, lambda name: (root / name).read_bytes())[
        "selected_partitions"
    ]
    oid = next(
        part["observation_id"] for part in parts if part["producer_release_id"] == "day"
    )
    _withdraw(settings, oid)
    with pytest.raises(
        a.p.PipelineError, match="^layout_s_withdrawal_reconciliation_required$"
    ):
        a.p.activate(settings, release_id="day", api=api, cumulative=True)
    commit = api.create_commit

    def interrupt(repo, **kw):
        assert repo == "owner/data-staging"
        if landed:
            commit(repo, **kw)
        raise KeyboardInterrupt

    with monkeypatch.context() as fault:
        fault.setattr(api, "create_commit", interrupt)
        with pytest.raises(KeyboardInterrupt):
            withdraw_s.withdraw_layout_s(
                settings, release_id="remove-1", apply=True, api=api
            )
    with StateStore(settings.state_db) as store:
        stale = _load(store, "remove-1")
        assert stale["staging"]["attempted"] and "sha" not in stale["staging"]
    extra = "A-11110-sale"
    _withdraw(settings, extra)
    heads = {repo: value["sha"] for repo, value in api.repos.items()}
    with pytest.raises(
        a.p.PipelineError, match="^layout_s_withdrawal_reconciliation_required$"
    ):
        withdraw_s.withdraw_layout_s(
            settings, release_id="remove-1", apply=True, api=api
        )
    if landed:
        with pytest.raises(
            a.p.PipelineError, match="^layout_s_withdrawal_reconciliation_required$"
        ):
            withdraw_s.withdraw_layout_s(
                settings, release_id="remove-2", apply=True, api=api
            )
        assert {repo: value["sha"] for repo, value in api.repos.items()} == heads
        assert settings.active_manifest.read_bytes() == active
        with StateStore(settings.state_db) as store:
            assert (
                _load(store, "remove-1") == stale and _load(store, "remove-2") is None
            )
        return

    preview = withdraw_s.withdraw_layout_s(settings, release_id="remove-2", api=api)
    assert preview["dry_run"] and preview["withdrawn_observations"] == 2
    assert {repo: value["sha"] for repo, value in api.repos.items()} == heads
    assert settings.active_manifest.read_bytes() == active
    with StateStore(settings.state_db) as store:
        assert _load(store, "remove-1") == stale and _load(store, "remove-2") is None
    assert (
        withdraw_s.withdraw_layout_s(
            settings, release_id="remove-2", apply=True, api=api
        )["state"]
        == "active"
    )
    assert a.p._read_manifest(settings.active_manifest)[
        "withdrawn_observations"
    ] == sorted([oid, extra])
    with StateStore(settings.state_db) as store:
        assert _load(store, "remove-1") is None
        receipt = store._connection.execute(
            "SELECT document FROM layout_s_withdrawal_superseded WHERE job_id=?",
            ("remove-1",),
        ).fetchone()
        assert (
            withdraw_s.Spool(
                settings.state_db.parent / "publication-spool"
            ).read_document(json.loads(receipt[0]))
            == stale
        )
    assert collect(settings, "next")["pairs"] == 1
    publish(settings, api, "next")
    assert a.p._read_manifest(settings.active_manifest)["release_id"] == "next"


def test_further_tombstone_after_private_write_never_promotes_stale_intent(
    migration, monkeypatch
):
    settings, api = _cutover(migration)
    _withdraw(settings, "A-11110-rent")
    commit = api.create_commit

    def land_then_interrupt(repo, **kw):
        assert repo == "owner/data-staging"
        commit(repo, **kw)
        raise KeyboardInterrupt

    with monkeypatch.context() as fault:
        fault.setattr(api, "create_commit", land_then_interrupt)
        with pytest.raises(KeyboardInterrupt):
            withdraw_s.withdraw_layout_s(
                settings, release_id="old", apply=True, api=api
            )
    _withdraw(settings, "A-11110-sale")
    heads = {repo: value["sha"] for repo, value in api.repos.items()}
    for rid in ("old", "new"):
        with pytest.raises(
            a.p.PipelineError, match="layout_s_withdrawal_reconciliation_required"
        ):
            withdraw_s.withdraw_layout_s(settings, release_id=rid, apply=True, api=api)
    assert {repo: value["sha"] for repo, value in api.repos.items()} == heads


@pytest.mark.parametrize("value", [None, "unknown/1", "tamper-suffix"])
def test_admission_finalization_refuses_wrong_frozen_binding(
    migration, monkeypatch, value
):
    settings, api = _cutover(migration)
    _real_scope(settings, monkeypatch)
    with monkeypatch.context() as fault:
        _actual_cap(fault, 4)
        assert collect(settings, "first")["pairs"] == 1
    finalize = admission.finalize_job

    def corrupt(store, job):
        real = store._connection

        class Fault:
            def __getattr__(self, key):
                return getattr(real, key)

            def execute(self, sql, *args):
                cursor = real.execute(sql, *args)
                if sql != "SELECT data FROM collection_jobs WHERE job_id=?":
                    return cursor

                class Row:
                    def fetchone(self):
                        data = json.loads(cursor.fetchone()[0])
                        if value is None:
                            del data["s_admission"]
                        elif value == "tamper-suffix":
                            data["s_remaining"] = []
                        else:
                            data["s_admission"] = value
                        return (json.dumps(data),)

                return Row()

        store._connection = Fault()
        try:
            return finalize(store, job)
        finally:
            store._connection = real

    with monkeypatch.context() as fault:
        fault.setattr(admission, "finalize_job", corrupt)
        with pytest.raises(a.p.PipelineError, match="layout_s_admission_changed"):
            publish_batch(settings, job_id="first", api=api)
    ops = len(api.operations)
    assert publish_batch(settings, job_id="first", api=api)["state"] == "published"
    assert len(api.operations) == ops
    with StateStore(settings.state_db) as store:
        assert len(admission.queued_inputs(store)) == 2


def test_failed_carryover_prechecks_leave_fifo_resumable(migration, monkeypatch):
    settings, api = _cutover(migration)
    seed(settings, api, monkeypatch)
    active = settings.active_manifest.read_bytes()
    settings.active_manifest.write_bytes(
        (settings.manifests_dir / "to-s.json").read_bytes()
    )
    with pytest.raises(a.p.PipelineError, match="layout_s_queued_parent_changed"):
        collect(settings, "carry")
    settings.active_manifest.write_bytes(active)
    path = settings.data_root / "operator-policy.json"
    original = path.read_bytes()
    policy = json.loads(original)
    for service in a.SERVICES:
        policy["services"][service]["max_requests"] = 6
    a.p._json_write(path, policy)
    with pytest.raises(a.p.PipelineError, match="layout_s_queued_scope_changed"):
        collect(settings, "carry")
    path.write_bytes(original)
    with monkeypatch.context() as fault:
        _actual_cap(fault, 1)
        assert (
            collect(settings, "carry")["error_code"]
            == "layout_s_single_pair_budget_exceeded"
        )
    with StateStore(settings.state_db) as store:
        assert len(admission.queued_inputs(store)) == 2
        assert (
            store._connection.execute(
                "SELECT 1 FROM collection_jobs WHERE job_id='carry'"
            ).fetchone()
            is None
        )
    assert collect(settings, "carry")["pairs"] == 2


def test_daily_stops_on_oversized_leading_carryover(migration, monkeypatch):
    from kapa_runtime import daily

    settings, api = _cutover(migration)
    seed(settings, api, monkeypatch)
    real_collect = a.collect_batch

    def collect_without_network(settings, **kwargs):
        with client(
            lambda request: pytest.fail("carryover contacted provider")
        ) as http:
            return real_collect(settings, client=http, **kwargs)

    monkeypatch.setattr(a, "collect_batch", collect_without_network)
    monkeypatch.setattr(
        daily,
        "publish_batch",
        lambda *a, **kw: pytest.fail("oversized carryover published"),
    )
    _actual_cap(monkeypatch, 1)
    assert daily.daily_run(settings, clock=lambda: NOW) == {
        "state": "failed",
        "error_code": "layout_s_single_pair_budget_exceeded",
        "exit_code": 1,
    }
    daily_root = settings.data_root / "daily"
    assert "layout_s_single_pair_budget_exceeded" in (daily_root / "STOP").read_text(
        encoding="utf-8"
    )
    assert (daily_root / "pending-job.txt").read_text(
        encoding="utf-8"
    ) == "daily-" + NOW.strftime("%Y%m%d-%H%M%S")
    with StateStore(settings.state_db) as store:
        assert len(admission.queued_inputs(store)) == 2
    assert daily.daily_run(settings, clock=lambda: NOW) == {
        "state": "stopped",
        "exit_code": 4,
    }


@pytest.mark.parametrize("built", [False, True])
def test_supervised_reconciliation_filters_complete_pairs(
    migration, monkeypatch, built
):
    settings, api = _cutover(migration)
    if built:
        _real_scope(settings, monkeypatch)
        assert collect(settings, "built")["pairs"] == 3
        marker = settings.data_root / "daily" / "pending-job.txt"
        marker.parent.mkdir()
        marker.write_text("built")
    else:
        seed(settings, api, monkeypatch)
    with StateStore(settings.state_db) as store:
        if built:
            raw = store._connection.execute(
                "SELECT data FROM collection_jobs WHERE job_id='built'"
            ).fetchone()[0]
            desc = json.loads(raw)["s_accepted"][0]
        else:
            desc = admission.queued_inputs(store)[0]
        ids = {
            v["partition"]["observation_id"]
            for v in admission.admitted_evidence(store, desc)
        }
    _withdraw(settings, sorted(ids)[0])
    _withdraw(settings, "A-11110-rent")
    before = len(api.operations)
    assert withdraw_s.withdraw_layout_s(settings, release_id="remove", api=api)[
        "dry_run"
    ]
    assert len(api.operations) == before
    assert (
        withdraw_s.withdraw_layout_s(
            settings, release_id="remove", apply=True, api=api
        )["state"]
        == "active"
    )
    if built:
        assert not marker.exists()
    with StateStore(settings.state_db) as store:
        assert {
            v["partition"]["observation_id"]
            for v in admission.admitted_evidence(store, desc)
        } == ids
        assert len(admission.queued_inputs(store)) == (2 if built else 1)
        assert desc not in admission.queued_inputs(store)
    assert collect(settings, "carry")["pairs"] == (2 if built else 1)


def test_withdrawal_keeps_other_sido_selection_and_current_profile(
    migration, monkeypatch
):
    from pathlib import Path
    import httpx

    settings, api = _cutover(migration)
    _real_scope(settings, monkeypatch, codes=("11110", "26110"), start="202611", cap=2)
    write, writer = s._write, s.pq.ParquetWriter
    fixtures = Path(__file__).parent / "fixtures" / "rtms"

    def response(request):
        name = "rent.xml" if "Rent" in request.url.path else "sale.xml"
        code = request.url.params["LAWD_CD"].encode()
        body = (
            (fixtures / name)
            .read_bytes()
            .replace(b"<numOfRows>1</numOfRows>", b"<numOfRows>1000</numOfRows>")
        )
        return httpx.Response(
            200,
            content=body.replace(b"11110", code)
            .replace(b"<dealYear>2025", b"<dealYear>2026")
            .replace(b"<dealMonth>10", b"<dealMonth>11"),
        )

    def old_profile(rows, **kw):
        if kw:
            return write(rows, **kw)

        def alternate(*args, **opts):
            return writer(*args, **(opts | {"compression_level": 12}))

        with monkeypatch.context() as override:
            override.setattr(s.pq, "ParquetWriter", alternate)
            return write(rows)

    with monkeypatch.context() as profile, client(response) as http:
        profile.setattr(s, "_write", old_profile)
        result = a.collect_batch(
            settings, job_id="profile", client=http, clock=lambda: NOW
        )
    assert result.get("pairs") == 2, result
    publish(settings, api, "profile")
    before = dict(api.repos["owner/data"]["files"])
    start = len(api.operations)
    _withdraw(settings, "A-11110-rent")
    assert (
        withdraw_s.withdraw_layout_s(
            settings, release_id="remove", apply=True, api=api
        )["state"]
        == "active"
    )
    for _, ops in api.operations[start:]:
        assert {op.path_in_repo for op in ops} <= {
            "README.md",
            "manifests/release.json",
            "data/releases/2020/A.parquet",
            "manifests/selection/sido=11.parquet",
        }
    after = api.repos["owner/data"]["files"]
    assert after["README.md"] != before["README.md"]
    assert any(n.startswith("data/current/") and "sido=26" in n for n in before)
    for n in before:
        if n.startswith("data/current/") or n == "manifests/selection/sido=26.parquet":
            assert after[n] == before[n]


def test_actual_delta_does_not_rehash_parent_readme(migration, monkeypatch):
    settings, _ = _cutover(migration)
    _real_scope(settings, monkeypatch)
    _actual_cap(monkeypatch, 4)
    original = a.p._hash

    def faulty(path):
        if path == settings.snapshots_dir / "to-s" / "README.md":
            return "0" * 64
        return original(path)

    monkeypatch.setattr(a.p, "_hash", faulty)
    assert collect(settings, "first")["pairs"] == 1


def test_selection_capacity_is_measured_prefix_overflow(migration, monkeypatch):
    settings, _ = _cutover(migration)
    _real_scope(settings, monkeypatch, codes=("11110", "11140"), start="202611", cap=2)
    write = s._write
    sizes = []

    def measure(rows, **kw):
        data = write(rows, **kw)
        if kw.get("selection"):
            sizes.append(max(len(data), sum(len(s._json(r).encode()) for r in rows)))
        return data

    monkeypatch.setattr(s, "_write", measure)
    candidate = admission._candidate

    def limit(*args):
        if len(args[-2]) == 2:
            return candidate(*args)
        with monkeypatch.context() as fault:
            fault.setattr(s, "MAX_SELECTION", sizes[-1])
            return candidate(*args)

    monkeypatch.setattr(admission, "_candidate", limit)
    assert collect(settings, "first")["pairs"] == 1
    assert max(sizes) > sizes[0]


@pytest.mark.parametrize("lane", ["refresh", "backfill"])
def test_due_pairs_served_in_either_lane_have_no_refresh_shortfall(
    migration, monkeypatch, lane
):
    settings, api = _cutover(migration)
    _real_scope(settings, monkeypatch, codes=("11110", "11140"), start="202611", cap=2)
    if lane == "backfill":
        real_plan = a._plan

        def legacy_lane(*args):
            plan, budget, reference = real_plan(*args)
            # Older frozen jobs could label current-month due pairs as backfill.
            return (
                replace(
                    plan, items=tuple(replace(item, lane=lane) for item in plan.items)
                ),
                budget,
                reference,
            )

        monkeypatch.setattr(a, "_plan", legacy_lane)
    plan = a.plan(settings, clock=lambda: NOW)["plan"]
    assert plan["refresh_due"] == 2 and all(v["lane"] == lane for v in plan["items"])
    assert collect(settings, "first")["pairs"] == 2
    publish(settings, api, "first")
    m = a.p._read_manifest(settings.active_manifest)
    assert m["quality"]["layout_s_admission"]["refresh_sla_shortfall"] == 0
