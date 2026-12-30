# SPDX-License-Identifier: AGPL-3.0-only
from dataclasses import replace
import json
from pathlib import Path

import httpx
import pytest

from kapa_runtime import accumulation as a, state_bundle as b
from kapa_runtime.credentials import Secret
from kapa_runtime.planning import PlannedPair
from kapa_runtime.releases import layout_s as s, s_accumulation as admission, withdraw_s
from kapa_runtime.releases.batch import _load, publish_batch
from kapa_runtime.releases.hf import _commit_title
from kapa_runtime.releases.migrate_s import migrate_layout_s
from kapa_runtime.storage.state import StateStore
from test_accumulation import REAL_PLAN, ZERO
from test_layout_s import (
    NOW,
    client,
    migration as _migration_fixture,
    setup as _setup_fixture,
)

migration = _migration_fixture
setup = _setup_fixture


def _cutover(migration):
    settings, api = migration
    migrate_layout_s(settings, release_id="to-s", api=api, apply=True)
    assert (
        a.p.activate(settings, release_id="to-s", api=api, cumulative=True)["state"]
        == "active"
    )
    return settings, api


def _state(settings, api, monkeypatch):
    settings = replace(settings, hf_repos={**settings.hf_repos, "state": "state"})
    api.create_repo("owner/state", private=True)
    monkeypatch.setattr(
        b, "load_secret", lambda *args, **kwargs: Secret("TESTKEY-not-real")
    )
    monkeypatch.setattr(
        a.p, "_loaded_secrets", lambda *args, **kwargs: [Secret("TESTKEY-not-real")]
    )
    return settings


def _cold(settings, api, *, initial=True):
    assert b.push(settings, initial=initial, api=api)["state"] == "saved"
    restored = replace(
        settings,
        data_root=settings.data_root.parent
        / ("cold-gate" if initial else "cold-queue"),
    )
    assert b.pull(restored, api=api)["state"] == "restored"
    return restored


def _real_scope(
    settings,
    monkeypatch,
    *,
    codes=("11110", "26110", "36110", "50110"),
    start="202610",
    end="202611",
    cap=3,
):
    policy = a.p._policy(settings)
    policy["accumulation_scope"] = dict(
        lawd_codes=list(codes), start=start, end=end, batch_cap=cap
    )
    for service in a.SERVICES:
        policy["services"][service]["daily_limit"] = cap * 3
    a.p._json_write(settings.data_root / "operator-policy.json", policy)
    monkeypatch.setattr(a, "_plan", REAL_PLAN)


def _actual_cap(monkeypatch, ops):
    candidate = admission._candidate

    def measure(*args):
        # Real prediction runs first with the normal cap; inject a tight measured
        # limit at the encode boundary without replacing the predictor or planner.
        with monkeypatch.context() as bound:
            bound.setattr(s, "MAX_OPS", ops)
            return candidate(*args)

    monkeypatch.setattr(admission, "_candidate", measure)


@pytest.mark.parametrize(
    "flags,apply", [([], False), (["--dry-run"], False), (["--apply"], True)]
)
def test_withdraw_cli_consent(setup, monkeypatch, flags, apply):
    from kapa_runtime import cli

    calls = []
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *args: setup)
    monkeypatch.setattr(
        withdraw_s,
        "withdraw_layout_s",
        lambda settings, **kw: calls.append(kw) or {"state": "planned"},
    )
    assert cli.main(["withdraw-layout-s", "--release-id", "withdrawal", *flags]) == 0
    assert calls[0]["apply"] is apply
    with pytest.raises(SystemExit) as exc:
        cli.main(
            ["withdraw-layout-s", "--release-id", "withdrawal", "--apply", "--dry-run"]
        )
    assert exc.value.code == 2


def test_withdrawal_never_landed_retries_but_unmarked_same_tree_stops(
    migration, monkeypatch
):
    settings, api = _cutover(migration)
    _withdraw(settings, "A-11110-rent")
    staged = "owner/data-staging"
    original = api.create_commit
    heads = {repo: value["sha"] for repo, value in api.repos.items()}

    def no_response(repo, **kw):
        assert repo == staged
        raise KeyboardInterrupt

    with monkeypatch.context() as fault:
        fault.setattr(api, "create_commit", no_response)
        with pytest.raises(KeyboardInterrupt):
            withdraw_s.withdraw_layout_s(
                settings, release_id="remove", apply=True, api=api
            )
    assert {repo: value["sha"] for repo, value in api.repos.items()} == heads
    with StateStore(settings.state_db) as store:
        before = _load(store, "remove")["staging"]
    assert len(before["markers"]) == 1 and not before.get("sha")

    def wrong_title(repo, **kw):
        assert repo == staged
        assert kw["parent_commit"] == heads[staged]
        assert kw["commit_message"] != _commit_title(before["marker"])
        result = original(repo, **kw)
        api.commit_info[repo, result.oid] = heads[staged], "Unrelated title"
        return result

    monkeypatch.setattr(api, "create_commit", wrong_title)
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        withdraw_s.withdraw_layout_s(settings, release_id="remove", apply=True, api=api)
    with StateStore(settings.state_db) as store:
        journal = _load(store, "remove")
        assert journal["staging"]["markers"] == [
            before["marker"],
            journal["staging"]["marker"],
        ]
        assert "sha" not in journal["staging"] and not journal.get("rollback_requested")
        assert not journal["public"].get("attempted")
    assert api.repos["owner/data"]["sha"] == heads["owner/data"]


def _withdraw(settings, observation):
    with StateStore(settings.state_db) as store:
        row = store.get_release("A")
        row["guard_evidence"].append(
            {
                "state": "active",
                "at": NOW.isoformat(),
                "evidence": {
                    "reason": "observation_withdrawn",
                    "observation_id": observation,
                },
            }
        )
        store._connection.execute(
            "UPDATE releases SET guard_evidence=? WHERE release_id=?",
            (json.dumps(row["guard_evidence"]), "A"),
        )


def test_actual_overflow_checkpoint_and_cold_fifo(migration, monkeypatch):
    settings, api = _cutover(migration)
    settings = _state(settings, api, monkeypatch)
    _real_scope(settings, monkeypatch)
    planned = a.plan(settings, clock=lambda: NOW)["plan"]
    assert planned["items"] == tuple(
        {"lawd_code": code, "deal_ymd": "202611", "lane": "refresh"}
        for code in ("11110", "26110", "36110")
    )
    assert planned["refresh_due"] == 4
    candidate = admission._candidate
    _actual_cap(monkeypatch, 4)
    calls = []

    def respond(request):
        calls.append((request.url.params["LAWD_CD"], request.url.params["DEAL_YMD"]))
        return httpx.Response(200, content=ZERO)

    finish = admission.finish_admission

    def crash(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(admission, "finish_admission", crash)
    with client(respond) as http, pytest.raises(KeyboardInterrupt):
        a.collect_batch(settings, job_id="first", client=http, clock=lambda: NOW)
    monkeypatch.setattr(admission, "finish_admission", finish)
    with client(respond) as http:
        assert (
            a.collect_batch(settings, job_id="first", client=http, clock=lambda: NOW)[
                "pairs"
            ]
            == 1
        )
    assert calls == [
        (code, "202611") for code in ("11110", "26110", "36110") for _ in a.SERVICES
    ]
    finalize = admission.finalize_job
    monkeypatch.setattr(admission, "finalize_job", crash)
    with pytest.raises(KeyboardInterrupt):
        publish_batch(settings, job_id="first", api=api)
    monkeypatch.setattr(admission, "finalize_job", finalize)
    settings = _cold(settings, api)
    commits = len(api.operations)
    assert publish_batch(settings, job_id="first", api=api)["state"] == "published"
    assert len(api.operations) == commits
    assert (
        a.p.activate(settings, release_id="first", api=api, cumulative=True)["state"]
        == "active"
    )
    manifest = a.p._read_manifest(settings.active_manifest)
    assert manifest["quality"]["layout_s_admission"]["deferred_collected_pairs"] == 2
    assert manifest["quality"]["layout_s_admission"]["refresh_sla_shortfall"] == 3
    assert manifest["batch_scope"]["declared_pairs"] == [
        {"lawd_code": "11110", "deal_ymd": "202611"}
    ]
    original = {f["path"]: f["sha256"] for f in manifest["release_packs"]}

    settings = _cold(settings, api, initial=False)
    with StateStore(settings.state_db) as store:
        pending = admission.queued_inputs(store)
        from kapa_runtime.releases.deferred_receipts import (
            recheck_deferred,
            stage_deferred,
        )
        from kapa_runtime.releases.spool import Spool
        from kapa_runtime.releases.hf import PublishError
        from kapa_runtime.storage.acquisition import AcquisitionQueue
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as temp:
            folder = Path(temp)
            original_offer = AcquisitionQueue.offer_many

            def interrupt(queue, digest):
                original_offer(queue, digest[:1])
                raise InterruptedError

            with monkeypatch.context() as patch:
                patch.setattr(AcquisitionQueue, "offer_many", interrupt)
                with pytest.raises(InterruptedError):
                    stage_deferred(store, folder)
            ids = stage_deferred(store, folder)
            assert len(ids) == 2
            assert ids == stage_deferred(store, folder)
            assert AcquisitionQueue(folder).freeze(a.digest(ids), 60) == ids
            assert recheck_deferred(store, folder, ids) == tuple(pending)
            assert recheck_deferred(store, folder, ids[:1]) == (pending[0],)
            with pytest.raises(PublishError):
                recheck_deferred(store, folder, ids[::-1])
            with pytest.raises(ValueError):
                recheck_deferred(store, folder, ids[:1] * 2)
            first = folder / "receipts" / ids[0]
            raw = first.read_bytes()
            assert json.loads(raw)["descriptor"] == pending[0]
            forged = json.loads(raw)
            observations = forged["observations"]
            service = next(iter(observations))
            old = observations[service]
            observations[service] = ("1" if old[0] == "0" else "0") + old[1:]
            changed = Spool(first.parent).put_document(forged)["sha256"]
            with pytest.raises(PublishError):
                recheck_deferred(store, folder, (changed, ids[1]))
            first.write_bytes(b"!" + raw[1:])
            with pytest.raises(PublishError):
                recheck_deferred(store, folder, ids)
            with pytest.raises(PublishError):
                stage_deferred(store, folder)
        assert [v["source_job"] for v in pending] == ["first", "first"]
        assert tuple(v["pair"] for v in pending) == planned["items"][1:]
        evidence = {
            v["partition"]["observation_id"]: v
            for desc in pending
            for v in admission.admitted_evidence(store, desc)
        }
        assert all(
            v["partition"]["producer_release_id"] is None for v in evidence.values()
        )
        quota = {v: store.reserved_requests(v, "2026-11-12") for v in a.SERVICES}
    from kapa_runtime.releases.deferred_receipts import frozen_deferred

    with TemporaryDirectory() as temp:
        folder = Path(temp)
        batch = a.digest(ids)
        db = settings.state_db
        with frozen_deferred(db, folder, batch, 1) as result:
            assert result == (ids[:1], tuple(pending[:1]))
            with pytest.raises(RuntimeError, match="writer lock"):
                StateStore(db)
        with frozen_deferred(db, folder, batch, 60) as resumed:
            assert resumed == result
        with pytest.raises(RuntimeError, match="resume outstanding batch"):
            with frozen_deferred(db, folder, a.digest(ids[::-1]), 1):
                pytest.fail("competing batch admitted")
    with TemporaryDirectory() as temp:
        folder = Path(temp)
        queue = AcquisitionQueue(folder)
        with pytest.raises(ValueError, match="expected sha256"):
            queue.offer_many((ids[0], "invalid"))
        assert queue.offer_many((ids[1], ids[1])) == 1
        assert not queue.offer(ids[1])
        with pytest.raises(PublishError):
            with frozen_deferred(db, folder, batch, 1):
                pytest.fail("out-of-order receipt admitted")
        assert queue.freeze(batch, 1) == ids[1:]
    # The prior release's self-origin becomes an inherited publication binding.
    monkeypatch.setattr(admission, "_candidate", candidate)
    with client(respond) as http:
        result = a.collect_batch(
            settings, job_id="second", client=http, clock=lambda: NOW
        )
    assert result.get("pairs") == 2, result
    assert len(calls) == 6
    assert publish_batch(settings, job_id="second", api=api)["state"] == "published"
    assert publish_batch(settings, job_id="second", api=api)["state"] == "published"
    a.p.activate(settings, release_id="second", api=api, cumulative=True)
    manifest = a.p._read_manifest(settings.active_manifest)
    assert manifest["quality"]["layout_s_admission"]["carried_pairs"] == 2
    assert {
        f["path"]: f["sha256"]
        for f in manifest["release_packs"]
        if f["path"] in original
    } == original
    resolved = s.resolve(
        manifest, lambda n: (settings.snapshots_dir / "second" / n).read_bytes()
    )
    for part in resolved["selected_partitions"]:
        if part["observation_id"] in evidence:
            prior = evidence.pop(part["observation_id"])["partition"]
            assert part["producer_release_id"] == "second"
            assert all(
                part[key] == prior[key]
                for key in ("run_id", "fetched_at", "evidence_digest")
            )
    assert not evidence
    with StateStore(settings.state_db) as store:
        assert admission.queued_inputs(store) == []
        assert {
            v: store.reserved_requests(v, "2026-11-12") for v in a.SERVICES
        } == quota


def test_actual_overflow_one_pair_refuses(migration, monkeypatch):
    settings, _ = _cutover(migration)
    _real_scope(settings, monkeypatch)
    _actual_cap(monkeypatch, 2)
    with client() as http:
        result = a.collect_batch(
            settings, job_id="oversized", client=http, clock=lambda: NOW
        )
    assert (
        result["state"] == "blocked"
        and result["error_code"] == "layout_s_single_pair_budget_exceeded"
    )
    with StateStore(settings.state_db) as store:
        assert admission.queued_inputs(store) == []
        assert len(a._completed(store, "oversized", "11110", "202611")) == 2


@pytest.mark.parametrize(
    "interrupted, edition",
    [("owner/data-staging", 1), ("owner/data", 1), ("owner/data-staging", 4)],
)
def test_withdrawal_preview_interruption_cold_and_no_resurrection(
    migration, monkeypatch, interrupted, edition
):
    settings, api = _cutover(migration)
    settings = replace(settings, market_card_edition=edition)
    settings = _state(settings, api, monkeypatch)
    fixtures = Path(__file__).parent / "fixtures" / "rtms"

    def respond(request):
        name = "rent.xml" if "Rent" in request.url.path else "sale.xml"
        body = (
            (fixtures / name)
            .read_bytes()
            .replace(b"<numOfRows>1</numOfRows>", b"<numOfRows>1000</numOfRows>")
        )
        return httpx.Response(200, content=body)

    original_plan = a._plan

    def one(*args):
        daily, budget, reference = original_plan(*args)
        return (
            replace(daily, items=(PlannedPair("11110", "202510", "refresh"),)),
            budget,
            reference,
        )

    monkeypatch.setattr(a, "_plan", one)
    with client(respond) as http:
        result = a.collect_batch(
            settings, job_id="produce", client=http, clock=lambda: NOW
        )
    assert result["state"] == "validated", result
    publish_batch(settings, job_id="produce", api=api)
    if edition == 4:
        card = api.repos["owner/data"]["files"]["README.md"]
        assert b"config_name: sale" in card and b"config_name: rent" in card
    a.p.activate(settings, release_id="produce", api=api, cumulative=True)
    parent = a.p._read_manifest(settings.active_manifest)
    parent_root = settings.snapshots_dir / "produce"
    before = s.resolve(parent, lambda name: (parent_root / name).read_bytes())
    target = next(
        v["observation_id"]
        for v in before["selected_partitions"]
        if v["service_id"] == a.SERVICES[1]
    )
    survivor = next(
        v for v in before["selected_partitions"] if v["service_id"] == a.SERVICES[0]
    )
    assert (
        survivor["rows"] == 1 and sum(v["rows"] for v in parent["current_files"]) == 2
    )
    _withdraw(settings, target)
    predecessor = survivor["previous_observation"]["observation_id"]
    _withdraw(settings, predecessor)
    with pytest.raises(
        a.p.PipelineError, match="layout_s_withdrawal_maintenance_required"
    ):
        a.plan(settings, clock=lambda: NOW)
    start = len(api.operations)
    preview = withdraw_s.withdraw_layout_s(
        settings, release_id="remove", dry_run=False, api=api
    )
    assert (
        preview["dry_run"]
        and preview["rewritten_packs"] == preview["withdrawn_observations"] == 2
    )
    assert not (settings.manifests_dir / "remove.json").exists()
    assert len(api.operations) == start
    commit = api.create_commit

    def crash(repo, **kwargs):
        result = commit(repo, **kwargs)
        if repo == interrupted:
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(api, "create_commit", crash)
    with pytest.raises(KeyboardInterrupt):
        withdraw_s.withdraw_layout_s(settings, release_id="remove", apply=True, api=api)
    assert [repo for repo, _ in api.operations[start:]] == (
        ["owner/data-staging"]
        if interrupted.endswith("staging")
        else ["owner/data-staging", "owner/data"]
    )
    phase = "staging" if interrupted.endswith("staging") else "public"
    with StateStore(settings.state_db) as store:
        receipt = _load(store, "remove")[phase]
        assert receipt["attempted"] and "sha" not in receipt
        landed = api.repos[interrupted]["sha"]
        assert api.commit_info[interrupted, landed] == (
            receipt["parent"],
            _commit_title(receipt["marker"]),
        )
    with pytest.raises(a.p.PipelineError, match="layout_s_withdrawal_resume_required"):
        publish_batch(settings, job_id="remove", api=api)
    monkeypatch.setattr(api, "create_commit", commit)
    settings = _cold(settings, api)
    if edition == 4:
        settings = replace(settings, market_card_edition=1)
    start = len(api.operations)
    assert (
        withdraw_s.withdraw_layout_s(
            settings, release_id="remove", apply=True, api=api
        )["state"]
        == "active"
    )
    assert [repo for repo, _ in api.operations[start:]] == (
        ["owner/data"] if interrupted.endswith("staging") else []
    )
    m = a.p._read_manifest(settings.active_manifest)
    assert m["withdrawn_observations"] == sorted([target, predecessor])
    for repo in ("owner/data", "owner/data-staging"):
        files = api.repos[repo]["files"]
        if edition == 4:
            card = files["README.md"]
            assert b"config_name: sale" in card and b"config_name: rent" not in card
            assert b'name="rent"' not in card and b"config_name: default" not in card
        pack = next(
            ref for ref in m["release_packs"] if ref["producer_release_id"] == "produce"
        )
        archive = s.audit_pack(pack, files[pack["path"]])
        assert target not in archive
        assert archive[survivor["observation_id"]] == survivor
        observed = s.verify(m, files.__getitem__, archive=True)["selected_partitions"]
        assert [p["observation_id"] for p in observed] == [survivor["observation_id"]]
        assert sum(v["rows"] for v in m["current_files"]) == 1
    with pytest.raises(
        a.p.PipelineError, match="^layout_s_withdrawal_reconciliation_required$"
    ):
        a.p.rollback(settings, api=api, cumulative=True)
    assert a.p._read_manifest(settings.active_manifest) == m
    with client() as http:
        assert (
            a.collect_batch(settings, job_id="next", client=http, clock=lambda: NOW)[
                "state"
            ]
            == "validated"
        )
    assert publish_batch(settings, job_id="next", api=api)["state"] == "published"
    assert (
        a.p.activate(settings, release_id="next", api=api, cumulative=True)["state"]
        == "active"
    )
    assert a.p._read_manifest(settings.active_manifest)[
        "withdrawn_observations"
    ] == sorted([target, predecessor])
