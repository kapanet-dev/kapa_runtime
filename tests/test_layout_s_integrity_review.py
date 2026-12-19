# SPDX-License-Identifier: AGPL-3.0-only
"""Integrity review of f426f2f (ADR-0017): repair commits never adopt on parent evidence."""

import hashlib

import pytest

from kapa_runtime import accumulation as a
from kapa_runtime.releases import batch, publish_s
from kapa_runtime.releases.batch import _load, parent_evidence, publish_batch
from kapa_runtime.releases.hf import _HubWriter
from kapa_runtime.storage.state import StateStore
from test_layout_s_resume import (
    Stop,
    day as _day_fixture,
    final_state,
    kill_once,
    _unchanged,
)
from test_layout_s import migration as _migration_fixture, setup as _setup_fixture
from test_pipeline import settings as _settings_fixture

day = _day_fixture
migration = _migration_fixture
setup = _setup_fixture
settings = _settings_fixture

STAGE = "owner/data-staging"


def _k0(monkeypatch):
    inner = a.p._publisher

    def publisher(*args, **kwargs):
        writer = inner(*args, **kwargs)
        writer.unchanged_sample_size = 0  # No forced sample can hide the defect.
        return writer

    monkeypatch.setattr(a.p, "_publisher", publisher)


def _spy_fresh(monkeypatch):
    calls = []
    fresh = _HubWriter._verify_inventory_fresh

    def spy(self, sha, payloads, cache_dir, unchanged):
        calls.append((self.repo_id, sha, frozenset(unchanged)))
        return fresh(self, sha, payloads, cache_dir, unchanged)

    monkeypatch.setattr(_HubWriter, "_verify_inventory_fresh", spy)
    return calls


@pytest.mark.parametrize("kind", ["unchanged", "changed"])
def test_repair_commit_reads_repaired_bytes_after_receipted_damage(
    day, monkeypatch, kind
):
    """Review F1 PoC: X verified (receipt), then found damaged; repair R must read bytes.

    Before the fix R's adoption took X's frozen inventory as "verified at parent"
    because X's pass receipt survived, classed every path unchanged, and with
    K=0 accepted the re-uploaded bytes on pinned metadata alone.
    """
    settings, api = day
    parent = api.repos[STAGE]["sha"]
    restore = kill_once(monkeypatch, publish_s, "_verified_promotion")
    with pytest.raises(Stop):
        publish_batch(settings, job_id="day", api=api)
    restore()
    with StateStore(settings.state_db) as store:
        journal = _load(store, "day")
    x = journal["staging"]["sha"]
    assert any(r["sha"] == x for r in journal["verified_receipts"])
    tree = api.history[(STAGE, x)]
    unchanged = _unchanged(api, STAGE, parent, x)
    if kind == "unchanged":
        name = sorted(unchanged)[0]
    else:
        name = sorted(n for n in tree if n.endswith(".parquet") and n not in unchanged)[
            0
        ]
    body = tree[name]
    tree[name] = body[:-1] + bytes(
        [body[-1] ^ 1]
    )  # Honest metadata reports the damage.

    revoked = []
    prepare = publish_s.prepare_forward_repair

    def watched(store, job, journal, phase, writer, *args):
        result = prepare(store, job, journal, phase, writer, *args)
        failed = args[-1]
        revoked.append(
            (
                failed,
                any(
                    r.get("sha") == failed and r.get("repo") == writer.repo_id
                    for r in journal.get("verified_receipts", [])
                ),
                failed in journal.get("damaged_commits", []),
            )
        )
        return result

    monkeypatch.setattr(publish_s, "prepare_forward_repair", watched)
    calls = _spy_fresh(monkeypatch)
    _k0(monkeypatch)
    start = len(api.downloads)
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    pins = final_state(settings, api)
    r = pins[STAGE]
    assert r != x
    assert revoked == [(x, False, True)]
    # R is never adopted with the repaired path (or any path) proven by X's evidence.
    assert not [c for c in calls if c[:2] == (STAGE, r)]
    read_at_r = [
        f for repo, rev, f in api.downloads[start:] if (repo, rev) == (STAGE, r)
    ]
    assert name in read_at_r
    assert set(read_at_r) == set(
        api.history[(STAGE, r)]
    )  # Full byte adoption of a repair.


def test_planned_uploads_are_never_proven_by_parent_evidence(day, monkeypatch):
    """Review F1(b): parent evidence that wrongly claims a path is unchanged loses
    to the commit's own plan, which uploaded that path; its bytes are read."""
    settings, api = day
    claimed = {}
    real = batch.parent_evidence

    def lying(journal, phase, repo, parent):
        evidence = real(journal, phase, repo, parent)
        if evidence is not None and phase == "staging":
            evidence = {e["path"]: e["sha256"] for e in journal["inventory"]}
            claimed.update(evidence)
        return evidence

    monkeypatch.setattr(batch, "parent_evidence", lying)
    calls = _spy_fresh(monkeypatch)
    _k0(monkeypatch)
    parent = api.repos[STAGE]["sha"]
    start = len(api.downloads)
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    pin = final_state(settings, api)[STAGE]
    assert claimed
    old, new = api.history[(STAGE, parent)], api.history[(STAGE, pin)]
    uploaded = {n for n, b in new.items() if old.get(n) != b}
    assert uploaded
    staged = [c for c in calls if c[:2] == (STAGE, pin)]
    assert staged and not uploaded & staged[0][2]
    read = {f for repo, rev, f in api.downloads[start:] if (repo, rev) == (STAGE, pin)}
    assert uploaded <= read


def _journal(parent, restore_entries, **extra):
    return dict(
        kind="layout-s",
        inventory=[],
        overlaps={},
        staging=dict(repo=STAGE, parent=parent),
        staging_restore=restore_entries,
        **extra,
    )


def test_parent_evidence_refuses_damaged_parents_repairs_and_undo():
    """A no-op phase commit (sha == parent) later found damaged and repaired or
    undone from ``{phase}_restore`` never reuses the baseline as evidence."""
    parent = "a" * 40
    entries = [dict(path="data/x.parquet", sha256="b" * 64, rows=1)]
    assert parent_evidence(_journal(parent, entries), "staging", STAGE, parent) == {
        "data/x.parquet": "b" * 64
    }
    for phase in ("staging_repair", "staging_undo"):
        assert parent_evidence(_journal(parent, entries), phase, STAGE, parent) is None
    assert (
        parent_evidence(
            _journal(parent, entries, damaged_commits=[parent]),
            "staging",
            STAGE,
            parent,
        )
        is None
    )
    noop = _journal(parent, entries)
    noop["staging"].update(sha=parent)
    noop["staging_repair"] = dict(repo=STAGE, parent=parent, damaged_sha=parent)
    assert parent_evidence(noop, "staging", STAGE, parent) is None
    # A verified-pass receipt for a damaged commit is not evidence either.
    receipted = dict(
        kind="layout-s",
        inventory=entries,
        overlaps={},
        staging=dict(repo=STAGE, parent="c" * 40),
        verified_receipts=[
            dict(repo=STAGE, sha=parent, inventory_digest=batch._entries_key(entries))
        ],
    )
    assert parent_evidence(receipted, "staging_cleanup", STAGE, parent) == {
        "data/x.parquet": "b" * 64
    }
    receipted["damaged_commits"] = [parent]
    assert parent_evidence(receipted, "staging_cleanup", STAGE, parent) is None


def test_revoking_a_damaged_commit_drops_its_download_receipts(tmp_path):
    from kapa_runtime.releases.verification import VerificationSession

    with StateStore(tmp_path / "state.sqlite") as store:
        session = VerificationSession(tmp_path / "blobs")
        session.bind_ledger(store)
        good, bad = "d" * 40, "e" * 40
        for commit in (good, bad):
            session.remember(
                (STAGE, commit, "data/x.parquet", hashlib.sha256(b"x").hexdigest()),
                b"x",
            )
        session.forget_commit(STAGE, bad)
        rows = store._connection.execute(
            "SELECT commit_sha FROM verified_downloads"
        ).fetchall()
        assert [tuple(r) for r in rows] == [(good,)]
        assert all(k[1] == good for k in session.pins | session.downloaded)


class _PartLfsApi:
    """LfsApi whose ``.txt`` files are plain git blobs (no LFS proof)."""

    @staticmethod
    def make():
        from test_verification_cache import LfsApi

        class Api(LfsApi):
            def get_paths_info(self, repo_id, paths, **kwargs):
                result = super().get_paths_info(repo_id, paths, **kwargs)
                for info in result:
                    if info.path.endswith(".txt"):
                        info.lfs = None
                return result

        return Api()


@pytest.mark.parametrize("size", [1, 2, 3])
def test_forced_samples_are_spent_only_on_metadata_proven_paths(tmp_path, size):
    """Review F2: non-LFS paths are byte-read anyway and never take a sample slot."""
    from test_verification_cache import commit, manifest, writer

    api = _PartLfsApi.make()
    api.create_repo("owner/data", private=True)
    files = {f"data/{i:02}.json": str(i).encode() for i in range(12)}
    files.update({f"data/{i:02}.txt": f"text-{i}".encode() for i in range(12)})
    first = commit(api, files)
    old = manifest(files, first)
    assert writer(api, tmp_path).verify(first, old, tmp_path / "wire").passed
    second = commit(api, files)
    sampled = writer(api, tmp_path, samples=size)
    api.downloads.clear()
    assert sampled.verify(
        second, manifest(files, second), tmp_path / "wire", previous_files=old["files"]
    ).passed
    names = {name for _, revision, name in api.downloads if revision == second}
    lfs = {n for n in files if n.endswith(".json")}
    assert {n for n in names if n.endswith(".txt")} == {
        n for n in files if n.endswith(".txt")
    }
    assert len(names & lfs) == size
    assert names & lfs == sampled._unchanged_sample(second, lfs, "verify")


def test_sample_ranking_varies_by_purpose_and_commit(tmp_path):
    """Review F2: adoption, verify and the next baseline do not probe the same files."""
    from test_verification_cache import LfsApi, writer

    w = writer(LfsApi(), tmp_path, samples=2)
    names = {f"data/{i:02}.parquet" for i in range(40)}
    sha = "1" * 40
    picks = {
        purpose: w._unchanged_sample(sha, names, purpose)
        for purpose in ("adopt", "verify", "baseline")
    }
    assert all(len(v) == 2 for v in picks.values())
    assert len({frozenset(v) for v in picks.values()}) == 3
    assert picks["verify"] == w._unchanged_sample(
        sha, names, "verify"
    )  # Deterministic.
    assert w._unchanged_sample("2" * 40, names, "verify") != picks["verify"]


def test_audit_remote_reads_every_file_and_reports_mismatches(day, monkeypatch):
    """Review F2: periodic read-only full byte audit of one published commit."""
    from kapa_runtime.releases.audit import audit_remote

    settings, api = day
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    pins = final_state(settings, api)
    commits = len(api.commits)
    for repo, pin in pins.items():
        start = len(api.downloads)
        report = audit_remote(settings, repo=repo, revision=pin, api=api)
        assert report["state"] == "passed" and report["release_id"] == "day"
        assert {
            f for r, rev, f in api.downloads[start:] if (r, rev) == (repo, pin)
        } == set(api.history[(repo, pin)])
        assert report["audited"] == report["files"] == len(api.history[(repo, pin)])
    public = "owner/data"
    pin = pins[public]
    tree = api.history[(public, pin)]
    name = sorted(n for n in tree if n.endswith(".parquet"))[0]
    tree[name] = tree[name][:-1] + bytes([tree[name][-1] ^ 1])
    report = audit_remote(settings, repo=public, revision=pin, api=api, restart=True)
    assert report["state"] == "failed"
    assert [m["path"] for m in report["mismatches"]] == [name]
    assert (
        report["lfs_metadata_mismatches"] == []
    )  # The fake Hub reports honest metadata here.
    assert len(api.commits) == commits  # Read-only.
    with pytest.raises(a.p.PipelineError, match="audit_revision_not_published"):
        audit_remote(settings, repo=public, revision="f" * 40, api=api)
    with pytest.raises(a.p.PipelineError, match="audit_repo_not_configured"):
        audit_remote(settings, repo="owner/other", revision=pin, api=api)


def test_audit_remote_flags_forged_metadata_and_resumes(day, monkeypatch):
    from kapa_runtime.releases.audit import audit_remote

    settings, api = day
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    pin = final_state(settings, api)[STAGE]
    tree = api.history[(STAGE, pin)]
    name = sorted(n for n in tree if n.endswith(".parquet"))[0]
    honest = hashlib.sha256(tree[name]).hexdigest()
    info = api.get_paths_info

    def forged(repo_id, paths, **kwargs):
        result = info(repo_id, paths, **kwargs)
        for entry in result:
            if (repo_id, kwargs.get("revision"), entry.path) == (STAGE, pin, name):
                entry.lfs = {"sha256": "0" * 64, "size": entry.size}
        return result

    monkeypatch.setattr(api, "get_paths_info", forged)
    # Interrupt after two files: the rerun reads only what was not yet hashed.
    download = api.hf_hub_download
    seen = []

    def interrupted(*args, **kwargs):
        if len(seen) == 2:
            raise Stop()
        seen.append(args)
        return download(*args, **kwargs)

    monkeypatch.setattr(api, "hf_hub_download", interrupted)
    with pytest.raises(Stop):
        audit_remote(settings, repo=STAGE, revision=pin, api=api)
    monkeypatch.setattr(api, "hf_hub_download", download)
    start = len(api.downloads)
    report = audit_remote(settings, repo=STAGE, revision=pin, api=api)
    resumed = [f for r, rev, f in api.downloads[start:] if (r, rev) == (STAGE, pin)]
    assert 0 < len(resumed) < len(tree) and report["audited"] == len(tree)
    assert report["state"] == "failed" and report["mismatches"] == []
    assert report["lfs_metadata_mismatches"] == [
        dict(path=name, lfs_sha256="0" * 64, actual_sha256=honest)
    ]


@pytest.mark.parametrize("state,code", [("passed", 0), ("failed", 1), ("partial", 1)])
def test_audit_remote_cli(setup, monkeypatch, state, code):
    from kapa_runtime import cli
    from kapa_runtime.releases import audit

    calls = []
    monkeypatch.setattr(cli.RuntimeSettings, "load", lambda *args: setup)
    monkeypatch.setattr(
        audit,
        "audit_remote",
        lambda settings, **kw: (calls.append(kw) or {"state": state}),
    )
    assert (
        cli.main(["audit-remote", "--repo", "owner/data", "--revision", "a" * 40])
        == code
    )
    assert calls == [
        dict(repo="owner/data", revision="a" * 40, release_id=None, restart=False)
    ]


def test_audit_remote_resolves_v2_partition_inventory(day):
    """Codex P2: a v2 manifest lists only metadata files; partitions come from the resolver."""
    from kapa_runtime.releases.audit import audit_remote

    settings, api = day
    v2 = a.p._read_manifest(settings.manifests_dir / "A.json")
    assert v2["schema_version"] == "kapa-runtime-release/2"
    repo, pin = (
        v2["hugging_face_revisions"][0]["repo_id"],
        v2["hugging_face_revisions"][0]["commit_sha"],
    )
    partitions = {f["path"] for p in v2["selected_partitions"] for f in p["files"]}
    assert partitions and not partitions & {f["path"] for f in v2["files"]}
    start = len(api.downloads)
    report = audit_remote(settings, repo=repo, revision=pin, release_id="A", api=api)
    assert report["state"] == "passed", report
    assert partitions <= {
        f for r, rev, f in api.downloads[start:] if (r, rev) == (repo, pin)
    }
    tree = api.history[(repo, pin)]
    name = sorted(partitions)[0]
    tree[name] = tree[name][:-1] + bytes([tree[name][-1] ^ 1])
    report = audit_remote(settings, repo=repo, revision=pin, release_id="A", api=api)
    assert report["state"] == "failed" and [
        m["path"] for m in report["mismatches"]
    ] == [name]


def test_audit_remote_starts_a_new_cycle_after_a_completed_run(day):
    """Codex P2: a completed audit never makes the next periodic run transfer nothing."""
    from kapa_runtime.releases.audit import audit_remote

    settings, api = day
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    pin = final_state(settings, api)[STAGE]
    first = audit_remote(settings, repo=STAGE, revision=pin, api=api)
    assert first["state"] == "passed" and not first["resumed"]
    tree = api.history[(STAGE, pin)]
    name = sorted(n for n in tree if n.endswith(".parquet"))[0]
    tree[name] = tree[name][:-1] + bytes([tree[name][-1] ^ 1])
    second = audit_remote(settings, repo=STAGE, revision=pin, api=api)
    assert not second["resumed"] and second["run_id"] != first["run_id"]
    assert second["transferred"] == len(tree)
    assert second["state"] == "failed" and [
        m["path"] for m in second["mismatches"]
    ] == [name]


def test_audit_remote_requires_bound_gitattributes(day):
    """Codex P2: a ledger-bound attributes digest makes .gitattributes a required path."""
    import json
    from kapa_runtime.releases.audit import audit_remote

    settings, api = day
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    pin = final_state(settings, api)[STAGE]
    assert ".gitattributes" not in api.history[(STAGE, pin)]
    with StateStore(settings.state_db) as store:
        store._connection.execute(
            "INSERT OR REPLACE INTO repository_evidence VALUES (?,?)",
            (STAGE, json.dumps({"gitattributes_sha256": "a" * 64})),
        )
    report = audit_remote(settings, repo=STAGE, revision=pin, api=api)
    assert report["state"] == "failed" and report["missing_paths"] == [".gitattributes"]


def test_audit_remote_uses_fallback_metadata_for_lfs_comparison(day, monkeypatch):
    """Codex P2: when batched metadata fails, the per-path entry is still compared."""
    from kapa_runtime.releases.audit import audit_remote

    settings, api = day
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    pin = final_state(settings, api)[STAGE]
    tree = api.history[(STAGE, pin)]
    name = sorted(n for n in tree if n.endswith(".parquet"))[0]
    info = api.get_paths_info

    def flaky(repo_id, paths, **kwargs):
        if len(paths) > 1:
            raise RuntimeError("synthetic batch metadata failure")
        result = info(repo_id, paths, **kwargs)
        for entry in result:
            if (repo_id, kwargs.get("revision"), entry.path) == (STAGE, pin, name):
                entry.lfs = {"sha256": "0" * 64, "size": entry.size}
        return result

    monkeypatch.setattr(api, "get_paths_info", flaky)
    report = audit_remote(settings, repo=STAGE, revision=pin, api=api)
    assert report["state"] == "failed"
    assert [m["path"] for m in report["lfs_metadata_mismatches"]] == [name]


def _batchless_api():
    """LfsApi whose batched metadata call fails; per-path calls still succeed."""
    from test_verification_cache import LfsApi

    class Api(LfsApi):
        def get_paths_info(self, repo_id, paths, **kwargs):
            if len(paths) > 1:
                raise RuntimeError("synthetic batch metadata failure")
            return super().get_paths_info(repo_id, paths, **kwargs)

    return Api()


@pytest.mark.parametrize("size", [1, 2])
def test_forced_samples_survive_a_failed_metadata_batch(tmp_path, size):
    """Codex P2: fallback per-path LFS metadata keeps paths eligible for sampling.

    Before the fix the failed batch left every path out of the sample set while
    the download preflight still proved them from cached bytes with the
    per-path LFS claim: zero real transfers instead of K.
    """
    from test_verification_cache import commit, manifest, writer

    api = _batchless_api()
    api.create_repo("owner/data", private=True)
    files = {f"data/{i:02}.json": str(i).encode() for i in range(10)}
    first = commit(api, files)
    old = manifest(files, first)
    assert writer(api, tmp_path).verify(first, old, tmp_path / "wire").passed
    second = commit(api, files)
    sampled = writer(api, tmp_path, samples=size)
    api.downloads.clear()
    assert sampled.verify(
        second, manifest(files, second), tmp_path / "wire", previous_files=old["files"]
    ).passed
    names = {name for _, revision, name in api.downloads if revision == second}
    assert len(names) == size and names == sampled._unchanged_sample(
        second, set(files), "verify"
    )


def test_fresh_adoption_with_a_failed_metadata_batch_still_samples(tmp_path):
    """Adoption keeps the metadata proof and its K probes when only the batch fails."""
    from test_verification_cache import commit, writer

    api = _batchless_api()
    api.create_repo("owner/data", private=True)
    files = {f"data/{i:02}.json": str(i).encode() for i in range(10)}
    sha = commit(api, files)
    w = writer(api, tmp_path, samples=2)
    api.downloads.clear()
    assert w._verify_inventory_fresh(sha, files, tmp_path / "wire", set(files)) is None
    names = {name for _, revision, name in api.downloads if revision == sha}
    assert names == w._unchanged_sample(sha, set(files), "adopt") and len(names) == 2


@pytest.mark.parametrize("migration", ["kapanet-dev"], indirect=True)
def test_audit_remote_resolves_attributes_through_the_historical_alias(day):
    """Codex Security: a digest bound only under the pre-rename ID still binds the repo."""
    import json
    from kapa_runtime.releases.audit import audit_remote

    settings, api = day
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    stage = "kapanet-dev/data-staging"
    pin = final_state(settings, api)[stage]
    assert ".gitattributes" not in api.history[(stage, pin)]
    with StateStore(settings.state_db) as store:
        store._connection.execute(
            "DELETE FROM repository_evidence WHERE repo_id=?", (stage,)
        )
        store._connection.execute(
            "INSERT OR REPLACE INTO repository_evidence VALUES (?,?)",
            ("pacappkor/data-staging", json.dumps({"gitattributes_sha256": "a" * 64})),
        )
    report = audit_remote(settings, repo=stage, revision=pin, api=api)
    assert report["state"] == "failed" and report["missing_paths"] == [".gitattributes"]
    # The two IDs disagreeing is refused, not resolved by picking one.
    with StateStore(settings.state_db) as store:
        store._connection.execute(
            "INSERT OR REPLACE INTO repository_evidence VALUES (?,?)",
            (stage, json.dumps({"gitattributes_sha256": None})),
        )
    with pytest.raises(a.p.PipelineError, match="audit_attributes_evidence_conflict"):
        audit_remote(settings, repo=stage, revision=pin, api=api)
    # No evidence under either ID: the audit fails closed instead of skipping.
    with StateStore(settings.state_db) as store:
        store._connection.execute("DELETE FROM repository_evidence")
    report = audit_remote(settings, repo=stage, revision=pin, api=api)
    assert report["state"] == "failed" and report["gitattributes"] == "unbound"


def _v2_retaining_a_historical_partition(settings):
    """r1 publishes a contract_month=9 partition; the later r2 retains it without listing it."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from publication_fixture import seal_publication
    from test_pipeline import collected
    from test_public_promotion import MultiRepoApi
    from kapa_runtime.releases.manifest import dump_manifest, load_manifest
    from kapa_runtime.storage.parquet import schema_for

    p = a.p
    collected(settings)
    p.build(settings, release_id="r1")
    api = MultiRepoApi()
    p.publish(settings, release_id="r1", api=api)
    manifest_path = p._manifest_path(settings, "r1")
    old = load_manifest(manifest_path)
    old["data_schema_version"] = "kapa-runtime-data/1"
    partition = next(f for f in old["files"] if f["path"].endswith(".parquet"))
    previous_path = partition["path"]
    partition["path"] = previous_path.replace("contract_month=10", "contract_month=9")
    snapshot = settings.snapshots_dir / "r1"
    for entry in old["files"]:
        if entry["path"].endswith(".parquet"):
            path = snapshot / (previous_path if entry is partition else entry["path"])
            table = pq.read_table(
                pa.BufferReader(path.read_bytes())
            ).replace_schema_metadata(schema_for("kapa-runtime-data/1").metadata)
            target = snapshot / entry["path"]
            target.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(table, target)
            if target != path:
                path.unlink()
            payload = target.read_bytes()
            entry["sha256"] = hashlib.sha256(payload).hexdigest()
            api.repos["owner/data"]["files"][entry["path"]] = payload
    dump_manifest(old, manifest_path)
    seal_publication(settings, old)
    dump_manifest(old, settings.active_manifest)
    api.history[("owner/data", api.repos["owner/data"]["sha"])] = dict(
        api.repos["owner/data"]["files"]
    )
    collected(settings, "r2")
    p.build(settings, release_id="r2")
    assert p.publish(settings, release_id="r2", api=api)["state"] == "published"
    return api, partition["path"]


def test_audit_remote_includes_historical_retained_partitions(settings):
    """Codex P2: a v1/v2 publication that retains older partitions audits as healthy,
    and the retained bytes are checked against their trusted owner hashes."""
    from kapa_runtime.releases.audit import audit_remote
    from kapa_runtime.releases.manifest_v2 import resolve_snapshot_inventory

    api, historical = _v2_retaining_a_historical_partition(settings)
    m = a.p._read_manifest(a.p._manifest_path(settings, "r2"))
    assert (
        m["schema_version"] != "kapa-runtime-release/3"
    )  # A v1/v2 (resolver) inventory.
    ref = m["hugging_face_revisions"][0]
    repo, pin = ref["repo_id"], ref["commit_sha"]
    own = {
        e["path"]
        for e in resolve_snapshot_inventory(
            m, lambda name: (settings.snapshots_dir / "r2" / name).read_bytes()
        )
    }
    tree = api.history[(repo, pin)]
    assert historical in tree and historical not in own  # Retained, not listed by r2.
    commits = len(api.commits)
    report = audit_remote(settings, repo=repo, revision=pin, release_id="r2", api=api)
    assert report["state"] == "passed", report
    assert report["unlisted_paths"] == [] and report["audited"] == report[
        "files"
    ] == len(tree)
    tree[historical] = tree[historical][:-1] + bytes([tree[historical][-1] ^ 1])
    report = audit_remote(settings, repo=repo, revision=pin, release_id="r2", api=api)
    assert report["state"] == "failed" and [
        x["path"] for x in report["mismatches"]
    ] == [historical]
    assert report["unlisted_paths"] == [] and len(api.commits) == commits  # Read-only.
