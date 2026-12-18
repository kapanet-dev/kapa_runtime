# SPDX-License-Identifier: AGPL-3.0-only
"""Kill/resume of an S batch publication with HF-like LFS metadata (offline)."""

from collections import Counter
import hashlib

from huggingface_hub import CommitOperationAdd
import pytest

from kapa_runtime import accumulation as a
from kapa_runtime.credentials import Secret
from kapa_runtime.releases import layout_s as s, publish_s
from kapa_runtime.releases.batch import (
    _inventory_key,
    _load,
    _verified_receipt,
    publish_batch,
)
from kapa_runtime.releases.hf import _HubWriter
from kapa_runtime.releases.verification import VerificationSession
from kapa_runtime.storage.state import StateStore
from test_layout_s_gates import _cutover, _real_scope
from test_layout_s import (
    NOW,
    client,
    migration as _migration_fixture,
    setup as _setup_fixture,
)

migration = _migration_fixture
setup = _setup_fixture


class Stop(BaseException):
    """A process kill: not an Exception, so no runtime handler absorbs it."""


@pytest.fixture
def day(migration, monkeypatch):
    settings, api = _cutover(migration)
    _real_scope(settings, monkeypatch, codes=("11110",), start="202611", cap=1)
    with client() as http:
        assert (
            a.collect_batch(settings, job_id="day", client=http, clock=lambda: NOW)[
                "state"
            ]
            == "validated"
        )

    def writer(settings, api=None, *, staging=False, **kwargs):
        # The production publisher shape: a disk verification cache per invocation.
        return _HubWriter(
            api,
            settings.hf_namespace,
            a.p._market_repo_name(settings, staging=staging),
            role="market",
            expected_visibility="private" if staging else "public",
            terms_evidence=a._terms(a.p._policy(settings)),
            restoration=kwargs.get("restoration"),
            secret_values=lambda: [Secret("TESTKEY-not-real")],
            verification_session=VerificationSession(
                settings.cache_dir / "verified-content"
            ),
        )

    monkeypatch.setattr(a.p, "_publisher", writer)

    original = api.get_paths_info

    def info(repo_id, paths, **kwargs):
        # HF stores Parquet in LFS/Xet and reports its SHA-256; small text is git.
        result = original(repo_id, paths, **kwargs)
        for entry in result:
            if entry.path.endswith(".parquet"):
                body = api.history[(repo_id, kwargs["revision"])][entry.path]
                entry.lfs = {
                    "sha256": hashlib.sha256(body).hexdigest(),
                    "size": len(body),
                }
        return result

    api.get_paths_info = info
    return settings, api


def kill_once(monkeypatch, target, name, *, after=False):
    original = getattr(target, name)
    fired = []

    def wrapper(*args, **kwargs):
        if not fired:
            fired.append(True)
            if after:
                original(*args, **kwargs)
            raise Stop()
        return original(*args, **kwargs)

    monkeypatch.setattr(target, name, wrapper)
    return lambda: monkeypatch.setattr(target, name, original)


def kill_commit(monkeypatch, api, repo, *, after):
    original = api.create_commit

    def commit(repo_id, **kwargs):
        if repo_id == repo:
            api.create_commit = original
            if after:
                original(repo_id, **kwargs)
            raise Stop()
        return original(repo_id, **kwargs)

    api.create_commit = commit


def final_state(settings, api):
    final = a.p._read_manifest(settings.manifests_dir / "day.json")
    root = settings.snapshots_dir / "day"
    expected = {ref["path"]: ref["sha256"] for ref in s.inventory(final)}
    expected["manifests/release.json"] = hashlib.sha256(
        (root / "manifests/release.json").read_bytes()
    ).hexdigest()
    pins = {
        final["staging_revision"]["repo_id"]: final["staging_revision"]["commit_sha"],
        final["hugging_face_revisions"][0]["repo_id"]: final["hugging_face_revisions"][
            0
        ]["commit_sha"],
    }
    for repo, pin in pins.items():
        assert api.repos[repo]["sha"] == pin
        assert {
            n: hashlib.sha256(b).hexdigest()
            for n, b in api.history[(repo, pin)].items()
        } == expected
    with StateStore(settings.state_db) as store:
        assert store.get_release("day")["state"] == "published"
        assert (
            store._connection.execute(
                "SELECT state FROM collection_jobs WHERE job_id='day'"
            ).fetchone()[0]
            == "published"
        )
        assert _load(store, "day") is None
    return pins


def downloads(api, start):
    return api.downloads[start:]


def _rank(repo, sha, names, k=2, purpose="verify"):
    """The writer's deterministic forced-sample ranking (ADR-0011 item 8, ADR-0017 purpose seed)."""
    return set(
        sorted(
            names,
            key=lambda n: (
                hashlib.sha256(f"{repo}\0{sha}\0{purpose}\0{n}".encode()).digest(),
                n,
            ),
        )[:k]
    )


def _samples(repo, sha, names, k=2):
    """Forced samples of one destination commit: adoption and verify probe independently."""
    return _rank(repo, sha, names, k, "adopt") | _rank(repo, sha, names, k, "verify")


def _unchanged(api, repo, parent, pin):
    old, new = api.history[(repo, parent)], api.history[(repo, pin)]
    return {n for n, b in new.items() if n.endswith(".parquet") and old.get(n) == b}


def test_fresh_run_downloads_only_changed_non_lfs_and_samples(day):
    settings, api = day
    commits, start = len(api.commits), len(api.downloads)
    parents = {
        repo: api.repos[repo]["sha"] for repo in ("owner/data-staging", "owner/data")
    }
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    pins = final_state(settings, api)
    assert len(api.commits) == commits + 2
    fresh = downloads(api, start)
    for repo, pin in pins.items():
        tree = api.history[(repo, pin)]
        unchanged = _unchanged(api, repo, parents[repo], pin)
        assert unchanged, "the fixture must keep an unchanged LFS file"
        non_lfs = {n for n in tree if not n.endswith(".parquet")}
        changed = set(tree) - unchanged - non_lfs
        assert changed
        read = [f for r, rev, f in fresh if (r, rev) == (repo, pin)]
        # ADR-0015: new bytes once at each destination commit; parent-verified
        # unchanged bytes by pinned metadata, except the forced samples.
        assert set(read) == changed | non_lfs | _samples(repo, pin, unchanged)
        assert all(n == 1 for f, n in Counter(read).items() if f in changed)
    with StateStore(settings.state_db) as store:
        recorded = {
            (r[0], r[1])
            for r in store._connection.execute(
                "SELECT repo_id,commit_sha FROM verified_downloads"
            )
        }
    assert set(pins.items()) <= recorded


def _after_staging_commit(api, mutate):
    """Run ``mutate(sha, tree, unchanged)`` once right after the first staging commit."""
    stage = "owner/data-staging"
    original = api.create_commit
    state = {}

    def commit(repo_id, **kwargs):
        parent = api.repos[repo_id]["sha"]
        result = original(repo_id, **kwargs)
        if repo_id == stage and not state:
            state["sha"] = result.oid
            mutate(
                state,
                api.history[(repo_id, result.oid)],
                _unchanged(api, repo_id, parent, result.oid),
            )
            api.repos[repo_id]["files"].update(api.history[(repo_id, result.oid)])
        return result

    api.create_commit = commit
    original_info = api.get_paths_info

    def info(repo_id, paths, **kwargs):
        result = original_info(repo_id, paths, **kwargs)
        if (
            repo_id == stage
            and kwargs.get("revision") == state.get("sha")
            and "lfs" in state
        ):
            for entry in result:
                if entry.path == state["name"]:
                    entry.size, entry.lfs = state["lfs"]["size"], dict(state["lfs"])
        return result

    api.get_paths_info = info
    return state


def _full_comparisons(monkeypatch):
    full = []
    original = _HubWriter._check_inventory

    def spy(self, sha, payloads, cache_dir, *, inspect_content):
        full.append((self.repo_id, sha))
        return original(self, sha, payloads, cache_dir, inspect_content=inspect_content)

    monkeypatch.setattr(_HubWriter, "_check_inventory", spy)
    return full


def test_tampered_unchanged_path_with_honest_metadata_is_repaired(day, monkeypatch):
    settings, api = day
    stage = "owner/data-staging"

    def tamper(state, tree, unchanged):
        # Honest metadata for the served bytes contradicts the parent evidence.
        name = sorted(unchanged)[0]
        state.update(name=name, original=tree[name])
        tree[name] = tree[name][:-1] + bytes([tree[name][-1] ^ 1])

    state = _after_staging_commit(api, tamper)
    full = _full_comparisons(monkeypatch)
    commits = len(api.commits)
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    # The unchanged full physical comparison confirmed the mismatch and the
    # existing forward repair rewrote the frozen bytes in a further commit.
    assert (stage, state["sha"]) in full
    pins = final_state(settings, api)
    assert pins[stage] != state["sha"] and len(api.commits) == commits + 3
    for repo, pin in pins.items():
        assert api.history[(repo, pin)][state["name"]] == state["original"]


def test_tampered_sampled_path_with_forged_metadata_is_detected(day, monkeypatch):
    settings, api = day
    stage, public = "owner/data-staging", "owner/data"

    def tamper(state, tree, unchanged):
        # A writer forging the old SHA-256 and size (outside the ADR-0011 trust
        # model) is caught by the forced sample, never accepted silently.
        name = sorted(_rank(stage, state["sha"], unchanged, 1, "adopt"))[0]
        body = tree[name]
        state.update(
            name=name,
            lfs={"sha256": hashlib.sha256(body).hexdigest(), "size": len(body)},
        )
        tree[name] = body[:-1] + bytes([body[-1] ^ 1])

    state = _after_staging_commit(api, tamper)
    full = _full_comparisons(monkeypatch)
    public_head = api.repos[public]["sha"]
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        publish_batch(settings, job_id="day", api=api)
    # Detected by the sample and confirmed by the full byte comparison. The
    # forward repair's delta planner trusts the same forged metadata (ADR-0011
    # item 3), so the bounded repair cannot clear it and the job stops for the
    # operator; nothing was promoted to the public repository.
    assert (stage, state["sha"]) in full
    assert api.repos[public]["sha"] == public_head
    with StateStore(settings.state_db) as store:
        assert _load(store, "day")["staging"].get("damaged_sha") == state["sha"]


def test_disagreeing_metadata_with_intact_bytes_falls_back_without_repair(
    day, monkeypatch
):
    settings, api = day
    stage = "owner/data-staging"

    def lie(state, tree, unchanged):
        name = sorted(unchanged)[0]
        state.update(name=name, lfs={"sha256": "0" * 64, "size": len(tree[name])})

    state = _after_staging_commit(api, lie)
    full = _full_comparisons(monkeypatch)
    commits = len(api.commits)
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    # Contradictory metadata confers no proof: the byte comparison ran, found
    # identical bytes and the publication finished without a repair commit.
    assert (stage, state["sha"]) in full
    pins = final_state(settings, api)
    assert pins[stage] == state["sha"] and len(api.commits) == commits + 2


@pytest.mark.parametrize(
    "point",
    [
        "staging-before-commit",
        "staging-after-commit",
        "public-before-commit",
        "public-after-commit",
        "after-staging-receipt",
        "after-final-receipt",
    ],
)
def test_kill_and_resume_is_lossless(day, monkeypatch, point):
    settings, api = day
    commits = len(api.commits)
    stage, public = "owner/data-staging", "owner/data"
    parents = {repo: api.repos[repo]["sha"] for repo in (stage, public)}

    def restore():
        return None

    if point.endswith("commit"):
        repo = stage if point.startswith("staging") else public
        kill_commit(monkeypatch, api, repo, after=point.endswith("after-commit"))
    elif point == "after-staging-receipt":
        restore = kill_once(monkeypatch, publish_s, "_verified_promotion")
    else:
        restore = kill_once(monkeypatch, publish_s, "finalize_retirements")
    with pytest.raises(Stop):
        publish_batch(settings, job_id="day", api=api)
    restore()
    landed = len(api.commits) - commits
    with StateStore(settings.state_db) as store:
        journal = _load(store, "day")
    receipts = {
        r["repo"]: r["sha"] for r in (journal or {}).get("verified_receipts", [])
    }
    rechecked = []
    metadata = _HubWriter._verify_inventory_metadata

    def spy(self, sha, payloads, cache_dir):
        rechecked.append((self.repo_id, sha))
        return metadata(self, sha, payloads, cache_dir)

    monkeypatch.setattr(_HubWriter, "_verify_inventory_metadata", spy)
    start = len(api.downloads)
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    pins = final_state(settings, api)
    # No duplicate remote commit: exactly one write per destination overall.
    assert len(api.commits) == commits + 2 and landed <= 2
    resumed = downloads(api, start)
    for repo, pin in pins.items():
        # A destination commit is read at most once, and only if no receipt names
        # it, apart from the forced samples (adoption and verify each probe K).
        samples = _samples(repo, pin, _unchanged(api, repo, parents[repo], pin))
        assert not [
            k
            for k, n in Counter(resumed).items()
            if n > 1 and k[:2] == (repo, pin) and k[2] not in samples
        ]
    for repo, sha in receipts.items():
        # A receipted commit is never re-read file by file after the restart
        # (verify's forced samples bypass receipts by design, ADR-0011 item 8).
        samples = _samples(repo, sha, _unchanged(api, repo, parents[repo], sha))
        assert sha == pins[repo] and not [
            d for d in resumed if d[:2] == (repo, sha) and d[2] not in samples
        ]
    if point in (
        "after-staging-receipt",
        "public-before-commit",
        "public-after-commit",
    ):
        # Only the receipted staging commit takes the metadata recheck.
        assert set(receipts) == {stage} and rechecked == [(stage, receipts[stage])]
    elif point != "after-final-receipt":
        assert not receipts and not rechecked
    if point == "after-final-receipt":
        assert set(receipts) == {stage, public} and resumed == []


def test_receipt_is_bound_to_repo_commit_and_inventory():
    journal = {
        "verified_receipts": [
            dict(
                phase="staging",
                repo="o/r",
                sha="1" * 40,
                inventory_digest=_inventory_key({"a": b"x"}),
            )
        ]
    }
    assert _verified_receipt(journal, "o/r", "1" * 40, {"a": b"x"})
    assert not _verified_receipt(journal, "o/r", "2" * 40, {"a": b"x"})
    assert not _verified_receipt(journal, "o/other", "1" * 40, {"a": b"x"})
    assert not _verified_receipt(journal, "o/r", "1" * 40, {"a": b"y"})
    assert not _verified_receipt(journal, "o/r", "1" * 40, {"a": b"x", "b": b"x"})


def test_receipt_never_bypasses_a_moved_head(day, monkeypatch):
    settings, api = day
    restore = kill_once(monkeypatch, publish_s, "_verified_promotion")
    with pytest.raises(Stop):
        publish_batch(settings, job_id="day", api=api)
    restore()
    api.create_commit(
        "owner/data-staging",
        operations=[
            CommitOperationAdd(path_in_repo="README.md", path_or_fileobj=b"foreign")
        ],
    )
    commits = len(api.commits)
    with pytest.raises(a.p.PipelineError, match="layout_s_operator_review_required"):
        publish_batch(settings, job_id="day", api=api)
    assert len(api.commits) == commits
    with StateStore(settings.state_db) as store:
        assert _load(store, "day")["operator_review"] == {
            "reason": "destination_head_changed"
        }


def test_receipt_never_accepts_changed_remote_content(day, monkeypatch):
    settings, api = day
    restore = kill_once(monkeypatch, publish_s, "_verified_promotion")
    with pytest.raises(Stop):
        publish_batch(settings, job_id="day", api=api)
    restore()
    with StateStore(settings.state_db) as store:
        journal = _load(store, "day")
    stage = journal["staging"]["sha"]
    tree = api.history[("owner/data-staging", stage)]
    name = next(n for n in sorted(tree) if n.startswith("data/releases/"))
    # Simulate the remote serving different bytes (and honest metadata for them)
    # at the receipted commit. The metadata recheck must not pass it.
    original_bytes = tree[name]
    tree[name] = original_bytes + b"tampered"
    checked = []
    original = _HubWriter._check_inventory

    def full(self, sha, payloads, cache_dir, *, inspect_content):
        checked.append((self.repo_id, sha))
        return original(self, sha, payloads, cache_dir, inspect_content=inspect_content)

    monkeypatch.setattr(_HubWriter, "_check_inventory", full)
    commits = len(api.commits)
    assert publish_batch(settings, job_id="day", api=api)["state"] == "published"
    # The receipt did not accept it: the full physical comparison confirmed the
    # difference and the existing forward repair rewrote the frozen bytes.
    assert ("owner/data-staging", stage) in checked
    pins = final_state(settings, api)
    assert pins["owner/data-staging"] != stage and len(api.commits) == commits + 2
    for repo, pin in pins.items():
        assert api.history[(repo, pin)][name] == original_bytes


def test_fresh_run_still_enforces_destination_parent(day):
    settings, api = day
    api.create_commit(
        "owner/data-staging",
        operations=[
            CommitOperationAdd(path_in_repo="unowned.txt", path_or_fileobj=b"foreign")
        ],
    )
    commits = len(api.commits)
    with pytest.raises((a.p.PipelineError, ValueError)):
        publish_batch(settings, job_id="day", api=api)
    assert len(api.commits) == commits
