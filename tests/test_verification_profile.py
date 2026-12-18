# SPDX-License-Identifier: AGPL-3.0-only
"""Deterministic, network-free verification-kernel profile.

Run with pytest -s to print per-phase download / SHA-256 byte / decoded row
counts. This isolates the production publication and activation kernels, not
provider collection, origin-ledger resolution, network latency or query scans.
Each inventory contains N distinct one-row Parquet files, with two new files.
The steady-state content cache is warmed by the preceding verified publication.
"""

import hashlib
import json
import os
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kapa_runtime import pipeline as p
from kapa_runtime.credentials import Secret
from kapa_runtime.releases import hf
from kapa_runtime.releases.spool import Spool, inventory_digest
from kapa_runtime.releases.verification import VerificationSession
from kapa_runtime.storage.parquet import SCHEMA, _row
from test_parquet import record
from test_verification_cache import LfsApi, commit, manifest
from datetime import date
from pathlib import Path
import shutil

import httpx
from huggingface_hub import CommitOperationAdd

from kapa_runtime import accumulation as a
from kapa_runtime.releases import layout_s as s
from kapa_runtime.releases.batch import publish_batch
from kapa_runtime.releases.manifest import GITHUB_ORG, dump_manifest, manifest_digest
from kapa_runtime.releases.manifest_v2 import coverage_for_partitions, key, KEY
from kapa_runtime.storage.parquet import schema_for
from kapa_runtime.storage.state import StateStore
from test_layout_s import (
    NOW,
    candidate,
    migration as _migration_fixture,
    setup as _setup_fixture,
)
from test_layout_s_gates import _cutover, _real_scope
from test_manifest_v2 import partitions, root as v2_root

pytestmark = pytest.mark.slow
migration = _migration_fixture
setup = _setup_fixture


class Counters:
    def __init__(self, monkeypatch):
        self.bytes = self.rows = 0
        original_hash = hashlib.sha256
        original_reader = pq.ParquetFile
        original_read_partition = p.read_partition
        owner = self

        class Hash:
            def __init__(self, data=b"", **kwargs):
                owner.bytes += len(data)
                self.inner = original_hash(data, **kwargs)

            def update(self, data):
                owner.bytes += len(data)
                self.inner.update(data)

            def __getattr__(self, name):
                return getattr(self.inner, name)

        class Reader:
            def __init__(self, *args, **kwargs):
                self.inner = original_reader(*args, **kwargs)

            def iter_batches(self, *args, **kwargs):
                for batch in self.inner.iter_batches(*args, **kwargs):
                    owner.rows += batch.num_rows
                    yield batch

            def __getattr__(self, name):
                return getattr(self.inner, name)

        def read_partition(*args, **kwargs):
            rows = original_read_partition(*args, **kwargs)
            owner.rows += len(rows)
            return rows

        monkeypatch.setattr(hashlib, "sha256", Hash)
        monkeypatch.setattr(pq, "ParquetFile", Reader)
        monkeypatch.setattr(p, "read_partition", read_partition)


def profile(tmp_path, monkeypatch, count, *, optimized=True, module=hf):
    """The optional module also permits profiling the unmodified base revision."""
    api = LfsApi()
    # Hash computation on the fake server is not client-side verification work.
    server_hash = hashlib.sha256

    def metadata(repo, paths, *, revision, expand, **kwargs):
        assert expand is True
        api.metadata_calls.append((repo, revision, tuple(paths)))
        return [
            SimpleNamespace(
                path=name,
                size=len(api.history[(repo, revision)][name]),
                lfs=SimpleNamespace(
                    sha256=server_hash(api.history[(repo, revision)][name]).hexdigest(),
                    size=len(api.history[(repo, revision)][name]),
                ),
            )
            for name in paths
        ]

    api.get_paths_info = metadata
    for repo, private in [("owner/data", False), ("owner/data-staging", True)]:
        api.create_repo(repo, private=private)
    files = {}
    root = tmp_path / "snapshots" / "r1"
    for index in range(count):
        stream = pa.BufferOutputStream()
        table = pa.Table.from_pylist(
            [_row(record(f"{index:05}", extra={}))], schema=SCHEMA
        )
        pq.write_table(table, stream, compression="zstd")
        name = f"data/part-{index:05}.parquet"
        files[name] = stream.getvalue().to_pybytes()
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(files[name])
    old_files = dict(list(files.items())[:-2])
    public_parent = commit(api, old_files)
    staging_parent = commit(api, old_files, "owner/data-staging")
    old = manifest(old_files, public_parent, rows=1)
    session = VerificationSession(tmp_path / "verified") if optimized else None

    def make(staging=False, session=session):
        kwargs = dict(
            role="market",
            expected_visibility="private" if staging else "public",
            secret_values=lambda: [Secret("TESTKEY-not-real")],
            terms_evidence={
                "sale": dict(
                    terms_reviewed=True, terms_basis="Synthetic fixture review"
                )
            },
        )
        if optimized:
            kwargs["verification_session"] = session
            kwargs["unchanged_sample_size"] = (
                0  # Isolate cache kernels from bounded probes.
            )
        w = module._HubWriter(
            api, "owner", "data-staging" if staging else "data", **kwargs
        )
        # Compatibility adapters let the SAME driver measure the pre-change writer.
        if not hasattr(w, "_download"):
            w._download = (
                lambda name, revision, cache, digest=None, **kw: module.download_bytes(
                    api,
                    w.repo_id,
                    name,
                    revision=revision,
                    cache_dir=cache,
                    token=w._read_token,
                )
            )
            w._inspect = lambda payload, name, schema_version="kapa-runtime-data/2": (
                module.scan_secret_payload(
                    payload, name, w.secret_values(), schema_version=schema_version
                ),
                pq.read_metadata(pa.BufferReader(payload)).num_rows
                if name.endswith(".parquet")
                else 0,
            )[1]
            w._prefetch_metadata = lambda *args: None
        return w

    public, staging = make(), make(True)
    cache = tmp_path / "wire"
    # Prior publication's disk blobs survive, but its in-memory receipts do not.
    assert public.verify(public_parent, old, cache).passed
    if optimized:
        session.pins.clear()
        session.downloaded.clear()
        session.inspections.clear()
    counters = Counters(monkeypatch)
    result = {}

    def phase(name, action):
        before = (len(api.downloads), counters.bytes, counters.rows)
        value = action()
        result[name] = dict(
            downloads=len(api.downloads) - before[0],
            bytes_hashed=counters.bytes - before[1],
            rows_read=counters.rows - before[2],
        )
        return value

    candidate = manifest(files, public_parent, rows=1)
    phase("publish.local-pre", lambda: p._verify_local(root, candidate))
    report = phase(
        "publish.baseline-verify",
        lambda: public.verify(public_parent, old, cache, previous_files=old["files"]),
    )
    assert report.passed

    def freeze():
        for name, digest, _ in report.verified_inventory:
            value = public._download(name, public_parent, cache, digest, unchanged=True)
            assert hashlib.sha256(value).hexdigest() == digest

    phase("publish.baseline-freeze", freeze)
    phase(
        "publish.stage-plan", lambda: staging._delta_plan(files, staging_parent, cache)
    )
    phase(
        "publish.public-plan", lambda: public._delta_plan(files, public_parent, cache)
    )
    spool = Spool(tmp_path / "publication-spool")
    descriptors = phase("publish.spool-freeze", lambda: spool.freeze(files))
    digest = inventory_digest(descriptors)
    phase(
        "publish.spool-replay",
        lambda: (
            spool.replay(descriptors, digest, staging),
            spool.replay(descriptors, digest, staging),
        ),
    )
    stage_sha = phase(
        "publish.stage-commit",
        lambda: staging._replace_files(
            files, delta=True, expected_parent=staging_parent, cache_dir=cache
        ),
    )
    staged = manifest(files, stage_sha, rows=1, repo="owner/data-staging")
    staged_report = phase(
        "publish.stage-verify",
        lambda: staging.verify(stage_sha, staged, cache, previous_files=old["files"]),
    )
    assert staged_report.passed
    intent = module._verified_promotion(
        "owner/data", staging, staged_report, staged, files
    )
    public_sha = phase(
        "publish.public-commit",
        lambda: public._replace_files(
            files,
            delta=True,
            expected_parent=public_parent,
            cache_dir=cache,
            _promotion=intent,
        ),
    )
    final = manifest(files, public_sha, rows=1)
    final_report = phase(
        "publish.public-verify",
        lambda: public.verify(public_sha, final, cache, previous_files=old["files"]),
    )
    assert final_report.passed
    phase("publish.local-post", lambda: p._verify_local(root, final))
    # Activation is a separate CLI invocation: no scan/commit receipts survive.
    if optimized:
        public = make(session=VerificationSession(tmp_path / "verified"))
    phase("activate.local", lambda: p._verify_local(root, final))
    report = phase(
        "activate.pinned",
        lambda: public.verify(public_sha, final, cache, previous_files=final["files"]),
    )
    assert report.passed
    settings = SimpleNamespace(cache_dir=cache, snapshots_dir=tmp_path / "snapshots")
    phase(
        "activate.current-head",
        lambda: p._require_target_served_at_head(settings, None, public, final),
    )
    return result


@pytest.mark.parametrize("count", [100, 500, 2000])
def test_verification_profile(tmp_path, monkeypatch, count):
    result = profile(tmp_path, monkeypatch, count)
    assert result["publish.stage-verify"]["downloads"] == 2
    assert result["publish.public-verify"]["downloads"] == 2
    assert (
        result["activate.pinned"]["downloads"]
        == result["activate.current-head"]["downloads"]
        == 0
    )
    assert (
        result["publish.stage-verify"]["rows_read"]
        == result["publish.public-verify"]["rows_read"]
        == 0
    )
    assert result["activate.pinned"]["rows_read"] == count
    assert result["activate.current-head"]["rows_read"] == 0
    print(json.dumps({"inventory_files": count, "optimized": result}, sort_keys=True))


# --- Layout S publication profile (publish-speedup PR0) ----------------------
# Drives the real S path end to end against the revision-aware fake Hub: a v2
# history of one-row pairs is migrated to S (commit cap lifted for the one-off
# migration only), activated, and one daily batch of ``delta_pairs`` new
# zero-row pairs in distinct sidos is collected and published with the
# production writer shape (disk verification cache, LFS/Xet metadata for
# Parquet). The publication result carries the per-stage counters.


def _install_history(settings, api, pairs):
    """A chain of one-row v2 batch releases (<=60 pairs each) covering ``pairs``."""
    _, _, sample = candidate()
    sample_rows = {p["service_id"]: rows[0] for p, rows in sample}
    notice = b"fake v2 current"
    shutil.rmtree(settings.snapshots_dir / "A")  # Replace the seed release A entirely.
    for repo in api.repos.values():
        repo["files"] = {}
    inherited, digests, previous = [], {}, None
    chunks = [pairs[i : i + 60] for i in range(0, len(pairs), 60)]
    for index, chunk in enumerate(chunks):
        rid = "A" if index == 0 else f"A{index:02d}"
        parts, bodies = [], {}
        for code, month in chunk:
            for part in partitions(rid, region=code, month=month):
                row = dict(sample_rows[part["service_id"]])
                obs = part["observation_id"].replace(
                    f"{rid}-{code}-", f"{rid}-{code}-{month}-"
                )
                row.update(
                    observation_id=obs,
                    lawd_code=code,
                    record_version_id=obs,
                    fingerprint=f"business-{code}-{month}",
                    contract_date=date(int(month[:4]), int(month[4:]), 1),
                )
                part["files"][0]["path"] = part["files"][0]["path"].replace(
                    f"data/observations/{part['observation_id']}/",
                    f"data/observations/{obs}/",
                )
                part["observation_id"] = part["run_id"] = obs
                sink = pa.BufferOutputStream()
                pq.write_table(
                    pa.Table.from_pylist(
                        [row], schema=schema_for("kapa-runtime-data/2")
                    ),
                    sink,
                    use_dictionary=False,
                    compression="zstd",
                )
                body = sink.getvalue().to_pybytes()
                part["files"][0]["sha256"] = hashlib.sha256(body).hexdigest()
                bodies[part["files"][0]["path"]] = body
                parts.append(part)
        selected = sorted(parts + inherited, key=key)
        m = v2_root()
        m.update(
            release_id=rid,
            state="published",
            selected_partitions=selected,
            batch_scope={
                "declared_pairs": [
                    dict(lawd_code=c, deal_ymd=mo) for c, mo in sorted(chunk)
                ]
            },
            github_revisions={f"{GITHUB_ORG}/kapa_runtime": "a" * 40},
        )
        m["parent_snapshot"] = (
            dict(release_id=previous[0], digest=previous[1])
            if previous
            else dict(release_id="parent", digest="c" * 64)
        )
        m["coverage"] = coverage_for_partitions(
            selected, [{n: producer[n] for n in KEY} for producer in selected]
        )
        m["files"] = [
            dict(path="README.md", sha256=hashlib.sha256(notice).hexdigest(), rows=0)
        ]
        snapshot = settings.snapshots_dir / rid
        for producer in selected:
            for f in producer["files"]:
                body = bodies.get(f["path"])
                if body is None:
                    body = (
                        settings.snapshots_dir
                        / producer["producer_release_id"]
                        / f["path"]
                    ).read_bytes()
                target = snapshot / f["path"]
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(body)
        (snapshot / "README.md").write_bytes(notice)
        pins = []
        for name in ("data", "data-staging"):
            repo = f"{settings.hf_namespace}/{name}"
            commit = api.create_commit(
                repo,
                operations=[
                    CommitOperationAdd(path_in_repo=n, path_or_fileobj=b)
                    for n, b in {**bodies, "README.md": notice}.items()
                ],
            )
            pins.append(dict(repo_id=repo, commit_sha=commit.oid))
        m["hugging_face_revisions"] = pins[:1]
        m["staging_revision"] = pins[1]
        dump_manifest(m, settings.manifests_dir / (rid + ".json"))
        dump_manifest(m, settings.active_manifest)
        digest = manifest_digest(m)
        with StateStore(settings.state_db) as store:
            evidence = json.dumps(
                [
                    {
                        "state": "published",
                        "at": f"2020-01-{index + 1:02d}T00:00:00+00:00",
                        "evidence": {
                            "commit_reread": True,
                            "published_manifest_sha256": digest,
                        },
                    }
                ]
            )
            store._connection.execute(
                "INSERT OR REPLACE INTO releases VALUES (?,?,?,?)",
                (rid, "active", evidence, "2026-11-12T00:00:00+09:00"),
            )
        digests[rid] = digest
        inherited = [
            {**p, "origin_digest": p["origin_digest"] or digest} for p in selected
        ]
        previous = (rid, digest)


def test_history_inherits_first_chunk(migration):
    settings, api = migration
    # The default small profile never crosses the 60-pair release boundary.
    history = [("11110", f"{year}10") for year in range(1965, 2026)]
    _install_history(settings, api, history)
    first = settings.snapshots_dir / "A"
    second = settings.snapshots_dir / "A01"
    inherited = list((first / "data").rglob("*.parquet"))
    assert inherited
    for source in inherited:
        assert (second / source.relative_to(first)).read_bytes() == source.read_bytes()


def s_profile(migration, monkeypatch, *, sidos, years, delta_sidos):
    from kapa_runtime.releases.hf import _HubWriter

    settings, api = migration
    history = [
        (f"{sido:02d}110", f"{2026 - years + y}10")
        for sido in sidos
        for y in range(years)
    ]
    _install_history(settings, api, history)
    cap = s.MAX_OPS
    monkeypatch.setattr(s, "MAX_OPS", 100_000)  # The fixture's one-off migration only.
    _cutover((settings, api))
    monkeypatch.setattr(s, "MAX_OPS", cap)
    # One real code per distinct sido: each new pair adds one sale and one rent
    # row in 2026-11, so a batch changes 2 current files + 1 selection per sido.
    reference, _ = a.lawd_reference()
    codes = tuple(
        sorted(
            {
                v["code"][:2]: v["code"]
                for v in sorted(reference, key=lambda v: v["code"])
                if v["code"][2:] != "000"
            }.values()
        )[:delta_sidos]
    )
    _real_scope(
        settings, monkeypatch, codes=codes, start="202611", end="202611", cap=len(codes)
    )
    fixtures = Path(__file__).parent / "fixtures" / "rtms"

    def respond(request):
        code, month = request.url.params["LAWD_CD"], request.url.params["DEAL_YMD"]
        name = "sale.xml" if "Trade" in request.url.path else "rent.xml"
        body = (fixtures / name).read_text(encoding="utf-8")
        body = (
            body.replace("11110", code)
            .replace("<dealYear>2025</dealYear>", f"<dealYear>{month[:4]}</dealYear>")
            .replace(
                "<dealMonth>10</dealMonth>", f"<dealMonth>{int(month[4:])}</dealMonth>"
            )
            .replace(
                "<numOfRows>1</numOfRows>",
                f"<numOfRows>{request.url.params['numOfRows']}</numOfRows>",
            )
        )
        return httpx.Response(200, content=body.encode("utf-8"))

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        collected = a.collect_batch(
            settings, job_id="day", client=http, clock=lambda: NOW
        )
    assert collected["state"] == "validated", collected

    def writer(settings, api=None, *, staging=False, **kwargs):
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
    parent = {repo: api.repos[repo]["sha"] for repo in api.repos}
    downloads = len(api.downloads)
    result = publish_batch(settings, job_id="day", api=api)
    assert result["state"] == "published"
    tree = api.history[("owner/data", result["commit_sha"])]
    old = api.history[("owner/data", parent["owner/data"])]
    changed = sorted(n for n, b in tree.items() if old.get(n) != b)
    removed = sorted(set(old) - set(tree))
    non_lfs = sorted(n for n in tree if not n.endswith(".parquet"))
    unchanged = sum(
        1 for n, b in tree.items() if n.endswith(".parquet") and old.get(n) == b
    )
    return dict(
        files=len(tree),
        delta=len(changed) + len(removed),
        changed=changed,
        non_lfs=non_lfs,
        unchanged=unchanged,
        fake_downloads=len(api.downloads) - downloads,
        metrics=result["metrics"],
    )


S_SIZES = {
    "small": (list(range(10, 13)), 1),  # always: N~50
    500: (list(range(10, 60)), 4),
    2000: (list(range(5, 100)), 10),
}
S_PROFILE = os.environ.get("KAPA_S_PROFILE") == "1"


@pytest.mark.parametrize("size", list(S_SIZES), ids=str)
def test_layout_s_publish_profile(migration, monkeypatch, size):
    """S publish counts. N=500/2000 take minutes (migration setup): KAPA_S_PROFILE=1."""
    if size != "small" and not S_PROFILE:
        pytest.skip("set KAPA_S_PROFILE=1 for the N=500/2000 S publication profile")
    sidos, years = S_SIZES[size]
    result = s_profile(migration, monkeypatch, sidos=sidos, years=years, delta_sidos=13)
    stages, n, delta = result["metrics"], result["files"], result["delta"]
    print(
        json.dumps(
            {"target_n": size, **{k: v for k, v in result.items() if k != "changed"}},
            sort_keys=True,
        )
    )
    assert 40 <= delta <= 45 and stages["total"]["commits"] == 2
    # Every byte the fake Hub served is attributed to exactly one stage.
    assert stages["total"]["downloads"] == result["fake_downloads"]
    # ADR-0015 (was 2N at PR0): per destination commit, adoption reads only the
    # changed and non-LFS paths plus K=2 forced samples; unchanged LFS paths
    # are proven by pinned metadata. Verify reads only its own K=2 samples.
    samples = min(2, result["unchanged"])
    assert stages["D_adopt"]["downloads"] == 2 * (
        len(set(result["changed"]) | set(result["non_lfs"])) + samples
    )
    assert stages["E_verify"]["downloads"] == 2 * samples
    assert stages["D_adopt"]["downloads"] < 2 * n
    # ADR-0016 (publish-speedup PR2 targets). New bytes are read once at EACH
    # destination commit (ADR-0011 item 2), so the download target applies per
    # destination: Δ + 20. Metadata: ⌈N/100⌉ batches at each parent and each new
    # commit plus a bounded constant. The S row-level proof runs once per content.
    batches = -(-n // 100)
    assert stages["total"]["metadata_calls"] <= 4 * batches + 40
    assert stages["total"]["downloads"] <= 2 * (delta + 20)
    assert stages["total"]["logical_verifications"] == 2
    assert stages["C_commit"]["downloads"] == 0
    assert stages["A_parent_baseline"]["downloads"] <= 2 * (
        samples + len(result["non_lfs"]) + 1
    )
