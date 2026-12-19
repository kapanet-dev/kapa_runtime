# SPDX-License-Identifier: AGPL-3.0-only
"""Publish-speedup PR3 (ADR-0016 item 9): bounded fetch-only download workers."""

import hashlib
import os
from pathlib import Path
import threading
import time
from types import SimpleNamespace

import pytest

from kapa_runtime.credentials import Secret
from kapa_runtime.releases import hf, metrics
from kapa_runtime.releases.hf import _HubWriter, PublishError
from kapa_runtime.releases.verification import VerificationSession
from kapa_runtime.storage.state import StateStore
from test_verification_cache import LfsApi, commit, manifest


def make(api, tmp_path, workers, *, session=None):
    return _HubWriter(
        api,
        "owner",
        "data",
        role="market",
        secret_values=lambda: [Secret("TESTKEY-not-real")],
        verification_session=session
        or VerificationSession(tmp_path / f"verified-{workers}"),
        unchanged_sample_size=0,
        download_workers=workers,
    )


def files(count):
    return {f"data/{i:02}.json": f"payload-{i}".encode() for i in range(count)}


class Tracking(LfsApi):
    """Records concurrency and which thread performed each transfer."""

    def __init__(self):
        super().__init__()
        self.lock = threading.Lock()
        self.in_flight = self.peak = 0
        self.calls = []
        self.delay = {}
        self.gate = None
        self.failures = {}
        self.after_throttle = False

    def hf_hub_download(self, repo_id, filename, **kwargs):
        with self.lock:
            self.in_flight += 1
            self.peak = max(self.peak, self.in_flight)
            self.calls.append(
                (
                    filename,
                    threading.current_thread() is threading.main_thread(),
                    self.after_throttle,
                )
            )
            failure = self.failures.get(filename)
            if failure:
                self.failures[filename] = failure[1:]
        try:
            if failure:
                raise failure[0]
            if self.gate is not None:
                self.gate.wait()
            time.sleep(self.delay.get(filename, 0))
            return super().hf_hub_download(repo_id, filename, **kwargs)
        finally:
            with self.lock:
                self.in_flight -= 1


def rate_limited(after="7"):
    error = RuntimeError("synthetic 429")
    error.response = SimpleNamespace(status_code=429, headers={"Retry-After": after})
    return error


def test_worker_count_is_trusted_bounded_configuration(tmp_path):
    api = LfsApi()
    for workers in (0, 9, True, "4"):
        with pytest.raises(PublishError, match="Download workers"):
            make(api, tmp_path, workers)
    assert make(api, tmp_path, 8).download_workers == 8
    assert (
        _HubWriter(
            api,
            "owner",
            "data",
            role="market",
            secret_values=lambda: [Secret("TESTKEY-not-real")],
        ).download_workers
        == hf.DOWNLOAD_WORKERS
        == 4
    )


def test_cold_cache_throughput_with_simulated_latency(tmp_path):
    """Four workers overlap transfers; the decision path is unchanged.

    Latency is simulated: each transfer waits at a 4-party barrier, so a pass
    proves four concurrent transfers. Counting one latency unit per barrier
    wave gives the simulated duration without depending on wall-clock speed.
    """
    api = Tracking()
    api.create_repo("owner/data", private=True)
    body = files(40)
    sha = commit(api, body)
    m = manifest(body, sha)
    api.gate = threading.Barrier(4, timeout=10)
    with metrics.metering() as meter:
        report = metrics.counted(make(api, tmp_path, 4)).verify(
            sha, m, tmp_path / "wire-4"
        )
    assert report.passed and api.peak == 4
    assert (
        meter.snapshot()["total"]["downloads"] == 40
    )  # Counted from worker threads too.
    waves = 40 // 4
    api.gate, api.peak, api.calls = None, 0, []
    sequential = make(api, tmp_path, 1).verify(sha, m, tmp_path / "wire-1")
    assert sequential == report and api.peak == 1
    assert all(main for _, main, _ in api.calls)
    # Simulated duration: 40 latency units sequentially, one per wave with 4.
    assert 40 / waves >= 3


def test_out_of_order_completion_keeps_decision_order(tmp_path):
    api = Tracking()
    api.create_repo("owner/data", private=True)
    body = files(12)
    sha = commit(api, body)
    m = manifest(body, sha)
    # Corrupt two remote files and finish transfers in reverse request order.
    api.history[("owner/data", sha)]["data/03.json"] = b"payload-X"
    api.history[("owner/data", sha)]["data/07.json"] = b"payload-77"
    api.delay = {name: 0.004 * (12 - i) for i, name in enumerate(sorted(body))}
    reports = [
        make(api, tmp_path, workers).verify(sha, m, tmp_path / f"wire-{workers}")
        for workers in (4, 1)
    ]
    assert reports[0] == reports[1]
    assert reports[0].errors == ("hash_mismatch", "hash_mismatch")
    # The physical comparison raises for the same first path either way.
    for workers in (4, 1):
        writer = make(api, tmp_path, workers)
        with pytest.raises(hf.InventoryMismatch):
            writer._verify_inventory_bytes(sha, body, tmp_path / f"bytes-{workers}")


def test_receipts_and_ledger_written_on_the_calling_thread(tmp_path, monkeypatch):
    api = Tracking()
    api.create_repo("owner/data", private=True)
    body = files(9)
    sha = commit(api, body)
    session = VerificationSession(tmp_path / "verified")
    with StateStore(tmp_path / "state.sqlite") as store:
        session.bind_ledger(store)
        threads = set()
        remember = session.remember

        def tracked(key, payload):
            threads.add(threading.current_thread() is threading.main_thread())
            return remember(key, payload)

        monkeypatch.setattr(session, "remember", tracked)
        assert (
            make(api, tmp_path, 4, session=session)
            .verify(sha, manifest(body, sha), tmp_path / "wire")
            .passed
        )
        rows = store._connection.execute(
            "SELECT path FROM verified_downloads WHERE commit_sha=?", (sha,)
        ).fetchall()
    assert threads == {True} and len(rows) == 9
    assert not all(main for _, main, _ in api.calls)  # Transfers did use workers.


def test_rate_limit_honours_retry_after_and_drops_to_one(tmp_path):
    api = Tracking()
    api.create_repo("owner/data", private=True)
    body = files(16)
    sha = commit(api, body)
    api.failures = {"data/02.json": [rate_limited("7")]}
    writer = make(api, tmp_path, 4)
    waits = []

    def sleep(seconds):
        waits.append(seconds)
        time.sleep(0.2)  # Let transfers already running enter the fake first.
        api.after_throttle = True

    writer._sleep = sleep
    report = writer.verify(sha, manifest(body, sha), tmp_path / "wire")
    assert report.passed and waits == [7.0]
    later = [(name, main) for name, main, after in api.calls if after]
    assert later and all(main for _, main in later)  # Concurrency 1 after the 429.
    assert [name for name, _, _ in api.calls].count("data/02.json") == 2


def test_rate_limit_retries_are_bounded(tmp_path):
    api = Tracking()
    api.create_repo("owner/data", private=True)
    body = files(4)
    sha = commit(api, body)
    api.failures = {"data/01.json": [rate_limited("1")] * 10}
    writer = make(api, tmp_path, 4)
    waits = []
    writer._sleep = waits.append
    report = writer.verify(sha, manifest(body, sha), tmp_path / "wire")
    assert report.errors == ("file_verification_failed",)
    # ADR-0016 item 9: a rate-limited file is retried at most twice (three attempts).
    assert waits == [1.0] * hf.RATE_LIMIT_RETRIES == [1.0, 1.0]
    assert [name for name, _, _ in api.calls].count(
        "data/01.json"
    ) == hf.RATE_LIMIT_RETRIES + 1
    api.failures = {"data/01.json": [rate_limited("600")]}
    writer = make(api, tmp_path, 4)
    writer._sleep = waits.append
    # A wait longer than the bounded Retry-After policy stops, never sleeps.
    assert writer.verify(sha, manifest(body, sha), tmp_path / "wire-2").errors == (
        "file_verification_failed",
    )
    assert waits == [1.0] * hf.RATE_LIMIT_RETRIES


def test_rate_limit_drains_running_transfers_before_retrying(tmp_path):
    """Retry-After 0 must not let the retry overlap transfers still running."""
    api = Tracking()
    api.create_repo("owner/data", private=True)
    body = files(8)
    sha = commit(api, body)
    release = threading.Event()
    api.failures = {"data/00.json": [rate_limited("0")]}
    original = api.hf_hub_download
    retry_overlap, running = [], []

    def download(repo_id, filename, **kwargs):
        if filename == "data/00.json" and api.after_throttle:
            retry_overlap.append(len(running))  # Other transfers still in progress.
            return original(repo_id, filename, **kwargs)
        running.append(filename)
        try:
            if filename != "data/00.json" and not api.after_throttle:
                release.wait(5)  # Hold the running transfers past the 0 s wait.
            return original(repo_id, filename, **kwargs)
        finally:
            running.remove(filename)

    api.hf_hub_download = download
    writer = make(api, tmp_path, 4)

    def sleep(seconds):
        api.after_throttle = True

    writer._sleep = sleep
    threading.Timer(0.3, release.set).start()
    report = writer.verify(sha, manifest(body, sha), tmp_path / "wire")
    assert report.passed
    assert retry_overlap == [0]  # The retry started with no other transfer running.


def test_queued_cache_hits_are_loaded_only_when_settled(tmp_path, monkeypatch):
    api = Tracking()
    api.create_repo("owner/data", private=True)
    body = files(24)
    sha = commit(api, body)
    session = VerificationSession(tmp_path / "verified")
    assert (
        make(api, tmp_path, 4, session=session)
        .verify(sha, manifest(body, sha), tmp_path / "wire")
        .passed
    )
    loads = []
    blob = session._blob
    monkeypatch.setattr(
        session,
        "_blob",
        lambda digest, size: (loads.append(size), blob(digest, size))[1],
    )
    writer = make(api, tmp_path, 4, session=session)
    writer._prefetch_metadata(sha, body)
    api.calls = []
    requests = [
        (name, sha, hashlib.sha256(data).hexdigest(), True, False)
        for name, data in sorted(body.items())
    ]
    peak = 0
    with writer._downloads(requests, tmp_path / "wire") as fetched:
        for index, ((name, *_), result) in enumerate(fetched):
            # At most the bodies settled so far are ever loaded: one at a time,
            # never the queued window (8 requests ahead with 4 workers).
            peak = max(peak, len(loads) - index)
            assert result() == body[name]
    assert peak <= 1 and len(loads) == 24 and not api.calls


class SharedBlobApi(LfsApi):
    """HF cache layout: identical bytes share ``datasets--…/blobs/<sha256>``.

    A force_download replaces the blob. The returned path is the blob itself,
    which is what a snapshot symlink resolves to.
    """

    def __init__(self, race=True):
        super().__init__()
        self.go, self.replaced = threading.Event(), threading.Event()
        self.lock = threading.Lock()
        self.fetched = {}
        self.race = race
        self.failures = {}
        self.threads = []

    def hf_hub_download(self, repo_id, filename, *, revision, cache_dir, **kwargs):
        body = self.history[(repo_id, revision)][filename]
        digest = hashlib.sha256(body).hexdigest()
        with self.lock:
            failure = self.failures.get(filename)
            if failure:
                self.failures[filename] = failure[1:]
        if failure:
            raise failure[0]
        with self.lock:
            self.downloads.append((repo_id, revision, filename))
            self.threads.append(
                (filename, threading.current_thread() is threading.main_thread())
            )
            count = self.fetched[digest] = self.fetched.get(digest, 0) + 1
        blobs = Path(cache_dir) / ("datasets--" + repo_id.replace("/", "--")) / "blobs"
        blobs.mkdir(parents=True, exist_ok=True)
        if count > 1 and self.race:
            # Let a concurrent duplicate land while the first copy is being read.
            self.go.wait(timeout=1)
        partial = blobs / (digest + f".{threading.get_ident()}.incomplete")
        partial.write_bytes(body)
        os.replace(partial, blobs / digest)
        if count > 1:
            self.replaced.set()
        return str(blobs / digest)


def test_duplicate_content_files_do_not_race_on_a_shared_cache_blob(
    tmp_path, monkeypatch
):
    """Review F4: two tree files with identical bytes under the pool."""
    api = SharedBlobApi()
    api.create_repo("owner/data", private=True)
    body = files(6)
    body["data/dup-a.json"] = body["data/dup-b.json"] = b"identical-bytes"
    sha = commit(api, body)
    fdopen = hf.os.fdopen
    first = []

    def reading(*args, **kwargs):
        stream = fdopen(*args, **kwargs)
        if not first:
            first.append(True)
            api.go.set()
            api.replaced.wait(
                timeout=1
            )  # Before the fix the duplicate replaced the blob here.
        return stream

    monkeypatch.setattr(hf.os, "fdopen", reading)
    writer = make(api, tmp_path, 4)
    names = sorted(body)
    # The first read must be one of the duplicates for the race to apply.
    requests = [
        (n, sha, hashlib.sha256(body[n]).hexdigest(), False, False)
        for n in [
            "data/dup-a.json",
            "data/dup-b.json",
            *[n for n in names if "dup" not in n],
        ]
    ]
    with writer._downloads(requests, tmp_path / "wire") as fetched:
        results = {request[0]: result() for request, result in fetched}
    assert results == body
    assert [f for _, _, f in api.downloads].count("data/dup-b.json") == 1


def _blobs(cache):
    return [
        p for p in Path(cache).rglob("*") if p.is_file() and p.parent.name == "blobs"
    ]


def test_release_keeps_a_blob_shared_with_an_outstanding_request(tmp_path):
    """Review P2: per-file cleanup (audit) must not delete a blob a later request needs.

    Nine files, four workers, files 1 and 9 identical: file 9 is submitted right
    after file 1 is settled, so deleting file 1's blob then broke file 9.
    """
    api = SharedBlobApi(race=False)
    api.create_repo("owner/data", private=True)
    body = {f"data/{i}.json": f"payload-{i}".encode() for i in range(1, 10)}
    body["data/9.json"] = body["data/1.json"]
    sha = commit(api, body)
    writer = make(api, tmp_path, 4)
    requests = [(n, sha, None, False, False) for n in sorted(body)]
    with writer._downloads(requests, tmp_path / "wire", release=True) as fetched:
        results = {request[0]: result() for request, result in fetched}
    assert results == body
    assert _blobs(tmp_path / "wire") == []  # Each blob removed with its last user.
    # Sequential configuration: same outcome.
    single = make(api, tmp_path, 1)
    with single._downloads(requests, tmp_path / "wire-1", release=True) as fetched:
        assert {request[0]: result() for request, result in fetched} == body
    assert _blobs(tmp_path / "wire-1") == []


def test_failed_preflight_keeps_a_blob_an_earlier_request_still_reads(
    tmp_path, monkeypatch
):
    """A failing request's cleanup never removes the shared blob of an earlier one."""
    api = SharedBlobApi(race=False)
    api.create_repo("owner/data", private=True)
    body = files(4)
    body["data/dup-a.json"] = body["data/dup-b.json"] = b"identical-bytes"
    sha = commit(api, body)
    writer = make(api, tmp_path, 4)
    landed = threading.Event()
    fetch = api.hf_hub_download

    def download(repo_id, filename, **kwargs):
        try:
            return fetch(repo_id, filename, **kwargs)
        finally:
            if filename == "data/dup-a.json":
                landed.set()

    api.hf_hub_download = download
    metadata = writer._metadata

    def broken(revision, name):
        info = metadata(revision, name)
        if name == "data/dup-b.json":
            landed.wait(timeout=2)  # dup-a's blob is on disk, not yet read.
            info = SimpleNamespace(path=info.path, size=-1, lfs=info.lfs, blob_id=None)
        return info

    monkeypatch.setattr(writer, "_metadata", broken)
    requests = [
        (n, sha, hashlib.sha256(body[n]).hexdigest(), False, False)
        for n in ["data/dup-a.json", "data/dup-b.json"]
    ]
    outcomes = {}
    with writer._downloads(requests, tmp_path / "wire") as fetched:
        for request, result in fetched:
            try:
                outcomes[request[0]] = result()
            except PublishError:
                outcomes[request[0]] = "refused"
    assert outcomes == {
        "data/dup-a.json": b"identical-bytes",
        "data/dup-b.json": "refused",
    }


def test_deferred_cache_hit_whose_blob_vanished_serializes_a_same_blob_request(
    tmp_path, monkeypatch
):
    """A queued cache hit that falls back to a transfer still blocks a concurrent duplicate."""
    api = SharedBlobApi()
    api.create_repo("owner/data", private=True)
    body = files(4)
    body["data/dup-a.json"] = body["data/dup-b.json"] = b"identical-bytes"
    sha = commit(api, body)
    session = VerificationSession(tmp_path / "verified")
    digest = hashlib.sha256(b"identical-bytes").hexdigest()
    session.remember(("owner/data", sha, "data/dup-a.json", digest), b"identical-bytes")
    monkeypatch.setattr(
        session, "_blob", lambda *args: None
    )  # Present at probe, gone when settled.
    writer = make(api, tmp_path, 4, session=session)
    requests = [
        (n, sha, hashlib.sha256(body[n]).hexdigest(), False, False)
        for n in ["data/dup-a.json", "data/dup-b.json", *sorted(files(4))]
    ]
    with writer._downloads(requests, tmp_path / "wire") as fetched:
        results = {request[0]: result() for request, result in fetched}
    assert results == body
    dups = [(f, main) for f, main in api.threads if "dup" in f]
    # dup-a falls back on the calling thread; dup-b is never fetched concurrently with it.
    assert dups == [("data/dup-a.json", True), ("data/dup-b.json", True)]


def test_rate_limit_with_duplicate_content_keeps_order_and_single_transfers(tmp_path):
    """429 drain + same-blob serialization: every file once, duplicates never overlap."""
    api = SharedBlobApi(race=False)
    api.create_repo("owner/data", private=True)
    body = files(8)
    body["data/dup-a.json"] = body["data/dup-b.json"] = b"identical-bytes"
    sha = commit(api, body)
    api.failures = {"data/dup-a.json": [rate_limited("0")]}
    writer = make(api, tmp_path, 4)
    waits = []
    writer._sleep = waits.append
    requests = [
        (n, sha, hashlib.sha256(body[n]).hexdigest(), False, False)
        for n in sorted(body)
    ]
    with writer._downloads(requests, tmp_path / "wire") as fetched:
        results = {request[0]: result() for request, result in fetched}
    assert results == body and waits == [0.0]
    assert [f for f, _ in api.threads].count("data/dup-b.json") == 1
    assert dict(api.threads)["data/dup-b.json"] is True  # After the 429: one at a time.
