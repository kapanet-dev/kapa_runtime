# SPDX-License-Identifier: AGPL-3.0-only
from collections import Counter
from dataclasses import replace
import hashlib
from types import SimpleNamespace

import pytest

from kapa_runtime import pipeline
from kapa_runtime.releases.file_payload import FilePayload
from kapa_runtime.releases.hf import PublishError, _HubWriter
from kapa_runtime.releases.publish_s import _baseline
from kapa_runtime.releases.spool import Spool
from kapa_runtime.storage.state import StateStore
from test_hf_publish import FakeHfApi, FakeSecret, manifest_for


@pytest.fixture
def baseline(tmp_path, monkeypatch):
    selected = {"first.json": b"{}", "second.json": b"[]"}
    retained = {"retained.json": b"null"}
    api = FakeHfApi()
    api.files = {**selected, **retained, ".gitattributes": b"*.parquet filter=lfs\n"}
    manifest = manifest_for(selected)
    owners = manifest_for(retained)["files"]
    monkeypatch.setattr(pipeline, "_previous_repo_files", lambda *args: owners)
    writer = _HubWriter(
        api, "owner", "data", role="market", secret_values=lambda: [FakeSecret()]
    )
    settings = SimpleNamespace(cache_dir=tmp_path / "cache")
    with StateStore(tmp_path / "state.sqlite") as store:
        yield settings, store, writer, (manifest, manifest["hugging_face_revisions"][0])


@pytest.mark.parametrize("file_backed", [True, False])
def test_baseline_read_and_inspection_counts(
    baseline, tmp_path, monkeypatch, file_backed
):
    settings, store, writer, pinned = baseline
    inspected = Counter()
    inspect = writer._inspect

    def count(body, name, **kwargs):
        inspected[name] += 1
        return inspect(body, name, **kwargs)

    monkeypatch.setattr(writer, "_inspect", count)
    spool = Spool(tmp_path / "spool") if file_backed else None
    payloads, head, _ = _baseline(
        settings, store, writer, pinned=pinned, source_spool=spool
    )
    files = writer.api.files
    assert head == "b" * 40
    assert Counter(name for name, _ in writer.api.downloads) == dict.fromkeys(
        files, 1 if file_backed else 2
    )
    assert inspected == (
        {name: 1 for name in files if name != ".gitattributes"}
        if file_backed
        else {name: 1 if name == ".gitattributes" else 2 for name in files}
    )
    if file_backed:
        assert all(isinstance(body, FilePayload) for body in payloads.values())
        assert {name: body.read() for name, body in payloads.items()} == files
    else:
        assert payloads == files


@pytest.mark.parametrize(
    ("name", "damage"),
    [
        ("second.json", b"{}"),
        ("retained.json", None),
        (".gitattributes", None),
        (".gitattributes", b"TESTKEY-not-real"),
    ],
)
def test_baseline_refuses_unverified_files(baseline, tmp_path, name, damage):
    settings, store, writer, pinned = baseline
    store.bind_repository_attributes(
        writer.repo_id, hashlib.sha256(writer.api.files[".gitattributes"]).hexdigest()
    )
    if damage is None:
        writer.api.files.pop(name)
    else:
        writer.api.files[name] = damage
    with pytest.raises(pipeline.PipelineError, match="layout_s_baseline_unverified"):
        _baseline(
            settings,
            store,
            writer,
            pinned=pinned,
            source_spool=Spool(tmp_path / "spool"),
        )


def test_baseline_refuses_preexisting_corrupt_spool_blob(baseline, tmp_path):
    settings, store, writer, pinned = baseline
    spool = Spool(tmp_path / "spool")
    (
        spool.root / hashlib.sha256(writer.api.files["first.json"]).hexdigest()
    ).write_bytes(b"[]")
    with pytest.raises(PublishError, match="Spool digest mismatch"):
        _baseline(settings, store, writer, pinned=pinned, source_spool=spool)


def test_baseline_payload_detects_spool_tampering(baseline, tmp_path):
    settings, store, writer, pinned = baseline
    payloads, _, _ = _baseline(
        settings, store, writer, pinned=pinned, source_spool=Spool(tmp_path / "spool")
    )
    payload = payloads["first.json"]
    payload.path.write_bytes(b"[]")
    with pytest.raises(ValueError, match="Publication source changed"):
        payload.read()


def test_baseline_rechecks_head_after_verification(baseline, tmp_path, monkeypatch):
    settings, store, writer, pinned = baseline
    verify = writer.verify

    def move_head(*args, **kwargs):
        report = verify(*args, **kwargs)
        assert report.passed
        monkeypatch.setattr(
            writer.api,
            "repo_info",
            lambda *a, **k: SimpleNamespace(private=True, sha="c" * 40),
        )
        return report

    monkeypatch.setattr(writer, "verify", move_head)
    with pytest.raises(PublishError) as error:
        _baseline(
            settings,
            store,
            writer,
            pinned=pinned,
            source_spool=Spool(tmp_path / "spool"),
        )
    assert error.value.reason == "layout_s_foreign_head"


def test_baseline_reverifies_files_after_a_candidate_fails(
    baseline, tmp_path, monkeypatch
):
    settings, store, writer, (older, _) = baseline
    newer = manifest_for({"first.json": b"{}", "second.json": b'{"different":true}'})
    manifests = {"older": older, "newer": newer}
    monkeypatch.setattr(
        store,
        "list_releases",
        lambda: [{"release_id": name, "state": "published"} for name in manifests],
    )
    monkeypatch.setattr(
        pipeline,
        "_trusted_published_manifest",
        lambda _settings, _store, name: manifests[name],
    )
    spool = Spool(tmp_path / "spool")
    verify = writer.verify
    errors = []

    def watch(*args, **kwargs):
        report = verify(*args, **kwargs)
        if not errors:
            # Capture occurred before the later hash mismatch, and the blob
            # remains available for checked deduplication on the next attempt.
            assert (spool.root / hashlib.sha256(b"{}").hexdigest()).is_file()
        errors.append(report.errors)
        return report

    monkeypatch.setattr(writer, "verify", watch)
    payloads, _, _ = _baseline(settings, store, writer, source_spool=spool)
    assert errors == [("hash_mismatch",), ()]
    assert Counter(name for name, _ in writer.api.downloads) == dict.fromkeys(
        writer.api.files, 2
    )
    assert {name: body.read() for name, body in payloads.items()} == writer.api.files


def test_baseline_rejects_capture_missing_from_successful_attempt(
    baseline, tmp_path, monkeypatch
):
    settings, store, writer, (manifest, _) = baseline
    monkeypatch.setattr(
        store,
        "list_releases",
        lambda: [
            {"release_id": name, "state": "published"} for name in ("older", "newer")
        ],
    )
    monkeypatch.setattr(pipeline, "_trusted_published_manifest", lambda *args: manifest)
    verify = writer.verify
    reports = []

    def attempts(*args, _capture_verified=None, **kwargs):
        def capture(name, body):
            if _capture_verified is not None and (
                not reports or name != ".gitattributes"
            ):
                _capture_verified(name, body)

        if _capture_verified is not None:
            kwargs["_capture_verified"] = capture
        report = verify(*args, **kwargs)
        assert report.passed
        reports.append(report)
        return (
            replace(report, errors=("synthetic_failure",))
            if len(reports) == 1
            else report
        )

    monkeypatch.setattr(writer, "verify", attempts)
    with pytest.raises(pipeline.PipelineError, match="layout_s_baseline_changed"):
        _baseline(settings, store, writer, source_spool=Spool(tmp_path / "spool"))
    assert len(reports) == 2
