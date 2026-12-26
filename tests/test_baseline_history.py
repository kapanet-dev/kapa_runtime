# SPDX-License-Identifier: AGPL-3.0-only
"""Count baseline verification attempts with trusted history and an offline Hub."""

import json
from types import SimpleNamespace

import pytest

from kapa_runtime import pipeline as p
from kapa_runtime.releases import publish_s
from kapa_runtime.releases.hf import _HubWriter
from kapa_runtime.releases.manifest import dump_manifest, manifest_digest
from kapa_runtime.storage.state import StateStore
from test_hf_publish import FakeSecret, manifest_for
from test_public_promotion import MultiRepoApi


@pytest.mark.parametrize("layout_s", [False, True], ids=["public-restore", "layout-s"])
@pytest.mark.parametrize(
    "scenario", ["exact", "alias", "mismatch", "no-pin", "unverified"]
)
def test_baseline_verify_attempts(tmp_path, monkeypatch, layout_s, scenario):
    _check_baseline(tmp_path, monkeypatch, layout_s, scenario)


def test_restore_inspection_exception_retries_next_candidate(tmp_path, monkeypatch):
    _check_baseline(tmp_path, monkeypatch, False, "alias", fail_inspection=True)


def _check_baseline(
    tmp_path, monkeypatch, layout_s, scenario, *, fail_inspection=False
):
    settings = SimpleNamespace(
        active_manifest=tmp_path / "active.json",
        snapshots_dir=tmp_path / "snapshots",
        cache_dir=tmp_path / "cache",
    )
    monkeypatch.setattr(
        p, "_manifest_path", lambda settings, rid: tmp_path / f"{rid}.json"
    )
    repo = "kapanet-dev/data"
    head, old_sha = "b" * 40, "c" * 40
    name, body = "schemas/baseline.json", b'{"current":true}'
    api = MultiRepoApi()
    api.repos[repo] = {"private": False, "sha": head}
    files = {name: body}
    if scenario == "alias" and not layout_s:
        files["schemas/z.json"] = b'{"extra":true}'
    api.history[repo, head] = files
    writer = _HubWriter(
        api,
        "kapanet-dev",
        "data",
        role="market",
        expected_visibility="public",
        secret_values=lambda: [FakeSecret()],
        terms_evidence={
            "synthetic": {"terms_reviewed": True, "terms_basis": "fixture"}
        },
    )

    if fail_inspection:
        inspect = writer._inspect
        inspected = []

        def fail_once(payload, path, **kwargs):
            inspected.append(path)
            if len(inspected) == 1:
                raise ValueError("synthetic inspection failure")
            return inspect(payload, path, **kwargs)

        monkeypatch.setattr(writer, "_inspect", fail_once)

    original = writer.verify
    attempts = []

    def verify(revision, manifest, *args, **kwargs):
        assert revision == head
        assert kwargs.get("sample_purpose", "verify") == (
            "baseline" if layout_s else "verify"
        )
        assert manifest["hugging_face_revisions"] == [
            {"repo_id": repo, "commit_sha": head}
        ]
        report = original(revision, manifest, *args, **kwargs)
        if scenario == "alias" and not layout_s and not attempts:
            # The first file fails. Do not inspect the valid tail until retry.
            error = "file_verification_failed" if fail_inspection else "hash_mismatch"
            assert report.errors == (error,)
            assert not report.verified_inventory
        attempts.append((manifest["release_id"], report.passed))
        return report

    monkeypatch.setattr(writer, "verify", verify)
    with StateStore(tmp_path / "state.sqlite") as store:
        for n in range(1, 8):
            rid = f"r{n}"
            correct = (n, scenario) in ((4, "exact"), (2, "alias"))
            correct |= n in (3, 5) and scenario in ("mismatch", "no-pin")
            correct |= fail_inspection and n == 4
            m = manifest_for({**files, name: body if correct else b'{"current":false}'})
            m["release_id"] = rid
            refs = [{"repo_id": repo, "commit_sha": old_sha}]
            if n in (1, 7):
                refs = [{"repo_id": "kapanet-dev/data-staging", "commit_sha": head}]
                if not layout_s:
                    m["staging_revision"] = {"repo_id": repo, "commit_sha": head}
            elif n in (2, 6):
                # Only r2 can bind the known alias and current SHA together.
                alias_sha = head if n == 2 and scenario != "no-pin" else old_sha
                alias_pin = {"repo_id": "pacappkor/data", "commit_sha": alias_sha}
                refs = [{"repo_id": "kapanet-dev/data-staging", "commit_sha": head}]
                if layout_s:
                    m["staging_revision"] = alias_pin
                else:
                    refs.append(alias_pin)
            elif n == 4 and scenario != "no-pin":
                pin = {"repo_id": repo, "commit_sha": head}
                if layout_s:
                    m["staging_revision"] = pin
                    refs = [{"repo_id": "other/data", "commit_sha": old_sha}]
                else:
                    refs = [pin]
            m["hugging_face_revisions"] = refs
            dump_manifest(m, tmp_path / f"{rid}.json")
            at = f"2026-12-01T00:00:0{n}+00:00"
            history = [
                {
                    "state": "published",
                    "at": at,
                    "evidence": {
                        "commit_reread": True,
                        "published_manifest_sha256": manifest_digest(m),
                    },
                }
            ]
            store._connection.execute(
                "INSERT INTO releases VALUES (?, ?, ?, ?)",
                (rid, "published", json.dumps(history), at),
            )

        def baseline():
            if layout_s:
                return publish_s._baseline_body(settings, store, writer)[:2]
            return p._public_restore_inventory(settings, store, writer)

        fallback = ["r6", "r5", "r3"] if layout_s else ["r3", "r5", "r6"]
        if scenario == "unverified":
            reason = (
                "layout_s_baseline_unverified"
                if layout_s
                else "public_restore_inventory_unverified"
            )
            with pytest.raises(p.PipelineError, match=reason):
                baseline()
            assert attempts == [(rid, False) for rid in ["r4", "r2", *fallback]]
        else:
            assert baseline() == (files, head)
            if fail_inspection:
                assert inspected == [name, name, "schemas/z.json"]
            if scenario == "exact":
                assert attempts == [("r4", True)]
            elif scenario == "alias":
                assert attempts == [("r4", False), ("r2", True)]
            elif scenario == "mismatch":
                result = [("r6", False), ("r5", True)] if layout_s else [("r3", True)]
                assert attempts == [("r4", False), ("r2", False), *result]
            else:
                older = (
                    [("r6", False), ("r5", True)]
                    if layout_s
                    else [("r2", False), ("r3", True)]
                )
                assert attempts == older
