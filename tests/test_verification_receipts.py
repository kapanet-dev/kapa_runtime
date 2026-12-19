# SPDX-License-Identifier: AGPL-3.0-only
"""Persisted exact-commit download receipts (ADR-0014), offline fake Hub only."""

import hashlib

from kapa_runtime.releases.spool import Spool
from kapa_runtime.releases.verification import RECEIPT_COMMITS_KEPT, VerificationSession
from kapa_runtime.storage.state import StateStore
from test_verification_cache import LfsApi, commit, writer


def bound(tmp_path, store, name="verified", **kwargs):
    session = VerificationSession(tmp_path / name)
    session.bind_ledger(store, **kwargs)
    return session


def rows(store):
    return store._connection.execute(
        "SELECT repo_id,commit_sha,path,sha256,size FROM verified_downloads "
        "ORDER BY commit_sha,path"
    ).fetchall()


def setup(tmp_path, mode="valid"):
    api = LfsApi()
    api.metadata_mode = mode
    api.create_repo("owner/data", private=True)
    files = {"data/a.json": b"alpha", "data/b.json": b"bravo"}
    return api, files, commit(api, files)


def read_all(w, sha, files, cache):
    return {
        name: w._download(name, sha, cache, hashlib.sha256(body).hexdigest())
        for name, body in files.items()
    }


def test_receipts_survive_a_restarted_writer_without_lfs(tmp_path):
    # No LFS metadata: only an exact-commit download receipt may serve bytes.
    api, files, sha = setup(tmp_path, "missing")
    with StateStore(tmp_path / "state.sqlite3") as store:
        assert (
            read_all(
                writer(api, tmp_path, session=bound(tmp_path, store)),
                sha,
                files,
                tmp_path / "c",
            )
            == files
        )
        assert len(api.downloads) == 2
        assert [tuple(r) for r in rows(store)] == [
            ("owner/data", sha, name, hashlib.sha256(body).hexdigest(), len(body))
            for name, body in sorted(files.items())
        ]
        restarted = writer(api, tmp_path, session=bound(tmp_path, store))
        assert read_all(restarted, sha, files, tmp_path / "c") == files
        assert len(api.downloads) == 2
        # Another commit with identical bytes is NOT covered by the receipt.
        other = commit(api, {"data/c.json": b"charlie"})
        read_all(
            writer(api, tmp_path, session=bound(tmp_path, store)),
            other,
            files,
            tmp_path / "c",
        )
        assert len(api.downloads) == 4


def test_unbound_session_keeps_invocation_only_receipts(tmp_path):
    api, files, sha = setup(tmp_path, "missing")
    with StateStore(tmp_path / "state.sqlite3") as store:
        read_all(
            writer(api, tmp_path, session=VerificationSession(tmp_path / "verified")),
            sha,
            files,
            tmp_path / "c",
        )
        read_all(
            writer(api, tmp_path, session=VerificationSession(tmp_path / "verified")),
            sha,
            files,
            tmp_path / "c",
        )
        assert len(api.downloads) == 4
        assert not store._connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='verified_downloads'"
        ).fetchone()


def test_contradictory_metadata_revokes_persisted_receipt(tmp_path):
    api, files, sha = setup(tmp_path)
    with StateStore(tmp_path / "state.sqlite3") as store:
        read_all(
            writer(api, tmp_path, session=bound(tmp_path, store)),
            sha,
            files,
            tmp_path / "c",
        )
        api.metadata_mode = "tampered"
        read_all(
            writer(api, tmp_path, session=bound(tmp_path, store)),
            sha,
            files,
            tmp_path / "c",
        )
        assert len(api.downloads) == 4
        # Downloads re-issue receipts only after the bytes hash-check again.
        assert len(rows(store)) == 2


def test_revocation_is_bound_to_the_disproven_digest(tmp_path):
    # A caller expecting a different digest must not erase a receipt whose
    # SHA-256 the pinned metadata does not contradict (ADR-0015 item 6).
    api, files, sha = setup(tmp_path)
    with StateStore(tmp_path / "state.sqlite3") as store:
        session = bound(tmp_path, store)
        read_all(writer(api, tmp_path, session=session), sha, files, tmp_path / "c")
        before = rows(store)
        name = "data/a.json"
        info = api.get_paths_info(
            "owner/data", [name], repo_type="dataset", revision=sha, expand=True
        )[0]
        assert session.read(("owner/data", sha, name, "f" * 64), info) is None
        assert rows(store) == before
        # Metadata contradicting the receipted digest still revokes that receipt.
        api.metadata_mode = "tampered"
        info = api.get_paths_info(
            "owner/data", [name], repo_type="dataset", revision=sha, expand=True
        )[0]
        digest = hashlib.sha256(files[name]).hexdigest()
        assert session.read(("owner/data", sha, name, digest), info) is None
        assert [r[2] for r in rows(store)] == ["data/b.json"]


def test_missing_cache_blob_uses_the_spool_then_downloads(tmp_path):
    api, files, sha = setup(tmp_path, "missing")
    spool = Spool(tmp_path / "publication-spool")
    spool.put(files["data/a.json"])
    with StateStore(tmp_path / "state.sqlite3") as store:
        read_all(
            writer(api, tmp_path, session=bound(tmp_path, store)),
            sha,
            files,
            tmp_path / "c",
        )
        for blob in (tmp_path / "verified").iterdir():
            blob.unlink()
        restarted = writer(
            api,
            tmp_path,
            session=bound(tmp_path, store, name="verified", sources=(spool,)),
        )
        assert read_all(restarted, sha, files, tmp_path / "c") == files
        assert [d[2] for d in api.downloads] == [
            "data/a.json",
            "data/b.json",
            "data/b.json",
        ]


def test_corrupt_cache_blob_is_never_served(tmp_path):
    api, files, sha = setup(tmp_path, "missing")
    with StateStore(tmp_path / "state.sqlite3") as store:
        read_all(
            writer(api, tmp_path, session=bound(tmp_path, store)),
            sha,
            files,
            tmp_path / "c",
        )
        target = (
            tmp_path / "verified" / hashlib.sha256(files["data/a.json"]).hexdigest()
        )
        target.write_bytes(b"alphA")
        assert (
            read_all(
                writer(api, tmp_path, session=bound(tmp_path, store)),
                sha,
                files,
                tmp_path / "c",
            )
            == files
        )
        assert [d[2] for d in api.downloads][2:] == ["data/a.json"]


def test_receipts_are_pruned_to_recent_commits(tmp_path):
    api, files, _ = setup(tmp_path, "missing")
    with StateStore(tmp_path / "state.sqlite3") as store:
        shas = []
        for number in range(RECEIPT_COMMITS_KEPT + 3):
            body = f"payload {number}".encode()
            sha = commit(api, {"data/a.json": body})
            shas.append(sha)
            read_all(
                writer(api, tmp_path, session=bound(tmp_path, store)),
                sha,
                {"data/a.json": body},
                tmp_path / "c",
            )
        kept = {r[1] for r in rows(store)}
        assert kept == set(shas[-RECEIPT_COMMITS_KEPT:])


def test_closed_ledger_falls_back_to_the_full_path(tmp_path):
    api, files, sha = setup(tmp_path, "missing")
    store = StateStore(tmp_path / "state.sqlite3")
    session = bound(tmp_path, store)
    store.close()
    assert (
        read_all(writer(api, tmp_path, session=session), sha, files, tmp_path / "c")
        == files
    )
    assert len(api.downloads) == 2
