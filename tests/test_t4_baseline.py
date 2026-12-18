# SPDX-License-Identifier: AGPL-3.0-only
"""Offline replay of the existing apartment writer, not an operator smoke test."""

from contextlib import closing, contextmanager
from datetime import datetime
from functools import wraps
from hashlib import sha1, sha256
from inspect import signature
from itertools import count, groupby
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import threading
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
from uuid import UUID

from huggingface_hub import CommitOperationAdd, CommitOperationDelete
import httpx
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
# The launcher must not import runtime code from the working tree. The worker
# uses the source materialized from Git, ahead of any editable installation.
WORKER = __name__ == "__main__" and sys.argv[1:] == ["--replay-worker"]
if WORKER:
    sys.path.insert(0, str(ROOT / "src"))
if __name__ != "__main__" or WORKER:
    from kapa_runtime import accumulation, daily, pipeline
    from kapa_runtime.config import RuntimeSettings
    from kapa_runtime.credentials import Secret
    from kapa_runtime.releases import (
        batch,
        bootstrap,
        manifest,
        migrate_s,
        publish_s,
        s_accumulation,
    )
    from kapa_runtime.storage import state

GOLDEN = ROOT / "tests/fixtures/t4/golden.json"
BASELINE = "27f43a5af7a87d2e612e4320ba820225ce3ad1b3"
REVISION = "a" * 40
VERSION = "t4-apartment-replay/3"
NOW = datetime.fromisoformat("2026-11-12T12:00:00+09:00")
KEY = "TESTKEY-not-real"
XML = ("sale.xml", "rent.xml", "zero.xml")
LICENSE = "SPDX-License-Identifier: AGPL-3.0-only"
INPUTS = (*(f"tests/fixtures/rtms/{name}" for name in XML), "uv.lock")


class UntracedSQLite(AssertionError):
    """A replay SQLite connection bypassed the tracing wrapper."""


class SQLiteAudit:
    """Bind every SQLite connection opened during one replay to its opener.

    CPython 3.12 raises ``sqlite3.connect`` and ``sqlite3.connect/handle``
    audit events from ``Connection.__init__`` itself, so the check holds no
    matter how runtime code reached ``connect`` (module attribute, a
    ``from sqlite3 import connect`` alias, or the ``Connection`` class).
    """

    def __init__(self):
        self.connections = []  # [kind, database] for every connection, in order
        self.violations = []
        self._pending = {}  # thread id -> the wrapper call now inside connect()

    def open(self, connect, kind, database, *args, **kwargs):
        ident = threading.get_ident()
        assert ident not in self._pending, "nested SQLite open in one thread"
        pending = self._pending[ident] = {
            "kind": kind,
            "database": None,
            "handle": None,
        }
        try:
            con = connect(database, *args, **kwargs)
        finally:
            del self._pending[ident]
        if pending["handle"] is not con or pending["database"] != str(database):
            con.close()
            self.fail(
                f"{kind} SQLite open of {str(database)!r} did not match its audit events"
            )
        return con

    def event(self, event, args):
        pending = self._pending.get(threading.get_ident())
        if event == "sqlite3.connect":
            database = str(args[0])
            self.connections.append(
                [pending["kind"] if pending else "untraced", database]
            )
            if pending is None or pending["database"] is not None:
                self.fail(
                    f"untraced SQLite connection to {database!r}: replay connections must be "
                    "opened through the tracing wrapper so every statement is bound by the golden"
                )
            pending["database"] = database
        elif event == "sqlite3.connect/handle":
            if (
                pending is None
                or pending["database"] is None
                or pending["handle"] is not None
            ):
                self.fail(
                    "untraced SQLite connection handle: replay connections must be opened "
                    "through the tracing wrapper so every statement is bound by the golden"
                )
            pending["handle"] = args[0]

    def fail(self, message):
        # Record first: runtime code may swallow the exception raised here.
        self.violations.append(message)
        raise UntracedSQLite(message)

    def check(self):
        if self.violations:
            raise UntracedSQLite("; ".join(self.violations))


_SQLITE_AUDIT = None
_SQLITE_HOOKED = False


def _sqlite_audit_hook(event, args):
    # Audit hooks cannot be removed; outside an active replay this is a no-op.
    audit = _SQLITE_AUDIT
    if audit is not None and event in ("sqlite3.connect", "sqlite3.connect/handle"):
        audit.event(event, args)


@contextmanager
def sqlite_audit():
    global _SQLITE_AUDIT, _SQLITE_HOOKED
    assert _SQLITE_AUDIT is None, "T4 replays do not nest"
    if not _SQLITE_HOOKED:
        sys.addaudithook(_sqlite_audit_hook)
        _SQLITE_HOOKED = True
    audit = _SQLITE_AUDIT = SQLiteAudit()
    try:
        yield audit
    except BaseException as exc:
        # Report a bypass even if runtime code converted the hook's error.
        if audit.violations and not isinstance(exc, UntracedSQLite):
            raise UntracedSQLite("; ".join(audit.violations)) from exc
        raise
    finally:
        _SQLITE_AUDIT = None
    audit.check()


def trace_hub(method):
    parameters = signature(method)

    @wraps(method)
    def traced(self, *args, **kwargs):
        values = dict(parameters.bind(self, *args, **kwargs).arguments)
        del values["self"]
        values.update(values.pop("kwargs", {}))
        if "cache_dir" in values:
            values["cache_dir"] = (
                Path(values["cache_dir"]).relative_to(self.root).as_posix()
            )
        if "operations" in values:
            # Preserve request order. Pass the same materialized iterable to
            # the fake and bind add payload bytes without logging their contents.
            operations = list(values["operations"])
            kwargs["operations"] = operations
            values["operations"] = []
            for op in operations:
                record = {"type": type(op).__name__, "path": op.path_in_repo}
                if isinstance(op, CommitOperationAdd):
                    body = op.path_or_fileobj
                    record["sha256"] = digest(
                        Path(body).read_bytes()
                        if isinstance(body, (str, Path))
                        else body
                    )
                elif isinstance(op, CommitOperationDelete):
                    record["is_folder"] = op.is_folder
                values["operations"].append(record)
        # Copy all arguments into JSON shape now, including extra keywords.
        self.trace.append([method.__name__, json.loads(encode(values))])
        return method(self, *args, **kwargs)

    return traced


class ReplayHub:
    """An in-memory, two-repo CAS fixture with immutable trees and tags."""

    def __init__(self, root):
        self.root = root
        self.trace = []
        self.private = {"owner/data": False, "owner/data-staging": True}
        self.head = dict.fromkeys(self.private, "0" * 40)
        self.trees = {(repo, pin): {} for repo, pin in self.head.items()}
        self.parents = {}
        self.tags = {}
        self.commits = []
        self.operations = []

    @trace_hub
    def repo_info(self, repo_id, *, revision=None, **kwargs):
        pin = (
            self.head[repo_id]
            if revision is None
            else self.tags[repo_id, revision.removeprefix("refs/tags/")]
        )
        return SimpleNamespace(private=self.private[repo_id], sha=pin)

    @trace_hub
    def create_commit(
        self, repo_id, *, operations, parent_commit, commit_message, **kwargs
    ):
        assert self.head[repo_id] == parent_commit, "fake Hub CAS mismatch"
        tree = self.trees[repo_id, parent_commit].copy()
        self.operations.append(
            {
                "repo": repo_id,
                "parent": parent_commit,
                "message": commit_message,
                "paths": sorted(
                    [type(op).__name__, op.path_in_repo] for op in operations
                ),
            }
        )
        for op in operations:
            path = op.path_in_repo
            if isinstance(op, CommitOperationDelete):
                if op.is_folder:
                    for name in tuple(tree):
                        if name.startswith(path):
                            del tree[name]
                else:
                    tree.pop(path, None)
            else:
                assert isinstance(op, CommitOperationAdd)
                payload = op.path_or_fileobj
                tree[path] = (
                    Path(payload).read_bytes()
                    if isinstance(payload, (str, Path))
                    else payload
                )
                assert isinstance(tree[path], bytes)
        pin = format(len(self.commits) + 1, "040x")
        self.head[repo_id] = pin
        self.trees[repo_id, pin] = tree
        self.parents[repo_id, pin] = parent_commit, commit_message
        self.commits.append((repo_id, pin, tree))
        return SimpleNamespace(oid=pin)

    @trace_hub
    def list_repo_commits(self, repo_id, *, revision, **kwargs):
        commits = []
        while True:
            parent = self.parents.get((repo_id, revision))
            commits.append(
                SimpleNamespace(
                    commit_id=revision, title=parent[1] if parent else "Initial commit"
                )
            )
            if parent is None:
                return commits
            revision = parent[0]

    @trace_hub
    def list_repo_files(self, repo_id, *, revision, **kwargs):
        return list(self.trees[repo_id, revision])

    @trace_hub
    def list_repo_refs(self, repo_id, **kwargs):
        return SimpleNamespace(
            tags=[
                SimpleNamespace(name=name, target_commit=pin)
                for (repo, name), pin in self.tags.items()
                if repo == repo_id
            ]
        )

    @trace_hub
    def create_tag(self, repo_id, *, tag, revision, **kwargs):
        assert (repo_id, tag) not in self.tags and (repo_id, revision) in self.trees
        self.tags[repo_id, tag] = revision

    @trace_hub
    def get_paths_info(self, repo_id, paths, *, revision, expand, **kwargs):
        assert expand is True
        tree = self.trees[repo_id, revision]
        return [
            SimpleNamespace(
                path=name, size=len(tree[name]), blob_id=sha1(tree[name]).hexdigest()
            )
            for name in paths
        ]

    @trace_hub
    def hf_hub_download(self, repo_id, filename, *, revision, cache_dir, **kwargs):
        path = Path(cache_dir) / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(self.trees[repo_id, revision][filename])
        return str(path)


def encode(value):
    return (
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode()


def digest(body):
    return sha256(body).hexdigest()


def isolated_env():
    env = {
        k: v
        for k, v in os.environ.items()
        if k.upper() in {"PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP"}
    }
    return dict(
        env,
        GIT_CONFIG_NOSYSTEM="1",
        GIT_CONFIG_GLOBAL=os.devnull,
        GIT_TERMINAL_PROMPT="0",
        GIT_NO_REPLACE_OBJECTS="1",
        GIT_NO_LAZY_FETCH="1",
    )


def git_bytes(*args, repo=ROOT):
    return subprocess.check_output(
        [
            "git",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "protocol.allow=never",
            "-C",
            str(repo),
            *args,
        ],
        env=isolated_env(),
    )


def git(*args, repo=ROOT):
    return git_bytes(*args, repo=repo).decode("utf-8").strip()


@pytest.fixture
def fixed(monkeypatch):
    assert Path(pipeline.__file__).resolve().is_relative_to(ROOT / "src"), (
        "install this runtime checkout"
    )
    freeze(monkeypatch)


def freeze(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            # Preserve datetime subclass identity for manifest/schema checks.
            value = NOW.astimezone(tz) if tz else NOW.replace(tzinfo=None)
            return cls.fromisoformat(value.isoformat())

    for module in (
        pipeline,
        pipeline.molit_rtms,
        accumulation,
        state,
        manifest,
        bootstrap,
        migrate_s,
        batch,
        publish_s,
        s_accumulation,
    ):
        monkeypatch.setattr(module, "datetime", Clock)
    # The Hub trace is ordered: run pinned downloads one at a time. Parallel
    # fetch workers (ADR-0016) have their own tests; absent on older baselines.
    from kapa_runtime.releases import hf

    monkeypatch.setattr(hf, "DOWNLOAD_WORKERS", 1, raising=False)
    serial = count(1)
    for module in (pipeline, pipeline.molit_rtms, accumulation, batch):
        monkeypatch.setattr(module, "uuid4", lambda: UUID(int=next(serial)))

    def unexpected(*args, **kwargs):
        pytest.fail("live network is forbidden in the T4 replay")

    monkeypatch.setattr(socket.socket, "connect", unexpected)
    monkeypatch.setattr(socket.socket, "connect_ex", unexpected)
    monkeypatch.setattr(socket, "getaddrinfo", unexpected)
    monkeypatch.setattr(pipeline, "_HubApi", unexpected)
    monkeypatch.setattr(pipeline, "load_secret", lambda *args: Secret(KEY))


def settings_for(root, revision):
    settings = RuntimeSettings(
        root,
        root / "runtime",
        sibling_repos=(),
        required_repos=(),
        hf_namespace="owner",
        hf_repos={"market": "data"},
        hf_visibilities={"market": "public"},
        credential_env={"data_go_kr": "T4_FAKE_KEY"},
    )
    pipeline._json_write(
        settings.data_root / "operator-policy.json",
        {
            "accumulation_smoke_verified": True,
            "accumulation_scope": {
                "lawd_codes": ["11110"],
                "start": "202610",
                "end": "202610",
                "batch_cap": 1,
            },
            "fixture_evidence": {"passed": True, "github_revision": revision},
            "services": {
                s: {
                    "max_requests": 3,
                    "terms_reviewed": True,
                    "terms_basis": "Synthetic fixture; not an operator approval",
                }
                for s in pipeline.SERVICES
            },
        },
    )
    return settings


def provider():
    payloads = {
        name: (ROOT / "tests/fixtures/rtms" / name)
        .read_bytes()
        .replace(b"<numOfRows>1</numOfRows>", b"<numOfRows>1000</numOfRows>")
        for name in XML
    }
    calls = []

    def send(request, *, interrupt_rent=False):
        params = request.url.params
        assert request.method == "GET" and request.url.scheme == "https"
        assert request.url.host == "apis.data.go.kr" and request.url.port is None
        month = params["DEAL_YMD"]
        assert sorted(params.multi_items()) == sorted(
            {
                "LAWD_CD": "11110",
                "serviceKey": KEY,
                "pageNo": "1",
                "numOfRows": "1000",
                "DEAL_YMD": month,
            }.items()
        )
        kind = {
            "/1613000/RTMSDataSvcAptTrade/getRTMSDataSvcAptTrade": "sale",
            "/1613000/RTMSDataSvcAptRent/getRTMSDataSvcAptRent": "rent",
        }[request.url.path]
        if interrupt_rent and kind == "rent":
            assert month == "202611"
            calls.append([month, "rent-interrupted"])
            raise KeyboardInterrupt
        calls.append([month, kind])
        payload = payloads[
            {
                "202510": kind + ".xml",
                "202610": "zero.xml",
                "202611": "sale.xml" if kind == "sale" else "zero.xml",
            }[month]
        ]
        if month == "202611" and kind == "sale":
            payload = payload.replace(
                b"<dealMonth>10</dealMonth><dealYear>2025</dealYear>",
                b"<dealMonth>11</dealMonth><dealYear>2026</dealYear>",
            )
        return httpx.Response(200, content=payload)

    return send, calls


def collect_p0(settings, http, service):
    return pipeline.collect(
        settings,
        service=service,
        lawd_code="11110",
        deal_ymd="202510",
        release_id="p0",
        client=http,
        clock=lambda: NOW,
    )


def inventory(root):
    return {
        p.relative_to(root).as_posix(): digest(p.read_bytes())
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def capture(settings, api, calls, checkpoint, connect):
    # The writer has unwound at each checkpoint. Capture all runtime files and
    # take a consistent backup of the live DB separately.
    # Open the source read-only: capture must not run the StateStore migrations
    # or otherwise change the state that the interrupted writer will resume.
    source_uri = settings.state_db.as_uri() + "?mode=ro"
    with (
        closing(connect(source_uri, uri=True)) as source,
        closing(connect(checkpoint)) as copy,
    ):
        source.backup(copy)
        assert copy.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        schema = copy.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name"
        ).fetchall()
        rows = {}
        for kind, name, _, _ in schema:
            if kind == "table":
                identifier = '"' + name.replace('"', '""') + '"'
                rows[name] = sorted(
                    copy.execute(f"SELECT * FROM {identifier}").fetchall(), key=encode
                )
        logical = {
            "schema": schema,
            "rows": rows,
            "user_version": copy.execute("PRAGMA user_version").fetchone()[0],
        }
    files = inventory(settings.data_root)
    del files[settings.state_db.relative_to(settings.data_root).as_posix()]
    return {
        "files": files,
        "checkpoint_sha256": digest(checkpoint.read_bytes()),
        "state_sha256": digest(encode(logical)),
        "provider_calls": list(calls),
        "hub_commits": [
            {
                "repo": repo,
                "pin": pin,
                "files": {n: digest(b) for n, b in files.items()},
            }
            for repo, pin, files in api.commits
        ],
        "hub_operations": list(api.operations),
        "hub_tags": [
            [repo, name, pin] for (repo, name), pin in sorted(api.tags.items())
        ],
    }


def normalize_sql(statements):
    # Independent groups are fed in filesystem iteration order. Canonicalize
    # only consecutive inserts into the scratch builder; keep every statement
    # and its multiplicity, and preserve all other order (notably ledger DDL).
    def independent_insert(entry):
        return entry[0] == "groups.sqlite" and entry[1].startswith(
            "INSERT INTO data VALUES "
        )

    result = []
    for independent, run in groupby(statements, key=independent_insert):
        result.extend(sorted(run) if independent else run)
    return result


def replay(root, monkeypatch):
    with sqlite_audit() as audit:
        return audited_replay(root, monkeypatch, audit)


def audited_replay(root, monkeypatch, audit):
    monkeypatch.setattr(pipeline, "_git_revision", lambda settings: REVISION)
    settings = settings_for(root, REVISION)
    api = ReplayHub(settings.data_root)
    send, calls = provider()
    snapshots = {}
    sql = []
    connect = sqlite3.connect

    def traced_connect(database, *args, **kwargs):
        con = audit.open(connect, "traced", database, *args, **kwargs)
        # The scratch DB directory names include random suffixes; the database
        # basenames distinguish the ledger and each kind of scratch database.
        name = (
            Path(database).name
            if not kwargs.get("uri")
            else str(database).rsplit("/", 1)[-1]
        )
        con.set_trace_callback(lambda statement: sql.append([name, statement.strip()]))
        return con

    def inspect_connect(database, *args, **kwargs):
        # Snapshot inspection only; deliberately untraced, but still audited.
        return audit.open(connect, "inspection", database, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", traced_connect)
    hub_offset = sql_offset = 0

    def snapshot(name):
        nonlocal hub_offset, sql_offset
        audit.check()
        snapshots[name] = {
            **capture(
                settings, api, calls, root / (name + ".sqlite3"), inspect_connect
            ),
            "hub_trace": api.trace[hub_offset:],
            "sqlite_trace": normalize_sql(sql[sql_offset:]),
        }
        hub_offset, sql_offset = len(api.trace), len(sql)

    def active(rid, *, cumulative):
        assert (
            pipeline.activate(settings, release_id=rid, cumulative=cumulative, api=api)[
                "state"
            ]
            == "active"
        )
        found = pipeline.query(settings, filters={"lawd_code": "11110"})
        assert found["snapshot_id"] == rid and found["total"] == (
            3 if rid == "s" else 2
        )
        m = pipeline._read_manifest(settings.active_manifest)
        assert m["github_revisions"][f"{manifest.GITHUB_ORG}/kapa_runtime"] == REVISION
        if rid in ("p0", "v2", "v2-batch"):
            assert m["quality"]["fixture_revision"] == REVISION

    with httpx.Client(transport=httpx.MockTransport(send), trust_env=False) as http:
        assert collect_p0(settings, http, pipeline.SERVICES[0])["state"] == "collecting"
        transition = state.StateStore.transition_release

        def stop_normalized(self, rid, target, evidence, **kwargs):
            if target == "normalized":
                raise KeyboardInterrupt
            return transition(self, rid, target, evidence, **kwargs)

        with monkeypatch.context() as fault:
            fault.setattr(state.StateStore, "transition_release", stop_normalized)
            with pytest.raises(KeyboardInterrupt):
                collect_p0(settings, http, pipeline.SERVICES[1])
        snapshot("p0-interrupted")
        assert collect_p0(settings, http, pipeline.SERVICES[1])["recovered"] is True
        assert calls == [["202510", "sale"], ["202510", "rent"]]
        assert pipeline.build(settings, release_id="p0")["state"] == "validated"
        assert (
            pipeline.publish(settings, release_id="p0", api=api)["state"] == "published"
        )
        active("p0", cumulative=False)
        snapshot("p0-active")

        # Replay a v2 publication whose public CAS landed without a receipt.
        def lose_public_ack(original):
            def send(repo, **kwargs):
                result = original(repo, **kwargs)
                if repo == "owner/data":
                    raise KeyboardInterrupt
                return result

            return send

        with monkeypatch.context() as fault:
            fault.setattr(api, "create_commit", lose_public_ack(api.create_commit))
            with pytest.raises(KeyboardInterrupt):
                bootstrap.bootstrap_cumulative(settings, release_id="v2", api=api)
        snapshot("v2-interrupted")
        writes = len(api.commits)
        assert (
            bootstrap.bootstrap_cumulative(settings, release_id="v2", api=api)["state"]
            == "published"
        )
        assert len(api.commits) == writes
        active("v2", cumulative=True)
        snapshot("v2-active")

        # Exercise the preserved v2 batch kernel as well as bootstrap. The
        # current runtime still refuses *new* v2 jobs in normal operation.
        with monkeypatch.context() as legacy:
            legacy.setattr(
                accumulation, "_require_s_layout_for_new_job", lambda parent: None
            )
            assert (
                accumulation.collect_batch(
                    settings, job_id="v2-batch", client=http, clock=lambda: NOW
                )["state"]
                == "validated"
            )
        assert (
            batch.publish_batch(settings, job_id="v2-batch", api=api)["state"]
            == "published"
        )
        active("v2-batch", cumulative=True)
        snapshot("v2-batch-active")

        policy = pipeline._policy(settings)
        policy["accumulation_scope"].update(start="202611", end="202611")
        pipeline._json_write(settings.data_root / "operator-policy.json", policy)
        assert (
            migrate_s.migrate_layout_s(
                settings, release_id="migration", apply=True, api=api
            )["state"]
            == "published"
        )
        active("migration", cumulative=True)
        snapshot("s-migrated")
        # Interrupt after the sale's durable observation, before rent's
        # response. Resume must reuse sale and fetch only the missing sibling.
        transport = httpx.MockTransport(
            lambda request: send(request, interrupt_rent=True)
        )
        with httpx.Client(transport=transport, trust_env=False) as interrupted:
            with pytest.raises(KeyboardInterrupt):
                accumulation.collect_batch(
                    settings, job_id="s", client=interrupted, clock=lambda: NOW
                )
        snapshot("s-collection-interrupted")
        assert (
            accumulation.collect_batch(
                settings, job_id="s", client=http, clock=lambda: NOW
            )["state"]
            == "validated"
        )
        with monkeypatch.context() as fault:
            fault.setattr(api, "create_commit", lose_public_ack(api.create_commit))
            with pytest.raises(KeyboardInterrupt):
                batch.publish_batch(settings, job_id="s", api=api)
        snapshot("s-interrupted")
        writes = len(api.commits)
        assert (
            batch.publish_batch(settings, job_id="s", api=api)["state"] == "published"
        )
        assert len(api.commits) == writes
        active("s", cumulative=True)
        snapshot("s-active")
        assert calls == [
            ["202510", "sale"],
            ["202510", "rent"],
            ["202610", "sale"],
            ["202610", "rent"],
            ["202611", "sale"],
            ["202611", "rent-interrupted"],
            ["202611", "rent"],
        ]
    audit.check()
    assert audit.connections and all(
        kind != "untraced" for kind, _ in audit.connections
    )
    return snapshots


def provenance():
    return {
        "license": LICENSE,
        "format": VERSION,
        "baseline_sha": BASELINE,
        "synthetic_revision": REVISION,
        "harness_sha256": digest(Path(__file__).read_bytes()),
        "python": "3.12.13",
        "uv": "0.11.14",
        "inputs": {name: digest((ROOT / name).read_bytes()) for name in INPUTS},
    }


def read_golden():
    recorded = json.loads(GOLDEN.read_bytes())
    seal = recorded.pop("package_sha256")
    assert seal == digest(encode(recorded)), "T4 golden package digest mismatch"
    metadata = recorded["provenance"]
    assert metadata == provenance(), "T4 provenance or pinned inputs changed"
    return recorded["snapshots"]


def compare(actual, expected_snapshots):
    assert actual.keys() == expected_snapshots.keys()
    for name, snapshot in actual.items():
        expected = expected_snapshots[name]
        assert snapshot.keys() == expected.keys(), name
        for field in snapshot:
            assert snapshot[field] == expected[field], f"{name}: {field}"


def test_t4_byte_replay(tmp_path, monkeypatch, fixed):
    compare(replay(tmp_path, monkeypatch), read_golden())


@pytest.mark.parametrize("field", ["hub_trace", "sqlite_trace"])
def test_t4_rejects_an_extra_operation(tmp_path, monkeypatch, fixed, field):
    if field == "hub_trace":
        from kapa_runtime.releases.hf import _HubWriter

        original = _HubWriter._private

        def duplicate_info(self):
            original(self)
            return original(self)

        monkeypatch.setattr(_HubWriter, "_private", duplicate_info)
    else:
        original = state.StateStore._migrate

        def duplicate_ddl(self):
            original(self)
            self._connection.execute(
                "CREATE TABLE IF NOT EXISTS runs (run_id TEXT PRIMARY KEY, data TEXT NOT NULL)"
            )

        monkeypatch.setattr(state.StateStore, "_migrate", duplicate_ddl)

    actual, expected = replay(tmp_path, monkeypatch), read_golden()
    # The old byte/state gate would pass these mutants. Prove only the new
    # trace detects each one, using the same comparator as the head replay.
    for phase in actual:
        assert {k: v for k, v in actual[phase].items() if k != field} == {
            k: v for k, v in expected[phase].items() if k != field
        }, phase
    with pytest.raises(AssertionError, match=f": {field}"):
        compare(actual, expected)


# Runtime-shaped code that bypasses the patched module attribute by binding
# connect at import time. Loaded as a module; src/ is never edited.
UNTRACED_WRITER = """
import sqlite3
from sqlite3 import connect as open_db


def drop_missing_index(path, opener, swallow):
    try:
        con = open_db(path) if opener == 'imported-connect' else sqlite3.Connection(path)
    except Exception:
        if swallow:
            return
        raise
    try:
        con.execute('DROP INDEX IF EXISTS review_nonexistent')
    finally:
        con.close()
"""


@pytest.mark.parametrize("swallow", [False, True], ids=["raised", "swallowed"])
@pytest.mark.parametrize("opener", ["imported-connect", "connection-class"])
def test_t4_rejects_untraced_sqlite_connection(
    tmp_path, monkeypatch, fixed, opener, swallow
):
    writer = ModuleType("t4_untraced_writer")
    exec(compile(UNTRACED_WRITER, "<t4_untraced_writer>", "exec"), writer.__dict__)
    original = state.StateStore._migrate

    def untraced_ddl(self):
        original(self)
        writer.drop_missing_index(self.path, opener, swallow)

    monkeypatch.setattr(state.StateStore, "_migrate", untraced_ddl)
    with pytest.raises(
        UntracedSQLite, match=r"untraced SQLite connection to '[^']*runtime\.sqlite3'"
    ):
        replay(tmp_path, monkeypatch)
    # The hook stays installed for the process but is inert outside a replay.
    # (sqlite3.connect is still the replay wrapper until monkeypatch undoes it.)
    with closing(sqlite3.Connection(":memory:")) as con:
        con.execute("DROP INDEX IF EXISTS review_nonexistent")


def test_t4_real_checkout_revision_binding(tmp_path, monkeypatch, fixed):
    # Deliberately no _git_revision patch. The independent expected value is
    # Git HEAD, not a fixture revision or CI variable supplied by the caller.
    actual = git("rev-parse", "--verify", "HEAD")
    wrong = "b" * 40 if actual != "b" * 40 else "c" * 40
    workflow = yaml.safe_load((ROOT / ".github/workflows/accumulate.yml").read_bytes())
    steps = workflow["jobs"]["collect"]["steps"]
    approval = next(
        s["run"]
        for s in steps
        if s.get("name") == "Verify checked-out runtime revision"
    )
    evidence = next(s["run"] for s in steps if s.get("id") == "evidence")
    script = evidence.split("python -I - <<'PY'\n", 1)[1].split("\nPY", 1)[0]
    bash = (
        str(Path(git("--exec-path")).parents[2] / "bin/bash.exe")
        if os.name == "nt"
        else "bash"
    )
    env = isolated_env()
    for approved, expected in ((wrong, False), (actual, True)):
        result = subprocess.run(
            [bash, "--noprofile", "--norc", "-c", approval],
            cwd=ROOT,
            capture_output=True,
            env={**env, "APPROVED_RUNTIME_SHA": approved},
            check=False,
        )
        assert (result.returncode == 0) == expected, result.stderr
        if not expected:
            assert b"Checked-out runtime does not match" in result.stdout

    settings = settings_for(tmp_path, wrong)
    policy_file = settings.data_root / "operator-policy.json"
    (tmp_path / "runtime.json").write_bytes(
        encode({"data_root": str(settings.data_root)})
    )
    send, calls = provider()
    with httpx.Client(transport=httpx.MockTransport(send), trust_env=False) as http:
        for service in pipeline.SERVICES:
            collect_p0(settings, http, service)
    for revision, passed, allowed in (
        (wrong, True, False),
        (actual, False, False),
        (actual, True, True),
    ):
        policy = json.loads(policy_file.read_bytes())
        policy["fixture_evidence"] = {"passed": passed, "github_revision": revision}
        original = encode(policy)
        policy_file.write_bytes(original)
        result = subprocess.run(
            [sys.executable, "-I", "-B", "-c", script],
            cwd=tmp_path,
            env={**env, "RUNNER_TEMP": str(tmp_path), "APPROVED_RUNTIME_SHA": actual},
            capture_output=True,
            check=False,
        )
        assert (result.returncode == 0) == allowed, result.stderr
        assert policy_file.read_bytes() == original
        if not allowed:
            assert b"Restored fixture evidence does not match" in result.stderr
            with pytest.raises(pipeline.PipelineError, match="build_evidence_required"):
                pipeline.build(settings, release_id="p0")
            assert not (settings.manifests_dir / "p0.json").exists()
    assert pipeline.build(settings, release_id="p0")["state"] == "validated"
    result = json.loads((settings.manifests_dir / "p0.json").read_bytes())
    assert result["github_revisions"][f"{manifest.GITHUB_ORG}/kapa_runtime"] == actual
    assert result["quality"]["fixture_revision"] == actual
    assert calls == [["202510", "sale"], ["202510", "rent"]]

    # The local daily entry point must likewise reject an incorrect explicit
    # fixture revision before rewriting policy or starting a collection job.
    def unexpected_plan(*args, **kwargs):
        pytest.fail("a mismatched fixture revision must stop before planning")

    monkeypatch.setattr(accumulation, "plan", unexpected_plan)
    original = policy_file.read_bytes()
    assert (
        daily.daily_run(settings, fixture_revision=wrong, clock=lambda: NOW)["state"]
        == "failed"
    )
    assert not (settings.data_root / "daily/pending-job.txt").exists()
    assert policy_file.read_bytes() == original


def materialize(repo, revision, destination):
    """Copy raw regular blobs only; never read the index or working tree."""
    records = git_bytes("ls-tree", "-rz", revision, "--", "src", *INPUTS, repo=repo)
    for record in records.split(b"\0")[:-1]:
        metadata, name = record.split(b"\t", 1)
        mode, kind, oid = metadata.decode("ascii").split()
        name = name.decode("utf-8")
        path = destination / name
        if (
            mode not in {"100644", "100755"}
            or kind != "blob"
            or not path.resolve().is_relative_to(destination)
            or "\\" in name
            or (not name.startswith("src/") and name not in INPUTS)
        ):
            raise ValueError(f"Unexpected baseline tree entry: {name}")
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as output:
            output.write(git_bytes("cat-file", "blob", oid, repo=repo))


def test_t4_materializes_pinned_blobs_despite_hidden_edits(tmp_path):
    repo, exported = tmp_path / "repo", tmp_path / "exported"
    repo.mkdir()
    git("init", "-q", repo=repo)
    paths = ["src/kapa_runtime/pipeline.py", INPUTS[0]]
    for relative in paths:
        source = repo / relative
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(b"pinned\n")
    git("add", "--", *paths, repo=repo)
    git(
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@example.invalid",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-qm",
        "baseline fixture",
        repo=repo,
    )
    commit = git("rev-parse", "HEAD", repo=repo)
    for flag, relative in zip(
        ("assume-unchanged", "skip-worktree"), paths, strict=True
    ):
        git("update-index", "--" + flag, "--", relative, repo=repo)
        (repo / relative).write_bytes(b"hidden local modification\n")
    assert not git("status", "--porcelain", repo=repo)
    materialize(repo, commit, exported)
    for relative in paths:
        assert (exported / relative).read_bytes() == b"pinned\n"


def generate(out):
    # Run an isolated process so an already imported or editable HEAD module
    # cannot contaminate the source exported from the pinned Git object.
    with TemporaryDirectory(prefix="t4-baseline-") as temp:
        checkout = Path(temp).resolve()
        materialize(ROOT, BASELINE, checkout)
        script = checkout / "tests/test_t4_baseline.py"
        script.write_bytes(Path(__file__).read_bytes())
        raw = subprocess.check_output(
            [sys.executable, "-I", "-B", str(script), "--replay-worker"],
            cwd=checkout,
            env=isolated_env(),
        )
    package = json.loads(raw)
    with out.open("xb") as output:
        documented = {**package, "package_sha256": digest(encode(package))}
        output.write((json.dumps(documented, indent=2, sort_keys=True) + "\n").encode())


if __name__ == "__main__":
    if sys.version_info[:3] != (3, 12, 13) or sys.flags.optimize:
        raise SystemExit("Use Python 3.12.13 with assertions enabled")
    if WORKER:
        assert Path(pipeline.__file__).resolve().is_relative_to(ROOT / "src")
        with TemporaryDirectory() as tmp, pytest.MonkeyPatch.context() as patch:
            freeze(patch)
            sys.stdout.buffer.write(
                encode(
                    {"provenance": provenance(), "snapshots": replay(Path(tmp), patch)}
                )
            )
    elif len(sys.argv) == 2:
        out = Path(sys.argv[1]).resolve()
        if out.exists() or out.is_relative_to(ROOT):
            raise SystemExit("Choose a new output path outside the checkout")
        generate(out)
    else:
        raise SystemExit(
            "Usage: python -I -B tests/test_t4_baseline.py NEW_OUTPUT_PATH"
        )
