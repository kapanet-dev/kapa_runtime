# SPDX-License-Identifier: AGPL-3.0-only
import hashlib
import io
import json
import sqlite3
from contextlib import closing
from copy import deepcopy
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kapa_runtime.accumulation import SERVICES, _dataset_card, digest
from kapa_runtime.releases.legacy_recovery import (
    build_legacy_recovery_metadata,
    prepare_legacy_recovery,
    verify_legacy_recovery_inputs,
)
from kapa_runtime.releases.manifest import build_manifest, dumps_manifest
from kapa_runtime.releases.manifest_v2 import coverage_for_partitions, key
from kapa_runtime.storage.parquet import schema_for
from kapa_runtime.storage.state import StateStore


def seed(db, pair_count=30):
    db.execute("BEGIN")
    db.execute("CREATE TABLE batch_publications(job_id TEXT PRIMARY KEY,data TEXT)")
    db.execute("INSERT INTO releases VALUES ('base','active','[]','now')")
    items = [
        {"lawd_code": str(11000 + i), "deal_ymd": "202612"} for i in range(pair_count)
    ]
    plan = {"items": items}
    data = {
        "plan": plan,
        "plan_digest": digest(plan),
        "parent_digest": "a" * 64,
        "snapshot_digest": "b" * 64,
        "parser_version": "v1",
    }
    db.execute(
        "INSERT INTO collection_jobs VALUES ('old','built',?)", (json.dumps(data),)
    )
    overlay = []
    for item in items:
        code, month = item["lawd_code"], item["deal_ymd"]
        db.execute(
            "INSERT INTO work_items VALUES ('old',?,?,'complete')", (code, month)
        )
        for service in SERVICES:
            run = service + code
            obs = "obs-" + run
            evidence = {
                "pages": [1],
                "parser_version": "v1",
                "payload_sha256": digest(run),
            }
            part = dict(
                **item,
                service_id=service,
                run_id=run,
                observation_id=obs,
                producer_release_id="old",
                parser_version="v1",
                rows=1,
                previous_observation=None,
                origin_digest=None,
                evidence_digest=digest(evidence),
            )
            complete = dict(part, pages_received=1, pages_expected=1)
            evidence.update(partition=part, completed=complete)
            overlay.extend(
                [
                    dict(part, producer_release_id="base"),
                    dict(part, previous_observation="prior"),
                ]
            )
            db.execute(
                "INSERT INTO runs VALUES (?,?)",
                (
                    run,
                    json.dumps({"job_id": "old", "run_id": run, "service_id": service}),
                ),
            )
            db.execute(
                "INSERT INTO observations VALUES (?,?,?)",
                (
                    obs,
                    run,
                    json.dumps(
                        dict(complete, count=1, sanitized_payload_sha256=digest(run))
                    ),
                ),
            )
            db.execute(
                "INSERT INTO attempts VALUES (?,'old',?,?,?,?,?,'complete',?)",
                (run, code, month, service, run, obs, json.dumps(evidence)),
            )
    db.commit()
    return {
        "job": "old",
        "parent": {"release_id": "base", "digest": "a" * 64},
        "candidate": "b" * 64,
        "overlay": overlay,
    }


@pytest.fixture
def case(tmp_path):
    with StateStore(tmp_path / "source.sqlite3") as store:
        store.migrate_jobs()
        db = store._connection
        yield db, tmp_path / "receipt.sqlite3", seed(db)


def prepare(db, path, delta):
    raw = json.dumps(delta).encode()
    return prepare_legacy_recovery(db, path, raw, hashlib.sha256(raw).hexdigest())


def test_repeat_and_conflict(case):
    db, path, delta = case
    before = list(db.iterdump())
    result = prepare(*case)
    assert result == prepare(*case)
    assert len(result["links"]) == 60
    assert result["recovery_id"].startswith("recovery-")
    with pytest.raises(ValueError):
        prepare(db, path, dict(delta, packs=[]))
    with closing(sqlite3.connect(path)) as out:
        assert out.execute("SELECT count(*) FROM recovery_plans").fetchone() == (1,)
        out.execute("UPDATE recovery_plans SET payload='{}'")
        out.commit()
    with pytest.raises(ValueError):
        prepare(*case)
    assert list(db.iterdump()) == before


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE collection_jobs SET state='published'",
        "INSERT INTO batch_publications VALUES ('old','{}')",
        "UPDATE work_items SET state='paused'",
        "UPDATE attempts SET state='failed'",
        "UPDATE attempts SET data=json_set(data,'$.pages[0]',2)",
        "UPDATE attempts SET data=json_set(data,'$.completed.rows',2)",
        "UPDATE observations SET data=json_set(data,'$.service_id','wrong')",
        "UPDATE runs SET data='{}'",
        "INSERT INTO attempts SELECT 'dup',job_id,lawd_code,deal_ymd,service_id,run_id,observation_id,state,data FROM attempts LIMIT 1",
    ],
)
def test_refuse_damaged_ledger(case, sql):
    db, path, _ = case
    db.execute(sql)
    db.commit()
    with pytest.raises(ValueError):
        prepare(*case)
    assert not path.exists()


def test_pins_and_overlay(case):
    db, path, delta = case
    with pytest.raises(ValueError):
        prepare_legacy_recovery(db, path, b"{}", "0" * 64)
    for change in [
        {"candidate": "c" * 64},
        {"parent": {"release_id": "base", "digest": "d" * 64}},
        {"overlay": delta["overlay"][:-1]},
        {"overlay": delta["overlay"] * 2},
    ]:
        with pytest.raises(ValueError):
            prepare(db, path, dict(delta, **change))
    assert not path.exists()


def test_rollback_and_retry(case):
    db, path, delta = case
    with closing(sqlite3.connect(path)) as out:
        out.executescript("""
            CREATE TABLE recovery_plans(source TEXT PRIMARY KEY,recovery_id TEXT UNIQUE,payload TEXT NOT NULL);
            CREATE TRIGGER fail AFTER INSERT ON recovery_plans BEGIN SELECT RAISE(FAIL,'interrupt'); END;
        """)
        with pytest.raises(sqlite3.IntegrityError):
            prepare(*case)
        assert not out.execute("SELECT * FROM recovery_plans").fetchall()
        out.execute("DROP TRIGGER fail")
    assert prepare(db, path, delta)["source"] == "old"


def test_before_first_publication(case):
    db, _, _ = case
    db.execute("DROP TABLE batch_publications")
    db.commit()
    before = list(db.iterdump())
    assert len(prepare(*case)["links"]) == 60
    assert list(db.iterdump()) == before


def sha256(body):
    return hashlib.sha256(body).hexdigest()


def parquet_bytes(table, **options):
    stream = io.BytesIO()
    pq.write_table(table, stream, compression="zstd", row_group_size=65536, **options)
    return stream.getvalue()


def output_entry(part, index, table):
    kind = part["service_id"].rsplit("-", 1)[1]
    path = (
        f"data/observations/{part['observation_id']}/asset_type=apartment/"
        f"transaction_type={kind}/lawd_code={part['lawd_code']}/"
        f"contract_year=2026/contract_month=12/part-{index:05}.parquet"
    )
    body = parquet_bytes(
        table, version="2.6", use_dictionary=False, write_statistics=True
    )
    return dict(path=path, rows=table.num_rows, sha256=sha256(body)), body


def recovery_manifest(release, parent, parts, **fields):
    selected = sorted(parts, key=key)
    own = [p for p in selected if p["producer_release_id"] == release]
    scope = [
        dict(lawd_code=code, deal_ymd=month)
        for code, month in sorted({key(p)[:2] for p in own})
    ]
    declared = [
        {k: p[k] for k in ("lawd_code", "deal_ymd", "service_id")} for p in selected
    ]
    return dict(
        build_manifest(
            release_id=release,
            files=[dict(path="README.md", rows=0, sha256=sha256(b"synthetic"))],
            parser_version="v1",
            created_at="2026-12-01T00:00:00Z",
            source_runs=sorted(p["run_id"] for p in own),
            **fields,
        ),
        schema_version="kapa-runtime-release/2",
        release_kind="batch",
        parent_snapshot=parent,
        batch_scope={"declared_pairs": scope},
        selected_partitions=selected,
        coverage=coverage_for_partitions(selected, declared),
        coverage_shards=[],
    )


@pytest.fixture
def inputs(tmp_path):
    with StateStore(tmp_path / "ledger.sqlite3") as store:
        store.migrate_jobs()
        db = store._connection
        delta = seed(db, pair_count=1)
        schema = schema_for("kapa-runtime-data/2")
        changed, parent_parts, retained = [], [], []
        base_files = {
            "README.md": b"synthetic",
            "manifests/release.json": b"parent",
            "data/observations/archive": b"preserved",
        }
        packs, payloads, files = [], {}, {}
        attempts = db.execute(
            "SELECT attempt_id,data FROM attempts ORDER BY service_id"
        ).fetchall()
        for row, (attempt, raw) in enumerate(attempts):
            evidence = json.loads(raw)
            part = evidence["partition"]
            records = [
                {"observation_id": part["observation_id"], "price_krw": price}
                for price in ((10, 20) if row else ())
            ]
            table = pa.Table.from_pylist(records, schema=schema)
            slices = [table.slice(i, 1) for i in range(table.num_rows)] or [table]
            outputs = [
                output_entry(part, i, piece) for i, piece in enumerate(slices, 1)
            ]
            part.update(
                rows=table.num_rows,
                status="success" if row else "zero",
                fetched_at="2026-12-01T00:00:00Z",
                schema="kapa-runtime-data/2",
                files=[entry for entry, _ in outputs],
            )
            files.update((entry["path"], body) for entry, body in outputs)
            evidence["completed"] = dict(part, pages_expected=1, pages_received=1)
            db.execute(
                "UPDATE attempts SET data=? WHERE attempt_id=?",
                (json.dumps(evidence), attempt),
            )
            db.execute(
                "UPDATE observations SET data=json_set(data,'$.count',?) WHERE observation_id=?",
                (part["rows"], part["observation_id"]),
            )
            pack_bytes = parquet_bytes(table)
            pack_sha = sha256(pack_bytes)
            packs.append(
                dict(file=f"part-{row}.parquet", sha256=pack_sha, sources=part["files"])
            )
            payloads[pack_sha] = pack_bytes
            changed.append(part)
            for code, collection in (
                (part["lawd_code"], parent_parts),
                ("11111", retained),
            ):
                old = dict(
                    part,
                    producer_release_id="base",
                    lawd_code=code,
                    observation_id=f"base-{row}-{code}",
                    run_id=f"base-run-{row}-{code}",
                )
                entry, body = output_entry(old, 1, table)
                base_files[entry["path"]] = body
                old["files"] = [entry]
                collection.append(old)
        parent = recovery_manifest(
            "base",
            dict(release_id="prior", digest="a" * 64),
            parent_parts + retained,
            state="published",
            github_revisions={"kapanet-dev/kapa_runtime": "a" * 40},
            hugging_face_revisions=[
                dict(repo_id="kapanet-dev/kapa-market-data", commit_sha="b" * 40)
            ],
        )
        parent["staging_revision"] = dict(
            repo_id="pacappkor/kapa-market-data-staging", commit_sha="c" * 40
        )
        parent_raw = dumps_manifest(parent).encode()
        parent_sha = sha256(parent_raw)
        for part, old in zip(changed, parent_parts, strict=True):
            part["previous_observation"] = dict(
                observation_id=old["observation_id"],
                producer_release_id="base",
                digest=parent_sha,
            )
        overlay = changed + [dict(p, origin_digest=parent_sha) for p in retained]
        delta.update(
            parent=dict(release_id="base", digest=parent_sha),
            overlay=overlay,
            packs=packs,
        )
        candidate = recovery_manifest(
            "old",
            delta["parent"],
            overlay,
            state="validated",
            github_revisions=parent["github_revisions"],
        )
        journal = tmp_path / "receipt.sqlite3"
        calls = []

        def pin_candidate():
            candidate_raw = dumps_manifest(candidate).encode()
            delta["candidate"] = sha256(candidate_raw)
            db.execute(
                "UPDATE collection_jobs SET data=json_set(data,'$.parent_digest',?,"
                "'$.snapshot_digest',?)",
                (parent_sha, delta["candidate"]),
            )
            db.commit()
            return candidate_raw

        def read_pack(sha):
            calls.append(sha)
            return payloads[sha]

        def verify(**options):
            raw = json.dumps(delta).encode()
            options = {
                "parent_manifest": parent_raw,
                "candidate_manifest": frozen_candidate,
                "load_pack": read_pack,
                **options,
            }
            return verify_legacy_recovery_inputs(
                db, journal, raw, sha256(raw), **options
            )

        frozen_candidate = pin_candidate()
        yield SimpleNamespace(
            db=db,
            delta=delta,
            candidate_raw=frozen_candidate,
            parent_raw=parent_raw,
            base_files=base_files,
            pin_candidate=pin_candidate,
            packs=packs,
            payloads=payloads,
            files=files,
            calls=calls,
            journal=journal,
            verify=verify,
        )


def test_replay_inputs_and_revalidate_after_ledger_only_receipt(inputs):
    before = list(inputs.db.iterdump())
    plan = prepare(inputs.db, inputs.journal, inputs.delta)
    result = inputs.verify()
    assert inputs.verify() == result
    assert result["plan"] == plan
    assert result["candidate_manifest"] == inputs.candidate_raw
    assert result["changed_files"] == inputs.files
    assert result["file_evidence"] == {
        f["path"]: dict(f, evidence_digest=p["evidence_digest"])
        for p in inputs.delta["overlay"]
        if p["producer_release_id"] == "old"
        for f in p["files"]
    }
    assert inputs.calls == [p["sha256"] for p in inputs.packs] * 2
    with closing(sqlite3.connect(inputs.journal)) as out:
        assert out.execute("SELECT count(*) FROM recovery_plans").fetchone() == (1,)
    assert list(inputs.db.iterdump()) == before


@pytest.mark.parametrize(
    "damage", ["candidate", "parent", "missing_pack", "pack_bytes", "receipt"]
)
def test_refuse_damage_on_retry(inputs, damage):
    result = inputs.verify()
    sha = inputs.packs[0]["sha256"]
    options = {}
    if damage == "candidate":
        options["candidate_manifest"] = inputs.candidate_raw + b" "
    elif damage == "parent":
        options["parent_manifest"] = inputs.parent_raw + b" "
    elif damage == "missing_pack":
        del inputs.payloads[sha]
    elif damage == "pack_bytes":
        inputs.payloads[sha] += b" "
    else:
        with closing(sqlite3.connect(inputs.journal)) as out, out:
            out.execute("UPDATE recovery_plans SET payload='{}'")
    with pytest.raises(ValueError, match="legacy_recovery_mismatch"):
        inputs.verify(**options)
    with closing(sqlite3.connect(inputs.journal)) as out:
        receipts = out.execute(
            "SELECT recovery_id, payload FROM recovery_plans"
        ).fetchall()
    assert len(receipts) == 1
    assert receipts[0][0] == result["plan"]["recovery_id"]


@pytest.mark.parametrize(
    "damage",
    [
        "duplicate_pack",
        "duplicate_hash",
        "duplicate_path",
        "missing_path",
        "unknown_path",
        "traversal",
        "wrong_sha",
        "wrong_rows",
        "swapped_slices",
        "extra_rows",
        "not_parquet",
        "overlay",
    ],
)
def test_reject_mismatched_delta_with_fresh_pin(inputs, damage):
    packs = inputs.packs
    sources = [dict(f) for f in packs[1]["sources"]]
    packs[1]["sources"] = sources
    if damage == "duplicate_pack":
        packs.append(packs[1])
    elif damage == "duplicate_hash":
        packs[1]["sha256"] = packs[0]["sha256"]
    elif damage == "duplicate_path":
        sources[1] = sources[0]
    elif damage == "missing_path":
        packs.pop()
    elif damage == "unknown_path":
        sources[0]["path"] = sources[0]["path"].replace("00001", "00003")
    elif damage == "traversal":
        sources[0]["path"] = "../changed.parquet"
    elif damage == "wrong_sha":
        sources[0]["sha256"] = sources[1]["sha256"]
    elif damage == "wrong_rows":
        sources[0]["rows"] = True
    elif damage == "swapped_slices":
        sources.reverse()
    elif damage in ("extra_rows", "not_parquet"):
        table = pq.ParquetFile(io.BytesIO(inputs.payloads[packs[1]["sha256"]])).read()
        body = (
            parquet_bytes(pa.concat_tables([table, table]))
            if damage == "extra_rows"
            else b"bad"
        )
        packs[1]["sha256"] = sha256(body)
        inputs.payloads[sha256(body)] = body
    else:
        inputs.delta["overlay"].pop()
    with pytest.raises(ValueError, match="legacy_recovery_mismatch"):
        inputs.verify()
    assert not inputs.journal.exists()


def test_refuse_consistent_candidate_with_mismatched_lineage(inputs):
    retained = inputs.delta["overlay"][-1]
    retained["evidence_digest"] = "f" * 64
    candidate_raw = inputs.pin_candidate()
    with pytest.raises(ValueError, match="legacy_recovery_mismatch"):
        inputs.verify(candidate_manifest=candidate_raw)
    assert not inputs.calls
    assert not inputs.journal.exists()


def test_bad_ledger_stops_before_reading_packs(inputs):
    inputs.db.execute("UPDATE observations SET data=json_set(data,'$.count',99)")
    inputs.db.commit()
    with pytest.raises(ValueError, match="legacy_recovery_mismatch"):
        inputs.verify()
    assert not inputs.calls
    assert not inputs.journal.exists()


def test_recovery_metadata_rebinds_only_own_producers(inputs):
    verified = inputs.verify()
    before = deepcopy(verified)
    repo = "example/market"
    result = build_legacy_recovery_metadata(verified, market_repo_id=repo)
    assert verified == before
    assert result == build_legacy_recovery_metadata(
        inputs.verify(), market_repo_id=repo
    )
    assert set(result) == {"README.md", "manifests/release.json"}
    card = result["README.md"]
    expected = json.loads(inputs.candidate_raw)
    stale = _dataset_card(expected, None, market_repo_id=repo, edition=3).encode()
    rid = verified["plan"]["recovery_id"]
    assert rid.encode() in card and card == stale.replace(b"old", rid.encode())
    expected["release_id"] = rid
    for part in expected["selected_partitions"]:
        if part["producer_release_id"] == "old":
            part["producer_release_id"] = rid
    expected["files"][0]["sha256"] = sha256(card)
    assert result["manifests/release.json"] == dumps_manifest(expected).encode()
    assert (
        card == _dataset_card(expected, None, market_repo_id=repo, edition=3).encode()
    )


@pytest.mark.parametrize(
    "fault", ["id", "parent", "candidate", "links", "bytes", "extra", "rows"]
)
def test_recovery_metadata_rejects_drift(inputs, fault):
    verified = inputs.verify()
    path = next(iter(verified["changed_files"]))
    if fault == "id":
        verified["plan"]["recovery_id"] = "old"
    elif fault == "parent":
        verified["plan"]["parent"]["digest"] = sha256(b"other")
    elif fault == "candidate":
        verified["candidate_manifest"] += b" "
    elif fault == "links":
        verified["plan"]["links"].pop()
    elif fault == "bytes":
        verified["changed_files"][path] += b"x"
    elif fault == "extra":
        verified["changed_files"]["unplanned"] = b""
    else:
        verified["file_evidence"][path]["rows"] += 1
    with pytest.raises(ValueError, match="legacy_recovery_mismatch"):
        build_legacy_recovery_metadata(verified, market_repo_id="example/market")


def _freeze(inputs, store, **overrides):
    from kapa_runtime.releases.legacy_intent import freeze_recovery_intent

    raw = json.dumps(inputs.delta).encode()
    options = dict(
        parent_manifest=inputs.parent_raw,
        candidate_manifest=inputs.candidate_raw,
        load_pack=inputs.payloads.__getitem__,
        targets={
            "public": ("kapanet-dev/kapa-market-data", "b" * 40),
            "staging": ("kapanet-dev/kapa-market-data-staging", "c" * 40),
        },
        baseline={name: sha256(body) for name, body in inputs.base_files.items()},
    )
    return freeze_recovery_intent(
        store, inputs.db, inputs.journal, raw, sha256(raw), **(options | overrides)
    )


def test_intent_restart(inputs, tmp_path):
    from kapa_runtime.releases.hf import PublishError

    path = tmp_path / "recovery" / "ledger.db"
    with StateStore(path) as store:
        store.migrate_jobs()
        saved = _freeze(inputs, store)
        assert len(saved["intent"]["entries"]) == len(inputs.files) + 2
        assert len(set(saved["markers"].values())) == 2
        with pytest.raises(RuntimeError, match="lock"):
            StateStore(path)
    with StateStore(path) as store:
        assert _freeze(inputs, store) == saved
        with pytest.raises(ValueError):
            _freeze(inputs, store, baseline={})
        with pytest.raises(ValueError):
            _freeze(
                inputs,
                store,
                targets={
                    "staging": ("bad/repo", "c" * 40),
                    "public": ("kapanet-dev/kapa-market-data", "b" * 40),
                },
            )
        blob = (
            path.parent / "publication-spool" / saved["intent"]["entries"][0]["sha256"]
        )
        blob.write_bytes(b"damaged")
        with pytest.raises(PublishError):
            _freeze(inputs, store)


def test_reconcile_intent(inputs, tmp_path):
    from unittest.mock import Mock

    from kapa_runtime.releases.legacy_intent import reconcile_recovery

    with StateStore(tmp_path / "new" / "state.db") as store:
        saved = _freeze(inputs, store)
        intent = saved["intent"]
        job = intent["plan"]["recovery_id"]
        writers = {}
        for phase, pin in intent["pins"].items():
            w = Mock(repo_id=pin["repo"], expected_private=phase == "staging")
            w._head_tree.return_value = pin["parent"], list(inputs.base_files)
            w._proves_attempt.return_value = True
            writers[phase] = w

        def check():
            return reconcile_recovery(store, job, writers, inputs.base_files, tmp_path)

        assert check() == {"public": "b" * 40, "staging": "c" * 40}
        final = sorted(inputs.base_files.keys() | inputs.files.keys())
        writers["public"]._head_tree.return_value = "d" * 40, final
        with pytest.raises(ValueError):
            check()
        w = writers["staging"]
        w._head_tree.return_value = "e" * 40, final
        w._proves_attempt.return_value = False
        with pytest.raises(ValueError):
            check()
        w._proves_attempt.return_value = True
        assert check() == {"public": "d" * 40, "staging": "e" * 40}
        w._proves_attempt.assert_called_with(
            "e" * 40, "c" * 40, [saved["markers"]["staging"]]
        )
        assert w._verify_inventory_fresh.call_args.args[
            3
        ] == inputs.base_files.keys() - {"README.md", "manifests/release.json"}
        w._head_tree.return_value = "e" * 40, final[:-1]
        with pytest.raises(ValueError):
            check()
        assert not store._connection.execute("SELECT 1 FROM releases").fetchall()


@pytest.mark.parametrize("damage", ["deleted", "same_length"])
def test_rollback_source_must_still_exist(inputs, tmp_path, damage):
    from unittest.mock import Mock

    from kapa_runtime.releases.file_payload import FilePayload
    from kapa_runtime.releases.legacy_intent import reconcile_recovery

    with StateStore(tmp_path / "new" / "state.db") as store:
        saved = _freeze(inputs, store)
        job = saved["intent"]["plan"]["recovery_id"]
        rollback = tmp_path / "old-card"
        rollback.write_bytes(inputs.base_files["README.md"])
        sources = inputs.base_files | {"README.md": FilePayload.checked(rollback)}
        if damage == "deleted":
            rollback.unlink()
        else:
            rollback.write_bytes(b"X" * len(inputs.base_files["README.md"]))
        writers = {"staging": Mock(), "public": Mock()}
        with pytest.raises((OSError, ValueError)):
            reconcile_recovery(store, job, writers, sources, tmp_path)
        for writer in writers.values():
            writer._head_tree.assert_not_called()
