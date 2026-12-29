# SPDX-License-Identifier: AGPL-3.0-only
import hashlib
import json
import sqlite3
from contextlib import closing

import pytest

from kapa_runtime.accumulation import SERVICES, digest
from kapa_runtime.releases.legacy_recovery import prepare_legacy_recovery
from kapa_runtime.storage.state import StateStore


def seed(db):
    db.execute("BEGIN")
    db.execute("CREATE TABLE batch_publications(job_id TEXT PRIMARY KEY,data TEXT)")
    db.execute("INSERT INTO releases VALUES ('base','active','[]','now')")
    items = [{"lawd_code": str(11000 + i), "deal_ymd": "202612"} for i in range(30)]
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
