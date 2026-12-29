# SPDX-License-Identifier: AGPL-3.0-only
"""Prepare an offline receipt only. No S admission, publication or state transition."""

import hashlib
import json
import re
import sqlite3
from contextlib import closing

from ..accumulation import SERVICES, digest


def _check(ok):
    if not ok:
        raise ValueError("legacy_recovery_mismatch")


def _unique(pairs):
    result = dict(pairs)
    _check(len(result) == len(pairs))
    return result


def _load(raw):
    return json.loads(raw, object_pairs_hook=_unique)


def _bind(db, delta, recovery):
    job = delta["job"]
    parent = delta["parent"]
    _check(job and job != recovery and job != parent["release_id"])
    for pin in (parent["digest"], delta["candidate"]):
        _check(re.fullmatch("[0-9a-f]{64}", pin))
    for table, key in (("batch_publications", "job_id"), ("releases", "release_id")):
        if (
            table == "batch_publications"
            and not db.execute(
                "SELECT 1 FROM sqlite_master WHERE name=? COLLATE NOCASE", (table,)
            ).fetchone()
        ):
            continue
        _check(
            not db.execute(
                f"SELECT 1 FROM {table} WHERE {key} IN (?,?)", (job, recovery)
            ).fetchone()
        )
    _check(
        not db.execute(
            "SELECT 1 FROM collection_jobs WHERE job_id=?", (recovery,)
        ).fetchone()
    )
    _check(
        db.execute(
            "SELECT state FROM releases WHERE release_id=?", (parent["release_id"],)
        ).fetchone()
        == ("active",)
    )
    row = db.execute(
        "SELECT data FROM collection_jobs WHERE job_id=? AND state='built'", (job,)
    ).fetchone()
    _check(row)
    data = _load(row[0])
    _check(
        "s_scope" not in data
        and data["parent_digest"] == parent["digest"]
        and data["snapshot_digest"] == delta["candidate"]
        and data["plan_digest"] == digest(data["plan"])
    )
    items = data["plan"]["items"]
    pairs = {(i["lawd_code"], i["deal_ymd"]) for i in items}
    _check(0 < len(pairs) == len(items) <= 60)
    _check(
        set(
            db.execute(
                "SELECT lawd_code,deal_ymd,state FROM work_items WHERE job_id=?", (job,)
            )
        )
        == {(*pair, "complete") for pair in pairs}
    )
    overlay = {}
    for part in delta["overlay"]:
        if part["producer_release_id"] == job:
            key = part["lawd_code"], part["deal_ymd"], part["service_id"]
            _check(key not in overlay)
            overlay[key] = part
    expected = {(*pair, service) for pair in pairs for service in SERVICES}
    _check(set(overlay) == expected)
    links = []
    observations = set()
    for attempt, code, month, service, run, obs, raw in db.execute(
        "SELECT attempt_id,lawd_code,deal_ymd,service_id,run_id,observation_id,data "
        "FROM attempts WHERE job_id=? AND state='complete' ORDER BY lawd_code,deal_ymd,service_id",
        (job,),
    ).fetchmany(len(expected) + 1):
        key = code, month, service
        _check(key in expected and obs and obs not in observations)
        expected.remove(key)
        observations.add(obs)
        evidence = _load(raw)
        part = evidence["partition"]
        target = overlay[key]
        _check(part["previous_observation"] is None and part["origin_digest"] is None)
        _check(
            digest(dict(part, previous_observation=target["previous_observation"]))
            == digest(target)
        )
        _check(part["run_id"] == run and part["observation_id"] == obs)
        _check(
            part["parser_version"]
            == evidence["parser_version"]
            == data["parser_version"]
        )
        bound = {k: evidence[k] for k in ("pages", "payload_sha256", "parser_version")}
        _check(digest(bound) == part["evidence_digest"])
        record = db.execute(
            "SELECT o.data,r.data FROM observations o JOIN runs r ON r.run_id=o.run_id "
            "WHERE o.observation_id=? AND o.run_id=?",
            (obs, run),
        ).fetchone()
        _check(record)
        observation = _load(record[0])
        for field in ("run_id", "observation_id", "service_id", "parser_version"):
            _check(observation[field] == part[field])
        _check(
            _load(record[1]) == {"job_id": job, "run_id": run, "service_id": service}
        )
        _check(
            observation["count"] == part["rows"]
            and observation["sanitized_payload_sha256"] == evidence["payload_sha256"]
            and observation["pages_received"] == len(evidence["pages"])
        )
        completed = dict(
            part,
            pages_expected=observation["pages_expected"],
            pages_received=observation["pages_received"],
        )
        _check(digest(completed) == digest(evidence["completed"]))
        links.append(
            {
                "pair": [code, month],
                "service": service,
                "attempt": attempt,
                "run": run,
                "observation": obs,
                "evidence_digest": part["evidence_digest"],
                "ledger_digest": digest([evidence, observation, _load(record[1])]),
            }
        )
    _check(not expected)
    return {
        "source": job,
        "recovery_id": recovery,
        "parent": parent,
        "candidate": delta["candidate"],
        "job_digest": digest(data),
        "links": links,
    }


def prepare_legacy_recovery(
    source: sqlite3.Connection, journal, raw: bytes, expected_sha256: str
):
    """Read an offline ledger snapshot and pin a plan in a dedicated SQLite file.

    Supply the trusted v1 delta SHA independently. A receipt grants no authority
    to resume a job. Remote reconciliation and payload replay remain mandatory.
    """
    _check(hashlib.sha256(raw).hexdigest() == expected_sha256)
    recovery = (
        "recovery-"
        + hashlib.sha256(("v1:" + expected_sha256).encode()).hexdigest()[:24]
    )
    _check(not source.in_transaction)
    source.execute("BEGIN")
    try:
        with closing(source.cursor()) as cursor:
            cursor.row_factory = None
            plan = _bind(cursor, _load(raw), recovery)
    except (KeyError, TypeError, AttributeError, IndexError) as exc:
        raise ValueError("legacy_recovery_mismatch") from exc
    finally:
        source.rollback()
    plan["delta_sha256"] = expected_sha256
    payload = json.dumps(plan, sort_keys=True, separators=(",", ":"))
    with closing(sqlite3.connect(journal)) as out, out:
        out.execute("BEGIN IMMEDIATE")
        tables = set(out.execute("SELECT name FROM sqlite_master WHERE type='table'"))
        _check(tables in (set(), {("recovery_plans",)}))
        out.execute(
            "CREATE TABLE IF NOT EXISTS recovery_plans "
            "(source TEXT PRIMARY KEY, recovery_id TEXT UNIQUE, payload TEXT NOT NULL)"
        )
        rows = out.execute(
            "SELECT * FROM recovery_plans WHERE source=? OR recovery_id=?",
            (plan["source"], recovery),
        ).fetchall()
        entry = plan["source"], recovery, payload
        if rows:
            _check(rows == [entry])
        else:
            out.execute("INSERT INTO recovery_plans VALUES (?,?,?)", entry)
    return plan
