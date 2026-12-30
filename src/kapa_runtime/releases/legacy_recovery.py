# SPDX-License-Identifier: AGPL-3.0-only
"""Verify offline legacy recovery inputs and prepare a local receipt."""

import hashlib
import io
import json
import re
import sqlite3
from contextlib import closing

import pyarrow as pa
import pyarrow.parquet as pq

from ..accumulation import MAX_BATCH_BYTES, SERVICES, _dataset_card, digest
from ..storage.parquet import _write_partition_table, schema_for
from ..storage.parquet_limits import check_expansion
from .manifest import dumps_manifest, loads_manifest, relative_path
from .manifest_v2 import MAX_METADATA_BYTES, key as partition_key, resolve_snapshot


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


def _recovery_id(delta_sha256):
    _check(re.fullmatch("[0-9a-f]{64}", delta_sha256))
    return (
        "recovery-" + hashlib.sha256(("v1:" + delta_sha256).encode()).hexdigest()[:24]
    )


def _ledger_plan(source, raw, expected_sha256):
    _check(hashlib.sha256(raw).hexdigest() == expected_sha256)
    recovery = _recovery_id(expected_sha256)
    _check(not source.in_transaction)
    source.execute("BEGIN")
    try:
        with closing(source.cursor()) as cursor:
            cursor.row_factory = None
            delta = _load(raw)
            plan = _bind(cursor, delta, recovery)
    except (KeyError, TypeError, AttributeError, IndexError) as exc:
        raise ValueError("legacy_recovery_mismatch") from exc
    finally:
        source.rollback()
    plan["delta_sha256"] = expected_sha256
    return delta, plan


def _record_plan(journal, plan):
    recovery = plan["recovery_id"]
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


def prepare_legacy_recovery(
    source: sqlite3.Connection, journal, raw: bytes, expected_sha256: str
):
    """Read an offline ledger snapshot and pin a plan in a dedicated SQLite file.

    Supply the trusted v1 delta SHA independently. A receipt grants no authority
    to resume a job. Remote reconciliation and payload replay remain mandatory.
    """
    _, plan = _ledger_plan(source, raw, expected_sha256)
    _record_plan(journal, plan)
    return plan


def _checked_bytes(raw, sha256, limit):
    _check(
        isinstance(raw, bytes)
        and len(raw) <= limit
        and hashlib.sha256(raw).hexdigest() == sha256
    )
    return raw


def _snapshot(raw, sha256, load_shard):
    manifest = loads_manifest(
        _checked_bytes(raw, sha256, MAX_METADATA_BYTES).decode("utf-8")
    )
    _check(manifest["schema_version"] == "kapa-runtime-release/2")
    return resolve_snapshot(manifest, load_shard)


def _changed_files(delta, plan, parent, candidate):
    _check(
        parent["release_id"] == plan["parent"]["release_id"]
        and parent["state"] in ("published", "active")
        and candidate["release_id"] == plan["source"]
        and candidate["parent_snapshot"] == plan["parent"]
        and candidate["state"] == "validated"
        and candidate["release_kind"] == "batch"
        and sorted(candidate["source_runs"])
        == sorted(link["run"] for link in plan["links"])
    )
    old = {partition_key(part): part for part in parent["selected_partitions"]}
    new = {partition_key(part): part for part in candidate["selected_partitions"]}
    overlay = {partition_key(part): part for part in delta["overlay"]}
    _check(old.keys() <= new.keys() and len(overlay) == len(delta["overlay"]))
    _check(overlay == {k: part for k, part in new.items() if old.get(k) != part})
    links = {(*link["pair"], link["service"]): link for link in plan["links"]}
    prior_paths = {f["path"].casefold() for part in old.values() for f in part["files"]}
    paths = [f["path"].casefold() for part in new.values() for f in part["files"]]
    _check(len(set(paths)) == len(paths))
    expected = {}
    for k, part in new.items():
        prior = old.get(k)
        if k not in links:
            _check(
                prior is not None
                and part
                == dict(
                    prior,
                    origin_digest=prior["origin_digest"] or plan["parent"]["digest"],
                )
            )
            continue
        previous = None
        if prior is not None:
            previous = {
                "observation_id": prior["observation_id"],
                "producer_release_id": prior["producer_release_id"],
                "digest": prior["origin_digest"] or plan["parent"]["digest"],
            }
        _check(part["previous_observation"] == previous and part == overlay.get(k))
        link = links[k]
        _check(
            part["observation_id"] == link["observation"]
            and part["run_id"] == link["run"]
            and part["evidence_digest"] == link["evidence_digest"]
        )
        for entry in part["files"]:
            path = entry["path"]
            _check(path.casefold() not in prior_paths)
            expected[path] = dict(entry, evidence_digest=link["evidence_digest"])
    return expected


def _replay_packs(packs, expected, load_pack):
    _check(isinstance(packs, list) and 0 < len(packs) <= len(expected))
    names, digests, changed = set(), set(), {}
    remaining = MAX_BATCH_BYTES
    schema = schema_for("kapa-runtime-data/2")
    for pack in packs:
        name = relative_path(pack["file"])
        sha256 = pack["sha256"]
        _check(
            "/" not in name
            and name.endswith(".parquet")
            and name.casefold() not in names
            and re.fullmatch("[0-9a-f]{64}", sha256)
            and sha256 not in digests
        )
        names.add(name.casefold())
        digests.add(sha256)
        sources = pack["sources"]
        _check(isinstance(sources, list) and 0 < len(sources) <= len(expected))
        pack_paths = set()
        for item in sources:
            path = relative_path(item["path"])
            entry = expected.get(path)
            _check(entry is not None and path not in pack_paths and path not in changed)
            _check(
                type(item["rows"]) is int
                and item["rows"] == entry["rows"]
                and item["sha256"] == entry["sha256"]
            )
            pack_paths.add(path)
        raw = _checked_bytes(load_pack(sha256), sha256, 256 * 1024 * 1024)
        with pq.ParquetFile(io.BytesIO(raw)) as reader:
            _check(reader.schema_arrow.equals(schema, check_metadata=True))
            _check(reader.metadata.num_rows == sum(item["rows"] for item in sources))
            if reader.metadata.num_rows:
                check_expansion(reader.metadata)
                table = reader.read(use_threads=False)
            else:
                # Empty packs can advertise dictionaries without data pages.
                table = pa.Table.from_batches([], schema=schema)
        offset = 0
        for item in sources:
            path, rows = item["path"], item["rows"]
            stream = io.BytesIO()
            _write_partition_table(table.slice(offset, rows).combine_chunks(), stream)
            output = _checked_bytes(stream.getvalue(), item["sha256"], remaining)
            changed[path] = output
            remaining -= len(output)
            offset += rows
    _check(changed.keys() == expected.keys())
    return changed


def verify_legacy_recovery_inputs(
    source: sqlite3.Connection,
    journal,
    raw: bytes,
    expected_sha256: str,
    *,
    parent_manifest: bytes,
    candidate_manifest: bytes,
    load_pack,
    load_shard=None,
):
    """Verify a frozen v1 delta against its ledger and v2 snapshot bytes.

    Pass an offline ledger and a dedicated receipt database. The caller supplies
    the trusted delta SHA and local loaders for pack SHA and optional coverage
    shard paths. Only job-owned changed partitions are replayed. Every invocation
    rereads the packs before recording or checking the same ledger receipt.
    Return the receipt, exact candidate bytes, restored files and file evidence.
    """
    _check(isinstance(raw, bytes) and len(raw) <= MAX_METADATA_BYTES)
    delta, plan = _ledger_plan(source, raw, expected_sha256)
    try:
        parent = _snapshot(parent_manifest, plan["parent"]["digest"], load_shard)
        candidate = _snapshot(candidate_manifest, plan["candidate"], load_shard)
        evidence = _changed_files(delta, plan, parent, candidate)
        changed = _replay_packs(delta["packs"], evidence, load_pack)
    except (
        ValueError,
        OSError,
        KeyError,
        TypeError,
        AttributeError,
        pa.ArrowException,
    ) as exc:
        raise ValueError("legacy_recovery_mismatch") from exc
    _record_plan(journal, plan)
    return {
        "plan": plan,
        "candidate_manifest": candidate_manifest,
        "changed_files": changed,
        "file_evidence": evidence,
    }


def _rebind_candidate(verified):
    plan = verified["plan"]
    source, recovery = plan["source"], plan["recovery_id"]
    _check(recovery == _recovery_id(plan["delta_sha256"]))
    _check(recovery not in (source, plan["parent"]["release_id"]))
    raw = _checked_bytes(
        verified["candidate_manifest"], plan["candidate"], MAX_METADATA_BYTES
    )
    candidate = loads_manifest(raw.decode("utf-8"))
    _check(
        candidate["schema_version"] == "kapa-runtime-release/2"
        and not candidate["coverage_shards"]
        and candidate["state"] == "validated"
        and candidate["release_kind"] == "batch"
        and candidate["release_id"] == source
        and candidate["parent_snapshot"] == plan["parent"]
        and len(candidate["files"]) == 1
        and candidate["files"][0]["path"] == "README.md"
        and candidate["files"][0]["rows"] == 0
    )
    links = {(*link["pair"], link["service"]): link for link in plan["links"]}
    _check(0 < len(links) == len(plan["links"]))
    _check(sorted(candidate["source_runs"]) == sorted(v["run"] for v in links.values()))
    expected = {}
    remaining = MAX_BATCH_BYTES
    for part in candidate["selected_partitions"]:
        if part["producer_release_id"] != source:
            continue
        link = links.pop(partition_key(part))
        _check(
            part["origin_digest"] is None
            and part["observation_id"] == link["observation"]
            and part["run_id"] == link["run"]
            and part["evidence_digest"] == link["evidence_digest"]
        )
        for entry in part["files"]:
            path = entry["path"]
            payload = verified["changed_files"][path]
            _checked_bytes(payload, entry["sha256"], remaining)
            remaining -= len(payload)
            expected[path] = dict(entry, evidence_digest=link["evidence_digest"])
        part["producer_release_id"] = recovery
    _check(not links and verified["changed_files"].keys() == expected.keys())
    _check(digest(verified["file_evidence"]) == digest(expected))
    return dict(candidate, release_id=recovery, files=[])


def build_legacy_recovery_metadata(
    verified, *, market_repo_id: str
) -> dict[str, bytes]:
    """Build upload metadata from a fresh verify_legacy_recovery_inputs result.

    Only inline v2 batches with a single card are supported. Keep the original
    receipt and restored files separately. This grants no publication authority.
    """
    try:
        candidate = _rebind_candidate(verified)
        card = _dataset_card(
            candidate, None, market_repo_id=market_repo_id, edition=3
        ).encode("utf-8")
        candidate["files"] = [
            dict(path="README.md", rows=0, sha256=hashlib.sha256(card).hexdigest())
        ]
        release = dumps_manifest(candidate).encode("utf-8")
        _check(len(release) <= MAX_METADATA_BYTES and len(card) <= MAX_METADATA_BYTES)
        return {"README.md": card, "manifests/release.json": release}
    except (ValueError, KeyError, TypeError, AttributeError, IndexError) as exc:
        raise ValueError("legacy_recovery_mismatch") from exc
