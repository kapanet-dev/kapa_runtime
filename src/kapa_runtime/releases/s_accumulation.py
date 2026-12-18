# SPDX-License-Identifier: AGPL-3.0-only
"""S pair admission and accumulation adapter; legacy pending v2 jobs stay resumable."""

from __future__ import annotations

import copy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile

from .spool import Spool, inventory_digest

from . import layout_s as s
from .manifest import GITHUB_ORG, manifest_digest, dumps_manifest, relative_path
from .manifest_v2 import key, KEY
from .migrate_s import legacy_rows
from .snapshot import materialize, published_digest, check_parent
from ..dataset_card import public_market_repo_id
from ..storage.parquet import _safe_path
from ..storage.state import _dump


def admit_pairs(items, parent, *, pair_bytes=2 * 5 * 1024 * 1024):
    """Conservative ordered prefix admission, reserving full Add sizes, not Xet bytes.

    The provider's bounded pair input is reserved in addition to complete rewritten
    current files. Exact encoded deltas at both destinations remain the final gate.
    """
    current = {}
    for ref in parent["current_files"]:
        name = ref["path"].split("/bucket=")[0].removesuffix(".parquet")
        current[name] = current.get(name, 0) + ref["size"]
    accepted, groups, sidos = [], set(), set()
    selections = sum(r["size"] for r in parent["selection_files"])
    for item in items:
        code = item["lawd_code"] if isinstance(item, dict) else item.lawd_code
        month = item["deal_ymd"] if isinstance(item, dict) else item.deal_ymd
        next_groups = groups | {
            (kind, code[:2], month[:4]) for kind in ("sale", "rent")
        }
        next_sidos = sidos | {code[:2]}
        u = sum(
            max(
                1,
                sum(
                    1
                    for r in parent["current_files"]
                    if r["path"].startswith(
                        f"data/current/{kind}/sido={sido}/year={year}"
                    )
                ),
            )
            for kind, sido, year in next_groups
        )
        ops = u + len(next_sidos) + 7
        byte_count = (
            sum(
                current.get(f"data/current/{kind}/sido={sido}/year={year}", 0)
                for kind, sido, year in next_groups
            )
            + selections
            + (len(accepted) + 1) * pair_bytes
            + 1024 * 1024
        )
        if ops > s.MAX_OPS or byte_count > s.MAX_BYTES:
            if not accepted:
                from ..pipeline import PipelineError

                raise PipelineError("layout_s_pair_budget_exceeded")
            break
        accepted.append(item)
        groups, sidos = next_groups, next_sidos
    return accepted, list(items[len(accepted) :])


def withdrawals(store):
    from .. import pipeline as p

    result = set()
    for row in store.list_releases():
        for event in row["guard_evidence"]:
            evidence = event["evidence"]
            if evidence.get("reason") == "observation_withdrawn":
                oid = evidence.get("observation_id")
                p._require(isinstance(oid, str), "layout_s_ambiguous_tombstone")
                s.identifier(oid)
                result.add(oid)
            elif evidence.get("reason") == "retained_partition_removed":
                path = evidence.get("removed_path", "")
                if path.startswith("data/observations/"):
                    result.add(path.split("/")[2])
                elif path.startswith("data/releases/"):
                    raise p.PipelineError("layout_s_ambiguous_tombstone")
    return result


def require_no_withdrawal(store, parent):
    from .. import pipeline as p

    p._require(
        withdrawals(store) <= set(parent["withdrawn_observations"]),
        "layout_s_withdrawal_maintenance_required",
    )


ADMISSION = "kapa-s-admission/2"


def queue_record(store):
    con = store._connection
    if not con.execute(
        "SELECT 1 FROM sqlite_master WHERE name='layout_s_admission_fifo'"
    ).fetchone():
        return None
    row = con.execute(
        "SELECT data,digest FROM layout_s_admission_fifo WHERE slot=1"
    ).fetchone()
    if row is None:
        return None
    from .. import accumulation as a, pipeline as p

    d = json.loads(row[0])
    p._require(
        d.get("version") == ADMISSION and a.digest(d) == row[1],
        "layout_s_admission_changed",
    )
    return d


def queued_inputs(store):
    from .. import pipeline as p

    q = queue_record(store)
    if q is not None:
        return q["inputs"]
    con = store._connection
    if con.execute(
        "SELECT 1 FROM sqlite_master WHERE name='layout_s_admission_queue'"
    ).fetchone():
        row = con.execute(
            "SELECT job_id FROM layout_s_admission_queue WHERE slot=1"
        ).fetchone()
        if row:
            data = con.execute(
                "SELECT data FROM collection_jobs WHERE job_id=? AND state='published'",
                (row[0],),
            ).fetchone()
            p._require(
                data is not None and not json.loads(data[0]).get("s_remaining"),
                "layout_s_admission_changed",
            )
    return []


def save_queue(store, anchor, inputs):
    from .. import accumulation as a

    con = store._connection
    con.execute(
        "CREATE TABLE IF NOT EXISTS layout_s_admission_fifo "
        "(slot INTEGER PRIMARY KEY CHECK(slot=1),data TEXT NOT NULL,digest TEXT NOT NULL)"
    )
    record = dict(version=ADMISSION, anchor=anchor, inputs=inputs)
    con.execute(
        "INSERT OR REPLACE INTO layout_s_admission_fifo VALUES (1,?,?)",
        (_dump(record), a.digest(record)),
    )


def _binding(data):
    return {
        k: data.get(k)
        for k in (
            "s_admission",
            "s_inputs",
            "s_accepted",
            "s_remaining",
            "s_scope",
            "parent_digest",
            "plan_digest",
        )
    }


def check_admission(data, manifest):
    from .. import accumulation as a, pipeline as p

    proof = manifest["quality"].get("layout_s_admission")
    if proof is None:
        p._require(
            not data.get("s_admission")
            and not data.get("s_inputs")
            and not data.get("s_remaining"),
            "layout_s_admission_changed",
        )
        return False
    p._require(
        proof.get("version") == data.get("s_admission") == ADMISSION
        and proof.get("intent_sha256") == a.digest(_binding(data)),
        "layout_s_admission_changed",
    )
    return True


def finalize_job(store, job):
    from .. import pipeline as p
    from .batch import _load

    con = store._connection
    con.execute("BEGIN IMMEDIATE")
    try:
        row = con.execute(
            "SELECT data FROM collection_jobs WHERE job_id=?", (job,)
        ).fetchone()
        data = json.loads(row[0]) if row else {}
        journal = _load(store, job)
        p._require(
            journal
            and journal.get("kind") == "layout-s"
            and journal.get("final_manifest"),
            "layout_s_admission_changed",
        )
        if check_admission(data, journal["manifest"]):
            p._require(
                queued_inputs(store) == data["s_inputs"], "layout_s_admission_changed"
            )
            save_queue(
                store,
                dict(release_id=job, digest=manifest_digest(journal["final_manifest"])),
                data["s_remaining"],
            )
        elif journal.get("withdrawal"):
            from .withdraw_s import _filter_queue, verify_current_withdrawals

            final = journal["final_manifest"]
            verify_current_withdrawals(store, final)
            q = queue_record(store)
            if q:
                kept, dropped = _filter_queue(
                    store, q["inputs"], set(final["withdrawn_observations"])
                )
                p._require(
                    dropped == set(journal["withdrawal"].get("unpublished", [])),
                    "layout_s_admission_changed",
                )
                save_queue(store, q["anchor"], kept)
            else:
                p._require(
                    not journal["withdrawal"].get("unpublished"),
                    "layout_s_admission_changed",
                )
        con.execute(
            "UPDATE collection_jobs SET state='published' WHERE job_id=?", (job,)
        )
        con.execute("DELETE FROM batch_publications WHERE job_id=?", (job,))
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise


def check_queue(settings, store, parent, scope, inputs):
    from .. import pipeline as p

    if not inputs:
        return
    for source in {item["source_job"] for item in inputs}:
        row = store._connection.execute(
            "SELECT data FROM collection_jobs WHERE job_id=? AND state IN ('published','withdrawal-retired')",
            (source,),
        ).fetchone()
        p._require(
            row is not None and json.loads(row[0]).get("s_scope") == scope,
            "layout_s_queued_scope_changed",
        )
    anchor = queue_record(store)["anchor"]
    cursor, seen = parent, set()
    while (cursor["release_id"], manifest_digest(cursor)) != (
        anchor["release_id"],
        anchor["digest"],
    ):
        p._require(
            cursor["schema_version"] == s.RELEASE and cursor["release_id"] not in seen,
            "layout_s_queued_parent_changed",
        )
        seen.add(cursor["release_id"])
        link = cursor["parent_snapshot"]
        cursor = p._trusted_published_manifest(settings, store, link["release_id"])
        p._require(
            manifest_digest(cursor) == link["digest"], "layout_s_queued_parent_changed"
        )


def acquisition_scope(data, policy):
    from .. import accumulation as a

    return a.digest(
        [
            a._terms(policy),
            policy.get("accumulation_scope"),
            data["reference_digest"],
            data["exclude_parent_city_aggregates"],
            data["parser_version"],
        ]
    )


def admission_inputs(store, job, data):
    from .. import accumulation as a, pipeline as p

    if data.get("s_inputs"):
        inputs = data["s_inputs"]
        p._require(
            [item["pair"] for item in inputs] == list(data["plan"]["items"]),
            "layout_s_admission_changed",
        )
        p._require(inputs == queued_inputs(store), "layout_s_admission_changed")
    else:
        inputs = [
            {
                "source_job": job,
                "pair": item,
                "evidence_digest": a.digest(
                    a._completed(store, job, item["lawd_code"], item["deal_ymd"])
                ),
            }
            for item in data["plan"]["items"]
        ]
    return inputs


def admitted_evidence(store, descriptor):
    from .. import accumulation as a, pipeline as p

    item = descriptor["pair"]
    complete = a._completed(
        store, descriptor["source_job"], item["lawd_code"], item["deal_ymd"]
    )
    p._require(set(complete) == set(a.SERVICES), "incomplete_pair")
    p._require(
        a.digest(complete) == descriptor["evidence_digest"],
        "layout_s_admission_changed",
    )
    for service, value in complete.items():
        part = value["partition"]
        p._require(
            key(part) == (item["lawd_code"], item["deal_ymd"], service),
            "layout_s_admission_changed",
        )
    return complete.values()


def _candidate(
    settings,
    store,
    job,
    data,
    parent,
    resolved,
    parent_root,
    secrets,
    policy,
    inputs,
    year,
):
    from .. import accumulation as a, pipeline as p

    check_parent(
        store,
        dict(release_id=parent["release_id"], digest=manifest_digest(parent)),
        active_path=settings.active_manifest,
    )
    parts = []
    source_payloads = {}
    for evidence in inputs:
        part = copy.deepcopy(evidence["partition"])
        p._require(
            part["producer_release_id"] in (None, job), "layout_s_admission_changed"
        )
        part["producer_release_id"] = (
            job  # first and only assignment for queued observations
        )
        parts.append(part)
        for f in part["files"]:
            source_payloads[f["path"]] = a._load(
                settings.data_root / "accumulation", f["path"]
            )
    previous = {key(p): p for p in resolved["selected_partitions"]}
    for part in parts:
        if key(part) in previous:
            old = previous[key(part)]
            part["previous_observation"] = dict(
                observation_id=old["observation_id"],
                producer_release_id=old["producer_release_id"],
                digest=published_digest(store, old["producer_release_id"]),
            )
    pack, body, fresh = s.make_pack(
        job, year, [(part, legacy_rows(part, source_payloads)) for part in parts]
    )
    packs = copy.deepcopy(parent["release_packs"]) + [pack]
    inherited = {r["path"]: r for r in parent["release_packs"]}
    p._require(pack["path"] not in inherited, "layout_s_pack_path_conflict")
    payloads = {name: parent_root / relative_path(name) for name in inherited}
    payloads[pack["path"]] = body
    selected = {
        key(p): {n: copy.deepcopy(v) for n, v in p.items() if n != "files"}
        for p in resolved["selected_partitions"]
    }
    bindings = {}
    for part in selected.values():
        producer = part["producer_release_id"]
        if producer not in bindings:
            p._trusted_published_manifest(settings, store, producer)
            bindings[producer] = published_digest(store, producer)
        if part["origin_digest"] is None:
            part["origin_digest"] = bindings[producer]
        p._require(part["origin_digest"] == bindings[producer], "origin_untrusted")
    selected.update({key(p): p for p in fresh})
    declared = {
        key(p): {n: p[n] for n in KEY} for p in resolved["coverage"]["declared"]
    }
    declared.update({key(p): {n: p[n] for n in KEY} for p in fresh})
    revision = p._git_revision(settings)
    siblings, warnings = p.workspace_guard.capture(settings)
    p._require(
        policy.get("fixture_evidence", {}).get("passed") is True
        and policy["fixture_evidence"].get("github_revision") == revision,
        "build_evidence_required",
    )
    from .manifest import build_manifest

    template = build_manifest(
        release_id=job,
        state="validated",
        files=[],
        created_at=str(data["plan"]["day"]) + "T00:00:00+09:00",
        parser_version=a.adapter.PARSER_VERSION,
        source_runs=sorted(v["run_id"] for v in parts),
        github_revisions={f"{GITHUB_ORG}/kapa_runtime": revision, **siblings},
        quality={
            "passed": True,
            "legal_verified": False,
            "fixture_revision": revision,
            "plan_digest": data["plan_digest"],
            "reference_digest": data["reference_digest"],
            "policy_digest": data["policy_digest"],
            "terms_evidence": a._terms(policy),
            "layout_s_migration_date": parent["quality"].get(
                "layout_s_migration_date", parent["created_at"][:10]
            ),
            "producer_bindings": {
                r["producer_release_id"]: published_digest(
                    store, r["producer_release_id"]
                )
                for r in parent["release_packs"]
            },
        },
    )
    if "layout_s_tombstones" in parent["quality"]:
        template["quality"]["layout_s_tombstones"] = copy.deepcopy(
            parent["quality"]["layout_s_tombstones"]
        )
    template.update(
        release_kind="batch",
        parent_snapshot=dict(
            release_id=parent["release_id"], digest=manifest_digest(parent)
        ),
        batch_scope={
            "declared_pairs": sorted(
                [
                    {"lawd_code": code, "deal_ymd": month}
                    for code, month in {key(part)[:2] for part in parts}
                ],
                key=lambda v: (v["lawd_code"], v["deal_ymd"]),
            )
        },
    )
    if "s_admission" in data:
        from ..planning import refresh_due_on

        day = datetime.fromisoformat(str(data["plan"]["day"])).date()
        pairs = {key(part)[:2] for part in parts}
        from zoneinfo import ZoneInfo

        coverage = a._coverage(resolved, store)
        stamps = {}
        for part in parts:
            pair = key(part)[:2]
            stamp = (
                datetime.fromisoformat(part["fetched_at"])
                .astimezone(ZoneInfo("Asia/Seoul"))
                .date()
            )
            stamps[pair] = min(stamps.get(pair, stamp), stamp)
        missed = data["plan"]["refresh_due"]
        for (code, month), stamp in stamps.items():
            prior = refresh_due_on(month, coverage.get((code, month)), day)
            refreshed = refresh_due_on(month, min(stamp, day), day)
            if (
                prior is not None
                and prior <= day
                and refreshed is not None
                and refreshed > day
                and data["plan"]["overlap_start"]
                and data["plan"]["overlap_end"]
                and data["plan"]["overlap_start"]
                <= month
                <= data["plan"]["overlap_end"]
            ):
                missed -= 1
        template["quality"]["layout_s_admission"] = dict(
            version=data["s_admission"],
            carried_pairs=len(pairs) if data["s_inputs"] else 0,
            deferred_collected_pairs=len(data["plan"]["items"]) - len(pairs),
            deferred_uncollected_pairs=len(data["plan"]["deferred_pairs"]),
            refresh_sla_shortfall=max(0, missed),
        )
    m, payloads = s.build(
        template,
        list(selected.values()),
        list(declared.values()),
        packs,
        payloads,
        routing=parent["routing"],
        withdrawn=parent["withdrawn_observations"],
    )
    notice = s.card(
        m,
        payloads.__getitem__,
        market_repo_id=public_market_repo_id(settings),
        edition=data.get("market_card_edition", 1),
    )
    m["files"] = [
        dict(path="README.md", sha256=hashlib.sha256(notice).hexdigest(), rows=0)
    ]
    payloads["README.md"] = notice
    # Exact local-baseline delta before freezing. Remote repair/control differences
    # are also measured at BOTH destinations before any publication intent.
    if data.get("s_admission"):
        planned = admission_inputs(store, job, data)
        length = len(parts) // 2
        decision = {
            **data,
            "s_accepted": planned[:length],
            "s_remaining": planned[length:],
        }
        m["quality"]["layout_s_admission"]["intent_sha256"] = a.digest(
            _binding(decision)
        )
    prior = {ref["path"]: ref["sha256"] for ref in s.inventory(parent)}
    changed = {
        n: b
        for n, b in payloads.items()
        if n not in inherited and hashlib.sha256(b).hexdigest() != prior.get(n)
    }
    removed = set(prior) - set(payloads) - {"manifests/release.json"}
    root_size = len(dumps_manifest(m).encode())
    size = sum(map(len, changed.values())) + root_size
    if (
        root_size > s.MAX_ROOT
        or len(changed) + len(removed) + 1 > s.MAX_OPS
        or size > s.MAX_BYTES
    ):
        return None
    return m, payloads, size


def freeze(
    settings,
    store,
    job,
    data,
    parent,
    resolved,
    parent_root,
    secrets,
    policy,
    *,
    new_carry=False,
):
    from .. import accumulation as a, pipeline as p
    from .hf import scan_secret_payload

    require_no_withdrawal(store, parent)
    inputs = admission_inputs(store, job, data)
    if not inputs:
        store._connection.execute(
            "UPDATE collection_jobs SET state='empty' WHERE job_id=?", (job,)
        )
        return {"state": "empty", "pairs": 0}
    blocked = set(parent["withdrawn_observations"])
    pairs = []
    for desc in inputs:
        item = desc["pair"]
        evidence = list(admitted_evidence(store, desc))
        for value in evidence:
            a._verify_result(
                settings, value, item["lawd_code"], item["deal_ymd"], secrets
            )
            p._require(
                value["partition"]["observation_id"] not in blocked,
                "layout_s_queued_observation_withdrawn",
            )
        pairs.append(evidence)
    year = data.get("producer_utc_year")
    if year is None:
        year = data["producer_utc_year"] = datetime.now(timezone.utc).year
        if not new_carry:
            store._connection.execute(
                "UPDATE collection_jobs SET data=? WHERE job_id=?", (_dump(data), job)
            )

    # Test the leading pair explicitly: it must fit even if encoding another
    # pair alongside it could coalesce a deletion or change compressibility.
    def fit(length):
        try:
            return _candidate(
                settings,
                store,
                job,
                data,
                parent,
                resolved,
                parent_root,
                secrets,
                policy,
                [entry for pair in pairs[:length] for entry in pair],
                year,
            )
        except s.CapacityError:
            return None

    single = fit(1)
    p._require(single is not None, "layout_s_single_pair_budget_exceeded")
    for length in range(len(pairs), 0, -1):
        result = fit(length) if length > 1 else single
        if result is not None:
            break
    if not data.get("s_admission"):
        p._require(length == len(pairs), "layout_s_actual_pair_budget_exceeded")
    m, payloads, size = result
    # Preserve the base's blocked result for a conflicting on-disk snapshot,
    # before checkpointing an otherwise installable intent.
    _snapshot_complete(settings.snapshots_dir / job, m)
    spool = Spool(settings.state_db.parent / "publication-spool")
    frozen_payloads = {}
    inherited = {r["path"]: r for r in parent["release_packs"]}
    for name, source in payloads.items():
        body = (
            s.checked_pack_bytes(inherited[name], source)
            if name in inherited
            else source
        )
        scan_secret_payload(body, name, secrets, schema_version=s.DATA)
        if name not in inherited:
            frozen_payloads[name] = body
        del body
    scan_secret_payload(dumps_manifest(m).encode(), "release.json", secrets)
    entries = spool.freeze(frozen_payloads)
    prepared = {
        **data,
        "snapshot_digest": manifest_digest(m),
        "s_candidate": spool.put_document(m),
        "s_files": entries,
        "s_files_digest": inventory_digest(entries),
        "s_accepted": inputs[:length],
        "s_remaining": inputs[length:],
        "s_bytes": size,
    }
    if new_carry:
        store._connection.execute(
            "INSERT INTO collection_jobs VALUES (?,'preparing',?)",
            (job, _dump(prepared)),
        )
    else:
        store._connection.execute(
            "UPDATE collection_jobs SET state='preparing',data=? WHERE job_id=?",
            (_dump(prepared), job),
        )
    return finish_admission(settings, store, job, prepared, parent_root)


def finish_admission(settings, store, job, data, parent_root):
    from .. import pipeline as p

    spool = Spool(settings.state_db.parent / "publication-spool")
    m = spool.read_document(data["s_candidate"])
    p._require(
        manifest_digest(m) == data["snapshot_digest"]
        and inventory_digest(data["s_files"]) == data["s_files_digest"],
        "layout_s_admission_changed",
    )
    check_admission(data, m)
    entries = {entry["path"]: entry for entry in data["s_files"]}
    packs = {entry["path"]: entry for entry in m["release_packs"]}

    def load(name):
        if name in entries:
            return spool.read(entries[name])
        return s.checked_pack_bytes(packs[name], parent_root / relative_path(name))

    frozen = settings.data_root / "accumulation" / "frozen" / job
    from .activate import _atomic_write

    for name in entries:
        target = frozen / relative_path(name)
        _safe_path(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(target, load(name))
    install_snapshot(settings.snapshots_dir / job, m, load)
    store.record_snapshot(m, loader=load)
    _atomic_write(settings.manifests_dir / (job + ".json"), dumps_manifest(m).encode())
    store._connection.execute(
        "UPDATE collection_jobs SET state='built' WHERE job_id=?", (job,)
    )
    return dict(
        state="validated",
        pairs=len(data["s_accepted"]),
        bytes=data["s_bytes"],
        deferred_pairs=len(data["s_remaining"])
        + len(data["plan"].get("deferred_pairs", [])),
    )


def _snapshot_complete(destination, m):
    from .. import pipeline as p

    _safe_path(destination)
    complete = False
    if destination.exists():
        # Only a matching subset of this job's frozen inventory is recoverable.
        # Never discard foreign files or silently replace changed bytes.
        p._require(destination.is_dir(), "layout_s_partial_snapshot_conflict")
        expected = {f["path"]: f["sha256"] for f in s.inventory(m)}
        directories = {parent for name in expected for parent in Path(name).parents}
        present = set()
        for path in destination.rglob("*"):
            _safe_path(path)
            if path.is_dir():
                p._require(
                    path.relative_to(destination) in directories,
                    "layout_s_partial_snapshot_conflict",
                )
            else:
                name = path.relative_to(destination).as_posix()
                p._require(
                    name in expected
                    and path.is_file()
                    and p._hash(path) == expected[name],
                    "layout_s_partial_snapshot_conflict",
                )
                present.add(name)
        complete = present == set(expected)
    return complete


def install_snapshot(destination, m, load):
    """Install an exact S snapshot without removing unrelated local files."""
    from .. import pipeline as p

    if _snapshot_complete(destination, m):
        p._verify_local(destination, m)
        return
    with tempfile.TemporaryDirectory(
        dir=destination.parent, prefix="s-build-"
    ) as temporary:
        candidate = Path(temporary) / "snapshot"
        materialize(m, candidate, load, enabled=True)
        if destination.exists():
            os.replace(destination, Path(temporary) / "old-partial")
        os.replace(candidate, destination)
