# SPDX-License-Identifier: AGPL-3.0-only
"""Opt-in, local-only pair jobs. No publisher or ACTIVE mutation lives here."""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import asdict, replace
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import re
import tempfile
from uuid import uuid4
from zoneinfo import ZoneInfo

import httpx

from . import pipeline as p
from .adapters import molit_rtms as adapter
from .dataset_card import (
    LICENSE_METADATA,
    LICENSE_SCOPE,
    MARKET_ATTRIBUTION,
    MARKET_CANCELLATION_RULE,
    MARKET_CONTACT,
    MARKET_USE_LIMITS,
    MOLIT_TERMS,
    UNOFFICIAL_EN,
    UNOFFICIAL_KO,
    V2_HASH_FIELDS,
    V2_WANT,
    market_cadence_lines,
    market_card_link,
    market_citation_lines,
    market_extent_lines,
    market_front_matter,
    market_integrity_lines,
    market_load_lines,
    market_related_lines,
    market_sample_lines,
    market_subsets,
    public_market_repo_id,
)
from .normalization.rtms import normalize
from .planning import Budget, PlannedPair, ServiceRange, plan_day
from .registry import ServiceRegistry
from .releases.hf import scan_secret_payload
from .releases.manifest import (
    GITHUB_ORG,
    build_manifest,
    dumps_manifest,
    manifest_digest,
    relative_path,
)
from .releases.manifest_v2 import bounded_strings, resolve_snapshot
from .releases.snapshot import (
    build_snapshot,
    check_parent,
    materialize,
    preflight_selection,
    write_once,
)
from .storage.metadata import read_metadata
from .storage.parquet import _safe_path, write_partition
from .storage.state import StateStore, _dump

SERVICES = p.SERVICES
MAX_BATCH_BYTES = 512 * 1024 * 1024


def digest(value):
    return hashlib.sha256(
        json.dumps(
            value,
            sort_keys=True,
            default=str,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()


def binding_policy_digest(policy):
    """Policy digest bound to a job. Build evidence is gated separately at build time."""
    return digest({k: v for k, v in policy.items() if k != "fixture_evidence"})


def lawd_reference(exclude=True):
    """Provisional RTMS rule: city name prefix + numeric sub-gu sibling.

    Names distinguish a city from unrelated codes sharing four digits. The
    committed reference is unmodified; both source and provenance bind the job.
    """
    directory = Path(__file__).parent / "registry"
    raw = (directory / "lawd_codes.json").read_bytes()
    provenance = (directory / "lawd_codes.provenance.json").read_bytes()
    entries = json.loads(raw)["codes"]
    active = [v for v in entries if v["active"]]
    parents = {
        v["code"]
        for v in active
        if v["code"].endswith("0")
        and v["name"].endswith("시")
        and any(
            child["code"] != v["code"]
            and child["code"][:4] == v["code"][:4]
            and child["name"].startswith(v["name"] + " ")
            and child["name"].endswith("구")
            for child in active
        )
    }
    return [v for v in active if not exclude or v["code"] not in parents], digest(
        [hashlib.sha256(raw).hexdigest(), hashlib.sha256(provenance).hexdigest()]
    )


def _day(clock):
    now = clock()
    p._require(now.utcoffset() is not None, "invalid_clock")
    return now.astimezone(ZoneInfo("Asia/Seoul")).date().isoformat()


def _load(root, name):
    path = root / relative_path(name)
    _safe_path(path)
    return path.read_bytes()


def _parent(settings, store):
    parent = p._read_manifest(settings.active_manifest)
    check_parent(
        store,
        {"release_id": parent["release_id"], "digest": manifest_digest(parent)},
        active_path=settings.active_manifest,
    )
    root = settings.snapshots_dir / parent["release_id"]
    p._verify_local(root, parent)
    # Legacy bootstrap requires explicitly attested partition evidence (step 6).
    p._require(
        parent["schema_version"]
        in ("kapa-runtime-release/2", "kapa-runtime-release/3"),
        "bootstrap_required",
    )
    if parent["schema_version"] == "kapa-runtime-release/3":
        # S resolves checked file sources with its own 64 MiB selection cap.
        resolved = resolve_snapshot(parent, lambda name: root / relative_path(name))
    else:
        resolved = resolve_snapshot(
            parent,
            lambda name: read_metadata(root / relative_path(name), as_bytes=True),
        )
    return parent, resolved, root


def _coverage(resolved, store):
    coverage = {}
    services = {}
    for part in resolved["selected_partitions"]:
        key = part["lawd_code"], part["deal_ymd"]
        stamp = (
            datetime.fromisoformat(part["fetched_at"])
            .astimezone(ZoneInfo("Asia/Seoul"))
            .date()
        )
        coverage[key] = min(stamp, coverage.get(key, stamp))
        services.setdefault(key, set()).add(part["service_id"])
    if resolved.get("schema_version") == "kapa-runtime-release/3":
        # Collected, deferred and withdrawn evidence is not published coverage.
        return {
            pair: stamp
            for pair, stamp in coverage.items()
            if services[pair] == set(SERVICES)
        }
    for row in store._connection.execute(
        "SELECT job_id, lawd_code, deal_ymd FROM work_items WHERE state='complete'"
    ):
        parts = _completed(store, row[0], row[1], row[2])
        if len(parts) == 2:
            stamp = min(
                datetime.fromisoformat(v["partition"]["fetched_at"])
                .astimezone(ZoneInfo("Asia/Seoul"))
                .date()
                for v in parts.values()
            )
            key = row[1], row[2]
            coverage[key] = max(stamp, coverage.get(key, stamp))
    return coverage


def _plan(settings, store, resolved, policy, clock):
    codes, reference = lawd_reference(settings.exclude_parent_city_aggregates)
    day = _day(clock)
    budgets = [
        policy.get("services", {}).get(s, {}).get("max_requests") for s in SERVICES
    ]
    p._require(
        all(type(v) is int and 3 <= v <= 150 and v % 3 == 0 for v in budgets),
        "invalid_pair_budget",
    )
    limits = []
    registry = ServiceRegistry.load()
    for service in SERVICES:
        limit = policy.get("services", {}).get(service, {}).get("daily_limit", 9000)
        p._require(
            type(limit) is int and limit >= policy["services"][service]["max_requests"],
            "invalid_daily_quota",
        )
        limits.append(min(9000, limit, registry.get(service).quota["daily_limit"]))
    budget = Budget(
        sale_requests=max(0, limits[0] - store.reserved_requests(SERVICES[0], day)),
        rent_requests=max(0, limits[1] - store.reserved_requests(SERVICES[1], day)),
        requests_per_pair=budgets[0],
        sale_requests_per_pair=budgets[0],
        rent_requests_per_pair=budgets[1],
    )
    scope = policy.get("accumulation_scope")
    ranges = {}
    if scope is not None:
        p._require(
            isinstance(scope, dict)
            and set(scope) == {"lawd_codes", "start", "end", "batch_cap"},
            "invalid_accumulation_scope",
        )
        selected = scope["lawd_codes"]
        p._require(
            isinstance(selected, list)
            and bool(selected)
            and all(isinstance(code, str) for code in selected)
            and len(set(selected)) == len(selected)
            and set(selected) <= {v["code"] for v in codes},
            "invalid_accumulation_scope",
        )
        p._require(
            type(scope["batch_cap"]) is int and 1 <= scope["batch_cap"] <= 60,
            "invalid_accumulation_scope",
        )
        from .planning import _month

        try:
            p._require(
                _month(scope["start"]) <= _month(scope["end"]),
                "invalid_accumulation_scope",
            )
        except ValueError:
            raise p.PipelineError("invalid_accumulation_scope") from None
        codes = [v for v in codes if v["code"] in selected]
        budget = replace(budget, batch_cap=scope["batch_cap"])
        for service, history_start in (("sale", "200601"), ("rent", "201101")):
            start = max(scope["start"], history_start)
            end = min(scope["end"], day[:7].replace("-", ""))
            p._require(start <= end, "accumulation_scope_empty_service_range")
            ranges[service] = ServiceRange(start, end)
    coverage = _coverage(resolved, store)
    today = datetime.fromisoformat(day).date()
    legacy_fixed_month = (
        resolved.get("schema_version") == "kapa-runtime-release/2"
        and scope is not None
        and scope["start"] == scope["end"]
    )
    plan = plan_day(
        codes,
        today=today,
        coverage=coverage,
        budget=budget,
        legacy_fixed_month=legacy_fixed_month,
        **ranges,
    )
    if budget.pair_capacity == 0 and plan.refresh_due:
        # Only current-month work may be frozen now for tomorrow's quota.
        candidate = plan_day(
            codes,
            today=today,
            coverage=coverage,
            budget=Budget(requests_per_pair=budget.requests_per_pair, batch_cap=1),
            **ranges,
        )
        if candidate.items[0].deal_ymd == today.strftime("%Y%m"):
            plan = candidate
    if resolved.get("schema_version") == "kapa-runtime-release/3":
        from .releases.s_accumulation import admit_pairs, queued_inputs

        queued = queued_inputs(store)
        if queued:
            # A carryover day does not start new provider work. Admission of
            # the already validated rows uses actual encoding, not prediction.
            items = tuple(PlannedPair(**item["pair"]) for item in queued)
            return (
                replace(
                    plan,
                    items=items,
                    reserved_requests_per_service=0,
                    refresh_sla_shortfall=plan.refresh_due,
                ),
                budget,
                reference,
            )
        accepted, deferred = admit_pairs(plan.items, resolved)
        from .planning import refresh_due_on

        due = sum(
            (when := refresh_due_on(item.deal_ymd, coverage.get(item.pair), plan.day))
            is not None
            and when <= plan.day
            for item in accepted
        )
        plan = replace(
            plan,
            items=tuple(accepted),
            deferred_pairs=tuple(deferred),
            reserved_requests_per_service=len(accepted) * budget.requests_per_pair,
            refresh_sla_shortfall=max(0, plan.refresh_due - due),
        )
    return plan, budget, reference


def plan(
    settings, *, clock=lambda: datetime.now(ZoneInfo("Asia/Seoul")), new_job=False
):
    """No network/credentials; takes the same lock for a coherent ledger view."""
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        parent, resolved, _ = _parent(settings, store)
        if new_job:
            _require_s_layout_for_new_job(parent)
        if parent["schema_version"] == "kapa-runtime-release/3":
            from .releases.s_accumulation import require_no_withdrawal

            require_no_withdrawal(store, parent)
        policy = p._policy(settings)
        daily, budget, _ = _plan(settings, store, resolved, policy, clock)
        return {
            "state": "planned",
            "plan": asdict(daily),
            "active_parent": {
                "release_id": parent["release_id"],
                "digest": manifest_digest(parent),
            },
            "reservations_per_service": (
                daily.reserved_requests_per_service
                if len({policy["services"][s]["max_requests"] for s in SERVICES}) == 1
                else {
                    s: (len(daily.items) if daily.reserved_requests_per_service else 0)
                    * policy["services"][s]["max_requests"]
                    for s in SERVICES
                }
            ),
            "requests_per_attempt": {
                s: policy["services"][s]["max_requests"] for s in SERVICES
            },
        }


def _completed(store, job, code, month):
    return {
        row[0]: json.loads(row[1])
        for row in store._connection.execute(
            "SELECT service_id,data FROM attempts WHERE job_id=? AND lawd_code=? AND deal_ymd=? AND state='complete'",
            (job, code, month),
        )
    }


def _reserve(store, job, code, month, amount, day, limits=None):
    """Both services or neither, using the existing runs daily reservation ledger.

    A zero amount records nothing for that service (a completed service or one
    whose same-day headroom already covers a full attempt). Returns the created
    rows as ``{service: (run_id, data)}``. Each row carries a durable
    ``consumed_requests`` counter, incremented before every provider request.
    """
    limits = limits or {s: 9000 for s in SERVICES}
    amounts = amount if isinstance(amount, dict) else {s: amount for s in SERVICES}
    wanted = [s for s in SERVICES if amounts[s] > 0]
    p._require(
        all(store.reserved_requests(s, day) + amounts[s] <= limits[s] for s in wanted),
        "quota_pause",
    )
    if not wanted:
        return {}
    con = store._connection
    created = {}
    con.execute("BEGIN IMMEDIATE")
    try:
        for service in wanted:
            run_id = uuid4().hex
            data = dict(
                service_id=service,
                quota_day=day,
                reserved_requests=amounts[service],
                consumed_requests=0,
                daily_limit=limits[service],
                job_id=job,
                lawd_code=code,
                deal_ymd=month,
            )
            store.record_run(run_id, data)
            created[service] = (run_id, {**data, "run_id": run_id})
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    return created


def _pair_reservations(store, job, code, month, day):
    """One pair's reservation rows on one quota day, per service, oldest first."""
    rows = {s: [] for s in SERVICES}
    for run_id, raw in store._connection.execute(
        "SELECT run_id,data FROM runs ORDER BY rowid"
    ):
        data = json.loads(raw)
        if (
            data.get("job_id") == job
            and data.get("lawd_code") == code
            and data.get("deal_ymd") == month
            and data.get("quota_day") == day
            and data.get("service_id") in rows
            and "reserved_requests" in data
        ):
            rows[data["service_id"]].append((run_id, data))
    return rows


def _headroom(rows):
    """Unused same-day reservation; a row without a durable count is spent."""
    return sum(
        data["reserved_requests"] - data["consumed_requests"]
        for _, data in rows
        if "consumed_requests" in data
    )


def _verify_result(settings, evidence, code, month, secrets):
    root = settings.data_root / "accumulation"
    service = evidence["partition"]["service_id"]
    completed = evidence["completed"]
    bound = {
        key: evidence[key] for key in ("pages", "payload_sha256", "parser_version")
    }
    p._require(
        digest(bound) == evidence["partition"]["evidence_digest"]
        and evidence["parser_version"] == adapter.PARSER_VERSION,
        "verification_failed",
    )
    # Replay normalization with the original raw pages, then check typed bytes.
    files = completed["files"]
    from .storage.parquet import read_partition, schema_for
    import pyarrow.parquet as pq

    for entry in files:
        path = root / relative_path(entry["path"])
        _safe_path(path)
        p._require(p._hash(path) == entry["sha256"], "verification_failed")
        p._require(
            pq.read_schema(path).equals(
                schema_for("kapa-runtime-data/2"), check_metadata=True
            ),
            "schema_failed",
        )
        p._require(len(read_partition(path)) == entry["rows"], "verification_failed")
        p._secret_check(path, secrets)
    pages, totals, sizes = [], [], []
    payload_hash = hashlib.sha256()
    from .credentials import Secret

    for page in evidence["pages"]:
        payload = _load(root, page["path"])
        p._require(
            hashlib.sha256(payload).hexdigest() == page["sha256"], "verification_failed"
        )
        scan_secret_payload(payload, "page.xml", secrets)
        payload_hash.update(payload)
        parsed, total, size = adapter._parse(payload, Secret("replay-sentinel"))
        p._require(parsed.page_no == len(pages) + 1, "verification_failed")
        pages.append(parsed)
        totals.append(total)
        sizes.append(size)
    p._require(
        len(pages) == completed["pages_received"] == completed["pages_expected"]
        and payload_hash.hexdigest() == evidence["payload_sha256"]
        and bool(pages)
        and len(set(totals)) == len(set(sizes)) == 1
        and sum(len(v.items) for v in pages) == totals[0]
        and (completed["status"] == "zero") == (totals[0] == 0),
        "verification_failed",
    )
    from types import SimpleNamespace

    observation = SimpleNamespace(
        service_id=service,
        observation_id=completed["observation_id"],
        request={"LAWD_CD": code},
        fetched_at=datetime.fromisoformat(completed["fetched_at"]),
    )
    expected = normalize(
        SimpleNamespace(observation=observation, pages=pages),
        transaction_type=service.rsplit("-", 1)[1],
    )
    actual = [r for f in files for r in read_partition(root / f["path"])]

    def order(r):
        return (r.record_version_id, r.source_payload_ref)

    p._require(
        sorted(expected, key=order) == sorted(actual, key=order), "verification_failed"
    )


def _save_result(
    settings, store, result, job, code, month, attempt, secrets, *, unadmitted=False
):
    obs = result.observation
    p._check_identifiers(
        secrets,
        obs.observation_id,
        obs.run_id,
        obs.service_id,
        job,
        code,
        month,
        attempt,
    )
    p._id(obs.observation_id)
    p._require(
        obs.service_id in SERVICES
        and obs.request["LAWD_CD"] == code
        and obs.request["DEAL_YMD"] == month
        and obs.parser_version == adapter.PARSER_VERSION,
        "schema_failed",
    )
    p._require(
        hashlib.sha256(b"".join(page.sanitized for page in result.pages)).hexdigest()
        == obs.sanitized_payload_sha256,
        "verification_failed",
    )
    store.record_observation(obs)
    store._connection.execute(
        "UPDATE attempts SET observation_id=? WHERE attempt_id=?",
        (obs.observation_id, attempt),
    )
    root = settings.data_root / "accumulation"
    pages = []
    for page in result.pages:
        scan_secret_payload(page.sanitized, "page.xml", secrets)
        name = f"data/observations/{obs.observation_id}/raw/page-{page.page_no:05d}.xml"
        write_once(root, name, page.sanitized, page.sha256)
        pages.append({"path": name, "sha256": page.sha256, "page": page.page_no})
    evidence = {
        "pages": pages,
        "payload_sha256": obs.sanitized_payload_sha256,
        "parser_version": obs.parser_version,
    }
    store._connection.execute(
        "UPDATE attempts SET observation_id=?,state=?,data=? WHERE attempt_id=?",
        (obs.observation_id, str(obs.status), _dump(evidence), attempt),
    )
    if str(obs.status) not in ("success", "zero"):
        warnings = set(obs.warnings)
        if "authentication_error" in warnings:
            raise p.PipelineError("auth_blocked")
        if "page_budget_exhausted" in warnings:
            raise p.PipelineError("partition_blocked")
        if warnings.intersection(
            {"retry_exhausted", "provider_error", "quota_exceeded"}
        ):
            raise p.PipelineError("provider_pause")
        raise p.PipelineError("schema_blocked")
    p._require(
        obs.coverage.get("complete") is True
        and obs.pages_received == obs.pages_expected == len(pages)
        and [v.page_no for v in result.pages] == list(range(1, len(pages) + 1)),
        "verification_failed",
    )
    normalization_warnings = []
    records = normalize(
        result,
        transaction_type=obs.service_id.rsplit("-", 1)[1],
        warnings=normalization_warnings,
    )
    p._require(not normalization_warnings, "schema_blocked")
    p._require(
        len(records) == obs.count
        and (str(obs.status) == "zero") == (len(records) == 0),
        "verification_failed",
    )
    _safe_path(root)
    root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=root) as temporary:
        scratch = Path(temporary)
        written = write_partition(
            records,
            scratch,
            asset_type="apartment",
            transaction_type=obs.service_id.rsplit("-", 1)[1],
            lawd_code=code,
            contract_year=int(month[:4]),
            contract_month=int(month[4:]),
        )
        files = []
        for file in written:
            p._secret_check(file.path, secrets)
            name = (
                f"data/observations/{obs.observation_id}/"
                + file.path.relative_to(scratch / "data").as_posix()
            )
            write_once(root, name, file.path.read_bytes(), file.sha256)
            files.append({"path": name, "sha256": file.sha256, "rows": file.rows})
    part = dict(
        service_id=obs.service_id,
        lawd_code=code,
        deal_ymd=month,
        producer_release_id=None if unadmitted else job,
        origin_digest=None,
        observation_id=obs.observation_id,
        run_id=obs.run_id,
        fetched_at=obs.fetched_at.isoformat(),
        status=str(obs.status),
        rows=len(records),
        parser_version=obs.parser_version,
        schema="kapa-runtime-data/2",
        previous_observation=None,
        evidence_digest=digest(evidence),
        files=files,
    )
    evidence.update(
        partition=part,
        completed={
            **part,
            "pages_received": obs.pages_received,
            "pages_expected": obs.pages_expected,
        },
    )
    _verify_result(settings, evidence, code, month, secrets)
    store._connection.execute(
        "UPDATE attempts SET state='complete',data=? WHERE attempt_id=?",
        (_dump(evidence), attempt),
    )
    return evidence


def _terms(policy):
    """Apply the build path's reviewed, nonblank string evidence contract."""
    terms = {s: policy.get("services", {}).get(s, {}) for s in SERVICES}
    p._require(
        all(
            t.get("terms_reviewed") is True
            and isinstance(t.get("terms_basis"), str)
            and bool(t["terms_basis"].strip())
            for t in terms.values()
        ),
        "build_evidence_required",
    )
    # Service dictionaries are copied intact into quality.terms_evidence.
    # Reject oversized extensible metadata before reserving quota or collecting.
    try:
        bounded_strings(terms)
    except ValueError:
        raise p.PipelineError("build_evidence_required") from None
    return terms


def _preflight(parent, resolved, items, policy):
    """Conservative metadata bounds before reserving quota or calling an adapter.

    Generated partitions have one file and UUID identifiers; 16 KiB per pair
    includes both partitions, coverage and predecessor evidence. Existing blocks
    are split if necessary, so root growth is bounded by explicit references.
    """
    if parent["schema_version"] == "kapa-runtime-release/3":
        from .releases.s_accumulation import admit_pairs

        accepted, deferred = admit_pairs(items, parent)
        p._require(not deferred, "layout_s_pair_budget_exceeded")
        return
    from .releases import manifest_v2 as v2
    from .releases.manifest import _json

    pairs = {(p["lawd_code"], p["deal_ymd"]) for p in items}
    known = {
        (p["lawd_code"], p["deal_ymd"])
        for p in resolved["coverage"]["declared"] + resolved["selected_partitions"]
    }
    count = len(known | pairs) * 8
    # Worst case: every touched block splits into pair-sized shards. Untouched
    # refs stay fixed. This intentionally refuses near-limit uncertain jobs.
    touched_entries = 0
    for part in resolved["selected_partitions"]:
        if (part["lawd_code"], part["deal_ymd"]) in pairs:
            touched_entries += len(_json(part).encode())
    # Bound splitting by both entry count and serialized bytes. A binary split
    # can leave two half-full blocks; retain that headroom in the estimate.
    inherited_bytes = sum(
        len(_json(part).encode()) + 1024 for part in resolved["selected_partitions"]
    )
    refs = (
        len(parent.get("coverage_shards", []))
        + len(pairs) * 2
        + 1
        + 2 * ((count + v2.MAX_SHARD_ENTRIES - 1) // v2.MAX_SHARD_ENTRIES)
        + 2 * ((inherited_bytes + v2.MAX_METADATA_BYTES - 1) // v2.MAX_METADATA_BYTES)
    )
    root_bytes = len(
        _json({**parent, "selected_partitions": [], "coverage": {}}).encode()
    )
    pair_bytes = {}
    for part in resolved["selected_partitions"]:
        identity = (part["lawd_code"], part["deal_ymd"])
        pair_bytes[identity] = (
            pair_bytes.get(identity, 0) + len(_json(part).encode()) + 2048
        )
    p._require(
        all(size + 16384 <= v2.MAX_METADATA_BYTES for size in pair_bytes.values()),
        "manifest_capacity_exceeded",
    )
    producers = {
        part["producer_release_id"] for part in resolved["selected_partitions"]
    }
    root_bytes += (
        len(_json(policy).encode()) + refs * 300 + len(producers) * 300 + 65536
    )
    p._require(
        count <= v2.MAX_SNAPSHOT_ENTRIES
        and refs <= v2.MAX_SHARDS
        and root_bytes <= v2.MAX_METADATA_BYTES
        and (not pairs or v2.MAX_METADATA_BYTES >= 16384)
        and touched_entries <= v2.MAX_METADATA_BYTES * max(1, len(pairs)),
        "manifest_capacity_exceeded",
    )


def _new_job_id(settings, store, parent, job):
    collision = job == parent["release_id"]
    for table in (
        "releases",
        "snapshot_parents",
        "batch_members",
        "partition_selections",
        "public_promotions",
    ):
        collision |= (
            store._connection.execute(
                f"SELECT 1 FROM {table} WHERE release_id=? LIMIT 1", (job,)
            ).fetchone()
            is not None
        )
    for directory, name in (
        (settings.manifests_dir, job + ".json"),
        (settings.snapshots_dir, job),
        (settings.staging_dir, job),
    ):
        path = directory / name
        try:
            path.lstat()
        except FileNotFoundError:
            pass
        else:
            collision = True
        p._require(not collision, "job_id_collision")
        _safe_path(path)
    p._require(not collision, "job_id_collision")


def _require_s_layout_for_new_job(parent):
    # Frozen legacy jobs may finish, but upgraded CLI writers never start another
    # v2 release. The explicit, reviewed in-place cutover must happen first.
    p._require(
        parent["schema_version"] == "kapa-runtime-release/3",
        "layout_s_migration_required",
    )


def collect_batch(
    settings,
    *,
    job_id=None,
    dry_run=False,
    client=None,
    can_start_pair=None,
    clock=lambda: datetime.now(ZoneInfo("Asia/Seoul")),
):
    if dry_run:
        return plan(settings, clock=clock)
    policy = p._policy(settings)
    p._require(
        policy.get("accumulation_smoke_verified") is True, "operator_smoke_required"
    )
    _terms(policy)
    secrets = p._loaded_secrets(settings)
    # Check before opening the ledger or deriving any path from operator input.
    job = job_id if job_id is not None else "job-" + uuid4().hex
    try:
        p._check_identifiers(secrets, job)
    except Exception:
        raise p.PipelineError("identifier_scan_failed") from None
    job = p._id(job)
    with StateStore(settings.state_db) as store:
        store.migrate_jobs()
        con = store._connection
        # Persistent operator intervention gate; changing the date/job ID cannot
        # silently retry authentication, schema or security failures.
        p._require(
            not con.execute(
                "SELECT 1 FROM collection_jobs WHERE state='blocked'"
            ).fetchone(),
            "operator_intervention_required",
        )
        parent, resolved, parent_root = _parent(settings, store)
        row = con.execute(
            "SELECT state,data FROM collection_jobs WHERE job_id=?", (job,)
        ).fetchone()
        daily, budget, reference = _plan(settings, store, resolved, policy, clock)
        binding = {
            "reference_digest": reference,
            "policy_digest": binding_policy_digest(policy),
            "parser_version": adapter.PARSER_VERSION,
            "exclude_parent_city_aggregates": settings.exclude_parent_city_aggregates,
            "parent_digest": manifest_digest(parent),
        }
        if row:
            data = json.loads(row[1])
            # Jobs bound before fixture_evidence was excluded carry the full-policy digest.
            current = {
                **binding,
                "policy_digest": data.get("policy_digest")
                if data.get("policy_digest") == digest(policy)
                else binding["policy_digest"],
            }
            p._require(
                all(data.get(k) == v for k, v in current.items()), "job_binding_changed"
            )
            p._require(
                data.get("kind") is None and row[0] != "withdrawal-retired",
                "resume_existing_job_required",
            )
            if row[0] == "preparing" and data.get("s_candidate"):
                from .releases.s_accumulation import finish_admission

                return finish_admission(settings, store, job, data, parent_root)
            if row[0] == "built":
                manifest = p._read_manifest(settings.manifests_dir / (job + ".json"))
                p._require(
                    manifest.get("quality", {}).get("plan_digest")
                    == data["plan_digest"]
                    and manifest.get("quality", {}).get("policy_digest")
                    == data["policy_digest"],
                    "verification_failed",
                )
                store.record_snapshot(
                    manifest,
                    loader=lambda name: _load(settings.snapshots_dir / job, name),
                )
                p._verify_local(settings.snapshots_dir / job, manifest)
                return {
                    "state": "validated",
                    "pairs": len(manifest["batch_scope"]["declared_pairs"]),
                }
        else:
            _require_s_layout_for_new_job(parent)
            _new_job_id(settings, store, parent, job)
            from .releases.s_accumulation import (
                ADMISSION,
                acquisition_scope,
                check_queue,
                queued_inputs,
                require_no_withdrawal,
            )

            is_s = parent["schema_version"] == "kapa-runtime-release/3"
            if is_s:
                require_no_withdrawal(store, parent)
            queued = queued_inputs(store) if is_s else []
            if queued:
                check_queue(
                    settings, store, parent, acquisition_scope(binding, policy), queued
                )
                daily = replace(
                    daily,
                    items=tuple(PlannedPair(**v["pair"]) for v in queued),
                    deferred_pairs=(),
                    reserved_requests_per_service=0,
                    refresh_sla_shortfall=daily.refresh_due,
                )
            if not queued:
                _preflight(
                    parent, resolved, [asdict(item) for item in daily.items], policy
                )
            # Do not strand a completed unpublished batch by starting another job.
            p._require(
                not con.execute(
                    "SELECT 1 FROM collection_jobs WHERE state IN ('preparing','running','paused','built','operator-review')"
                ).fetchone(),
                "resume_existing_job_required",
            )
            data = {
                **binding,
                "plan": asdict(daily),
                "plan_digest": digest(asdict(daily)),
                "requests_per_attempt": {
                    s: policy["services"][s]["max_requests"] for s in SERVICES
                },
            }
            # A missing field means legacy bytes, including jobs started before this setting.
            if settings.market_card_edition >= 2:
                data["market_card_edition"] = settings.market_card_edition
            if is_s:
                data.update(
                    s_admission=ADMISSION,
                    s_inputs=queued,
                    s_scope=acquisition_scope(binding, policy),
                )
            if queued:
                from .releases.s_accumulation import freeze

                try:
                    return freeze(
                        settings,
                        store,
                        job,
                        data,
                        parent,
                        resolved,
                        parent_root,
                        secrets,
                        policy,
                        new_carry=True,
                    )
                except p.PipelineError as exc:
                    if exc.error_code != "layout_s_single_pair_budget_exceeded":
                        raise
                    return {
                        "state": "paused",
                        "error_code": exc.error_code,
                        "completed_pairs": 0,
                    }
            con.execute("BEGIN IMMEDIATE")
            try:
                con.execute(
                    "INSERT INTO collection_jobs VALUES (?,'running',?)",
                    (job, _dump(data)),
                )
                for item in daily.items:
                    con.execute(
                        "INSERT INTO work_items VALUES (?,?,?,'pending')",
                        (job, *item.pair),
                    )
                con.execute("COMMIT")
            except BaseException:
                con.execute("ROLLBACK")
                raise
        if not data.get("s_inputs"):
            _preflight(parent, resolved, data["plan"]["items"], policy)
        if parent["schema_version"] == "kapa-runtime-release/2":
            preflight_selection(
                parent,
                resolved,
                data["plan"]["items"],
                lambda name: _load(parent_root, name),
            )
        for path in (
            settings.manifests_dir / (job + ".json"),
            settings.snapshots_dir / job,
            settings.staging_dir / job,
            settings.data_root / "accumulation",
        ):
            _safe_path(path)
        amount = {s: policy["services"][s]["max_requests"] for s in SERVICES}
        try:
            registry = ServiceRegistry.load()
            limits = {}
            for service in SERVICES:
                configured = (
                    policy.get("services", {}).get(service, {}).get("daily_limit", 9000)
                )
                p._require(
                    type(configured) is int and configured > 0, "invalid_daily_quota"
                )
                limits[service] = min(
                    9000, configured, registry.get(service).quota["daily_limit"]
                )
            p._require(
                digest(data["plan"]) == data["plan_digest"], "verification_failed"
            )
            con.execute(
                "UPDATE attempts SET state='interrupted' WHERE job_id=? AND state='running'",
                (job,),
            )
            started_pairs = 0
            for item in () if data.get("s_inputs") else data["plan"]["items"]:
                code, month = item["lawd_code"], item["deal_ymd"]
                completed = _completed(store, job, code, month)
                for evidence in completed.values():
                    _verify_result(settings, evidence, code, month, secrets)
                if len(completed) == 2:
                    con.execute(
                        "UPDATE work_items SET state='complete' WHERE job_id=? AND lawd_code=? AND deal_ymd=?",
                        (job, code, month),
                    )
                    continue
                # Replayed evidence costs no slice. Yield before reserving the next pair.
                if can_start_pair is not None and not can_start_pair(started_pairs):
                    raise p.PipelineError("pair_slice_pause")
                started_pairs += 1
                days = {}

                def reserve():
                    # Both remaining services before either request, also on
                    # rollover. Same-day headroom left by an interrupted attempt
                    # of this pair is reused instead of reserved again.
                    day = _day(clock)
                    if day not in days:
                        rows = _pair_reservations(store, job, code, month, day)
                        need = {
                            s: 0
                            if s in completed
                            else max(0, amount[s] - _headroom(rows[s]))
                            for s in SERVICES
                        }
                        for service, row in _reserve(
                            store, job, code, month, need, day, limits
                        ).items():
                            rows[service].append(row)
                        days[day] = rows
                    return day

                def consume(service):
                    def before_request():
                        # Durable before the request leaves, so a hard kill never
                        # under-counts what the provider may have received.
                        run_id, row = next(
                            r
                            for r in reversed(days[reserve()][service])
                            if "consumed_requests" in r[1]
                        )
                        row["consumed_requests"] += 1
                        con.execute(
                            "UPDATE runs SET data=? WHERE run_id=?",
                            (_dump(row), run_id),
                        )

                    return before_request

                reserve()
                for service in SERVICES:
                    if service in completed:
                        continue
                    spec = registry.get(service)
                    p._require(
                        spec.operation_verified
                        and spec.approval_status.startswith("connection-verified-"),
                        "schema_blocked",
                    )
                    secret = p.load_secret(spec.credential_alias, settings)
                    run = uuid4().hex
                    attempt = uuid4().hex
                    store.record_run(run, job_id=job, service_id=service)
                    con.execute(
                        "INSERT INTO attempts VALUES (?,?,?,?,?,?,NULL,'running','{}')",
                        (attempt, job, code, month, service, run),
                    )

                    def perform(http):
                        return adapter.collect(
                            spec,
                            secret,
                            lawd_code=code,
                            deal_ymd=month,
                            client=http,
                            run_id=run,
                            max_pages=amount[service] // 3,
                            before_request=consume(service),
                            stop_on_quota=True,
                        )

                    if client is None:
                        with httpx.Client(
                            timeout=30, follow_redirects=False, trust_env=False
                        ) as http:
                            result = perform(http)
                    else:
                        result = perform(client)
                    p._require(
                        result.observation.run_id == run
                        and result.observation.service_id == service,
                        "verification_failed",
                    )
                    completed[service] = _save_result(
                        settings,
                        store,
                        result,
                        job,
                        code,
                        month,
                        attempt,
                        secrets,
                        unadmitted=bool(data.get("s_admission")),
                    )
                con.execute(
                    "UPDATE work_items SET state='complete' WHERE job_id=? AND lawd_code=? AND deal_ymd=?",
                    (job, code, month),
                )
            return _freeze(
                settings,
                store,
                job,
                data,
                parent,
                resolved,
                parent_root,
                secrets,
                policy,
            )
        except Exception as exc:
            if (
                con.execute(
                    "SELECT state FROM collection_jobs WHERE job_id=?", (job,)
                ).fetchone()[0]
                == "preparing"
            ):
                raise  # Durable admitted intent; same-ID retry installs its exact bytes.
            code = (
                exc.error_code
                if isinstance(exc, p.PipelineError)
                else "verification_failed"
            )
            pause = code in ("quota_pause", "provider_pause", "pair_slice_pause")
            con.execute(
                "UPDATE attempts SET state='interrupted' WHERE job_id=? AND state='running'",
                (job,),
            )
            data["stop_code"] = code
            con.execute(
                "UPDATE collection_jobs SET state=?,data=? WHERE job_id=?",
                ("paused" if pause else "blocked", _dump(data), job),
            )
            return {
                "state": "paused" if pause else "blocked",
                "error_code": code,
                "completed_pairs": con.execute(
                    "SELECT count(*) FROM work_items WHERE job_id=? AND state='complete'",
                    (job,),
                ).fetchone()[0],
            }


def _card_review_date(evidence):
    # Free-text terms_basis stays in the manifest, even if it contains a date.
    value = evidence.get("reviewed_at") if isinstance(evidence, dict) else None
    if isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        try:
            return f"검토일: {date.fromisoformat(value).isoformat()}"
        except ValueError:
            pass
    return "검토일 미기록"


def _dataset_card(manifest, load_shard, *, market_repo_id=None, edition=1):
    """Render the versioned HF view and describe only its resolved selections."""
    subsets = edition == 4
    guide = edition in (3, 4)
    link_edition = edition
    if guide:
        edition = 2  # Preserve the previous layout and selection rules.
    snapshot = resolve_snapshot(manifest, load_shard)
    revision = (
        p.workspace_guard._pinned_revision(snapshot["github_revisions"], "kapa_runtime")
        or "미기록"
    )
    parts = snapshot["selected_partitions"]
    labels = dict(zip(SERVICES, ("매매", "전월세")))
    rows = Counter()
    months = defaultdict(lambda: defaultdict(set))
    for part in parts:
        service = part["service_id"]
        rows[service] += part["rows"]
        months[part["deal_ymd"]][part["lawd_code"]].add(service)
    if subsets:
        configs, intro, loading = market_subsets(snapshot, rows, market_repo_id)
    else:
        paths = sorted(f["path"] for part in parts for f in part["files"])
        files = (
            [
                "  data_files:",
                "  - split: train",
                "    path:",
                *("    - " + json.dumps(path) for path in paths),
            ]
            if paths or edition == 1
            else ["  data_files: []"]
        )
        configs = ["- config_name: default", *files]
    codes = {part["lawd_code"] for part in parts}
    reference, _ = lawd_reference(exclude=False)
    seoul_gu = {
        entry["code"]
        for entry in reference
        if entry["sido"] == "서울특별시" and entry["name"].endswith("구")
    }
    seoul_only = bool(codes) and codes <= seoul_gu
    title = (
        "서울 " if seoul_only and not guide else ""
    ) + "아파트 매매·전월세 실거래 관측"
    region_label = "구" if seoul_only else "지역"
    quality = snapshot["quality"]
    lines = [
        "---",
        LICENSE_METADATA,
        "language: [ko]",
        *market_front_matter(title, rows.total()),
        "configs:",
        *configs,
        "---",
        f"# {title}",
        "",
        UNOFFICIAL_KO,
        "",
        UNOFFICIAL_EN,
        "",
        "국토교통부가 공공데이터포털에서 제공하는 아파트 매매·전월세 신고 자료를 수집해 "
        "Parquet으로 정규화한 누적 관측입니다. "
        + (
            "정규화한 신고 행 1건이 거래 행 1개에 대응합니다. "
            "매매 해제가 포함되며 전월세는 보증금과 월세액을 별도 열에 저장합니다. "
            if edition == 2
            else ""
        )
        + "원시 응답과 운영 로그는 포함하지 않습니다.",
        "",
        *(
            intro
            if subsets
            else [
                "HF subset(config) `default`는 이 판에서 선택한 매매·전월세 파일을 함께 제공합니다. "
                "거래 유형은 `transaction_type` 경로의 `sale`(매매)과 `rent`(임대차)로 구분합니다.",
                "",
            ]
            if guide and rows.total()
            else []
        ),
        *MARKET_USE_LIMITS,
        "## 라이선스",
        "",
        LICENSE_SCOPE,
        MOLIT_TERMS,
        "",
        "## 출처와 이용조건",
        "",
        MARKET_ATTRIBUTION,
        "",
        "검토 근거는 [릴리스 매니페스트](manifests/release.json)의 `quality.terms_evidence`를 참조하세요.",
        "",
    ]
    lines.extend(market_card_link(market_repo_id, edition=link_edition))
    if edition == 2 and snapshot["release_kind"] == "bootstrap":
        lines += [
            "이 판은 검증된 이전 관측을 가져와 구성했습니다. 수집시각은 원래 관측의 시각입니다.",
            "",
        ]
    registry = ServiceRegistry.load()
    terms = quality.get("terms_evidence")
    for service, label in labels.items():
        dataset = registry.get(service).dataset_id
        source = (
            f"[{label} (카탈로그 {dataset})](https://www.data.go.kr/data/{dataset}/openapi.do)"
            if isinstance(dataset, str) and re.fullmatch(r"[0-9]+", dataset)
            else f"{label} (카탈로그 정보 미기록)"
        )
        reviewed = _card_review_date(
            terms.get(service) if isinstance(terms, dict) else None
        )
        lines.append(f"- {source} — {reviewed}")
    lines += [
        "",
        f"`legal_verified={str(quality['legal_verified']).lower()}`: "
        "이용조건을 검토했다는 기록은 법적 검증이나 개별 이용에 대한 법적 판단이 아닙니다.",
        "",
        "## 시작하기",
        "",
        *(
            loading
            if subsets
            else market_load_lines(
                market_repo_id, has_rows=bool(rows.total()), edition=edition
            )
        ),
        *(
            ([] if subsets else market_sample_lines(market_repo_id, rows.total()))
            + ["## 파일 구성", ""]
            if edition == 2
            else []
        ),
        "Parquet을 직접 읽을 때는 같은 리비전의 [릴리스 매니페스트](manifests/release.json)에서 "
        "`selected_partitions[].files[].path`에 나열된 파일만 읽으세요. "
        "`coverage_shards`가 있으면 매니페스트에 명시된 샤드의 선택 목록도 포함하세요. "
        "`data/**/*.parquet` 전체를 읽으면 이전 관측이 섞여 이중 집계될 수 있습니다.",
        "",
        "## 이 리비전의 수집 범위",
        "",
        f"선택된 행은 총 **{rows.total():,}행** "
        f"(매매 {rows[SERVICES[0]]:,}행, 전월세 {rows[SERVICES[1]]:,}행)입니다.",
        "",
        *(market_extent_lines(months, codes) if edition == 2 else []),
        f"| {'요청 ' if edition == 2 else ''}계약월 | 관측 {region_label} 수 | 매매·전월세 쌍이 모두 있는 {region_label} 수 |",
        "| --- | ---: | ---: |",
    ]
    for month, regions in sorted(months.items()):
        paired = sum(services == labels.keys() for services in regions.values())
        lines.append(
            f"| {month[:4]}-{month[4:]} | {len(regions):,} | {paired:,} / {len(regions):,} |"
        )
    lines += [
        "",
        ("빠진 지역·월·서비스는 " if edition == 2 else "빠진 구·월은 ")
        + "0건이 아닙니다. 정상 응답으로 0건이 확인된 서비스만 "
        "`status: zero`로 기록되며 관측 범위에 포함됩니다. "
        "`coverage.complete=true`는 선언한 범위 안의 수집 완료를 뜻하며 전체 지역·기간을 보장하지 않습니다.",
        *(
            [
                "",
                "정확한 지역·월·서비스 조합은 루트와 `coverage_shards`의 `selected_partitions`에서 "
                "`lawd_code`, `deal_ymd`, `service_id`로 찾습니다. 선택 항목의 `status`와 `rows`를 확인하세요. "
                "`coverage.not_collected`는 선언 범위 안의 미수집 조합을 나타냅니다.",
            ]
            if edition == 2
            else []
        ),
        "",
        "## 거래 관측의 갱신 방식" if edition == 2 else "## 갱신 방식",
        "",
        "지역·계약월·서비스별로 관측 하나를 선택합니다. 새 배치에서 완전하게 수집한 매매·전월세 쌍은 "
        "새 관측으로 바꾸고, 갱신하지 않은 파티션은 이전 릴리스에서 이어받습니다. "
        "새 관측으로 대체되어 더 이상 선택되지 않은 이전 파일은 "
        + ("해당 구성에 " if subsets else "기본 뷰에 ")
        + "포함되지 않지만, 이어받은 파티션의 이전 릴리스 파일은 포함됩니다.",
        "",
        *market_cadence_lines(edition=edition),
        "`fetched_at`은 파티션별 수집시각입니다. 같은 계약월 안에서도 지역·서비스별로 다를 수 있으며, "
        "계약일이나 제공기관의 공표시각이 아닙니다. 최근 계약월은 신고·정정·취소가 뒤늦게 반영될 수 있는 잠정치입니다.",
        "",
        "## 주요 열·단위·결측 규칙",
        "",
        "| 열 | 매매 (`sale`) | 전월세 (`rent`) |",
        "| --- | --- | --- |",
        "| `transaction_type` | `sale` | `rent` |",
        "| `source_price` | 원천 매매 금액, 만원 단위 문자열(쉼표 포함 가능) | 해당 없음 (`NULL`) |",
        "| `price_krw` | 매매가, 원 단위 정수 | 해당 없음 (`NULL`) |",
        "| `deposit_krw`, `monthly_rent_krw` | 해당 없음 (`NULL`) | 보증금과 월세 각각 원 단위 정수. 합산하거나 환산하지 않음 |",
        "| `previous_deposit_krw`, `previous_monthly_rent_krw` | 해당 없음 (`NULL`) | 종전 보증금·월세, 제공 시 원 단위 정수 |",
        "| `contract_term`, `new_or_renewal` | 제공값이 없으면 `NULL` | 계약 기간·신규 또는 갱신 구분, 제공값이 없으면 `NULL` |",
        "| `area_m2`, `lawd_code`, `contract_date` | 전용면적(㎡, 소수), 시군구 코드(5자리 문자열), 계약일 | 매매와 동일 |",
        "| `address_original`, `building_name`, `floor`, `build_year` | 읍면동·지번, 단지명, 층, 건축연도(제공된 값) | 매매와 동일 |",
        "| `extra` | JSON 문자열. 건물 동(`aptDong`) 등 포함 가능 | JSON 문자열. 도로명(`roadnm`)·건물번호 본번/부번(`roadnmbonbun`, `roadnmbubun`) 등 포함 가능 |",
        "| `cancellation_status`, `cancellation_date` | 원천 해제 여부·해제일, 제공값이 없으면 `NULL` | 매매와 동일 |",
        "",
        "원천 미제공·공란 또는 해당하지 않는 값은 `NULL`입니다. `NULL`은 0이 아니며, "
        "제공된 0원과 구분합니다. 단, `extra`에 추가 필드가 없으면 `NULL`이 아니라 JSON 문자열 `{}`입니다.",
        "",
        "## 위치·취소·행 식별 주의",
        "",
        "- 주소는 `address_visibility=partial`이지만, 지번·단지명·층에 `extra`의 위치 정보가 "
        "더해질 수 있습니다. 익명성을 보장하는 자료가 아니며, 개별 물건 매칭을 확정할 수 없습니다.",
        ("- 선택한 구성에는 " if subsets else "- 기본 HF 뷰에는 ")
        + "해제(취소) 행이 포함됩니다. 런타임 검색은 기본적으로 제외하므로 "
        "집계할 때 `cancellation_status`와 `cancellation_date`를 확인하세요."
        + ((" " + MARKET_CANCELLATION_RULE) if edition == 2 else ""),
        "- `provider_record_id`에는 원천이 `aptSeq`를 제공한 경우에만 값이 있습니다. "
        "`fingerprint`와 `record_version_id`는 고유 행 키가 아니며 별개의 원천 행에서도 반복될 수 있습니다. "
        "이 값만으로 일괄 중복 제거하지 마세요.",
        "",
        "## 품질 근거와 재현성",
        "",
        f"- 릴리스 ID: `{snapshot['release_id']}`",
        f"- 런타임 코드 Git SHA: `{revision}` (HF 커밋 SHA와 별개)",
        "- 현행 검증 근거는 `manifests/release.json.quality`(릴리스 매니페스트의 `quality` 필드)입니다. "
        "매니페스트에는 선택 파일의 해시와 행 수도 기록합니다.",
        "- `quality/summary.json`이 남아 있다면 이전 단건 게시의 파일이며, 이 누적 릴리스의 현행 검증 근거가 아닙니다.",
        "",
        *market_integrity_lines(market_repo_id, V2_HASH_FIELDS, V2_WANT),
        *market_citation_lines(market_repo_id, title, snapshot["release_id"]),
        *market_related_lines(edition=edition),
        *MARKET_CONTACT,
    ]
    return "\n".join(lines)


def _freeze(settings, store, job, data, parent, resolved, parent_root, secrets, policy):
    if parent["schema_version"] == "kapa-runtime-release/3":
        from .releases.s_accumulation import freeze

        return freeze(
            settings, store, job, data, parent, resolved, parent_root, secrets, policy
        )
    parts = []
    for item in data["plan"]["items"]:
        completed = _completed(store, job, item["lawd_code"], item["deal_ymd"])
        p._require(len(completed) == 2, "incomplete_pair")
        parts.extend(v["partition"] for v in completed.values())
    parts.sort(
        key=lambda part: (part["lawd_code"], part["deal_ymd"], part["service_id"])
    )
    if not parts:
        store._connection.execute(
            "UPDATE collection_jobs SET state='empty' WHERE job_id=?", (job,)
        )
        return {"state": "empty", "pairs": 0}
    root = settings.data_root / "accumulation"
    total = sum(
        (root / f["path"]).stat().st_size for part in parts for f in part["files"]
    )
    p._require(len(parts) <= 120 and total <= MAX_BATCH_BYTES, "batch_cap_exceeded")
    sha = p._git_revision(settings)
    siblings, warnings = p.workspace_guard.capture(settings)
    terms = _terms(policy)
    p._require(
        policy.get("fixture_evidence", {}).get("passed") is True
        and policy["fixture_evidence"].get("github_revision") == sha,
        "build_evidence_required",
    )
    template = build_manifest(
        release_id=job,
        state="validated",
        files=[],
        created_at=str(data["plan"]["day"]) + "T00:00:00+09:00",
        parser_version=adapter.PARSER_VERSION,
        source_runs=sorted(v["run_id"] for v in parts),
        github_revisions={f"{GITHUB_ORG}/kapa_runtime": sha, **siblings},
        quality={
            "passed": True,
            "legal_verified": False,
            "fixture_revision": sha,
            "plan_digest": data["plan_digest"],
            "reference_digest": data["reference_digest"],
            "policy_digest": data["policy_digest"],
            "terms_evidence": terms,
        },
    )
    origins = {parent["release_id"]: parent}
    for part in resolved["selected_partitions"]:
        rid = part["producer_release_id"]
        if rid not in origins:
            origins[rid] = p._read_manifest(settings.manifests_dir / (rid + ".json"))

    # Keep original roots for hash-bound shard resolution across producer manifests.
    def load_origin(name):
        for rid in origins:
            path = settings.snapshots_dir / rid / relative_path(name)
            _safe_path(path)
            if path.exists():
                return read_metadata(path, as_bytes=True)
        raise p.PipelineError("origin_missing")

    removed = {
        event["evidence"].get("removed_path")
        for row in store.list_releases()
        for event in row["guard_evidence"]
        if event["evidence"].get("reason") == "retained_partition_removed"
    }
    shard_payloads = {}
    manifest = build_snapshot(
        store,
        template,
        parent,
        parts,
        active_path=settings.active_manifest,
        origins=origins,
        loader=load_origin,
        tombstones=removed,
        shard_payloads=shard_payloads,
        enabled=True,
    )
    # Freeze a manifest-aware default config; archive observations are never
    # included by a wildcard in the public dataset's default view.
    card_payload = _dataset_card(
        manifest,
        lambda name: shard_payloads.get(name) or load_origin(name),
        market_repo_id=public_market_repo_id(settings),
        edition=data.get("market_card_edition", 1),
    ).encode("utf-8")
    scan_secret_payload(card_payload, "README.md", secrets)
    manifest["files"].append(
        dict(path="README.md", sha256=hashlib.sha256(card_payload).hexdigest(), rows=0)
    )
    manifest["files"].sort(key=lambda f: f["path"])
    scan_secret_payload(
        json.dumps(manifest, default=str).encode(), "release.json", secrets
    )
    for name, payload in shard_payloads.items():
        scan_secret_payload(payload, name, secrets)
    # Persist generated resume metadata, never the derived snapshot tree.
    frozen = settings.data_root / "accumulation" / "frozen" / job
    from .releases.activate import _atomic_write

    for name, payload in {"README.md": card_payload, **shard_payloads}.items():
        target = frozen / relative_path(name)
        _safe_path(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(target, payload)
    new_paths = {f["path"] for part in parts for f in part["files"]}
    destination = settings.snapshots_dir / job

    def load(name):
        if name == "README.md":
            return card_payload
        if name in shard_payloads:
            return shard_payloads[name]
        return _load(root if name in new_paths else parent_root, name)

    _safe_path(destination)
    if destination.exists():
        p._verify_local(destination, manifest)
    else:
        materialize(manifest, destination, load, enabled=True)
    from .releases.activate import _atomic_write

    manifest_path = settings.manifests_dir / (job + ".json")
    _safe_path(manifest_path)
    _atomic_write(manifest_path, dumps_manifest(manifest).encode("utf-8"))
    data["snapshot_digest"] = manifest_digest(manifest)
    store._connection.execute(
        "UPDATE collection_jobs SET state='built',data=? WHERE job_id=?",
        (_dump(data), job),
    )
    return {"state": "validated", "pairs": len(parts) // 2, "bytes": total}
