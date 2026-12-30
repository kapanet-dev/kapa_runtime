# SPDX-License-Identifier: AGPL-3.0-only
"""Versioned S physical layout and logical multiset proofs (ADR-0012).

No IO, authority, credentials or mutable refs are inferred here. Callers supply
ledger-authenticated observation envelopes and exact pinned payloads.
"""

from __future__ import annotations

import copy
from collections import Counter, defaultdict
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import json
import re
import struct

import pyarrow as pa
import pyarrow.parquet as pq

from .manifest import _json, _pairs, _constant, relative_path
from .manifest_v2 import (
    KEY,
    SERVICES,
    key,
    pair,
    require,
    identifier,
    digest,
    complete_pairs,
    ordered,
)
from ..dataset_card import (
    LICENSE_METADATA,
    LICENSE_SCOPE,
    MARKET_ATTRIBUTION,
    MARKET_CANCELLATION_RULE,
    MARKET_CONTACT,
    MARKET_USE_LIMITS,
    MOLIT_TERMS,
    S_HASH_FIELDS,
    S_WANT,
    UNOFFICIAL_EN,
    UNOFFICIAL_KO,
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
)
from ..storage.parquet import schema_for, decode_record

RELEASE = "kapa-runtime-release/3"
DATA = "kapa-runtime-data/3"
SELECTION = "kapa-runtime-selection/1"
MAX_ROOT = 16 * 1024 * 1024
MAX_SELECTION = 64 * 1024 * 1024
MAX_METADATA = 256 * 1024 * 1024
MAX_KEYS = 250_000
MAX_REFS = 16_384
MAX_CURRENT = 64 * 1024 * 1024
MAX_OPS = 80
MAX_BYTES = 400 * 1024 * 1024
MAX_ENVELOPES = 16 * 1024 * 1024
MAX_CURRENT_LOGICAL = 256 * 1024 * 1024
MAX_AUDIT_ENVELOPES = 256 * 1024 * 1024


class CapacityError(ValueError):
    """A measured candidate encoding limit, not an integrity failure."""


class PackCapacityError(CapacityError):
    """An otherwise compatible producer candidate exceeds a pack resource cap."""


SELECTION_SCHEMA = pa.schema(
    [
        pa.field("lawd_code", pa.string()),
        pa.field("deal_ymd", pa.string()),
        pa.field("service_id", pa.string()),
        pa.field("declared", pa.bool_()),
        pa.field("status", pa.string()),
        pa.field("envelope", pa.string()),
    ],
    metadata={b"schema_version": SELECTION.encode()},
)


def strict_json(payload):
    return json.loads(payload, object_pairs_hook=_pairs, parse_constant=_constant)


def canonical_row(row):
    """Typed, length-delimited complete row; independent of Parquet encoding."""
    result = bytearray(b"kapa-row/1\0")
    for field in schema_for(DATA):
        value = row[field.name]
        if value is None:
            encoded = b"N"
        elif pa.types.is_timestamp(field.type):
            require(
                isinstance(value, datetime) and value.utcoffset() is not None,
                "Invalid row timestamp",
            )
            delta = value.astimezone(timezone.utc) - datetime(
                1970, 1, 1, tzinfo=timezone.utc
            )
            encoded = (
                b"T"
                + str(
                    (delta.days * 86400 + delta.seconds) * 1_000_000
                    + delta.microseconds
                ).encode()
            )
        elif pa.types.is_date(field.type):
            require(type(value) is date, "Invalid row date")
            encoded = b"D" + value.isoformat().encode()
        elif pa.types.is_decimal(field.type):
            require(
                isinstance(value, Decimal) and value.is_finite(), "Invalid row decimal"
            )
            encoded = b"Q" + format(value, ".4f").encode()
        elif pa.types.is_integer(field.type):
            require(type(value) is int, "Invalid row integer")
            encoded = b"I" + str(value).encode()
        else:
            require(isinstance(value, str), "Invalid row string")
            if field.name == "extra":
                value = _json(strict_json(value))
            encoded = b"S" + value.encode("utf-8")
        result.extend(struct.pack(">Q", len(encoded)))
        result.extend(encoded)
    return bytes(result)


def row_digest(envelope, rows):
    ordered_rows = sorted(canonical_row(row) for row in rows)
    domain = _json(
        ["kapa-observation-rows/1", DATA, list(key(envelope)), len(ordered_rows)]
    ).encode()
    h = hashlib.sha256(struct.pack(">Q", len(domain)) + domain)
    for raw in ordered_rows:
        h.update(struct.pack(">Q", len(raw)))
        h.update(raw)
    return h.hexdigest()


def view_digest(parts):
    return hashlib.sha256(
        _json(
            [
                "kapa-current/1",
                [
                    [list(key(p)), p["observation_id"], p["rows"], p["logical_digest"]]
                    for p in sorted(parts, key=key)
                ],
            ]
        ).encode()
    ).hexdigest()


def physical_schema(name, schema):
    """Pack envelopes are bounded schema metadata, not extra transaction columns."""
    if name.startswith("manifests/selection/"):
        return schema.equals(SELECTION_SCHEMA, check_metadata=True)
    if name.startswith("data/releases/"):
        md = schema.metadata or {}
        return (
            set(md) == {b"schema_version", b"kapa_observations"}
            and len(md[b"kapa_observations"]) <= MAX_ENVELOPES
            and schema.remove_metadata().equals(schema_for(DATA).remove_metadata())
            and md[b"schema_version"] == DATA.encode()
        )
    return schema.equals(schema_for(DATA), check_metadata=True)


def _rows(payload, name):
    from ..storage.parquet_limits import check_expansion

    require(
        isinstance(payload, bytes) and len(payload) <= 256 * 1024 * 1024,
        "S file size limit",
    )
    reader = pq.ParquetFile(pa.BufferReader(payload))
    require(physical_schema(name, reader.schema_arrow), "S schema mismatch")
    check_expansion(reader.metadata)
    result = []
    decoded_bytes = 0
    selection = name.startswith("manifests/selection/")
    for batch in reader.iter_batches(batch_size=128, use_threads=False):
        # Avoid an optional Windows tzdata dependency in Arrow's UTC decoder.
        for f in batch.schema:
            if pa.types.is_timestamp(f.type):
                i = batch.schema.get_field_index(f.name)
                batch = batch.set_column(
                    i, f.name, batch.column(i).cast(pa.timestamp("us"))
                )
        for row in batch.to_pylist():
            for f in reader.schema_arrow:
                if pa.types.is_timestamp(f.type) and row[f.name] is not None:
                    row[f.name] = row[f.name].replace(tzinfo=timezone.utc)
            decoded_bytes += (
                len(_json(row).encode()) if selection else len(canonical_row(row))
            )
            require(
                decoded_bytes <= (MAX_SELECTION if selection else MAX_CURRENT_LOGICAL),
                "S decoded payload limit",
            )
            result.append(row)
    return reader, result


def _validate_row(row, p):
    require(
        all(
            row[n] == p[n]
            for n in (
                "service_id",
                "deal_ymd",
                "observation_id",
                "producer_release_id",
                "evidence_digest",
            )
        ),
        "S provenance mismatch",
    )
    require(
        row["fetched_at"]
        == datetime.fromisoformat(p["fetched_at"]).astimezone(timezone.utc),
        "S observation time mismatch",
    )
    require(
        row["lawd_code"] == p["lawd_code"]
        and row["asset_type"] == "apartment"
        and row["transaction_type"] == p["service_id"].removeprefix("molit-apartment-"),
        "S key mismatch",
    )
    require(
        row["contract_date"] is None
        or row["contract_date"].strftime("%Y%m") == p["deal_ymd"],
        "S requested month mismatch",
    )
    decode_record({n: row[n] for n in schema_for("kapa-runtime-data/2").names})


def _envelope(p):
    require(isinstance(p, dict), "Invalid S observation")
    fields = KEY | {
        "producer_release_id",
        "origin_digest",
        "observation_id",
        "run_id",
        "fetched_at",
        "status",
        "rows",
        "parser_version",
        "schema",
        "previous_observation",
        "evidence_digest",
        "source_schema",
        "source_files",
        "logical_digest",
        "pack_path",
    }
    require(set(p) == fields, "Invalid S envelope fields")
    key(p)
    for n in ("producer_release_id", "observation_id", "run_id"):
        identifier(p[n])
    require(
        p["schema"] == DATA and p["source_schema"] in ("kapa-runtime-data/2", DATA),
        "S schema mismatch",
    )
    require(
        isinstance(p["parser_version"], str) and 0 < len(p["parser_version"]) <= 256,
        "Invalid S parser",
    )
    require(
        type(p["rows"]) is int
        and p["rows"] >= 0
        and p["status"] in ("zero", "success")
        and (p["rows"] == 0) == (p["status"] == "zero"),
        "Invalid S status",
    )
    for n in ("evidence_digest", "logical_digest"):
        digest(p[n])
    if p["origin_digest"] is not None:
        digest(p["origin_digest"])
    require(
        datetime.fromisoformat(p["fetched_at"]).utcoffset() is not None,
        "Invalid fetched_at",
    )
    require(
        re.fullmatch(
            r"data/releases/[0-9]{4}/"
            + re.escape(p["producer_release_id"])
            + r"\.parquet",
            relative_path(p["pack_path"]),
        ),
        "Invalid producer pack",
    )
    require(len(_json(p).encode()) <= MAX_ENVELOPES, "Envelope limit")
    prev = p["previous_observation"]
    if prev is not None:
        require(
            set(prev) == {"observation_id", "producer_release_id", "digest"},
            "Invalid previous observation",
        )
        identifier(prev["observation_id"])
        identifier(prev["producer_release_id"])
        digest(prev["digest"])
        require(
            prev["observation_id"] != p["observation_id"], "Self observation reference"
        )
    from .manifest_v2 import files

    files(p["source_files"])
    require(
        bool(p["source_files"])
        and sum(f["rows"] for f in p["source_files"]) == p["rows"],
        "Source observation inventory mismatch",
    )


def _entry(payload, name, rows):
    return dict(
        path=name,
        sha256=hashlib.sha256(payload).hexdigest(),
        rows=rows,
        size=len(payload),
    )


def _write(rows, *, envelopes=None, selection=False):
    schema = SELECTION_SCHEMA if selection else schema_for(DATA)
    if envelopes is not None:
        body = _json(envelopes).encode()
        require(len(body) <= MAX_ENVELOPES, "Pack envelope limit")
        schema = schema.with_metadata({**schema.metadata, b"kapa_observations": body})
    sink = pa.BufferOutputStream()
    with pq.ParquetWriter(
        sink,
        schema,
        compression="zstd",
        compression_level=3,
        version="2.6",
        use_dictionary=False,
        data_page_version="1.0",
        data_page_size=1024 * 1024,
        write_batch_size=1024,
        write_statistics=True,
        write_page_index=False,
        write_page_checksum=False,
        use_content_defined_chunking=False,
        store_schema=True,
        store_decimal_as_integer=False,
        use_byte_stream_split=False,
        use_deprecated_int96_timestamps=False,
    ) as writer:

        def emit(table):
            large = table.nbytes > 8 * 1024 * 1024 or any(
                c.nbytes > 4 * 1024 * 1024 for c in table.columns
            )
            if large and table.num_rows > 1:
                middle = table.num_rows // 2
                emit(table.slice(0, middle))
                emit(table.slice(middle))
            else:
                writer.write_table(table, row_group_size=max(1, table.num_rows))

        if selection:
            emit(pa.Table.from_pylist(rows, schema=schema))
        else:
            # Groups never cross a requested-month boundary. Large months split
            # deterministically before reaching decoded footer/column limits.
            for month in sorted({r["deal_ymd"] for r in rows}):
                group = [r for r in rows if r["deal_ymd"] == month]
                emit(pa.Table.from_pylist(group, schema=schema))
    return sink.getvalue().to_pybytes()


def _sort(row):
    return (
        row["deal_ymd"],
        row["lawd_code"],
        row["contract_date"] or date.max,
        row["fingerprint"],
        row["record_version_id"],
        canonical_row(row),
    )


def make_pack(producer, year, observations):
    """observations = [(original authenticated v2 envelope, normalized rows), ...]."""
    identifier(producer)
    name = f"data/releases/{year}/{producer}.parquet"
    parts, rows, seen = [], [], set()
    for p, values in observations:
        require(
            p["producer_release_id"] == producer and p["observation_id"] not in seen,
            "Pack producer conflict",
        )
        seen.add(p["observation_id"])
        enriched = []
        for row in values:
            row = dict(row)
            row.update(
                {
                    n: p[n]
                    for n in (
                        "service_id",
                        "deal_ymd",
                        "producer_release_id",
                        "evidence_digest",
                    )
                }
            )
            row["fetched_at"] = datetime.fromisoformat(p["fetched_at"]).astimezone(
                timezone.utc
            )
            enriched.append(row)
        envelope = {n: copy.deepcopy(v) for n, v in p.items() if n != "files"}
        envelope.update(
            schema=DATA,
            source_schema=p["schema"],
            source_files=p["files"],
            pack_path=name,
            logical_digest=row_digest(p, enriched),
        )
        # Self-origin cannot refer to its future root. Original inherited origins remain bound.
        _envelope(envelope)
        require(len(enriched) == p["rows"], "Pack observation count mismatch")
        for row in enriched:
            _validate_row(row, envelope)
        parts.append(envelope)
        rows.extend(enriched)
    parts.sort(key=lambda p: (key(p), p["observation_id"]))
    try:
        payload = _write(sorted(rows, key=_sort), envelopes=parts)
        _rows(
            payload, name
        )  # Enforce decoded/physical resource limits before admission.
    except ValueError as exc:
        if str(exc) in (
            "S file size limit",
            "S decoded payload limit",
            "Pack envelope limit",
            "Parquet decoded limits exceeded",
        ):
            raise PackCapacityError("Producer pack capacity exceeded") from None
        raise
    entry = _entry(payload, name, len(rows))
    entry.update(
        producer_release_id=producer,
        envelopes_digest=hashlib.sha256(_json(parts).encode()).hexdigest(),
    )
    return entry, payload, parts


def checked_pack_bytes(entry, source):
    if isinstance(source, bytes):
        payload = source
    else:
        from ..storage.s_stream import checked_source

        with checked_source(source, maximum=entry["size"]) as (stream, size):
            payload = stream.read(entry["size"] + 1)
    require(
        hashlib.sha256(payload).hexdigest() == entry["sha256"]
        and len(payload) == entry["size"],
        "Pack bytes mismatch",
    )
    return payload


def read_pack(entry, source):
    reader, rows = _rows(checked_pack_bytes(entry, source), entry["path"])
    raw = reader.schema_arrow.metadata[b"kapa_observations"]
    parts = strict_json(raw)
    require(
        isinstance(parts, list) and len(parts) <= MAX_KEYS, "Pack observation limit"
    )
    require(
        hashlib.sha256(_json(parts).encode()).hexdigest() == entry["envelopes_digest"],
        "Pack envelopes mismatch",
    )
    require(len(rows) == entry["rows"], "Pack row count mismatch")
    by_id = {}
    for p in parts:
        _envelope(p)
        oid = p["observation_id"]
        require(
            oid not in by_id
            and p["pack_path"] == entry["path"]
            and p["producer_release_id"] == entry["producer_release_id"],
            "Pack single producer required",
        )
        by_id[oid] = (p, [])
    for row in rows:
        require(row["observation_id"] in by_id, "Unbound pack row")
        p, values = by_id[row["observation_id"]]
        _validate_row(row, p)
        values.append(row)
    for p, values in by_id.values():
        require(
            len(values) == p["rows"] and row_digest(p, values) == p["logical_digest"],
            "Pack logical mismatch",
        )
    return by_id


def audit_pack(entry, source):
    from ..storage.s_stream import parquet_source, rows as iter_rows, DigestRows

    with parquet_source(source, entry["path"], entry) as reader:
        parts = strict_json(reader.schema_arrow.metadata[b"kapa_observations"])
        require(
            isinstance(parts, list) and len(parts) <= MAX_KEYS, "Pack observation limit"
        )
        require(
            hashlib.sha256(_json(parts).encode()).hexdigest()
            == entry["envelopes_digest"],
            "Pack envelopes mismatch",
        )
        indexed = {}
        for p in parts:
            _envelope(p)
            require(
                p["observation_id"] not in indexed
                and p["pack_path"] == entry["path"]
                and p["producer_release_id"] == entry["producer_release_id"],
                "Pack single producer required",
            )
            indexed[p["observation_id"]] = p
        with DigestRows() as proof:
            count = 0
            for row in iter_rows(reader):
                require(row["observation_id"] in indexed, "Unbound pack row")
                p = indexed[row["observation_id"]]
                _validate_row(row, p)
                proof.add(p["observation_id"], canonical_row(row))
                count += 1
            require(count == entry["rows"], "Pack row count mismatch")
            proof.verify(parts)
        return indexed


def tombstones(m):
    """Versioned metadata-only witnesses for removed predecessor/selection identities."""
    proof = m["quality"].get("layout_s_tombstones")
    if proof is None:
        return {}
    require(
        set(proof) == {"version", "observations"}
        and proof["version"] == "kapa-s-tombstones/1",
        "Invalid S tombstone proof",
    )
    values = proof["observations"]
    require(
        isinstance(values, list) and len(values) <= MAX_KEYS,
        "Invalid S tombstone proof",
    )
    result = {}
    for part in values:
        require(
            set(part) == KEY | {"observation_id", "producer_release_id"},
            "Invalid S tombstone proof",
        )
        key(part)
        oid = part["observation_id"]
        identifier(oid)
        identifier(part["producer_release_id"])
        require(
            oid not in result and oid in m["withdrawn_observations"],
            "Invalid S tombstone proof",
        )
        result[oid] = part
    require(list(result) == sorted(result), "Unordered S tombstone proof")
    return result


def rewrite_pack(ref, payload, withdrawn):
    """Remove only authorized identities; independently re-read every surviving digest."""
    before = read_pack(ref, payload)
    survivors = {oid: value for oid, value in before.items() if oid not in withdrawn}
    require(survivors.keys() != before.keys(), "Unaffected producer pack")
    parts = sorted(
        (part for part, _ in survivors.values()),
        key=lambda p: (key(p), p["observation_id"]),
    )
    rows = sorted((row for _, rows in survivors.values() for row in rows), key=_sort)
    body = _write(rows, envelopes=parts)
    updated = {
        **_entry(body, ref["path"], len(rows)),
        "producer_release_id": ref["producer_release_id"],
        "envelopes_digest": hashlib.sha256(_json(parts).encode()).hexdigest(),
    }
    after = audit_pack(updated, body)
    require(
        after == {oid: part for oid, (part, _) in survivors.items()},
        "Surviving pack proof changed",
    )
    return updated, body


def validate_root(m):
    require(len((_json(m) + "\n").encode()) <= MAX_ROOT, "S root limit")
    required = {
        "schema_version",
        "release_id",
        "state",
        "created_at",
        "source_runs",
        "github_revisions",
        "hugging_face_revisions",
        "parser_version",
        "data_schema_version",
        "files",
        "coverage",
        "quality",
        "unresolved_gaps",
        "legal_verified",
        "release_kind",
        "parent_snapshot",
        "batch_scope",
        "selection_files",
        "current_files",
        "release_packs",
        "current_digest",
        "routing",
        "withdrawn_observations",
    }
    require(
        set(m)
        == required | ({"staging_revision"} if "staging_revision" in m else set()),
        "Invalid S root fields",
    )
    require(
        m["data_schema_version"] == DATA
        and m["release_kind"] in ("batch", "migration"),
        "Invalid S version",
    )
    identifier(m["release_id"])
    require(set(m["parent_snapshot"]) == {"release_id", "digest"}, "Invalid S parent")
    identifier(m["parent_snapshot"]["release_id"])
    digest(m["parent_snapshot"]["digest"])
    require(m["parent_snapshot"]["release_id"] != m["release_id"], "Self parent")
    require(set(m["batch_scope"]) == {"declared_pairs"}, "Invalid S scope")
    ordered(
        m["batch_scope"]["declared_pairs"],
        pair,
        60 if m["release_kind"] == "batch" else MAX_KEYS,
    )
    digest(m["current_digest"])
    require(
        isinstance(m["withdrawn_observations"], list)
        and m["withdrawn_observations"] == sorted(set(m["withdrawn_observations"])),
        "Invalid tombstones",
    )
    for oid in m["withdrawn_observations"]:
        identifier(oid)
    if "layout_s_tombstones" in m["quality"]:
        tombstones(m)
    carried = m["quality"].get("layout_s_carried_selection")
    if carried is not None:
        require(
            "layout_s_withdrawal" in m["quality"]
            and isinstance(carried, dict)
            and set(carried) == {"version", "files"}
            and carried["version"] == "kapa-s-carried-selection/1"
            and isinstance(carried["files"], dict),
            "Invalid carried selection proof",
        )
        hashes = {r["path"]: r["sha256"] for r in m["selection_files"]}
        for name, proof in carried["files"].items():
            require(
                name in hashes
                and set(proof) == {"sha256", "producer"}
                and proof["sha256"] == hashes[name],
                "Invalid carried selection proof",
            )
            identifier(proof["producer"])
            digest(m["quality"].get("producer_bindings", {}).get(proof["producer"]))
    refs = m["selection_files"] + m["current_files"] + m["release_packs"]
    require(len(refs) <= MAX_REFS, "S reference limit")
    paths = []
    for role in ("selection_files", "current_files", "release_packs"):
        require(isinstance(m[role], list), "Invalid S references")
        role_paths = []
        for ref in m[role]:
            extra = (
                {"producer_release_id", "envelopes_digest"}
                if role == "release_packs"
                else set()
            )
            require(
                set(ref) == {"path", "sha256", "rows", "size"} | extra,
                "Invalid S file reference",
            )
            name = relative_path(ref["path"])
            digest(ref["sha256"])
            require(
                type(ref["rows"]) is int
                and 0 <= ref["rows"] <= MAX_KEYS * 100
                and type(ref["size"]) is int
                and 0
                <= ref["size"]
                <= (MAX_SELECTION if role == "selection_files" else 256 * 1024 * 1024),
                "Invalid S size/count",
            )
            if role == "selection_files":
                require(
                    re.fullmatch(r"manifests/selection/sido=[0-9]{2}\.parquet", name),
                    "Invalid selection path",
                )
            elif role == "current_files":
                require(ref["size"] <= MAX_CURRENT, "Current file size limit")
                require(
                    re.fullmatch(
                        r"data/current/(sale|rent)/sido=[0-9]{2}/year=[0-9]{4}(?:/bucket=[0-9a-f]{2,8})?\.parquet",
                        name,
                    ),
                    "Invalid current path",
                )
            else:
                identifier(ref["producer_release_id"])
                digest(ref["envelopes_digest"])
                require(
                    re.fullmatch(
                        r"data/releases/[0-9]{4}/"
                        + re.escape(ref["producer_release_id"])
                        + r"\.parquet",
                        name,
                    ),
                    "Invalid release path",
                )
            role_paths.append(name)
        require(
            role_paths == sorted(set(role_paths)), "Duplicate or unordered S references"
        )
        paths.extend(role_paths)
    require(
        len(paths) == len(set(paths))
        and not set(paths) & {f["path"] for f in m["files"]},
        "Conflicting S references",
    )
    require(
        len({r["producer_release_id"] for r in m["release_packs"]})
        == len(m["release_packs"]),
        "Duplicate pack producer",
    )
    require(
        all(
            not f["path"].startswith(("data/", "manifests/selection/"))
            for f in m["files"]
        ),
        "S controls only",
    )
    require(
        m["coverage"]
        == {"scope": "selection-index", "complete": m["coverage"].get("complete")}
        and type(m["coverage"]["complete"]) is bool,
        "Invalid S coverage",
    )
    require(isinstance(m["routing"], dict), "Invalid routing")
    for base, leaves in m["routing"].items():
        require(
            re.fullmatch(r"data/current/(sale|rent)/sido=[0-9]{2}/year=[0-9]{4}", base),
            "Invalid routing base",
        )
        require(
            isinstance(leaves, list)
            and leaves == sorted(set(leaves))
            and 1 <= len(leaves) <= 256,
            "Invalid routing leaves",
        )
        # Version-1 routing uses persisted first-byte interval starts. All 256
        # hash values are covered, including buckets with no rows at publication.
        require(
            leaves[0] == "00"
            and all(
                isinstance(v, str) and re.fullmatch(r"[0-9a-f]{2}", v) for v in leaves
            ),
            "Invalid bucket intervals",
        )


def inventory(m, *, archive=True):
    refs = (
        m["selection_files"]
        + m["current_files"]
        + (m["release_packs"] if archive else [])
    )
    return sorted(
        m["files"] + [{n: r[n] for n in ("path", "sha256", "rows")} for r in refs],
        key=lambda r: r["path"],
    )


def resolve(m, loader):
    """Resolve bounded, explicit selection only; never read the release archive."""
    from .manifest import validate_manifest

    m = validate_manifest(m)
    parts, domain = [], []
    stored_total = decoded_total = len(_json(m).encode())
    packs = {r["path"]: r for r in m["release_packs"]}
    seen_obs, seen_keys = set(), set()
    for ref in m["selection_files"]:
        payload = loader(ref["path"])
        if not isinstance(payload, bytes):
            from ..storage.s_stream import checked_source

            with checked_source(payload, maximum=MAX_SELECTION) as (stream, size):
                payload = stream.read(size + 1)
        require(
            isinstance(payload, bytes)
            and len(payload) == ref["size"]
            and len(payload) <= MAX_SELECTION
            and hashlib.sha256(payload).hexdigest() == ref["sha256"],
            "Selection bytes mismatch",
        )
        reader, values = _rows(payload, ref["path"])
        require(len(values) == ref["rows"], "Selection count mismatch")
        decoded = 0
        for value in values:
            decoded += len(_json(value).encode())
            k = key(value)
            require(
                k not in seen_keys
                and ref["path"] == f"manifests/selection/sido={k[0][:2]}.parquet",
                "Selection key conflict",
            )
            seen_keys.add(k)
            require(len(seen_keys) <= MAX_KEYS, "S key budget")
            require(type(value["declared"]) is bool, "Invalid declared membership")
            if value["declared"]:
                domain.append({n: value[n] for n in KEY})
            if value["status"] == "not_collected":
                require(
                    value["declared"] and value["envelope"] is None,
                    "Forged gap observation",
                )
                continue
            p = strict_json(value["envelope"])
            _envelope(p)
            require(
                key(p) == k
                and p["status"] == value["status"]
                and p["observation_id"] not in seen_obs
                and p["observation_id"] not in m["withdrawn_observations"],
                "Selection observation mismatch",
            )
            seen_obs.add(p["observation_id"])
            require(
                p["pack_path"] in packs
                and packs[p["pack_path"]]["producer_release_id"]
                == p["producer_release_id"],
                "Missing producer pack",
            )
            if (
                p["origin_digest"] is None
                and p["producer_release_id"] != m["release_id"]
            ):
                origins = (
                    m["quality"].get("layout_s_carried_selection", {}).get("files", {})
                )
                inherited = origins.get(ref["path"])
                require(
                    inherited is not None
                    and inherited["sha256"] == ref["sha256"]
                    and inherited["producer"] == p["producer_release_id"],
                    "Origin binding mismatch",
                )
                p["origin_digest"] = (
                    m["quality"].get("producer_bindings", {}).get(inherited["producer"])
                )
                digest(p["origin_digest"])
            require(
                (p["origin_digest"] is None)
                == (p["producer_release_id"] == m["release_id"]),
                "Origin binding mismatch",
            )
            if p["origin_digest"] is not None:
                require(
                    p["origin_digest"]
                    == m["quality"]
                    .get("producer_bindings", {})
                    .get(p["producer_release_id"]),
                    "Producer digest mismatch",
                )
            parts.append(p)
        require(decoded <= MAX_SELECTION, "Selection decoded limit")
        stored_total += len(payload)
        decoded_total += decoded
        require(
            stored_total <= MAX_METADATA and decoded_total <= MAX_METADATA,
            "S metadata budget",
        )
    parts.sort(key=key)
    domain.sort(key=key)
    witnesses = tombstones(m)
    selected_keys = {key(p) for p in parts}
    witnessed_keys = {key(p) for p in witnesses.values()}
    for code, month, service in selected_keys:
        require(
            all(
                (code, month, v) in selected_keys or (code, month, v) in witnessed_keys
                for v in SERVICES
            ),
            "Incomplete S selected pair without withdrawal witness",
        )
    complete_pairs({key(p) for p in domain})
    observed = [{n: p[n] for n in KEY} for p in parts]
    selected = {key(p) for p in parts}
    gaps = [p for p in domain if key(p) not in selected]
    require(
        m["coverage"]["complete"] == (not gaps)
        and view_digest(parts) == m["current_digest"],
        "S selection digest mismatch",
    )
    batch = {
        (*pair(p), s) for p in m["batch_scope"]["declared_pairs"] for s in SERVICES
    }
    require(
        batch <= selected and batch <= {key(p) for p in domain}, "Incomplete S batch"
    )
    return {
        **m,
        "selected_partitions": parts,
        "coverage_shards": [],
        "coverage": dict(
            declared=domain,
            observed=observed,
            zero=[{n: p[n] for n in KEY} for p in parts if not p["rows"]],
            not_collected=gaps,
            complete=not gaps,
        ),
    }


def _base(row):
    return f"data/current/{row['transaction_type']}/sido={row['lawd_code'][:2]}/year={row['deal_ymd'][:4]}"


def _bucket(row):
    # Stable business identity routing, not mutable provenance or row ordering.
    return hashlib.sha256(
        (row["lawd_code"] + "\0" + row["fingerprint"]).encode()
    ).hexdigest()


def _current_oversize(payload, values):
    metadata = pq.read_metadata(pa.BufferReader(payload))
    return (
        len(payload) > MAX_CURRENT
        or metadata.num_rows > 2_000_000
        or sum(
            metadata.row_group(i).total_byte_size
            for i in range(metadata.num_row_groups)
        )
        > 256 * 1024 * 1024
        or sum(len(canonical_row(row)) for row in values) > MAX_CURRENT_LOGICAL
    )


def _route(row, leaves):
    value = _bucket(row)[:2]
    return max(leaf for leaf in leaves if leaf <= value)


def _check_candidate_file(body, name):
    try:
        _rows(body, name)
    except ValueError as exc:
        if str(exc) in (
            "S file size limit",
            "S decoded payload limit",
            "Parquet decoded limits exceeded",
        ):
            raise CapacityError(str(exc)) from None
        raise


def build(
    template,
    selected,
    declared,
    pack_refs,
    pack_payloads,
    *,
    routing=None,
    withdrawn=(),
    preserve=None,
):
    """Build projections from verified packs, spilling across current base groups."""
    from ..storage.s_stream import CurrentGroups

    with CurrentGroups() as groups:
        return _build(
            template,
            selected,
            declared,
            pack_refs,
            pack_payloads,
            routing,
            withdrawn,
            groups,
            preserve,
        )


def _build(
    template,
    selected,
    declared,
    pack_refs,
    pack_payloads,
    routing,
    withdrawn,
    groups,
    preserve,
):
    # Maintenance can carry exact parent projection files outside its rewrite scope.
    untouched_current, untouched_selection = preserve or ({}, {})
    selected = sorted(copy.deepcopy(selected), key=key)
    blocked = set(withdrawn)
    require(
        not blocked & {p["observation_id"] for p in selected},
        "Tombstone resurrection refused",
    )
    selected_ids = {p["observation_id"]: p for p in selected}
    require(len(selected_ids) == len(selected), "Duplicate selected observation")
    seen = set()
    found = set()
    for ref in pack_refs:
        values = read_pack(ref, pack_payloads[ref["path"]])
        require(not blocked & values.keys(), "Withdrawn observation in retained pack")
        require(not seen & values.keys(), "Observation has multiple producers")
        seen.update(values)
        for oid in selected_ids.keys() & values.keys():
            p = selected_ids[oid]
            expected, observation_rows = values[oid]
            # A published producer's self-origin is bound by the consuming root/ledger.
            require(
                {**expected, "origin_digest": p["origin_digest"]} == p,
                "Selected origin envelope mismatch",
            )
            found.add(oid)
            for row in observation_rows:
                if _base(row) not in untouched_current:
                    groups.add(_base(row), row)
        del values  # Do not retain historical transaction rows across packs.
    require(found == set(selected_ids), "Selected producer observation unavailable")
    refs, payloads = [], dict(pack_payloads)
    for ref, body in (
        entry for values in untouched_current.values() for entry in values
    ):
        refs.append(ref)
        payloads[ref["path"]] = body
    routing = copy.deepcopy(routing or {})
    for base, values in groups.items():
        values.sort(key=_sort)
        leaves = list(routing.get(base, []))
        if not leaves:
            body = _write(values)
            if not _current_oversize(body, values):
                name = base + ".parquet"
                _check_candidate_file(body, name)
                payloads[name] = body
                refs.append(_entry(body, name, len(values)))
                continue
            leaves = ["00", "80"]
        while True:
            buckets = defaultdict(list)
            for row in values:
                buckets[_route(row, leaves)].append(row)
            encoded = {leaf: _write(items) for leaf, items in buckets.items()}
            oversized = [
                leaf
                for leaf, body in encoded.items()
                if _current_oversize(body, buckets[leaf])
            ]
            if not oversized:
                break
            for leaf in oversized:
                index = leaves.index(leaf)
                start = int(leaf, 16)
                end = int(leaves[index + 1], 16) if index + 1 < len(leaves) else 256
                if end - start <= 1:
                    raise CapacityError("Current bucket limit exceeded")
                leaves.append(f"{(start + end) // 2:02x}")
                leaves.sort()
            require(len(leaves) <= 256, "Current bucket reference limit")
        routing[base] = leaves  # Never merge or remove empty interval starts.
        for leaf, body in sorted(encoded.items()):
            name = base + "/bucket=" + leaf + ".parquet"
            _check_candidate_file(body, name)
            payloads[name] = body
            refs.append(_entry(body, name, len(buckets[leaf])))
    domain = {key(p): {n: p[n] for n in KEY} for p in declared}
    selected_by_key = {key(p): p for p in selected}
    require(len(selected_by_key) == len(selected), "Duplicate selected K")
    selection = defaultdict(list)
    for k in sorted(set(domain) | set(selected_by_key)):
        p = selected_by_key.get(k)
        selection[k[0][:2]].append(
            dict(zip(("lawd_code", "deal_ymd", "service_id"), k))
            | dict(
                declared=k in domain,
                status=p["status"] if p else "not_collected",
                envelope=_json(p) if p else None,
            )
        )
    selection_refs = []
    for ref, body in untouched_selection.values():
        selection_refs.append(ref)
        payloads[ref["path"]] = body
    for sido, values in sorted(selection.items()):
        if sido in untouched_selection:
            continue
        name = f"manifests/selection/sido={sido}.parquet"
        payload = _write(values, selection=True)
        if (
            len(payload) > MAX_SELECTION
            or sum(len(_json(v).encode()) for v in values) > MAX_SELECTION
        ):
            raise CapacityError("Selection limit exceeded")
        payloads[name] = payload
        selection_refs.append(_entry(payload, name, len(values)))
    m = copy.deepcopy(template)
    for n in ("selected_partitions", "coverage_shards"):
        m.pop(n, None)
    m.update(
        schema_version=RELEASE,
        data_schema_version=DATA,
        selection_files=sorted(selection_refs, key=lambda r: r["path"]),
        current_files=sorted(refs, key=lambda r: r["path"]),
        release_packs=sorted(pack_refs, key=lambda r: r["path"]),
        routing=routing,
        withdrawn_observations=sorted(blocked),
        current_digest=view_digest(selected),
        coverage={
            "scope": "selection-index",
            "complete": set(domain) <= {key(p) for p in selected},
        },
    )
    from .manifest import ManifestError

    try:
        verify(m, payloads.__getitem__, archive=True)
    except ManifestError as exc:
        if str(exc) in {
            "S root limit",
            "S reference limit",
            "S key budget",
            "S metadata budget",
            "Archive envelope audit limit",
            "Selection decoded limit",
        }:
            raise CapacityError(str(exc)) from None
        raise
    return m, payloads


def current_base(part):
    return (
        f"data/current/{part['service_id'].removeprefix('molit-apartment-')}/"
        f"sido={part['lawd_code'][:2]}/year={part['deal_ymd'][:4]}"
    )


def current_closure(m, paths):
    """A bucketed observation needs all buckets of its service/sido/year."""
    known = {r["path"] for r in m["current_files"]}
    require(set(paths) <= known, "Unbound S verification path")
    bases = {n.split("/bucket=")[0].removesuffix(".parquet") for n in paths}
    return [
        r
        for r in m["current_files"]
        if r["path"].split("/bucket=")[0].removesuffix(".parquet") in bases
    ], bases


# In-call memo of successful logical verifications (publish-speedup g2). Only an
# active ``verification_memo()`` scope (one publication invocation) holds keys;
# nothing is persisted and failures are never remembered.
_LOGICAL_MEMO = ContextVar("kapa_layout_s_logical_memo", default=None)
_MEMO_FREE = ("state", "hugging_face_revisions", "staging_revision")


@contextmanager
def verification_memo():
    """Remember logical verification results for this invocation only."""
    if _LOGICAL_MEMO.get() is not None:
        yield
        return
    token = _LOGICAL_MEMO.set(set())
    try:
        yield
    finally:
        _LOGICAL_MEMO.reset(token)


def _logical_key(m, archive, current_paths):
    """Manifest content without revision/state fields, plus its inventory hash.

    Every byte the row-level proof reads is bound by SHA-256 and size in the
    manifest (selection, current and pack references), so a pass is a function
    of this key. Destination envelopes only add revisions, the published state
    and the ``manifests/release.json`` entry, none of which the proof reads.
    """
    stripped = {k: v for k, v in m.items() if k not in _MEMO_FREE}
    stripped["files"] = [f for f in m["files"] if f["path"] != "manifests/release.json"]
    files = sorted(
        (r["path"], r["sha256"], r.get("size"))
        for r in m["selection_files"] + m["current_files"] + m["release_packs"]
    )
    body = _json(
        [
            stripped,
            files,
            bool(archive),
            None if current_paths is None else sorted(current_paths),
        ]
    )
    return hashlib.sha256(body.encode()).hexdigest()


def verify(m, loader, *, archive=False, current_paths=None):
    """Stream exact current proofs; an explicit query closure never scans other files."""
    resolved = resolve(m, loader)
    memo = _LOGICAL_MEMO.get()
    key_ = _logical_key(m, archive, current_paths) if memo is not None else None
    if key_ is not None and key_ in memo:
        return resolved  # Same bound content already passed in this invocation.
    from . import metrics

    metrics.logical_verification()
    _verify_rows(m, loader, resolved, archive=archive, current_paths=current_paths)
    if key_ is not None:
        memo.add(key_)
    return resolved


def _verify_rows(m, loader, resolved, *, archive, current_paths):
    from ..storage.s_stream import parquet_source, rows as iter_rows, DigestRows

    parts = resolved["selected_partitions"]
    refs = m["current_files"]
    if current_paths is not None:
        require(not archive, "Partial archive verification forbidden")
        refs, bases = current_closure(m, current_paths)
        parts = [p for p in parts if current_base(p) in bases]
    indexed = {p["observation_id"]: p for p in parts}
    if not refs and not archive:
        for part in parts:
            require(
                part["rows"] == 0 and row_digest(part, []) == part["logical_digest"],
                "Current logical digest mismatch",
            )
        return
    with DigestRows() as proof:
        for ref in refs:
            with parquet_source(loader(ref["path"]), ref["path"], ref) as reader:
                count = 0
                previous = None
                # Footer extrema prove each row group is month-aligned without
                # allocating the complete month column; decoded rows check values.
                months = []
                index = reader.schema_arrow.get_field_index("deal_ymd")
                for i in range(reader.num_row_groups):
                    column = reader.metadata.row_group(i).column(index)
                    stats = column.statistics
                    require(
                        stats is not None
                        and stats.has_min_max
                        and stats.min == stats.max
                        and stats.null_count == 0,
                        "Monthly row group required",
                    )
                    months.append(stats.min)
                require(months == sorted(months), "Month-aligned row groups required")
                logical_bytes = 0
                for group, month in enumerate(months):
                    for row in iter_rows(reader, row_groups=[group]):
                        count += 1
                        require(row["deal_ymd"] == month, "Monthly row group required")
                        order = _sort(row)
                        require(
                            previous is None or previous <= order,
                            "Current sort mismatch",
                        )
                        previous = order
                        require(
                            row["observation_id"] in indexed,
                            "Extra current observation",
                        )
                        p = indexed[row["observation_id"]]
                        _validate_row(row, p)
                        base = _base(row)
                        expected = base + ".parquet"
                        if base in m["routing"]:
                            expected = (
                                base
                                + "/bucket="
                                + _route(row, m["routing"][base])
                                + ".parquet"
                            )
                        require(ref["path"] == expected, "Current placement mismatch")
                        raw = canonical_row(row)
                        logical_bytes += len(raw)
                        require(
                            logical_bytes <= MAX_CURRENT_LOGICAL,
                            "S per-file decoded payload limit",
                        )
                        proof.add(p["observation_id"], raw)
                require(count == ref["rows"], "Current row count mismatch")
        proof.verify(parts)
    if archive:
        original = {}
        envelope_bytes = 0
        for ref in m["release_packs"]:
            values = audit_pack(ref, loader(ref["path"]))
            require(
                not original.keys() & values.keys(),
                "Observation has multiple producers",
            )
            require(
                not set(values) & set(m["withdrawn_observations"]),
                "Tombstone resurrection refused",
            )
            envelope_bytes += sum(len(_json(p).encode()) for p in values.values())
            require(
                envelope_bytes <= MAX_AUDIT_ENVELOPES, "Archive envelope audit limit"
            )
            original.update(values)
            del values
        for p in parts:
            require(
                p["observation_id"] in original
                and {
                    **original[p["observation_id"]],
                    "origin_digest": p["origin_digest"],
                }
                == p,
                "Current/producer mismatch",
            )
        # Validate each edge and cycle once, not once per descendant in a long chain.
        done = set()
        witnesses = tombstones(m)
        for oid, p in original.items():
            chain = set()
            current = p
            while current["observation_id"] not in done:
                cid = current["observation_id"]
                require(cid not in chain, "Previous observation cycle")
                chain.add(cid)
                prev = current["previous_observation"]
                if prev is None:
                    break
                require(
                    prev["digest"]
                    == m["quality"]
                    .get("producer_bindings", {})
                    .get(prev["producer_release_id"]),
                    "Previous publication digest mismatch",
                )
                oid = prev["observation_id"]
                predecessor = original.get(oid) or witnesses.get(oid)
                require(predecessor is not None, "Previous observation unavailable")
                require(
                    key(predecessor) == key(current)
                    and predecessor["producer_release_id"]
                    == prev["producer_release_id"],
                    "Previous observation origin mismatch",
                )
                if oid in witnesses:
                    break  # The withdrawn predecessor is metadata-only, never a retained row source.
                current = predecessor
            done.update(chain)


def _card_date(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        try:
            return date.fromisoformat(value).isoformat()
        except ValueError:
            pass
    return None


def _check_card_current_files(snapshot):
    """Check placement and counts using metadata only. Row proofs stay in verify()."""
    expected = Counter()
    for part in snapshot["selected_partitions"]:
        expected[current_base(part)] += part["rows"]
    actual = Counter()
    for ref in snapshot["current_files"]:
        base, _, bucket = ref["path"].removesuffix(".parquet").partition("/bucket=")
        leaves = snapshot["routing"].get(base)
        require(
            ref["rows"] > 0 and (bucket in leaves if leaves else not bucket),
            "Market subset current routing mismatch",
        )
        actual[base] += ref["rows"]
    require(actual == expected, "Market subset current row mismatch")


def card(m, loader, *, market_repo_id=None, edition=1):
    """Render the S card from validated selection metadata, without opening data files."""
    from ..accumulation import lawd_reference
    from ..registry import ServiceRegistry
    from .workspace import _pinned_revision

    subsets = edition == 4
    guide = edition in (3, 4)
    link_edition = edition
    if guide:
        edition = 2  # Preserve the previous layout and selection rules.
    snapshot = resolve(m, loader)
    parts = snapshot["selected_partitions"]
    sale, rent = "molit-apartment-sale", "molit-apartment-rent"
    labels = {sale: "매매", rent: "전월세"}
    rows = Counter()
    months = defaultdict(lambda: defaultdict(set))
    for part in parts:
        service = part["service_id"]
        rows[service] += part["rows"]
        months[part["deal_ymd"]][part["lawd_code"]].add(service)
    if subsets:
        _check_card_current_files(snapshot)
        configs, intro, loading = market_subsets(snapshot, rows, market_repo_id)
    else:
        paths = [ref["path"] for ref in snapshot["current_files"]]
        files = (
            [
                "  data_files:",
                "  - split: train",
                "    path:",
                *("    - " + json.dumps(path) for path in paths),
            ]
            if paths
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
    registry = ServiceRegistry.load()
    terms = quality.get("terms_evidence")
    for service, label in labels.items():
        dataset = registry.get(service).dataset_id
        source = (
            f"[{label} (카탈로그 {dataset})](https://www.data.go.kr/data/{dataset}/openapi.do)"
            if isinstance(dataset, str) and re.fullmatch(r"[0-9]+", dataset)
            else f"{label} (카탈로그 정보 미기록)"
        )
        # Free-text terms_basis stays in the manifest, even if it contains a date.
        evidence = terms.get(service) if isinstance(terms, dict) else None
        reviewed = (
            _card_date(evidence.get("reviewed_at"))
            if isinstance(evidence, dict)
            else None
        )
        lines.append(
            f"- {source} — " + (f"검토일: {reviewed}" if reviewed else "검토일 미기록")
        )
    migration_date = (
        _card_date(quality.get("layout_s_migration_date"))
        or _card_date(snapshot["created_at"][:10])
        or "미기록"
    )
    revision = (
        _pinned_revision(snapshot["github_revisions"], "kapa_runtime") or "미기록"
    )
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
            else [
                "선택된 관측이 모두 0건이면 거래 파일이 없으므로 아래 선택 인덱스에서 범위를 확인하세요.",
                "",
            ]
        ),
        "Parquet을 직접 읽을 때는 같은 HF 리비전의 [릴리스 매니페스트](manifests/release.json)에서 "
        "`current_files[].path`에 명시된 파일만 읽으세요. "
        + (
            "유형별 `data_files`는 해당 유형의 현재 파일만 포함합니다. "
            if subsets
            else "기본 `data_files`도 같은 현재 파일 목록을 씁니다. "
        )
        + "`data/**/*.parquet` 전체를 읽으면 `data/releases/`의 과거 관측까지 섞여 이중 집계될 수 있습니다.",
        "",
        "## 레이아웃 S 이전과 이전 버전 읽기",
        "",
        f"이전 날짜: {migration_date}. 매니페스트는 `{RELEASE}`, 데이터 스키마는 `{DATA}`입니다. "
        "런타임에서 읽으려면 최소한 레이아웃 S를 지원하는 `kapa_runtime`이 필요합니다.",
        "",
        "마지막 v2 트리는 `v2-final` 태그가 가리키는 커밋을 확인해 그 SHA를 `revision`에 지정하세요. "
        "현재 HEAD가 이전 v2 ACTIVE를 제공하지 않을 수 있으며, 태그나 이력의 영구 보존은 보장하지 않습니다. "
        "서비스 롤백에는 부모에 바인딩된 새 S 릴리스의 검증과 게시가 필요하며, 철회된 관측은 복원하지 않습니다.",
        "",
        "## 이 리비전의 수집 범위",
        "",
        f"선택된 행은 총 **{rows.total():,}행** "
        f"(매매 {rows[sale]:,}행, 전월세 {rows[rent]:,}행)입니다.",
        "",
        *(market_extent_lines(months, codes) if edition == 2 else []),
        f"| 요청 계약월 | 관측 {region_label} 수 | 매매·전월세 쌍이 모두 있는 {region_label} 수 |",
        "| --- | ---: | ---: |",
    ]
    for month, regions in sorted(months.items()):
        paired = sum(services == labels.keys() for services in regions.values())
        lines.append(
            f"| {month[:4]}-{month[4:]} | {len(regions):,} | {paired:,} / {len(regions):,} |"
        )
    lines += [
        "",
        "이전 연도도 일부 월·지역만 관측했을 수 있습니다. 빠진 지역·월은 0건이 아닙니다. "
        "정상 응답으로 0건이 확인된 서비스만 `status: zero`로 기록되며 관측 범위에 포함됩니다. "
        "`coverage.complete=true`는 선언한 범위 안의 수집 완료를 뜻하며 전체 지역·기간을 보장하지 않습니다.",
        "",
        "시도별 `manifests/selection/sido=NN.parquet`의 정확한 서비스·지역·요청월별 선택, "
        "0건, 미수집 상태와 출처는 릴리스 매니페스트의 `selection_files`에서 "
        + (
            "찾으세요. 시군구 코드 앞 두 자리의 인덱스를 읽고 `lawd_code`, `deal_ymd`, `service_id`가 모두 "
            "일치하는 행의 `status`를 확인합니다. 로컬에 같은 판을 설치했다면 런타임의 `get_data_coverage`에서도 "
            "확인할 수 있습니다."
            if edition == 2
            else "찾거나 런타임의 `get_data_coverage`로 확인하세요."
        ),
        "",
        "## 거래 관측의 갱신 방식" if edition == 2 else "## 갱신 방식",
        "",
        "지역·요청월·서비스별로 관측 하나를 선택합니다. 새 배치에서 완전하게 수집한 매매·전월세 쌍은 "
        "새 관측으로 바꾸고, 갱신하지 않은 파티션은 이전 릴리스에서 이어받습니다. "
        "`data/current/`는 이 선택으로 다시 구성합니다. `data/releases/YYYY/<release_id>.parquet`는 "
        "원본 생산 릴리스별 관측을 보존하는 불변 이력이며 현재 집계에 추가할 행이 아닙니다.",
        "",
        *market_cadence_lines(edition=edition),
        "공개 출처 정보에는 원래 관측 ID, 생산 릴리스 ID, 요청월(`deal_ymd`), 수집시각(`fetched_at`)과 "
        "근거의 다이제스트(`evidence_digest`)가 남습니다. `fetched_at`은 지역·서비스별로 다를 수 있으며 "
        "계약일이나 제공기관의 공표시각이 아닙니다. 최신성을 보장하지 않으며, 최근 계약월은 "
        "신고·정정·취소가 뒤늦게 반영될 수 있는 잠정치입니다.",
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
        + (
            (" " + MARKET_CANCELLATION_RULE)
            if edition == 2
            else " 이전 관측에 있던 행이 사라졌다는 사실만으로는 취소를 뜻하지 않습니다."
        ),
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
        "- 이전 단건 게시의 `quality/summary.json`은 레이아웃 S에서 퇴역했습니다.",
        "",
        *market_integrity_lines(market_repo_id, S_HASH_FIELDS, S_WANT),
        *market_citation_lines(market_repo_id, title, snapshot["release_id"]),
        *market_related_lines(edition=edition),
        *MARKET_CONTACT,
    ]
    return "\n".join(lines).encode("utf-8")
