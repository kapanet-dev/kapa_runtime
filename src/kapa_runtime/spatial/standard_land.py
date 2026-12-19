# SPDX-License-Identifier: AGPL-3.0-only
"""Standard-land ledger normalization, strict PNU join, coverage and QA rules.

Ported without behaviour change from the reviewed P1 pilot tool (independent
review APPROVE, 2026-12-09). Geometry is supplied by a caller-provided
``place`` function, so this module needs no geometry or projection package.
It performs no network access and writes only to an explicit output directory.
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
import re
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

COLUMNS = (
    ("일련번호", "serial_number", "string"),
    ("토지대장번호(PNU)", "pnu", "string"),
    ("시군구", "sigungu_code", "string"),
    ("읍면동리", "eupmyeondongri_code", "string"),
    ("지번구분", "lot_type_code", "string"),
    ("본번지", "main_lot_number", "string"),
    ("부번지", "sub_lot_number", "string"),
    ("시도명", "sido_name", "string"),
    ("시군구명", "sigungu_name", "string"),
    ("소재지", "address", "string"),
    ("지목", "land_category", "string"),
    ("면적", "area_m2", "float64"),
    ("용도지역1", "zoning_1", "string"),
    ("용도지역2", "zoning_2", "string"),
    ("용도지구1", "district_1", "string"),
    ("계획시설저촉여부", "planning_facility_conflict", "string"),
    ("계획시설", "planning_facility", "string"),
    ("기타제한1", "other_restriction_1", "string"),
    ("농지구분", "farmland_type", "string"),
    ("경지정리", "land_consolidation", "string"),
    ("임야구분", "forest_type", "string"),
    ("이용상황", "land_use", "string"),
    ("주위환경", "surrounding_environment", "string"),
    ("주위환경_기타", "surrounding_environment_other", "string"),
    ("지세", "terrain", "string"),
    ("형상", "shape", "string"),
    ("방위", "aspect", "string"),
    ("도로거리", "road_distance", "string"),
    ("도로교통", "road_access", "string"),
    ("철도거리", "rail_distance", "string"),
    ("하수거리", "sewer_distance", "string"),
    ("전년지가", "previous_price_won_per_m2", "int64"),
    ("공시지가", "official_price_won_per_m2", "int64"),
    ("지리적위치1", "geographic_location_1", "string"),
    ("지리적위치2", "geographic_location_2", "string"),
    ("특수제한1", "special_restriction_1", "string"),
    ("특수제한2", "special_restriction_2", "string"),
    ("대규모_사업_방식", "large_project_method", "string"),
    ("대규모_사업_단계", "large_project_stage", "string"),
    ("도로구분", "road_type", "string"),
    ("위험시설접근성", "hazard_facility_accessibility", "string"),
    ("묘지소재불리여건", "cemetery_disadvantage", "string"),
    ("중복지정용도지역", "overlapping_zoning", "string"),
)

EXPECTED_HEADERS = [ko for ko, _, _ in COLUMNS]
ARROW_TYPES = {"string": pa.string(), "int64": pa.int64(), "float64": pa.float64()}
ATTRIBUTE_SCHEMA = pa.schema([(en, ARROW_TYPES[kind]) for _, en, kind in COLUMNS])
PNU = re.compile(r"[0-9]{19}")
DECIMAL = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?")
INTEGER = re.compile(r"[+-]?[0-9]+")
JOIN_FIELDS = ("A0", "A1", "A3", "A7", "A8", "A9", "A14", "A24")
UNKNOWN_FIELDS = ("A10", "A11", "A25", "A26", "A27", "A28")
QA_TARGETS = {
    "general_residential": 10,
    "mountain_lot": 5,
    "split_merge_candidate": 5,
    "concave_or_multipart": 5,
    "near_district_boundary": 5,
}
# Exact actual-use labels, not zoning and not mixed residential/commercial.
RESIDENTIAL = frozenset({"단독주택", "다가구", "다세대", "연립주택", "아파트"})
RESIDENTIAL_GROUPS = (
    "residential",
    "mixed_residential_commercial",
    "other_labeled",
    "unknown",
)
ROUND_TRIP_LIMIT_M = 0.01
CRS_CONTROL_LIMIT_M = 0.001
CRS_CONTROLS = ((127.0, 38.0), (126.95, 37.48))
# (hash kind, SHA-256): (label, source). The production file was fingerprinted
# by the orchestrator; until its normalized text is reviewed, only raw bytes
# with the supplied digest are approved. Never accept a hash from CLI input.
APPROVED_PRJ = {
    ("raw", "c9e055f0ba3e7d3844883a41ed9dbfc060fabc1fbf09bef13d7de34c0ef788cc"): (
        "VWorld D152 AL_D152_11_20260520.prj, Korea_2000_Korea_Central_Belt_2010",
        "VWorld dsId=17, Seoul release 2026-05-20; orchestrator-provided fingerprint",
    ),
}
BOUNDARY_LIMIT_M = 100.0
QA_FIELDS = [
    "stratum",
    "pnu",
    "lot_type_code",
    "land_use",
    "sub_lot_number",
    "geometry_type",
    "boundary_distance_m",
]
QUARANTINE_SCHEMA = pa.schema(
    [
        ("pnu", pa.string()),
        ("reason", pa.string()),
        ("ledger_rows", pa.int64()),
        ("shapefile_rows", pa.int64()),
    ]
)
GROUP_STAGES = (
    "ledger_scoped_rows",
    "shapefile_scoped_rows",
    "union_distinct_keys",
    "ledger_distinct_keys",
    "ledger_valid_unique_keys",
    "one_to_one_keys_before_validation",
    "validated_join_keys",
    "attributes",
    "points",
    "quarantine",
)
OUTPUTS = (
    "attributes.parquet",
    "standard_points_5179.parquet",
    "quarantine.parquet",
    "qa_sample.csv",
    "manifest.json",
)


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def ledger_rows(path, sigungu):
    scoped = defaultdict(list)
    with path.open(encoding="utf-8-sig", newline="") as f:
        rows = csv.reader(f, strict=True)
        if next(rows, None) != EXPECTED_HEADERS:
            raise ValueError(
                "Ledger headers differ from the exact expected 43-column schema"
            )
        for values in rows:
            if len(values) != len(COLUMNS):
                raise ValueError(f"Wrong ledger row width at CSV line {rows.line_num}")
            row = dict(zip(ATTRIBUTE_SCHEMA.names, values))
            key = row["pnu"]
            if key.startswith(sigungu) or row["sigungu_code"] == sigungu:
                scoped[key].append(row)
    return scoped


def normalized_prj_text(raw):
    text = raw.decode("utf-8-sig").replace("\r\n", "\n").replace("\r", "\n")
    return "\n".join(line.rstrip(" \t") for line in text.split("\n")).rstrip("\n")


def approve_prj(raw):
    """Return the normalized WKT text and raw SHA-256 of an allowlisted .prj."""
    text = normalized_prj_text(raw)
    raw_hash = hashlib.sha256(raw).hexdigest()
    normalized_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()
    matches = [
        key
        for key in (("raw", raw_hash), ("normalized", normalized_hash))
        if key in APPROVED_PRJ
    ]
    if len(matches) != 1:
        raise ValueError(
            f"Unapproved .prj (raw SHA-256: {raw_hash}; normalized SHA-256: {normalized_hash}). "
            "Review the original WKT and its provenance, then add one reviewed hash, "
            "label and source to APPROVED_PRJ in kapa_runtime/spatial/standard_land.py "
            "and provenance.json."
        )
    return text, raw_hash


def decimal(text, pattern=DECIMAL):
    text = text.strip()
    if not pattern.fullmatch(text):
        raise ValueError("Expected decimal text")
    return Decimal(text)


def normalize(row, dbf):
    """Return normalized attributes only when values are typed and exactly match."""
    try:
        price = decimal(row["official_price_won_per_m2"], INTEGER)
        area = decimal(row["area_m2"])
        area_float = float(area)
        if (
            price != decimal(dbf["A9"])
            or area != decimal(dbf["A14"])
            or not 0 <= price < 2**63
            or not math.isfinite(area_float)
            or area_float <= 0
        ):
            return None, "price_area_mismatch"
    except (ValueError, InvalidOperation, OverflowError):
        return None, "price_area_mismatch"
    prior = row["previous_price_won_per_m2"].strip()
    try:
        prior = int(decimal(prior, INTEGER)) if prior else None
        if prior is not None and not 0 <= prior < 2**63:
            raise ValueError("Prior price out of range")
    except (ValueError, InvalidOperation, OverflowError):
        return None, "invalid_attributes"
    return {
        **row,
        "official_price_won_per_m2": int(price),
        "area_m2": area_float,
        "previous_price_won_per_m2": prior,
    }, None


def ledger_pnu_mismatch(key, row):
    for field, digits, reason in (
        ("sigungu_code", key[:5], "sigungu_mismatch"),
        ("eupmyeondongri_code", key[5:10], "legal_dong_mismatch"),
        ("lot_type_code", key[10], "lot_type_mismatch"),
        ("main_lot_number", key[11:15], "main_lot_mismatch"),
        ("sub_lot_number", key[15:19], "sub_lot_mismatch"),
    ):
        if row[field] != digits:
            return reason
    return None


def dbf_pnu_mismatch(key, dbf):
    for field, digits, reason in (
        ("A24", key[:5], "sigungu_mismatch"),
        ("A1", key[:10], "legal_dong_mismatch"),
        ("A3", key[10], "lot_type_mismatch"),
    ):
        if dbf[field] != digits:
            return reason
    return None


def match_record(key, left, right, sigungu):
    """Check the join in precedence order; geometry is validated separately by the caller.

    ``left`` holds ledger rows and ``right`` holds ``(dbf_fields, shape)`` pairs for
    one PNU. Returns ``(attributes, None)`` or ``(None, reason)``.
    """
    if len(left) > 1 or len(right) > 1:
        return None, "duplicate"
    if not PNU.fullmatch(key):
        return None, "invalid_pnu"
    if not key.startswith(sigungu):
        return None, "sigungu_mismatch"
    if key[10] not in ("1", "2"):
        return None, "lot_type_mismatch"
    if left and (reason := ledger_pnu_mismatch(key, left[0])):
        return None, reason
    if right and (reason := dbf_pnu_mismatch(key, right[0][0])):
        return None, reason
    if not left or not right:
        return None, "missing"
    row = left[0]
    dbf = right[0][0]
    if dbf["A7"] != "2026" or dbf["A8"] not in ("01", "1"):
        return None, "year_mismatch"
    return normalize(row, dbf)


def qa_candidate(attr, facts):
    """Label eligible strata from geometry facts; selection assigns each PNU at most once.

    ``facts`` holds ``geometry_type``, ``multipart``, ``concave`` (shell only, a hole
    alone is not concavity) and ``boundary_distance_m`` (``None`` without a boundary).
    """
    pnu = attr["pnu"]
    multipart = facts["multipart"]
    sublot = attr["sub_lot_number"]
    is_sublot = bool(re.fullmatch(r"[0-9]+", sublot)) and any(c != "0" for c in sublot)
    concave = not multipart and facts["concave"]
    boundary_distance = facts["boundary_distance_m"]
    return {
        "pnu": pnu,
        "lot_type_code": attr["lot_type_code"],
        "land_use": attr["land_use"],
        "sub_lot_number": sublot,
        "geometry_type": facts["geometry_type"],
        "boundary_distance_m": boundary_distance,
        "eligible": {
            "general_residential": attr["lot_type_code"] == "1"
            and attr["land_use"] in RESIDENTIAL,
            "mountain_lot": attr["lot_type_code"] == "2",
            "split_merge_candidate": multipart or is_sublot,
            "concave_or_multipart": multipart or concave,
            "near_district_boundary": boundary_distance is not None
            and boundary_distance <= BOUNDARY_LIMIT_M,
        },
    }


def select_qa(candidates):
    buckets = {
        stratum: [row["pnu"] for row in candidates if row["eligible"][stratum]]
        for stratum in QA_TARGETS
    }
    by_pnu = {row["pnu"]: row for row in candidates}
    for stratum, keys in buckets.items():
        if stratum == "near_district_boundary":
            keys.sort(key=lambda k: (by_pnu[k]["boundary_distance_m"], k))
        else:
            keys.sort()

    # Expand quota slots by stratum. An augmenting path can move a previously
    # allocated row to an equivalent candidate, avoiding avoidable shortfalls.
    owners = {}

    def assign(slot, seen):
        for key in buckets[slot[0]]:
            if key not in seen and key not in owners:
                owners[key] = slot
                return True
        for key in buckets[slot[0]]:
            if key in seen:
                continue
            seen.add(key)
            if assign(owners[key], seen):
                owners[key] = slot
                return True
        return False

    for stratum, target in QA_TARGETS.items():
        for i in range(target):
            if not assign((stratum, i), set()):
                break
    counts = Counter(slot[0] for slot in owners.values())
    sample = []
    for stratum, keys in buckets.items():
        for key in keys:
            if key in owners and owners[key][0] == stratum:
                sample.append(
                    {"stratum": stratum, **{f: by_pnu[key][f] for f in QA_FIELDS[1:]}}
                )
    return (
        sample,
        {s: counts[s] for s in QA_TARGETS},
        {s: len(v) for s, v in buckets.items()},
    )


def write_parquet(path, rows, schema):
    pq.write_table(
        pa.Table.from_pylist(rows, schema=schema),
        path,
        compression="NONE",
        use_dictionary=False,
        version="2.6",
    )


def residential_group(row):
    label = row["land_use"]
    if label in RESIDENTIAL:
        return "residential"
    if label == "주상용":
        return "mixed_residential_commercial"
    return "other_labeled" if label.strip() else "unknown"


def new_group():
    return {
        "rows_by_stage": dict.fromkeys(GROUP_STAGES, 0),
        "quarantine_by_reason": Counter(),
    }


def new_groups():
    return {
        "legal_dong": {},
        "residential_group": {name: new_group() for name in RESIDENTIAL_GROUPS},
    }


def count_groups(groups, key, left, right, reason, joined, sigungu):
    in_district = bool(PNU.fullmatch(key) and key.startswith(sigungu))
    dong = Counter((row["eupmyeondongri_code"].strip() or "<unknown>") for row in left)
    residence = Counter(map(residential_group, left))
    if not left:
        dong[key[5:10] if in_district else "<unknown>"] = 0
        residence["unknown"] = 0
    for dimension, categories in (
        ("legal_dong", dong),
        ("residential_group", residence),
    ):
        for category, ledger_rows_in_group in categories.items():
            if category not in groups[dimension]:
                groups[dimension][category] = new_group()
            group = groups[dimension][category]
            stages = group["rows_by_stage"]
            stages["ledger_scoped_rows"] += ledger_rows_in_group
            stages["shapefile_scoped_rows"] += len(right)
            stages["union_distinct_keys"] += 1
            stages["ledger_distinct_keys"] += bool(ledger_rows_in_group)
            stages["ledger_valid_unique_keys"] += (
                in_district
                and len(left) == 1
                and key[10] in ("1", "2")
                and ledger_pnu_mismatch(key, left[0]) is None
            )
            stages["one_to_one_keys_before_validation"] += len(left) == len(right) == 1
            stages["validated_join_keys"] += joined
            stages["attributes"] += reason is None
            stages["points"] += reason is None
            stages["quarantine"] += reason is not None
            if reason is not None:
                group["quarantine_by_reason"][reason] += 1


def finish_groups(groups):
    for dimension in groups.values():
        for group in dimension.values():
            counts = group["rows_by_stage"]
            keys = counts["ledger_distinct_keys"]
            group["rates"] = {
                "validated_join_rate": counts["validated_join_keys"] / keys
                if keys
                else 0.0,
                "spatial_coverage_rate": counts["points"] / keys if keys else 0.0,
                "quarantine_rate": counts["quarantine"] / counts["union_distinct_keys"]
                if counts["union_distinct_keys"]
                else 0.0,
            }
    return groups


def join(ledger, spatial, sigungu, place):
    """Join scoped ledger and shapefile rows by exact PNU in sorted key order.

    ``place(key, dbf, shape)`` decodes geometry for a validated join and returns
    ``None`` (quarantined as ``invalid_geometry``) or ``(point_row, error_m, facts)``.
    It may raise to stop the run (for example on a round-trip error above the limit).
    """
    attrs, points, quarantine, candidates = [], [], [], []
    groups = new_groups()
    maxerr = 0.0
    for key in sorted(ledger.keys() | spatial.keys()):
        left, right = ledger.get(key, ()), spatial.get(key, ())
        attr, reason = match_record(key, left, right, sigungu)
        joined = reason is None
        if reason is None:
            placed = place(key, *right[0])
            if placed is None:
                reason = "invalid_geometry"
            else:
                point, err, facts = placed
        count_groups(groups, key, left, right, reason, joined, sigungu)
        if reason:
            quarantine.append(
                {
                    "pnu": key,
                    "reason": reason,
                    "ledger_rows": len(left),
                    "shapefile_rows": len(right),
                }
            )
            continue
        maxerr = max(maxerr, err)
        attrs.append(attr)
        points.append(point)
        candidates.append(qa_candidate(attr, facts))
    return attrs, points, quarantine, candidates, groups, maxerr


def point_schema(crs_json, has_points):
    """GeoParquet 1.1 point schema; ``crs_json`` is the PROJJSON of EPSG:5179."""
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"] if has_points else [],
                "crs": crs_json,
            }
        },
    }
    return pa.schema(
        [
            ("pnu", pa.string()),
            ("x", pa.float64()),
            ("y", pa.float64()),
            ("lon", pa.float64()),
            ("lat", pa.float64()),
            ("geometry", pa.binary()),
            *((name, pa.string()) for name in UNKNOWN_FIELDS),
        ],
        metadata={b"geo": json.dumps(geo, sort_keys=True).encode("utf-8")},
    )


def build_manifest(
    *,
    hashes,
    sigungu,
    ledger,
    spatial,
    attrs,
    points,
    quarantine,
    groups,
    maxerr,
    sample,
    counts,
    eligible,
    boundary_provided,
    tool_versions,
):
    return {
        "inputs_sha256": hashes,
        "sigungu": sigungu,
        "reference_period": "2026-01",
        "rows_by_stage": {
            "ledger_scoped_rows": sum(map(len, ledger.values())),
            "shapefile_scoped_rows": sum(map(len, spatial.values())),
            "union_distinct_keys": len(attrs) + len(quarantine),
            "one_to_one_keys_before_validation": sum(
                len(ledger[k]) == len(spatial[k]) == 1
                for k in ledger.keys() & spatial.keys()
            ),
            "attributes": len(attrs),
            "points": len(points),
            "quarantine": len(quarantine),
        },
        "quarantine_by_reason": dict(Counter(row["reason"] for row in quarantine)),
        "grouped_coverage": finish_groups(groups),
        "max_round_trip_error_m": maxerr if points else None,
        "round_trip_error_limit_m": ROUND_TRIP_LIMIT_M,
        "tool_versions": tool_versions,
        "qa_sample_count": len(sample),
        "qa_category_targets": QA_TARGETS,
        "qa_category_eligible": eligible,
        "qa_category_counts": counts,
        "qa_category_shortfalls": {s: n - counts[s] for s, n in QA_TARGETS.items()},
        "qa_district_boundary_status": "provided"
        if boundary_provided
        else "not_provided",
        "qa_district_boundary_max_distance_m": BOUNDARY_LIMIT_M,
        "qa_residential_land_use_labels": sorted(RESIDENTIAL),
    }


def write_outputs(out, *, attrs, points, points_schema, quarantine, sample, manifest):
    out.mkdir(parents=True, exist_ok=True)
    write_parquet(out / "attributes.parquet", attrs, ATTRIBUTE_SCHEMA)
    write_parquet(out / "standard_points_5179.parquet", points, points_schema)
    write_parquet(out / "quarantine.parquet", quarantine, QUARANTINE_SCHEMA)
    with (out / "qa_sample.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=QA_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(sample)
    with (out / "manifest.json").open("w", encoding="utf-8", newline="\n") as f:
        json.dump(
            manifest, f, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False
        )
        f.write("\n")


# --- Verification digests (runtime-side, independent of the geometry packages) ---

COORDINATE_QUANTA = {"x": 1000, "y": 1000, "lon": 10**8, "lat": 10**8}


def _canonical(value):
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def coordinate_digest(points):
    """SHA-256 of PNU-sorted points quantized to 1 mm (x/y) and 1e-8 degree (lon/lat).

    Quantization keeps the digest stable across platform floating-point libraries.
    """
    rows = []
    for row in sorted(points, key=lambda r: r["pnu"]):
        values = {name: row[name] for name in COORDINATE_QUANTA}
        if not all(isinstance(v, float) and math.isfinite(v) for v in values.values()):
            raise ValueError("Point coordinates must be finite floats")
        rows.append(
            [row["pnu"], *(round(values[n] * q) for n, q in COORDINATE_QUANTA.items())]
        )
    return hashlib.sha256(_canonical(rows)).hexdigest()


def coverage_digest(manifest):
    """SHA-256 of the environment-independent coverage, quarantine and QA fields."""
    keys = (
        "sigungu",
        "reference_period",
        "rows_by_stage",
        "quarantine_by_reason",
        "grouped_coverage",
        "qa_sample_count",
        "qa_category_targets",
        "qa_category_eligible",
        "qa_category_counts",
        "qa_category_shortfalls",
        "qa_district_boundary_status",
    )
    return hashlib.sha256(_canonical({k: manifest[k] for k in keys})).hexdigest()


def check_outputs(out):
    """Re-read the five local outputs and check internal consistency; return digests.

    This is a read-only verification for operator runs. It does not prove the
    source rights, the edition, or that coordinates may leave the local boundary.
    """
    missing = [name for name in OUTPUTS if not (out / name).is_file()]
    if missing:
        raise ValueError(f"Missing outputs: {missing}")
    manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    attributes = pq.read_table(out / "attributes.parquet")
    points = pq.read_table(out / "standard_points_5179.parquet")
    quarantine = pq.read_table(out / "quarantine.parquet")
    if attributes.schema != ATTRIBUTE_SCHEMA or quarantine.schema != QUARANTINE_SCHEMA:
        raise ValueError("Attribute or quarantine schema differs")
    geo = json.loads(points.schema.metadata[b"geo"])
    crs_id = geo["columns"]["geometry"]["crs"].get("id")
    if crs_id != {"authority": "EPSG", "code": 5179}:
        raise ValueError("Point CRS metadata is not EPSG:5179")
    stages = manifest["rows_by_stage"]
    point_rows = points.to_pylist()
    pnus = [row["pnu"] for row in point_rows]
    if (
        stages["attributes"] != attributes.num_rows
        or stages["points"] != len(point_rows)
        or stages["quarantine"] != quarantine.num_rows
        or sum(manifest["quarantine_by_reason"].values()) != quarantine.num_rows
        or stages["union_distinct_keys"] != len(point_rows) + quarantine.num_rows
        or pnus != attributes.column("pnu").to_pylist()
        or len(set(pnus)) != len(pnus)
        or set(pnus) & set(quarantine.column("pnu").to_pylist())
    ):
        raise ValueError("Output row counts or keys are inconsistent with the manifest")
    if not all(PNU.fullmatch(p) and p.startswith(manifest["sigungu"]) for p in pnus):
        raise ValueError(
            "Accepted point outside the declared district or with an invalid PNU"
        )
    error = manifest["max_round_trip_error_m"]
    if point_rows and not (
        isinstance(error, float)
        and 0 <= error <= manifest["round_trip_error_limit_m"] <= ROUND_TRIP_LIMIT_M
    ):
        raise ValueError("Round-trip error is missing or above the 1 cm limit")
    return {
        "coordinate_sha256": coordinate_digest(point_rows),
        "coverage_sha256": coverage_digest(manifest),
        "files_sha256": {name: digest(out / name) for name in OUTPUTS},
    }


def load_provenance():
    """Return the recorded sources, licences, editions, CRS and hashes (packaged JSON)."""
    return json.loads(
        (Path(__file__).with_name("provenance.json")).read_text(encoding="utf-8")
    )
