# SPDX-License-Identifier: AGPL-3.0-only
"""Standard-land join, coverage and QA rules without geometry packages (synthetic only)."""

import ast
import csv
import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from kapa_runtime.registry import ServiceRegistry
from kapa_runtime.spatial import standard_land as core

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures/spatial"
EXPECTED = json.loads((FIXTURES / "expected.json").read_text(encoding="utf-8"))
SIGUNGU = "11620"
CRS_5179 = {
    "id": {"authority": "EPSG", "code": 5179},
    "name": "synthetic PROJJSON stand-in",
}


def canonical(value):
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode()


def fixture_spatial(sigungu=SIGUNGU):
    """Scope parcels exactly as the shapefile reader does (deleted rows skipped)."""
    scoped = {}
    for parcel in json.loads((FIXTURES / "parcels.json").read_text(encoding="utf-8"))[
        "parcels"
    ]:
        dbf = parcel["dbf"]
        if parcel["deleted"]:
            continue
        if dbf["A0"].startswith(sigungu) or dbf["A24"] == sigungu:
            scoped.setdefault(dbf["A0"], []).append((dict(dbf), parcel["rings"]))
    return scoped


def replay(run, tmp_path):
    expected = EXPECTED["runs"][run]
    recorded = {row["pnu"]: row for row in expected["points"]}
    error = expected["manifest"]["max_round_trip_error_m"]

    def place(key, dbf, rings):
        row = recorded.get(key)
        if row is None:
            return None
        point = {
            name: row[name]
            for name in ("pnu", "x", "y", "lon", "lat", *core.UNKNOWN_FIELDS)
        }
        point["geometry"] = bytes.fromhex(row["geometry"])
        return point, error, row["facts"]

    ledger = core.ledger_rows(FIXTURES / "ledger.csv", SIGUNGU)
    spatial = fixture_spatial()
    attrs, points, quarantine, candidates, groups, maxerr = core.join(
        ledger, spatial, SIGUNGU, place
    )
    sample, counts, eligible = core.select_qa(candidates)
    manifest = core.build_manifest(
        hashes={},
        sigungu=SIGUNGU,
        ledger=ledger,
        spatial=spatial,
        attrs=attrs,
        points=points,
        quarantine=quarantine,
        groups=groups,
        maxerr=maxerr,
        sample=sample,
        counts=counts,
        eligible=eligible,
        boundary_provided=run == "with_boundary",
        tool_versions={"fixture": "synthetic"},
    )
    out = tmp_path / run
    core.write_outputs(
        out,
        attrs=attrs,
        points=points,
        points_schema=core.point_schema(CRS_5179, bool(points)),
        quarantine=quarantine,
        sample=sample,
        manifest=manifest,
    )
    return expected, out, attrs, manifest


@pytest.mark.parametrize("run", ["with_boundary", "without_boundary"])
def test_fixture_replay_matches_original_tool(run, tmp_path):
    expected, out, attrs, manifest = replay(run, tmp_path)
    actual = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    for name in ("tool_versions", "inputs_sha256"):
        actual.pop(name)
    assert actual == expected["manifest"]
    assert (out / "qa_sample.csv").read_text(encoding="utf-8") == expected[
        "qa_sample_csv"
    ]
    assert (
        pq.read_table(out / "quarantine.parquet").to_pylist() == expected["quarantine"]
    )
    assert (
        hashlib.sha256(
            canonical(pq.read_table(out / "attributes.parquet").to_pylist())
        ).hexdigest()
        == expected["attributes_sha256"]
        == hashlib.sha256(canonical(attrs)).hexdigest()
    )
    checked = core.check_outputs(out)
    assert checked["coordinate_sha256"] == expected["coordinate_sha256"]
    assert (
        checked["coverage_sha256"]
        == expected["coverage_sha256"]
        == core.coverage_digest(manifest)
    )
    for name in ("ledger", "district_boundary_wkt"):
        if name in expected["inputs_sha256"]:
            path = FIXTURES / (
                "ledger.csv" if name == "ledger" else "boundary_5179.wkt"
            )
            assert core.digest(path) == expected["inputs_sha256"][name]


def test_fixture_covers_boundary_and_missing_data_cases():
    runs = EXPECTED["runs"]
    with_boundary, without = (
        runs["with_boundary"]["manifest"],
        runs["without_boundary"]["manifest"],
    )
    assert with_boundary["quarantine_by_reason"] == {
        "duplicate": 1,
        "invalid_attributes": 1,
        "invalid_geometry": 2,
        "lot_type_mismatch": 1,
        "missing": 3,
        "price_area_mismatch": 1,
        "year_mismatch": 1,
    }
    missing = {
        r["pnu"]: (r["ledger_rows"], r["shapefile_rows"])
        for r in runs["with_boundary"]["quarantine"]
        if r["reason"] == "missing"
    }
    assert sorted(missing.values()) == [
        (0, 1),
        (1, 0),
        (1, 0),
    ]  # no polygon, no ledger row, deleted DBF row
    assert with_boundary["qa_district_boundary_status"] == "provided"
    assert with_boundary["qa_category_counts"]["near_district_boundary"] == 3
    assert without["qa_district_boundary_status"] == "not_provided"
    assert without["qa_category_shortfalls"]["near_district_boundary"] == 5
    distances = [
        r["facts"]["boundary_distance_m"] for r in runs["with_boundary"]["points"]
    ]
    assert any(d <= core.BOUNDARY_LIMIT_M for d in distances) and any(
        d > core.BOUNDARY_LIMIT_M for d in distances
    )
    assert (
        runs["with_boundary"]["coordinate_sha256"]
        == runs["without_boundary"]["coordinate_sha256"]
    )
    assert (
        runs["with_boundary"]["coverage_sha256"]
        != runs["without_boundary"]["coverage_sha256"]
    )
    nulls = [r for r in runs["with_boundary"]["points"] if r["A25"] is None]
    assert len(nulls) == len(runs["with_boundary"]["points"])
    groups = with_boundary["grouped_coverage"]["residential_group"]
    assert set(groups) == set(core.RESIDENTIAL_GROUPS)
    assert groups["unknown"]["rows_by_stage"]["ledger_distinct_keys"] >= 1


def write_ledger(path, rows, headers=None):
    headers = core.EXPECTED_HEADERS if headers is None else headers
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)


def test_ledger_schema_is_exact(tmp_path):
    path = tmp_path / "ledger.csv"
    headers = core.EXPECTED_HEADERS
    for bad in (
        headers[:-1],
        [*headers[:-1], "unexpected"],
        headers[::-1],
        [*headers, headers[0]],
    ):
        write_ledger(path, [], bad)
        with pytest.raises(ValueError, match="exact expected 43-column schema"):
            core.ledger_rows(path, SIGUNGU)
    for width in (42, 44):
        write_ledger(path, [[""] * width])
        with pytest.raises(ValueError, match="row width"):
            core.ledger_rows(path, SIGUNGU)
    row = dict.fromkeys(headers, "")
    row.update({"토지대장번호(PNU)": "0123410100100010000", "시군구": "01234"})
    write_ledger(path, [[row[h] for h in headers]])
    assert list(core.ledger_rows(path, "01234")) == ["0123410100100010000"]
    assert core.ledger_rows(path, "11620") == {}


def ledger_row(key, **overrides):
    row = dict.fromkeys(core.ATTRIBUTE_SCHEMA.names, "")
    row.update(
        pnu=key,
        sigungu_code=key[:5],
        eupmyeondongri_code=key[5:10],
        lot_type_code=key[10],
        main_lot_number=key[11:15],
        sub_lot_number=key[15:19],
        area_m2="150.5",
        official_price_won_per_m2="2000000",
        previous_price_won_per_m2="1900000",
        land_use="단독주택",
    )
    row.update(overrides)
    return row


def dbf_row(key, **overrides):
    return {
        "A0": key,
        "A1": key[:10],
        "A3": key[10],
        "A7": "2026",
        "A8": "01",
        "A9": "2000000",
        "A14": "150.500",
        "A24": key[:5],
        **overrides,
    }


KEY = "1162010100100010000"


@pytest.mark.parametrize(
    ("left", "right", "reason"),
    [
        ([ledger_row(KEY)] * 2, [(dbf_row(KEY), None)], "duplicate"),
        ([ledger_row(KEY)], [(dbf_row(KEY), None)] * 2, "duplicate"),
        ([ledger_row(KEY + "0")], [], "invalid_pnu"),
        ([ledger_row("9999910100100010000")], [], "sigungu_mismatch"),
        ([ledger_row("1162010100300010000")], [], "lot_type_mismatch"),
        ([ledger_row(KEY, sigungu_code="99999")], [], "sigungu_mismatch"),
        ([ledger_row(KEY, eupmyeondongri_code="99999")], [], "legal_dong_mismatch"),
        ([ledger_row(KEY, lot_type_code="2")], [], "lot_type_mismatch"),
        ([ledger_row(KEY, main_lot_number="0002")], [], "main_lot_mismatch"),
        ([ledger_row(KEY, sub_lot_number="0007")], [], "sub_lot_mismatch"),
        ([], [(dbf_row(KEY, A24="99999"), None)], "sigungu_mismatch"),
        ([], [(dbf_row(KEY, A1="1162099999"), None)], "legal_dong_mismatch"),
        ([], [(dbf_row(KEY, A3="2"), None)], "lot_type_mismatch"),
        ([ledger_row(KEY)], [], "missing"),
        ([], [(dbf_row(KEY), None)], "missing"),
        ([ledger_row(KEY)], [(dbf_row(KEY, A7="2025"), None)], "year_mismatch"),
        ([ledger_row(KEY)], [(dbf_row(KEY, A8="02"), None)], "year_mismatch"),
        (
            [ledger_row(KEY)],
            [(dbf_row(KEY, A9="2000000.9"), None)],
            "price_area_mismatch",
        ),
        (
            [ledger_row(KEY)],
            [(dbf_row(KEY, A14="150.50000000000000000001"), None)],
            "price_area_mismatch",
        ),
        (
            [ledger_row(KEY, area_m2="0")],
            [(dbf_row(KEY, A14="0"), None)],
            "price_area_mismatch",
        ),
        (
            [ledger_row(KEY, official_price_won_per_m2="2,000,000")],
            [(dbf_row(KEY), None)],
            "price_area_mismatch",
        ),
        (
            [ledger_row(KEY, previous_price_won_per_m2="n/a")],
            [(dbf_row(KEY), None)],
            "invalid_attributes",
        ),
    ],
)
def test_match_record_reasons_in_precedence_order(left, right, reason):
    assert core.match_record(
        left[0]["pnu"] if left else right[0][0]["A0"], left, right, "11620"
    ) == (None, reason)


def test_match_record_types_exact_values_and_blank_prior():
    attr, reason = core.match_record(
        KEY,
        [ledger_row(KEY, previous_price_won_per_m2=" ")],
        [(dbf_row(KEY, A8="1"), None)],
        "11620",
    )
    assert reason is None
    assert (
        attr["official_price_won_per_m2"],
        attr["area_m2"],
        attr["previous_price_won_per_m2"],
    ) == (2000000, 150.5, None)
    assert attr["main_lot_number"] == "0001"


def test_join_quarantines_invalid_geometry_and_counts_groups():
    ledger = {
        KEY: [ledger_row(KEY)],
        "1162010100100020000": [ledger_row("1162010100100020000", land_use="")],
    }
    spatial = {k: [(dbf_row(k), "shape")] for k in ledger}
    facts = {
        "geometry_type": "Polygon",
        "multipart": False,
        "concave": False,
        "boundary_distance_m": None,
    }

    def place(key, dbf, shape):
        assert shape == "shape"
        if key != KEY:
            return None
        return {"pnu": key}, 0.0, facts

    attrs, points, quarantine, candidates, groups, maxerr = core.join(
        ledger, spatial, "11620", place
    )
    assert [a["pnu"] for a in attrs] == [KEY] and points == [{"pnu": KEY}]
    assert quarantine == [
        {
            "pnu": "1162010100100020000",
            "reason": "invalid_geometry",
            "ledger_rows": 1,
            "shapefile_rows": 1,
        }
    ]
    unknown = core.finish_groups(groups)["residential_group"]["unknown"]
    assert (
        unknown["rows_by_stage"]["validated_join_keys"] == 1
        and unknown["rows_by_stage"]["points"] == 0
    )
    assert unknown["rates"] == {
        "validated_join_rate": 1.0,
        "spatial_coverage_rate": 0.0,
        "quarantine_rate": 1.0,
    }
    assert groups["residential_group"]["mixed_residential_commercial"][
        "rates"
    ] == dict.fromkeys(
        ("validated_join_rate", "spatial_coverage_rate", "quarantine_rate"), 0.0
    )


def candidate(
    i,
    *,
    lot="1",
    use="단독주택",
    sublot="0000",
    multipart=False,
    concave=False,
    distance=None,
):
    key = f"11620101001{i:04d}{sublot}" if lot == "1" else f"11620101002{i:04d}{sublot}"
    attr = {"pnu": key, "lot_type_code": lot, "land_use": use, "sub_lot_number": sublot}
    return core.qa_candidate(
        attr,
        {
            "geometry_type": "MultiPolygon" if multipart else "Polygon",
            "multipart": multipart,
            "concave": concave,
            "boundary_distance_m": distance,
        },
    )


def test_qa_boundary_threshold_is_inclusive_and_needs_a_boundary():
    assert candidate(1, distance=100.0)["eligible"]["near_district_boundary"]
    assert not candidate(2, distance=100.00000001)["eligible"]["near_district_boundary"]
    assert not candidate(3, distance=None)["eligible"]["near_district_boundary"]
    assert candidate(4, multipart=True, concave=False)["eligible"][
        "concave_or_multipart"
    ]
    assert not candidate(5, sublot="0000")["eligible"]["split_merge_candidate"]
    assert candidate(6, sublot="0001")["eligible"]["split_merge_candidate"]
    assert not candidate(7, use="주상용")["eligible"]["general_residential"]


def test_qa_selection_reassigns_without_padding_or_overlap():
    rows = (
        [candidate(1, concave=True)]
        + [candidate(i) for i in range(2, 11)]
        + [candidate(11, use="상업용")]
    )
    sample, counts, eligible = core.select_qa(rows)
    # Earlier strata keep their counts; a commercial row is never used as padding.
    assert counts["general_residential"] == 10 and counts["concave_or_multipart"] == 0
    assert eligible["concave_or_multipart"] == 1
    assert all(r["pnu"] != rows[-1]["pnu"] for r in sample)
    rows.append(candidate(12))
    sample, counts, _ = core.select_qa(rows)
    assert counts["general_residential"] == 10 and counts["concave_or_multipart"] == 1
    assert [r["pnu"] for r in sample if r["stratum"] == "concave_or_multipart"] == [
        rows[0]["pnu"]
    ]
    assert len({r["pnu"] for r in sample}) == len(sample)
    near = [
        candidate(20 + i, use="상업용", distance=d)
        for i, d in enumerate((90.0, 10.0, 50.0))
    ]
    sample, _, _ = core.select_qa(near)
    assert [r["boundary_distance_m"] for r in sample] == [10.0, 50.0, 90.0]


def test_prj_allowlist_normalizes_only_bom_newlines_and_trailing_space(monkeypatch):
    wkt = 'PROJCS["synthetic"]'
    digest = hashlib.sha256(wkt.encode()).hexdigest()
    monkeypatch.setitem(
        core.APPROVED_PRJ, ("normalized", digest), ("synthetic", "test")
    )
    for raw in (wkt.encode(), b"\xef\xbb\xbf" + wkt.encode() + b"  \t\r\n"):
        assert core.approve_prj(raw) == (wkt, hashlib.sha256(raw).hexdigest())
    for raw in (b" " + wkt.encode(), wkt.encode() + b'\nPROJCS["other"]'):
        with pytest.raises(ValueError, match="Unapproved .prj"):
            core.approve_prj(raw)
    monkeypatch.setitem(
        core.APPROVED_PRJ,
        ("raw", hashlib.sha256(wkt.encode()).hexdigest()),
        ("both", "test"),
    )
    with pytest.raises(ValueError, match="Unapproved .prj"):
        core.approve_prj(wkt.encode())


def test_check_outputs_rejects_inconsistent_manifest(tmp_path):
    _, out, _, _ = replay("with_boundary", tmp_path)
    manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    manifest["rows_by_stage"]["points"] += 1
    (out / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="inconsistent"):
        core.check_outputs(out)
    manifest["rows_by_stage"]["points"] -= 1
    manifest["max_round_trip_error_m"] = 0.02
    (out / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="1 cm"):
        core.check_outputs(out)
    (out / "qa_sample.csv").unlink()
    with pytest.raises(ValueError, match="Missing outputs"):
        core.check_outputs(out)


def test_coordinate_digest_quantizes_and_rejects_nonfinite():
    base = {"pnu": KEY, "x": 950000.0001, "y": 1950000.0, "lon": 127.0, "lat": 37.5}
    assert core.coordinate_digest([base]) == core.coordinate_digest(
        [{**base, "x": 950000.0001 + 1e-9}]
    )
    assert core.coordinate_digest([base]) != core.coordinate_digest(
        [{**base, "x": 950000.0021}]
    )
    with pytest.raises(ValueError):
        core.coordinate_digest([{**base, "lat": float("nan")}])


def test_docs_mapping_matches_code():
    docs = (ROOT / "docs/SPATIAL.md").read_text(encoding="utf-8")
    table = docs.split("## Ledger column mapping", 1)[1].split(
        "A blank previous price", 1
    )[0]
    rows = [
        tuple(col.strip() for col in line.split("|")[1:4])
        for line in table.splitlines()
        if line.startswith("| ")
    ]
    assert [r[:2] for r in rows[1:]] == [(ko, en) for ko, en, _ in core.COLUMNS]
    for (_, _, text), (_, _, kind) in zip(rows[1:], core.COLUMNS, strict=True):
        assert kind in text


def test_provenance_records_rights_crs_edition_and_hashes():
    record = core.load_provenance()
    assert record["status"] == "disabled-local-only"
    assert (
        record["crs"]["source"]["epsg"] == 5186
        and record["crs"]["storage"]["epsg"] == 5179
    )
    assert record["crs"]["exchange"]["axis"].startswith("lon,lat")
    assert record["crs"]["round_trip_limit_m"] == core.ROUND_TRIP_LIMIT_M
    for source in record["sources"]:
        assert (
            source["licence"]
            and source["redistribution"]
            and source["in_repository"] is False
        )
    ledger, polygons = record["sources"][0], record["sources"][1]
    assert (
        ledger["edition"]["reference_date"] == "2026-01-01"
        and len(ledger["file"]["sha256"]) == 64
    )
    assert polygons["crs_epsg"] == 5186 and polygons["licence"] == "CC BY 2.0 KR"
    approved = {digest for kind, digest in core.APPROVED_PRJ if kind == "raw"}
    assert approved == {polygons["file"]["prj_sha256_raw"]}
    assert any("30563" in item["title"] for item in record["excluded"])


def test_spatial_fixtures_are_small_and_synthetic():
    names = sorted(p.name for p in FIXTURES.iterdir())
    assert names == [
        "README.md",
        "boundary_5179.wkt",
        "expected.json",
        "ledger.csv",
        "parcels.json",
    ]
    assert all(p.stat().st_size < 64_000 for p in FIXTURES.iterdir())
    for parcel in json.loads((FIXTURES / "parcels.json").read_text(encoding="utf-8"))[
        "parcels"
    ]:
        for ring in parcel["rings"] or ():
            assert all(200000 <= x <= 202000 and 600000 <= y <= 600010 for x, y in ring)


SPATIAL_FILES = ("spatial/__init__.py", "spatial/standard_land.py")
ALLOWED_IMPORTS = {
    "__future__",
    "csv",
    "hashlib",
    "json",
    "math",
    "re",
    "collections",
    "decimal",
    "pathlib",
    "pyarrow",
    "pyarrow.parquet",
}


def test_spatial_stays_disabled_and_offline():
    package = ROOT / "src/kapa_runtime"
    for name in SPATIAL_FILES:
        tree = ast.parse((package / name).read_text(encoding="utf-8"))
        modules = {
            alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        }
        modules |= {
            node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
        }
        assert modules <= ALLOWED_IMPORTS, (name, modules - ALLOWED_IMPORTS)
    for path in package.rglob("*.py"):
        if path.parent.name != "spatial":
            assert "spatial" not in path.read_text(encoding="utf-8"), path
    verified = sorted(
        s.service_id
        for s in ServiceRegistry.load().services.values()
        if s.operation_verified
    )
    assert verified == ["molit-apartment-rent", "molit-apartment-sale"]
