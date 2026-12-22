# SPDX-License-Identifier: AGPL-3.0-only
"""Geometry tool tests (synthetic only); skipped unless the pinned geometry packages are installed.

Run locally in the separate spatial venv with ``python -I -B tests/test_spatial_points_tool.py``
from the repository root, or with pytest where the packages are present.
"""

import csv
import hashlib
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from struct import unpack_from
from unittest import mock

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
    import shapefile
    import shapely
    from pyproj import CRS, Transformer
    from shapely.geometry import MultiPolygon, Point, Polygon, box
    from shapely.ops import orient
except (
    ImportError
) as exc:  # pragma: no cover - exercised only without geometry packages
    raise unittest.SkipTest(f"geometry packages not installed: {exc.name}") from None

ROOT = Path(__file__).resolve().parents[1]
TOOL_PATH = ROOT / "tools/build_standard_points.py"
FIXTURES = ROOT / "tests/fixtures/spatial"
_spec = importlib.util.spec_from_file_location("build_standard_points", TOOL_PATH)
tool = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tool)

SIGUNGU = "11620"
OUTPUTS = (
    "attributes.parquet",
    "standard_points_5179.parquet",
    "quarantine.parquet",
    "manifest.json",
    "qa_sample.csv",
)
TO_STORE = Transformer.from_crs(5186, 5179, always_xy=True)
TO_SOURCE = Transformer.from_crs(5179, 5186, always_xy=True)
FROM_LONLAT = Transformer.from_crs(4326, 5186, always_xy=True)


FIXTURE_WKT = CRS.from_epsg(5186).to_wkt("WKT1_ESRI")
FIXTURE_HASH = hashlib.sha256(FIXTURE_WKT.encode("utf-8")).hexdigest()
FIXTURE_APPROVAL = {
    ("normalized", FIXTURE_HASH): ("EPSG synthetic fixture", "pyproj test fixture")
}


def key(i, sigungu=SIGUNGU, *, dong="00100", lot="1", sublot="0000"):
    return f"{sigungu}{dong}{lot}{i:04d}{sublot}"


def block(i):
    x = 200000 + i * 40
    return box(x, 600000, x + 10, 600010)


def concave(i):
    x, y = 200000 + i * 40, 600000
    return Polygon(
        [
            (x + dx, y + dy)
            for dx, dy in [
                (0, 0),
                (10, 0),
                (10, 10),
                (7, 10),
                (7, 3),
                (3, 3),
                (3, 10),
                (0, 10),
            ]
        ]
    )


def multipart(i):
    x, y = 200000 + i * 40, 600000
    return MultiPolygon([box(x + 20, y, x + 22, y + 2), block(i)])


def donut(i):
    x, y = 200000 + i * 40, 600000
    return Polygon(block(i).exterior, [box(x + 3, y + 3, x + 7, y + 7).exterior])


def ledger(
    i,
    *,
    pnu=None,
    district=SIGUNGU,
    dong="00100",
    lot="1",
    use="단독주택",
    sublot="0000",
    price="2000000",
    area="15622.1",
    prior="1900000",
):
    pnu = key(i, dong=dong, lot=lot, sublot=sublot) if pnu is None else pnu
    row = dict.fromkeys(tool.EXPECTED_HEADERS, "")
    row.update(
        {
            "일련번호": "0001",
            "토지대장번호(PNU)": pnu,
            "시군구": district,
            "읍면동리": dong,
            "지번구분": lot,
            "본번지": pnu[11:15],
            "부번지": sublot,
            "면적": area,
            "이용상황": use,
            "공시지가": price,
            "전년지가": prior,
        }
    )
    return row


def spatial(
    i,
    *,
    geometry="default",
    pnu=None,
    district=SIGUNGU,
    dong="00100",
    lot="1",
    sublot="0000",
    year="2026",
    month="01",
    area="15622.100",
    price="2000000",
    deleted=False,
):
    if geometry == "default":
        geometry = block(i)
    pnu = key(i, dong=dong, lot=lot, sublot=sublot) if pnu is None else pnu
    record = dict(
        A0=pnu,
        A1=pnu[:10],
        A3=lot,
        A7=year,
        A8=month,
        A9=price,
        A14=area,
        A24=district,
        A10="00042",
        A11="12.50",
    )
    return record, geometry, deleted


class PipelineTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.ledger = self.root / "fixture.csv"
        self.shp = self.root / "fixture.shp"
        self.prj = self.shp.with_suffix(".prj")
        self.dbf = self.shp.with_suffix(".dbf")
        self.out = self.root / "out"
        self.enterContext(mock.patch.dict(tool.APPROVED_PRJ, FIXTURE_APPROVAL))

    def write_ledger(self, rows, headers=None):
        with self.ledger.open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.writer(f)
            headers = tool.EXPECTED_HEADERS if headers is None else headers
            w.writerow(headers)
            for row in rows:
                w.writerow(
                    [row.get(k, "") for k in headers] if isinstance(row, dict) else row
                )

    def write_spatial(self, rows, *, wkt=None):
        # Exact DBF numeric bytes are patched after pyshp writes fixed-width slots.
        # The writer itself rounds numeric inputs and would erase precision edge cases.
        fields = [
            ("A0", "C", 22, 0),
            ("A1", "C", 10, 0),
            ("A3", "C", 1, 0),
            ("A7", "N", 5, 0),
            ("A8", "N", 3, 0),
            ("A9", "N", 24, 0),
            ("A14", "N", 40, 20),
            ("A24", "C", 5, 0),
            ("A2", "C", 18, 0),
            ("A10", "N", 5, 0),
            ("A11", "N", 8, 2),
        ]
        # Pyshp 3.2 appends to existing files. Each case needs a fresh schema.
        for suffix in (".shp", ".shx", ".dbf"):
            self.shp.with_suffix(suffix).unlink(missing_ok=True)
        with shapefile.Writer(
            str(self.shp), shapeType=shapefile.POLYGON, encoding="cp949"
        ) as w:
            for field in fields:
                w.field(*field)
            for record, geom, _ in rows:
                if geom is None:
                    w.null()
                elif isinstance(geom, list):
                    w.shape(
                        shapefile.Shape(
                            shapefile.POLYGON,
                            points=[p for ring in geom for p in ring],
                            parts=[sum(map(len, geom[:i])) for i in range(len(geom))],
                        )
                    )
                else:
                    polygons = geom.geoms if isinstance(geom, MultiPolygon) else (geom,)
                    rings = []
                    for poly in polygons:
                        poly = orient(poly, sign=-1.0)
                        rings += [
                            list(r.coords) for r in (poly.exterior, *poly.interiors)
                        ]
                    w.poly(rings)
                w.record(
                    *(
                        record.get(name, "관악구") if kind == "C" else 0
                        for name, kind, _, _ in fields
                    )
                )
        dbf = bytearray(self.dbf.read_bytes())
        header, width = unpack_from("<HH", dbf, 8)
        for i, (record, _, deleted) in enumerate(rows):
            start = header + i * width
            if deleted:
                dbf[start] = ord("*")
            offset = start + 1
            for name, kind, size, _ in fields:
                if kind == "N":
                    dbf[offset : offset + size] = (
                        record[name].encode("ascii").rjust(size, b" ")
                    )
                offset += size
        self.dbf.write_bytes(dbf)
        self.prj.write_text(wkt if wkt is not None else FIXTURE_WKT, encoding="utf-8")

    def run_tool(self, *, out=None, sigungu=SIGUNGU, boundary=None):
        args = [
            "--ledger",
            str(self.ledger),
            "--shp",
            str(self.shp),
            "--sigungu",
            sigungu,
            "--out",
            str(out or self.out),
        ]
        if boundary is not None:
            args += ["--district-boundary-wkt", str(boundary)]
        self.assertEqual(tool.main(args), 0)

    def table(self, name):
        return pq.read_table(self.out / name)

    def manifest(self):
        return json.loads((self.out / "manifest.json").read_text(encoding="utf-8"))

    def qa(self):
        with (self.out / "qa_sample.csv").open(encoding="utf-8", newline="") as f:
            return list(csv.DictReader(f))

    def quarantine(self):
        return {r["pnu"]: r for r in self.table("quarantine.parquet").to_pylist()}

    def test_points_inside_largest_component_and_round_trips(self):
        geometries = {1: concave(1), 2: multipart(2), 3: donut(3)}
        self.assertFalse(geometries[1].contains(geometries[1].centroid))
        self.assertFalse(geometries[3].contains(geometries[3].centroid))
        self.write_ledger([ledger(i) for i in geometries])
        self.write_spatial([spatial(i, geometry=g) for i, g in geometries.items()])
        self.run_tool()
        table = self.table("standard_points_5179.parquet")
        self.assertEqual(table.num_rows, 3)
        geo = json.loads(table.schema.metadata[b"geo"])
        self.assertEqual(geo["version"], "1.1.0")
        self.assertEqual(geo["primary_column"], "geometry")
        self.assertEqual(geo["columns"]["geometry"]["encoding"], "WKB")
        self.assertEqual(
            CRS.from_json_dict(geo["columns"]["geometry"]["crs"]).to_epsg(), 5179
        )
        errors = []
        for row in table.to_pylist():
            g = geometries[int(row["pnu"][11:15])]
            largest = (
                max(g.geoms, key=lambda p: p.area) if isinstance(g, MultiPolygon) else g
            )
            expected = largest.representative_point()
            for transform, pair in [
                (TO_SOURCE, ("x", "y")),
                (FROM_LONLAT, ("lon", "lat")),
            ]:
                actual = Point(*transform.transform(*(row[p] for p in pair)))
                self.assertTrue(g.contains(actual))
                self.assertTrue(largest.contains(actual))
                errors.append(expected.distance(actual))
            self.assertEqual(
                shapely.from_wkb(row["geometry"]), Point(row["x"], row["y"])
            )
            self.assertGreater(row["lon"], 126)
            self.assertLess(row["lat"], 39)
        manifest = self.manifest()
        self.assertEqual(
            manifest["rows_by_stage"],
            {
                "ledger_scoped_rows": 3,
                "shapefile_scoped_rows": 3,
                "union_distinct_keys": 3,
                "one_to_one_keys_before_validation": 3,
                "attributes": 3,
                "points": 3,
                "quarantine": 0,
            },
        )
        self.assertEqual(
            manifest["inputs_sha256"],
            {
                name: hashlib.sha256(path.read_bytes()).hexdigest()
                for name, path in (
                    ("ledger", self.ledger),
                    ("shp", self.shp),
                    ("prj", self.prj),
                    ("dbf", self.dbf),
                )
            },
        )
        self.assertAlmostEqual(
            max(errors), manifest["max_round_trip_error_m"], places=10
        )
        self.assertLess(max(errors), 0.01)

    def test_point_fault_in_donut_hole_is_quarantined(self):
        parcel = donut(1)
        hole_point = Polygon(parcel.interiors[0]).representative_point()
        self.write_ledger([ledger(1)])
        self.write_spatial([spatial(1, geometry=parcel)])
        with mock.patch.object(
            Polygon, "representative_point", return_value=hole_point
        ):
            self.run_tool()
        self.assertEqual(self.table("standard_points_5179.parquet").num_rows, 0)
        self.assertEqual(self.quarantine()[key(1)]["reason"], "invalid_geometry")

    def test_reverse_transform_fault_over_1_cm_stops_run(self):
        self.write_ledger([ledger(1)])
        self.write_spatial([spatial(1)])
        from_crs = Transformer.from_crs

        def with_injected_offset(src, dst, **kwargs):
            real = from_crs(src, dst, **kwargs)
            if src != 4326 or CRS.from_user_input(dst).to_epsg() != 5186:
                return real

            def shifted(*args, **kw):
                x, y = real.transform(*args, **kw)
                return (
                    x + 0.02,
                    y,
                )  # Still inside the parcel; only cutoff should reject.

            return mock.Mock(transform=shifted)

        with mock.patch.object(
            Transformer, "from_crs", side_effect=with_injected_offset
        ):
            with self.assertRaisesRegex(ValueError, "round-trip error above 1 cm"):
                self.run_tool()
        self.assertFalse(self.out.exists())

    def test_invalid_null_or_orphan_geometry_not_repaired(self):
        x, y = 200000, 600000
        bowtie = [[(x, y), (x + 9, y + 9), (x + 9, y), (x, y + 10), (x, y)]]
        orphan = [
            list(orient(block(2), -1).exterior.coords),
            list(orient(block(3), -1).exterior.coords),
            list(orient(block(4), 1).exterior.coords),
        ]
        open_ring = [list(orient(block(5), -1).exterior.coords)[:-1]]
        self.write_ledger([ledger(i) for i in range(4)])
        self.write_spatial(
            [
                spatial(i, geometry=g)
                for i, g in enumerate((bowtie, None, orphan, open_ring))
            ]
        )
        self.run_tool()
        self.assertEqual(self.table("standard_points_5179.parquet").num_rows, 0)
        self.assertEqual(
            self.manifest()["quarantine_by_reason"], {"invalid_geometry": 4}
        )
        self.assertIsNone(self.manifest()["max_round_trip_error_m"])
        self.assertEqual(self.qa(), [])

    def test_strict_join_both_sides_and_validation_reasons(self):
        malformed = key(3) + ".0"
        self.write_ledger(
            [
                ledger(1),
                ledger(1),
                ledger(2),
                ledger(3, pnu=malformed),
                ledger(4),
                ledger(6),
                ledger(7),
                ledger(8),
                ledger(9),
                ledger(10),
                ledger(11),
                ledger(12, district="99999"),
                ledger(13),
                ledger(14, prior="typo"),
                ledger(15),
            ]
        )
        self.write_spatial(
            [
                spatial(1),
                spatial(2),
                spatial(2),
                spatial(3, pnu=malformed),
                spatial(5),
                spatial(6, year="2025"),
                spatial(7, month="02"),
                spatial(8, pnu=key(8), lot="2"),
                spatial(9, price="2000000.9"),
                spatial(10, area="15622.10000000000000000001"),
                spatial(11, district="99999"),
                spatial(12),
                spatial(13),
                spatial(14),
                spatial(15),
                spatial(16, pnu=key(16, "99999"), district="99999"),
            ]
        )
        self.run_tool()
        expected = {
            key(i): reason
            for i, reason in {
                1: "duplicate",
                2: "duplicate",
                4: "missing",
                5: "missing",
                6: "year_mismatch",
                7: "year_mismatch",
                8: "lot_type_mismatch",
                9: "price_area_mismatch",
                10: "price_area_mismatch",
                11: "sigungu_mismatch",
                12: "sigungu_mismatch",
                14: "invalid_attributes",
            }.items()
        }
        expected[malformed] = "invalid_pnu"
        quarantine = self.quarantine()
        self.assertEqual({k: v["reason"] for k, v in quarantine.items()}, expected)
        self.assertEqual(quarantine[key(1)]["ledger_rows"], 2)
        self.assertEqual(quarantine[key(2)]["shapefile_rows"], 2)
        self.assertEqual(quarantine[key(4)]["shapefile_rows"], 0)
        self.assertEqual(quarantine[key(5)]["ledger_rows"], 0)
        self.assertEqual(
            self.table("attributes.parquet")["pnu"].to_pylist(), [key(13), key(15)]
        )

    def test_each_pnu_derived_field_and_invalid_lot_type_quarantined(self):
        left = [
            ("시군구", "99999", "sigungu_mismatch"),
            ("읍면동리", "99999", "legal_dong_mismatch"),
            ("지번구분", "2", "lot_type_mismatch"),
            ("본번지", "0001", "main_lot_mismatch"),
            ("부번지", "0007", "sub_lot_mismatch"),
        ]
        right = [
            ("A1", "1162099999", "legal_dong_mismatch"),
            ("A3", "2", "lot_type_mismatch"),
            ("A24", "99999", "sigungu_mismatch"),
        ]
        led, geo, expected = [], [], {}
        for i, (field, value, reason) in enumerate(left + right, 42):
            pnu = key(i, dong="10100")
            row = ledger(i, dong="10100")
            record = spatial(i, dong="10100")
            (row if i < 47 else record[0])[field] = value
            led.append(row)
            geo.append(record)
            expected[pnu] = reason
        # Cross-source agreement on A3 is not enough when both contradict PNU.
        pnu = key(50)
        led.append({**ledger(50), "지번구분": "2"})
        geo.append(spatial(50, pnu=pnu, lot="2"))
        expected[pnu] = "lot_type_mismatch"
        led.append(ledger(51, lot="3"))
        geo.append(spatial(51, lot="3"))
        expected[key(51, lot="3")] = "lot_type_mismatch"
        # Valid mountain/sub-lot control for QA eligibility.
        led.append(ledger(52, lot="2", sublot="0007"))
        geo.append(spatial(52, lot="2", sublot="0007"))
        self.write_ledger(led)
        self.write_spatial(geo)
        self.run_tool()
        self.assertEqual(
            {k: r["reason"] for k, r in self.quarantine().items()}, expected
        )
        self.assertEqual(
            self.table("attributes.parquet")["pnu"].to_pylist(),
            [key(52, lot="2", sublot="0007")],
        )
        self.assertEqual(
            [(r["pnu"], r["stratum"]) for r in self.qa()],
            [(key(52, lot="2", sublot="0007"), "mountain_lot")],
        )
        self.assertEqual(
            self.manifest()["grouped_coverage"]["legal_dong"]["10100"]["rows_by_stage"][
                "ledger_valid_unique_keys"
            ],
            3,
        )

    def test_deleted_dbf_row_does_not_shift_geometry(self):
        self.write_ledger([ledger(1), ledger(2)])
        self.write_spatial([spatial(1, deleted=True), spatial(2)])
        self.run_tool()
        (row,) = self.table("standard_points_5179.parquet").to_pylist()
        self.assertEqual(row["pnu"], key(2))
        self.assertTrue(
            block(2).contains(Point(*TO_SOURCE.transform(row["x"], row["y"])))
        )
        self.assertEqual(self.quarantine()[key(1)]["reason"], "missing")

    def test_physical_record_count_mismatch_fails(self):
        self.write_ledger([ledger(1)])
        self.write_spatial([spatial(1)])
        data = bytearray(self.dbf.read_bytes())
        data[4:8] = (2).to_bytes(4, "little")
        # Keep the DBF valid so pyshp reaches the SHP/DBF count check.
        start, size = unpack_from("<HH", data, 8)
        data[start + size : start + size] = data[start : start + size]
        self.dbf.write_bytes(data)
        with self.assertRaisesRegex(ValueError, "record counts differ"):
            self.run_tool()
        self.assertFalse(self.out.exists())

    def test_wrong_and_conflicting_projection_fails_even_if_hash_approved(self):
        self.write_ledger([ledger(1)])
        good = CRS.from_epsg(5186).to_wkt()
        wrong = [
            CRS.from_epsg(4326).to_wkt(),
            CRS.from_epsg(5181).to_wkt(),
            good.replace("600000", "600001"),
            good.replace('ID["EPSG",5186]', 'ID["EPSG",5181]'),
        ]
        for wkt in wrong:
            with self.subTest(wkt=wkt[:60]):
                self.write_spatial([spatial(1)], wkt=wkt)
                fingerprint = hashlib.sha256(self.prj.read_bytes()).hexdigest()
                with mock.patch.dict(
                    tool.APPROVED_PRJ,
                    {("raw", fingerprint): ("negative test", "fixture")},
                ):
                    with self.assertRaisesRegex(ValueError, "conflicts with EPSG:5186"):
                        self.run_tool()
                self.assertFalse(self.out.exists())

    def test_prj_rejects_multiple_complete_definitions(self):
        self.write_ledger([ledger(1)])
        self.write_spatial(
            [spatial(1)], wkt=FIXTURE_WKT + "\n" + CRS.from_epsg(4326).to_wkt()
        )
        with self.assertRaisesRegex(ValueError, "Unapproved .prj"):
            self.run_tool()
        self.assertFalse(self.out.exists())

    def test_prj_rejects_duplicate_wkt_keys(self):
        self.write_ledger([ledger(1)])
        wkt2 = CRS.from_epsg(5186).to_wkt()
        variants = {
            "parameter": FIXTURE_WKT.replace(
                'PARAMETER["False_Easting",200000.0]',
                'PARAMETER["False_Easting",300000.0],PARAMETER["False_Easting",200000.0]',
            ),
            "projection": FIXTURE_WKT.replace(
                'PROJECTION["Transverse_Mercator"]',
                'PROJECTION["Transverse_Mercator"],PROJECTION["Transverse_Mercator"]',
            ),
            "geogcs": FIXTURE_WKT.replace(
                "GEOGCS[", f"{CRS.from_epsg(4737).to_wkt('WKT1_ESRI')},GEOGCS["
            ),
            "datum": FIXTURE_WKT.replace(
                "DATUM[",
                'DATUM["Other",SPHEROID["Other",6378137,298.257222101]],DATUM[',
            ),
            "unit": FIXTURE_WKT.replace(
                'UNIT["Meter",1.0]', 'UNIT["Meter",1.0],UNIT["Meter",1.0]'
            ),
            "prime meridian": FIXTURE_WKT.replace(
                'PRIMEM["Greenwich",0.0]',
                'PRIMEM["Greenwich",0.0],PRIMEM["Paris",2.33722917]',
            ),
            "spheroid": FIXTURE_WKT.replace(
                'SPHEROID["GRS_1980",6378137.0,298.257222101]',
                'SPHEROID["GRS_1980",6378137.0,298.257222101],SPHEROID["Clarke_1866",6378206.4,294.9786982]',
            ),
            "root ID": wkt2.replace(
                'ID["EPSG",5186]', 'ID["EPSG",5186],ID["EPSG",5181]'
            ),
        }
        for name, bad in variants.items():
            with self.subTest(name=name):
                self.assertNotIn(bad, (FIXTURE_WKT, wkt2))
                self.write_spatial([spatial(1)], wkt=bad)
                with self.assertRaisesRegex(ValueError, "Unapproved .prj"):
                    self.run_tool()
        self.assertFalse(self.out.exists())

    def test_prj_unknown_valid_crs_requires_reviewed_hash(self):
        self.write_ledger([ledger(1)])
        self.write_spatial([spatial(1)], wkt=CRS.from_epsg(5186).to_wkt())
        self.assertEqual(
            CRS.from_wkt(self.prj.read_text(encoding="utf-8")).to_epsg(), 5186
        )
        with self.assertRaisesRegex(
            ValueError, "Unapproved .prj.*reviewed hash.*APPROVED_PRJ"
        ):
            self.run_tool()
        self.assertFalse(self.out.exists())
        fingerprint = hashlib.sha256(self.prj.read_bytes()).hexdigest()
        with mock.patch.dict(
            tool.APPROVED_PRJ, {("raw", fingerprint): ("positive test", "fixture")}
        ):
            self.run_tool()
        self.assertEqual(self.table("standard_points_5179.parquet").num_rows, 1)

    def test_prj_normalizes_only_bom_line_endings_and_trailing_whitespace(self):
        self.write_ledger([ledger(1)])
        self.write_spatial([spatial(1)])
        self.prj.write_bytes(
            b"\xef\xbb\xbf" + FIXTURE_WKT.encode("utf-8") + b"  \t\r\n"
        )
        self.run_tool()
        self.assertEqual(self.table("standard_points_5179.parquet").num_rows, 1)
        self.prj.write_bytes(b" " + FIXTURE_WKT.encode("utf-8"))
        with self.assertRaisesRegex(ValueError, "Unapproved .prj"):
            self.run_tool(out=self.root / "unapproved")

    def test_prj_control_point_checks_actual_file_projection(self):
        self.write_ledger([ledger(1)])
        self.write_spatial([spatial(1)])
        from_crs = Transformer.from_crs
        canonical = CRS.from_epsg(5186)

        def with_file_only_offset(src, dst, **kwargs):
            real = from_crs(src, dst, **kwargs)
            if (
                not isinstance(dst, CRS)
                or dst.is_exact_same(canonical)
                or dst.to_epsg() != 5186
            ):
                return real

            def shifted(*args, **kw):
                x, y = real.transform(*args, **kw)
                return x + 0.002, y

            return mock.Mock(transform=shifted)

        with mock.patch.object(
            Transformer, "from_crs", side_effect=with_file_only_offset
        ):
            with self.assertRaisesRegex(
                ValueError, r"control point conflicts with EPSG:5186 by more than 1 mm"
            ):
                self.run_tool()
        self.assertFalse(self.out.exists())

    def test_missing_or_unparseable_projection_fails(self):
        self.write_ledger([ledger(1)])
        self.write_spatial([spatial(1)], wkt="not a CRS")
        with self.assertRaisesRegex(ValueError, r"\.prj"):
            self.run_tool()
        self.prj.unlink()
        with self.assertRaisesRegex(ValueError, r"\.prj"):
            self.run_tool()
        self.assertFalse(self.out.exists())

    def test_unexpected_missing_reordered_headers_and_invalid_width_fail(self):
        self.write_spatial([spatial(1)])
        headers = tool.EXPECTED_HEADERS
        for bad in (
            headers[:-1],
            [*headers[:-1], "unexpected"],
            headers[::-1],
            [*headers, headers[0]],
        ):
            with self.subTest(headers=bad):
                self.write_ledger([ledger(1)], headers=bad)
                with self.assertRaisesRegex(
                    ValueError, "exact expected 43-column schema"
                ):
                    self.run_tool()
        for n in (42, 44):
            with self.subTest(width=n):
                self.write_ledger([[""] * n])
                with self.assertRaisesRegex(ValueError, "row width"):
                    self.run_tool()
        self.assertFalse(self.out.exists())

    def test_exact_attribute_schema_and_leading_zero_pnu(self):
        district, pnu = "01234", key(1, "01234")
        self.write_ledger([ledger(1, district=district, pnu=pnu, prior="")])
        self.write_spatial([spatial(1, district=district, pnu=pnu)])
        self.run_tool(sigungu=district)
        table = self.table("attributes.parquet")
        self.assertEqual(table.schema, tool.ATTRIBUTE_SCHEMA)
        self.assertEqual(len(table.schema), 43)
        (row,) = table.to_pylist()
        self.assertEqual(row["pnu"], pnu)
        self.assertEqual(row["main_lot_number"], "0001")
        self.assertEqual(row["area_m2"], 15622.1)
        self.assertEqual(row["official_price_won_per_m2"], 2000000)
        self.assertIsNone(row["previous_price_won_per_m2"])
        (point,) = self.table("standard_points_5179.parquet").to_pylist()
        self.assertEqual(
            (point["A10"], point["A11"], point["A25"]), ("00042", "12.50", None)
        )
        self.assertEqual(table.schema.field("pnu").type, pa.string())

    def test_all_qa_strata_no_overlap_and_deterministic(self):
        # Ten residential, five mountain, five sublots, five concave and six
        # near-boundary rows. An eligible multi-purpose row forces reallocation.
        led, geo = [], []
        for i in range(1, 37):
            lot = "2" if 13 <= i <= 17 else "1"
            use = "단독주택" if i <= 12 else "상업용"
            sublot = "0001" if 18 <= i <= 22 else "0000"
            geometry = (
                multipart(i) if i == 12 else concave(i) if 23 <= i <= 27 else block(i)
            )
            led.append(ledger(i, lot=lot, use=use, sublot=sublot))
            geo.append(spatial(i, lot=lot, sublot=sublot, geometry=geometry, month="1"))
        self.write_ledger(led[::-1])
        self.write_spatial(geo[::-1])
        boundary = self.root / "authoritative_5179.wkt"
        x, y = TO_STORE.transform(200000 + 32 * 40, 600000)
        boundary.write_text(box(x, y - 1000, x + 5000, y + 1000).wkt, encoding="utf-8")
        self.run_tool(boundary=boundary)
        manifest = self.manifest()
        self.assertEqual(manifest["qa_category_counts"], tool.QA_TARGETS)
        self.assertEqual(
            manifest["qa_category_shortfalls"], dict.fromkeys(tool.QA_TARGETS, 0)
        )
        self.assertEqual(
            manifest["inputs_sha256"]["district_boundary_wkt"],
            hashlib.sha256(boundary.read_bytes()).hexdigest(),
        )
        rows = self.qa()
        self.assertEqual(len(rows), 30)
        self.assertEqual(len({r["pnu"] for r in rows}), 30)
        self.assertEqual(
            list(dict.fromkeys(r["stratum"] for r in rows)), list(tool.QA_TARGETS)
        )
        for stratum in tool.QA_TARGETS:
            selected = [r for r in rows if r["stratum"] == stratum]
            ids = [int(r["pnu"][11:15]) for r in selected]
            if stratum == "near_district_boundary":
                distances = [float(r["boundary_distance_m"]) for r in selected]
                self.assertEqual(distances, sorted(distances))
                self.assertTrue(all(d <= 100 for d in distances))
                self.assertTrue(all(30 <= i <= 34 for i in ids))
            else:
                self.assertEqual(ids, sorted(ids))
                if stratum == "general_residential":
                    self.assertTrue(all(i <= 12 for i in ids))
                elif stratum == "mountain_lot":
                    self.assertEqual(ids, list(range(13, 18)))
                elif stratum == "split_merge_candidate":
                    self.assertTrue(set(ids) <= {12, *range(18, 23)})
                else:
                    self.assertTrue(set(ids) <= {12, *range(23, 28)})
        other_out = self.root / "other"
        bootstrap = (
            "import sys, importlib.util; spec = importlib.util.spec_from_file_location("
            + repr("build_standard_points")
            + ", "
            + repr(str(TOOL_PATH))
            + "); "
            "tool = importlib.util.module_from_spec(spec); spec.loader.exec_module(tool); "
            "tool.APPROVED_PRJ.update("
            + repr(FIXTURE_APPROVAL)
            + "); raise SystemExit(tool.main(sys.argv[1:]))"
        )
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-c",
                bootstrap,
                "--ledger",
                str(self.ledger),
                "--shp",
                str(self.shp),
                "--sigungu",
                SIGUNGU,
                "--out",
                str(other_out),
                "--district-boundary-wkt",
                str(boundary),
            ],
            check=True,
        )
        for name in OUTPUTS:
            self.assertEqual(
                (self.out / name).read_bytes(), (other_out / name).read_bytes(), name
            )

    def test_qa_shortfall_without_boundary_and_augmenting_path(self):
        self.write_ledger(
            [ledger(i, use="상업용" if i == 6 else "단독주택") for i in range(1, 12)]
        )
        self.write_spatial(
            [
                spatial(i, geometry=concave(i) if i == 1 else block(i))
                for i in range(1, 12)
            ]
        )
        self.run_tool()
        # All ten general-residential rows initially compete with the one concave
        # row; a non-residential box may not be used as padding or reassignment.
        status = self.manifest()
        self.assertEqual(status["qa_district_boundary_status"], "not_provided")
        self.assertEqual(
            status["qa_category_shortfalls"],
            {
                "general_residential": 0,
                "mountain_lot": 5,
                "split_merge_candidate": 5,
                "concave_or_multipart": 5,
                "near_district_boundary": 5,
            },
        )
        self.assertNotIn(key(6), {r["pnu"] for r in self.qa()})
        # Adding a replacement general-residential row makes both slots feasible.
        self.write_ledger([ledger(i) for i in range(1, 12)])
        self.run_tool()
        self.assertEqual(
            self.manifest()["qa_category_counts"]["concave_or_multipart"], 1
        )
        (selected,) = [r for r in self.qa() if r["stratum"] == "concave_or_multipart"]
        self.assertEqual(selected["pnu"], key(1))

    def test_grouped_coverage_keeps_rejected_and_zero_coverage_groups(self):
        self.write_ledger(
            [
                ledger(1, dong="00100"),
                ledger(2, dong="00100"),
                ledger(3, dong="00200", use="주상용"),
                ledger(4, dong="00200", use="주상용"),
                ledger(4, pnu=key(4, dong="00200"), dong="00300", use="상업용"),
                ledger(5, dong="00400", use="상업용"),
            ]
        )
        spatial_only = key(6, dong="00500")
        self.write_spatial(
            [
                spatial(1),
                spatial(3, dong="00200", year="2025"),
                spatial(4, dong="00200"),
                spatial(5, dong="00400", geometry=None),
                spatial(6, pnu=spatial_only),
            ]
        )
        self.run_tool()
        grouped = self.manifest()["grouped_coverage"]
        dong = grouped["legal_dong"]
        self.assertEqual(
            dong["00100"]["rows_by_stage"],
            {
                "ledger_scoped_rows": 2,
                "shapefile_scoped_rows": 1,
                "union_distinct_keys": 2,
                "ledger_distinct_keys": 2,
                "ledger_valid_unique_keys": 2,
                "one_to_one_keys_before_validation": 1,
                "validated_join_keys": 1,
                "attributes": 1,
                "points": 1,
                "quarantine": 1,
            },
        )
        self.assertEqual(
            dong["00100"]["rates"],
            {
                "validated_join_rate": 0.5,
                "spatial_coverage_rate": 0.5,
                "quarantine_rate": 0.5,
            },
        )
        self.assertEqual(
            dong["00200"]["quarantine_by_reason"], {"year_mismatch": 1, "duplicate": 1}
        )
        self.assertEqual(dong["00200"]["rates"]["spatial_coverage_rate"], 0.0)
        self.assertEqual(dong["00300"]["quarantine_by_reason"], {"duplicate": 1})
        self.assertEqual(dong["00400"]["rows_by_stage"]["validated_join_keys"], 1)
        self.assertEqual(dong["00400"]["rates"]["spatial_coverage_rate"], 0.0)
        self.assertEqual(dong["00500"]["quarantine_by_reason"], {"missing": 1})
        residence = grouped["residential_group"]
        self.assertEqual(set(residence), set(tool.RESIDENTIAL_GROUPS))
        self.assertEqual(
            residence["residential"]["rates"]["spatial_coverage_rate"], 0.5
        )
        self.assertEqual(
            residence["mixed_residential_commercial"]["rates"]["spatial_coverage_rate"],
            0.0,
        )
        self.assertEqual(
            residence["other_labeled"]["quarantine_by_reason"],
            {"duplicate": 1, "invalid_geometry": 1},
        )
        self.assertEqual(
            residence["unknown"]["rows_by_stage"]["ledger_distinct_keys"], 0
        )
        self.assertEqual(residence["unknown"]["rates"]["spatial_coverage_rate"], 0.0)

    def test_synthetic_fixture_matches_recorded_original_outputs(self):
        parcels = json.loads((FIXTURES / "parcels.json").read_text(encoding="utf-8"))[
            "parcels"
        ]
        self.ledger = FIXTURES / "ledger.csv"
        rows = []
        for parcel in parcels:
            rings = parcel["rings"]
            geometry = (
                None if rings is None else [[tuple(p) for p in ring] for ring in rings]
            )
            rows.append((parcel["dbf"], geometry, parcel["deleted"]))
        self.write_spatial(rows)
        expected = json.loads((FIXTURES / "expected.json").read_text(encoding="utf-8"))[
            "runs"
        ]
        for run, boundary in (
            ("with_boundary", FIXTURES / "boundary_5179.wkt"),
            ("without_boundary", None),
        ):
            with self.subTest(run=run):
                self.out = self.root / run
                self.run_tool(boundary=boundary)
                manifest = self.manifest()
                manifest.pop("tool_versions")
                hashes = manifest.pop("inputs_sha256")
                for name, value in expected[run]["inputs_sha256"].items():
                    self.assertEqual(hashes[name], value)
                self.assertEqual(manifest, expected[run]["manifest"])
                self.assertEqual(
                    self.table("quarantine.parquet").to_pylist(),
                    expected[run]["quarantine"],
                )
                points = self.table("standard_points_5179.parquet").to_pylist()
                self.assertEqual(
                    tool.core.coordinate_digest(points),
                    expected[run]["coordinate_sha256"],
                )
                self.assertEqual(
                    tool.core.coverage_digest(self.manifest()),
                    expected[run]["coverage_sha256"],
                )
                recorded = {r["pnu"]: r for r in expected[run]["points"]}
                for row in points:
                    for name in ("x", "y", "lon", "lat"):
                        self.assertAlmostEqual(
                            row[name], recorded[row["pnu"]][name], places=6
                        )
                self.assertEqual(
                    [r["pnu"] for r in self.qa()],
                    [
                        line.split(",")[1]
                        for line in expected[run]["qa_sample_csv"].splitlines()[1:]
                    ],
                )
                checked = tool.core.check_outputs(self.out)
                self.assertEqual(
                    checked["coordinate_sha256"], expected[run]["coordinate_sha256"]
                )


if __name__ == "__main__":
    unittest.main()
