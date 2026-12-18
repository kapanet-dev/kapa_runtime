# SPDX-License-Identifier: AGPL-3.0-only
"""Build local representative-point outputs from a ledger and polygon shapefile.

Local operator tool, not a collector: no network, no state ledger, no snapshot or
Hugging Face writer. It needs the pinned geometry packages in
``tools/spatial-requirements.txt`` in a separate virtual environment; they are
deliberately not part of the runtime lockfile. Join, attribute, coverage and QA
rules come from ``kapa_runtime.spatial.standard_land``; this file only reads the
shapefile, decodes polygons and transforms coordinates. Outputs stay local.
"""

from __future__ import annotations

import argparse
import math
import platform
import re
import sys
from collections import defaultdict
from pathlib import Path
from struct import unpack_from

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pyarrow as pa
import pyproj
import shapefile
import shapely
from pyproj import CRS, Transformer
from shapely.errors import GEOSException
from shapely.geometry import MultiPolygon, Point, Polygon

from kapa_runtime.spatial import standard_land as core
from kapa_runtime.spatial.standard_land import (
    APPROVED_PRJ as APPROVED_PRJ,
    ATTRIBUTE_SCHEMA as ATTRIBUTE_SCHEMA,
    COLUMNS as COLUMNS,
    CRS_CONTROL_LIMIT_M,
    CRS_CONTROLS,
    EXPECTED_HEADERS as EXPECTED_HEADERS,
    JOIN_FIELDS,
    QA_TARGETS as QA_TARGETS,
    RESIDENTIAL as RESIDENTIAL,
    RESIDENTIAL_GROUPS as RESIDENTIAL_GROUPS,
    ROUND_TRIP_LIMIT_M,
    UNKNOWN_FIELDS,
)


def check_crs_controls(crs, target):
    apply_file, apply_epsg = (
        Transformer.from_crs(target.geodetic_crs, destination, always_xy=True)
        for destination in (crs, target)
    )
    for lon, lat in CRS_CONTROLS:
        try:
            actual = apply_file.transform(lon, lat, errcheck=True)
            expected = apply_epsg.transform(lon, lat, errcheck=True)
        except pyproj.exceptions.ProjError as exc:
            raise ValueError(
                "Shapefile .prj control point could not be projected"
            ) from exc
        delta = math.dist(actual, expected)
        if not math.isfinite(delta) or delta > CRS_CONTROL_LIMIT_M:
            raise ValueError(
                "Shapefile .prj control point conflicts with EPSG:5186 by more than 1 mm"
            )


def shp_crs(prj):
    if not prj.is_file():
        raise ValueError("Missing .prj; CRS unknown")
    try:
        text, raw_hash = core.approve_prj(prj.read_bytes())
        crs = CRS.from_wkt(text)
    except (pyproj.exceptions.CRSError, UnicodeError) as exc:
        raise ValueError("Unparseable .prj; CRS unknown") from exc
    target = CRS.from_epsg(5186)
    op = crs.coordinate_operation
    expected = target.coordinate_operation
    authority = crs.to_json_dict().get("id")

    # ESRI WKT1 can use easting/northing rather than EPSG's northing/easting.
    # Validate parameters explicitly rather than trusting a CRS name or authority tag.
    def parameters(operation):
        return sorted(
            (p.code, p.value, p.unit_conversion_factor) for p in operation.params
        )

    if (
        not crs.is_projected
        or op is None
        or op.method_code != expected.method_code
        or parameters(op) != parameters(expected)
        or not crs.geodetic_crs.equals(target.geodetic_crs, ignore_axis_order=True)
        or sorted((a.direction, a.unit_conversion_factor) for a in crs.axis_info)
        != [("east", 1.0), ("north", 1.0)]
        or (authority is not None and authority != {"authority": "EPSG", "code": 5186})
    ):
        raise ValueError("Shapefile CRS is unknown or conflicts with EPSG:5186")
    check_crs_controls(crs, target)
    return target, raw_hash


def spatial_rows(path, sigungu):
    scoped = defaultdict(list)
    with path.open("rb") as shp, path.with_suffix(".dbf").open("rb") as dbf:
        # File objects keep this path local. Do not use optional SHX indexing: the
        # ordinal of each sequential SHP record must match the physical DBF row.
        reader = shapefile.Reader(shp=shp, dbf=dbf, encoding="cp949")
        dbf.seek(0)
        header = dbf.read(32)
        header_length, record_length = unpack_from("<HH", header, 8)
        offset, slices = 1, {}
        for name, kind, size, _ in reader.fields[1:]:
            if name in slices:
                raise ValueError(f"Duplicate DBF field: {name}")
            slices[name] = slice(offset, offset + size)
            if name == "A0" and kind != "C":
                raise ValueError("DBF A0 must be a character field")
            offset += size
        if set(JOIN_FIELDS) - slices.keys() or offset != record_length:
            raise ValueError(
                "DBF schema lacks required join fields or has an invalid width"
            )
        dbf.seek(header_length)
        count = 0
        for count, geometry in enumerate(reader.iterShapes(), 1):
            raw = dbf.read(record_length)
            if (
                count > reader.numRecords
                or len(raw) != record_length
                or raw[:1] not in (b" ", b"*")
            ):
                raise ValueError("SHP/DBF record count or DBF record format differs")
            if raw[:1] == b"*":  # Deleted row still occupies a physical ordinal.
                continue

            def text(name):
                return raw[slices[name]].strip(b" \x00").decode("cp949")

            key = text("A0")
            if key.startswith(sigungu) or text("A24") == sigungu:
                # Preserve numeric text exactly (no pyshp float/truncation); the
                # unknown fields are retained as raw text under their source names.
                data = {
                    name: text(name)
                    for name in JOIN_FIELDS + UNKNOWN_FIELDS
                    if name in slices
                }
                scoped[key].append((data, geometry))
        if count != reader.numRecords:
            raise ValueError("SHP/DBF record counts differ")
    return scoped


def polygon_from_shape(raw):
    if raw.shapeType not in (shapefile.POLYGON, shapefile.POLYGONM, shapefile.POLYGONZ):
        return None
    starts = list(raw.parts)
    if not starts or starts[0] != 0:
        return None
    shells, holes = [], []
    try:
        for start, end in zip(starts, starts[1:] + [len(raw.points)]):
            ring = raw.points[start:end]
            if (
                start < 0
                or end > len(raw.points)
                or len(ring) < 4
                or ring[0] != ring[-1]
                or not all(math.isfinite(v) for point in ring for v in point)
            ):
                return None
            polygon = Polygon(ring)
            if not polygon.is_valid or polygon.area <= 0:
                return None
            (holes if polygon.exterior.is_ccw else shells).append(polygon)
        if not shells:
            return None
        interiors = [[] for _ in shells]
        for hole in holes:
            containers = [i for i, shell in enumerate(shells) if shell.covers(hole)]
            if not containers:
                return None
            index = min(containers, key=lambda i: shells[i].area)
            interiors[index].append(hole.exterior.coords)
        parts = [
            Polygon(shell.exterior.coords, inner)
            for shell, inner in zip(shells, interiors)
        ]
        result = parts[0] if len(parts) == 1 else MultiPolygon(parts)
        return result if result.is_valid and not result.is_empty else None
    except (GEOSException, ValueError):
        return None


def read_boundary(path):
    if path is None:
        return None
    geometry = shapely.from_wkt(path.read_text(encoding="utf-8-sig"))
    if (
        not isinstance(geometry, (Polygon, MultiPolygon))
        or geometry.has_z
        or geometry.has_m
        or geometry.is_empty
        or not geometry.is_valid
    ):
        raise ValueError(
            "District boundary must be a valid nonempty 2D EPSG:5179 (Multi)Polygon WKT"
        )
    return geometry.boundary


def point_record(key, pt, geometry, transformers, dbf):
    store, geographic, from_geo, from_store = transformers
    x, y = store.transform(pt.x, pt.y, errcheck=True)
    lon, lat = geographic.transform(x, y, errcheck=True)
    gx, gy = from_geo.transform(lon, lat, errcheck=True)
    sx, sy = from_store.transform(x, y, errcheck=True)
    err = max(math.hypot(gx - pt.x, gy - pt.y), math.hypot(sx - pt.x, sy - pt.y))
    if (
        not all(map(math.isfinite, (x, y, lon, lat, gx, gy, sx, sy, err)))
        or not (-180 <= lon <= 180 and -90 <= lat <= 90)
        or err > ROUND_TRIP_LIMIT_M
    ):
        raise ValueError(
            f"Nonfinite coordinate or round-trip error above 1 cm for PNU {key}"
        )
    if not all(geometry.contains(p) for p in (pt, Point(sx, sy), Point(gx, gy))):
        return None, err
    payload = shapely.to_wkb(Point(x, y), byte_order=1, output_dimension=2)
    return (
        {
            "pnu": key,
            "x": x,
            "y": y,
            "lon": lon,
            "lat": lat,
            "geometry": payload,
            **{name: dbf.get(name) or None for name in UNKNOWN_FIELDS},
        },
        err,
    )


def geometry_facts(geometry, projected_point, boundary):
    multipart = isinstance(geometry, MultiPolygon)
    # Test concavity of the shell, not the interior holes of a convex donut.
    shell = None if multipart else Polygon(geometry.exterior)
    return {
        "geometry_type": geometry.geom_type,
        "multipart": multipart,
        "concave": shell is not None and not shell.equals(shell.convex_hull),
        "boundary_distance_m": None
        if boundary is None
        else projected_point.distance(boundary),
    }


def placer(transformers, boundary):
    def place(key, dbf, raw):
        geometry = polygon_from_shape(raw)
        if geometry is None:
            return None
        # Using first source component to break ties is deterministic.
        largest = (
            max(geometry.geoms, key=lambda p: p.area)
            if isinstance(geometry, MultiPolygon)
            else geometry
        )
        pt = largest.representative_point()
        point, err = point_record(key, pt, geometry, transformers, dbf)
        if point is None:
            return None
        return (
            point,
            err,
            geometry_facts(geometry, Point(point["x"], point["y"]), boundary),
        )

    return place


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger", required=True, type=Path)
    parser.add_argument("--shp", required=True, type=Path)
    parser.add_argument("--sigungu", default="11620")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument(
        "--district-boundary-wkt",
        type=Path,
        help="optional authoritative district (Multi)Polygon, 2D WKT in EPSG:5179",
    )
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[0-9]{5}", args.sigungu):
        parser.error("--sigungu requires five ASCII digits")
    if args.shp.suffix.lower() != ".shp":
        parser.error("--shp requires a local .shp file")
    pyproj.network.set_network_enabled(False)
    inputs = {
        "ledger": args.ledger,
        "shp": args.shp,
        "dbf": args.shp.with_suffix(".dbf"),
        "prj": args.shp.with_suffix(".prj"),
    }
    if args.district_boundary_wkt is not None:
        inputs["district_boundary_wkt"] = args.district_boundary_wkt
    source, prj_hash = shp_crs(inputs["prj"])
    hashes = {name: core.digest(path) for name, path in inputs.items() if name != "prj"}
    hashes["prj"] = prj_hash
    boundary = read_boundary(args.district_boundary_wkt)
    ledger = core.ledger_rows(args.ledger, args.sigungu)
    spatial = spatial_rows(args.shp, args.sigungu)
    target = CRS.from_epsg(5179)
    transformers = tuple(
        Transformer.from_crs(a, b, always_xy=True)
        for a, b in ((source, target), (target, 4326), (4326, source), (target, source))
    )
    attrs, points, quarantine, candidates, groups, maxerr = core.join(
        ledger, spatial, args.sigungu, placer(transformers, boundary)
    )
    sample, counts, eligible = core.select_qa(candidates)
    manifest = core.build_manifest(
        hashes=hashes,
        sigungu=args.sigungu,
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
        boundary_provided=boundary is not None,
        tool_versions={
            "python": platform.python_version(),
            "pyshp": shapefile.__version__,
            "shapely": shapely.__version__,
            "geos": shapely.geos_version_string,
            "pyproj": pyproj.__version__,
            "proj": pyproj.proj_version_str,
            "pyarrow": pa.__version__,
        },
    )
    core.write_outputs(
        args.out,
        attrs=attrs,
        points=points,
        points_schema=core.point_schema(target.to_json_dict(), bool(points)),
        quarantine=quarantine,
        sample=sample,
        manifest=manifest,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
