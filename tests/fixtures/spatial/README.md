<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# Synthetic standard-land spatial fixtures

Everything here is invented: PNUs (district `11620`, dongs `10100`/`10200`), labels,
prices, areas and polygons. Polygons are 10 m parcels placed every 40 m east of the
EPSG:5186 false origin (200000, 600000), so they are not real parcel positions. No
row, coordinate or boundary comes from the standard-land ledger, VWorld, or any
other source. See [the spatial guide](../../../docs/SPATIAL.md) for the rules.

| File | Content |
|---|---|
| `ledger.csv` | 33 rows with the exact 43 ledger headers (UTF-8, LF) |
| `parcels.json` | 32 shapefile records: DBF join fields and polygon rings in EPSG:5186 (`null` = null shape), deleted-row flag, and a case label |
| `boundary_5179.wkt` | Synthetic district rectangle in EPSG:5179 whose west edge runs through parcels 17–19 |
| `expected.json` | Outputs of the original reviewed P1 tool on these inputs, with and without the boundary |

Cases: ten general residential parcels in two dongs, three mountain lots, a sub-lot,
a multipart, a concave and a convex donut parcel, three near-boundary parcels
(15–55 m), a ledger row without a polygon, a polygon without a ledger row, a deleted
DBF row, a duplicate ledger key, year and price mismatches, a blank (kept as null) and
a malformed previous price, a null and a self-intersecting polygon, blank and mixed
land-use labels, a lot type disagreeing with the PNU, and an out-of-district row that
is never scoped.

`expected.json` records, per run, the manifest without `tool_versions` and the
generated shapefile digests, `qa_sample.csv` text, quarantine rows, a canonical
attribute digest, every accepted point with its geometry facts, and the coordinate
and coverage digests from `kapa_runtime.spatial.standard_land`. The CI test replays the
join, coverage and QA rules from these facts without geometry packages; the geometry
tool test rebuilds the shapefile and checks the full pipeline when the pinned
packages are installed.
