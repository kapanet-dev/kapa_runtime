<!-- SPDX-License-Identifier: AGPL-3.0-only -->

R-ONE 지가변동률 collection no longer stops when the source returns null region/class
labels (e.g. new regions from 201210 in `A_2024_00903`). Only `CLS_NM`/`CLS_FULLNM` (and
`GRP_NM`/`GRP_FULLNM` on group-axis tables) may be null; IDs, items, units, months and values stay
strictly validated. A table with such rows records R-ONE's classification list once as its own
validated, journaled unit; the build fills a label only when the list has exactly one name for
that ID and records `cls_label_source`/`grp_label_source` (`source`, `classification_list`,
`unresolved`), with counts in `metadata/tables.json` and the card. The journal scope is unchanged,
so an interrupted run resumes with the same `--end-month` and `--raw-dir`.
The label text is land card edition 2 (used for new builds); edition 1 stays byte-exact so
`rone-stats/2` data commits made before this change still verify and recover their card commit.
