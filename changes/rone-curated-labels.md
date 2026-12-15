<!-- SPDX-License-Identifier: AGPL-3.0-only -->

Fill the eight R-ONE land price change classifications that the source never
names (neither the rows nor the classification list) from a reviewed,
versioned curated-name table (`rone_land.CURATED_LABELS`, version
`2026-12-15`), marked `*_label_source = curated_inference`, with evidence and
review dates in a new card edition. IDs, values and periods are unchanged;
other unnamed IDs stay `unresolved`. Builds of earlier editions are rebuilt
without curated names, so published releases still verify byte-for-byte; the
schema ids stay `rone-stats/2` and `/3`.
