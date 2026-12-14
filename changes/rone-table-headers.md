<!-- SPDX-License-Identifier: AGPL-3.0-only -->

R-ONE price/volume tables: accept the source metadata headers observed in the 2026-12-14 survey of
all 228 tables. Index basis headers may read `기준월 : … = 100` (오피스텔 indices) as well as
`기준시점 : …`. Frozen item units stay authoritative: the 11 reviewed rate tables whose header
carries an index basis (전월세 전환율, 오피스텔 전월세전환율·수익률) are collected as rates without
base columns and are marked `header_conflict` with the verbatim `source_header_raw`; the 3 reviewed
index tables without a header get empty base columns and `basis_missing`. Both get a per-table card
note. The same mismatch on any other table still stops collection. Outputs of tables without an
exception are unchanged.
