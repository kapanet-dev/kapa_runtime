<!-- SPDX-License-Identifier: AGPL-3.0-only -->

Add the three monthly R-ONE land price change rate tables (지가변동률: 지역별 `A_2024_00903`,
용도지역별 `A_2024_00007`, 이용상황별 `A_2024_00008`, frozen targets v0.1.0) to the R-ONE
statistics pipeline. `stats rone-land-collect --end-month YYYYMM` collects 200501 through the
given month, all regions and classes, one journaled request unit per table-month, using the
same validate-before-journal and metadata re-check on resume as `rone-collect`; a per-run call
budget stops cleanly with `complete: false` and the same command continues. `rone-build` and
`rone-verify` accept `--land-raw-dir` to publish them as `land_region`, `land_zoning` and
`land_use` configs (schema `rone-stats/2`, new card edition explaining units, axes, revisions
and 시점수정 use); `--previous-land-raw-dir` reports revised months. Weekly-only releases and
their cards are byte-identical to before.
