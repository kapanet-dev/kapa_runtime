<!-- SPDX-License-Identifier: AGPL-3.0-only -->

Extend the R-ONE statistics pipeline to the remaining frozen v0.1.0 R-ONE tables of categories B
(price indices and trends) and D (transaction volume and market): 228 tables (6 tables republished
from other agencies stay on hold), described by a packaged specification derived byte-exactly from
`docs/data-targets/targets-0.1.0.json`. `stats rone-tables-collect` collects every table's frozen
monthly, quarterly, half-yearly and yearly windows in journaled table-cycle-period-block units with
the same validate-before-journal, metadata/basis re-check on resume, page-instability retry, call
budget and classification-list label fill as the land collector; `--dry-run` prints the keyless
plan (about 4,951 calls at the dense catalogue ceiling). Tables are modelled as `index` (basis
columns from the `기준시점` header), `rate` (%) or `level` (counts, areas, price levels).
`rone-build`/`rone-verify --tables-raw-dir` publish one config per table under schema
`rone-stats/3` with card edition 3 (usage notes: index is not a rate, split survey tables are not
spliced, none of these replaces 지가변동률 in 시점수정), and `--previous-tables-raw-dir` reports
revisions. Weekly and land outputs and cards are byte-identical when the new tables are absent,
and card-commit recovery reads `rone-stats/3` releases.
