<!-- SPDX-License-Identifier: AGPL-3.0-only -->

Runtime #129 preserves allowlisted request and page evidence in private R-ONE snapshot
version 2 for weekly, monthly land and multi-table collection. Evidence binds each accepted
request to its ordered stored projections, SHA-256 digests and row counts, including
classification form requests. Snapshot readers still accept version 1 without backfilling
evidence. Existing comparison commands report revised keys between separate snapshots.
No historical provenance is inferred.
