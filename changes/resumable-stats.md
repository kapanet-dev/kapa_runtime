<!-- SPDX-License-Identifier: AGPL-3.0-only -->

Make the statistics jobs interrupt-safe and resumable without redoing finished work.
`stats market-build`/`market-verify` accept an explicit `--config`; verified source Parquet
bytes are then kept in a content-addressed cache under `<data_root>/cache/stats-market/`
(keyed by the manifest SHA-256, re-hashed on every reuse, refetched when damaged), so a rerun
after a kill downloads only what is missing. Output stays a fresh directory and is
byte-identical with or without the cache. `stats rone-collect` journals each completed
request unit (metadata, discovery, regional series) with page digests in
`.<raw-dir>.partial/`; rerunning with the same `--end-week` and `--raw-dir` calls the API only
for the remaining units and produces the same snapshot bytes as an uninterrupted run, while a
different scope stops without any call.
Units are journaled only after their semantic checks pass, and on resume each table with
remaining units re-reads its metadata first, restarting that table if its basis changed.
