<!-- SPDX-License-Identifier: AGPL-3.0-only -->

R-ONE collection (weekly and monthly 지가변동률) now re-fetches a whole request unit when its
pages repeat a row across pages (R-ONE pagination instability; with a fixed total another row is
missing), up to three attempts with a 5 s pause, every call counted toward `--max-calls`. Only an
attempt with unique keys equal to `list_total_count` is journaled; rows are never deduplicated.
After three unstable attempts the run stops with an error naming the unit and the journal intact,
so a rerun retries just that unit. Consistent responses produce byte-identical snapshots.
