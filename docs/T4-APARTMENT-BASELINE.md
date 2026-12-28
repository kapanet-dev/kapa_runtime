<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# T4 PR1: offline apartment byte gate

The `test` matrix in [Synthetic tests](../.github/workflows/ci.yml) runs
`tests/test_t4_baseline.py` in Ubuntu `all` and Windows full `core`. The same
full Windows suite also runs the existing `layout` and `accumulation` shards.
T4 fixture and runtime writer changes, including RTMS normalization, are not
eligible for Windows smoke-only selection. CI checks out only this repository.

The test starts with three [synthetic RTMS envelopes](../tests/fixtures/rtms/README.md)
and two empty fake Hub repositories. It collects, builds, publishes and activates
an October 2025 P0 release, extends a cumulative v2 release with a zero-row
pair, migrates to Layout S, and publishes and activates an S batch with one new
sale and zero rents. The v2 batch alone bypasses the migration gate in the test;
normal runtime still refuses new v2 collection jobs.

The replay interrupts P0 local finalization, v2 and S publication after the
public commit has landed, and S collection after one service completes. It
checks recovery without duplicate provider reads or remote commits. The golden
binds the exact output paths and SHA-256 digests (including Parquet, sanitized
XML, release and coverage metadata, cards, ACTIVE, and spool/cache files), plus
the ordered fake Hub call trace (including reads and normalized arguments),
pinned trees, and both a raw SQLite backup and sorted logical schema and rows.
It also binds all SQLite statements executed by replay connections, including
DDL and DML on temporary builder databases. Snapshot inspection is not traced.
During the replay a Python audit hook (`sqlite3.connect` and
`sqlite3.connect/handle` events) checks that every SQLite connection, however
`connect` or `Connection` was reached, was opened by the tracing wrapper or the
snapshot reader; any other connection fails the gate. The hook is inert outside
an active replay. Separate regression tests inject a duplicate Hub read and a
redundant DDL statement; only the traces change, and the gate rejects both.
Another opens the ledger through a `from sqlite3 import connect` alias (and the
`Connection` class) to run no-op DDL; the gate rejects it even when the runtime
swallows the hook's error. Fixed clocks, UUIDs and the same synthetic runtime
revision are supplied before serialization. No serialized bytes are rewritten
for comparison.

The separate checkout binding test does **not** inject a revision. It requires
a clean runtime checkout, executes the existing collector checkout and restored
evidence guards against mismatches, and checks that a real P0 build records
Git HEAD. The local daily entry point also rejects a mismatched explicit fixture
revision without rebinding the policy or starting a job. All configs and state
are temporary; neither test is an operator approval, live-data smoke, or proof
that the cloud schedule is disarmed.

## Frozen package and maintenance

`tests/fixtures/t4/golden.json` was generated against runtime commit
`507e3e7fd0a3dd1488c90ecbca531e74c09d374d` with uv 0.11.14, managed CPython
3.12.13 and the locked test dependencies. It records the generator version,
its source digest, the input fixture and lockfile digests, and a SHA-256 seal
of the canonical package excluding the seal field itself. The fixture XML and
fake Hub code live in this repository; CI does not fetch or run a second
checkout and never regenerates the expectation.

From a clean, synced runtime checkout, run the comparison locally with:

```sh
uv run --locked --extra test --managed-python --python 3.12.13 python -I -B -m pytest -p no:cacheprovider tests/test_t4_baseline.py
```

If an independently reviewed baseline change requires a new expectation, run
this command locally with the pinned baseline Git object already available.
The generator exports raw `src/` and fixture/lockfile blobs from that commit
into a temporary directory and runs the reviewed harness there in a separate
isolated Python process. It never uses the index or working-tree versions of
those inputs, including files marked assume-unchanged or skip-worktree. It
requires a new output path outside your checkout.

```sh
uv run --locked --extra test --managed-python --python 3.12.13 python -I -B tests/test_t4_baseline.py ../t4-golden-candidate.json
```

Review the inventory, operation traces, and provenance diff before replacing
the checked-in package. A failing head comparison by itself is not a reason
to update it.

## Regeneration record

- 2026-12-28, baseline 27f43a5 to 507e3e7 (PR #136, MCP 2.4.1 and
  huggingface-hub 2.8.0). PyArrow stays at 26.0.1 and spatial at 23.0.1
  pending separate review of Parquet byte changes. All nine snapshots
  including Hub and SQLite traces are identical. Only the pinned commit,
  harness and lock digests and package seal changed. Ruff formatting preserved the harness AST.
  Old seal 8c255d112b11047ebee5a91ca3b2e84f45470930cb28e219197cd4ef5c90f8ce,
  new seal d21eb2555222c5aa84648f918cf0b04c5502563dae71c1b9d0cead56eda433d7.

- 2026-12-16, baseline `3b2225c` to `27f43a5` (commit `11a817e` plus
  the #66 huggingface-hub 2.7.0 lock update). All nine encoded snapshots,
  including Hub and SQLite traces, match the package in `11a817e`.
  Only the baseline revision, harness digest, lock digest and seal changed.
  Old package SHA-256 `87bd7ecb3a5d818d4efbd8240eaa5206155af5a308d14be7817ee1751131a74c`, new `8c255d112b11047ebee5a91ca3b2e84f45470930cb28e219197cd4ef5c90f8ce`.

- 2026-12-15 KST, baseline `509303e` → `3b2225c`. Control `415a46c`
  reproduced all nine prior snapshots. The pinned parent search and verified
  spool reuse preserve Hub commits, operations, tags, provider requests,
  state and checkpoint digests across all snapshots. In `v2-batch-active`
  the replay saves 5 Hub calls (2 downloads) and 14 SQL statements.
  In `s-interrupted` it saves 62 Hub calls net (12 downloads, 6 repo
  lookups and 44 path lookups, with different path groupings) and 24 SQL
  statements. Removed SQL consists of reads and redundant repository evidence
  inserts. In `s-interrupted` and `s-active`, only local
  `cache/layout-s-baseline/` files differ (5 added and 2 replaced in each,
  all hashes already present in that snapshot). Other snapshot fields and
  provenance inputs are unchanged apart from the baseline and harness hashes.
  Old seal `b1e2697a68dc5cc24eb7e7efc68779b4642c5a7dbf158231a7a7bda125fa3564`,
  new seal `87bd7ecb3a5d818d4efbd8240eaa5206155af5a308d14be7817ee1751131a74c`.

- 2026-12-10, baseline `c5be738` → `cf399f1`: the job binding policy digest now
  excludes `fixture_evidence` (evidence updates must not strand in-flight jobs).
  Old package SHA-256 `23acf82fac9e78e45215380f0e8ed34c558bcf152592c89b4ca8fa20e26b99e5`, new `8ee694d19e5c3733bc756e5e20af5f7758214c1c37b812701efc8a6c23c530de`.
  Control: the same harness run on a commit that differs from `cf399f1` only by
  restoring the legacy full-policy digest reproduced the old package exactly,
  apart from `provenance.baseline_sha`, `provenance.harness_sha256` and the seal.
  All 486 changed values (policy digests in job rows and release manifests, and
  the hashes, content-addressed paths and Hub operations derived from them) are
  therefore caused by that digest change alone. The base commit is kept reachable
  by the tag `t4-baseline/cf399f1`.
- 2026-12-12, baseline `cf399f1` → `449e33d`: new dataset cards use the
  `LICENSE_SCOPE` sentence "KAPANET-DEV의 …" instead of "KAPA의 …"; frozen
  published cards keep the old wording for byte-exact recovery.
  Old package SHA-256 `8ee694d19e5c3733bc756e5e20af5f7758214c1c37b812701efc8a6c23c530de`, new `3fa7eab1817b60724a812a243ff664a16623f15999c156b6c74c334815e0f1d2`.
  Control: the same harness run on a commit that differs from `449e33d` only by
  restoring the "KAPA의 …" `LICENSE_SCOPE` sentence reproduced the old package
  exactly, apart from `provenance.baseline_sha`, `provenance.harness_sha256` and
  the seal. All 1010 other changed values (README bytes, and the release and
  pointer manifests, selection Parquet, content-addressed spool/cache paths, Hub
  operations, SQLite statements and state digests derived from them) are
  therefore caused by that sentence alone. The base commit is kept reachable by
  the tag `t4-baseline/449e33d`.
- 2026-12-12, baseline `449e33d` → `b8720b8`: resumable S publication
  ([ADR-0014](adr/0014-resumable-publication-receipts.md)). S verification
  records journal pass receipts and persists exact-commit download receipts in
  the ledger table `verified_downloads`; a resume at a receipted head rechecks
  tree + pinned metadata, and S selection reads share the verification cache.
  Old package SHA-256 `3fa7eab1817b60724a812a243ff664a16623f15999c156b6c74c334815e0f1d2`, new `57e7415fdf40cd5ffa86645a44d909e9d5ae4a24bffff983f2cdc1d2e7e231b6`.
  Control: the same harness run on `d5021f8` (the parent of `b8720b8`, whose
  `src/`, fixtures and lockfile equal `449e33d`) reproduced the old package
  exactly, apart from `provenance.baseline_sha`, `provenance.harness_sha256`
  and the seal. Only the S snapshots (`s-migrated`, `s-collection-interrupted`,
  `s-interrupted`, `s-active`) changed: their Hub reads, SQLite statements,
  ledger state and cache/spool files. P0 and v2 snapshots and every Hub commit
  (pins and trees) are unchanged. Hub downloads fall from 108/63/32 to
  103/47/18 in `s-migrated`/`s-interrupted`/`s-active` (the resumed run after
  the lost public acknowledgement). The base commit is kept reachable by the tag
  `t4-baseline/b8720b8`.
- 2026-12-13, baseline `b8720b8` → `48005a2`: fresh S destination commits are
  adopted from parent evidence ([ADR-0015](adr/0015-parent-proven-unchanged-files.md)):
  unchanged paths by pinned metadata, changed/non-LFS/sampled paths by bytes;
  `verify` receives the trusted S parent inventory and ledger owners for current
  paths only (so its K forced samples now apply), and the duplicate same-commit
  non-migration verify passes are gone. The PR0 stage metrics (`af9f27e`) do not
  change the package.
  Old package SHA-256 `57e7415fdf40cd5ffa86645a44d909e9d5ae4a24bffff983f2cdc1d2e7e231b6`, new `caf12ba4c376866b673f9c95bc842db1c67aa4b37e145aaf08d01b70b0380173`.
  Control: the same harness run on `af9f27e` (the parent of `48005a2`, PR0 only)
  reproduced the old package exactly, apart from `provenance.baseline_sha`,
  `provenance.harness_sha256` and the seal. Only the S snapshots changed:
  `s-migrated` (SQLite statements only; Hub trace identical), `s-interrupted` and
  `s-active` (Hub reads, SQLite statements, ledger checkpoint). P0/v2 snapshots,
  output files and every Hub commit (pins and trees) are unchanged. In the tiny
  fixture almost every path changes, so downloads rise from 47/18 to 49/22 in
  `s-interrupted`/`s-active` (verify's forced samples now have eligible unchanged
  files) while `get_paths_info`, `list_repo_files` and `repo_info` calls fall
  (59/10 → 58/8, 22/10 → 21/8, 40/19 → 38/15) from the removed duplicate passes.
  The base commit is kept reachable by the local tag `t4-baseline/48005a2`.
- 2026-12-13, baseline `48005a2` → `d499bdc`: one delta plan per publication
  decided from pinned parent LFS metadata, one S row-level proof per bound
  content, per-commit tree/metadata reuse in S publication writers,
  receipt-served `.gitattributes`, the S parent baseline proving unchanged LFS
  paths from its trusted manifest, and one head read at the start of
  `_replace_files` ([ADR-0016](adr/0016-invocation-plan-and-proof-reuse.md)).
  The harness now also pins `hf.DOWNLOAD_WORKERS` to 1 (absent on older
  baselines) so the ordered Hub trace stays deterministic once parallel fetch
  workers land; that pin does not change this package.
  Old package SHA-256 `66d8f337ccab796f18695ae38b83ddb2c048cca9427d425d58ace47f14af6abb`, new `d59ab35cc9cb7ffc133dbbbae007b03e495a8ce4ba199d56b718dd19a869dfe3`.
  Control: the same harness run on `88a2801` (main, PR0/PR1 squash of `48005a2`)
  reproduced the old package's snapshots exactly, apart from
  `provenance.baseline_sha`, `provenance.harness_sha256` and the seal. Changed:
  `hub_trace` of `p0-active`, `v2-interrupted` and `v2-batch-active` (`repo_info`
  26/35/42 → 24/31/38 from the single head read per write), and the S snapshots
  `s-migrated` (Hub and SQLite traces), `s-interrupted` and `s-active` (Hub and
  SQLite traces, checkpoint and cache files). Hub commits, operations, pins,
  trees, tags, provider calls and ledger state digests are unchanged. Calls
  `hf_hub_download`/`get_paths_info`/`list_repo_files`/`repo_info`:
  `s-migrated` 103/31/47/98 → 99/14/14/86, `s-interrupted` 49/58/21/38 →
  43/51/3/30, `s-active` 22/8/8/15 → 22/6/4/15. The base commit is kept
  reachable by the local tag `t4-baseline/d499bdc`.
- 2026-12-13, baseline `d499bdc` → `0961ce7`: integrity review of `f426f2f`
  ([ADR-0017](adr/0017-integrity-review-repair-evidence.md)). Forced samples are
  drawn only from paths with valid pinned LFS metadata and ranked per purpose
  (`adopt`/`verify`/`baseline`); S delta commits journal the paths they upload
  (`uploads`); repair/undo commits never use parent evidence; same-blob pooled
  transfers are serialized and 429 retries bounded at two (the harness pins one
  worker, so these two do not change the trace).
  Old package SHA-256 `d59ab35cc9cb7ffc133dbbbae007b03e495a8ce4ba199d56b718dd19a869dfe3`, new `67f58e4af0019580331b6bda7974e44dbe798d23c8318186ad9f30f8b3127642`.
  Control: the same harness run on `f426f2f` (the review candidate, parent of
  the change) reproduced the old package exactly, apart from
  `provenance.baseline_sha`, `provenance.harness_sha256` and the seal. Changed:
  `hub_trace` of `v2-active` and `v2-batch-active` (`hf_hub_download` 21/45 →
  17/43: the fixture's v2 files carry no LFS metadata, so they no longer take
  sample slots), and the S snapshots: `s-migrated`, `s-interrupted`, `s-active`
  (Hub and SQLite traces, checkpoint, `cache/layout-s-baseline` sample files and
  content-addressed journal spool documents, which now carry `uploads`;
  `hf_hub_download` 99/43/22 → 95/27/18) and `s-collection-interrupted`
  (checkpoint and spool documents only). Hub commits, operations, tags, pins,
  trees and provider calls are unchanged. The tag is local only (not pushed);
  the orchestrator decides whether to publish it with the merge.
- 2026-12-14, baseline `0961ce7` → `b7ed2ee`: rebase of the ADR-0017 branch
  onto `2adafbe` (`0961ce7` became `f3d83eb`) plus the Codex P2 fixes `cc69d4c`
  and `b7ed2ee`. `b7ed2ee` keeps per-path fallback metadata per pinned commit
  (`_HubWriter._metadata`), so a path whose metadata was already read is not
  re-read.
  Old package SHA-256 `67f58e4af0019580331b6bda7974e44dbe798d23c8318186ad9f30f8b3127642`, new `70ab5884e01b5965b801111b4da9ca6a0b367957a874d2d6bf8948650d035e27`.
  Control: the same harness run on `f3d83eb` (rebased `0961ce7`, including the
  `main` changes up to `2adafbe`) and on `cc69d4c` each reproduced the old
  package exactly, apart from `provenance.baseline_sha`,
  `provenance.harness_sha256` and the seal. Changed: only the `hub_trace` of
  `s-interrupted` (`get_paths_info` 51 → 47). Every other snapshot, output
  file, SQLite trace, ledger state, Hub commit, operation, pin, tree, tag and
  provider call is unchanged. The tag `t4-baseline/b7ed2ee` is local only (not
  pushed), like `t4-baseline/0961ce7`, whose commit is no longer on the branch.
- 2026-12-14, baseline `b7ed2ee` → `e0dd2dd`: `collect-batch` resume reuses an
  interrupted pair's same-day quota reservation instead of reserving again
  (rebased onto `21c6517`; supersedes the unmerged branch baseline `4972ea6`).
  Reservation rows carry `consumed_requests`, updated before every provider
  request; a completed service reserves nothing on resume and an interrupted
  one tops up only what a full attempt lacks.
  Old package SHA-256 `70ab5884e01b5965b801111b4da9ca6a0b367957a874d2d6bf8948650d035e27`, new `65b0261fefd14ee3b69118f3aa5379be06920a95b77c7a698a1195661d22af04`.
  Control: the same harness run on `21c6517` (main, the parent of `e0dd2dd`)
  reproduced the old package exactly, apart from `provenance.baseline_sha`,
  `provenance.harness_sha256` and the seal. Changed (441 other values): the
  SQLite traces of `v2-batch-active` and `s-collection-interrupted` (reservation
  rows gain `consumed_requests`, one `UPDATE runs` per request, one reservation
  scan per pair; 327 → 330 and 93 → 96 statements). In `s-interrupted` the
  resumed pair inserts one rent top-up of 1 (the interrupted rent attempt had
  sent 1 of 3 requests) instead of re-reserving both services (3 + 3); the sale
  service is not reserved again. Because one fewer UUID is drawn, the resumed
  rent run and observation IDs shift by one, which changes the S release
  Parquet, selection, manifest, content-addressed spool/cache files, the Hub
  commit messages and operation digests of `s-interrupted` and `s-active`.
  Hub call counts and trace lengths, commit count, provider calls and P0/v2
  outputs are unchanged; `s-migrated` changes only its ledger state and
  checkpoint digests. The change set matches, key category for key category,
  the pre-rebase regeneration `d499bdc` → `4972ea6` (dropped in the rebase).
  The tag `t4-baseline/e0dd2dd` is local only (not pushed); the stale
  `t4-baseline/4972ea6` was deleted with its commit.
- 2026-12-14, baseline `e0dd2dd` (main `c7b9edb`) → `509303e`: the
  `kapa-market-data` cards (v2 `accumulation._dataset_card` and Layout S
  `layout_s.card`) gain YAML `pretty_name`/`tags`/`size_categories` and the
  use-limits, attribution, cadence, integrity, citation, related-datasets and
  contact sections. The single-release P0 card is unchanged.
  Old package SHA-256 `65b0261fefd14ee3b69118f3aa5379be06920a95b77c7a698a1195661d22af04`, new `b1e2697a68dc5cc24eb7e7efc68779b4642c5a7dbf158231a7a7bda125fa3564`.
  Control: the same harness run on `c7b9edb` (main, the parent of `509303e`)
  reproduced the old package exactly, apart from `provenance.baseline_sha`,
  `provenance.harness_sha256` and the seal. Changed (673 other values): only
  `v2-batch-active` and the four S snapshots. Their README bytes (snapshot,
  frozen and cache copies) and what binds them change: release and pointer
  manifests (`README.md` hash in `files[]`, manifest digests), S selection
  Parquet (parent digests), content-addressed spool/cache paths (same file
  counts, renamed), Hub commit SHAs, digest arguments in the Hub trace, SQLite
  statement values, and checkpoint/ledger state digests. P0 and v2-active /
  v2-interrupted snapshots are unchanged; every snapshot keeps its Hub call
  sequence and count, Hub operations, tags, SQLite statement count and provider
  calls. The tag `t4-baseline/509303e` is local only (not pushed).
