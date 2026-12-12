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
`48005a2bf2a1c6e102fea4e9ac7d67e565ea7f99` (tag `t4-baseline/48005a2`) with uv 0.11.14, managed CPython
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
