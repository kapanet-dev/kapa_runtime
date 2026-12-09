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
`c5be738bfab1ca240b970d7a8d93131e2342adfd` with uv 0.11.14, managed CPython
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
