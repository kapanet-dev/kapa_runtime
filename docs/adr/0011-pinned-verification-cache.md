<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# ADR-0011: Pinned verification proofs and disposable content cache

> **적용 범위:** 고정 커밋에서 확인한 검증 근거를 이용해 동일한 파일을 반복 다운로드하는 비용을 줄이는 설계다.
>
> **주의:** 로컬 캐시만으로는 검증되지 않는다. 근거가 없거나 일치하지 않으면 캐시를 신뢰하지 않고 원래 검증 절차를 따른다.

**Status:** Proposed implementation; independent review and operator rollout pending

**Date:** 2026-11-15

**Decision owner:** Runtime orchestrator, issue #14

**Amended by:** [ADR-0014](0014-resumable-publication-receipts.md) — exact-commit
*download* receipts may now persist in the state ledger; scan/row evidence still does not.

## Context and threat model

An operator measured about 18 minutes for a 58-pair cumulative publication and
13 minutes for activation. Unchanged inventory was force-downloaded repeatedly
when freezing recovery bytes, planning deltas, verifying private/public commits,
and checking both the activation's pinned revision and current head. Decoded
Parquet secret scans were repeated across these phases too.

ADR-0003/0007/0008 remain the trust boundary: one trusted operator, serialized
local writers, trusted running Python code and ledger, but untrusted remote
payloads and disposable local cache files. The Hub's authenticated pinned
metadata is trusted to describe its commit, just as pinned downloads rely on the
Hub serving that commit. This is not a signed transparency proof independent of
HF. A hostile Hub lying consistently about both object metadata and content, a
SHA-256 collision, or a compromised trusted local process is outside that model.
Missing or contradictory proof must never authorize a cache hit.

**Unchanged-file shortcuts explicitly trust HF's pinned `lfs.sha256` claim.** It
has not been confirmed whether HF independently validates client-asserted SHA-256
for Xet-backed uploads. Therefore a stolen/compromised HF write token capable of
publishing false object-identity claims is **outside this mode's guarantee**, as
is a malicious authorized remote writer. Authenticated metadata alone is not an
independent proof against such a writer. Do not use this shortcut under a threat
model requiring that guarantee without separately verified HF object-binding
assurances or full downloads. The bounded samples below are diagnostic probes,
not a remedy for this trust assumption.

## Decision

1. Keep complete tree enumeration, full commit SHAs, expected visibility,
   parent/head comparisons, ledger-bound ownership, tombstones, frozen spool,
   restoration authority and quarantine/journal semantics. No mutable ref is a
   cache key and no manifest/ledger/schema migration changes are needed.
2. A `VerificationSession` lasts only for a writer invocation. Its pinned receipts
   are keyed by **(repo_id, commit_sha, path, expected_sha256)**. New content is
   force-downloaded and SHA-256 checked at **each destination's returned commit**,
   even when identical bytes were just verified in private staging. Neither
   cross-repo byte equality nor an earlier commit receipt substitutes for this.
   Download-verified receipts are tracked separately from LFS-proven receipts;
   `unchanged=False` requires the former, even when a no-op commit returns the
   parent SHA. Freezing an already-verified baseline deliberately uses the
   unchanged path rather than promoting its LFS receipt into a download receipt.
3. For an unchanged path with trusted expected bytes, expanded file metadata at
   the exact commit may prove an LFS SHA-256 identical to the expected digest.
   Selected-file verification additionally requires matching prior ledger file
   hash, rows and schema; retained paths already carry their trusted owner entry.
   Delta planning compares the full frozen payload against pinned parent metadata.
   Activation's current-head check uses the trusted published partition evidence.
   Git SHA-1 blob oids are **not** treated as SHA-256 equivalents. Conflicting
   historical entries for a current path disable only that path's unchanged
   shortcut; its current manifest remains authoritative and full verification
   preserves the original outcomes/error codes. Retained ownership conflicts
   still refuse as before.
4. Proof alone is not enough: cached bytes must exist as a bounded no-follow
   regular content-addressed file and pass size and SHA-256 verification on every
   use. Cache lookup never trusts persisted receipts, row counts or scan claims.
   Cache corruption, missing bytes/LFS proof, malformed/mismatching metadata and
   changed repo/commit/path fall back to the existing bounded force-download path.
   If that path fails or bytes disagree, the existing errors still refuse.
   Missing/invalid size metadata cannot satisfy the bounded-download preflight and
   therefore refuses rather than passing. Contradictory LFS metadata invalidates
   even an in-memory exact-commit receipt. A missing LFS field may use an already
   issued exact-commit receipt, never a receipt for another revision.
5. Reuse successful decoded secret/schema/row evidence **in memory only**, bound
   to SHA-256, Parquet-vs-metadata kind, frozen schema version, exact current secret
   set, and all resource limits. Actual row count is still compared with every
   manifest entry. Staging/public share this session during `publish-batch`.
   Activation starts a new session and scans content again; secrets and receipts
   are never serialized. A cache hit does not permit skipping a new secret set.
6. Batch expanded metadata in groups of at most 100 explicit paths. Incomplete,
   duplicated or failed batches confer no proof and use the ordinary per-file
   preflight. This avoids replacing download latency with N metadata round trips.
7. Store only disposable blobs under `cache/verified-content`, separately from
   durable `publication-spool`. Failed cache writes do not fail otherwise valid
   verification; corrupt blobs are not overwritten or adopted. An operator may
   clear this cache with writers stopped; the next invocation uses full downloads.
8. Each `verify` additionally forces full pinned downloads of up to K eligible
   unchanged files, bypassing even valid cached download receipts. The trusted
   Python configuration is `_HubWriter(..., unchanged_sample_size=K)`, default
   **K=2**, integer range **0..32** (0 explicitly disables probes). It is not an
   untrusted query/MCP parameter and adds no credential/config-file access.
   Eligibility uses the same ledger hash/rows/schema checks as the shortcut,
   including retained files. Candidates are deterministically ranked by
   SHA-256(repo_id + NUL + commit_sha + NUL + path), so the same commit/paths pick
   the same sample independent of evidence ordering. Changing commits rotates
   the ranking. The sampled bytes must match expected SHA-256; failures produce
   the existing `hash_mismatch`, `retained_file_mismatch`, or ordinary download
   failure code and keep the existing quarantine/recovery behavior. This bounds
   extra transfer to min(K, unchanged candidates) files per verify, each still
   subject to the 256 MiB per-file cap. It does not promise detection outside
   the sample or protect against a targeted writer who knows the sample.

## What is still fully verified

- New/changed content: exact-commit download, bounded regular-file read, expected
  SHA-256, frozen schema, bounded decoded secret scan and row-count comparison.
- Unchanged content: pinned LFS proof or identical in-memory pinned receipt,
  locally rehashed bytes, and current invocation's content/secret/schema/row checks.
- Every local selected snapshot file: complete file set, SHA-256, schema and row
  validation before publication, after publication and before activation.
- `.gitattributes`: ordinary pinned downloads and durable presence/hash baseline.
  Coverage shards: ordinary bounded pinned reads during resolution; no shortcut
  around hash-bound snapshot resolution or metadata budgets.
- Journal/spool replay: descriptor digest, regular file, size/hash and current
  secret/schema inspection (with only same-invocation inspection reuse).
- Queries/MCP: unchanged full-current-inventory pre/post verification. The query
  response `full-current-inventory-pre-post` is intentionally still accurate;
  this decision does not weaken read-only snapshot integrity or change its scope.

## Options and trade-offs

| Option | Assessment |
|---|---|
| Force-download and decode every phase | Simplest, but network/decoding grows with the full historical inventory multiple times per batch. Retained as fallback. |
| Persist a boolean verification/row receipt | Rejected: mutable cache claims could skip hashing/scanning, and secret rotation or verifier changes invalidate old claims. |
| Trust only Hub LFS metadata | Rejected: recovery still needs actual bytes and current secret inspection; new commits still require fresh downloads of changed content. |
| Rehash disposable bytes plus pinned proof and invocation-only scans | Chosen: removes redundant network and decoding without trusting persisted cache decisions. More local hashing and disk space are explicit costs. |
| Git blob SHA-1 bridge or persistent decoded ledger evidence | Deferred: requires separately reviewed object identity/evidence migration. Missing LFS safely stays slower. |

Hashing remains O(inventory) and may increase because cache admission, cache reads,
spool durability and inspection keys independently hash bytes. This is deliberate:
no mutable-cache shortcut for local bytes. Persistent decoded scan evidence is
not used, so first inspection per invocation remains O(rows). Local snapshot
checks, raw replay, ownership/origin resolution and query pre/post scans are not
optimized. Large inventories may remain CPU/disk-bound; there is no wall-clock
speedup claim from an offline fake-Hub test. The cache has no automatic GC and
adds storage overhead; durable spool still has no GC either. A metadata-proven
cache hit establishes content identity, not a fresh availability probe of HF's
blob-download endpoint. New content still exercises that endpoint at both commits.
A missing local snapshot still takes the ordinary full materialization path.
The steady-state profile assumes cache blobs from the preceding publication.
A cold or ephemeral worker must download the baseline once to populate them;
local snapshots are not automatically adopted as cache proofs. Cache persistence
across separate unattended workers is not added here. Cold-cache and non-LFS
fallback costs remain explicit.

## Validation and rollout

`tests/test_verification_cache.py` covers growing-inventory operation counts,
missing/tampered/malformed LFS metadata, metadata batching, corrupted/linked cache
entries, changed commit/repo/path, changed row count, secret rotation and resource
limit changes. `tests/test_batch_publish.py` exercises cached publication followed
by a fresh activation, requires every changed path to have been downloaded at
both destination commits, and verifies missing-proof fallback.

The original, pre-review cache implementation's full suite ran on Python 3.12.13 with
`uv run --locked --extra test python -I -B -m pytest -p no:cacheprovider -q`:
**1,037 passed, 19 skipped**. Shared fake-provider clocks were pinned to the
synthetic planning date to remove unrelated future-observation fixture failures.
The standalone profile CLI also passed an N=3 smoke after disabling Git lazy fetch
and all Git network protocols for baseline source reads.

The independent-review follow-up adds `tests/test_verification_review.py`:
receipt provenance (including no-op commits), conflicting current ownership
fallback, Windows blob/root junctions, honest-LFS/changed-target head checks,
bounded/configurable deterministic sampling, repeated mandatory probes, and
false LFS claims for both selected and retained files. Its targeted Windows run
passed **18 tests with no skips**, including both junction cases. The required
full follow-up suite, using the same command above on Python 3.12.13 with offline
dependency resolution, passed **1,102 tests with 19 skips**.

`tests/test_verification_profile.py` instruments production kernels with the
existing revision-aware fake Hub for N=100/500/2000 distinct one-row Parquet files
and two newly added files. `pytest -s` emits per-phase downloads, SHA-256 bytes
(including local/spool/repeated hashes) and decoded rows. These are synthetic
steady-state counts, not a measured network latency estimate or a complete CLI
benchmark: collection, historical ownership traversal, metadata envelopes,
workspace Git checks and query execution are deliberately excluded. The driver
uses the shared v1/v2 file-verification kernels with a flat synthetic manifest;
v2 shard-resolution overhead is not part of these data-file counts. See the
profile table below for the base-revision comparison and exact assumptions.

Reproduce the base comparison without any other checkout or network. Supply an
existing isolated scratch directory; the tool loads only the explicit trusted
local Git revision and injected fake APIs, never a runtime config:

```sh
uv run --locked --extra test python -I -B tools/profile_verification.py --baseline 8fe661a1b5a06e970f1e32b631fa1e085b66fbe4 --work-dir /absolute/isolated-scratch
```

## Offline phase profile

The tables below are the original **sampling-disabled (K=0)** cache-kernel
measurements, retained as historical evidence. The profile fixture explicitly
sets K=0 to keep these operation-count assertions isolated. Production now
uses K=2: add up to two forced downloads to each `verify` phase below (baseline,
staging, public, and activation pinned), but not to delta planning/freezing/head
checks. Actual extra hashing includes sampled file bytes and deterministic
ranking inputs; these old hash byte totals are not presented as measurements
of the sampled default.

N is the resulting **data-file** inventory, with N-2 unchanged files and two
new files. Every file has distinct synthetic bytes and one decoded row. The
following count formulas describe the exercised kernels; they are not a full
CLI latency model. `D` counts force-download calls and `R` counts decoded rows,
including local partition validation and decoded secret scans (not footer reads).

| Phase | Before D | After D | Before R | After R |
|---|---:|---:|---:|---:|
| publish.local-pre | 0 | 0 | N | N |
| publish.baseline-verify | N-2 | 0 | N-2 | N-2 |
| publish.baseline-freeze | N-2 | 0 | 0 | 0 |
| publish.stage-plan | N-2 | 0 | N | 2 |
| publish.public-plan | N-2 | 0 | N | 0 |
| publish.spool-freeze | 0 | 0 | 0 | 0 |
| publish.spool-replay (twice) | 0 | 0 | 2N | 0 |
| publish.stage-commit | N-2 | 0 | 2N | 0 |
| publish.stage-verify | N | 2 | N | 0 |
| publish.public-commit | N-2 | 0 | 2N | 0 |
| publish.public-verify | N | 2 | N | 0 |
| publish.local-post | 0 | 0 | N | N |
| activate.local | 0 | 0 | N | N |
| activate.pinned | N | 0 | N | N |
| activate.current-head | N | 0 | N | 0 |
| **Publication subtotal** | **8N-12** | **4** | **13N-2** | **3N** |
| **Activation subtotal** | **2N** | **0** | **3N** | **2N** |

A zero decoded-row count for staging/public verification does **not** skip
new-file downloads or row comparisons: it reuses the invocation's hash-bound
successful schema/secret scan and actual row count from frozen-payload inspection.
Activation deliberately starts without these decoded receipts. SHA-256 byte
counts include repeated admission/cache/spool/inspection-key hashing, so they
must not be confused with unique dataset bytes.

Measured SHA-256 input bytes per phase, **before → after**, comparing the exact
base writer at `8fe661a1b5a06e970f1e32b631fa1e085b66fbe4` with this implementation:

| Phase | N=100 bytes | N=500 bytes | N=2000 bytes |
|---|---:|---:|---:|
| publish.local-pre | 888,700 → 888,700 | 4,443,500 → 4,443,500 | 17,774,000 → 17,774,000 |
| publish.baseline-verify | 883,201 → 2,625,053 | 4,486,001 → 13,337,453 | 17,996,501 → 53,508,953 |
| publish.baseline-freeze | 870,926 → 1,741,852 | 4,425,726 → 8,851,452 | 17,756,226 → 35,512,452 |
| publish.stage-plan | 0 → 2,630,552 | 0 → 13,294,952 | 0 → 53,286,452 |
| publish.public-plan | 0 → 2,630,552 | 0 → 13,294,952 | 0 → 53,286,452 |
| publish.spool-freeze | 1,777,400 → 1,777,400 | 8,887,000 → 8,887,000 | 35,548,000 → 35,548,000 |
| publish.spool-replay | 1,808,202 → 3,585,602 | 9,041,002 → 17,928,002 | 36,164,002 → 71,712,002 |
| publish.stage-commit | 0 → 3,519,252 | 0 → 17,738,452 | 0 → 71,060,452 |
| publish.stage-verify | 901,223 → 2,714,171 | 4,504,023 → 13,426,571 | 18,014,523 → 53,598,071 |
| publish.public-commit | 888,700 → 4,407,952 | 4,443,500 → 22,181,952 | 17,774,000 → 88,834,452 |
| publish.public-verify | 901,215 → 2,714,163 | 4,504,015 → 13,426,563 | 18,014,515 → 53,598,063 |
| publish.local-post | 888,700 → 888,700 | 4,443,500 → 4,443,500 | 17,774,000 → 17,774,000 |
| activate.local | 888,700 → 888,700 | 4,443,500 → 4,443,500 | 17,774,000 → 17,774,000 |
| activate.pinned | 901,215 → 2,678,615 | 4,504,015 → 13,391,015 | 18,014,515 → 53,562,515 |
| activate.current-head | 888,700 → 2,666,100 | 4,443,500 → 13,330,500 | 17,774,000 → 53,322,000 |

| N | Scope | Downloads before → after | SHA-256 bytes before → after | Decoded rows before → after |
|---:|---|---:|---:|---:|
| 100 | publish kernels | 788 → 4 | 9,808,267 → 30,123,949 | 1,298 → 300 |
| 100 | activate kernels | 200 → 0 | 2,678,615 → 6,233,415 | 300 → 200 |
| 500 | publish kernels | 3,988 → 4 | 49,178,267 → 151,254,349 | 6,498 → 1,500 |
| 500 | activate kernels | 1,000 → 0 | 13,391,015 → 31,165,015 | 1,500 → 1,000 |
| 2000 | publish kernels | 15,988 → 4 | 196,815,767 → 605,493,349 | 25,998 → 6,000 |
| 2000 | activate kernels | 4,000 → 0 | 53,562,515 → 124,658,515 | 6,000 → 4,000 |

Local hashing increases, deliberately. The eliminated work is repeated remote
transfer and repeated decoded scans, not all verification I/O. These counts do
not include initial warming, source collection, ledger traversal, promotion-intent
construction, physical metadata envelopes or journal-document persistence.

The orchestrator must independently review these changes and run a separately
authorized real-data smoke before production adoption. Fake tests grant no API,
HF, credential, publication or schedule authorization.
