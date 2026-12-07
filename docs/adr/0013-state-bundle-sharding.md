<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# ADR-0013: Sharded continuation-state packs

> **적용 범위:** 다음 수집을 재개하는 데 필요한 비공개 상태 파일을 여러 팩에 나눠 저장하고 복원하는 설계다.
>
> **주의:** 공개 거래 자료의 배치 방식과는 별개다. 구현 여부와 운영 도입 여부를 구분하고, 용량 추산을 서비스 보장 한도로 해석하지 않는다.

**Status:** Implemented; independent review and supervised rollout pending

**Date:** 2026-11-15

## Context and numbers

Each observation adds at least one sanitized raw page and one Parquet file.
At 120 observations/day this is at least 240 unique blobs/day, excluding ledger,
policy, journals and metadata. HF guidance is fewer than 10,000 entries/folder,
fewer than 100,000 files/repository and roughly 50–100 operations/commit. The
commit HTTP timeout is 60 seconds. Flat `blobs/<sha256>` reaches 10,000 in 41.7
days and 100,000 in 416.7 days (13.7 months); ordinary daily commits already
exceed 200 operations. These are planning assumptions, not newly measured HF
limits or a throughput guarantee.

Using 365 days/year, the unbounded blob projection is:

| Years | Blobs | Average per one-byte prefix (256) | Average per two-byte prefix (65,536) | Packs at one/day |
|---|---:|---:|---:|---:|
| 1 | 87,600 | 342.2 | 1.34 | 365 |
| 5 | 438,000 | 1,710.9 | 6.68 | 1,825 |
| 10 | 876,000 | 3,421.9 | 13.37 | 3,650 |

SHA-256 prefixes are approximately uniform, not a worst-case distribution
proof. One byte would suffice for this projection, but two bytes give substantial
headroom for retries, metadata and additional services: at most 256 child
prefixes per directory and about 13.37 objects/leaf even at the hypothetical
10-year *unpacked* volume. Actual pack volume is much smaller. These projections
do not authorize exceeding the existing logical-state limits.

## Decision

### Format and packing

Write only `kapa-state/2`, read both v1 and v2. The v1 index remains unchanged:
`files[path] = {sha256, size}`, with blobs at `blobs/<sha256>` and a digest of
`files`. V2 retains that file map and adds:

- `blobs[blob_sha256] = {pack, offset, length}`, where `pack` is a zero-based
  integer ordinal (not a boolean) into the pack list; the key already is the
  blob hash, so there is no redundant `sha256` field;
- `packs = [{sha256, size}, ...]`, ordered by canonical pack path; derive each
  path from its hash rather than repeating long paths per blob;
- `digest = SHA256(canonical JSON({files, blobs, packs}))` of the wire maps/list.

Readers also accept the pre-review expanded v2 map (`packs[path]`, blob entries
with repeated path/hash), verifying its original digest before normalization.
Only the compact layout is written. Upgrading old v2 readers is required too;
this is a pre-rollout format refinement, not a claim that old binaries can read
new heads.

Packs are raw concatenations, without archive headers, decompression or embedded
filenames. Their paths are `blobs/ab/cd/<pack_sha256>.pack`, with prefixes taken
from the pack SHA-256. Both raw pages **and Parquet**, plus all other allowed
continuation files, go into packs. Each distinct blob is stored once per index;
multiple file paths can reference it. Sort new blob hashes to make pack contents,
offsets and boundaries deterministic. Target 64 MiB per pack; a single larger
file gets its own pack, never exceeding the existing 256 MiB per-file cap.
Pack immutable observation evidence (`accumulation/data/observations/` and
`accumulation/raw/`) separately from **all other paths**, conservatively mutable:
ledger, policy, daily files, manifests, staging and frozen metadata. A hash shared
by both classes belongs to the mutable class. Normally a daily run adds one
evidence pack and one mutable pack; a large run can add several. Reuse unchanged
evidence packs instead of repacking history. At one evidence + one mutable pack
per day, gross additions are 730/3,650/7,300 packs over 1/5/10 years; the table's
one-pack column is per stream, not the revised total. Old unreferenced mutable
packs remain in the repository until explicit GC.

Automatically repack a mutable pack's remaining live bytes when its dead-byte
fraction reaches **25%**, or when retaining sparse mutable packs would exceed
the physical 2 GiB cap. Thus retained mutable-pack dead bytes are less than one
third of live mutable bytes. Legacy mixed packs are split once. All repacking
uses only already-scanned local bytes, respects every size/index/operation cap,
and publishes the index last; failures keep the old index. This is automatic
**compaction, not deletion**. Immutable sparse packs still need explicit repack
if evidence was removed under a separately approved archival policy.

Pull pins the index and every pack to one commit, validates the complete mapping
(including types, canonical paths, digest, duplicate keys, casefold collisions,
bounds and non-overlapping ranges), checks each pack's size/hash, and checks
**every restored blob's own size/hash**. A valid pack hash alone never validates
an offset or file. Push binds reused ranges to local bytes too: a fully occupied
pack is reconstructed by incremental hashing of local ranges and compared with
its content address. Pull and successful push record **repo, exact head and
verified index digest** in the local receipt. When all three match, the range map
is already proven, so sparse reuse needs no additional range download; each local
file is still freshly hashed/scanned. Legacy receipts, changed digest/head and
unproven checkpoint resumes take the full pinned range-verification fallback.
Pinned LFS metadata still proves remote pack identity under ADR-0011. For ordinary
non-LFS git objects, a matching verified bundle receipt supplies exact-head
identity proof, provided pinned metadata has the expected size and a full git
blob OID. The git SHA-1 is never substituted for a SHA-256; the prior index-bound
verification plus immutable commit identity supplies the proof. Contradictory
size/LFS claims refuse even with a receipt; malformed/ambiguous metadata and
unbound legacy receipts take full-download fallback. This explicitly trusts the
local receipt and HF commit immutability, not a hostile server changing bytes
behind an unchanged SHA. Ordinary daily push payload downloads therefore stay
O(new packs) for both LFS and ordinary git storage, not O(history), while metadata
requests and local hashing remain O(history). New uploads always
require full pinned downloads. SQLite backup/integrity checks, original-file
secret scanning, private visibility, STOP/pending and path/link checks remain.
Lock names and `-journal`/`-wal`/`-shm` exclusions now compare with `casefold()`.

### Bounded commits and retry

Every state commit has at most **90 operations**. Add missing packs in bounded
commits, each guarded by expected head and HF `parent_commit`. Publish the index
in a separate **last** commit, only after all referenced packs exist and have
been verified. No push deletes old content. Every intermediate head therefore
still has the previous complete index (or no index during initial setup).

After each acknowledged commit, validate the returned full OID and immediately
atomically advance the local transfer checkpoint **before** the post-commit head
check. A concurrent writer still causes refusal, but cannot erase the acknowledged
OID from recovery evidence. The checkpoint is outside bundled roots and tracks the
repo, confirmed head and operation mode. Retry the same push on the same local
root: deterministic pack names and pinned size/hash comparisons skip completed
uploads, then the index is committed last. Initial pushes can resume only their
own checkpoint, not adopt an arbitrary existing index. Finalization updates the
ordinary parent receipt before removing the checkpoint. A resumed invocation
may rescan local state, including a newly written STOP; unreferenced earlier packs
remain harmless and are eligible for explicit GC.

A concurrent head change always refuses. In particular, if HF commits but the
response or local checkpoint write is lost, the unknown head is **not** silently
adopted. This ambiguous-acknowledgment case requires operator investigation and
a fresh pinned pull to a separate empty root; preserve the original local state
for reconciliation. The protocol guarantees safety and idempotent retry from
confirmed boundaries, not a distributed transaction or unconditional crash
recovery. A killed process can also leave the existing transfer lock; prove no
writer remains before removing it. Actions serialization is still required.

### Migration, bounds and deletion

A push based on a legacy v1 index performs a one-time repack of the current local
state into v2. Old flat blobs remain until explicit GC. Existing clients can read
the old index at pinned history, but **v1-only clients cannot read the new head**;
upgrade all writers/readers together. An operator can compact v2 with
`state push --repack`, under the same index-last protocol.

Keep the 256 MiB logical file cap, **2 GiB logical bytes**, **100,000 logical
files**, and **16 MiB encoded index**. Also bound the sum of referenced pack sizes
to 2 GiB, so sparse packs cannot cause unbounded download amplification. Mutable
ranges compact automatically as above; immutable sparse state may still require
explicit repack. Packing removes remote per-observation file growth, **not**
logical file/index/ledger growth. No evidence is pruned to meet a limit.

The review's reproducible 1,002-file synthetic long-path inventory measures
**193.94 B/file (v1), 454.88 B/file (expanded v2), 296.87 B/file (compact v2)**.
At 16 MiB that is about **36,883 files / 154 days / 5.1 months** for expanded v2,
and **56,513 files / 235.5 days / 7.7 months** for compact v2 at 240 files/day.
Compact v2 is about 34.7% smaller, but still reaches the index cap before the
100,000-file ceiling. Results vary with path/offset/ordinal lengths and dedup.
Push/pull return the value-free warning code `state_index_near_limit` at **80%**
of encoded index capacity (this fixture: about 45,210 files / 188 days / 6.2 months).
Plan archival at the warning, not at the misleading 13.7-month file-count horizon.

### Streaming resource model (supersedes the 512 MiB preflight)

The operator reports approximately 124 MB after four batches (95 MB accumulation,
27 MB state and 1.2 MB manifests), growing tens of MB per daily batch. These are
operator-provided figures, not measurements of private data by this change. A
512 MiB aggregate push guard would block unattended persistence within weeks;
that guard and `state_push_memory_budget` are therefore **removed**. The logical
limit remains **2 GiB** and the individual-file/pack limit remains **256 MiB**.

Under the ledger writer lock, take the consistent SQLite backup and freeze each
allowed source into a temporary disk-backed snapshot under
`cache/state-transfer/push-*`. Keep only paths, sizes and digests in memory, not
an inventory of payload bytes. Scan raw bytes in 1 MiB chunks with overlap bounded
by the longest supported secret encoding (including percent-decoded, UTF-16,
hex and base64 matches across chunk boundaries). For Parquet, additionally open
that one staged file, apply the existing runtime schema and advertised expansion
limits, and scan decoded string columns batch-by-batch. No file is packed or
uploaded until all its checks succeed.

Build each pack by streaming frozen files into a temporary pack file while
hashing the blob and pack; verify each frozen blob against its scan digest.
`CommitOperationAdd` receives filesystem paths for packs. Re-hash every pack
immediately before constructing its operation in each commit batch, then verify
the full remote pack at the returned commit before advancing to the index. A
trusted-local-process mutation after the precheck but during SDK path reopening
can still upload an invalid **unreferenced** object; the post-commit hash refuses
before publishing the index. These checks do not promise that no unscanned bytes
ever cross the network under a hostile local writer. Closing that residual
upload window requires immutable OS-backed storage/handles; the existing trusted
single-writer threat model and file permissions remain necessary.

The index instead uses the already-scanned immutable `encoded_index` **bytes**
(at most 16 MiB), not a temporary file path. Download the committed index at its
new exact head and compare both size and SHA-256 with those bytes **before**
recording the parent/index receipt. Failure leaves the checkpoint but never
issues a successful verified receipt. Stream dense reused-range hashing and
unproven sparse-range comparisons too.
New pack downloads and metadata fallbacks use bounded pinned file streams with
size/hash, cache containment, no-link, file-identity and mutation checks. They
never materialize a whole pack in RAM. Receipt-proven sparse reuse keeps its
existing optimization. Delete frozen inputs after range checks, retain pack files
until commits complete, and clean temporary files on success or failure; remove
disposable pack-download cache objects after verification. Ambiguous responses
still require the existing fail-closed recovery; no temporary path is a receipt.

Pull and GC also stream the pack and each indexed range, checking every file's
own size/hash; pull writes only inside its isolated temporary root and installs
nothing until reconstruction and all integrity checks pass. GC discards verified
range chunks. Legacy v1 loose objects use the same bounded streaming path.
Bundle-transfer payload working memory is O(1 MiB buffers / one bounded Parquet
decode batch), not O(total state), for push, pull and GC. Snapshot reconstruction
outside the bundle transfer retains its preexisting per-file limits. Index and
path metadata remain separately bounded by the
16 MiB index / 100,000-file limits; SDK/Arrow/native allocations are not a claimed
whole-process RSS ceiling. A disk-backed fake-HF regression pushes about 20 MiB
using <=512 KiB synthetic files with a 32 MiB logical cap (above the old scaled
8 MiB budget), packs it into objects larger than **15 MiB**, and asserts
tracemalloc peaks below a fixed **8 MiB** bound independently for push, pull and
GC. Whole-pack buffering would therefore fail. It also forbids whole-file reads
of large continuation inputs and requires pack upload paths / index bytes.
The scanner regression covers every start offset from boundary-minus-maximum-
encoded-span through the boundary, using multibyte secrets and percent-encoded
UTF-16, hex and base64 forms. It compares with the whole-buffer scanner and
explicitly demonstrates that a three-byte-overlap mutant produces mismatches.

The trade-off is temporary disk, not a reduced state limit: allow up to two
logical-state copies for frozen inputs plus new packs (at most about 4 GiB), a
SQLite backup (at most 256 MiB), one verified pack download and bounded index
metadata, in addition to the existing source state. Reserve headroom for SDK
cache implementation details. Disk exhaustion fails without publishing an
incomplete index. No recovery evidence is automatically excluded to save space;
see UNATTENDED's accumulation retention guidance.

Check the complete current remote tree against the 100,000-file ceiling before
adding packs; interrupted uploads and old layouts count too. GC can reduce an
already oversized tree without adding files. `state gc` is an explicit operator
command, requires a matching local parent receipt, and deletes only recognized
flat blobs or canonical sharded packs unreferenced by the validated **current**
index. It validates referenced content before deleting and uses the same 90-op
cap and parent-bound commits. Referenced packs (including their dead ranges),
unknown paths, policy and STOP are never deleted. There is no automatic GC.

GC removes current-tree files, not HF history/LFS storage. Older commits may
still reference removed paths in their own trees. Historical storage retention
and repository rollover require a separate operator-approved policy. Neither
packing nor GC supplies an independent authenticity/anti-rollback anchor; the
ADR-0011 pinned-metadata trust boundary and UNATTENDED P3-4 caveat still apply.

## Options and consequences

- Prefix-only loose blobs: fixes folder fan-out but not repo file count or commits.
- Full-state pack each day: bounds file count but repeatedly transfers history.
- Incremental content-addressed packs (chosen): few remote files/operations and
  independent file verification, at the cost of range validation, sparse live
  packs, explicit compaction/GC and multi-commit recovery state.
- Archive compression: rejected; Parquet is already compressed and decompression
  would add expansion limits and random-access complexity.

## Implementation and validation order

1. Define and validate the v2 mapping and deterministic pack layout; preserve v1.
2. Implement pinned pack pull, index-last push/checkpoints, explicit repack/GC.
3. Wire only the state CLI; preserve daily STOP/locking semantics.
4. Exercise fake-HF round trips, corruption, missing objects, migration, capped
   commits, interrupted/resumed writes and concurrent-head refusal.
5. Run the full offline suite, inspect the exact diff/stat, and hand off for
   independent review. No network, real credentials, migration or deployment is
   authorized by these tests. No release writer or pipeline changes are required.
