<!-- SPDX-License-Identifier: GPL-3.0-only -->
# ADR-0013: Sharded continuation-state packs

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

- `blobs[blob_sha256] = {pack, offset, length, sha256}`;
- `packs[pack_path] = {sha256, size}`;
- `digest = SHA256(canonical JSON({files, blobs, packs}))`.

Packs are raw concatenations, without archive headers, decompression or embedded
filenames. Their paths are `blobs/ab/cd/<pack_sha256>.pack`, with prefixes taken
from the pack SHA-256. Both raw pages **and Parquet**, plus all other allowed
continuation files, go into packs. Each distinct blob is stored once per index;
multiple file paths can reference it. Sort new blob hashes to make pack contents,
offsets and boundaries deterministic. Target 64 MiB per pack; a single larger
file gets its own pack, never exceeding the existing 256 MiB per-file cap.
Normally a daily run adds one pack; a large run can add several. Reuse packs from
the current index for unchanged blobs rather than repacking all historical raw
and Parquet bytes each day. Mutable files can leave unused ranges in live packs.

Pull pins the index and every pack to one commit, validates the complete mapping
(including types, canonical paths, digest, duplicate keys, casefold collisions,
bounds and non-overlapping ranges), checks each pack's size/hash, and checks
**every restored blob's own size/hash**. A valid pack hash alone never validates
an offset or file. Push binds reused ranges to local bytes too: a fully occupied
pack is reconstructed by incremental hashing of local ranges and compared with
its content address; sparse packs require a full pinned download and comparison
of every live range. Pinned LFS metadata still proves the remote pack identity
under ADR-0011, with full-download fallback. Sparse-pack verification can therefore
cost more network I/O until explicitly compacted. SQLite backup/integrity checks,
secret scanning on the original file types before packing, private visibility,
STOP/pending, path/link checks and
`-journal`/`-wal`/`-shm` exclusions are unchanged.

### Bounded commits and retry

Every state commit has at most **90 operations**. Add missing packs in bounded
commits, each guarded by expected head and HF `parent_commit`. Publish the index
in a separate **last** commit, only after all referenced packs exist and have
been verified. No push deletes old content. Every intermediate head therefore
still has the previous complete index (or no index during initial setup).

After each acknowledged commit, check head and atomically advance a local
transfer checkpoint. The checkpoint is outside bundled roots and tracks the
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
to 2 GiB, so sparse packs cannot cause unbounded download amplification. A sparse
state near this bound must be explicitly repacked. Packing removes the one-HF-
file-per-observation growth, **not** local file-count/index/ledger growth; the
100,000-file or 16 MiB index limit may still require reviewed archival near or
before the 13.7-month projection. No evidence is pruned to meet a limit. Account
for both local payloads and packing buffers in memory and temporary disk budgets.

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
