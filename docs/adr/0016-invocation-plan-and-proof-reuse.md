<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# ADR-0016: Reuse one invocation's delta plan, logical proof and pinned metadata; fetch-only parallel downloads

> **적용 범위:** S 레이아웃 게시 한 번 안에서 같은 부모 커밋·같은 동결 인벤토리의 delta 계획, 같은 내용의 S 논리(행 단위) 검증, 같은 고정 커밋의 트리·메타데이터를 다시 계산하거나 다시 읽지 않는 설계다.
>
> **주의:** 기억은 한 번의 호출 안에서만 유지되고 저장되지 않는다. 새 바이트는 여전히 목적지 커밋마다 내려받으며(ADR-0011 2항), 근거가 없거나 어긋나면 기존 바이트 경로를 따른다. 운영 전환 승인이 아니다.

**Status:** Implemented; amended by [ADR-0017](0017-integrity-review-repair-evidence.md); supervised rollout pending

**Date:** 2026-12-13

**Amends:** [ADR-0011](0011-pinned-verification-cache.md) item 3 (delta
planning read parent bytes for every unchanged path) and item 5 (only decoded
secret/schema/row evidence was reused in memory);
[ADR-0015](0015-parent-proven-unchanged-files.md) "Consequences" (delta planning
reads were unchanged).

## Context

After ADR-0015 an uninterrupted S publication downloads about Δ per destination
commit, but the publish-speedup cost model (orchestrator design note, PR2) still
found redundant work in one invocation:

- the preview delta plan and the commit's `_replace_files` each recomputed the
  same plan and downloaded the parent bytes of every changed path (Δ_mod × 4);
- the full S row-level proof (`layout_s.verify`: current-view rows, release-pack
  audits, observation chains) ran six times for two distinct contents: local
  before, both parents, both destination commits, local after;
- `_prefetch_metadata` cleared its cache on every call, so the same commit's
  expanded metadata was batched again by baseline verification, delta planning,
  adoption and verification, and each S selection file was preflighted alone;
- `.gitattributes` was force-downloaded on every read without an expected digest.

## Decision

1. **Delta decision from pinned parent metadata (design b).** For a path present
   in the parent tree, valid expanded LFS/Xet metadata (64-hex SHA-256, integer
   size, consistent LFS size) decides the plan: equal SHA-256 and size means
   unchanged, a different SHA-256 means changed. No parent bytes are read for
   either decision. Bytes are still compared for paths without LFS metadata,
   contradictory metadata (same SHA-256, other size), withdrawal-authorized
   paths (the pinned transition check needs the old bytes), the migration
   preview tree, and before refusing an immutable-path conflict (the refusal
   keeps its byte evidence). A changed decision can at worst upload identical
   bytes again; no byte is accepted on this metadata (ADR-0011 item 2 and
   ADR-0015 still read every new byte at each destination commit).
2. **One plan per publication.** An ordinary plan (no repair, withdrawal,
   restoration or preview tree) is remembered by the writer for its invocation,
   keyed by repo, immutable parent commit, exact `{path: sha256}` inventory,
   tombstones and folder deletes. The commit reuses the preview's decision when
   the parent tree it lists is identical to the planned one (that listing may
   come from the per-commit tree cache of item 4: the parent is an immutable
   commit, and the head compare-and-swap below is what guards against change);
   it rebuilds every upload
   operation from the current payloads (source identity rechecked), re-applies
   the commit caps, and keeps `_require_head(parent)` immediately before
   `create_commit`. Head CAS, tombstone, unowned-path, cap and visibility checks
   are unchanged.
3. **Logical verification once per content (g2).** Inside one `publish_s`
   invocation a successful `layout_s.verify` is remembered by the SHA-256 of the
   manifest without `state`, `hugging_face_revisions`, `staging_revision` and
   the `manifests/release.json` file entry, together with the bound
   selection/current/pack `(path, sha256, size)` inventory, the archive flag and
   any query closure. Every byte that proof reads is bound by SHA-256 and size in
   that key, so a pass is a function of it. A repeated call still runs
   `resolve` (manifest validation, metadata budgets, selection) and the callers'
   per-file hash, schema, secret and row checks; only the row-level proof is not
   repeated. Failures are never remembered and nothing is persisted; activation,
   queries and every other entry point start without a memo.
4. **Pinned tree and metadata cache (g3).** A writer caches the well-formed tree
   listing and complete expanded-metadata batches of each full commit SHA for
   its invocation. S `verify` batches the manifest's whole bound inventory
   before resolving selection files. The confirming re-read after an inventory
   mismatch is always a fresh request, so `layout_s_read_inconsistent` and
   `InventoryMismatch(confirmed=True)` keep their meaning; head reads
   (`repo_info`) are never cached.
5. **Receipt-served `.gitattributes` (g4).** When the ledger binds a repository's
   attributes digest, reads pass it as the expected SHA-256 so an exact-commit
   download receipt (ADR-0014) serves repeated reads of the same commit. The
   first read at each commit is still a download, and the actual digest is still
   bound, so a different file refuses as before.
6. **Parent baseline uses its own trusted manifest (as ADR-0015 item 4).** The
   pre-journal baseline `verify` of an S parent passes, besides the ledger
   owners, the complete inventory of the trusted (ledger-digest-bound) S
   manifest it verifies as owner evidence for its current paths. Unchanged LFS
   paths then use the ADR-0011 item 3 shortcut (pinned SHA-256 and size equal the
   trusted digest, bytes re-hashed locally from the verification cache or spool,
   inspected in this invocation, K forced samples) instead of requiring an
   exact-commit *download* receipt, which ADR-0015 no longer issues for
   unchanged paths. Without the shortcut every daily publication re-downloaded
   the whole parent tree at both destinations. A missing local blob still takes
   the download.
7. **One head read at the start of a write.** With an expected parent,
   `_replace_files` checks head and visibility once (`_require_head`) and lists
   the tree of that exact commit, instead of a second `repo_info` through
   `_head_tree`. A delta write drops the separate visibility call because
   `_require_head(parent)` (head and visibility) runs before any acknowledgement
   is persisted and again immediately before `create_commit`.
8. **Scope.** Items 2–5 apply to writers of an S publication invocation
   (`publish_s` enables them); every other writer re-reads each commit as
   before.
9. **Fetch-only parallel downloads (design c).** Sequential byte reads of many
   files (cold cache, missing receipts, fresh-commit changed paths, full byte
   comparison, retained/selected `verify` reads, baseline freeze) use a bounded
   pool: `_HubWriter(..., download_workers=W)`, trusted Python configuration,
   integer **1..8**, default **4** (`hf.DOWNLOAD_WORKERS`). Only
   `hf_hub_download` runs on workers. The pinned size preflight, receipt lookup,
   bounded no-follow read, SHA-256, receipt and ledger write (SQLite is not
   shared across threads), inspection and every decision run on the calling
   thread in request order, so outcomes, error codes and their order equal the
   sequential path; transfers run at most 2W ahead. Queued cache hits stay
   descriptors (proofs checked, blob presence hinted) and their bytes are read
   and hashed only when that request is settled, so at most one settled body
   plus the fetched-but-unread files on disk are held. A 429 cancels queued
   transfers, drains the transfers already running (their results are kept),
   waits the response's Retry-After (0–60 s, otherwise it stops as
   `hub_rate_limited`), and finishes the call one transfer at a time, retrying a
   rate-limited file at most twice (three attempts in total; ADR-0017 aligned
   the code, which had allowed a third retry). Requests for identical bytes
   share one HF cache blob, so a request whose blob an earlier queued request
   is still fetching or reading is transferred only when it is settled
   (ADR-0017). `W=1` is exactly the previous sequential
   path. `force_download=True` is kept (design g5 not adopted): the bounded read
   already re-hashes every byte, but replacing it would let a stale Windows
   snapshot copy stand in for a fresh transfer (see `_check_inventory`), so the
   risk outweighs the saving now that unchanged files are not transferred.

## Trust argument

Item 1 uses only the ADR-0011 item 3 assumption (HF's authenticated pinned
`lfs.sha256` describes the bytes at that commit), and only to decide what to
upload: a false *unchanged* claim leaves the parent file in the new commit, where
adoption and `verify` still check it against the frozen payload (metadata, K
forced samples, or bytes), exactly as for any unchanged path. A false *changed*
claim re-uploads identical bytes. Items 2–5 reuse results computed in the same
trusted process for the same immutable commit and the same hash-bound content.

## Consequences

- Uninterrupted publication: the parent baseline reads only its K samples and
  non-LFS files when the cache holds the parent blobs; parent-byte downloads in
  planning disappear; the commit stage performs no plan downloads; the expanded metadata of each commit
  is read once per writer (≈ ⌈N/100⌉ at each parent and each new commit); the
  S row-level proof runs twice (candidate content and parent content).
- Metadata calls still include per-commit head checks and `.gitattributes`
  preflights; non-LFS paths (`README.md`, `manifests/release.json`,
  `.gitattributes`) are still read as bytes at each commit.
- A changed path whose parent metadata lies cannot be detected at planning time
  any more; it is detected at adoption/`verify` of the new commit as before.

## Validation

`tests/test_parallel_fetch.py` (bounded configuration, four concurrent transfers
under simulated latency for a ≥3× simulated cold-cache speedup, identical reports
and error order when transfers complete out of order, receipts/ledger on the
calling thread, 429 Retry-After with concurrency 1 and bounded retries),
`tests/test_layout_s_speedup.py` (plan reuse with identical operations, no
planning downloads, byte fallback without LFS metadata, immutable conflict
still confirmed by bytes, logical proof count, metadata/tree reuse and fresh
re-list on mismatch, receipt-served `.gitattributes`), the S profile in
`tests/test_verification_profile.py`, and the unchanged resume/kill, receipt,
recovery, integrity and round suites.
