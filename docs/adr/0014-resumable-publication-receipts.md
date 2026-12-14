<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# ADR-0014: Resumable publication — verified-pass and download receipts

> **적용 범위:** S 레이아웃 게시와 비공개 상태 전송이 중단된 뒤 같은 명령으로 재개할 때, 이미 검증한 원격 상태를 파일 단위로 다시 내려받지 않도록 검증 근거를 남기는 설계다.
>
> **주의:** 근거는 정확한 저장소·커밋·경로·SHA-256에만 묶인다. HEAD가 다르거나 근거가 없거나 메타데이터가 어긋나면 기존 전체 검증 절차를 그대로 따른다. 운영 전환 승인이 아니다.

**Status:** Implemented; independent review and supervised rollout pending

**Date:** 2026-12-12

**Amends:** [ADR-0011](0011-pinned-verification-cache.md) items 2 and 5
(download receipts were invocation-only) and the ADR-0013 transfer checkpoint
rule (a lost post-commit checkpoint always refused).

**Amended by:** [ADR-0015](0015-parent-proven-unchanged-files.md) — a fresh
destination commit is no longer fully downloaded: paths unchanged since the
journal-verified parent are proven by pinned metadata; changed, non-LFS and
sampled paths are still downloaded once.

## Context

On 2026-12-12 a reboot interrupted the daily publication. The resumed process
held no evidence of what it had already verified, so it re-downloaded the whole
cumulative inventory file by file (about 3.4 s per file, more than ten hours).
The audit in the orchestrator workflow found the same shape in the S candidate:
`_commit` re-ran `adopt()` → `_verify_inventory_bytes` (a full download) on every
resume, and `VerificationSession` receipts lived only in memory. State transfer
stopped with `state_parent_changed` when killed between `create_commit` and the
post-commit checkpoint, requiring manual reconciliation.

The trust model of ADR-0003/0007/0008/0011 is unchanged: one trusted operator,
a serialized local writer, a trusted ledger, untrusted remote payloads and
untrusted disposable cache files. Git commits are immutable: bytes served at an
exact `(repo, commit, path)` cannot change.

## Decision

1. **Persisted exact-commit download receipts.** When a `VerificationSession` is
   bound to the held state ledger, every download whose bytes matched the trusted
   expected SHA-256 also writes `verified_downloads(repo_id, commit_sha, path,
   sha256, size)`. A later invocation may treat that row as the same
   exact-commit download receipt ADR-0011 already issues in memory. It never
   covers another commit, repository or path, and LFS-proven (unchanged) reads
   never create one. Conflicting pinned LFS metadata deletes the row. Rows are
   kept for the six most recently recorded commits per repository.
2. **Bytes are still checked locally on every use.** A receipt only removes the
   network transfer. Bytes come from `cache/verified-content` or, read-only, from
   the content-addressed `publication-spool`, and each read is bounded and
   SHA-256-checked. Missing or corrupt blobs fall back to the ordinary download.
   Secret/schema/row inspection results are still never persisted; every
   invocation re-inspects (ADR-0011 item 5 is unchanged for scan evidence).
3. **Verified-pass receipts in the S journal.** After `checked()` (full pinned
   `verify`) passes at commit X and the report's complete verified tree equals
   the written inventory, the journal records
   `{phase, repo, sha: X, inventory_digest}` in `verified_receipts`
   (digest of the sorted `{path: sha256}` map). On resume, `_commit` adopts a head
   with a receipt only if the journaled phase SHA equals the current head **and**
   a receipt names that repo, commit and exact inventory. Then `adopt()` performs
   `_verify_inventory_metadata`: complete tree enumeration plus batched
   (≤100 paths) pinned metadata; LFS/Xet paths must report the expected SHA-256
   and size, and paths without LFS are compared by bytes (download receipts
   first). Any missing proof or disagreement runs the unchanged full physical
   comparison, which keeps its `InventoryMismatch`/repair/stop outcomes.
   Without a receipt, or when the head differs, adoption is exactly as before.
4. **Resolver reads use the same receipts.** S `verify` resolves selection files
   whose SHA-256 is in the manifest through the session, so the resolver read and
   the later file check share one exact-commit download.
5. **State transfer adopts its own unrecorded commit.** If the checkpoint names
   parent P and the head H differs, H is adopted only when: H's first parent is P,
   H carries the transfer's commit title, the P→H change has exactly one of this
   writer's shapes (content-addressed packs added, the index alone, or managed
   packs deleted by GC), every added pack belongs to the resumed plan, a changed
   index equals the resumed plan's index, and GC deletions are unreferenced by the
   current index. Added packs are then content-verified as reused packs.
   Every other divergence still refuses with `state_parent_changed`.
6. **GC adopts its own unrecorded re-sign.** *(Amendment 2026-12-13.)* GC
   re-signs an index still authenticated for the historical repository ID by
   replacing only its MAC. If that index commit landed but its checkpoint did
   not, the GC resume adopts it only when, in addition to item 5's parent,
   title and single-commit checks, the change is the index alone, the parent
   index authenticates only under the historical ID, and the landed index is
   byte-for-byte `sign(parent_body, key, repo)`. Push modes never adopt a
   deletion, GC never adopts added packs, and any other index (different bytes,
   still legacy-signed, mixed with packs, or resumed as push) refuses with
   `state_parent_changed`.
7. **Resumed push reuses its base receipt's ranges.** *(Amendment 2026-12-13.)*
   The first transfer checkpoint records `base`, the exact parent receipt
   `{repo, head, index_digest}` the transfer started from, and every later
   checkpoint carries it unchanged until finalization. On resume (recorded or
   adopted head), if `base` equals the unchanged local receipt, the reused
   ranges of that verified index are trusted for each pack whose (pack, offset,
   length, SHA-256) ref and pack entry are identical. The pack's content
   SHA-256 is still proven at the current head by pinned LFS metadata or one
   download — never the exact-head blob-id shortcut. If the index moved (the
   index commit landed), the base index is re-read at the base head and must
   pass the HMAC check and equal the receipt digest. Any doubt (no `base`,
   changed receipt, invalid base index or MAC) takes the unchanged full range
   comparison. GC still streams every referenced range before deleting.

## What did not change

- Head/parent CAS, visibility checks, `_require_head`, markers, ownership,
  tombstones, caps, forward repair and operator-stop semantics.
- A fresh commit is still fully downloaded once at each destination commit (*superseded by ADR-0015: only changed, non-LFS and sampled paths*); the
  in-process `adopt()` download is that single read, and `verify` reuses it
  (no duplicate transfer). It is now persisted, so it is not repeated on resume.
- `.gitattributes`, coverage shards and non-S (v2) paths keep their reads.
- Forced sample probes (ADR-0011 item 8) still bypass receipts.

## Consequences and costs

- A resume after a recorded receipt performs metadata calls and local hashing
  instead of a full download; a resume after an unrecorded commit downloads that
  commit once (first verification) and nothing already verified.
- The ledger gains one row per downloaded file per recent commit (pruned) and a
  `CREATE TABLE IF NOT EXISTS` on first bind. There is no `user_version` change;
  existing state DBs gain the table lazily and older runtimes ignore it.
- Receipts trust the local ledger, as the journal already does. A stolen ledger
  writer is outside the model (ADR-0008).
- Remaining costs: `.gitattributes` and non-S resolver reads; a cold runner with
  no ledger receipts and no blobs downloads once.

## Validation

`tests/test_verification_receipts.py` (persistence across sessions, exact-commit
scope, revocation on contradictory metadata, spool fallback, corrupt blobs,
pruning, closed ledger), `tests/test_layout_s_resume.py` (kill before/after
each commit and after each receipt; same final trees and ledger, no duplicate
commit, no re-download of receipted commits, moved head still stops, changed
remote content takes the full comparison), and the state-transfer adoption
tests in `tests/test_state_sharding.py`/`tests/test_state_resume.py`,
`tests/test_state_gc_resume.py` (kill after the re-sign and after a following
delete; foreign/legacy/mixed/non-migration index commits and a push-mode resume
still refuse) and `tests/test_state_resume_ranges.py` (kill after the pack and
after the index commit, with and without HMAC and LFS metadata; no range
re-stream, pack hash still proven, changed receipt/bad base MAC/missing `base`
fall back).
The T4 golden was regenerated because Hub/SQLite traces changed (see
[T4 baseline](../T4-APARTMENT-BASELINE.md)).
