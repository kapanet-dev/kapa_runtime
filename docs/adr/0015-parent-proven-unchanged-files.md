<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# ADR-0015: Prove unchanged files of a fresh S commit from parent evidence

> **적용 범위:** S 레이아웃 게시에서 새로 만든 목적지 커밋을 확인할 때, 부모 커밋에서 이미 검증한 바이트와 같은 경로는 고정 커밋 메타데이터로 증명하고 바뀐 경로만 내려받는 설계다.
>
> **주의:** 신뢰 가정은 ADR-0011 3항과 같다. 메타데이터가 없거나 어긋나면 기존 전체 바이트 비교로 돌아가며 결과 코드와 수리 동작은 바뀌지 않는다. 운영 전환 승인이 아니다.

**Status:** Implemented; amended by [ADR-0017](0017-integrity-review-repair-evidence.md); supervised rollout pending

**Date:** 2026-12-12

**Amends:** [ADR-0014](0014-resumable-publication-receipts.md) "What did not
change" — "A fresh commit is still fully downloaded once at each destination
commit". ADR-0011 item 2 (new content is downloaded at each destination commit)
is **not** changed.

## Context

The publish-speedup cost model (orchestrator design note, runtime `ebfa916`)
found that an uninterrupted S publication downloads about **2N** files for an
N-file tree although a daily batch changes only Δ ≤ 80 paths: `_commit` adopts
every fresh destination commit with `_verify_inventory_bytes`, a sequential
`force_download` of the whole tree, and the following `checked()` pass is run
twice on the same commit. The parent of that commit was already verified in the
same journal (`_baseline` → `{phase}_restore`, or a verified-pass receipt for a
cleanup parent), and every unchanged path keeps exactly those bytes.

## Decision

1. **Unchanged set from frozen journal evidence.** For an S `_commit` adoption
   that is not a confirmed damaged head and has no ADR-0014 pass receipt, the
   parent's verified inventory is taken from the journal only: the frozen
   `{phase}_restore` inventory when the phase parent is the baseline head, or a
   frozen inventory (`inventory`/`overlaps[phase]`) whose digest is named by a
   verified-pass receipt for that exact repo and parent commit. A path is
   *unchanged* when its expected SHA-256 equals that frozen parent digest.
   Without such evidence (repair, undo, foreign parents) adoption is exactly as
   before.
2. **Metadata for unchanged paths, bytes for everything new.** The commit's tree
   must enumerate exactly the expected paths. Batched (≤100) pinned metadata must
   report, for every unchanged LFS/Xet path, the expected size and SHA-256.
   Changed paths, paths without LFS metadata and K deterministic forced samples
   (ADR-0011 item 8 ranking, `full_download`) are read as bytes at the new commit
   and compared with the frozen payload. Changed bytes are therefore still
   downloaded once at each destination commit, which issues the exact-commit
   download receipt that `verify` reuses.
3. **Any doubt takes the old path.** A missing or incomplete metadata batch, a
   size or SHA-256 disagreement, an unexpected tree or a byte difference runs the
   unchanged `_verify_inventory_bytes` comparison. Its `InventoryMismatch`
   (confirmed/unconfirmed), `damaged_sha`, forward repair and operator-stop
   outcomes are identical.
4. **`verify` uses trusted evidence for current paths only.** `checked()` passes
   as `previous_files` the journal's retained ledger owner entries plus the
   complete inventory of the trusted (ledger-digest-bound) S parent manifest,
   both limited to the paths of the verified inventory. Unchanged paths then use
   the ADR-0011 item 3 shortcut (hash, rows and schema must match; conflicting
   entries disable it for that path only; bytes are re-hashed locally from the
   cache/spool and inspected in this invocation), and deleted paths are not
   demanded as retained files (`retained_file_missing`). The S selection
   resolver read uses the same shortcut when every prior entry for that
   selection file names its manifest digest.
5. **One pass per commit.** A non-migration publication verifies the staging
   commit once (overlap and selected trees are identical) and the public commit
   once with its final envelope. Migration keeps both envelopes. Pass receipts
   are recorded by the remaining call exactly as before.
6. **Receipt revocation is digest-bound.** Contradictory LFS metadata deletes a
   persisted download receipt only when the receipt names the same SHA-256 that
   was being proven; a stale caller with another expected digest no longer
   erases a valid receipt.

## Trust argument

This is the trust assumption ADR-0011 item 3 already accepts for unchanged
files: HF's authenticated pinned `lfs.sha256` for an exact commit describes the
bytes served there. No new byte is accepted on metadata alone: every changed
path is downloaded and hashed at the new destination commit, and every
unchanged path's bytes were downloaded and hashed at its parent in this journal
(or in an earlier publication covered by the same ADR-0011 rule) and are hashed
again locally before inspection. A hostile writer able to forge consistent
pinned LFS metadata for an unchanged path is outside the guarantee, as in
ADR-0011; the K forced samples remain diagnostic probes. Option (d) of the
design (metadata only for all LFS paths) stays rejected, and public reuse of
staging bytes (option (e)) is **not** adopted: it would change ADR-0011 item 2
and needs owner approval.

## Consequences

- Uninterrupted publication downloads Δ + non-LFS + samples at each destination
  commit instead of N; see the profile in `tests/test_verification_profile.py`.
- `.gitattributes`, selection-file resolver reads at the parent, and delta
  planning reads are unchanged (later PRs of the design).
- A cold runner without cached blobs still downloads unchanged files once when
  `verify` cannot read them from the cache or spool.

## Validation

`tests/test_layout_s_resume.py` (fresh-run downloads limited to changed,
non-LFS and sampled paths; forged LFS metadata on an unchanged path takes the
byte path and is repaired; remote byte tampering of an unchanged path under
honest-looking metadata is caught by the forced sample and repaired; every
kill/resume point), `tests/test_verification_receipts.py` (digest-bound
revocation) and the S profile in `tests/test_verification_profile.py`.
