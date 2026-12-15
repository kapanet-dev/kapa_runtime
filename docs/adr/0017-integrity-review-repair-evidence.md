<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# ADR-0017: Integrity review: repair commits never adopt on damaged-parent evidence; varied samples; remote byte audit

> **적용 범위:** 운영 전환 후보 `f426f2f`에 대한 독립 무결성 검토(F1–F5)의 수정 기록이다. 수리(forward repair)·되돌림 커밋은 손상된 부모의 검증 기록을 근거로 쓰지 않고 전체 바이트를 읽으며, 강제 표본은 용도마다 다르게 고르고, 주기적 전체 원격 바이트 감사 명령을 추가한다.
>
> **주의:** 바뀌지 않은 LFS 파일을 Hub의 고정 `lfs.sha256`으로 증명하는 신뢰 가정(ADR-0011 3항, ADR-0015)은 그대로다. 남은 위험은 아래 "Residual risk"에 적었다. 운영 전환 승인이 아니다.

**Status:** Implemented; supervised rollout pending

**Date:** 2026-12-13

**Amends:** [ADR-0014](0014-resumable-publication-receipts.md) (receipts of a
confirmed-damaged commit), [ADR-0015](0015-parent-proven-unchanged-files.md)
item 1 (which commits may use parent evidence) and item 2 (sample selection),
[ADR-0016](0016-invocation-plan-and-proof-reuse.md) items 2 and 9 (wording,
429 retry count, duplicate-blob transfers).

## Context

An independent integrity review of the cutover candidate `f426f2f` found:

- **F1 (should-fix).** A forward-repair commit R (parent X, X confirmed damaged)
  could be adopted on metadata alone. `parent_evidence` returned X's frozen
  inventory as "verified at the parent" because X's verified-pass receipt from
  before the damage was found still existed; every path of R was classed
  unchanged, so with K=0 (and with probability ≈ 1 − K/N otherwise) the
  re-uploaded bytes were never read at R. ADR-0015 item 1 already said repair
  commits take the old path; the code did not enforce it. The same class: a
  no-op phase commit (its SHA equals the phase parent) later found damaged and
  repaired or undone from `{phase}_restore` could reuse the baseline inventory
  of that same damaged commit.
- **F2 (partial).** The K forced samples could be spent on non-LFS paths, which
  are byte-read anyway; the ranking depended only on repo and commit, so
  adoption, verification and the next publication's baseline read probed the
  same two files of a commit forever; there was no full remote byte audit.
- **F4.** Two tree files with identical bytes share one HF cache blob. With the
  ADR-0016 pool, a second concurrent `force_download` could replace that blob
  while the first request was being read ("Download changed during read", or a
  sharing violation on Windows). ADR-0016 said a rate-limited file is retried
  at most twice; the code allowed a third retry.
- **F5.** ADR-0016 item 2 said the commit reuses a plan when the "freshly
  re-listed" parent tree is identical, but the listing may come from the
  per-commit cache; the RUNBOOK said new content is always downloaded at each
  commit, which is not true on resume with persisted download receipts.

## Decision

1. **No parent evidence for repair, undo or damaged commits (F1).**
   `parent_evidence` returns nothing for `{phase}_repair` and `{phase}_undo`
   commits and for any parent this journal confirmed damaged (`damaged_sha` of
   any record, or `damaged_commits`). `_adopt` additionally refuses the
   ADR-0015 path when the commit is a repair (`repair is not None`). Such a
   commit is adopted by the full byte comparison (`_verify_inventory_bytes`).
2. **The plan's uploads are never "unchanged" (F1b).** Before `create_commit`
   the delta write hands the exact uploaded path list to the journal
   (`record['uploads']`, the union over attempts). Adoption excludes those paths
   from the unchanged set whatever the parent evidence says. An attempted record
   without an upload list (older journals, unknown plans) takes the full byte
   comparison.
3. **Revoke the damaged commit's receipts (F1c).** `prepare_forward_repair`
   first drops the verified-pass receipts of the failed commit, records it in
   `damaged_commits`, and deletes its exact-commit download receipts
   (`verified_downloads` rows and in-memory pins), even when the repair is then
   refused.
4. **Samples only where metadata proves, varied by purpose (F2).** Forced
   samples are drawn only from paths with valid pinned LFS/Xet metadata. The
   deterministic ranking is seeded by repository, commit and purpose: `adopt`
   (fresh-commit adoption), `verify` (publication verify) and `baseline` (the
   next publication's parent baseline verify). K's default stays **2**: raising
   it is not trivial (each sample is a full download per destination commit per
   purpose) and the periodic audit below is the stronger control.
5. **Periodic full remote byte audit (F2).** `kapa-runtime audit-remote --repo
   <id> --revision <sha> [--release-id <id>] [--restart]` downloads every file of
   one exact commit pinned by a trusted published release, hashes it, and reports
   hash mismatches (confirmed by an independent re-download), pinned
   LFS-metadata disagreements, missing and unlisted paths and the
   `.gitattributes` binding. It is read-only (no Hub write, the state ledger is
   held only to resolve the manifest), reuses no receipts or cached blobs, and is
   interrupt-safe through its own progress database
   `cache/remote-audit/<repo>@<sha>.sqlite`. Progress is kept only for an
   interrupted cycle; a completed cycle is followed by a new full cycle. v1/v2
   inventories are resolved from their partition shards plus the historical
   files the publication retained (trusted owners for the audited repository as
   of that publication, the same set activation and rollback verify against;
   the target manifest stays authoritative for its own paths), a ledger-bound
   `.gitattributes` digest (resolved under the repository ID and its pre-rename
   alias as one repository; conflicting, malformed or missing evidence fails
   closed) makes that file required, and the per-path metadata
   a download falls back to is the one compared (malformed LFS metadata is a
   finding, never "no LFS"). The RUNBOOK schedules it weekly for
   the live pins and monthly for older served revisions.
6. **Same-blob transfers are serialized; 429 retries match the ADR (F4).** In
   the pool, a request whose blob identity (LFS SHA-256, else git blob id, else
   expected digest) equals an earlier request still queued or being read is not
   submitted to a worker; it is transferred on the calling thread when settled,
   after the earlier read. A rate-limited file now gets at most
   `RATE_LIMIT_RETRIES = 2` retries (three attempts).
7. **Interactions of sampling, metadata fallback, cache hits, shared blobs and
   cleanup (Codex re-review).** One rule each, so the paths stay consistent:
   - *Fallback metadata is kept.* When the batched metadata read fails or is
     incomplete, the per-path entry a download falls back to is stored in the
     writer's per-commit metadata (`_metadata`, `_ensure_metadata`). Adoption,
     `verify` sampling, blob identity and the audit's LFS comparison therefore
     use the same entry, and a fallback LFS proof can never serve cached bytes
     for a path that was excluded from the K forced samples.
   - *Shared blobs are removed by their last user.* Every cleanup inside the
     pool (failed preflight, failed read, `release=True`) keeps a blob that an
     outstanding prepared request shares; only that path's own snapshot entry
     goes. `release=True` (used by `audit-remote`) cleans each file inside the
     pool right after its bytes are read and before any later same-blob request
     is submitted, instead of leaving cleanup to the caller after a later
     duplicate may already be in flight.
   - *Cache hits that vanish and 429 drains keep the serialization.* A queued
     cache hit whose blob disappears falls back to a transfer on the calling
     thread, and a cancelled (rate-limited) transfer does the same; in both
     cases a same-blob request was never submitted concurrently.
   `state_bundle.py` also calls `_clean_download`, but sequentially and outside
   the pool, so it is unaffected (and it is outside this change).
8. **Documentation (F5).** ADR-0016 item 2 now says the parent listing may come
   from the per-commit cache and the head CAS is the guard; the RUNBOOK states
   the resume exception (persisted download receipts) and the revocation above.

## Residual risk

- **Hub `lfs.sha256` for unchanged files.** Unchanged LFS/Xet paths of a fresh
  commit are still proven by the Hub's authenticated pinned metadata (ADR-0011
  item 3, ADR-0015). A party able to make the Hub serve bytes that disagree with
  consistent pinned metadata (stolen write token with Xet client-asserted
  hashes, or a Hub defect) is outside the per-publication guarantee.
- **Sampling is a probe.** K=2 samples per purpose per commit detect random
  corruption with probability ≈ 2K/N per publication and nothing targeted.
- **Audit cadence.** The audit bounds the time such a disagreement can remain
  undetected to the audit interval; it detects metadata/byte disagreement and
  manifest mismatch, but it cannot repair. A failed audit is an operator
  incident (RUNBOOK).
- **Persisted download receipts** (ADR-0014) still let a resumed invocation
  skip re-downloading a file it hashed at the same immutable commit; they are
  revoked for a commit confirmed damaged.

## Validation

`tests/test_layout_s_integrity_review.py`: the reviewer's PoC (a receipted
staging commit damaged after verification, repaired with K=0; R must byte-read
the repaired file and every path; receipts of X revoked) fails on `f426f2f` and
passes here; lying parent evidence loses to the plan's uploads; parent evidence
refused for repair/undo/damaged parents including the no-op case; download
receipt revocation; samples spent only on LFS-proven paths and varied by
purpose; `audit-remote` pass, confirmed mismatch, forged-metadata report,
interrupt/resume, read-only and CLI exit codes. `tests/test_parallel_fetch.py`:
duplicate-content files under the pool (fails before the fix), bounded 429
retries, per-file release with files 1 and 9 identical under four workers, a
failed preflight that must keep an earlier request's shared blob, a vanished
queued cache hit beside a same-blob request, and a 429 drain with duplicates.
Forced samples and fresh adoption with a failed metadata batch (fail before the
fix) are in `tests/test_layout_s_integrity_review.py`. Updated sample ranking in `tests/test_layout_s_resume.py`.
