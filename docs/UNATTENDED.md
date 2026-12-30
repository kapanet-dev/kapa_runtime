<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# Unattended accumulation

전국을 대상으로 서울부터 수집을 시작했다. 운영 중인 예약 작업의 실제 범위는 해당 작업에 고정된 계획에서 확인한다.

> **적용 범위:** 운영자가 초기 검증을 마친 뒤 정해진 범위에서 수집을 반복하는 절차다.
>
> **주의:** 예약 실행은 기본적으로 꺼져 있다. [운영 절차](RUNBOOK.md)에 따라 ACTIVE v2 초기 구성과 감독하의 시험 실행을 먼저 마친다. S 레이아웃으로 전환할 때는 전환 검증 전까지 예약을 재개하지 않는다.

The workflow is disarmed by default. When armed, production runs on main at
02:40 Asia/Seoul (17:40 UTC) or by manual dispatch, after the complete offline
suite passes on the identical GitHub SHA. Existing required CI names are unchanged.
Complete the RUNBOOK ACTIVE v2 bootstrap and supervised smoke gate first. No
workflow grants terms approval, expands scope or sets the smoke flag for you.

For the owner-selected S layout, complete the supervised **S layout cutover** in
RUNBOOK before re-enabling scheduling. `migrate-layout-s` defaults to preview and
requires `--apply` for writes. State packs retain S frozen current/selection/producer
files and the cutover spool/journal; cold reconstruction supports both v2 and S.
Verify a fresh empty-root pull and read-only query/coverage after cutover. Keep the
same public/staging/state identities. Ordinary S publication is one bounded commit
per destination; its 80-operation / 400-MiB cap is separate from this document's
90-operation private-state cap. Actual overflow admits a fitting complete-pair
prefix and durably queues the collected suffix for the next publication. A
carryover run uses no provider requests; the ledger, spool and original evidence
must all survive state transfer. A leading pair that cannot fit on its own stops
with `layout_s_single_pair_budget_exceeded`. A new permanent withdrawal stops
routine work until supervised `withdraw-layout-s --apply` completes and activates
its verified result. A never-submitted daily intent or a queued observation may
need the supervised reconciliation in the RUNBOOK. Unattended runs never grant maintenance rewrite or cap
exceptions. Legacy v2 pending jobs must be finished before migration, not silently
converted while a writer is running.

For a stopped v2 job with no publication journal, keep its source ledger, STOP,
pending markers and rollback files intact. The supervised recovery helpers use a
separate, single-writer ledger. Revalidate the frozen inputs against the source
and both original parents on entry. Use `recovery_step` to distinguish preparation
from verification. A recorded attempt with no matching remote commit requires
operator reconciliation. Do not resend automatically. The delta writer must
call `record_recovery_attempt` in its precommit hook under the same lock, then
reload the journal before recording a pinned verification. Only a verified
staging commit allows preparation of the public phase. The final `verified`
step covers both remote inventories only. Activation, consumer checks, the
original pending job and scheduler cutover remain separate operator gates.
These helpers are not an unattended publishing command.

S cleanup recovery is forward-only for transport/rate-limit/download/metadata
failures: keep the same job ID and retry pinned S verification. A daily STOP may
still require the normal supervised clear-stop procedure; do not retire a sound
S tree to bypass it. Only independently confirmed physical differences authorize
recovery; inspection/allocation/scanner faults on hash-matching bytes do not.
The public parent is checked before cleanup: transient reasons pass through,
confirmed mismatches report `layout_s_baseline_verification_failed`. Neither
restores staging. Confirmed owned-S corruption first gets capped exact forward
repair on the latest acknowledged, failed SHA (at most two attempts). After a
cleanup attempt, exhaustion or over-cap repair requires operator review, never
automatic restoration. Only an acknowledged pre-cleanup overlap can be undone,
with frozen S deletions only. Retry ambiguous writes only on their frozen CAS parent; preserve earlier markers
and prove immediate parent, marker and tree before acknowledgement. Never retire or report rollback on
one side alone. Manual recovery from `v2-final` needs the RUNBOOK's separate
owner-approved plan. Three identical failures on byte-identical contents instead enter non-destructive `operator-review`;
use the RUNBOOK's explicit `resume-layout-s-review` preview/apply after investigation,
then retry the original job ID. Cold state pull reconstructs the exact frozen
snapshot for review jobs while retaining the terminal gate; the fixture-revision
fence also treats them as pending. No automatic retry bypasses that gate. Only after a fully
verified v2 restoration may the operator use `retire-layout-s-migration` preview /
explicit apply to archive the failed job and permit a new ID; original `v2-final`
heads are verified and reused, never moved. See RUNBOOK for tag receipt semantics.

## One-time operator setup

1. Stop and disable local scheduling. Finish pending local work on its original
   policy/source revision. Keep a verified offline backup. Confirm ACTIVE v2,
   reviewed service terms, `accumulation_smoke_verified: true`, and approved bounded
   `accumulation_scope`. Never migrate a live writer or unfinished pre-migration job.
2. Create the **private HF dataset** `kapanet-dev/kapa-runtime-state`. Initialize it
   with a README so the default branch has a commit. State contains private raw
   evidence and journals; never make it public. Runtime refuses configured or actual
   public visibility and never auto-flips it.
3. Give a scoped HF token read/write access to state, private
   `kapa-market-data-staging`, and public `kapa-market-data`. In the local runtime
   config set `hf_namespace: "kapanet-dev"` and add to `hf_repos`:
   `"state": {"name":"kapa-runtime-state","visibility":"private"}`.
   Use the existing credential configuration. Set `KAPA_STATE_AUTH_KEY` in the
   supervised transfer environment to an independent, securely generated
   32-byte secret encoded as 64 lowercase hex characters. Keep it outside HF
   and use the same secret for every production state transfer. With all local
   writers stopped:

   ```sh
   uv run --locked kapa-runtime state push --initial --config runtime.json
   ```

   Initial push refuses an existing state index. Snapshots are excluded; keep the
   offline backup until supervised restore succeeds. External PowerShell-wrapper
   pending/STOP files are not discovered: finish its pending job first, and copy
   an outstanding STOP to `<data_root>/daily/STOP` before migrating.
4. Create GitHub environment **collector**, with secrets `KAPA_DATA_GO_KR_KEY` and
   `KAPA_HF_TOKEN`, and `KAPA_STATE_AUTH_KEY`. Do not put values in variables, config or workflow inputs.
   Optional environment variable `KAPA_STATE_REPO` changes the bare state repo
   name (namespace remains `kapanet-dev`). Initially require environment reviewers.
   **Required:** restrict the environment's deployment branches to **main only**
   (selected branches, not all protected branches), and protect main with required
   reviews/checks and restricted bypass. Do this before enabling any secret-bearing
   run. The first collect step also refuses unless `github.workflow_ref` is this
   repository's `.github/workflows/accumulate.yml@refs/heads/main`; that guard is
   defense in depth, not a substitute for the environment branch restriction.
   Remove approval requirements only after explicitly approving unattended runs.

   - [ ] `collector` permits deployments from main only, and main protection is enabled.
5. Review `tools/collector-pins.json`. Knowledge's `deps.lock` must pin the same
   skills SHA in both fields. Update pins together through review. The guard checks
   clean sibling revisions and lock compatibility. mcp/edu are omitted; other
   deployments can configure `sibling_repos` without changing required siblings.
6. Merge reviewed code with publishing still disarmed. Follow the arming
   procedure below before any production dispatch or scheduled run.

## Arming GitHub Actions

1. In GitHub **Settings > Secrets and variables > Actions > Variables**, leave
   the repository variable `KAPA_ACCUMULATE_MODE` unset when merging. Scheduled
   runs skip collection and report `accumulation disarmed: set KAPA_ACCUMULATE_MODE`.
   For an offline fixture check, set it to `dry-run` and dispatch on **main**.
   Checkout and dependency installation may use the network; the tests use
   fixtures, with no collector environment, production secrets or state transfer.
   For the intended main SHA in **Daily accumulation**, confirm `dry-run`,
   `test: success` and `collect: skipped` together. A green disarmed run with
   skipped tests does not count. In `publish` mode, a skipped collector leaves
   collection unverified. Record private restore, live publication and ACTIVE
   query results separately.
2. **Do not set `publish` until both operational gates are implemented and
   verified:** durable pre-write publication intent, including recovery markers,
   must survive loss of the runner **before any market commit**, and resumable
   time-slicing must checkpoint useful progress within the Actions time budget
   rather than depend on a runner reaching a post-failure state push. A successful
   fixture run or supervised cutover does not satisfy these gates.
   After validation, daily-run checks the collection deadline again before
   starting a new publication. At expiry it returns paused with the same
   pending ID so the next run can revalidate the built batch. This does
   not bound publication recovery, in-flight work or state transfer.
3. While disarmed, review and test the exact **main** revision. Set the repository
   variable `KAPA_APPROVED_RUNTIME_SHA` to its full lowercase commit SHA. Ensure
   the restored operator policy already has reviewed `fixture_evidence` with
   `passed: true` and that same `github_revision`, recorded through the supervised
   operator procedure. The workflow never writes this evidence. Finish pending
   jobs on their original runtime and policy before advancing the approval.
4. Only then set `KAPA_ACCUMULATE_MODE=publish`. This arms **both** schedule and
   dispatch on main; dispatch has no override. Keep collector environment reviewers
   required for the initial supervised runs. Verify restore, bounded plan/quotas,
   private staging verification, public publication, ACTIVE query and state push;
   dispatch again to verify continued coverage before approving unattended access.
   Never run a local collector concurrently. Actions schedules are best-effort.
5. To disarm, delete `KAPA_ACCUMULATE_MODE` (or set it to `dry-run`). This prevents
   new production runs; separately inspect any queued or in-flight production run
   and its continuation before retrying or changing the approved SHA.

The runner config lives outside source checkouts. It uses explicit `credential_env`
aliases, exclusive with `credential_files`, through the same parsing/redaction and
upload-secret-scanning boundary. POSIX owner IDs use `uid:<number>`; current user
is implicitly trusted. Windows behavior remains unchanged. No state or secret is
uploaded to Actions artifacts/caches. Hub caches are ephemeral runner files.

## Bundle and concurrency protocol

`state-index.json` writes **`kapa-state/2`** and still reads legacy `kapa-state/1`.
The file map retains relative paths, SHA-256 and sizes; v2 adds a hash-bound blob
map keyed by blob SHA-256 with (pack ordinal, offset, length), and an ordered
pack size/hash list. The ordinal derives its sharded path from the pack hash;
redundant blob hashes and repeated pack paths are not serialized. Legacy expanded
v2 indexes remain readable, but upgrade old v2 clients before writing compact v2. Content-addressed packs
live at `blobs/ab/cd/<pack_sha256>.pack`. Both raw pages and Parquet, as well as
other continuation files, are packed. New distinct bytes are hash-sorted into
64 MiB target packs (a larger single file gets its own pack, at most 256 MiB).
Write-once observation evidence is packed separately from mutable ledger, policy,
daily files, manifests and staging. Mutable packs compact automatically at 25%
dead bytes, and before retained mutable dead bytes would breach the physical cap.
Compaction never deletes remote files. Unchanged evidence reuses existing ranges.
Every pack and every extracted file
is individually size/hash verified on pull. See [ADR-0013](adr/0013-state-bundle-sharding.md).
SQLite uses its consistent backup API under the ledger writer lock. The bundle
retains manifests, policy, accumulation/raw evidence, staging, publication-spool
journals, and daily STOP/pending. It excludes snapshot trees, runtime configs,
credentials, caches, locks, WAL, SHM and SQLite `-journal` files. Frozen pending
snapshots retain generated README/shard metadata alongside immutable evidence,
not a snapshot backup. Unchanged packs are compared against pinned-head LFS
SHA-256/size metadata and omitted from commit operations. A verified receipt
matching repo, exact immutable head and index digest also proves unchanged
ordinary git objects with matching size and full git OID metadata; the git SHA-1
is not treated as SHA-256. Contradictory size/LFS metadata still refuses, and
malformed metadata or unbound legacy receipts take full-download fallback.
Push also binds reused offsets to local content: fully occupied packs are hashed
from local ranges. Sparse ranges already verified by that exact receipt need no
extra range download; legacy/mismatched receipts require live-range comparison.
Daily payload downloads stay O(new packs) for both LFS and ordinary git storage,
although metadata requests and local hashing remain O(history). This relies on
trusted local receipts and immutable HF commit contents, not a hostile server
changing bytes behind the same SHA.
New uploads are fully downloaded and verified at their returned commit.
**Push never deletes old packs or flat blobs.** Use explicit operator GC below.

Limits remain 256 MiB/logical file, 2 GiB logical state, 100,000 logical files,
16 MiB encoded index, plus 2 GiB of referenced packs and 100,000 remote-tree files
(including orphans and unrelated files). Mutable dead bytes compact automatically;
sparse immutable evidence may still need explicit repack, never evidence deletion.
At 240 new blobs/day, flat layout reached 10,000/folder in 42 days and 100,000 files
in 417 days. Ordinary two-stream runs add about 730/3,650/7,300 packs over
1/5/10 years before retries/GC; packing does not remove logical index growth.

The measured synthetic long-path index costs 193.94 B/file in v1, 454.88 in the
original expanded v2, and **296.87 in compact v2**. Thus 16 MiB is about 56,513
files / 236 days / 7.7 months (previous v2: 36,883 files / 154 days / 5.1 months),
not the 417-day file-count horizon. Actual path lengths/dedup change this estimate.
At **80% index usage**, push and pull return `warnings: ["state_index_near_limit"]`
(about 45,210 files / 188 days / 6.2 months for this fixture). Plan archival then.

**The old 512 MiB aggregate push guard is removed.** Push supports the full
2 GiB logical-state limit using disk-backed streaming, rather than holding all
payloads and packs in memory. It freezes a coherent SQLite/file snapshot under
the ledger lock into `cache/state-transfer/push-*`, scans raw bytes with overlapping
1 MiB windows, and checks Parquet schema/expansion/decoded secrets one file and
batch at a time. Packs are hashed while streaming to files and uploaded by path.
Each pack is re-hashed immediately before SDK operation construction and checked
again at the returned commit. A local mutation during SDK file reopening could
still upload an invalid unreferenced object, but post-commit verification refuses
before publishing its index; trusted single-writer permissions remain essential.
The at-most-16-MiB index is committed from immutable scanned bytes and read back
at the new head for size/SHA-256 verification before a success receipt is written.

Reused ranges and new remote pack downloads are verified as bounded streams.
Pull and GC now also stream packs and individually verified ranges (including
legacy flat objects), rather than allocating whole packs: pull writes into the
isolated root and GC discards checked chunks. Temporary snapshots/packs are
cleaned on success or failure, and verified pack cache downloads are disposable.
The regression uses >15 MiB packs with an 8 MiB allocation ceiling for each of
push/pull/GC, so whole-pack buffering fails. This is not an exact process RSS bound:
index/path metadata, SDK buffers and Arrow's bounded decode batches add overhead;
published-snapshot reconstruction retains its separate preexisting file limits.

Reserve temporary disk headroom of about **two logical-state copies** (up to
4 GiB for frozen inputs + new packs), a SQLite backup up to 256 MiB, one pack
verification download up to 256 MiB, and index/SDK metadata, beyond existing data.
Frozen inputs are removed before upload and pack cache downloads after use. Disk
exhaustion fails safely without switching the index to missing content. A limit
never prunes evidence. The operator's reported ~124 MB after four batches is
already too close to a 512 MiB ceiling for unattended growth; it is not a reason
to remove recovery evidence or weaken the 2 GiB/index warning gates.

### What accumulation content must survive

The current bundle includes all allowed `accumulation/` files. This streaming
change adds **no new exclusions**. Keep a verified offline backup and use the
following recovery contracts, not directory size alone, when planning retention:

| Content | Retain / rationale |
|---|---|
| `accumulation/data/observations/<id>/raw/page-*.xml` | Required sanitized original evidence. `_verify_result` replays completed attempts from these exact page hashes, including pending jobs. Public market snapshots do not contain raw pages and cannot reconstruct them. |
| Parquet beneath `accumulation/data/observations/<id>/` | Required immutable normalized evidence bound to attempt/partition hashes; pending builds and replay compare these bytes with raw normalization. Historical ownership/audit references can outlive ACTIVE. Do not remove merely because a newer observation is selected. |
| `accumulation/frozen/<job>/README.md` and coverage shards | Required generated metadata for built-but-unpublished jobs. `_reconstruct` / `_frozen_bytes` select the exact manifest-bound hashes when rebuilding snapshots. A generic current README or regenerated coverage is not a substitute. Keep older metadata until reviewed ledger-aware retention proves it unnecessary. |
| Legacy `accumulation/raw/`, root README/coverage metadata or other legacy layouts | Keep by default. `_frozen_bytes` explicitly searches the accumulation root as a fallback; unknown paths must not be labeled disposable solely from their names. |
| Random `TemporaryDirectory` children left by `_save_result` after a hard crash | Normally transient Parquet writer scratch. `_save_result` copies final bytes to immutable observation paths before binding them in attempt evidence; healthy temporary directories are already removed. A future exclusion is reasonable only after identifying owned scratch paths and proving no attempt/manifest/frozen reference points there. No broad `tmp*` exclusion is added here. |

Derived complete trees under **`snapshots/`**, and disposable **`cache/`** content,
are already outside the bundle and rebuilt/verified from pinned published data or
frozen pending evidence. If redundant staging/cache copies are currently placed
inside `accumulation/`, propose moving future scratch into a dedicated cache-owned
namespace with an explicit ownership marker and ledger/manifest-reference check
before excluding it. Do not infer that arbitrary existing subdirectories are caches.
Likewise **`staging/`** is still bundled conservatively: some publication/recovery
paths may need candidate bytes. **`state/publication-spool/`** is durable journal
and replay evidence, not disposable cache. Any narrower allowlist needs separate
recovery tests (pending, built, published-not-active, rollback and historical owners)
and operator-approved retention; streaming alone does not establish that safety.

The accumulation job copies the confirmed saved state SHA to its GitHub
run summary, independently of the state store. This public entry identifies
the state commit, not the workflow revision or a successful daily run.
Keep the run URL, attempt and SHA in the operator record before run expiry.
If the runner stops after push or summary delivery fails, the remote may
have advanced without a record. Reconcile it before retrying.

For supervised recovery, pass the last independently recorded state push
`commit_sha` as `state pull --expected-head FULL_SHA --config recovery.json`.
Any different head (including a newer commit) stops with `state_parent_changed`
before downloading the index. Investigate before accepting another head.
This optional check cannot recover unpushed work. Omitting it follows current HEAD.

Pull requires an empty data root. An isolated temporary root verifies every index
path/hash/size, duplicate keys, traversal and links, then SQLite integrity and
ledger-bound manifest digests. Full reconstruction is limited to ACTIVE,
`previous.json` for one-step rollback, published-but-not-active releases awaiting
activation, the daily pending release, and built jobs. The producer snapshots
referenced by those selections (including flat coverage shards) are also rebuilt;
producer dependencies are not recursively expanded into every historical snapshot.
Published bytes come from pinned HF revisions through materialize/local verification.
Frozen pending selections use hash-matched raw/immutable observations and generated
resume metadata, bound to the job's manifest digest. Each release's download cache
is removed after reconstruction/verification (also on failure).

Publication/activation/rollback retained-ownership checks still inspect historical
manifests and producer origins. Restore therefore fetches and validates **only
coverage-shard metadata** for other historical releases, never their full data/card
inventories. Arbitrary historical snapshots are not restored for offline queries or
repair; retain the offline backup for those recovery cases. No snapshot bytes are
bundled. Failed reconstruction installs no ledger/receipt.

Pull records repo, head and the fully verified index digest. Successful push/GC
refresh that binding; old repo/head-only receipts remain usable with slower
range verification. Every push/GC commit refuses a moved head, checks
immediately before commit, and supplies HF `parent_commit` for atomic
compare-and-swap. Each commit has at most **90 operations**. Packs go first; the
index is always a separate last commit. Intermediate heads retain the complete
old index, or no index during initial setup. Actions concurrency still applies.
The cap reduces operation-count pressure; it does not guarantee a 60-second
transfer deadline for large packs.

An atomic local `.state-transfer.json` checkpoint records each validated returned
OID immediately, before the post-commit head check, along with command mode.
It is separate from bundled state; a concurrent head still refuses. Retry the **same command on
the same root** after resolving the interruption; already uploaded packs are
verified and reused without duplicate adds. Do not switch to GC or repack during
an unfinished transfer. A successful finalization updates `.state-parent.json`
and removes the checkpoint. Never hand-edit either receipt. If the remote commit
succeeded but the process was killed (or its response lost) before the post-commit
checkpoint, the same command adopts that one commit only when its first parent is
the checkpointed head, it carries the transfer commit title, its change is exactly
one of the writer's own shapes (planned content-addressed packs, the index equal to
the resumed plan, or unreferenced packs removed by GC) and the mode is unchanged;
adopted packs are then content-verified like reused packs ([ADR-0014](adr/0014-resumable-publication-receipts.md)).
An interrupted GC re-sign of a historical-ID index is adopted the same way, only
when the landed index is byte-for-byte the parent body re-signed for this repo.
The checkpoint also records the parent receipt the transfer started from; while
that receipt is unchanged, the resume reuses its verified ranges instead of
re-streaming sparse reused packs (pack SHA-256 is still proven at the new head).
Any other movement — a foreign title or path, two commits, an unplanned pack, a
changed local plan, or another mode — still fails closed with `state_parent_changed`.
Disable scheduling, preserve the original root, investigate, and pull into a
different empty root for reconciliation.
A terminated process may leave a transfer lock: prove no writer remains before
removing it. A fresh ephemeral runner can pull the old complete index at a partial
push head; unfinished local changes/STOP may not have reached that index.

A failed pull or fixture-evidence check never triggers push; once both pass,
push is attempted after daily failure so STOP and pending survive. A failed push
or forcibly terminated runner may prevent that persistence: inspect the run before
retrying. Two HF repos and ephemeral runners cannot provide a cross-repository
transaction. **Keep Actions disarmed until a durable pre-write publication intent
(including markers) is secured outside the ephemeral runner before any market
commit and resumable time-slicing is verified.** An older state index cannot
reconstruct an intent that was never pushed; supervised cutover is not approval
to enable the schedule. See [Arming GitHub Actions](#arming-github-actions).

### Migration, compaction and explicit GC

Disable scheduling and stop all writers. Keep a verified offline backup. Upgrade
all state readers/writers together: old clients do **not** understand a v2 head.
Pull an existing flat bundle into an empty root, then `state push` performs the
one-time v2 repack automatically. Verify a separate fresh pull before GC. Migration
needs spare remote-tree entries for new packs; do not wait until the repo is at
its file-count ceiling.

For an already-v2 bundle, compact unused ranges explicitly:

```sh
uv run --locked kapa-runtime state push --repack --config recovery.json
# Supervise a fresh state pull with a separate empty-root config and verify it.
uv run --locked kapa-runtime state gc --config recovery.json
```

`gc` requires the matching local parent receipt and validates the current index
and its referenced bytes before deleting anything. It deletes only recognized
unreferenced flat blobs and canonical sharded packs in parent-bound batches of
at most 90 operations. Live packs (including dead ranges within them), unknown
paths and STOP are never deleted. GC can resume from acknowledged checkpoints
(and from its own landed re-sign or delete commit, as above);
no automatic deletion runs on push, pull or daily-run. GC removes files from the
current tree, not HF historical commits or LFS storage. Historical retention,
rollover and archival require a separately reviewed operator policy.

The collector requires an HMAC-authenticated state index. The HMAC binds the
exact index bytes and HF repository ID; the index binds every continuation file.
Pull verifies the HMAC before restoring any continuation content. With the key
configured, unsigned indexes fail closed. To migrate an unsigned cloud bundle,
use a verified offline backup and initialize a new private state repository with
all writers stopped. Do not sign or adopt the old remote index blindly. Local
transfers without the environment secret remain available for legacy/offline use
and must not be used as publication inputs. Authentication does not prevent
replay of an older, previously authenticated bundle; protect HF write access and
retain trusted offline backups for freshness and recovery.

## Daily semantics and recovery

`daily-run` preserves wrapper exit codes: 0 success/empty/quota pause, 1 unexpected
failure (writes STOP), 4 STOP/lock refusal. Underlying `collect-batch` exit 3 /
paused retains the same pending ID next day; a resumed or rerun interrupted pair
reuses its same-day reservation instead of reserving again (RUNBOOK collect-batch
resume). Activation requires a query whose
snapshot ID equals the job. Planning reuses existing coverage-aware refresh
(new/late), never-collected backfill and audit lanes.

The workflow checks the event SHA and the collector checkout against
`KAPA_APPROVED_RUNTIME_SHA`. After state pull it checks the pre-existing fixture
approval against the same SHA and refuses a mismatch without pushing state.
It invokes `daily-run` without `--fixture-revision` and does not rewrite policy.
Pending jobs keep their exact policy binding. Finish pending work on the original
approved revision before upgrading. KeyboardInterrupt/SIGINT and unexpected
SystemExit write a value-free STOP before propagating; hard termination cannot
guarantee persistence.

To clear STOP, disable scheduling/protect the environment, investigate ledger and
public/staging journal outcomes, then on a supervised machine use an empty data
root and matching config with scoped credentials:

```sh
uv run --locked kapa-runtime state pull --config recovery.json
# Resolve the cause without changing the pending ID or frozen digests.
uv run --locked kapa-runtime clear-stop --config recovery.json
uv run --locked kapa-runtime state push --config recovery.json
```

Resuming the same S publication job is lossless for already verified remote state
([ADR-0014](adr/0014-resumable-publication-receipts.md)): a destination commit whose
full verification passed is rechecked by tree plus pinned metadata (a fresh commit's
unchanged paths are proven the same way from parent evidence, ADR-0015), and files
already downloaded and hash-checked at an exact commit are served from the local
cache or the publication spool. Keep `cache/verified-content`, `publication-spool`
and the state ledger together when moving a pending job between machines; without
them the resume is still correct but downloads again. A pulled ephemeral runner
only has these receipts if they were in the pushed state ledger.

Clearing STOP does not clear blocked ledger jobs, stale locks, pending IDs or
journal conflicts. Resolve them through reviewed recovery, never digest edits or
evidence deletion. Prove no writer remains before removing a local crash lock.
Resume the same job. `clear-stop` does not modify the cloud scheduler.
