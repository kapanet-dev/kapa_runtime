<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# Unattended accumulation

The workflow is disarmed by default. When armed, production runs on main at
02:40 Asia/Seoul (17:40 UTC) or by manual dispatch, after the complete offline
suite passes on the identical GitHub SHA. Existing required CI names are unchanged.
Complete the RUNBOOK ACTIVE v2 bootstrap and supervised smoke gate first. No
workflow grants terms approval, expands scope or sets the smoke flag for you.

## One-time operator setup

1. Stop and disable local scheduling. Finish pending local work on its original
   policy/source revision. Keep a verified offline backup. Confirm ACTIVE v2,
   reviewed service terms, `accumulation_smoke_verified: true`, and approved bounded
   `accumulation_scope`. Never migrate a live writer or unfinished pre-migration job.
2. Create the **private HF dataset** `pacappkor/kapa-runtime-state`. Initialize it
   with a README so the default branch has a commit. State contains private raw
   evidence and journals; never make it public. Runtime refuses configured or actual
   public visibility and never auto-flips it.
3. Give a scoped HF token read/write access to state, private
   `kapa-market-data-staging`, and public `kapa-market-data`. In the local runtime
   config retain `hf_namespace: "pacappkor"` and add to `hf_repos`:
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
   name (namespace remains pacappkor). Initially require environment reviewers.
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
2. **Do not set `publish` until both operational gates are implemented and
   verified:** durable pre-write publication intent, including recovery markers,
   must survive loss of the runner **before any market commit**, and resumable
   time-slicing must checkpoint useful progress within the Actions time budget
   rather than depend on a runner reaching a post-failure state push. A successful
   fixture run or supervised cutover does not satisfy these gates.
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

`state-index.json` (`kapa-state/1`) maps relative continuation paths to SHA-256 and
size, and includes the canonical file-map digest. Bytes live at `blobs/<sha256>`.
SQLite uses its consistent backup API under the ledger writer lock. The bundle
retains manifests, policy, accumulation/raw evidence, staging, publication-spool
journals, and daily STOP/pending. It excludes snapshot trees, runtime configs,
credentials, caches, locks, WAL, SHM and SQLite `-journal` files. Frozen pending
snapshots retain generated README/shard metadata alongside immutable evidence,
not a snapshot backup. Unchanged blobs are compared against pinned-head LFS
SHA-256/size metadata and omitted from commit operations. Missing or ambiguous
metadata falls back to downloading and comparing bytes; mismatches refuse.
Obsolete blobs are removed from the current tree; HF history still needs a
retention policy.

Limits are 256 MiB/file, 2 GiB logical state, 100,000 files, 16 MiB index. A limit
refuses instead of pruning audit evidence. Plan reviewed external archival before
reaching these bounds; never manually delete ledger-bound evidence.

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

Pull records repo and head. Push refuses a moved head, checks immediately before
commit, and supplies HF `parent_commit` for atomic compare-and-swap. Initial push
also uses a parent-bound commit. Actions concurrency supplements this check.
A failed pull or fixture-evidence check never triggers push; once both pass,
push is attempted after daily failure so STOP and pending survive. A failed push or forcibly terminated runner may prevent that
persistence: inspect the run before retrying. Two HF repos and ephemeral runners
cannot provide a cross-repository transaction.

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
paused retains the same pending ID next day. Activation requires a query whose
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

Clearing STOP does not clear blocked ledger jobs, stale locks, pending IDs or
journal conflicts. Resolve them through reviewed recovery, never digest edits or
evidence deletion. Prove no writer remains before removing a local crash lock.
Resume the same job. `clear-stop` does not modify the cloud scheduler.
