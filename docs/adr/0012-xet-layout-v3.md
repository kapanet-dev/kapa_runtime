<!-- SPDX-License-Identifier: GPL-3.0-only -->
# ADR-0012: Xet-aware layout v3 with row-bound observation provenance

**Status:** Proposed, DESIGN ONLY; explicit user approval and independent review required.

**Date:** 2026-11-15

**Deciders:** Dataset owner/user, with runtime orchestrator integration review.

This ADR authorizes no implementation, collection, migration, publication, repository
creation, history rewrite or scheduler change. v1/v2 remain the operational contracts.
Layout, manifest and Arrow data versions are separate; this proposal introduces
`kapa-runtime-release/3` and `kapa-runtime-data/3`, not a silent reinterpretation of v2.
It proposes specific changes to ADR-0010's physical ownership contract and strengthens
ADR-0011's unchanged-content proof for v3. All other default-deny boundaries remain.

## Context and inspected implementation

Operator-supplied measurements, not independently collected here: after two daily
batches, the active snapshot has **214 Parquet files**, median **29 KB**, range
**10–144 KB**, and a daily commit carries about **120 files**. Observation UUIDs
are immediate children of `data/observations`. Refresh and audit retain old folders;
file count is therefore not bounded by the number of selected region-months.

The supplied HF guidance is fewer than 100,000 files/repo, fewer than 10,000
entries/folder, approximately 50–100 files/commit with a 60-second commit HTTP
timeout, and degradation after a few thousand commits. Xet's approximately 64 KiB
content-defined chunks deduplicate across files, commits and repositories. These
are planning inputs supplied from official documentation, not live-service tests
or contractual quotas; no network was used for this ADR.

Relevant current behavior was read in:

- `storage/parquet.py`: frozen v1/v2 Arrow schemas; observation ID already exists
  in each row; one monthly Parquet file, Zstandard, dictionary encoding disabled,
  65,536-row groups. No CDC option is currently enabled.
- `releases/manifest_v2.py`: exact K = `(lawd_code, deal_ymd, service_id)` selection,
  nonempty file lists even for zero observations, unique physical paths across
  selected partitions, exact coverage sets, flat hash-bound shards.
- `releases/snapshot.py`: immutable observation paths, origin equality, previous
  observation links, explicit selected inventory, fresh-directory materialization.
- `storage/state.py:record_snapshot`: immutable parent/member/selection evidence;
  `releases/batch.py`: frozen plan/snapshot digest, spool/journal, one private
  commit then one public commit, full pinned verification and head comparisons.
- `pipeline.py:_retained_owners` and `_promotion_retained_files`: ledger-bound
  origin/path ownership, full historical conflict detection, tombstones applied
  after staging/public union, required current-head serving and repair checks.
- `storage/snapshot_query.py`: one partition owner per path, row-to-partition
  validation, explicit file scans, full-current-inventory pre/post verification.
  These assumptions **cannot** read a multi-observation file unchanged.
- ADR-0001–0011, RUNBOOK and UNATTENDED: public market only, private evidence/state,
  no raw envelopes in market, credentials outside MCP, serial writer, terms and
  workspace guards, exact pinned revisions, crash recovery and bounded reads.
  Some early RUNBOOK sections describe historical stages; current code and later
  cumulative-publication sections determine the baseline here.

## Decision: separate current physical packs from logical observation identity

### 1. Physical layout and retention

Use a **current-only yearly file per (asset_type, transaction_type, lawd_code,
contract_year)**, plus **superseded-observation packs per (asset_type,
transaction_type, lawd_code, retirement_year)**. Retirement year is the UTC year
when an observation first leaves current selection, not its contract year.
A superseded observation is archived exactly once; a historical selection for
rollback must not append another copy. Bootstrap may populate earlier retirement
years from trusted publication events. Archive every retained, nonwithdrawn v2
observation, not just the 214 currently selected files.

Proposed examples (paths are a new allowlist, not accepted by today's writer):

```text
data/current/v3/asset_type=apartment/transaction_type=sale/region=11/lawd_code=11110/contract_year=2025/bucket=00/part-00000.parquet
data/history/v3/asset_type=apartment/transaction_type=sale/region=11/lawd_code=11110/retirement_year=2026/bucket=00/part-00000.parquet
manifests/selection/v3/region=11/lawd_code=11110/year=2025/block-00000.json
manifests/history/v3/region=11/lawd_code=11110/year=2026/block-00000.json
manifests/release.json
```

Both services for a district/contract-year share one **selection metadata block**;
both services for a district/retirement-year share one **archive catalog block**.
Physical catalogs enumerate exact paths, hashes, sizes, schema and total rows.
Current data contains only selected observations. History is never in the default
HF dataset config or ACTIVE query inventory. No `is_current` flag needs to be
rewritten on every historical row. All-zero years need metadata but no data file;
the projections below conservatively reserve one data file per service/year.

A re-observation replaces one month's selected rows in its current yearly file
and appends the old observation's rows to the retirement-year history pack. It
normally rewrites **two files per service**, not just one: one current yearly
file and one history file. Explicitly paying that second write preserves old
observations in the head tree without depending solely on remote Git history.
For a complete sale/rent pair the worst ordinary case is four data writes.
Multiple changed months in the same bucket are coalesced before writing.

At the measured median, twelve monthly files total roughly **348 KB/year** before
compaction (120 KB–1.728 MB using the supplied extrema, not a statistical forecast).
Yearly current files remove about 12-fold path overhead but may still be smaller
than ideal multi-MB files. This is a conscious first granularity: local region/year
queries and bounded rewrite/repair units outweigh forcing every file to 64 MB.
History packs can grow to multi-MB sizes without accumulating UUID paths. Province
or multi-year current packing is deferred until representative measurement shows
that the remaining small files, rather than verification CPU, are the bottleneck.

Target **4–64 MiB compressed** where volume permits; enforce **64 MiB compressed,
128 MiB uncompressed, 1,000,000 rows/file**, and all stricter existing column,
row-group, decoded-string and download limits. These are ceilings, not minimums.
Sparse years stay small. Overflow splits by a frozen hash-prefix routing table
of observation identity; split a hot observation further by stable record identity,
never by arbitrary arrival order. Preserve duplicate multiplicity. Persist routing
and a split generation in the manifest; retain existing buckets on subsequent
runs. Determinism is relative to that bound routing generation. Bound total files
at **80,000/repo**, warn at **60,000**, and refuse before creating a folder with
**8,000 entries**. Do not increase resource limits automatically.

Partition directory levels contain few children: two services, at most 100
region prefixes, at most 1,000 five-digit codes under a two-digit prefix, year
ranges, then at most 256 byte-prefix buckets per level. Oversized buckets gain
another explicitly cataloged byte-prefix level. Metadata block suffixes use the
same bounded split policy; a preflight counts files **and directories** for every
folder, including control, compatibility and migration paths. Prefix hashing alone
is not a proof of a folder bound. There are no UUID or unbounded digest files in
one flat directory, including coverage metadata. Old shard versions remain at
pinned revisions, not accumulated as new hash-named files in today's head.

### 2. Logical provenance and the v3 manifest

A file is no longer an observation owner. The immutable object is a logical
observation envelope plus its ordered multiset of normalized rows. Physical packs
are replaceable representations, versioned by commit and file hash.

| Guarantee | v3 representation and validation |
|---|---|
| Observation identity | Existing `observation_id`, `record_version_id`, `fingerprint`, `source_payload_ref` remain unchanged. Add explicit `service_id`, `deal_ymd`, `fetched_at`, `evidence_digest`, `origin_digest`, `producer_release_id` to rows. Do not infer requested month from nullable `contract_date`. |
| Producer and origin | `producer_release_id` remains the observation's original producer, not the compaction release. Effective origin is checked against ledger-bound original publication evidence. A hash string alone is not authority. |
| Self-origin cycle | Native v3 rows freeze `origin_digest=null` as a self-origin marker, just as v2 shards do. A separate, digest-bound producer binding resolves it to the published producer manifest digest. Never insert the future manifest's digest into its own Parquet input. Imported v2 rows may carry the already known original digest. Effective query origin is never silently missing. |
| Logical row commitment | A versioned `observation_rows_digest` commits ordered canonical normalized rows, their multiplicity, K and schema. Its definition excludes self-derived fields. A separate immutable observation-envelope digest binds observation/run/time/parser/evidence/previous link and the row commitment; it excludes physical paths and any future publication SHA. |
| Selection | Each K selects exactly one observation envelope, row count, status and explicit pack references with observation-specific row counts. A physical file has one catalog entry, even if twelve K entries reference it. Reject contradictory repeated file references, extra observations, missing rows and multiplicity changes. |
| Previous observation | Preserve `{observation_id, producer_release_id, digest}` with the original published-origin digest. Check same K, trusted producer, backward publication order and no cycles. Compaction/bootstrap is not a new observation and adds no fictitious previous link. |
| Zero | A validated zero has an envelope and selection entry with rows=0, status=zero and no row payload. No sentinel transaction row or fabricated date. Archive catalogs retain zero envelopes after supersession. |
| Coverage | Keep exact declared/observed/zero/not_collected K semantics. Re-observation changes provenance, not coverage; missing rows are not cancellation evidence. Both services remain pair-atomic for approved common-period collection. |
| Query provenance | `partition_provenance` still describes each contributing logical K, not the physical year or pack producer. Retain the 100-entry response cap/truncation summary and complete coverage pagination, including zero provenance. |
| Selection digests | Preserve candidate/root canonical digest, parent digest, batch-member evidence and exact `partition_selections` equality in the ledger. Introduce separately domain/version-tagged logical-selection and physical-inventory digests; bind **both**, routing, coverage, archive roots and tombstone root in the v3 manifest and frozen spool intent. Repacking may preserve logical selection while necessarily changing the root/physical digest and cursors. |

Canonical logical rows use fixed field order/types, exact decimal representation,
UTC microsecond timestamps, ISO dates, explicit nulls and sorted finite JSON for
`extra`; use length-delimited records with a versioned domain separator. This is
a new digest domain, not an assertion that old v2 file hashes equal logical hashes.
Bind imported v2 file hashes separately in an explicit migration mapping.

`resolve_snapshot` v3 returns two related views: unique current physical inventory
and exact logical selection/coverage. It reads only explicit, flat, hash-bound
metadata, never a directory glob, implicit parent traversal or a recursive shard
graph. Selection blocks keep both services for each pair together, including gaps.
Archive catalogs contain every retained observation's envelope and location, with
producer bindings; roots for required historical evidence are explicit. An archive
catalog must not confer trust on a producer merely because it names a digest.

The v2 250,000 aggregate-entry/1,024-shard limits cannot cover the full national
projection. A proposed separately versioned v3 budget is **250,000 selected K,
1,000,000 selection-plus-coverage entries, 16,384 explicit metadata references,
4,096 entries/block, 16 MiB/block and 256 MiB total current metadata**. Archive
catalogs have separate streamed publication/audit budgets; they do not enter MCP's
current metadata budget. Bound origin-binding expansion as part of these budgets.
The ten-year national projection has 171,000 selected K; even its worst-case
selected+declared+observed+zero count of 684,000 fits the entry cap. Actual serialized
bytes must pass the unchanged 256 MiB read budget; meeting an entry count is not
permission to exceed it. National rollout waits for that fixture and memory test.

Materialization installs each physical file once in a new directory and validates
all rows against the selection, not one `owners[path]` value. Query scans enumerate
unique current paths once; service/month/observation predicates and provenance
joins must not duplicate a yearly file twelve times. Entire-current-inventory
pre/post hashing, schema checks, row-to-selection and per-observation counts/digests
remain mandatory, including unqueried files. Archive integrity remains a separate
publication/audit responsibility, not falsely advertised as part of an MCP query.
MCP remains credential-free, local-only, read-only and `legal_verified=false`.
Keep existing tool names, arguments, transaction-row projection and envelope fields;
new physical columns are validated internally and projected through a versioned
adapter, not passed blindly into today's `TransactionRecord` constructor. Query
provenance resolves a producer's self-origin through the trusted published ledger;
neither a candidate nor its final manifest contains its own digest as a binding.

### 3. Ownership, tombstones, verification and Xet

Replace v3 `_retained_owners`' path-to-single-producer assumption with two levels:
trusted immutable **observation ownership** and trusted **physical pack versions**.
Do not choose a historical pack hash merely because an old manifest matches it.
The frozen current catalog owns the exact latest pack bytes; observation envelopes
prove the retained logical members. For every rewrite, verify an exhaustive
old-to-new mapping: retained observations are unchanged, new observations have
approved evidence, and missing observations have explicit withdrawal authority.
Repairs use the exact expected pack bytes or a deterministic, independently checked
rebuild; unrecoverable retained evidence stops publication. Whole-year replacement
must never silently discard an unrelated month.

Distinguish three operations:

1. **Deselection:** move superseded rows/envelope to history; not a withdrawal.
2. **Physical relocation:** retire an old path/hash via a ledger-bound migration or
   compaction mapping; logical identity is unchanged. A new mapping must not erase
   evidence of an earlier conflicting observation envelope.
3. **Withdrawal:** permanent repo-scoped observation tombstone, applied after
   staging/public logical ownership union. It prevents reintroduction under any
   new file name, compaction, state restore or cross-repo copy. A legacy path
   tombstone is mapped to its trusted observation IDs during migration; ambiguous
   ownership refuses. Rewrite current/history packs excluding withdrawn members;
   retain bounded withdrawal evidence, not the withdrawn payload, in catalogs.

Withdrawal from head does not erase old commits, caches or public downloads.
Physical pack tombstones alone cannot express row withdrawal. Existing v2 path
checks continue for v2; this is an explicit v3 contract migration, not a bypass.

ADR-0011 still requires exact destination-commit download for every new/changed
file, local SHA-256, size/schema/rows/current secret scans, safe bounded cache files,
full tree enumeration, frozen recovery spool and unchanged head/visibility/CAS.
Use `get_paths_info` at a **full pinned SHA**, in batches of at most 100, to obtain
`RepoFile.xet_hash`. After successful byte verification, bind
`(repo_id, commit_sha, path, size, sha256, xet_hash, schema)` in trusted publication
evidence. Xet hash is **not** SHA-256 and cannot be computed by renaming the latter.
Future unchanged-content proof requires the new pinned Xet hash and size to match
that previously byte-verified binding, plus freshly rehashed local cache bytes and
current-invocation scan evidence. Schema/rows/secret-set checks remain unchanged.
A disposable cache never supplies its own trusted Xet binding.

This strengthens v3's fast path because `lfs.sha256` is client-asserted whereas the
Xet file hash derives from server-verified chunks. LFS SHA alone does not establish
a new v3 shortcut. Missing Xet metadata, small Git-managed metadata files, cold
cache or incomplete batches use full bounded pinned downloads. Contradictory Xet,
LFS, size or expected-byte evidence invalidates a receipt and refuses until resolved;
do not silently refresh a trusted binding from a contradictory response. Legacy
v1/v2 ADR-0011 behavior remains version-specific. This still trusts HF's authenticated
metadata/content service, not an independent signed transparency log.

The locally cached hub 1.33.0 source confirms `RepoFile.xet_hash` and cross-repo
`CommitOperationCopy(src_repo_id=..., src_repo_type="dataset", src_revision=<SHA>)`.
Use server-side copy only for files from the fully verified private staging commit,
with the same sealed intent and allowlist as ordinary promotion. Support is not
universal: cross-repo LFS copy needs an available Xet hash and appropriate access.
Fallback is the exact verified bytes via Add, not weakened verification. Always
re-download changed content at the returned public commit; a successful copy or
matching source Xet hash does not replace destination verification. No live copy
or permission claim was tested here.

## Scale and commit budgets

### File-count model

Use 2026 year-end as the capacity baseline; horizons 1/5/10 mean ends of
2027/2031/2036. Assume 25 Seoul or 250 national districts, one apartment asset,
sale from 2006 and rent from 2011, no code churn, and one unsplit current file per
service/district/contract-year. These service ranges are **capacity assumptions**,
not collection approval: today's planner only collects their common period from
2011. This ADR does not authorize unpaired 2006–2010 sale backfill or call it covered.

Let D be districts and t additional years. Current files = `D*(37+2*t)`;
current selection metadata = `D*(21+t)` (one block per district/year, both services);
history files = `2*D*t`; history catalog files = `D*t`; reserve six fixed control
files. The latter include root, card, quality, schema, attributes and a control
index. All counts describe logical live-tree paths, not historical Git blobs or
Xet chunks. Each annual archive pack is assumed to fit the stated caps.

| Scope | Horizon / end | Current Parquet | History Parquet | Selection blocks | History catalogs | Total files incl. 6 controls |
|---|---|---:|---:|---:|---:|---:|
| Seoul, D=25 | 1 year / 2027 | 975 | 50 | 550 | 25 | **1,606** |
| Seoul, D=25 | 5 years / 2031 | 1,175 | 250 | 650 | 125 | **2,206** |
| Seoul, D=25 | 10 years / 2036 | 1,425 | 500 | 775 | 250 | **2,956** |
| Nationwide, D=250 | 1 year / 2027 | 9,750 | 500 | 5,500 | 250 | **16,006** |
| Nationwide, D=250 | 5 years / 2031 | 11,750 | 2,500 | 6,500 | 1,250 | **22,006** |
| Nationwide, D=250 | 10 years / 2036 | 14,250 | 5,000 | 7,750 | 2,500 | **29,506** |

Add **B** for pre-baseline archive packs/catalogs discovered by the v2 inventory
preflight (unknown; 214 active files is not the archive inventory). For illustration,
one populated 2026 archive year adds at most **75 Seoul / 750 national** unsplit
files; the ten-year totals become 3,031 / 30,256. Legacy compatibility files and
any spill blocks must also be added, never hidden in the six-control reservation.
Twice as many data packs throughout the ten-year national model produces
**48,756+B** files before any extra metadata splits, still below the 60,000 warning.
This is sensitivity analysis, not a guarantee. Actual region count, schemas,
archive split factors and serialized catalog size are measured rollout gates.

For contrast, selected v2 monthly data alone would be 11,700/14,100/17,100 Seoul
or 117,000/141,000/171,000 national files at these horizons, **before retention**.
At the maximum 60 pairs/day, v2 adds up to 43,800 observation files/year. At 29 KB
per observation that is roughly 1.27 GB/year of input Parquet, not Xet-upload bytes;
evenly spread, retirement packs average about 25.4 MB/year/service/district in
Seoul or 2.54 MB nationally. Skew and the 144 KB maximum can force splits; zeros,
backfill and fewer daily pairs can lower these estimates. All-old-observation
retention grows bytes and catalog rows even when it barely grows path counts.

### Fewer than 100 operations per commit

Set the v3 writer limit to **96 Add/Copy/Delete operations**, not today's 500;
reserve six for controls and impose the existing **512 MiB logical changed-byte**
cap. Server-side copy and Xet dedup do not exempt files from this logical byte cap.
A conservative ordinary sub-batch of **15 distinct region-month pairs** has at most:

| Item | Worst ordinary changed files |
|---|---:|
| Current yearly packs (2 services × 15) | 30 |
| History yearly packs (2 services × 15) | 30 |
| Selection blocks | 15 |
| History catalog blocks | 15 |
| Controls / catalog updates | 6 |
| **Total, each destination** | **96** |

Existing-block coalescing and first-time backfill normally reduce this count.
Delete operations, split children, migration maps, repairs and additional root
indices are real operations too: preflight the exact frozen delta for **both**
destinations. Reduce pair count further when needed. One oversized pair/maintenance
unit refuses; do not split a logical observation across independently visible
release commits. A 96-operation limit is not a guarantee of a sub-60-second call;
measure service latency and lower it if required.

**Do not divide a mutable yearly-file update into several commits under one release
manifest and call it atomic.** Intermediate public head would mix old metadata with
new bytes, even if a pointer were changed last. Instead freeze an up-to-60-pair
collection job and publish up to four **independently complete child releases** of
15 pairs, each with its own candidate, parent, plan digest and spool/journal. Each
child executes private CAS → private pinned verification → public CAS → public
pinned verification → published ledger → explicit local activation. Only then may
the next child's parent be captured. No interleaved external job is admitted.
Original observation producers/evidence are assigned and frozen before writing;
never relabel a previously published observation as the next child producer.

Atomicity is per child and complete pair, **not per day or all 60 pairs**. If child
three fails, children one/two remain published/active; pending retains the exact
remaining children and STOP, rather than replaying completed observations. Lost
responses are resolved against each child's exact frozen inventory and expected
head, never blindly resent. Public verification failure restores that child's
complete pre-promotion tree via journal authority; restoration may itself need a
bounded plan and remains blocking until verified. Staging and public, then private
state push, remain separate transactions. This requires deliberate collection-job,
state-bundle and recovery changes; the current single-built-job implementation does
not already support child releases. If the owner requires whole-day atomicity,
reject this plan and separately design an immutable-generation/ref-switch protocol.

Large bootstrap/compaction that cannot fit one atomic 96-op unit is prepared in a
**new approved repo pair**, not incrementally exposed as an inconsistent existing
public head. Initial upload chunks have at most 90 payload operations plus controls;
the new public repo contains only private-verified bytes and is prominently marked
incomplete until a final validated root/card is committed. No root activation,
consumer cutover or default dataset config is permitted before that final pinned
verification. The partial tree is still publicly visible; it is not a security
boundary. If even that exposure is unacceptable, repository-visibility promotion
needs a different, separately approved protocol; runtime must not auto-flip it.

## Commit history and revision retention

At one publication day/day for 365 days, one coalesced child/day gives **365 staging
and 365 public commits/year**; worst ordinary four children/day gives **1,460 in
each repo/year**. Successful read-only verification/activation adds no HF commit.
Restores, emergency withdrawals, migration and maintenance add commits. Private
state normally adds **365 pushes/year**, not 1,460, if one push follows all daily
children; its existing termination/persistence limitation remains. File-count
improvements do not cure private state's 2 GiB evidence/spool or 100,000-file bound.

Without rollover, 1/5/10 years produce 365/1,825/3,650 commits per repo in the
one-child case, or 1,460/7,300/14,600 in the four-child case. Review at **1,500 commits
or 12 months**, whichever comes first; prepare a successor before **2,000 commits**
or the file warning threshold. Recovery commits count toward those thresholds.

**No automatic `super_squash_history` in public or staging.** Staging SHAs are also
recorded in release evidence. Squashing is irreversible and can make old revision
URLs, downloads, materialization, provenance proofs and rollback unavailable;
neither a tag nor Xet chunk dedup is a promised archival substitute. Do not claim
that a full SHA pin by itself guarantees indefinite hosting.

Preferred approved policy: annual **repository epochs**, keeping each old repo
identity, commit history and visibility unchanged and read-only operationally.
Bootstrap the successor private/public pair from the last verified snapshot and
retained logical inventory; add an explicit repo transition to new evidence and
the dataset discovery documentation. Never rename the old repo or rewrite old
manifest repo IDs/SHAs. Each epoch remains below the per-repo limits; the scale table
is the cumulative logical head copied forward, not the sum of all frozen epochs.
A ten-year archive of frozen epochs consumes more tree storage and repositories;
Xet dedup is a storage optimization, not a retention entitlement.

Full national year-10 bootstrap with 29,506+B paths would need at least
`ceil((29,506+B)/90)` upload chunks per destination (328 when B=0), plus finalization
and actual control overhead. A successor's history budget includes those commits;
96 operations is enforced per exact chunk. Copy verified unchanged objects where
possible, but download/hash verification still applies. No automatic repository
creation or bulk history operations are approved by this ADR.

If the owner insists on one permanent dataset ID, the default is to keep its
history and accept/measure degradation. Any later squash requires a **new owner
approval**, enumerating every affected public/staging pin, independently verified
full-byte archival restore, an explicit change to the revision-availability promise,
and a tested re-publication rollback path. An archive cannot preserve the old HF
commit URL merely by storing the same files elsewhere.

Historical pinned reads remain supported while old repos/revisions are available.
However, rewriting `data/current` yearly paths means an older release's exact bytes
usually are **not served at current head**. Preserve ADR-0007's refusal in that
case; do not weaken `active_target_not_served_at_head`. To roll back current service,
create a new, parent-bound rollback release selecting old logical observations,
materialize/repack their verified rows and publish/verify before activation. This
is different from viewing an immutable local/pinned historical snapshot. v2 local
rollback remains possible only while its exact target data paths remain served.
Withdrawal always overrides rollback eligibility.

## Deterministic writer and offline evidence

The lock pins **PyArrow 26.0.1** and **huggingface_hub 1.33.0**. The default shell
Python had no Arrow; a scratch Python 3.12.13 environment imported the locally cached
26.0.1 Windows wheel, without installing into this worktree or using a network.
Its actual `write_table` signature and installed `parquet/core.py` confirm:

```python
use_content_defined_chunking={
    "min_chunk_size": 262144,
    "max_chunk_size": 1048576,
    "norm_level": 0,
}
```

`True` selects those same defaults. The API is explicitly experimental. Chunk
sizes count **pre-encoding** bytes, including definition/repetition levels; these
256 KiB–1 MiB Arrow boundaries are not Xet's approximately 64 KiB storage chunks.
`norm_level=1` or `2` trades more fragmentation for potentially more reuse. Start
with frozen defaults, not an unmeasured claim that smaller is always better.

Freeze the writer profile: Parquet `version="2.6"`, `compression="zstd"`,
`compression_level=3`, `use_dictionary=False`, `data_page_version="1.0"`,
`data_page_size=1048576`, `write_batch_size=1024`, `write_statistics=True`,
`write_page_index=False`, `write_page_checksum=False`, `store_schema=True`,
`store_decimal_as_integer=False`, `use_byte_stream_split=False`,
`use_deprecated_int96_timestamps=False`, no bloom filter/encryption or volatile
custom metadata. Use the frozen explicit Arrow schema, ordered metadata, UTC
microseconds and no pandas index. Pin the wheel/Arrow/Zstandard build and writer
profile digest; a library upgrade creates a new profile and needs reproducibility
and reuse tests. Cross-version/platform byte identity is not assumed.

Within a current file, order by requested `deal_ymd`, then `contract_date` (null
last), stable business `fingerprint`, `record_version_id`, and canonical complete
row bytes. Keep identical rows and their multiplicity. Start a row group at each
month, then deterministic **16,384-row** chunks, subject to stricter uncompressed
row-group/column limits. History orders by `(deal_ymd, fetched_at, observation_id)`
then the same row ordering, with observation boundaries and the same row cap.
Wide rows trigger a deterministic byte-budget split, not a compression-ratio guess.
Do not change `fetched_at`, producer or old row provenance during compaction. New
observations genuinely change observation IDs, record version IDs, timestamps and
source refs across **all their rows**, even if business values barely change.

CDC encourages stable encoded page bytes; it does not guarantee that only the
inserted row's bytes change. Row-group boundaries, chunker state, compression and
footer offsets can disturb neighbors. Xet may reuse surviving chunks, but file
rewrites, full hashing and downloads of changed files still occur under ADR-0011.

A scratch-only offline probe used 36 transaction/provenance-shaped columns,
12 monthly row groups × 2,000 synthetic rows (24,000 total), then re-observed June,
changed its provenance and inserted one row. It used the above compression/CDC
profile and 16,384-row cap. No operator data, credentials, HF service or native Xet
chunker was used. Identical compressed **column chunks** were compared at Parquet
metadata offsets; these are not Xet chunks and not uploaded-byte estimates.

| Probe | CDC off | CDC on (frozen defaults) |
|---|---:|---:|
| Baseline file bytes | 2,318,738 | 2,287,673 |
| Re-observed file bytes (24,001 rows) | 2,318,864 | 2,281,309 |
| Repeated unchanged write, byte-identical | yes | yes |
| Identical column chunks / 432 | 396 | 393 |
| Identical compressed column bytes / baseline column bytes | 2,080,966 / 2,270,151 (91.67%) | 1,897,077 / 2,239,086 (84.73%) |

The probe **does not establish a CDC win**: fixed monthly groups already isolate
most changes, and CDC disturbed three additional whole-column chunks in this
fixture. It confirms parameter acceptance and repeatability in one build, while
making real Xet reuse and neighboring-page effects a rollout gate. No upload-speed,
storage-saving or cross-platform reproducibility percentage is claimed.

## One-time migration, compatibility and rollback

1. Obtain explicit approval of the public structure, row-level provenance fields,
   partial-day atomicity, rollback re-publication and repository-epoch policy.
   Stop the scheduler/local writers; finish pending jobs on their original tested
   code/policy revision. Back up the closed ledger, manifests, raw evidence,
   snapshots, journals and spool. Verify restore offline. Never edit trusted digests.
2. Implement and independently review dual v1/v2/v3 readers and v3 publication,
   state restoration and tombstone migrations **before** a new ACTIVE pointer.
   Old readers must fail closed on v3, never guess Hive partitions. Preserve all
   frozen v1/v2 schema and digest behavior. This ADR itself changes none of them.
3. Inventory trusted v2 current **and retained** observations from ledger-bound
   origins and pinned bytes. Verify hashes/schema/rows/current secret scans and
   withdrawn status. Missing provenance or archive bytes blocks migration; do not
   infer evidence from a Hub listing. Freeze a bootstrap plan mapping every old
   file hash and observation envelope to its new logical digest and physical pack.
   Preserve zero observations and previous chains. Bootstrap does not collect data.
4. Re-publish the entire selected view and retained archive once into the approved
   successor repo pair, using bounded bootstrap chunks described above. Convert
   Arrow data to v3 without reparsing provider raw with a new parser. Preserve
   original producer IDs/times; bootstrap is the physical publisher only. Record
   old/new full inventory roots, byte hashes, logical equality and pinned SHAs.
   Use a dedicated reviewed bootstrap state machine, not today's 60-pair bootstrap
   or a manual upload outside the sealed writer.
5. Verify complete private inventory, complete public inventory and unchanged head,
   then compare full query multisets, cancellation exclusions, exact K coverage,
   zeros, previous links, provenance pages and pagination with v2. Confirm retained
   observations can be reconstructed and withdrawals cannot reappear. Atomically
   activate only after ledger binding and workspace guards pass. A cold unattended
   state restore and MCP search/coverage test are mandatory before scheduling.
6. Rollback before cutover simply leaves v2 ACTIVE/repo configuration unchanged.
   After cutover, stop writers and either return to the untouched trusted v2 repo
   and snapshot using its verified pins/serving guard, or publish a new v3 rollback
   release for old logical selection. Public discovery/config rollback is explicit,
   not implied by a local pointer swap. Keep the original v2 repo read-only and
   unsquashed for at least **90 days and until explicit owner sign-off**, and retain
   pinned historical releases thereafter under the chosen epoch policy.

Do not maintain a forever-dual v2/v3 head: retaining the original per-observation
layout alongside v3 defeats file-count reduction. If same-repo migration is chosen
instead, v2 paths remain until all readers migrate and rollback is tested; their
later removal needs explicit layout-retirement mappings, not observation withdrawals,
and changes the old current-head rollback guarantee. This is a separate approved
variant with full operation/file counts, not an implicit optimization.

The **public dataset README** must say: layout/data/manifest v3 and minimum reader
version; current-only vs history paths; explicit default `data_files` enumerating
only current files; no broad `data/**/*.parquet` glob; year packing does not mean
whole-year coverage; zero vs uncollected; rows' original producer/time provenance;
latest selection is not an all-observations union; no inferred cancellation or
freshness SLA; `legal_verified=false`; example pinned-revision loading; supported
coverage/MCP entry points; migration date and old immutable repo/revision links;
child-release atomicity and incomplete-bootstrap warning; epoch discovery and
revision-retention policy; explicit rollback limitations. Do not publish raw
payloads, secrets, operator identities or local paths. Viewer/indexing support for
the explicit yearly config is a smoke gate, not assumed from Arrow support.

## Alternatives and consequences

| Option | Assessment |
|---|---|
| Keep v2, just hash-shard UUID folders | Low implementation cost and preserves immutable paths, but does not reduce total files, tiny-file overhead or history growth. Rejected as the long-term solution. |
| All observations in one mutable yearly file, filter by manifest | Fewer copies, but naive HF readers/viewer would mix versions; full-query verification would scan archives and zero provenance still needs metadata. Rejected for the default public view. |
| Current yearly files; history only in Git | Lowest head count, but weakens explicit retained-inventory preservation and couples provenance availability to history/squash. Rejected. |
| Province/year or a few huge monoliths | Better compression/file count, but amplifies rewrites, bounded scans and repair scope; revisit after representative measurement. |
| Chosen current yearly plus packed history | Moderate path count, explicit public current view and retained logical provenance, at the cost of two writes/service on refresh, new row/catalog trust machinery and slower historical rollback. |
| Immutable content-addressed generations per release | Simplifies old file availability and pointer-last publication but accumulates paths; needs reviewed GC/archival. Not silently combined with this mutable-path design. |

Xet does not remove local O(current/retained bytes) hashing, decoded secret scans,
evidence traversal, snapshot storage, frozen spool growth, private state limits or
MCP pre/post verification. Fewer larger files are primarily a layout/transfer
improvement, not a proven latency cure. Co-locating observations also enlarges the
blast radius of corrupt files and demands stronger row-level validation.

## Approval questions and rollout gates

The owner must answer these before implementation or public structure changes:

1. Approve current yearly packs plus packed history, the public provenance columns,
   explicit zero-only metadata and one-time re-publication? Prefer coarser regional
   packing instead despite larger rewrite/repair units?
2. Accept up to four independently atomic child releases/day (partial daily progress),
   or require all 60 pairs to become visible atomically? Accept the new job/recovery
   contract and possible smaller batches when byte/split limits intervene?
3. Approve successor repository epochs without renaming/deleting old repos, a
   discovery link change and indefinite preservation of recorded public **and staging**
   pins? If one permanent dataset ID is mandatory, which history-performance cost
   or explicitly weakened old-pin availability is acceptable?
4. Accept rollback by new verified re-publication when yearly paths changed, rather
   than promising the old local-pointer toggle always works? Is the minimum 90-day
   v2 compatibility window sufficient for external consumers?
5. What is the authorized scope and retention budget: actual district count (the
   code's planning discussion uses 269, not this model's 250), administrative code
   history, number of assets, observation frequency, and continued indefinite
   archive retention? Sale-only 2006–2010 needs a separate coverage/pair policy.
6. Approve observed CDC behavior only after representative offline and separately
   authorized live Xet measurements show acceptable reuse, upload latency and
   cold-run verification cost? The synthetic test did not prove an advantage.
7. Can the proposed national metadata, decoded-file, 512 MiB delta, disk/spool and
   private 2 GiB state-bundle bounds be met? If not, approve a separate evidence
   archival/state design, not deletion of provenance or blind cap increases.
8. Approve public visibility of an explicitly incomplete bootstrap repo before
   cutover, and verify HF viewer/config behavior plus private-to-public copy
   permission/availability? If not, choose a separately reviewed bootstrap protocol.

Required independent review/test gates: frozen v1/v2 compatibility; v3 logical
multiset and zero equivalence; forged row provenance and origin-cycle rejection;
shared-file nonduplication; tombstone-after-union across repacking and epochs;
changed Xet hash with unchanged asserted LFS hash; missing-Xet safe fallback;
changed-file downloads at both destination SHAs; exact 96-op and byte caps;
crashes/lost responses at every child/bootstrap boundary; history pin availability;
rollback re-publication and cold unattended restore; national metadata memory
limits; deterministic bytes with insert/delete/re-observation and null dates.
Only subsequent approved implementation and supervised smoke can satisfy these
operational gates. This documentation-only change claims none of them as passed.
