<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# ADR-0012: Simple S layout with immutable release packs

> **적용 범위:** 누적 거래 자료를 변경하지 않는 릴리스 팩으로 구성하는 S 레이아웃과 기존 저장소의 전환 조건을 기록한다.
>
> **주의:** S 선택은 운영 전환 완료를 뜻하지 않는다. [운영 절차](../RUNBOOK.md)의 감독하 전환과 복원 검증을 별도로 거친다.

**Status:** S selected by the owner on 2026-11-15; bounded implementation submitted
for independent review. Production cutover and nationwide resource/Hub-viewer
rollout gates remain pending. See implementation notes below.

**Date:** 2026-11-15

**Deciders:** Dataset owner/user, runtime orchestrator integration review.

This revision replaces the earlier mutable retirement-pack/child-release/epoch
proposal after independent review. The owner selected S and immediate in-place
migration, not a successor repository or a 90-day dual period. This document does
not execute that decision: no application code, collection, tags, migration,
publication, history rewrite, repository creation or scheduler change occurs here.
Operational readers/writers remain v1/v2 until separately implemented and reviewed.
`kapa-runtime-release/3` and `kapa-runtime-data/3` are new versioned contracts;
manifest, Arrow schema and layout versions are not interchangeable.

## Context and inspected implementation

Operator-supplied measurements: two daily snapshots yielded **214 selected Parquet
files**, median **29 KB**, range **10–144 KB**, with about **120 data files** in a
daily publication. The offline public sample below independently contains 120 and
214 selected files. These are selected inventories, not the complete retained tree.

Planning inputs supplied from HF documentation are fewer than 100,000 files/repo,
fewer than 10,000 entries/folder, roughly 50–100 files/commit, a 60-second commit
HTTP timeout, and degradation after a few thousand commits. Xet chunks target
about 64 KiB and can reuse content across files/revisions. These are guidance, not
contractual quotas or latency guarantees; no real network was used here.

Inspected baseline in `src/kapa_runtime/`:

- `storage/parquet.py`: frozen v1/v2 schemas already contain `observation_id`;
  monthly files use Zstandard, no dictionary encoding, 65,536-row groups, no CDC.
- `releases/manifest_v2.py`: K = `(lawd_code, deal_ymd, service_id)`, exact
  selection/coverage, nonempty file lists even for zero, and globally unique
  selected physical paths. Flat, hash-bound coverage shards have 16 MiB/file,
  1,024 shards, 4,096 entries/shard and 250,000 aggregate-entry limits.
- `releases/snapshot.py`: immutable observation paths, original-producer checks,
  previous-observation links, explicit inventory and new-directory materialization.
  `_sharded_selection` preserves untouched blocks, names changed ones by SHA-256.
- `pipeline.py:_retained_owners`, `_promotion_retained_files`, and
  `releases/batch.py`: ledger-bound origins, historical conflict detection,
  staging/public ownership union then tombstones, frozen spool/journal, pinned
  destination verification and CAS/head guards. **Old coverage shards accumulate
  at head** because historical inventories retain them; only the selected root's
  references are bounded. They do not disappear merely because the root changes.
- `storage/state.py:record_snapshot`: immutable parent/member/exact-selection
  evidence. `storage/snapshot_query.py`: one partition owner per path, explicit
  scans and full-current-inventory pre/post checks. These need a versioned S
  adapter; today's per-partition file ownership cannot read shared packs unchanged.
- `planning.py:Budget/plan_day`: at 60 pairs/day the default shares are refresh
  20% (12), audit 5% (3), backfill 75% (45). Unused shares flow to backfill.
  Literal **269 is not a planner constant**. It appears in planning documentation
  (and as the source registry's provenance count), not a fixed code capacity.
  `accumulation.py:lawd_reference` computes the policy-filtered runtime codes.
- `state_bundle.py`: private continuation state uses flat `blobs/<sha256>` and
  has separate evidence/spool/tree/operation growth. Public S does not fix it.
  **ADR-0013 (state-bundle sharding, separately authored)** is the dependency for
  unattended Actions operation; its design/implementation is out of scope here.
- ADR-0010/0011 and the existing trust boundary remain: public reviewed market
  only; raw/evidence/state private; trusted serial local writer/ledger; terms,
  credential, workspace, pinned revision and read-only MCP guards stay default-deny.

## Decision: S, one dataset identity and one daily release

### 1. Three data/metadata roles

```text
data/current/sale/sido=11/year=2026.parquet
data/current/rent/sido=11/year=2026.parquet
data/releases/2026/<release_id>.parquet
manifests/selection/sido=11.parquet
manifests/release.json
```

1. **Mutable derived current view:** one file per `(sale|rent, sido, requested
   year)`, sorted by `(deal_ymd, lawd_code, contract_date NULLS LAST, fingerprint,
   record_version_id, canonical row bytes)`, preserving duplicate multiplicity.
   Requested month, not nullable contract date, determines year/month placement.
   Month-aligned row groups within each pack/bucket. Following the owner's review
   correction on 2026-11-16, large months split deterministically into bounded groups;
   no group spans months. Small months normally retain one group. Zero-only
   months have selection metadata, not sentinel transaction rows. Empty years may
   omit data; capacity counts conservatively reserve them.
2. **Immutable, write-once release pack:** `data/releases/YYYY/<release_id>.parquet`
   contains **all rows of all observations that producer release produced**, sale
   and rent together, not only rows that later remain selected. YYYY is producer
   publication year. A re-observation is stored in its new producer's daily pack;
   the old pack is not edited when selection changes. A zero-only release still
   has a valid empty pack plus bound observation envelopes. Bootstrap groups
   imported observations by their **original producer**, never relabels them as
   bootstrap-produced. Release ID/path reuse with different bytes refuses.
3. **Mutable selection index:** `manifests/selection/sido=NN.parquet`, **one row
   per K** in the declared-or-observed domain, including zero and not-collected
   state. Each observed K selects exactly one observation and its producer pack;
   gap rows carry no invented observation. Root lists exact selection/current/pack
   references with hashes, sizes, schemas, counts and bounded inventory evidence.
   Coverage sets derive from explicit membership/status fields, never a geographic
   Cartesian product. Selection remains authoritative even if current is rebuilt.

Release packs carry digest-bound observation envelopes (including zero, previous
links and per-observation row digests) in explicitly bounded pack metadata; roots
and trusted ledger publication evidence bind their producer and exact pack bytes.
They do not require a separate permanent file per observation or daily JSON
catalog. Historical root manifests remain at pinned revisions and in private
trusted state. At head, one root and stable per-sido selection paths replace the
v2 accumulating hash-named coverage files. Removing old metadata during migration
requires explicit retirement evidence, not an assumption that v2 already GCs it.

The authoritative retained paths still have **one producer each**. Keep the v2
`_retained_owners` model, historical conflict detection and union-before-tombstones;
add v3 path/schema/envelope validation, not a second logical-vs-physical ownership
system. Current files are replaceable projections governed by the current root,
not retained observations and not substitute owners of historical data. Selection
changes do not rewrite immutable packs. Shared-pack K membership needs a v3 reader,
but never makes a physical pack jointly owned by several producer releases.

Only current data above **64 MiB compressed** splits by stable, persisted hash
buckets; normal files use exactly the short unbucketed path above. Overflow paths
are explicitly enumerated, for example
`data/current/sale/sido=11/year=2026/bucket=00.parquet`. Split routing is versioned
and stable over subsequent updates, never inferred from a listing; recursive byte
prefixes are allowed only with bounded explicit references. Enforce stricter decoded
row/column/string/batch/resource limits too; refuse rather than allocate unsafe
monthly groups. Do not silently replace monthly groups by 16,384-row groups.
Immutable daily release packs must fit the existing safe file/read limits; if one
would not fit, admit fewer complete pairs **before** freezing the release. Do not
invent archive buckets or children to avoid the one-pack/one-daily-release decision.

### 2. Provenance and validation

Public rows contain the existing normalized fields plus explicit **`service_id`,
`deal_ymd`, `fetched_at`, `producer_release_id`, `evidence_digest`, `observation_id`**
(the last already exists). Preserve original producer, observation/run identity,
requested month, timestamps, evidence, version IDs and source references during
repacking. Re-observation genuinely changes provenance across its rows even when
business values barely change. Raw responses, secrets, operator identities and
local paths never become public. Public evidence digests are commitments, not a
claim that the underlying private evidence is publicly disclosed or legally verified.

A versioned, length-delimited logical row digest uses fixed field order/types,
exact decimals, UTC microsecond timestamps, ISO dates, explicit nulls and finite,
canonical `extra` JSON. Sort canonical complete rows for each observation and keep
multiplicity. Bind K, schema and row count in the digest domain. The observation
envelope additionally binds run/time/parser/evidence/status/previous link. There
is no future root digest in row bytes: self-origin stays null in producer metadata,
resolved through a separately trusted published-ledger binding as in v2. Inherited
origin digests and same-K acyclic previous links must match original evidence.
A digest mentioned by an untrusted manifest is not publication authority.

Validate current as the exact logical multiset selected from trusted release
packs: no missing/extra observations, wrong K/service/producer, duplicated scans,
altered rows or multiplicity, or silently dropped neighboring months. Per-K row
counts/digests and the complete current-view digest must agree with selection and
release-pack evidence. Publication and maintenance validate every current file. Under the owner's
2026-11-16 query-scope correction, read-only S requests instead verify the explicit
service/sido/year file closure needed by the query (including every bucket of a
referenced observation), before and after reading. All selection metadata remains
hash-bound and checked; unread data-file corruption is not claimed detected.
V2 retains its full-current-inventory policy. A pack is scanned once; per-observation predicates/joins must not replicate it for
every referencing K. Zero is an envelope/index row with zero payload rows, not an
absent/uncollected result. Disappearance on re-observation is not cancellation.

**Linux and Windows byte identity is not assumed.** A rebuild may have the same
logical digest but different Parquet bytes. Published physical SHA-256/size remains
mandatory at each pinned destination. An immutable release-pack repair needs the
exact expected bytes; logically equivalent re-encoding does not authorize replacing
that path/hash. Rebuilt derived current bytes require a newly frozen root and
verified publication even when logically equivalent. Pin writer/library profiles
for repeatability within a build, not a cross-platform proof.

Keep ledger parent/batch-member/exact selection binding, canonical root digests,
current inventory hashes, coverage, tombstone root and cursor invalidation.
Preserve bounded read-only query/provenance output, 100-entry provenance response
cap/truncation summary and complete coverage pagination; do not pass new physical
columns blindly into today's `TransactionRecord` constructor. MCP remains local,
credential-free, read-only and `legal_verified=false`. Release-pack audit is a
publication/maintenance responsibility, not falsely included in an MCP current-view
pre/post verification claim.

V2 limits are not silently reinterpreted for Parquet metadata. For the separately
versioned S reader, propose root <=16 MiB, each selection file <=64 MiB stored and
<=64 MiB decoded canonical payload, aggregate root/selection <=256 MiB in both
stored and decoded canonical payload, <=250,000 K and <=16,384 explicit file refs.
Stream bounded batches and test RSS separately; file size is not an RSS guarantee.
This deliberate selection-file limit accommodates a large sido that exceeds the
old 16 MiB JSON limit without adding extra selection paths. National rollout must
pass serialized-size, decoded-resource and memory fixtures; no automatic cap raises.
Historical pack-envelope audits have separate bounded streamed budgets and never
implicitly traverse an unbounded parent graph inside an MCP request.

### 3. Trust, withdrawal and retained history

ADR-0011 stays the verification contract: full tree enumeration, trusted expected
bytes, safe rehashed cache files, current-invocation schema/row/secret checks,
visibility, CAS/head guards, frozen recovery spool and journals. Every new/changed
file is downloaded and verified at **each destination's returned full commit SHA**;
staging equality never substitutes for public destination verification. A copied
file or logical digest is no exception to exact physical-byte verification.

**Xet-hash fast-path verification and server-side copy are deferred to a future,
separately reviewed ADR; this ADR only references that work.** No new `xet_hash`
receipt, LFS-trust change, copy fallback or verification shortcut is introduced.
The Hub's authenticated service remains trusted under ADR-0011, not an independent
signed transparency log. Xet optimizes possible transfer/storage reuse, not trust.

Deselection is not withdrawal. **Withdrawal uses permanent observation-ID
tombstones**, applied after staging/public retained ownership union and before
selection, restoration, migration or rollback can revive anything. Convert legacy
path withdrawals to trusted observation IDs; ambiguity refuses. Retain historical
conflict evidence even for withdrawn observations.

A rare explicitly authorized **maintenance rewrite of the affected release pack**
removes only tombstoned observations and rebuilds affected current files/index/root.
This is the documented exception to write-once, not routine compaction: bind old
pack hash, new hash, producer, authority, withdrawn IDs and exhaustive logical
unchangedness of every surviving observation. Keep the same original producer;
maintenance is not a new observation producer or a second ownership layer.
Historical ownership conflict checks permit only that exact ledger-authorized
transition, never a generic immutable-path overwrite. Verify both destinations and
recovery bytes. Head removal does not erase old commits, tags, caches or downloads.
Pack rewrite/rollback that cannot fit the daily maintenance budget stops for an
explicitly reviewed plan; it must not silently weaken limits or split observations.

## Scale and daily budgets (recomputed for S)

### Assumptions and formulas

Baseline is end-2026; t=1/5/10 means end-2027/2031/2036. Capacity examples use
D=25 districts/P=1 sido (Seoul), or **D=250/P=17 (national planning scenario)**,
one apartment asset, sale from 2006, rent from 2011, no code churn and unsplit
current packs. These are capacity assumptions, not authorized/verified coverage.
The planner currently collects the common period from 2011; sale-only 2006–2010
requires a separate owner scope/pair-policy decision. A historical year at head
need not have every month observed.

D=250/P=17 is deliberately comparable to the earlier national model, **not** an
assertion about today's registry or actual RTMS geography. Local registry inspection
finds 269 active source entries, 256 after the default parent-city filter, and
16 distinct raw two-digit prefixes (including anomalous `12`). Correct historic
codes, excluded aggregates and real sido routing must be validated before national
rollout. The number 269 is not hardcoded into the planner. Substitute approved
actual D/P/per-sido counts in the formulas, never silently advertise nationwide
coverage from these estimates.

Let C=6 fixed control files (root, card, quality, schema, attributes, one reserve),
R0=pre-baseline immutable producer packs discovered by trusted migration inventory,
E=overflow buckets/extra explicit controls. Then:

- Current files `Ncurrent = P * ((2026+t-2006+1)+(2026+t-2011+1)) = P*(37+2t)`.
- Selection files `Nselection=P`; future daily release packs `Nrelease=365t`.
- **Head files `Ntotal=P*(37+2t)+365t+P+6+R0+E`**, assuming publication every day.
  Idle days create no release/commit. Deletes/withdrawals can reduce this count.
- Selected K capacity `K=12*D*(37+2t)`; v2 selected monthly data alone would have
  this many files, before retained observations and accumulating coverage shards.
- Ordinary per-destination commits `365t`; no child releases. Private staging still
  receives one separately verified commit/day, public one/day. “One repo” means
  one permanent public dataset identity, **not removal of private staging/state**.

| Scope | t / end | Current packs | New release packs | Selection | K capacity | Head files incl. 6 controls, before R0+E | Commits/destination |
|---|---|---:|---:|---:|---:|---:|---:|
| Seoul | 1 / 2027 | 39 | 365 | 1 | 11,700 | **411** | 365 |
| Seoul | 5 / 2031 | 47 | 1,825 | 1 | 14,100 | **1,879** | 1,825 |
| Seoul | 10 / 2036 | 57 | 3,650 | 1 | 17,100 | **3,714** | 3,650 |
| National scenario | 1 / 2027 | 663 | 365 | 17 | 117,000 | **1,051** | 365 |
| National scenario | 5 / 2031 | 799 | 1,825 | 17 | 141,000 | **2,647** | 1,825 |
| National scenario | 10 / 2036 | 969 | 3,650 | 17 | 171,000 | **4,642** | 3,650 |

The review's roughly 4.3k national shorthand is not the 17-sido calculation:
17*(37+20)+3,650+17+6 = **4,642**, plus actual R0/E. No UUID directory per observation
remains. Release-year folders have about 365 files, current sido folders about
22–32 year entries at these horizons; count bucket directories and all metadata
as well as files in preflight. Warn at 60,000 files/repo, refuse at 80,000 or before
a folder would reach 8,000 entries; these are internal safety margins below supplied
guidance, not permission to accumulate accidental compatibility/hash-shard trees.
Release paths stay present at head without relying on old commit availability.

### Observation/retirement bytes: corrected lane accounting

For illustrative bytes only, b=**29,000 bytes/monthly observation** (decimal 29 KB,
not 29 KiB); compaction/provenance changes mean it is not a real writer-size bound.
At q=60 pairs/day, total new pack input is `2*q*b = 3,480,000 B = 3.319 MiB/day`
or `2*q*365*b = 1,270,200,000 B = 1,211.357 MiB/year` in either geography. D/P
changes current-view rewrite sizes, not the fixed daily collection quota.

With occupied default lanes, only `q*(.20+.05)=15` pairs/day re-observe selected
pairs, so superseded payload is `2*15*365*b = 317,550,000 B = 302.839 MiB/year`,
**one quarter** of the earlier all-60-pairs retirement estimate. Over 1/5/10 years,
new release input is 1,211.357 / 6,056.786 / 12,113.571 MiB; the superseded subset
is 302.839 / 1,514.196 / 3,028.393 MiB. These are not additive: the subset already
resides in previously immutable packs. S has **no retirement-pack write**. Unseen
refresh-lane pairs are backfill, so even 15 is an upper estimate while filling
history; after backfill exhaustion the planner may simply underfill rather than
redirecting all 60 to refresh/audit. Revisit estimates if the lane policy changes.

### One daily commit: <=80 operations and <=400 MiB

Preflight **the exact coalesced delta at both destinations** before freezing the
approved daily pair set. Add/Copy/Delete all count; changed bytes count complete
logical Add/Copy file sizes, **not Xet new-chunk bytes**. Deletes count operations,
not upload bytes; verification/restoration still needs their old bytes. Retained
unchanged release packs cause no delta op. In ordinary unsplit operation:

`ops = U + S + 1 release pack + Cday`,

where U is distinct changed current service/sido/year files, S distinct changed
selection files, and conservatively Cday=6 changed controls. Thus `ops=U+S+7`.
For q pair updates, `U<=2*min(q, P*Ypair)` and `S<=min(P,q)`, before overflow;
`Ypair=16+t` common service-years. Coalesce all months/districts sharing a pack.
A clustered Seoul day touching <=5 shared years takes <=10+1+1+6 = **18 ops**,
not a geography-wide guarantee. Scattered old audits can touch more years.

For a transparent stress model, reserve m=**1,024 bytes/K** for the *entire*
selection entry/envelope/reference payload and H=**1 MiB** for daily controls.
This is a planning allowance, not measured compression or a schema maximum.
For even per-sido district density and a full 12-month year:

- Full current service/sido/year file proxy `L=12*(D/P)*b`:
  Seoul 8.297 MiB; national average 4.881 MiB. Hot sidos can be much larger.
- Reserve **all** selection bytes `M=K*m` for a scattered day (even when fewer
  selection files actually change); full daily release proxy `A=120*b=3.319 MiB`.
- `daily_bytes = U*L + A + M + H`.
- Whole two-service current-pack groups that fit this conservative reservation:
  `g=min(60, P*Ypair, floor((80-P-7)/2), floor((400MiB-A-M-H)/(2L)))`;
  admit at most `U=2g` distinct groups before exact-byte preflight.
  Multiple pairs in one group can still fit; **g is not the allowed pair count**.

| Scope | t | Full selection reserve M (MiB) | Scattered 60-pair proxy ops / MiB before caps | Capped distinct groups g / current files U | Reserved ops / MiB after group cap | Hard daily ceiling |
|---|---:|---:|---:|---:|---:|---|
| Seoul | 1 | 11.426 | 42 / 297.841 | 17 / 34 | **42 / 297.841** | 80 / 400 MiB |
| Seoul | 5 | 13.770 | 50 / 366.561 | 21 / 42 | **50 / 366.561** | 80 / 400 MiB |
| Seoul | 10 | 16.699 | 60 / 452.460 | 22 / 44 | **52 / 386.085** | 80 / 400 MiB |
| National scenario | 1 | 114.258 | 144 / 704.245 | 28 / 56 | **80 / 391.888** | 80 / 400 MiB |
| National scenario | 5 | 137.695 | 144 / 727.682 | 26 / 52 | **76 / 395.804** | 80 / 400 MiB |
| National scenario | 10 | 166.992 | 144 / 756.979 | 23 / 46 | **70 / 395.817** | 80 / 400 MiB |

These examples explicitly do **not** prove 60 arbitrary national pairs fit. Actual
encoded selection size, row-group overhead, provenance, per-sido skew, overflow,
pack envelopes, repair and README/schema changes all enter the frozen measured
delta. A smaller compressed payload can admit more; a large one fewer. Excess
**complete pairs move to the next day**, preserving planner order/lane fairness and
reporting deferred refresh shortfall. Fit prediction precedes collection; actual
build is the final cap check. Persist already collected but deferred evidence
without relabeling/recollecting it; never publish half a pair or silently alter a
frozen published intent. A single oversized pair stops with an explicit diagnostic.
There are **no child releases or extra routine same-day public commits**. Maintenance
and crash restoration are exceptional, explicit and blocking, not extra quota for
routine collection. The caps are per destination, not an 800 MiB shared allowance.
Private state publication has its own caps in ADR-0013 and is not hidden here.

## Offline Gear-CDC measurement (real public sample)

The superseded synthetic probe compared Parquet **column chunks**, not Xet storage
chunks. Its percentages are removed; they were not upload estimates. This probe
chunks the **complete encoded Parquet byte stream**, including metadata/footer.
All scripts, input inventory, generated packs and detailed output remain in the
session scratchpad, never the repository. Reproduction inputs are the provided
`xet-sample/r1-data`, `r2-data`, script `xet_s_measure.py`, and `xet-s-results/results.json`.
Run the script with Python `-I -B`, explicit `--sample`, `--output` (new directory)
and `--arrow-cache` pointing to the already locally cached Arrow wheel. It imports
no runtime configuration, credential module or network client.

Environment: Python 3.12.13, PyArrow 26.0.1, Windows x86-64, local cached wheel.
The small Python Gear chunker uses a seeded 256-entry 64-bit gear table
(seed `0x584554`), `h=((h<<1)+gear[byte]) mod 2^64`, low-16-bit boundary mask,
**8 KiB minimum / about 64 KiB target / 128 KiB maximum**, resetting at each
boundary and file; a final tail may be smaller. This matches the requested Xet
size parameters, **not the native xet-core table/hash/boundary protocol**. Min/max
truncate the distribution; 64 KiB target is not an exact observed mean. Each
content chunk is identified by SHA-256 for comparison. Results are an offline
sensitivity proxy, not actual Xet hash, upload, xorb packing or server dedup results.

Before contains 120 K / **28,271 rows**. R2 is a complete selected snapshot of
214 K, not 214 wholly new observations. Overlay by K and observation ID yields
**26 re-observed K, 94 new/backfilled K, 94 unchanged K**, **67,081 rows** after.
Months present are 202510 and 202607–202611, across Seoul's 25 districts. Data is
sparse across 2025/2026, not a full-year or nationwide distribution. Identical
observation IDs are checked for logical equality, not mistaken for re-observations.

The sample provides Parquet rows but no authenticated release envelopes.
`service_id`/`deal_ymd` come from partition keys; `fetched_at` uses existing
`last_seen_at`; measurement-only `producer_release_id` uses a first-seen sample
label and `evidence_digest` the source-file SHA-256, stable for inherited rows.
**These latter values are explicit proxies, not recovered authentic provenance.**
The offline schema is marked `offline-S-layout-proxy/1`, not a publishable release.
Real business rows/observation IDs remain unchanged; no synthetic replication or
invented historical months inflate the dataset. Authentic envelope-column values
and denser years require another fixture before claiming production reuse rates.

Writer profile: Parquet 2.6, Zstandard level 3, dictionary off, data page 1.0,
1 MiB data-page target, 1,024 write batch, statistics on, page index/checksum off,
Arrow schema stored, decimal-as-integer/byte-stream-split/INT96 off, no pandas or
volatile metadata. Two row-group alternatives are **month boundaries** or fixed
**16,384 rows across the sorted year**. CDC on uses PyArrow experimental defaults
`min_chunk_size=262144, max_chunk_size=1048576, norm_level=0`; those are
**pre-encoding Arrow bytes**, not Xet's 64 KiB encoded-file chunks. All combinations
have logical multiset round-trip checks and same-build repeated-write equality.
No Linux build was tested or cross-platform byte identity claimed.

For each profile, pool all before-file chunk hashes. New bytes are the **sum of
after-chunk lengths whose hashes are absent from that before pool**. Denominator
is **all after file bytes**, byte-weighted (not average per-file percentages).
No cross-profile reuse or possible dedup among newly introduced after chunks is
credited. All after files changed in this sample, so changed-file-only and full
post-state denominators coincide. “Off” below disables **Parquet CDC**, not the
outer Gear chunker; every row uses the same outer chunking method.

| Pack layout | Row groups | Parquet CDC | Files before → after | Before bytes | After bytes | New chunk bytes | New / after bytes |
|---|---|---|---:|---:|---:|---:|---:|
| **S sido-year** | **month** | **off** | 4 → 4 | 3,006,474 | 6,974,511 | **5,532,275** | **79.32%** |
| S sido-year | month | on | 4 → 4 | 3,008,316 | 7,022,390 | 5,927,800 | 84.41% |
| S sido-year | 16,384 rows | off | 4 → 4 | 2,904,717 | 6,836,281 | 6,836,281 | 100.00% |
| S sido-year | 16,384 rows | on | 4 → 4 | 2,903,515 | 6,840,746 | 6,557,170 | 95.85% |
| District-year | month | off | 52 → 52 | 4,058,058 | 8,745,434 | 8,514,160 | 97.36% |
| District-year | month | on | 52 → 52 | 4,058,058 | 8,745,434 | 8,514,160 | 97.36% |
| District-year | 16,384 rows | off | 52 → 52 | 3,440,935 | 7,392,527 | 7,392,527 | 100.00% |
| District-year | 16,384 rows | on | 52 → 52 | 3,440,935 | 7,392,527 | 7,392,527 | 100.00% |

**Recommendation: S sido-year, monthly row groups, Parquet CDC off.** Monthly S
reused 20.68% of after bytes in this proxy. Turning CDC on made **395,525 more
bytes novel (+7.15%)**, increased after bytes by 47,879 and worsened new-byte ratio
by 5.09 percentage points. CDC slightly helps fixed-row S grouping here but still
loses to month/off; district files are too small/sparse to gain from its default
page boundaries. This is not evidence to change granularity or enable experimental
CDC. A high new-byte ratio is unsurprising with 94 backfilled K and 26 full-provenance
re-observations. No bandwidth, cost, native-Xet reuse or wall-clock speedup is
promised. Release-pack new bytes and metadata/verification transfers are additional
to these current-view-only numbers and were not benchmarked as an upload session.

## Commit history, in-place migration and rollback

One public repo identity; no repository epochs, successor repos, routine child
releases or automatic squash. With one ordinary commit/day, 1/5/10 years add
365/1,825/3,650 commits per destination; emergency/migration commits also count.
**Review around 1,500 commits** (about 4.1 years at that pace), not automatic rollover.
Keep history by default even if latency degrades. An owner-approved squash is
eligible only after a **private scratch-repo test verifies that required tags
survive `super_squash_history` and still resolve/download the tagged trees**.
This offline task performs no such network test. Tag survival is a prerequisite,
not proof that every untagged full SHA remains hosted or rollback remains possible.
Inventory all public/staging revision dependencies, verify backups/restore and
obtain owner approval for exact retention impact before any history rewrite.

The migration decision is **in place now**, after code/review gates, not a deferred
90-day compatibility period:

1. Stop scheduler/serial writers, finish or explicitly recover pending v2 jobs,
   back up trusted closed state/spool/evidence and verify an offline restore.
   Implement versioned S reader/writer/selection, exact cap admission and migration
   authority first. Preserve frozen v1/v2 schema/digest semantics and fail closed
   in old readers; this ADR does not make current code accept v3.
2. Resolve current **and retained** v2 observations, producer evidence, zeros,
   previous links, coverage, path withdrawals and accumulated coverage shards.
   Download/verify trusted pinned bytes in the authorized rollout, not by a listing
   alone. Missing origins, retained bytes or ambiguous legacy tombstones block.
   Freeze explicit old-file/observation → original-producer-pack and logical-digest
   mappings. Migration is not recollection or renormalization with a new parser.
3. Tag the **last verified v2 commit `v2-final`** at the actual dataset destination
   (and retain the corresponding staging pin/tag). Verify its resolution before
   destructive cleanup. Do not move an existing conflicting tag. Add S current,
   original-producer release packs, selection and complete root/README. Private
   stage and verify first, then public commit and verify exactly as usual.
4. **Delete `data/observations/` in the same or the next commit**, with explicit
   layout-retirement authority, **not observation withdrawal**. Retire obsolete
   coverage shards and other legacy data paths after the inventory mapping proves
   every retained observation is preserved. Next-commit overlap is a migration
   boundary, not a 90-day dual head. Keep old trusted ledger evidence, not thousands
   of duplicate public compatibility files. Do not pretend current per-file delete
   code already implements a bounded prefix-delete migration.
5. Count the exact migration operations and bytes separately: `Nadd_current +
   Nadd_producer_packs + Nadd_selection + Ncontrols + Ndelete`, with all changed
   file sizes. A reviewed HF **directory Delete**, if supported/authorized, can be
   one API operation but must enumerate and authorize **every descendant** first;
   per-file deletion of >=214 selected files alone already exceeds 80. The actual
   retained count R0 is unknown. No inference from the two selected samples proves
   migration fits 80/400 or that a single prefix deletion is available. If staging
   preparation/cutover plus the permitted next cleanup commit cannot satisfy caps
   with bounded folder deletes, **stop and ask the owner for a narrowly scoped
   migration-only exception**. Do not invent a successor, child releases, unbounded
   multi-day partial roots or a quiet cap exemption. No public incomplete root or
   S ACTIVE is accepted. Migration is idempotent under its frozen journal and both
   old/new exact trees remain recovery-verified until cutover completes.
6. Compare complete v2/S current logical multisets, zero/gap coverage, cancellations,
   provenance, previous links, pagination and retained reconstruction; test
   observation-tombstone nonresurrection. Activate only after complete pinned
   verification, ledger binding and workspace guards. Cold state restore under
   ADR-0013 and local read-only query/coverage tests precede unattended Actions.

The public README notice must explain migration date, `v2-final` pinned loading,
minimum S reader and layout/schema versions, default **explicit current-only**
`data_files` (never `data/**/*.parquet`), release-pack history versus current
selection, sparse-year coverage, zero versus uncollected, original public row
provenance, no inferred cancellation/freshness/legal verification, exact coverage
entry points and rollback/retention limitations. Do not publish raw/local details.
HF viewer/index behavior needs a separately authorized smoke, not an Arrow claim.
This design-only commit does not modify that dataset README or create the tag.

After removal of v2 paths, historical pinned `v2-final` reads may work while the
tag/revision is hosted, but old ACTIVE is **not necessarily served at today's head**.
Preserve `active_target_not_served_at_head`; do not bypass it because a tag exists.
For service rollback publish a new parent-bound S release/root selecting trusted
old, nonwithdrawn observations from retained packs, rebuild/verify derived current,
then activate. A local historical snapshot/pinned read is different from public
current-view rollback. Never restore a withdrawn observation or mutate old producer
identity. Current bytes must match the new published root, not a hypothetical
cross-platform reconstruction of an old SHA.

## Alternatives and consequences

| Alternative | Assessment |
|---|---|
| V2 with UUID prefix sharding only | Fixes a flat folder, not total files/tiny-file overhead or accumulating coverage shards. Rejected long term. |
| Earlier mutable district-year retirement packs | Routine history rewrites, relocation/ownership machinery and extra validation; review also found retirement bytes overstated ~4x. Replaced by immutable daily producer packs. |
| District-year current packs | More paths and worse chunk reuse in this sample; smaller isolated repairs, but not the owner's S decision. |
| History only in Git | Smallest head but ties retained reconstruction to revision hosting/squash. Rejected: retain immutable release packs at head. |
| Child releases / epochs / successor plus 90-day dual period | Added recovery/discovery state and compatibility trees; explicitly rejected by owner. |
| **S: sido-year current + immutable release packs + per-sido selection** | Chosen: one authoritative producer/path, simple head inventory and daily commit, but duplicate current/history storage and larger current rewrite/repair units. |

Xet does not remove local O(inventory bytes/rows) hashing, decoded secret scans,
trusted evidence traversal, full query checks, spool growth or private state limits.
Fewer files do not prove lower verification latency. Corruption of a larger pack
has a larger blast radius. Selection metadata/ledger history still grows, and
indefinite observation retention grows bytes even when file counts look small.

## Remaining owner questions and implementation gates

Already decided, **not questions again**: S paths/provenance/month groups,
one dataset identity, 80 ops/400 MiB daily cap, one ordinary commit/day, immediate
in-place migration with `v2-final`, no children/epochs/automatic squash, separate
ADR-0013, default CDC off and deferred Xet fast-path ADR.

Remaining conditional decisions:

1. Approve actual nationwide district/historical-code/sido routing and timing
   after reference anomalies and state/metadata bounds are resolved? Authorize
   sale-only 2006–2010 only with a separate pair/coverage policy, or keep common-period
   collection. Capacity modeling does not decide those scope questions.
2. If the measured retained v2 migration cannot fit the same/next cutover commits
   under 80 ops/400 MiB with safely bounded directory deletion, approve an explicit
   one-time migration budget exception or stop until another in-place bounded plan
   is reviewed? No exception is granted by this ADR.
3. At ~1,500 commits, retain history and accept measured performance, or authorize
   the prerequisite private tag-survival/restore experiment before considering
   squash? No tag-survival or untagged-SHA preservation promise is made now.

Required independent implementation gates: frozen v1/v2 compatibility; exact
logical current/selection/release-pack equivalence and duplicate multiplicity;
forged provenance/origin and cycle rejection; single-producer pack ownership;
zero/gap/coverage/provenance pagination; month row groups and >64 MiB bucket
behavior; cross-build logical equivalence without byte-identity assumptions;
withdrawal-after-union and exact maintenance rewrite preservation; unchanged
ADR-0011 cache fallback and changed-file downloads at both destination SHAs;
coalesced <=80-op/<=400-MiB admission with overflow/deferred-pair fairness;
crashes/lost responses at stage/public/cutover/cleanup boundaries; directory-delete
allowlist safety; v2-final readability and current-head rollback refusal; national
selection decoded-memory bounds; cold ADR-0013 state restore and read-only MCP.
The offline measurement passed logical round trips and same-build repeat writes
for all eight profiles; **none of these future runtime/migration gates is claimed
passed by this documentation-only change**.

## Implementation notes (2026-11-15)

`releases/layout_s.py` implements release/data v3, selection Parquet v1, canonical
logical proofs, monthly row groups with CDC explicitly off, one immutable pack per
producer, and persisted SHA-256 business-identity first-byte interval routing for
oversized current files. `publish_s.py`, `migrate_s.py` and `s_accumulation.py` wire
that contract into pinned destination verification, CAS, frozen spool/journals,
state continuation, exact bounded deltas, CLI and read-only current-view readers.
The locked Arrow version is 26.0.1; the package minimum is now Arrow 26. New ordinary
v2 jobs refuse until explicit migration; already frozen v2 jobs and old reads retain
their original semantics. S is not silently substituted into a live legacy intent.

The migration previews actual adds/cleanup operations and bytes at both existing
destinations, uses tag API calls with resolution checks, verifies all retained
producer inputs, and authorizes complete descendant sets before a folder Delete.
The installed Hub SDK 1.33.0 counts the Delete object once in `create_commit` and
serializes it as one `deletedFolder` payload item; this is an inspected SDK contract,
not a real-Hub latency/quota measurement. Legacy quality/schema controls retire as
explicit per-file operations and also count toward cleanup's limit. Preparing
candidates have digest-bound checkpoints and atomic snapshot installation; resumed
remote phases use exact frozen trees rather than adopting an arbitrary new head.
Retirement evidence remains distinct from observation withdrawal evidence.

Implemented admission and withdrawal gates:

- `kapa-s-admission/2` separates collection identity from publication admission.
  Complete sale+rent pairs are ordered newest requested month first, retaining
  planner order within a month. Raw/normalized evidence, observation IDs, source
  job, run and fetch time are fixed at collection. Evidence collected by this
  protocol is not yet assigned to a producer release. A producer is assigned
  exactly once when the fitting prefix is frozen; this neither relabels a
  previously assigned producer nor reopens its pack. Existing producer-bound
  jobs retain their original intent and cannot enter the queue. Selection and
  shortfall count only the admitted prefix.
- The publication ledger atomically advances the durable FIFO with publication
  finalization. The next publication works only on the already-collected suffix,
  consumes no new provider quota, and keeps any subsequent suffix in order. The
  queue, preparation checkpoint and evidence are included in ADR-0013 state.
  A leading pair that does not fit on its own stops with
  `layout_s_single_pair_budget_exceeded`. Exact destination preflight must still
  succeed on both pinned ACTIVE parents before any writes.
- `withdraw-layout-s` previews by default and requires explicit apply. A
  `kapa-s-withdrawal/2` journal and published ledger receipt bind the exact
  old/new producer-pack references and withdrawn IDs. No producer changes;
  a wholly withdrawn pack becomes an empty pack at its original path. Current
  and archive logical proofs preserve every survivor (including duplicate rows).
  `kapa-s-tombstones/1` metadata preserves the identity of removed predecessors
  without making them row sources, and permits a withdrawal-created coverage gap
  for one service of a pair. Upgrade S readers before applying maintenance: the
  new reader still reads prior S/v1/v2 releases, but older S readers do not know
  the withdrawal gap or predecessor rule. Ordinary collection still admits only
  complete pairs. Maintenance honors the same caps, verifies private before public, and only
  recovers forward once writes begin. Neither migration nor daily publication
  acquires overwrite authority. Historical pinned bytes are not erased. Unaffected current
  files and selection shards retain their exact bytes. `kapa-s-carried-selection/1`
  binds reused selection shards whose original self-origin remains physically null.
  The reader resolves those origins through the root's trusted producer binding.

Known implementation restrictions relative to the full decision:
- Canonical transaction payload is capped at 256 MiB **per physical file**, not
  across the current view. Row-group/footer and per-column expansion limits remain.
  Current and archive proof scans use checked file streams and bounded Arrow batches;
  exact canonical multiset ordering spills to temporary SQLite (2 MiB page cache),
  preserving the original logical digest contract without snapshot-sized row lists.
  Current construction spills across service/sido/year bases too. Historical audits
  still cap aggregate canonical observation **metadata** at 256 MiB. Publication's
  frozen physical inventory remains a separate storage/resource cost.
- Maintenance requires quiescent writers and verified S parents. It handles
  recorded withdrawals that bind to retained S observations; ambiguous or
  unbound records, missing retained origins/bytes and unavailable predecessor
  evidence refuse. An older already-producer-bound collection job cannot use
  automatic carryover. Queue replay refuses an incompatible scope or a withdrawn
  queued identity; it does not silently discard evidence. Prefix fitting currently
  re-encodes shorter prefixes if needed; it does not guarantee a wall-clock bound.
- Automatic migration undo is limited to an acknowledged pre-cleanup overlap;
  it cannot delete paths outside the frozen S inventory. After either cleanup
  attempt, restoration from `v2-final` requires a separately reviewed owner plan.
  Each new producer freezes its UTC year before building the pack; crossing New Year
  while resuming it never changes the frozen path.

`tests/test_layout_s*.py` covers deterministic logical multisets, physical/logical
corruption, monthly groups, stable overflow routing, explicit apply consent, cap
refusals, pre-collection deferral, local preparation and stage/public add/cleanup
interruptions/lost responses, finalization recovery, bounded restoration, cold state
restore and a credential/Hub-free reader process. The realistic synthetic fixture
has 214 selected K and 240 retained original monthly files across two producers;
its v2/S row results and resolved provenance agree. Original self-origin nulls
resolve to existing publication digests when inherited. These offline fakes do not
grant permission for real collection, migration, tags, publication or scheduling.
The RUNBOOK's S cutover section is the operator procedure; independent review and
separately authorized real-data/Hub smoke remain required.

### Independent-review corrections (2026-11-16)

Transport errors, rate limiting and incomplete downloads/metadata never constitute
proof of corruption. After a cleanup is attempted, resume the same frozen S tree
forward: acknowledge/adopt a commit only after exact pinned inventory verification,
then retry the remaining checks. A non-integrity error leaves the job resumable.
A difference is definitive only after an independent second pinned read confirms
that same size/hash/tree difference; confirmation bypasses receipts and prefetched
metadata and uses a separate content-download cache. Inspection failures after an
expected hash matches never become `InventoryMismatch`. Contradictory reads remain
resumable (`layout_s_read_inconsistent`). The immutable public v2 parent is proven
before any cleanup, with transient failures preserved; confirmed parent mismatch has its own resumable
`layout_s_baseline_verification_failed` code, never owned-S recovery authority.
A confirmed difference in our acknowledged S tree prefers a sealed, journal-bound
forward repair of the exact frozen bytes (at most two attempts per destination).
Public repair also requires private-verification promotion authority; immutable
producer paths may be repaired only with their original exact expected bytes.
Every exceptional repair retains the 80-op/400-MiB, visibility, current-secret and
parent/CAS gates. Verify the exact failed SHA and latest receipt; never repair a
rewound head. Reject unowned paths even on exhaustion. A planning fault does not
consume an attempt. After either cleanup attempt, exhaustion or a measured cap
refusal enters non-destructive review: never automatically re-add the v2 tree.
Only pre-cleanup migration undo is eligible and both baselines must be verified.
A lost acknowledgement, including undo, may be retried with the exact frozen
intent and CAS parent. Application submissions retain all issued opaque title
markers; SDK/HTTP retries of one submission reuse its marker. Verify every S
commit return by issued marker and full tree. Corroborate the marker's journaled
CAS parent with pinned linear Hub history: head first, CAS parent second. Ignore
all later entries. Inconclusive or unavailable evidence is retried; a conflicting
head title or corroborating parent is not adopted. History alone does not establish ownership. The 2026-11-20 operator
smoke found that `^1`, `~1` and `^` parent expressions return 404; do not use them. A parent/title-proven but
corrupt head is an owned repair target only. An overlap repair can restore that
destination's frozen overlap, even if its peer is clean; never re-add legacy
paths to a destination after its own cleanup. See RUNBOOK for manual tag recovery.

Operating assumption: one runtime process is the only writer of both repositories;
migration is operator-supervised. Concurrent foreign writers are out of scope;
detection is best-effort. In particular, a peer can change during private repair
or cleanup, or between the sequential head checks of review reset/retirement.
The local transaction does not make those remote checks atomic. Legacy exact
writers refuse S-bound destinations based on ledger binding and pinned head.

Three identical verification failures on byte-identical phase/commit contents enter
an atomic, non-destructive `operator-review` job/journal state. Successful
intermediate envelopes do not erase a deterministic final-envelope failure.
`resume-layout-s-review` is the explicit operator preview/apply acknowledgement:
it rechecks both configured targets against frozen inventories, refuses changed
content or pending restoration, rechecks both heads, and atomically clears only this local review gate
and its counters. It neither rewrites data nor changes the frozen intent or grants
schema/secret-policy approval. Ordinary retries cannot bypass the terminal gate.
The RUNBOOK gives the commands and same-ID retry procedure.

`retire-layout-s-migration` is a separate operator-only preview/apply command. It
can retire a blocked/rolled-back migration only after both current destinations
are verified byte-for-byte as the frozen v2 baseline and no restoration journal is
pending. Journal repo IDs must equal configured targets. Quarantine, journal
archival, tag-reuse receipt and job retirement share one SQLite transaction.
It preserves the old journal as immutable audit evidence and quarantines the failed
release; no observation, snapshot or spool blob is deleted. New IDs can then be
planned. Existing `v2-final` tags must still resolve to the exact original
recorded tagged heads. A conflicting/missing tag refuses; tags are never moved.
Because a restoration commit has a new OID, retirement may record an explicit
local binding between that fully verified restored head and the **same original**
byte-identical tagged tree. A later migration re-verifies both trees before reusing
that original tag; it does not silently bless a different tag head.

Migration previews use the real delta planner for both the add tree and hypothetical
cleanup tree, including complete folder-descendant authorization. Overlap trees are
per destination: staging-only legacy files are not copied into public or vice versa.
An independent migration assertion compares declared/observed/zero/not-collected
membership, completeness, original observation/run/time/evidence/producer provenance
and previous links after resolving the original publication bindings.

S read-only responses now report `query-current-files-pre-post` or
`selection-metadata-pre-post`, not full-current-inventory verification. File proofs
include all rows and observation digests in each requested service/sido/year bucket
closure; unqueried current files and release archives are not read. Temporary proof
SQLite files are disposable and removed on success/failure; no query mutates the
ledger, snapshot, credentials or durable cache. A synthetic >256-MiB canonical
current-view fixture measures peak process-RSS growth in a separate verifier
process; this is a bounded-file regression, not a production nationwide throughput
or hostile concurrent-writer guarantee. See RUNBOOK for exact local preview writes.

> 2026-12-15 update. For current refresh priority and separate historical batches, see the [collection runbook](../RUNBOOK.md). Earlier allocation ratios describe the original design.
