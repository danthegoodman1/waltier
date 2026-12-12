# WalTier reliability and performance plan

## Overarching goal

Preserve recoverable, ordered metadata logs under contention, cache reuse and bounded resources. Keep the single conditional WAL PUT as the commit point and share writer/replica replay. The starting revision is `c642a4f`. This document combines the two December reviews. State-dependent writes precede the performance comparison so the last measurement covers the whole stack.

## Implementation principles

- Preserve WTL1 compatibility, atomic batches, contiguous LSNs and ETag fencing. Replay must agree with cold recovery.
- Keep cache failures disposable and maintenance off the acknowledgement path. Delete only proven obsolete objects.
- Never automatically resubmit an uncertain mutation. Keep the final candidate and its outcome visible to callers.

## Testing strategy

Use deterministic channel schedules, a recording object store and the independent history model. Run the feature matrix, expanded simulations, release checks, example tests, formatting, Clippy and Rust 1.89. Use loopback HTTP for ordinary transport coverage. Real S3 conformance requires the separate opt-in service test.

## Phase 1 — Own cache slots and snapshot targets

**Goal** Protect unrelated files and other logs from cache publication and snapshot deletion.

**Scope** Reserve two private slots. Check the full snapshot identity on open, refresh and collection, including legacy names. Restrict offline sweeps to direct children after backend quiescence.

**Completion gate** User files survive opening an empty replica and both logs recover after sweeping nested prefixes. A misplaced WAL cannot send a foreign key into cleanup.

**Testing plan** Exercise sentinels, cache sharing, corrupted references, repeated folds and nested logs under both cache policies.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 1A. Replace directory sweeps with private slots | `src/cache.rs` and `cache_only_replaces_owned_slots` in `tests/maintenance.rs`. |
| Complete | Work | 1B. Type and validate references | `src/image.rs` checks prefix, LSN and legacy/current suffixes. `src/wal.rs` queues only SnapshotRef values. |
| Complete | Doc | 1C. Document offline selection and migration | `Options::offline_sweep_filter` and README failure semantics. |
| Complete | Test | 1D. Verify ownership and compatibility | `tests/identity.rs` covers copied images and old names. `tests/waltier.rs` covers repeated folds. |
| Complete | Gate | 1E. Confirm isolation | `offline_filter_skips_nested_logs_unknown_names_and_live_snapshots` checks exact targets and cold state. Simulation-only suite passed 107 tests. |

## Phase 2 — Preserve S3 identity, diagnostics and timeouts

**Goal** Prevent URL normalization from changing targets and keep stalled requests bounded on reused sockets.

**Scope** Reject unsupported keys before signing, exclude signed queries from diagnostics and enforce finite upload timeouts.

**Completion gate** Invalid keys produce no requests. Uncertain sends return once before peer closure. No signed URL appears in application errors.

**Testing plan** Exercise both addressing modes, synthetic transport failures, reused sockets, timeouts and conditional status handling. Measure connection costs.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 2A. Enforce a single key policy | `S3Store::signed_url`, both addressing modes in `src/s3.rs` and README migration guidance. |
| Complete | Work | 2B. Bound transport errors and sends | `transport_error` and ureq 3.5.2 global timeout in `src/s3.rs`. The pooled transport checks each socket write. |
| Complete | Test | 2C. Capture requests and nested errors | `tests/s3_transport.rs` covers paths across methods, no I/O on rejection and sanitized diagnostics through WriteError. |
| Complete | Gate | 2D. Verify behavior and costs | `reused_socket_times_out_before_stalled_peer_closes` passed with S3-only and all features. `maintenance_reports_do_not_retain_signed_urls` passed in both. [Measurements](RECOVERY_RESULTS.md) show one connection across 264 PUTs in every round. |

## Phase 3 — Recover from oversized folds

**Goal** Allow a writer to rebuild an unusable fold on the same handle.

**Scope** Share checked sizing with the encoder, detect impossible references before upload and classify fold and batch limits separately. Preserve possible late installations.

**Completion gate** After compactor lag or competing appends, a fresh fold can install and the next LSN remains contiguous. No possible live snapshot is deleted.

**Testing plan** Cover exact and over-budget images, a held compactor, a 1 MiB contention case and a delayed installation in debug and release.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 3A. Share checked sizing | `WalImage::view_layout` and `folded_header_size` share checks. `impossible_reference_fails_before_upload_but_append_only_still_works` checks PUT counts. |
| Complete | Work | 3B. Allow replacement | `revalidate_fold` checks just the retained tail at worker completion and after refresh. `oversized_batch_keeps_the_installable_fold` checks the batch-only case. |
| Complete | Test | 3C. Cover lag and uncertainty | `tests/limits.rs` covers the held 128-byte and competing 1 MiB cases. `tests/concurrency.rs` defers an unknown CAS until after refresh and cleanup. |
| Complete | Gate | 3D. Recover in place | 70 tests passed in each of debug and release across the library, limits, outcomes and concurrency. The new tests assert LSN 2, LSN 15,421, object identities and cold recovery. |

## Phase 4 — Bind decisions to observed history

**Goal** Detect contradictory histories and help callers retry application intent after contention.

**Scope** Validate visible history before refresh mutates state. Preserve raw byte writes and add a deterministic preparation path sharing the retry loop. Document ownership of retries and unknown outcomes.

**Completion gate** A rejected image leaves state intact. Two allocators produce consecutive IDs through internal conflicts and caller retries. Unknown results stop immediately.

**Testing plan** Cover rollbacks, changed overlap, legitimate folds and snapshot jumps, exhausted budgets and lost responses. Check invocation counts, ranges and cold history.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 4A. Reject invalid transitions | `WalImage::validate_successor` runs before replay. `tests/identity.rs` checks repeated rejection, stable cache and forward folds. |
| Complete | Work | 4B. Prepare each attempt from intent | `WalTier::write_batch_with` shares the append loop. `WriteError`, README and `examples/batch.rs` document intent and late success. |
| Complete | Test | 4C. Cover transitions and decisions | `tests/outcomes.rs` checks the encoded IDs, callback counts, limits and outcomes. The delayed install in `tests/concurrency.rs` uses the builder once. |
| Complete | Gate | 4D. Confirm history and attempts | 61 tests passed across identity, outcomes, concurrency and waltier. Both example budgets returned `1..3` with IDs 0, 1, 2. Clippy passed. |

## Phase 5 — Bound recovery work and retained memory

**Goal** Make recovery cost proportional to the selected body and retained data.

**Scope** Read one bounded cache frame, decode once on a hit, avoid checkpoint replacement and unchanged MemoryStore clones, and trim excessive accepted entry capacity.

**Completion gate** Warm peak stays within 1 MiB of cold cache fill on 16 MiB fixtures and below 20 MiB for the snapshot and 36 MiB for the live image. Require no hit rewrite or full-body poll allocation, under 1 MiB retained for 1,024 single-byte entries with 64 KiB capacities, and at least 30k entries/s below 5 ms p99 at 1 ms simulated RTT for batches of 64 × 64 bytes.

**Testing plan** Compare interleaved release runs with the initial revision. Include small controls, stale, corrupt and evicted caches, socket reuse, comparisons with buffer trimming disabled, zero-RTT tail latency and the complete test matrix.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 5A. Read and adopt once | `ReadBody` in `src/cache.rs` and `Core::open` in `src/wal.rs`. `undecodable_cache_hit_retries_once_without_a_validator` and `verified_cache_hits_stay_clean_and_damage_or_eviction_falls_back_to_store` passed. |
| Complete | Work | 5B. Bound retained capacity and poll costs | `MemoryStore::get_if_changed` compares under lock. `only_accepted_entries_release_large_spare_capacity` checks both accepted and returned buffers. The large poll peaked at 8 bytes and the spare-capacity log retained 30,720 bytes. |
| Complete | Test | 5C. Add repeatable measurements | `benches/resources.rs`, `benches/review.rs` and `scripts/compare-recovery.py` reproduce the [eight interleaved rounds](recovery-results.json) with two controls, identical fixtures and separate build and measure steps. |
| Complete | Gate | 5D. Measure the stack | [Results](RECOVERY_RESULTS.md) show warm peaks within 157 bytes of cold, zero hit rewrites and 38,330 entries/s at 1.844 ms p99. Zero-RTT throughput fell 4.5%. Local matrix passed 134 / 98 / 113 / 119 tests (all / none / S3 / sim), 74 release, 10 expanded and 3 group-commit tests. Formatting, Clippy and Rust 1.89 passed. |
