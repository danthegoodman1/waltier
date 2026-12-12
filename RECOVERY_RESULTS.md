# WalTier recovery and reliability review

The stack retains one conditional PUT of the complete WTL1 image as the commit point. Acknowledged batches occupy a contiguous LSN range. Writers and replicas share recovery and can reconstruct the same committed prefix after a cold open. Uncertain mutations still require application-level resolution.

## What changed

| Order | Change | Operational effect |
| --- | --- | --- |
| [#7](https://github.com/danthegoodman1/waltier/pull/7) | Reserve two cache slots and validate snapshot ownership | Loose files survive migration. Nested logs and foreign references cannot enter another log’s cleanup queue. Use `Options::offline_sweep_filter` only with a fresh authoritative image and quiescent writers and backend requests. |
| [#8](https://github.com/danthegoodman1/waltier/pull/8) | Validate S3 keys and apply upload deadlines on reused sockets | Check existing prefixes for URL normalization before upgrading. Transport errors retain operation, key and outcome without the signed URL. |
| [#9](https://github.com/danthegoodman1/waltier/pull/9) | Check fold size before upload and after tail growth | A writer can rebuild an oversized fold with `compact_now()`. A batch that alone exceeds the limit leaves a usable fold ready. |
| [#10](https://github.com/danthegoodman1/waltier/pull/10) | Validate visible history and add `write_batch_with` | Retry allocation intent after contention. A late PUT can still commit after a refresh. Use stable request IDs to handle uncertain outcomes. |
| Final | Reuse validated cache frames and release oversized buffers | A valid cache hit decodes the selected WAL once. Unchanged in-memory polls compare validators under the store lock. Only accepted entries with capacity above twice their length are trimmed. |

## Results

**The 1 ms workload sustained 38,330 entries/s at 1.844 ms p99.** The thresholds were 30,000 entries/s and 5 ms. This supports retaining the single-image design for the tested metadata workload. Each append still uploads the entire live WAL. Large application payloads belong in separate immutable objects.

The tables report medians of eight interleaved rounds after one warmup per build on an Intel Core Ultra 9 285, Linux 7.0.0-38, Rust 1.100.0, pinned to logical CPU 2. Each build occupied each execution position twice.

### Recovery and retention

| Fixture | Warm peak, baseline → candidate | Candidate cold peak | Warm allocations, baseline → candidate | Warm time, baseline → candidate |
| --- | ---: | ---: | ---: | ---: |
| 1,024 × 64 B | 229,746 → 160,032 B | 160,189 B | 2,092 → 1,042 | 125 → 44.5 µs |
| 4,096 × 4 KiB | 48.13 → 32.11 MiB | 32.11 MiB | 8,244 → 4,114 | 27.16 → 5.32 ms |
| 16 MiB snapshot | 48.00 → 16.00 MiB | 16.00 MiB | 72 → 21 | 18.50 → 4.03 ms |

All 24 warm opens on the candidate made one conditional request, downloaded zero bytes and replaced zero WAL files. Baseline made the same requests and replaced a WAL file on every hit. Each cold open published one WAL checkpoint. The live fixture fetched 16,793,609 bytes in one GET. The snapshot fixture fetched 16,777,295 bytes in two GETs. Candidate warm peaks were within 157 bytes of cold fill in all three cases. Cold times on the candidate were 63.5 µs, 10.67 ms and 6.39 ms, respectively. The cases run in the order shown and share process allocator history, so the timings are specific to this sequence.

An unchanged poll of the live fixture went from 16,793,620 extra peak bytes to 8 bytes. The store checks the validator before cloning. The remaining allocation holds the key. On the spare-capacity fixture, 1,024 one-byte entries arrived in buffers with 64 KiB capacity each. The resulting WAL was 5,129 bytes. Additional retained heap including MemoryStore fell from 67,138,560 bytes to **30,720 bytes**. The untrimmed build retained the full 67,138,560 bytes. This measures retention after success. Callers still allocate the original buffers.

### Sustained writes and HTTP

| Build | Zero RTT entries/s | Zero RTT p99 | 1 ms RTT entries/s | 1 ms RTT p99 | HTTP PUT p50 / p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 2,805,163 | 46.30 µs | 38,402 | 1.847 ms | 32.39 / 37.80 µs |
| Before | 2,725,422 | 46.15 µs | 38,368 | 1.838 ms | 28.45 / 34.30 µs |
| Untrimmed | 2,673,181 | 40.65 µs | 38,351 | 1.844 ms | 28.46 / 34.88 µs |
| Candidate | 2,678,175 | 40.25 µs | 38,330 | 1.844 ms | 28.37 / 36.44 µs |

**Zero-RTT throughput fell 4.5%** despite a 13.1% lower write p99. The throughput ranges were disjoint at 2.77–2.82M on baseline and 2.66–2.70M on the candidate. The first four PRs accounted for a 2.8% median gap. The untrimmed build already showed a 4.7% gap and the lower p99. The exact-capacity workload shows no separate penalty from trimming. These comparisons do not isolate an individual function responsible for the remaining difference. At 1 ms RTT the median throughput difference was 0.19%. All candidate rounds exceeded 38,000 entries/s and stayed below 1.86 ms p99.

Every build issued the same store calls after opening. The extended run made 2,160 PUTs and 119 DELETEs, and the 1 ms run made 216 PUTs and 11 DELETEs. Neither issued a GET during the write workload. Uploaded bytes per entry stayed at 579.3 and 579.2 respectively. Every HTTP round used one TCP connection for all 264 requests. The deadline fix preserved pooling. The live S3 conformance suite requires an explicitly configured test bucket and was skipped.

## Measurement design

The [raw runs](recovery-results.json) identify exact commits, fixture hashes, compiler, CPU affinity and execution order. Each release uses its own locked dependency versions and the same benchmark sources. The four builds separate the cost of the earlier changes from cache recovery and entry capacity trimming.

| Build | Revision | Scope |
| --- | --- | --- |
| Baseline | `c642a4f` | Reviewed main |
| Before | `7435fdb` | First four PRs |
| Untrimmed | `e7e3d93` | Plus cache and conditional-read changes |
| Candidate | `60ace02` | Full production changes including capacity trimming |

The [resource benchmark](benches/resources.rs) counts requested Rust heap bytes above the live baseline for each operation. This excludes allocator overhead, kernel buffers, stacks and RSS. The app stores a single counter. Each fixture starts with an empty cache directory and an already populated MemoryStore behind SimStore. Cold open downloads and fills the cache. Warm open immediately reuses the directory with `EveryCommit`. We hold the old WAL file open and compare inode numbers across publication. The poll follows warm open on the same handle. These are filesystem-cache conditions on one host. Open and poll timings include allocation counters.

The [latency benchmark](benches/review.rs) runs separately without allocator instrumentation. Each commit appends 64 entries of 64 bytes. Each fold follows 16 commits. Throughput includes maintenance and close. Acknowledgement percentiles cover writes alone. The extended run uses 120 folds without simulated latency. The metadata workload uses 12 folds, 1 ms simulated RTT and 100 MB/s transfer with no jitter. The HTTP fixture signs conditional 64 KiB PUTs to a local server with eight warmups and 256 measured requests. It counts TCP connections across all 264 requests. Loopback excludes TLS, DNS and service latency.

## Reproduction

Run from a full Unix checkout with Python 3, Rust, a populated Cargo cache and Linux CPU 2 available for the pinned comparison. Use a fresh work directory. The build step compiles all four versions before measurement. The measurement step runs only the copied binaries and checks the recovery, memory, connection and workload thresholds.

```sh
work="$(mktemp -d)/comparison"
python3 scripts/compare-recovery.py prepare "$work" --candidate 60ace02
CARGO_BUILD_JOBS=3 python3 scripts/compare-recovery.py build "$work"
python3 scripts/compare-recovery.py measure "$work" --cpu 2 --rounds 8 --output /tmp/recovery-results.json
```
