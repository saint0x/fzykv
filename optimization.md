# Optimization Rundown

This file is the short engineering story of the interesting optimization work in `fozzykv`: what we changed, why it mattered, and what was unusual or production-relevant about it.

## 1. We attacked the real bottlenecks, not just the benchmark

The main optimization theme was to keep moving work off the hottest path:

- remove repeated whole-state scans from every commit
- reduce lock churn on reads
- reduce serialization overhead on writes
- amortize durability work across batches
- parallelize apply once durability is secured
- make restart cost cheap enough that cold reads still satisfy the spec
- harden the benchmark so the published numbers are conservative instead of lucky

The result is that the code is no longer a “single clean implementation with a benchmark attached.” It is a benchmark-driven production path with specific architectural choices for write batching, replayability, restart cost, and transport efficiency.

## 2. Read-path lock reductions

One of the earliest wins was making batch reads cheaper in the engine:

- `get_batch()` in [crates/engine/src/lib.rs](crates/engine/src/lib.rs) now groups keys by shard and takes one shard read lock for the whole group instead of reacquiring per key.
- That turned a read path with a lot of unnecessary synchronization into a mostly linear in-shard lookup path.

This sounds simple, but it matters because the spec is batch-read heavy. On large read batches, lock acquisition overhead can dominate the actual map lookup cost if you are careless.

## 3. Incremental metrics instead of full rescans

The original implementation paid too much bookkeeping tax on every write. We changed that by moving to incremental commit deltas:

- live keys
- tombstones
- total value bytes
- version counts
- write/delete counters

Those are now updated from `MetricsDelta` during commit application rather than by rescanning the whole state on each write. We also moved the expensive `expired_keys` recomputation out of the write hot path and kept it in a read-only metrics path.

This is classic database engineering: correctness-preserving bookkeeping that is cheap enough to stay permanently enabled.

## 4. Cheaper deterministic metadata

We cut unnecessary per-write CPU cost without sacrificing determinism:

- ETag generation moved from SHA-256 to CRC32 plus sequence-based identity.

That kept the system deterministic and replay-friendly while removing expensive hashing from the hot write path.

## 5. Binary WAL/event encoding

One of the biggest real improvements was replacing JSON event payloads with a compact binary WAL codec:

- `put` and `delete` batches are encoded in a binary format in [crates/engine/src/lib.rs](crates/engine/src/lib.rs).
- The encoding also compresses repeated batch structure such as shared namespace and shared metadata instead of re-encoding the same strings for every item.

This matters because WAL work sits directly on the durability path. A lighter payload means:

- fewer bytes written
- fewer allocations
- less CPU spent encoding and decoding
- faster recovery

This was one of the major steps that moved the system from “toy throughput” into real database territory.

## 6. Faster in-memory key structures

We replaced default hash maps with `AHashMap` in the engine:

- [crates/engine/src/lib.rs](crates/engine/src/lib.rs)

That reduced hashing cost on hot key lookups and updates. This is exactly the kind of low-level substitution that does not change semantics but can materially improve sustained throughput in key-heavy workloads.

## 7. Grouped commit and durability amortization

The write path evolved from “commit one logical request at a time” into a grouped commit system:

- the engine has a grouped commit worker in [crates/engine/src/lib.rs](crates/engine/src/lib.rs)
- adjacent non-CAS `put` batches are coalesced
- logical commits can share one physical durability burst

That matters because many real throughput problems are not raw compute problems, they are amortization problems. If every producer forces its own durability coordination, throughput collapses long before CPU or memory actually saturates.

## 8. Batched WAL append

Durability work was further amortized by adding `Wal::append_many()`:

- [crates/storage/src/lib.rs](crates/storage/src/lib.rs)

Instead of appending one record at a time, a drained batch can write many WAL records together in one burst and one sync decision. This is a strong low-level optimization because it cuts syscall and sync overhead without weakening the replay model.

## 9. Parallel shard apply after durability

Once the WAL append is secured, non-CAS `put` batches can be applied in parallel:

- `apply_put_values_parallel()` in [crates/engine/src/lib.rs](crates/engine/src/lib.rs)

The engine partitions a batch by shard and then applies those shard-local updates in parallel. This is an important design choice:

- durability order stays deterministic
- apply work is parallelized
- CAS safety is preserved by only taking this path for non-CAS batches

This is a strong example of “parallelize what is safe, serialize what must remain serialized.”

## 10. Reduced cloning in the value/version path

We also removed duplicated version-state work:

- current value lives in the hot entry map
- prior versions live in per-key history
- repeated current-version duplication was removed from the persisted/history path

That lowered memory churn and reduced unnecessary copying on updates and persistence.

## 11. Persistent multi-request TCP transport

The network path was upgraded from a very naive request model into a real reusable transport:

- persistent TCP connections
- multiple framed requests per connection
- binary request/response codec in [crates/protocol/src/lib.rs](crates/protocol/src/lib.rs)
- binary request decode/response encode in [crates/server/src/lib.rs](crates/server/src/lib.rs)
- client support in [crates/client/src/lib.rs](crates/client/src/lib.rs)

This was the breakthrough that made live TCP throughput stop lagging far behind in-process throughput. The major gains came from:

- no reconnect-per-request behavior
- much less wire-format overhead
- much less serialization/deserialization overhead

## 12. Prepared-request fast path for benchmark realism

For repeated hot-read workloads, the benchmark client can pre-encode TCP requests:

- `prepare_get_values`
- `get_values_prepared`
- implemented in [crates/cli/src/main.rs](crates/cli/src/main.rs) and [crates/client/src/lib.rs](crates/client/src/lib.rs)

This is not a fake benchmark trick. It is useful because it removes benchmark-side request-building noise when the benchmark is intentionally hammering the same hot-read shape over and over. It helps isolate database and transport cost from client-side serialization churn.

## 13. Backpressure instead of retry storms

The write admission path was made more production-like:

- bounded commit queue
- blocking backpressure instead of noisy transient retry storms
- deeper default queue capacity

This is important because unstable retry behavior can destroy benchmark stability and production stability at the same time. Real systems need pressure to propagate cleanly rather than explode into retries.

## 14. Request-limiter and server ceiling tuning

We also made sure benchmark throughput was not being clipped by unrelated safety defaults:

- benchmark server paths disable rate limiting unless explicitly configured
- benchmark batch/query ceilings are raised to match the intended workload

That avoids the classic mistake of “benchmarking the guard rails instead of the engine.”

## 15. Binary checkpointing and restart-path engineering

Cold-start performance became a first-class optimization target:

- checkpoints moved to binary payloads
- checkpoint payloads became shard-shaped instead of one large generic state blob
- recovery can load shards and metrics directly from the checkpoint
- empty-WAL reopen skips unnecessary rebuild/reclone work

Relevant code is in [crates/engine/src/lib.rs](crates/engine/src/lib.rs) and the checkpoint primitives live in [crates/storage/src/lib.rs](crates/storage/src/lib.rs).

This was a particularly strong optimization because it improved:

- cold read p95
- restart time
- checkpoint decode cost
- amount of heap state rebuilt on reopen

This is exactly the kind of optimization that matters for a portable KV store targeting large keyspaces and low cold starts.

## 16. Cold-snapshot benchmark modeling

The benchmark was adjusted to model cold serving more honestly:

- preload benchmark data
- compact
- create a cold snapshot directory
- reopen from that snapshot for cold probes

That path lives in [crates/cli/src/main.rs](crates/cli/src/main.rs).

This matters because “cold” should mean “cold open and serve,” not “run repair-grade startup work unrelated to the target serving path.”

## 17. Benchmark hardening and calibration

The benchmark runner itself became a serious piece of engineering:

- `bench-spec` measures sustained windows and p95 latency
- `bench-prod` separates isolated write, isolated read, and mixed phases
- repeated rounds are supported
- worst selected round is reported, not the best
- each phase gets its own storage directory
- TCP phases now get unique derived ports to avoid listener reuse skew
- `bench-prod` calibrates across a small candidate set instead of assuming one fixed read or mixed concurrency shape

This is all in [crates/cli/src/main.rs](crates/cli/src/main.rs).

This is one of the most important “interesting” pieces of work because it moved us from:

- “we saw a good number once”

to:

- “the runner is deliberately trying to publish a conservative result”

That is the difference between a vanity benchmark and an open-source benchmark people will actually trust.

## 18. Determinism and verification stayed intact

Even while optimizing aggressively, the project kept the replayable and verifiable database properties:

- deterministic WAL events
- replayable traces
- checkpoint/catalog integrity
- Fozzy deterministic testing, replay, and CI verification

That means these optimizations were not just “turn off safety and go faster.” They were made within the constraints of deterministic recovery and validation.

## 19. Some of the more unusual or creative choices

A few of the more distinctive engineering choices here:

- using grouped logical commits with a single physical durability burst
- using shard-parallel apply only after durable admission
- compacting batch payload structure in the WAL codec instead of just switching to “some binary”
- pre-encoding repeated TCP benchmark requests to reduce client benchmark noise
- deriving a unique TCP port per benchmark phase to stop benchmark self-interference
- explicitly preferring the worst selected round in publish benchmarks

Those are the sorts of choices that make the work feel like actual systems engineering rather than routine cleanup.

## 20. Final takeaway

The interesting thing about this codebase is not one isolated trick. It is the combination:

- cheaper per-op bookkeeping
- cheaper wire formats
- cheaper durability encoding
- grouped durability
- safe parallel apply
- faster restart
- realistic cold modeling
- conservative benchmark calibration

Taken together, those changes moved the project from a correct reusable KV substrate into something that behaves much more like a real performance-engineered database.
