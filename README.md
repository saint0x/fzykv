# fzykv

Portable, deterministic, object-store-backed key/value infrastructure aimed at the `spec.md` target: very large keyspaces, low cold starts, and high-throughput batched reads and writes.

This KV database is based on a port of fozzydb ([`saint0x/fzydb`](https://github.com/saint0x/fzydb)).

Current measured publish results:

- In-proc isolated write: `202752.00` writes/sec, `49.17ms` p95 for `5000` keys, `404.35ms` cold-10 p95.
- In-proc isolated read: `1224805.00` reads/sec, `50.19ms` p95 for `5000` keys, `412.91ms` cold-10 p95.
- In-proc mixed: `108416.00` writes/sec and `809255.00` reads/sec, `94.78ms` p95 for `5000` keys.
- TCP isolated write: `154112.00` writes/sec, `81.89ms` p95 for `5000` keys, `213.24ms` cold-10 p95.
- TCP isolated read: `258940.00` reads/sec, `130.11ms` p95 for `5000` keys, `308.53ms` cold-10 p95.
- TCP mixed selected rounds: `98560.00` to `102528.00` writes/sec and `142935.00` to `147510.00` reads/sec, with all latency gates passing.

What is here now:

- Deterministic single-writer KV engine with CAS updates, TTL-aware reads, tombstones, version history, namespace stats, replay, replication snapshot install, and PITR-style backup/restore.
- Reused `fzydb` durability substrate: WAL, segmented WAL retention, checkpointing, checksum scrub/quarantine, metadata catalog, and optional at-rest checkpoint encryption.
- API/runtime surface: in-process client, TCP/HTTP server, signed requests, pagination, metrics, health, backup, compact, snapshot endpoints, and a live TCP E2E path.
- Verification surface: invariant checks, stable state hashing, Rust tests, live TCP integration tests, and KV-focused Fozzy scenarios under `tests/`.

Workspace:

- `crates/model`: KV domain types.
- `crates/engine`: deterministic KV state machine.
- `crates/storage`: reusable durability primitives ported from `fzydb`.
- `crates/protocol`, `crates/server`, `crates/client`: API surface.
- `crates/verify`: invariant and replay verification.
- `crates/cli`: `put`, `get`, `delete`, `list`, `versions`, `namespace-stats`, `inspect`, `verify-store`, `backup`, `restore-pitr`, `serve-api`, `e2e-live`.

Quick run:

```bash
cargo test --workspace
cargo run -p cli -- --dir data demo
```

One-click rerun:

```bash
./bench.sh
```

This runs Rust tests, the hardened in-proc and TCP publish benches, and the core Fozzy deterministic verification flow with timestamped logs under `.benchmarks/`.

Spec bench:

```bash
cargo run -p cli -- --dir /tmp/fozzykv-bench bench-spec --mode inproc --warmup-secs 5 --run-secs 15 --sample-windows 5 --write-threads 8 --read-threads 8 --write-batch 256 --hot-batch 10 --large-batch 5000 --fsync-never
cargo run -p cli -- --dir /tmp/fozzykv-bench-tcp bench-spec --mode tcp --tcp-addr 127.0.0.1:4320 --warmup-secs 3 --run-secs 9 --sample-windows 3 --write-threads 4 --read-threads 4 --write-batch 128 --hot-batch 10 --large-batch 5000 --fsync-never
```

Production bench:

```bash
cargo run -p cli -- --dir /tmp/fozzykv-bench-prod bench-prod --mode inproc --warmup-secs 5 --run-secs 15 --sample-windows 5 --rounds 3 --hot-batch 10 --large-batch 5000 --fsync-never
cargo run -p cli -- --dir /tmp/fozzykv-bench-prod-tcp bench-prod --mode tcp --warmup-secs 5 --run-secs 15 --sample-windows 5 --rounds 3 --hot-batch 10 --large-batch 5000 --fsync-never
```

`bench-prod` runs isolated write and read throughput phases plus a mixed phase, calibrates across a small per-mode candidate set, repeats them across rounds, and reports the worst selected round so published numbers are conservative. Each TCP phase gets its own derived port to avoid listener reuse skew.

More detail:

- Full optimization narrative: [optimization.md](optimization.md)
- Full benchmark history and stats: [benches.md](benches.md)
