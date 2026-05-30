# fzykv

Portable, deterministic, object-store-backed key/value infrastructure aimed at very large keyspaces, low cold starts, and high-throughput batched reads and writes.

This KV database is based on a port of fozzydb ([`saint0x/fzydb`](https://github.com/saint0x/fzydb)).
Verification and benchmark harnesses in this repo are built around [Fozzy](https://github.com/ARIAComputeCompany/fozzy).

Current measured publish results:

- In-proc isolated write: `155136.00` writes/sec, `62.01ms` p95 for `5000` keys, `310.89ms` cold-10 p95.
- In-proc isolated read: `1971045.00` reads/sec, `78.95ms` p95 for `5000` keys, `497.16ms` cold-10 p95.
- In-proc mixed worst selected round: `128896.00` writes/sec and `416630.00` reads/sec, `80.56ms` p95 for `5000` keys, `326.37ms` cold-10 p95.
- TCP isolated write: `135168.00` writes/sec, `310.87ms` p95 for `5000` keys, `388.84ms` cold-10 p95.
- TCP isolated read: `292165.00` reads/sec, `174.62ms` p95 for `5000` keys, `344.86ms` cold-10 p95.
- TCP mixed worst selected round: `118400.00` writes/sec and `120850.00` reads/sec, `108.17ms` p95 for `5000` keys, `230.76ms` cold-10 p95.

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

Production verification:

```bash
cargo clippy --workspace --all-targets -- -D warnings
fozzy doctor --deep --scenario tests/verification.release_gate.fozzy.json --runs 5 --seed 1337 --json
fozzy test --det --strict tests/run.pass.fozzy.json tests/kv.cas.fozzy.json tests/kv.ttl.fozzy.json tests/kv.backup_restore.fozzy.json tests/verification.release_gate.fozzy.json --json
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

`bench-prod` runs isolated write and read throughput phases plus a mixed phase, calibrates across measured per-mode candidate sets, repeats them across rounds, and reports the worst selected round so published numbers are conservative. Each TCP phase gets its own derived port to avoid listener reuse skew.

More detail:

- Full benchmark history and stats: [benches.md](benches.md)
