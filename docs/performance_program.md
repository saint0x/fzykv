# Performance Program (Section 7)

This project now includes production-oriented performance controls and runbooks.

## Deterministic Benchmark Suite

Single-node and replicated deterministic benchmark runs:

```bash
cargo run -p cli -- --dir data perf-benchmark --transfers 20000 --batch 100 --runs 5 --replicated --out-json docs/artifacts/perf-benchmark.json
```

Each run reports:

- throughput (tps)
- `p50`, `p95`, `p99`, `p99.9` commit latency
- queue saturation (`queue_full`)

## Baseline Hardware Profiles + SLO Targets

Recommended baseline classes:

- `starter` (2 vCPU, 8 GiB RAM, NVMe 3k IOPS): p99 <= 80ms, p99.9 <= 150ms
- `scale` (8 vCPU, 32 GiB RAM, NVMe 12k IOPS): p99 <= 40ms, p99.9 <= 90ms
- `high-throughput` (16+ vCPU, 64 GiB RAM, NVMe 25k+ IOPS): p99 <= 20ms, p99.9 <= 50ms

## Perf Regression Merge Gates

Use the gate command as a blocking check:

```bash
cargo run -p cli -- --dir data perf-gate --transfers 20000 --batch 100 --max-p99-us 80000 --max-p999-us 150000
```

Non-zero exit indicates regression.

## CPU / IO Budget Checks

Runtime budget blocker:

```bash
cargo run -p cli -- --dir data perf-budget-check --max-p99-us 80000 --max-p999-us 150000 --max-queue-full 10
```

## Tail Latency Hardening

Engine metrics now track:

- `p99_commit_us`
- `p999_commit_us`

Server can shed load when tail latency exceeds configured thresholds.

## Adaptive Batching Optimization

Server-side adaptive request chunking is enabled by default:

- `--adaptive-batching-enabled`
- `--adaptive-batch-min`
- `--adaptive-batch-max`
- `--adaptive-batch-target-p99-us`

This dynamically selects effective internal chunk size for large write batches.

## Graceful Load Shedding

Server-side shed policy controls:

- `--load-shedding-enabled`
- `--load-shed-on-queue-full`
- `--load-shed-on-p999-us`

During overload, API returns retryable throttle responses instead of hard failure.

## CPU/Core Pinning Guidance

- Keep ledger writer thread on dedicated performance core(s) where possible.
- Reserve separate cores for replication and API handling.
- Avoid oversubscribing CPU in noisy shared hosts.

## Storage Class Tuning Profiles

- Low-latency: high IOPS NVMe, `FsyncMode::Always`, smaller batches.
- Balanced: moderate IOPS SSD, adaptive batching/checkpointing enabled.
- Cost-efficient: lower IOPS disks, larger batches, tighter load shedding.

## Capacity Planning Calculator

Use:

```bash
cargo run -p cli -- --dir data capacity-plan --peak-tps 10000 --avg-transfer-bytes 512 --retention-days 30 --storage-amplification 2.0 --replicas 3
```

Outputs estimated physical storage and recommended IOPS floor.
