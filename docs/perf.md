# Performance Gate

Use CLI `perf-gate` as a deterministic local regression check.

## Command

```bash
cargo run -p cli -- --dir data perf-gate --transfers 20000 --batch 100 --max-p99-us 80000 --max-p999-us 150000
```

## Output
- transfers
- elapsed duration
- throughput (tps)
- p99 commit latency (us)
- p99.9 commit latency (us)
- configured p99 budget

The command exits non-zero when observed p99 or p99.9 exceeds configured budgets.
