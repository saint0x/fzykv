# Dashboard Metrics + Default Alerts

## Key Panels

- Commit throughput (`commits`)
- Tail latency (`p99_commit_us`, `p999_commit_us`)
- Queue saturation (`queue_full`)
- Replication pressure (`replication_backpressure_events`)

## Default Alerts

1. `p999_commit_us > 150000` for 5m
2. `queue_full > 100` for 5m
3. `replication_backpressure_events > 0` for 10m
