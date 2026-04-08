# Recovery Runbook

## Crash Recovery
1. Stop the process.
2. Preserve `ledger.wal` and `ledger.checkpoint` artifacts.
3. Restart service with same data dir.
4. Verify `snapshot_info` and `metrics` are healthy.
5. Run invariant checker path (`verify::check` or CLI demo equivalent in staging).

## Corruption Handling
1. If checkpoint verification fails, quarantine checkpoint file.
2. Replay from WAL only.
3. If WAL verification fails, restore from latest backup and replay retained WAL segment.
4. Record trace and artifacts for forensic replay.

## Verification Gate
- `fozzy doctor --deep --scenario tests/run.pass.fozzy.json --runs 5 --seed 1337 --json`
- `fozzy test --det --strict tests/run.pass.fozzy.json tests/example.fozzy.json tests/distributed.pass.fozzy.json --json`
- `fozzy run tests/run.pass.fozzy.json --det --record traces/recovery.fozzy --json`
- `fozzy trace verify traces/recovery.fozzy --strict --json`
- `fozzy replay traces/recovery.fozzy --json`
- `fozzy ci traces/recovery.fozzy --json`
