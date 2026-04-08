# Backup and Restore

## Backup Procedure
1. Trigger `compact` to checkpoint and truncate WAL.
2. Copy `ledger.checkpoint` and `ledger.wal` atomically from data directory.
3. Store with timestamp and checksum in immutable object storage.

## Restore Procedure
1. Stop target node.
2. Place backup files into the configured data directory.
3. Start node and allow replay from checkpoint + WAL.
4. Validate state hash and invariants before reopening traffic.

## RPO/RTO Targets
- Target RPO: one checkpoint interval + WAL retention window.
- Target RTO: startup replay duration + invariant check duration.
