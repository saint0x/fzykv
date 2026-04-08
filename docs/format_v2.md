# On-Disk Format V2

This project now defines a V2 on-disk metadata layer while keeping WAL/checkpoint payload compatibility.

## Layout

- `ledger.wal` and `ledger.wal.seg.*`: WAL base and optional segments.
- `ledger.checkpoint`: checkpoint snapshot file.
- `ledger.catalog.json`: crash-safe metadata catalog written atomically.

## Catalog Schema (`ledger.catalog.json`)

```json
{
  "format_version": 2,
  "storage_version": 1,
  "created_at_unix_ms": 0,
  "updated_at_unix_ms": 0,
  "checkpoint_seq": 0,
  "migration_from_version": 1
}
```

## Crash-Safety Rules

- Catalog writes use temp file + fsync + atomic rename.
- Checkpoint writes remain temp file + fsync + atomic rename.
- WAL scrubber can quarantine corrupt files before replay.

## Migration

- CLI command: `fozzyledgerdb --dir <target> migrate-v2 --src-dir <v1_dir> --dst-dir <v2_dir>`
- Migration copies `ledger.wal`, WAL segments, and checkpoint into destination.
- Migration writes `ledger.catalog.json` with `format_version=2`.
- Destination can be opened directly by current engine after migration.
