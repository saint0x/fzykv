There is room for a high-quality, portable, object-store-backed key/value store.

Target requirements:

- Optimize for low cold starts with an extremely large key space, on the order of 1TB+.
- Sustain roughly 100,000 writes/sec and 100,000 reads/sec.
- Support batch reads where:
  - 5,000 keys should complete in <= 1s
  - 10 hot keys should complete in <= 50ms
  - 10 cold keys should complete in <= 500ms

Current implementation substrate in this repo:

- Deterministic KV engine with replayable WAL events, CAS writes, tombstones, snapshots, and checkpoint recovery.
- Portable durability/runtime primitives ported from `fzydb`: segmented WAL, scrub/quarantine, backup/restore, metadata catalog, signed API requests, TCP/HTTP serving, and verification hashing/invariants.
- This is the reusable base to extend into the full object-store-backed architecture for cold-start-aware index fanout, object manifests, hot key caches, and large-batch fetch planning.
