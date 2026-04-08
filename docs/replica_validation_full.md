# Replica Validation (Full Coverage)

Date: 2026-02-24

## Scope

Full replica/distributed coverage was executed across deterministic scenario validation, distributed exploration, trace replay integrity, host-backed exploration, and live runtime replication.

## Deterministic-first checks

- `fozzy test --det --strict <distributed replica matrix>` -> pass with `skipped=12`
  - Expected: distributed scenarios are validated with `fozzy explore`.
- `fozzy doctor --deep --scenario tests/distributed.replication.fozzy.json ...` -> not applicable
  - CLI correctly reports distributed scenarios must use `fozzy explore`.

## Distributed replica matrix (`fozzy explore --strict`)

Executed with fixed seeds on all scenarios after updating the liveness verification sequence to enforce quorum convergence on value `2` post-restart (`tests/verification.replication_liveness.fozzy.json` adds write from restarted `n1` before `n2` write):

- `tests/distributed.snapshot.fozzy.json` -> pass
- `tests/distributed.failover.fozzy.json` -> pass
- `tests/consensus.quorum.fozzy.json` -> pass
- `tests/distributed.slo.fozzy.json` -> pass
- `tests/fault.liveness.fozzy.json` -> pass
- `tests/distributed.replication.fozzy.json` -> pass
- `tests/distributed.flowcontrol.fozzy.json` -> pass
- `tests/distributed.membership.fozzy.json` -> pass
- `tests/distributed.readmodes.fozzy.json` -> pass
- `tests/fault.quorum.fozzy.json` -> pass
- `tests/distributed.pass.fozzy.json` -> pass
- `tests/verification.replication_liveness.fozzy.json` -> pass

## Trace integrity and replay

Passing trace chain (replication scenario):

- `fozzy explore tests/distributed.replication.fozzy.json --record /tmp/replication-pass.fozzy ...` -> pass
- `fozzy trace verify /tmp/replication-pass.fozzy --strict --json` -> pass
- `fozzy replay /tmp/replication-pass.fozzy --json` -> pass
- `fozzy ci /tmp/replication-pass.fozzy --json` -> pass

Liveness trace chain (post-fix):

- `fozzy explore tests/verification.replication_liveness.fozzy.json --strict --seed 20260225 --json` -> pass

## Host-backed replica checks

- `fozzy explore tests/distributed.replication.fozzy.json --strict --proc-backend host --fs-backend host --http-backend host ...` -> pass
- `fozzy explore tests/verification.replication_liveness.fozzy.json --strict --proc-backend host --fs-backend host --http-backend host --seed 303031 --json` -> pass

## Live runtime replication check

Executed:

- `cargo run -p cli -- --dir /tmp/fozzy-replica-live e2e-live`

Observed:

- `e2e: ok`
- Primary/replica state hash match:
  - `hash=886cdd2deed31de2abb74a70c79b45e4b1a9112f827c1d54b32051f802ffb59a`
- Replica applied sequence caught up:
  - `replica: seq=6 replicated=6 applied_seq=6`

## Replicated benchmark check

Executed:

- `cargo run -p cli -- --dir /tmp/fozzy-replica-bench perf-benchmark --transfers 12000 --batch 100 --runs 3 --replicated --out-json /tmp/replica-benchmark.json`

Observed:

- Replicated mode throughput: `~11.6k-12.1k tps`
- Replicated mode latency:
  - `p99: 8100us, 10193us, 9140us`
  - `p999: 8176us, 10677us, 9611us`
- `queue_full=0` in all replicated runs.

## Verdict

- Replica/distributed coverage is broad and reproducible.
- Core replication path, replay integrity, host-backed replication, and live primary/replica synchronization all passed.
- All 12 distributed replica/liveness scenarios pass in strict explore mode.
- Replication readiness is **cleared** for this verification set.
