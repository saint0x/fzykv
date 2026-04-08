# Replication Fault-Injection Matrix

This matrix is exercised with deterministic distributed Fozzy scenarios.

## Quorum Safety
- Scenario: `tests/fault.quorum.fozzy.json`
- Faults: leader isolation, asymmetric partition, restart of isolated node
- Safety check: all nodes converge to one `quorum_seq` value

## Liveness Under Failover
- Scenario: `tests/fault.liveness.fozzy.json`
- Faults: primary crash, delayed restart, follower writes during outage
- Liveness check: cluster continues progress and converges to latest `liveness_seq`

## Fencing Safety
- Scenario: `tests/fault.safety.fozzy.json`
- Faults: partition old leader from majority, majority elects new term
- Safety check: stale leader side does not diverge; all nodes converge to one `safety_term`

## Determinism Policy
- Always run strict deterministic first:
  - `fozzy doctor --deep --scenario tests/run.pass.fozzy.json --runs 5 --seed <seed> --json`
  - `fozzy test --det --strict <scenarios...> --json`
- Record and verify at least one trace:
  - `fozzy run ... --det --record traces/<trace>.fozzy --json`
  - `fozzy trace verify traces/<trace>.fozzy --strict --json`
  - `fozzy replay traces/<trace>.fozzy --json`
  - `fozzy ci traces/<trace>.fozzy --json`
