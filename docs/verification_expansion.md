# Verification Expansion (Section 9)

Section 9 expands Fozzy-first verification into production release policy.

## Covered Controls

- Replication liveness invariants
- Long soak tests with crash injection
- Differential replay across versions/traces
- Deterministic chaos matrix
- Shrink-first triage policy
- Protocol/schema evolution fuzzing
- Host-backed parity suites
- Release gates requiring full strict pipeline

## New CLI

- `cli soak-crash --scenario tests/verification.soak_crash.fozzy.json --runs 20`
- `cli diff-replay --left-trace traces/a.fozzy --right-trace traces/b.fozzy`
- `cli protocol-fuzz --scenario tests/verification.protocol_evolution.fozzy.json --runs 50`
- `cli release-gate --scenario tests/verification.release_gate.fozzy.json --trace traces/release-gate.fozzy`

## Required Release Gate

`release-gate` executes:

1. `fozzy doctor --deep`
2. `fozzy test --det --strict`
3. `fozzy run --det --record`
4. `fozzy trace verify --strict`
5. `fozzy replay`
6. `fozzy ci`
7. host-backed parity run
