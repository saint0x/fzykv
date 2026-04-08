# Production Readiness Verification

Date: 2026-02-24

See also:

- `docs/replica_validation_full.md` for dedicated replica/distributed coverage and findings.

## Full verification executed

- `cargo test --workspace` -> pass
- `cli validate-config` -> pass
- `cli admin-health --check health` -> pass
- `cli release-gate --scenario tests/verification.release_gate.fozzy.json --trace traces/prod-readiness-gate.fozzy` -> pass
- `fozzy doctor --deep --scenario tests/verification.release_gate.fozzy.json --runs 5 --seed 424242 --json` -> pass (consistent signatures across all 5 runs)
- `fozzy test --det --strict tests/security.auth.fozzy.json tests/security.redaction.fozzy.json tests/security.tls.fozzy.json tests/distributed.replication.fozzy.json tests/distributed.failover.fozzy.json tests/distributed.slo.fozzy.json tests/perf.regression_gate.fozzy.json tests/verification.release_gate.fozzy.json --json` -> pass (`passed=5 failed=0 skipped=3`; distributed scenarios are validated via `fozzy explore`)
- `fozzy run ... --det --record /tmp/prod-full-trace.fozzy --json` -> pass
- `fozzy trace verify /tmp/prod-full-trace.fozzy --strict --json` -> pass
- `fozzy replay /tmp/prod-full-trace.fozzy --json` -> pass
- `fozzy ci /tmp/prod-full-trace.fozzy --json` -> pass
- `fozzy explore tests/distributed.failover.fozzy.json --strict --json` -> pass
- `fozzy explore tests/distributed.replication.fozzy.json --strict --json` -> pass
- `fozzy explore tests/distributed.slo.fozzy.json --strict --json` -> pass
- `fozzy fuzz tests/security.redaction.fozzy.json --runs 200 --strict --json` -> pass
- host-backed strict run chain:
  - `fozzy run tests/verification.release_gate.fozzy.json --strict --proc-backend host --fs-backend host --http-backend host --record /tmp/prod-host-trace.fozzy --json` -> pass
  - `fozzy trace verify /tmp/prod-host-trace.fozzy --strict --json` -> pass
  - `fozzy replay /tmp/prod-host-trace.fozzy --json` -> pass
  - `fozzy ci /tmp/prod-host-trace.fozzy --json` -> pass

Release gate included:

- doctor deep determinism
- strict deterministic tests
- deterministic trace recording
- trace verify strict
- replay
- ci
- host-backed parity run

## Live API integration check (Hono -> Fozzy DB)

A live Hono server was started and used to write/read real ledger data via `/v1/request`.

Sample observed results:

- create account 1001 -> `Commit.seq = 1`
- create account 2001 -> `Commit.seq = 2`
- create transfer 9001 amount 50 -> `Commit.seq = 3`
- account 1001 -> `debits_posted = 50`
- account 2001 -> `credits_posted = 50`
- transfer 9001 -> `status = Posted`
- snapshot info -> `seq = 3, accounts = 2, transfers = 1`

Additional live stream check (2026-02-24):

- `TX_COUNT=12 AMOUNT=11` via `examples/hono-ledger-api/live-transactions.sh`
- final debit account `debits_posted = 132`
- final credit account `credits_posted = 132`
- final snapshot `seq = 59358, accounts = 146, transfers = 59212`
- sampled commit latency near end of run:
  - `p50_commit_us = 20263`
  - `p95_commit_us = 23180`
  - `p99_commit_us = 27524`
  - `p999_commit_us = 51607`
  - `queue_full = 0`

## Stress campaign summary

Three concurrent stress profiles were executed through the Hono API and Fozzy DB:

- `p1`: `WORKERS=16 TX_PER_WORKER=500` (`target=8000`)
- `p2`: `WORKERS=24 TX_PER_WORKER=800` (`target=19200`)
- `p3`: `WORKERS=32 TX_PER_WORKER=1000` (`target=32000`)

Observed results:

- `p1`: `success=8000 failures=0 throughput=320.73 tps client_p95=70ms client_p99=91ms db_p99=6330us db_p999=32178us queue_full=0`
- `p2`: `success=19200 failures=0 throughput=157.47 tps client_p95=196ms client_p99=220ms db_p99=9938us db_p999=13314us queue_full=0`
- `p3`: `success=32000 failures=0 throughput=82.1 tps client_p95=641ms client_p99=717ms db_p99=27032us db_p999=51607us queue_full=0`

Final DB state after stress:

- `commits = 59358`
- `last_seq = 59358`
- `checkpoints = 14`
- `compaction_runs = 14`

Notes:

- No transfer failures were observed in this campaign.
- Latency rises under heavier load as expected, while queue pressure remained `0`.
- `ReplicationSlo.ok=false` is expected in single-node mode (no replica attached).

## Public internet exposure

- `cloudflared tunnel --url http://127.0.0.1:8080` successfully created a quick tunnel URL.
- In this execution environment, DNS resolution for the generated trycloudflare host failed locally, but tunnel process established connection successfully.
- For stable production internet exposure, use a named Cloudflare tunnel + managed DNS on your account.
