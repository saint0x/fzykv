# Operability + DX (Section 8)

## Packaging

- systemd: `deploy/systemd/fozzyledgerdb.service`
- container: `deploy/container/Dockerfile`
- helm: `deploy/helm/*`

## Health Semantics

HTTP endpoints:

- `GET /livez` process liveness.
- `GET /readyz` readiness based on queue pressure threshold.
- `GET /health` runtime health summary including latency and queue metrics.

## Config Schema + Validation

- `cli config-schema [--out-file path]`
- `cli validate-config`

## Admin Operations Suite

- `cli admin-health --check live|ready|health`
- `cli admin-metrics`
- `cli admin-compact`
- `cli artifact-bundle --out-dir path`
- `cli upgrade-check`

## Dashboard + Alerts

- Export template: `cli dashboard-export --out-file docs/artifacts/dashboard.json`
- Default alerts:
  - high p99.9 latency
  - queue saturation
  - replication backpressure

## Structured Logs

`serve-api` now supports structured request logs with trace IDs (`--structured-logs`).

## Zero-Downtime Rolling Upgrade

1. Run `upgrade-check` on target node.
2. Drain node from traffic.
3. Restart node on new binary.
4. Wait for `GET /readyz` to return 200.
5. Repeat for next node.
