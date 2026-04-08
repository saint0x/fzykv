# Upgrade Guide v2

## Pre-checks

1. Backup current node data.
2. Run:
   - `cli validate-config`
   - `cli upgrade-check`
3. Verify health:
   - `/livez` and `/readyz`

## Rolling Upgrade Procedure

1. Remove one node from traffic.
2. Stop process and deploy new binary.
3. Start process and wait for `/readyz` = 200.
4. Re-enable traffic.
5. Continue node-by-node until complete.

## Post-checks

1. Run `cli admin-metrics` and confirm no queue/backpressure anomalies.
2. Run strict Fozzy trace validation for release candidate.
