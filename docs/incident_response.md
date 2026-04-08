# Incident Response Runbook

## 1. Triage

1. Freeze deployments.
2. Capture current `fozzy env --json` and runtime metrics.
3. Snapshot current data and WAL (`backup` command).

## 2. Containment

1. Enable `legal_hold=true` for audit retention.
2. Restrict API key scope to `Reader` while investigating.
3. Rotate compromised API keys and at-rest keys.

## 3. Evidence Collection

1. Preserve audit log file and hash chain.
2. Export affected ledger interval via JSONL export endpoint.
3. Record Fozzy trace and verify checksum.

## 4. Eradication

1. Patch vulnerable component.
2. Re-run strict deterministic validation.
3. Re-run security fuzz suites.

## 5. Recovery

1. Restore normal RBAC policy.
2. Re-enable write roles per environment policy.
3. Monitor replication lag / error taxonomy signals.

## 6. Postmortem

1. Document timeline and root cause.
2. Add regression test and Fozzy scenario.
3. Update compliance mapping and runbook controls.
