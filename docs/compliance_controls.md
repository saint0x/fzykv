# Compliance Control Mapping (Section 5)

This document maps implemented controls in `fzydb` to common financial/security control themes.

## Access Control

- Signed request authentication (`Request::Signed`) with secret-backed signature verification.
- RBAC roles: `Reader`, `Writer`, `Admin`.
- Server-side enforcement in request authorization before command execution.

## Cryptography

- TLS support for API and replication sockets:
  - `serve_tcp_tls`
  - `serve_http_tls`
  - `serve_replication_tls`
  - `follow_replication_tls`
- At-rest checkpoint encryption with key-id metadata:
  - `write_checkpoint_encrypted`
  - `read_checkpoint_encrypted`
  - `rotate_checkpoint_key`

## Secrets Management

- API key secrets can be loaded from environment via `ServerOptions::with_env_api_key`.
- At-rest key material loaded from environment (`at_rest_key_env`) and key-id tracked (`at_rest_key_id`).

## Auditability

- Immutable hash-chained audit entries written by server request handling.
- Redacted request summaries in audit records to enforce field-level boundaries.

## Retention & Legal Hold

- Audit retention cap (`audit_retention_max_entries`) with compaction disabled under `legal_hold=true`.

## Reconciliation & Integrity

- Reconciliation APIs for account and ledger-level verification.
- Deterministic replay and trace verification via Fozzy strict lifecycle.

## Validation Artifacts

- Workspace tests (`cargo test --workspace`).
- Fozzy strict pipeline outputs (`doctor/test/run/trace verify/replay/ci`).
- Security scenarios in `tests/security.*.fozzy.json`.
