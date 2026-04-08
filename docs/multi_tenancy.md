# Multi-Tenancy Controls (Section 6)

FozzyLedgerDB now supports tenant-aware production controls through:

- Tenant namespace isolation on API requests (ledger-scoped).
- Per-tenant quotas (`accounts`, `transfers`).
- Per-tenant admission/noisy-neighbor protection (`rps`, `inflight`).
- Per-tenant SLO guardrails (`p99`, `error_rate`).
- Per-tenant encryption key metadata for tenant backups.
- Tenant-level backup/restore workflows.
- Tenant usage counters for billing reporting.
- Safe tenant deletion flow with dry-run + force gates.
- Tenant migration tooling (ledger reassignment between tenants).

## Catalog

Tenant configuration is stored at:

- `data/tenants.catalog.json` (or custom `--tenant-catalog-path` for `serve-api`).

Each tenant entry includes:

- `tenant_id`
- `tier` (`basic|pro|enterprise`)
- `ledgers`
- quota controls
- encryption metadata (`at_rest_key_env`, `at_rest_key_id`)
- legal-hold flag

## Serve API

`ServeApi` now loads tenant catalog and can bind an API key to a tenant:

- `--api-key-tenant-id <tenant>`
- `--tenant-catalog-path <path>`

For tenant-bound keys, server enforces:

- namespace isolation (tenant can only access configured ledgers)
- per-tenant rate and inflight controls
- per-tenant quota checks on create operations
- tenant SLO guard activation when degraded

## CLI Workflows

- `tenant-upsert`: create/update tenant config and quotas.
- `tenant-backup`: export tenant-only accounts/transfers.
  - uses tenant encryption key metadata if configured.
- `tenant-restore`: import tenant backup into runtime state.
- `tenant-usage`: report usage counters by tenant.
- `tenant-delete`: safe delete with dry-run and force override.
- `tenant-migrate`: reassign ledgers from one tenant to another.
