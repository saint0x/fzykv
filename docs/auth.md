# Auth Model (v1.1)

## Scope
- v1 currently trusts in-process callers.
- v1.1 introduces authenticated RPC boundaries for TCP transport.

## Plan
1. Add request envelope with `api_key_id`, `timestamp`, `nonce`, `signature`.
2. Verify HMAC signature before dispatching request.
3. Enforce replay window on `(api_key_id, nonce, timestamp)`.
4. Map key to permissions (`read`, `write`, `compact`).

## Failure Semantics
- Invalid signature: hard reject.
- Expired timestamp or replayed nonce: reject and audit.
- Unauthorized action: reject with policy error.
