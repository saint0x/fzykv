# Shrink-First Triage Policy

When a scenario fails:

1. Run `fozzy shrink <trace> --json` immediately.
2. Reproduce only the minimized failing trace.
3. File issue with:
   - minimized trace path
   - deterministic seed
   - failing invariant and first divergence point
4. Do not debug large unshrunk traces unless shrink is blocked.
