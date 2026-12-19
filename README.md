# nexus-pdp

Open, contract-compatible re-implementation of the permit.io **Nexus PDP** (`permitio/nexus-pdp` 0.8.x).

## Goal

Byte-level behavioral parity with the reference distribution on its implemented surface: identical endpoints, request/response shapes, error semantics, health/readiness behavior, offline/stale rules — comparable performance envelope — and an architecture that mirrors the reference design (single supervisor process managing OPA + a NATS leaf node, embedded document store, split request/sync paths).

## Repository map

```
crates/        Rust workspace (implementation)
docs/          Contracts, architecture blueprint, ADRs, compat matrix
copybara/      Transform configs and verification workflow for feature porting
tests/         Differential test harness (golden corpus vs reference 0.8.4)
.agents/       Multi-agent governance and harness configuration
```

## Documentation-first workflow

1. `docs/CONTRACT.md` — external I/O contract derived from official docs and the reference image.
2. `docs/ARCH-BLUEPRINT.md` — architecture, invariants, ADRs (locked before implementation).
3. `tests/` — differential verification against a live reference instance.

## Governance

This repository is built by a permission-separated agent team (planner / writer / judge council; red-team loop; ledger-backed task state). See `.agents/` for harness configuration. Architecture invariants are enforced before and after implementation via a fail-closed documentation check.

## License

Apache-2.0 — see [LICENSE](LICENSE).
