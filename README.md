# nexus-pdp

PDP Nexus — a policy decision point (PDP) server providing centralized authorization decisions for distributed applications.

## Features

- **AuthZen-compatible APIs** — evaluation, evaluations, subject/resource/action search, discovery
- **Core decision endpoints** — allow checks (single + bulk), user permissions, authorized users, user tenants
- **Offline-first** — durable local change stream (WAL), stale-aware serving with explicit headers, offline boot mode
- **NATS-backed distribution** — change ingestion, gap detection, rebuild orchestration
- **Embedded policy runtime** — supervisor managing OPA workers and a NATS leaf node
- **Health model** — always-on liveness on the public port, mirrored readiness semantics

## Repository map

```
crates/        Rust workspace (implementation)
docs/          Contracts, architecture blueprint, ADRs, compatibility matrix
copybara/      Transform configs and verification workflow
tests/         Differential test harness (golden corpus)
.agents/       Harness configuration
```

## Documentation-first workflow

1. `docs/CONTRACT.md` — external I/O contract (endpoints, environment, health, offline/stale semantics).
2. `docs/ARCH-BLUEPRINT.md` — architecture, invariants, ADRs (locked before implementation).
3. `tests/` — differential verification against a golden corpus.

## Quality gates

Every change passes: secret scanning (gitleaks, fail-closed) → repository hygiene check → documentation staleness guard (vanguard) → ledger traceability (commit-to-item trailer). See `docs/GOVERNANCE.md`.

## License

Apache-2.0 — see [LICENSE](LICENSE).
