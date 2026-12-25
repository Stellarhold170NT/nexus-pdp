---
id: image-footprint
schema: document
watches:
  paths:
    - "docs/GOLDEN-RESPONSES.json"
    - "tests/golden/**"
    - "crates/**"
  review_after: 60d
---

# IMAGE-FOOTPRINT — permitio/nexus-pdp:0.8.12

Attested by: live native capture of the umoci-unpacked reference image rootfs (runs r11 and r12, 2026-12-25) plus static analysis of the same binaries
Captured: 2026-12-25

Owner decision 2026-12-24 moved the reference pin from `permitio/nexus-pdp:0.8.4`
(config digest `sha256:1302e2d8…`, file digest `sha256:097fe78e…`) to
`permitio/nexus-pdp:0.8.12` pinned by digest. This document is the full re-pin:
every 0.8.4 observation was replaced, none is carried over. The superseded
0.8.4-era capture remains in git history only.

Source artifact: `permitio/nexus-pdp:0.8.12`
(digest `sha256:0fce3c1b32479badd008dc8e99183ec5d255723e61c248cc31c640657f95d544`,
version `0.8.12+23d4264`, revision `23d426487999b0fd75cd31e79571873a0e1dc247`)
Verified binaries: `bundle:usr/local/bin/{edge-pdp,opa,nats-server}` (from the umoci-unpacked rootfs)

This document is the baseline the rebuild is diffed against. Every claim is backed by a command and its output (see `GOLDEN-RESPONSES.json` for the raw captures, `copybara/reference.json` for the wire observations, `copybara/reference-candidates/` for the sanitized per-run request/response pairs).

## 1. Image metadata

| Field | Value |
|---|---|
| Image | `permitio/nexus-pdp:0.8.12` |
| Digest (pin) | `sha256:0fce3c1b32479badd008dc8e99183ec5d255723e61c248cc31c640657f95d544` |
| Version banner | `edge-pdp 0.8.12+23d4264` (revision `23d426487999b0fd75cd31e79571873a0e1dc247`) |
| Unpacked rootfs size | 314 473 040 B (du over the umoci bundle on the capture host; no docker on this box) |
| Base | distroless debian |
| Entrypoint | `/usr/local/bin/edge-pdp run` |
| Exposed ports | 7000/tcp (public authz), 7001/tcp (health plane) |
| Runtime on the capture host | native run of the unpacked binary with `EDGE_DATA_DIR`/`EDGE_DB_PATH` on a local volume, `EDGE_NATS_BIN`/`EDGE_OPA_BIN` pointing into the unpacked rootfs, `SSL_CERT_FILE` at the rootfs CA bundle |

## 2. Verified binaries (extracted from the same image)

| Binary | Size | SHA-256 | Version |
|---|---|---|---|
| `edge-pdp` | 190 995 696 B (182 MiB) | `a033618cb4d1411ea9f06823d030cff74d2c2ab7e85e270d34440cd3fb1d48cc` | `0.8.12+23d4264` (`edge-pdp --version` and the boot log version/revision fields) |
| `opa` | 76 916 960 B | `964702d5486840e38ff415907ceb37245646d069d8e69e2104b842c9abc72945` | `1.14.1`, build `287b0f7e7e4505d2bbe591574df9f2e4307954f9`, Go `1.26.12`, Rego v1 |
| `nats-server` | 19 551 886 B | `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c` | `v2.15.4` |

## 3. Routes: string table vs live serving

The string-table presence is a lead only; the live hits arbitrate which routes
serve (full table in `GOLDEN-RESPONSES.json::routes_found_in_binary`, per-file
wires in `copybara/reference.json`).

| Route family | In string table | Live 0.8.12 |
|---|---|---|
| `/allowed`, `/allowed/bulk` | yes | serve 200 with struct `user`/`resource` bodies (spot-check allow=true; bulk takes a bare sequence); the corpus stimuli's flat-string identifiers record 422 validation failures |
| `/access/v1/evaluation`, `/access/v1/evaluations` | yes | 200 (decision booleans) |
| `/access/v1/search/{subject,resource,action}` | yes | 200 (results envelope) |
| `/.well-known/authzen-configuration` | yes | 200 (body embeds the called origin) |
| `/user-permissions`, `/authorized_users`, `/user-tenants` | yes | serve 200 with struct `user`/`resource` bodies (spot-checks); the corpus stimuli's flat-string identifiers record 422 |
| `/health`, `/healthy`, `/ready` | yes | 200 `{"status":"ok"}` on the public port; the health plane on 7001 serves the component map with `ready`/`state` |
| `/allowed/all-tenants`, `/allowed_url` | absent from string table | 404 |
| `/trino/*` (3 routes) | absent | 404 |
| `/policy-updater/trigger`, `/data-updater/trigger` | absent | 404 |
| `/facts`, `/v2/facts/*`, `/metrics`, `/local/*`, `/cloud/*` | strings present (library/internal paths) | 404 on this build |

Absent routes return an empty 404 body (sha256 `e3b0c44298fc1c14…`), matching
the absence samples in the corpus.

## 4. Env var surface

`strings -n 4 usr/local/bin/edge-pdp | grep -oE '(PDP\|EDGE)_[A-Z0-9_]+' | sort -u`
yields 122 unique variable names on 0.8.12 (the retired 0.8.4 binary exposed
111 under the same probe). The full sorted list is recorded in
`GOLDEN-RESPONSES.json::env_vars_found_in_binary`. `PDP_API_KEY` remains the
single bootstrap credential: without it the process exits 1 before opening any
port (fail-closed, see §6).

## 5. Architecture markers

- Embedded store: SurrealDB **4.0.1** with surrealkv (`surrealdb-4.0.1` crate
  paths in the string table) — the hub-writer stack itself, closing the 3.2.4
  snapshot-format drift the 0.8.4 image had (COMPAT-MATRIX §3.1 context).
- Policy engine: OPA child process with the bundle plugin (`Bundle loaded and
  activated successfully. Etag updated to "default.bundle:1"`).
- Sync plane: NATS leaf link to the vendor hub with request/reply signup
  (`opal.signup`) and a cold-start snapshot exchange that drains before the
  readiness gate opens.

## 6. Live boot behaviour (real hub)

1. **v1 real-hub boot — success.** With only the environment's edge PDP key in
   `PDP_API_KEY` the key exchange and signup against the control plane
   succeed, the leaf links to the vendor hub, the cold-start snapshot exchange
   drains, and the readiness gate opens with `nats_leaf`, `hub_link`, `ingest`
   and `ingest_consumer` up. Public port 7000, health plane 7001.
2. **v2 missing key — fail-closed.** With `PDP_API_KEY` unset the process
   exits 1 before opening any port: `configuration error: config validation of
   `LocalConfig` failed: no API key: set PDP_API_KEY to the environment's edge
   PDP key` (verbatim line in `GOLDEN-RESPONSES.json::raw_boot_logs`).
3. **v3 restart cycle — measured.** SIGTERM resets the public port
   immediately and the process exits ~0.3 s later; a relaunch keeps the public
   port closed ~14 s while the embedded database opens and the snapshot
   drains; the first reachable request is already served 200.

Useful log markers the rebuild must reproduce: `edge-pdp starting` with
`version`/`revision` fields, `readiness gate open — binding the public authz
port`, `public authz API listening` with `port`, `Bundle loaded and activated
successfully`, `connected successfully` (NATS), the cold-start snapshot drain
line, and the fail-closed `edge-pdp failed to start` configuration error.

### Request-schema changes observed on 0.8.12

- The `/allowed` family requires `user` and `resource` as structs; the flat
  string shapes of the retired 0.8.4 sample set fail with 422 axum validation
  errors (the `legacy-v1` corpus case records exactly that).
- `/allowed/bulk` takes a bare JSON sequence instead of a `{"requests": …}`
  envelope.
- The AuthZen routes keep `{type, id}` subject/resource shapes and return
  boolean `decision` fields; an empty `evaluations` envelope is rejected with
  400 and `{"evaluations": []}`.
- Decision bodies embed `context` maps (abac/rbac/rebac) whose key order is
  non-deterministic, so body fingerprints hash canonical JSON (sorted keys,
  compact) — see the piece recipes in `copybara/reference.json`.

## 7. Open gaps for subsequent phases

1. **Controlled lifecycle fixtures.** Row 18 stale-clock transitions and the
   rows 19/27 offline-boot and gap/replay transitions still need runner-driven
   fixture control; the live passes record the reachable connected serving
   state and the real offline-boot fail-closed outcome lives in the 2026-12-24
   pilot evidence.
2. **Corpus-to-manifest inventory reconciliation.** The numbered corpus stems
   predate the coverage-row scenario naming; renaming the stems and
   registering every additional case in `coverage.json` stays open
   differential-harness work.
3. **`/local/*`, `/metrics`, `/allowed/all-tenants`, `/allowed_url` remain
   intentionally absent** in the rebuild — the live 404s above lock that
   parity delta.

## 8. Contributor audit trail

- **0.8.12 recapture (this pass)**: rebuilt the capture harness at
  `copybara/reference-candidates/capture_reference.py`, drove all 40 corpus
  scenarios twice (runs r11 and r12, including a controlled restart cycle)
  against the native 0.8.12 binary on the real hub, verified the wires are
  byte-identical across both passes after canonical-JSON normalization, and
  replaced `copybara/reference.json` and `GOLDEN-RESPONSES.json` with the
  measured values in this document. Fixture set unchanged by the runs:
  resource type `doc` (read/write), role `reader` (`doc:read`), user
  `beta-user-1` assigned `reader` in tenant `default`, user `beta-user-2`
  without roles.
- **0.8.4 static-analysis pass (superseded)**: boot variants 6–12 mapped the
  BootstrapCredsBundle schema and the `--dev-fake-data-plane` flag; that
  content lives in git history and in the superseded capture.

## 9. Recapture record — 2026-12-25 (0.8.12 pin)

- Pin: `permitio/nexus-pdp:0.8.12`, digest
  `sha256:0fce3c1b…`, version `0.8.12+23d4264`, verified against the owner
  pin by the unpack digest chain (skopeo + umoci) and re-verified
  here by the binary version banner and the boot-log revision field.
- Runs: r11 (steady pass) and r12 (restart-cycle pass), 2026-12-25, native host
  run on ports 7000/7001, real hub, no dev flags, credentials only from the
  runtime environment.
- Golden set replaced: the corpus stimuli were driven through the live
  reference exactly as committed, `copybara/reference.json` regenerated
  (40 observations, two run IDs each, byte-identical wires across the
  restart cycle), `docs/GOLDEN-RESPONSES.json` fully replaced. The 0.8.12
  reference validates the `/allowed` family against struct `user`/`resource`
  bodies, so the stimuli's flat-string identifiers record 422 validation
  failures — the reference's actual responses to the committed inputs, kept
  as the samples. Live spot-checks confirmed the routes serve 200 with struct
  bodies. No 0.8.4-derived sample survives in the tracked golden set.
