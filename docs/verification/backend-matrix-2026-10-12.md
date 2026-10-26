# Backend / provisioning matrix — 2026-10-12

This is an evidence snapshot, not a release verdict. `partial` and `blocked` are not passes. The source matrix is
[verification architecture](../design/20-verification-architecture.md); its cell criteria remain route, propagation,
reporting, secrets, reconcile, and legacy-scenario regression.

## Source-contract note

Protean's six-cell fixtures are `InProcessApOffPocTest`, `InProcessApOnPocTest`, `WorkerApOffPocTest`,
`WorkerApOnPocTest`, `ContainerApOffPocTest`, and `ContainerApOnPocTest`, under
`../protean/src/test/java/org/htcom/protean/poc`. `DbScopeProvisioner.provision()` creates a per-scope database/schema,
login, and grants. The in-process AP-on fixture intentionally binds no scope and treats secrets as not applicable.
Worker/container AP-on fixtures require scoped database credentials and assert that they do not leak through argv/env or
container inspection.

Protrus has a PostgreSQL schema/role provisioner and private credential-file lifecycle, exercised against a real
PostgreSQL 16 container. The worker host bootstrap provisions signed scopes and delivers an owner-only credential file; the worker validates the
signed scope. OCI now mounts the per-container credential file read-only, rotates it on scope reopen, and removes it on
detach/destroy. The worker now maps the credential document to a single-scope PostgreSQL executor when the signed `db` grant is present. A PostgreSQL-backed route and restart/reuse integration remain unverified, so AP-on worker/container cells remain blocked.

## Cell verdicts

| Backend × provisioning | Verdict | Evidence from this run | Remaining acceptance gap |
| --- | --- | --- | --- |
| WASM × off | **partial** | `cargo test -p protrus-host --test async_host_composition` (see report JSON) | No shared backend conformance report for propagation, status, and cleanup criteria. |
| WASM × on | **partial** | Async host SQLite-grant tests exercise explicitly configured scopes. | This is not Protean AP-on provisioning; in-process AP-on must also prove scope rejection/no binding. |
| Worker × off | **partial** | `signed_worker_deployment_composes_ready_endpoint_into_host_route_and_drains` deploys a signed artifact, starts the production worker executable, routes `GET /hello`, and verifies uninstall removes the route. | Propagation, full status/reporting, complete process-secret matrix, restart reconciliation, and consumer scenario criteria remain unverified. |
| Worker × on | **partial** | `signed_worker_postgres_scope_routes_and_reuses_data_after_host_restart` deploys a signed `db` worker against Docker PostgreSQL 16, reads a row through the production HTTP route, reconstructs the host, verifies credential rotation, and reads the preserved row again. | Propagation, full status/reporting, runtime secret inspection, detach/reclaim, and Java POC criteria. |
| OCI × off | **partial** | Docker lifecycle fixture and internal-network egress test passed; OCI/worker unit suites passed. | The Docker fixture does not run the complete signed deployment + generation propagation matrix or AP-off secrets scenario. |
| OCI × on | **blocked** | `docker_fixture_completes_control_handshake_and_lifecycle` now mounts a scope credential into the non-root container; the fixture reads its scope, confirms it cannot open the file for writing, and confirms the secret is absent from container args/env. | Signed PostgreSQL-backed OCI route, restart/reuse with credential rotation, and the remaining propagation, reporting, and Java POC criteria. |

## Commands and environment

- `cargo test -p protrus-runtime-worker -p protrus-runtime-oci` — passed (40 passed, 3 ignored).
- `cargo test -p protrus-runtime-oci docker_internal_worker_blocks_egress_through_a_loopback_gateway -- --ignored` — passed.
- `cargo test -p protrus-runtime-oci docker_fixture_completes_control_handshake_and_lifecycle -- --ignored` — passed.
- `cargo test -p protrus-runtime-worker` — passed (25 tests; includes revision-pinned supervisor coexistence).
- `cargo test -p protrus-web` — passed (39 tests; includes shared REST/MCP authorizer path).
- `cargo test -p protrus-artifact -p protrus-gate -p protrus-host` — passed (6 artifact, 29 gate, 17 host, 3 composition, 1 binary tests).
- `cargo test -p protrus-runtime-wasm` — passed (44 tests; includes v0.2 stream WIT host adapter and reader lifecycle).
- `cargo test -p protrus-host` — passed (18 library, 3 composition, 1 host binary tests; includes real PostgreSQL 16 scope lifecycle).
- `cargo test -p protrus-web` — passed (40 tests; includes REST/MCP shared deploy/uninstall and REST approval/reject/rollback authorization).
- `cargo test -p protrus-runtime-worker` — passed (27 tests; includes bounded stream frame validation).
- `cargo test -p protrus-host -p protrus-runtime-worker` — passed (18 host unit, 4 host composition, 1 host binary, 27 worker tests).
- `cargo check -p protrus-host -p protrus-web` — passed (host identity-provider composition and shared authorizer router compile).
- Docker Engine 24.0.5, `linux/aarch64`.

This evidence snapshot records source revision `f824167` at `2026-10-13T03:56:03Z`. The current revision passes `cargo check --workspace --all-targets`; this compile check does not execute tests. Worker × off now verifies
signed deployment through the production worker executable to host route dispatch and drain, while its remaining five
acceptance criteria are incomplete. Worker × on remains blocked: private credential delivery and the worker PostgreSQL executor are connected, but an integrated route and restart/reuse scenario have not been executed. OCI mount and host scope lifecycle are wired, but this run did not execute an OCI provisioning integration scenario.

The two OCI tests above were explicitly selected from the ignored set and actually executed. They are not evidence for the
unimplemented DB provisioning cells. A full matrix verdict remains blocked until each required cell emits all six
criterion results and the report includes commit, timestamps, tool versions, and fixture digest.

The current worktree also passes `cargo check --workspace --all-targets`. The targeted Docker PostgreSQL worker integration
`cargo test -p protrus-host --test async_host_composition signed_worker_postgres_scope_routes_and_reuses_data_after_host_restart -- --nocapture`
and the selected ignored OCI credential-mount fixture
`cargo test -p protrus-runtime-oci docker_fixture_completes_control_handshake_and_lifecycle -- --ignored --nocapture`
passed on Docker Engine 24.0.5, linux/aarch64.
P7 process transport is connected in production bootstrap: signed ABI 2 selects the HTTP streaming WIT world, the worker
establishes an identity-bound mode-0600 UDS session, and guest stream opens/reads/closes are forwarded to the host's
registered bridge service. The worker rejects ABI 2 with `db` because that WIT world has no database import; OCI remains
ABI 1. This is compile evidence only: runtime session, rejection, chunk-limit, disconnect cleanup, and OCI container
permissions still need fixture coverage. No tests were run for this update.
