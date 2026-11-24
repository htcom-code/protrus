# Protrus Roadmap

Protrus is a library: it aims to carry every Java Protean capability, and the embedding
application decides what to expose. This page lists what is shipped, what is planned, and — as
importantly — what is **deliberately not done** and why, so a missing item is not mistaken for
an oversight.

## Legend

| Mark | Meaning |
| --- | --- |
| Shipped | In `main`, covered by tests or scenario runbooks |
| Planned | Accepted, not yet built |
| Candidate | Under consideration; support undecided |
| Not planned | Deliberately out of scope, with the reason |

Deliberate differences from Protean that *are* shipped are recorded as `non-parity` in
[`docs/design/`](docs/design/) (Korean) with the reason, user impact and migration note.

## Shipped

- **Module lifecycle** — install, update (hot swap), rollback, uninstall, approval, reconcile on
  restart, durable revisions, module stores on the filesystem or SQL (SQLite, PostgreSQL, MySQL).
- **Promotion gates** — Ed25519 signature (required by default), bundled unit tests (opt-in),
  capability policy, candidate verification before routing.
- **Three topologies, per-module isolation** — in-process (async wasmtime), worker processes
  (packed, `worker.modules-per-worker` 128 by default, warm pool, auto-restart), and OCI
  container pairs with a hardened profile and a verified gateway. `isolation_mode` per module.
- **Sharing code** — shared libs and LIBRARY modules (`exports` / `uses`), propagated to
  dependents in every topology.
- **Host services** — named `service@version` bridge calls from modules, in-process and over the
  worker RPC bridge.
- **Data access** — request-bound database capability, scoped PostgreSQL/MySQL provisioning for
  worker and container modules.
- **Control plane** — `/platform` REST, MCP (Streamable HTTP and stdio), runtime configuration
  registry with Protean's keys and tiers, traces and metrics, console streams.
- **Debugging** — guest traps with frames, interactive sessions (breakpoints, stepping,
  variables) in every topology.

## Planned

- **Container packing.** Process workers pack modules (Protean `worker.modules-per-worker`);
  OCI pairs still carry one module each, because each pair has its own gateway. Packing several
  modules behind one gateway is the next isolation step.
- **Release artifacts.** Tagged releases with prebuilt `protrus-host` / `protrus-worker`
  binaries and the worker container image.

## Candidate

- **Signing CLI.** Artifacts are signed today with the `protrus-artifact` crate API
  (see [`docs/guide/`](docs/guide/)); a small command-line signer would make the first deploy
  easier.
- **crates.io publication** of the library crates.

## Not planned

| Item | Why |
| --- | --- |
| Compiling source on the server (Protean compiles Java at runtime) | Modules are pre-built, signed Wasm components; the host never compiles or evaluates code |
| Returning a module's source (`get_module_source`) | A component cannot be turned back into its source |
| JVM-only configuration — `worker.jvm-args`, `worker.runtime`, `worker.sidecar.*`, `worker.container.jar`, `module.shared-lib-dir`, `module.executor.pool-size` | There is no JVM, classpath or managed executor; each key is listed with its reason and answers `REJECTED_INVALID` / `REQUIRES_RESTART` like Protean |
| `worker.datasource.url` | A worker reaches only its signed scope's database, through provisioned credentials, never a configured URL |
| Java bridge wire format — `/__bridge/invoke`, reflection JSON, `bridge.*` auth keys | Host services are named calls over owner-only private sockets; socket permissions replace the HMAC/token |
| JDI evaluate, redefine and attach | No WebAssembly equivalent; breakpoints, stepping, frames and variables are supported |
