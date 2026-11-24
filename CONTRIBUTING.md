# Contributing to Protrus

Protrus is a Rust port of [Protean](https://github.com/htcom-code/protean), a dynamic module
platform. It hosts signed WebAssembly components and keeps Protean's control-plane contracts:
the `/platform` REST routes, the MCP tools, the runtime configuration keys and the error
shapes. Contributions are welcome — please read this first.

## Getting started

Requirements:

- Rust **1.97** or newer (`rust-version` in `Cargo.toml`) with the `wasm32-unknown-unknown`
  target: `rustup target add wasm32-unknown-unknown`
- [`wasm-tools`](https://github.com/bytecodealliance/wasm-tools) on `PATH` — the tests build
  their guest-component fixtures with it (`cargo install wasm-tools --locked`)
- Docker, for the PostgreSQL / MySQL tests and the OCI tests

The command CI runs is the command to run locally:

```bash
cargo test --workspace
```

If you touch the OCI path (containers, gateway, pair watch), also run the `#[ignore]`d Docker
tests. They build the Linux worker image the first time, which takes a few minutes:

```bash
cargo test -p protrus-host --test mcp_scenarios -- --ignored
cargo test -p protrus-host --test async_host_composition -- --ignored
```

## Code map

| Crate | Role |
| --- | --- |
| `protrus-core` | Module records, revisions, generations, the `RuntimeBackend` trait, isolation modes |
| `protrus-artifact` | The signed manifest (`ManifestV1`) and artifact envelope |
| `protrus-gate` | `DeploymentService`: the gate pipeline, lifecycle, rollback, reconcile, LIBRARY binding |
| `protrus-config` | The runtime configuration registry (Protean's keys, tiers and outcomes) |
| `protrus-router` | Exact-route registry from `(method, path)` to a module revision |
| `protrus-runtime-wasm` | The component host (wasmtime), shared-lib linking, debug sessions, unit tests |
| `protrus-runtime-worker` | Worker process protocol, supervisor, packing pool, HTTP proxy |
| `protrus-runtime-oci` | OCI worker + gateway pairs over the Docker CLI |
| `protrus-store-fs` / `-sql` / `-sqlx` | Module stores (filesystem, SQL) and database adapters |
| `protrus-web` | `/platform` REST, MCP, traces, debug surface |
| `protrus-host` | The `protrus-host` and `protrus-worker` binaries and the host compositions |
| `protrus-observe` | Traces, guest traps, metrics |
| `protrus-testkit` | Shared test fixtures and the backend matrix |

The design documents in [`docs/design/`](docs/design/) record every decision, including each
deliberate difference from Protean. They are written in Korean. The user guide is in
[`docs/guide/`](docs/guide/).

## Invariants — do not break these

1. **Protean parity.** A REST / MCP / config / error surface is added or changed only after
   reading the corresponding Java Protean source and tests. A deliberate difference is recorded
   as `non-parity` in `docs/design/` *before* it is implemented: the reason, the user impact, a
   migration note and how it is verified. `/platform` is the fixed control-plane namespace.
2. **No gate bypass.** Nothing deploys, approves, rolls back, reconciles or launches an artifact
   without the signature and promotion gates. Worker and OCI launches re-verify.
3. **Revision fencing.** A failed candidate never replaces the serving revision; routes move only
   after a candidate is active.
4. **Capability boundary.** A module gets only what its signed manifest asks for and the host
   allows. No secret reaches argv, environment variables, container labels or logs.
5. **No leftovers.** Workers, containers, sockets and secret files are removed when their module
   stops or the host shuts down. Tests clean up their Docker fixtures and temporary directories.

## How changes are checked

- Unit tests next to the code, host integration tests in `crates/protrus-host/tests/`.
- **Scenario manifests** in [`examples/scenarios/`](examples/scenarios/) replay Protean's
  `java_mcp` runbooks against the production `protrus-host` binary over HTTP and MCP
  (`crates/protrus-host/tests/mcp_scenarios.rs`). A runbook step Protrus cannot run is listed
  under `not_applicable` with the reason.
- `cargo audit` runs in CI; do not add a dependency with an open RustSec advisory.
- `cargo clippy --workspace --all-targets` should not gain new warnings. The tree is not
  `rustfmt`-clean; do not reformat code you are not changing.

## Build artifacts

`target/` grows quickly with a large workspace. Clean it now and then
(`cargo clean`, or [`cargo-sweep`](https://github.com/holmgr/cargo-sweep)), and keep the
guest-fixture directories (`poc/*/target`, `examples/artifacts/*/target`) out of commits.

## Commits, branches and pull requests

- **Commits** follow [Conventional Commits](https://www.conventionalcommits.org/):
  `type(scope): subject` in the imperative, with a body that says why.
- **Branches** are `<type>/<short-description>`, lowercase with hyphens
  (e.g. `fix/worker-socket-cleanup`).
- **Open an issue first** for anything beyond a typo, then a PR that links it. PRs are
  squash-merged, so the PR title becomes the commit subject on `main`. Fill in the PR
  template's invariant checklist.
- Code comments, commit messages, PRs, test names and user-facing strings are in English.

## License

By contributing you agree that your contributions are licensed under the
[Mozilla Public License 2.0](LICENSE).
