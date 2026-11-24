# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). Protrus is pre-1.0: the public API
may change between minor versions.

## [Unreleased]

First public version (0.1.0, not yet tagged): a Rust port of the Protean dynamic module
platform that hosts signed WebAssembly components.

### Added

- **Module lifecycle** — install, update (hot swap), rollback, uninstall and approval over
  `/platform` REST and MCP, with Protean's tool names, request/response shapes and RFC 9457
  error problems; durable revisions and startup reconcile.
- **Module stores** — filesystem, or SQL over `module_store_url` (SQLite, PostgreSQL, MySQL).
- **Promotion gates** — Ed25519 signature (`gate.signature.required`, default on;
  `gate.signature.keys`), bundled unit tests (`gate.tests-enabled`, opt-in), capability policy
  (`gate.review-enabled`), and candidate verification before routing.
- **Topologies** — in-process (async wasmtime), worker processes, and OCI container pairs
  (read-only root filesystem, dropped capabilities, `no-new-privileges`, PID/memory limits,
  `--internal` network, verified gateway image).
- **Per-module isolation** — manifest `isolation_mode` and `isolation.mode`; worker hosts mix
  in-process and worker modules, OCI hosts in-process and container modules.
- **Worker packing** — pooled worker processes (`worker.modules-per-worker`, default 128;
  `worker.min-warm`), hot-swap placement, auto-restart (`worker.auto-restart`), graceful
  shutdown (`worker.shutdown-grace-ms`).
- **Sharing code** — shared libs (`/platform/shared-libs`) and LIBRARY modules (`exports`,
  `uses`, DAG and ambiguity checks, propagation to dependents in every topology).
- **Host services** — `HostBridgeServices` and manifest `bridged_services`, reached in-process
  and over the worker RPC bridge (`worker.rpc-bridge`).
- **Data access** — request-bound database capability; scoped PostgreSQL/MySQL provisioning and
  scope administration for worker and container modules.
- **Runtime configuration** — Protean's configuration keys and tiers at `/platform/config` and
  over MCP, with each JVM-only key listed and refused with its reason.
- **Observability and debugging** — request traces and metrics, console streams, guest traps
  with frames, and interactive debug sessions in every topology.
- **Scenario runbooks** — Protean's `java_mcp` runbooks replayed against the production binary
  (`examples/scenarios/`).

### Security

- Dependencies updated to clear RustSec advisories, including eight in wasmtime 50.0.1 that let
  a module crash the host or grow its memory; the SQLite and `rsa` advisories were removed by
  moving to sqlx 0.9 (MySQL now requires TLS or `mysql_native_password`), and the unmaintained
  `serde_yaml` was replaced with `serde_norway`.
- A signature that is present is always verified, even with `gate.signature.required` off;
  worker and OCI launches re-apply the gate switches at every launch.

### Fixed

Defects found and fixed before the first release:

- An approved module re-ran the promotion gates instead of promoting the parked descriptor.
- An OCI pair crash restarted every module instead of only the crashed one.
- The OCI host left worker and gateway containers running after a graceful shutdown.
- A module whose worker process had already died could not be uninstalled.
- The OCI control plane dropped `runtimeId` and LIBRARY `exports` from module status.
- Docker-backed tests left fixture images, networks and containers behind.
