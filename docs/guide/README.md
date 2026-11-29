# Protrus user guide

Protrus is a Rust port of the Protean dynamic module platform. A Protrus host runs signed
WebAssembly component modules and lets you install, update, roll back and remove them at runtime
through a REST control plane under `/platform` and through MCP.

This guide is for operators and integrators using Protrus for the first time. It is written
against the code in this repository; the commands and outputs shown were run on it.

| Page | Covers |
| --- | --- |
| [1. Getting started](01-getting-started.md) | Build, the three host topologies, the bootstrap file, starting and checking a host |
| [2. Building and signing a module](02-building-and-signing-modules.md) | The component world, building a component, the signed manifest, keys and signing |
| [3. Deploying and operating](03-deploying-and-operating.md) | Install, update, rollback, approval, uninstall, gates, the REST and MCP reference |
| [4. Configuration](04-configuration.md) | The runtime config registry, tiers, `/platform/config`, key groups |
| [5. Isolation and workers](05-isolation-and-workers.md) | Isolation modes per host, worker packing, auto-restart, OCI container requirements |
| [6. Sharing code](06-sharing-code.md) | Shared libs and LIBRARY modules |
| [7. Host services](07-host-services.md) | The bridge: registering services in an embedding host |
| [8. Debugging and observability](08-debugging-and-observability.md) | Log events, request traces, guest traps, MCP debug sessions |
| [9. Databases](09-databases.md) | Database scopes and provisioning, module store backends |

## The shortest path

1. Build: `cargo build --release -p protrus-host` ([page 1](01-getting-started.md#build)).
2. Start an `async-wasm` host with an `identity` token ([page 1](01-getting-started.md#start-an-async-wasm-host)).
3. Build a component and sign it with an Ed25519 key ([page 2](02-building-and-signing-modules.md)).
4. Add the public key to `trusted_signers_hex` and restart ([page 2](02-building-and-signing-modules.md#trust-the-key-on-the-host)).
5. `POST /platform/modules` with the signed envelope, then call the module's route ([page 3](03-deploying-and-operating.md#install)).

## Where else to look

- [`docs/operations/protrus-host-runbook.md`](../operations/protrus-host-runbook.md): operating
  the host, especially the `oci` topology.
- [`docs/design/`](../design/README.md): the design documents, including every intentional
  difference from Protean. They are written in Korean.
- [`examples/scenarios/`](../../examples/scenarios): end-to-end MCP scenarios for each topology,
  run by `cargo test -p protrus-host --test mcp_scenarios`.
