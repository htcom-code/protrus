# 7. Host services (the bridge)

A module can call services that the application embedding Protrus provides, through the
`protrus:module/bridge` import:

```wit
interface bridge {
  record failure { code: string, message: string }
  call: func(service: string, version: string, input: list<u8>) -> result<list<u8>, failure>;
}
```

This is Protrus's counterpart of Protean's shared beans. It is a **library API for
embedders**: the stock `protrus-host` binary registers no services, so on it every bridge call
answers `not_found`. To offer services, build your own host around the `protrus-host` crate, as
below.

## Three parties must agree

1. **The embedder registers** a handler under an exact `service` and `version` on the
   deployment's `bridge_services` (`protrus_host::bridge::HostBridgeServices`). Each topology's
   deployment has the field: `AsyncWasmDeployment`, `WorkerProcessDeployment`,
   `DockerOciDeployment`. A later registration under the same name and version replaces the
   earlier one. Names may not contain `@`.
2. **The module declares** what it calls in its signed manifest:
   `bridged_services: ["greeter@1"]`. Each entry must be `service@version`, or the deploy fails
   (`bridged services must be named service@version`).
3. **The module calls** `bridge.call("greeter", "1", input)`.

A call to a service the module did not declare, or one nobody registered, fails with code
`not_found`. Services are looked up at call time, so you can register them before or after
modules deploy.

A module that declares services reports them in its status:
`"needsSharedBeans": true, "bridgedInterfaces": ["greeter@1"]`.

## Where a bridged module may run

| Mode | Bridge |
| --- | --- |
| `in-process` | Called directly in the host process |
| `worker` | Only while `worker.rpc-bridge` is on (RESTART_CONDITIONAL, default `false`). The host serves each such module on a private, owner-only Unix socket in `control_socket_root`; the worker connects once when it loads the module |
| `container` | Never |

A module that declares `bridged_services` and resolves to a mode that cannot serve them is
refused before anything is prepared. On a `worker` host with `worker.rpc-bridge` off:

```text
{"type":"urn:protean:error:state-conflict","title":"State conflict","status":409,"detail":"isolation mode 'worker' does not support module 'ip-echo' (e.g. shared-bean dependency). Deployment rejected.","code":"STATE_CONFLICT",...}
```

Pin such a module with `isolation_mode: "in-process"`, or turn `worker.rpc-bridge` on.

## Limits and failures

Per request, a module may make 16 bridge calls, with at most 64 KiB of input and 64 KiB of
output each. The failure codes the module can see:

| `code` | Cause |
| --- | --- |
| `not_found` | Not declared by the module, or not registered |
| `quota_exceeded` | More than 16 calls in one request |
| `input_too_large`, `output_too_large` | Over 64 KiB |
| `cancelled` | The request was cancelled |
| anything else | Returned by your handler's `BridgeFailure { code, message }` |

Input and output are opaque bytes: you choose the encoding (JSON, protobuf, ...).

## Example: embed async-wasm with a service

The program below composes the `async-wasm` topology itself, registers `greeter@1`, deploys one
signed envelope at startup, and serves module traffic with a read-only `/platform`. It was
compiled against this repository and run as shown; the only line you change is the repository
path in `Cargo.toml`.

`embed-bridge/Cargo.toml`:

```toml
[package]
name = "embed-bridge"
version = "0.1.0"
edition = "2024"
publish = false

[dependencies]
protrus-host = { path = "/path/to/protrus/crates/protrus-host" }
protrus-web = { path = "/path/to/protrus/crates/protrus-web" }
protrus-runtime-wasm = { path = "/path/to/protrus/crates/protrus-runtime-wasm" }
axum = "0.8.9"
serde_json = "1"
tokio = { version = "1", features = ["macros", "net", "rt-multi-thread"] }

[workspace]
```

`embed-bridge/src/main.rs`:

```rust
//! Embeds the async-wasm topology, registers a host service that modules reach through
//! `protrus:module/bridge`, deploys one signed envelope at startup and serves the data plane
//! with a read-only `/platform`.
//!
//! usage: embed-bridge <bootstrap.json> <deploy-envelope.json> <listen-address>
use protrus_host::{AsyncWasmBootstrapConfig, AsyncWasmDeployment};
use protrus_runtime_wasm::{
    async_component_host::{AsyncBridgeService, BridgeFuture},
    component_host::BridgeFailure,
};
use protrus_web::{AuthenticatedPrincipal, ControlAction, ControlAuthorizer, DeployInput};
use std::{env, fs, sync::Arc};

/// `greeter@1`: answers "hello, <input>". Input and output are opaque bytes (64 KiB each by
/// default); the format between module and service is yours to define.
struct Greeter;

impl AsyncBridgeService for Greeter {
    fn call(&self, input: &[u8]) -> BridgeFuture<'_> {
        let input = input.to_vec();
        Box::pin(async move {
            if input.is_empty() {
                return Err(BridgeFailure { code: "bad_input".into(), message: "empty name".into() });
            }
            let mut output = b"hello, ".to_vec();
            output.extend(input);
            Ok(output)
        })
    }
}

/// Reads are open; every change over `/platform` is refused.
struct ReadOnly;

impl ControlAuthorizer for ReadOnly {
    fn authorize(
        &self,
        _principal: Option<&AuthenticatedPrincipal>,
        action: ControlAction,
        _module_id: Option<&str>,
    ) -> Result<(), String> {
        if action == ControlAction::Read { Ok(()) } else { Err("read-only host".into()) }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let [bootstrap, envelope, listen] = args.as_slice() else {
        return Err("usage: embed-bridge <bootstrap.json> <deploy-envelope.json> <listen-address>".into());
    };
    let config: AsyncWasmBootstrapConfig = serde_json::from_slice(&fs::read(bootstrap)?)?;
    let deployment = AsyncWasmDeployment::from_config(config)?;

    // Register before deploying: a module that declares `greeter@1` in `bridged_services`
    // reaches it; a module that does not declare it gets `not_found`.
    deployment
        .bridge_services
        .register("greeter", "1", Arc::new(Greeter))?;

    let input: DeployInput = serde_json::from_slice(&fs::read(envelope)?)?;
    let outcome = deployment
        .deploy(input.try_into()?)
        .map_err(|error| error.to_string())?;
    eprintln!("deployed {} revision {}", outcome.record.module_id, outcome.record.revision.0);

    let application = deployment.router_with_authorizer(false, Arc::new(ReadOnly));
    let listener = tokio::net::TcpListener::bind(listen.as_str()).await?;
    axum::serve(listener, application).await?;
    Ok(())
}
```

`AsyncWasmBootstrapConfig` is the same JSON as the `async-wasm` bootstrap on
[page 1](01-getting-started.md#start-an-async-wasm-host) (`execution_mode`, `identity` and
`config` are not used by this program).

A module that calls the service, built like `hello-module` on
[page 2](02-building-and-signing-modules.md#build-a-component):

```rust
wit_bindgen::generate!({ path: "wit", world: "module" });

use protrus::module::bridge;

struct Caller;

impl Guest for Caller {
    fn handle(request: Request) -> Result<Response, ModuleError> {
        let (status, body) = match bridge::call("greeter", "1", &request.body) {
            Ok(output) => (200, output),
            Err(failure) => (502, format!("{}: {}", failure.code, failure.message).into_bytes()),
        };
        Ok(Response { status, headers: vec![], body })
    }
}

export!(Caller);
```

Sign it as `greet-caller` with `POST /call` and, in the signing program's manifest,
`bridged_services: vec!["greeter@1".into()]`. Then:

```sh
embed-bridge/target/release/embed-bridge embed.json greet-caller-1.json 127.0.0.1:60372
```

```text
deployed greet-caller revision 1
```

```sh
curl -s -X POST http://127.0.0.1:60372/call -d 'bridge'
curl -s -X POST http://127.0.0.1:60372/call
curl -s http://127.0.0.1:60372/platform/modules | jq -c '.[0] | {needsSharedBeans, bridgedInterfaces}'
curl -s -o /dev/null -w '%{http_code}\n' -X POST http://127.0.0.1:60372/platform/modules \
  -H 'content-type: application/json' --data-binary @hello-1.json
```

```text
hello, bridge
bad_input: empty name
{"needsSharedBeans":true,"bridgedInterfaces":["greeter@1"]}
403
```

Notes for embedders:

- The handler receives only `input`. To dispatch on the names yourself, implement
  `call_named(service, version, input)` too; the default forwards to `call`.
- This example skips what the `protrus-host` binary adds: the config registry, MCP, traces,
  shared libs and the bearer-token identity. Read
  [`crates/protrus-host/src/bin/protrus-host.rs`](../../crates/protrus-host/src/bin/protrus-host.rs)
  for the full composition of each topology, and add
  `deployment.bridge_services.register(...)` there.
- `router()` without an authorizer allows every change; always pass a `ControlAuthorizer` on
  anything reachable from outside.

[Design 07](../design/07-wasm-abi-and-capabilities.md) section 6 (in Korean) is the bridge ABI
and the registration contract.

Next: [debugging and observability](08-debugging-and-observability.md).
