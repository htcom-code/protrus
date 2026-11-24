# 2. Building and signing a module

A Protrus module is a WebAssembly component, wrapped with a manifest into an artifact that is
signed with Ed25519. The host runs only artifacts whose signature verifies against a key it
trusts. This page builds a component, signs it, and teaches the host to trust the key.

## The component world

The world is defined in [`poc/module-component/wit/module.wit`](../../poc/module-component/wit/module.wit)
(package `protrus:module@0.1.0`):

```wit
world module {
  import config;
  import observe;
  import control;
  import bridge;
  import db;
  use types.{request, response, module-error};
  export handle: func(request: request) -> result<response, module-error>;
}

world tested-module {
  include module;
  export tests;
}
```

| Item | What the module gets |
| --- | --- |
| `handle(request)` | Called once per HTTP request routed to the module. `request` has `method`, `path`, `headers` and `body`. There is **no query string**: send inputs in the body or headers. `path` is the full request path, so one component can serve several routes. |
| `module-error` | `bad-request`, `forbidden`, `internal`, `timeout`; returned instead of a response |
| `config.get(key)` | Always `none` in the current host: no per-module configuration source is wired yet |
| `observe.log` / `observe.event` | Accepted; output is not exported while serving requests. Logs written during unit tests are captured when `mcp.capture-test-output` is on |
| `control.cancelled()` | `true` once the host has cancelled the request (deadline, shutdown) |
| `bridge.call(service, version, input)` | A host service the embedding application registered; see [page 7](07-host-services.md) |
| `db.begin(scope)` | A request-bound transaction; see [page 9](09-databases.md) |
| `tests.run(name)` | Only in `tested-module`: the unit tests the promotion gate runs ([page 3](03-deploying-and-operating.md#promotion-gates)) |

Imports a component does not use do not appear in the built component. Request and response
bodies are limited to 1 MiB each. Component ABI version 1 is this world; version 2 adds HTTP
streaming imports (WIT in `poc/module-component/wit-v02`) and requires the signed `stream`
capability.

## Build a component

A minimal module crate, outside the repository workspace:

```text
hello-module/
  Cargo.toml
  wit/module.wit      # copied from $PROTRUS_REPO/poc/module-component/wit/module.wit
  src/lib.rs
```

`Cargo.toml`:

```toml
[package]
name = "hello-module"
version = "0.1.0"
edition = "2024"
publish = false

[lib]
crate-type = ["cdylib"]

[dependencies]
wit-bindgen = "0.41"

[workspace]
```

`src/lib.rs`:

```rust
wit_bindgen::generate!({ path: "wit", world: "module" });

use protrus::module::observe;

struct Hello;

impl Guest for Hello {
    fn handle(request: Request) -> Result<Response, ModuleError> {
        observe::log(observe::Level::Info, &format!("{} {}", request.method, request.path));
        let name = String::from_utf8(request.body)
            .map_err(|_| ModuleError::BadRequest("body is not UTF-8".into()))?;
        Ok(Response {
            status: 200,
            headers: vec![("content-type".into(), "text/plain".into())],
            body: format!("hello, {}", name.trim()).into_bytes(),
        })
    }
}

export!(Hello);
```

Build the core module, then wrap it as a component:

```sh
cd /tmp/protrus-demo
mkdir -p hello-module/src hello-module/wit
cp "$PROTRUS_REPO/poc/module-component/wit/module.wit" hello-module/wit/
# write hello-module/Cargo.toml and hello-module/src/lib.rs as above
cd hello-module
cargo build --release --target wasm32-unknown-unknown
wasm-tools component new target/wasm32-unknown-unknown/release/hello_module.wasm \
  -o hello.component.wasm
wasm-tools component wit hello.component.wasm | head -8
```

```text
package root:component;

world root {
  import protrus:module/types@0.1.0;
  import protrus:module/observe@0.1.0;
  use protrus:module/types@0.1.0.{request, response, module-error};

  export handle: func(request: request) -> result<response, module-error>;
```

Build for `wasm32-unknown-unknown`, not a WASI target: the host links only the
`protrus:module` imports (plus shared libs and libraries), so a component that imports WASI
interfaces fails with `component linker validation failed`. A component must also export
`handle`.

More examples live in
[`examples/artifacts/scenario-modules`](../../examples/artifacts/scenario-modules): one crate
with a Cargo feature per module (`wk-calc`, `ip-echo`, a module with bundled tests
`wk-gatefail`, the shared-lib components `acme-pricing*`, and the consumer `price-only`).
Its [`build.sh`](../../examples/artifacts/scenario-modules/build.sh) runs the same two steps per
feature and writes `target/<name>.wasm`.

## The signed artifact

`protrus-artifact` ([`crates/protrus-artifact/src/lib.rs`](../../crates/protrus-artifact/src/lib.rs))
defines the artifact:

- `ArtifactBundle { manifest: ManifestV1, files }`. `files` maps relative paths to bytes; the
  component must be at `component.wasm`. Other paths (for example `resources/...`) are allowed.
- `SignedArtifact { bundle, signer_key_id, signature }`. The signature is Ed25519 over the
  bundle's canonical bytes (the manifest as key-sorted JSON, then each file framed by length).
  The artifact digest, `sha256:<hex>`, is the SHA-256 of the same bytes.

`ManifestV1` fields. Everything in the manifest is covered by the signature; fields marked
"omitted when empty" are left out of the canonical bytes when unset, so older digests stay valid.

| Field | Type | Meaning |
| --- | --- | --- |
| `api_version`, `kind` | string | Free-form labels for a module (`"protrus/v1"`, `"module"` in the examples). A gateway profile uses `kind: "gateway-profile"` ([page 5](05-isolation-and-workers.md#oci-host-requirements)) |
| `id` | string | Module id: 1 to 63 of `a-z`, `0-9`, `-`, not starting or ending with `-` |
| `version` | string | Your display version. The host's own `version` in module status is the revision number, not this |
| `component_abi_version` | integer | `1` (default, omitted) or `2` (streaming, needs the `stream` capability) |
| `scope` | string, optional | Database scope; see [page 9](09-databases.md). Must equal the deploy record's `scope` |
| `routes` | list of `{method, path}` | The routes the author intends; see the note on routes below |
| `capabilities` | list of strings | Capabilities the module asks for, for example `db`, `stream`. Each must be in the host's `allowed_capabilities` while `gate.review-enabled` is on; no duplicates |
| `dependencies` | list of `{name}` | Shared libs to link, by store name, in link order ([page 6](06-sharing-code.md#shared-libs)) |
| `verification` | object, optional | Probes run against the candidate before it is routed ([page 3](03-deploying-and-operating.md#promotion-gates)) |
| `tests` | list of strings | Unit test names run through the `tests` export ([page 3](03-deploying-and-operating.md#promotion-gates)) |
| `module_kind` | `"NORMAL"` or `"LIBRARY"`, optional | `LIBRARY` lends interfaces to other modules ([page 6](06-sharing-code.md#library-modules)) |
| `exports` | list of strings | WIT interfaces a LIBRARY lends, for example `acme:pricing/discount` |
| `uses` | list of strings | LIBRARY module ids this module links |
| `isolation_mode` | `"in-process"`, `"worker"` or `"container"`, optional | Where the module runs; absent follows the host's `isolation.mode` ([page 5](05-isolation-and-workers.md)) |
| `bridged_services` | list of `"service@version"` | Host services the module calls ([page 7](07-host-services.md)) |

## Create a signing key

There is no signing CLI. Any Ed25519 key works; with OpenSSL:

```sh
cd /tmp/protrus-demo
openssl genpkey -algorithm ed25519 -out release-1.pem
openssl pkey -in release-1.pem -outform DER | tail -c 32 > release-1.seed
openssl pkey -in release-1.pem -pubout -outform DER | tail -c 32 | xxd -p -c 64
openssl pkey -in release-1.pem -pubout -outform DER | base64
```

```text
32c23ac2deec6481edc2efcea35ce3f2fdb99632f4fb3568325e646b1a0d2aa8
MCowBQYDK2VwAyEAMsI6wt7sZIHtwu/Oo1zj8v25ljL0+zVoMl5kaxoNKqg=
```

- `release-1.seed` is the raw 32-byte private key. Keep it, and the PEM, secret.
- The hex line is the public key in the form `trusted_signers_hex` takes.
- The Base64 line is the public key as X.509 `SubjectPublicKeyInfo`, the form the
  `gate.signature.keys` config key takes.

## Sign with a small Rust program

The program below builds the bundle, signs it with `SignedArtifact::sign`, and prints the deploy
envelope that `POST /platform/modules` and the MCP tool `protean.deploy_module` accept. It was
compiled and used as shown; the only line you change is the repository path in `Cargo.toml`.

`sign-module/Cargo.toml`:

```toml
[package]
name = "sign-module"
version = "0.1.0"
edition = "2024"
publish = false

[dependencies]
protrus-artifact = { path = "/path/to/protrus/crates/protrus-artifact" }
protrus-core = { path = "/path/to/protrus/crates/protrus-core" }
ed25519-dalek = "3.0.0"
serde_json = "1"

[workspace]
```

`sign-module/src/main.rs`:

```rust
//! Signs a component as a Protrus module and prints the deploy envelope that
//! `POST /platform/modules` and the MCP tool `protean.deploy_module` accept.
//!
//! usage: sign-module <seed-file> <key-id> <component.wasm> <module-id> <version> <revision> <METHOD /path>...
use ed25519_dalek::SigningKey;
use protrus_artifact::{ArtifactBundle, ManifestV1, Route, SignedArtifact};
use protrus_core::{DesiredState, ModuleId, ModuleRecord, ObservedState, Revision};
use serde_json::json;
use std::{collections::BTreeMap, env, fs};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let [seed_file, key_id, component, module_id, version, revision, routes @ ..] = args.as_slice()
    else {
        return Err("usage: sign-module <seed-file> <key-id> <component.wasm> <module-id> <version> <revision> <METHOD /path>...".into());
    };

    // A 32-byte Ed25519 seed. Keep it secret; the host only needs the public key.
    let seed: [u8; 32] = fs::read(seed_file)?
        .try_into()
        .map_err(|_| "the seed file must hold exactly 32 bytes")?;
    let key = SigningKey::from_bytes(&seed);
    let public_hex: String = key.verifying_key().to_bytes().iter().map(|b| format!("{b:02x}")).collect();
    eprintln!("trusted_signers_hex entry: \"{key_id}\": \"{public_hex}\"");

    let module_id = ModuleId::parse(module_id.as_str())?;
    let routes: Vec<Route> = routes
        .iter()
        .map(|route| {
            let (method, path) = route.split_once(' ').ok_or("a route is \"METHOD /path\"")?;
            Ok(Route { method: method.into(), path: path.into() })
        })
        .collect::<Result<_, &str>>()?;

    let manifest = ManifestV1 {
        api_version: "protrus/v1".into(),
        kind: "module".into(),
        id: module_id.clone(),
        version: version.clone(),
        component_abi_version: 1,
        scope: None,
        routes: routes.clone(),
        capabilities: vec![],
        dependencies: vec![],
        verification: None,
        tests: vec![],
        module_kind: None,
        exports: vec![],
        uses: vec![],
        isolation_mode: None,
        bridged_services: vec![],
    };
    let bundle = ArtifactBundle {
        manifest,
        files: BTreeMap::from([("component.wasm".to_owned(), fs::read(component)?)]),
    };
    let signed = SignedArtifact::sign(bundle, key_id.as_str(), &key)?;

    // The record names the exact artifact; the server checks id, digest and scope against it.
    let record = ModuleRecord {
        module_id: module_id.clone(),
        revision: Revision(revision.parse()?),
        scope: None,
        artifact_digest: signed.bundle.digest()?.0,
        dependency_generations: vec![],
        provided_generation: None,
        observed_binding: None,
        sticky_reason: None,
        routes: vec![],
        pending_cleanup: vec![],
        desired_state: DesiredState::Active,
        observed_state: ObservedState::Absent,
    };
    let envelope = json!({
        "idempotency_key": format!("{module_id}-{revision}"),
        "expected_revision": null,
        "record": record,
        "routes": routes,
        "signed_artifact": signed,
    });
    println!("{}", serde_json::to_string(&envelope)?);
    Ok(())
}
```

Build it and sign the component as module `hello`, revision 1, serving `POST /hello`:

```sh
cd /tmp/protrus-demo
cargo build --release --manifest-path sign-module/Cargo.toml
sign-module/target/release/sign-module release-1.seed release-1 \
  hello-module/hello.component.wasm hello 1.0.0 1 "POST /hello" > hello-1.json
```

```text
trusted_signers_hex entry: "release-1": "32c23ac2deec6481edc2efcea35ce3f2fdb99632f4fb3568325e646b1a0d2aa8"
```

To set more manifest fields (`capabilities`, `scope`, `isolation_mode`, `bridged_services`,
`module_kind`, ...), edit the `ManifestV1` literal. A `scope` must be set on both the manifest
and the record.

## The deploy envelope

`hello-1.json`, with the signed bundle shown as its manifest only:

```sh
jq '{idempotency_key, expected_revision, record, routes,
     signer: .signed_artifact.signer_key_id, manifest: .signed_artifact.bundle.manifest}' hello-1.json
```

```json
{
  "idempotency_key": "hello-1",
  "expected_revision": null,
  "record": {
    "module_id": "hello",
    "revision": 1,
    "artifact_digest": "sha256:938960abca8e65659759697e07f1daa69d112635c27bec2c7cf275b0ba479267",
    "dependency_generations": [],
    "provided_generation": null,
    "observed_binding": null,
    "sticky_reason": null,
    "routes": [],
    "pending_cleanup": [],
    "desired_state": "active",
    "observed_state": "absent"
  },
  "routes": [{ "method": "POST", "path": "/hello" }],
  "signer": "release-1",
  "manifest": {
    "api_version": "protrus/v1",
    "kind": "module",
    "id": "hello",
    "version": "1.0.0",
    "routes": [{ "method": "POST", "path": "/hello" }],
    "capabilities": []
  }
}
```

| Envelope field | Meaning |
| --- | --- |
| `idempotency_key` | Replaying the same key with the same record and routes returns the earlier result; the same key with different content is a conflict |
| `expected_revision` | `null`, or the revision the module must currently have (optimistic concurrency); a mismatch is `409 STATE_CONFLICT` |
| `record.module_id`, `record.revision`, `record.artifact_digest`, `record.scope` | Must match the signed artifact's id, digest and scope. Each deploy of a module uses a new revision; a revision cannot be rebound to another artifact |
| `record.*` (other fields) | Server-owned; the host overwrites them. Send them as shown |
| `routes` | The routes the host installs: exact `METHOD /path` matches. They must be exactly the manifest's signed `routes` (same set); paths must start with `/`, must not contain `//`, and must not be under `/platform` |
| `signed_artifact` | The `SignedArtifact`. In JSON its `signature` and file contents are arrays of byte values |

The envelope fields outside `signed_artifact` are not signed, so you can change
`idempotency_key` or `expected_revision` without re-signing. Routes are signed: the host refuses
an envelope whose `routes` differ from the manifest's (`deployment routes must match the signed
manifest routes`), so generate both from the same source, as the program above does.

## Trust the key on the host

Add the public key to the bootstrap and restart the host:

```json
"trusted_signers_hex": {
  "release-1": "32c23ac2deec6481edc2efcea35ce3f2fdb99632f4fb3568325e646b1a0d2aa8"
}
```

The key id is what the artifact's `signer_key_id` names. A signer the host does not know is
refused at the signature gate:

```text
{"type":"urn:protean:error:gate-failed","title":"Promotion gate failed","status":422,"detail":"promotion gate signature failed: untrusted signer release-1","code":"GATE_FAILED","gate":"signature",...}
```

Keys can also be added without a restart through the LIVE config key `gate.signature.keys`,
which takes key id to Base64 X.509 public key:

```sh
curl -s -X PATCH http://127.0.0.1:8088/platform/config -H 'content-type: application/json' \
  -H "Authorization: Bearer $(cat /tmp/protrus-demo/operator-token)" \
  -d "{\"gate.signature.keys\": {\"release-1\": \"$(openssl pkey -in release-1.pem -pubout -outform DER | base64)\"}}"
```

```text
{"applied":true,"outcomes":[{"key":"gate.signature.keys","tier":"LIVE","outcome":"APPLIED_LIVE","reason":null}]}
```

A key set this way lasts until the host stops. Stored modules are re-verified at every start,
and a module whose signer is no longer trusted stays `degraded` with
`stickyReason: "gate signature rejected deployment: untrusted signer ..."`. Put every key you
rely on in the bootstrap, either in `trusted_signers_hex` or as
`"config": {"gate.signature.keys": {...}}`.

`gate.signature.required` (LIVE, default `true`) can be turned off to accept unsigned artifacts:
an artifact whose `signer_key_id` and `signature` are both empty. An artifact that carries a
signature is always verified, whatever the switch says.

Next: [deploy and operate it](03-deploying-and-operating.md).
