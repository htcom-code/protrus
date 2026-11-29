# 6. Sharing code between modules

Protrus has two ways for modules to share code. Both are WebAssembly components that export WIT
interfaces; a module that imports an interface of the same name gets it linked in.

| | Shared lib | LIBRARY module |
| --- | --- | --- |
| What it is | A named blob in the host's shared-lib store | A signed module with `module_kind: "LIBRARY"` |
| Uploaded through | `/platform/shared-libs`, MCP `protean.deploy_shared_lib` | The normal deploy (`POST /platform/modules`) |
| Signed | Optional (`gate.signature.shared-lib-required`) | Always, like any module |
| A module names it in | `dependencies: [{"name": "..."}]` | `uses: ["<module id>"]` |
| Versioned by | Store generation and the bytes' sha256 | The library's revision |
| Change propagates to dependents | Yes, by redeploying them | Yes, by redeploying them |

In both cases the dependent module's component imports the interface (for example
`acme:pricing/discount`) and the host links the provider's export into it. The provider may not
import host interfaces or use resources.

The example components are in
[`examples/artifacts/scenario-modules`](../../examples/artifacts/scenario-modules):
`acme-pricing` exports `acme:pricing/discount` (`world lib` in `wit/pricing.wit`), and
`price-only` is a module that imports it (`world consumer`). The scenarios
[`shared-lib-mcp.json`](../../examples/scenarios/shared-lib-mcp.json),
[`shared-module-mcp.json`](../../examples/scenarios/shared-module-mcp.json) and
[`shared-module-worker-mcp.json`](../../examples/scenarios/shared-module-worker-mcp.json) walk
through both mechanisms step by step.

## Shared libs

### Upload

`POST /platform/shared-libs` is multipart. Send one `file` part per lib with parallel `name` and
`version` fields, and optionally parallel `signerKeyId` and `signature` fields. The whole upload
is limited to 10 MiB and is stored as one new generation.

```sh
curl -s -X POST http://127.0.0.1:8088/platform/shared-libs -H "$TOKEN" \
  -F name=acme-pricing -F version=1.0.0 -F file=@acme-pricing.wasm | jq .
```

```json
{
  "generation": 1,
  "libs": [
    {
      "name": "acme-pricing",
      "version": "1.0.0",
      "sha256": "9c178a3f0b2a004cebe562bab2510a786dfcb6ccdc7767d6ab8410dd5b71517a",
      "size": 20513,
      "signerKeyId": null,
      "signature": null
    }
  ]
}
```

| Route | Does |
| --- | --- |
| `GET /platform/shared-libs` | `{generation, libs}` |
| `GET /platform/shared-libs/{name}` | One lib's metadata, or `404 SHARED_LIB_NOT_FOUND` |
| `POST /platform/shared-libs` | Upload; `201` with the new view |
| `DELETE /platform/shared-libs/{name}` | Remove from future generations; `204` |

Over MCP, `protean.deploy_shared_lib` takes `name`, `version`, `bytesBase64` and optionally
`signerKeyId` and `signature`; `protean.list_shared_libs`, `protean.get_shared_lib` (`name`) and
`protean.remove_shared_lib` (`name`) mirror the routes.

Uploading the same name and version with different bytes is `409 STATE_CONFLICT`. Uploading
bytes the store already has publishes nothing new.

With `gate.signature.shared-lib-required` (LIVE, default `false`) on, every lib needs a Base64
Ed25519 signature over its bytes from a trusted key; an unsigned or bad one is
`422 GATE_FAILED` (`promotion gate shared-lib-signature failed: ...`).

The store lives in `module.shared-lib-store-dir` (restart), or `<state_root>/shared-libs` when
that key is empty, and is restored at startup.

### Link

A module declares the libs it links in its signed manifest, by name, in link order:

```rust
dependencies: vec![ManifestDependency { name: "acme-pricing".into() }],
```

(`protrus_artifact::ManifestDependency` in the signing program from
[page 2](02-building-and-signing-modules.md#sign-with-a-small-rust-program).) The signature
covers the names, not the bytes. At deploy time the host binds each name to the lib's current
bytes and records them in the module's `dependencyGenerations` as
`shared-lib:<name>@<sha256>`. A lib that is not stored, does not compile, or does not provide
what the module imports fails the deploy; the previous revision keeps serving.

### Change a lib

When a lib is replaced with different bytes or removed and
`module.shared-lib.eager-invalidation` (LIVE, default `true`) is on, every active module that
uses it is redeployed as a new revision against the store as it is now. A module that fails keeps
its previous revision and shows the reason in `stickyReason`. Each outcome is logged as a
`protrus_shared_lib_rebind` event. With the key off, modules keep their bound bytes until they are
redeployed. Bytes that no lib and no installed module uses are deleted after each change.

All three topologies link shared libs. Workers read them from `<store>/blobs`, which an OCI
container gets as a read-only mount at the same path.

## LIBRARY modules

A LIBRARY is a module that serves no routes and lends WIT interfaces to other modules.

Sign the library with these manifest fields and no routes (`routes` empty in both the manifest
and the envelope):

```rust
module_kind: Some("LIBRARY".into()),
exports: vec!["acme:pricing/discount".into()],
isolation_mode: Some("in-process".into()),
```

and the consumer with:

```rust
uses: vec!["pricing-lib".into()],
```

Rules:

- **Deploy the library first.** A consumer whose `uses` names a module that is not an active
  LIBRARY is refused: `module uses library 'L', which is not an active library module (deploy it first)`.
- **Libraries run in-process.** A LIBRARY is published from the host process. On `worker` and
  `oci` hosts, whose default mode is not `in-process`, pin `isolation_mode: "in-process"` or the
  deploy fails with `LIBRARY modules run on in-process isolation (design 01 §6); module '...' is routed to worker (pin isolation_mode: in-process)`.
  Consumers may run in any mode; a worker or container consumer gets the library's component
  read-only and links it before any shared libs.
- **No routes.** A LIBRARY with routes is refused (`a LIBRARY module serves no routes`).
- **No ambiguity.** Two libraries used together may not export the same interface, and `uses`
  must not form a cycle.
- `module_kind` is `NORMAL` (the default) or `LIBRARY`; anything else is refused.

Status fields: the library reports `kind: "LIBRARY"`, its `exports`, and `libraryGeneration`
(its revision). A consumer reports `uses` and `boundLibraryGenerations`. From
[`shared-module-worker-mcp.json`](../../examples/scenarios/shared-module-worker-mcp.json), a
consumer on a worker host:

```json
{ "id": "shop", "mode": "worker", "uses": ["pricing-lib"], "boundLibraryGenerations": [1] }
```

Updating the library publishes a new generation and redeploys its active consumers as new
revisions; a consumer that fails keeps its previous revision and becomes sticky. At startup the
host brings libraries up before their consumers. Uninstalling a library does not check for
consumers, as in Protean.

[Design 01](../design/01-runtime-architecture.md) section 6.1 (in Korean) has the full LIBRARY
contract and how it differs from Protean.

Next: [host services](07-host-services.md).
