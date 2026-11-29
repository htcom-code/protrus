# 3. Deploying and operating

The control plane lives under `/platform`, over REST and over MCP. Both reach the same services
and the same authorization. Module traffic is served at the module's own routes on the same
listener.

The examples continue from [page 2](02-building-and-signing-modules.md): an `async-wasm` host on
`127.0.0.1:8088` that trusts `release-1`, and the envelope `hello-1.json`. Every change needs the
bearer token:

```sh
cd /tmp/protrus-demo
TOKEN="Authorization: Bearer $(cat /tmp/protrus-demo/operator-token)"
```

## Install

```sh
curl -s -X POST http://127.0.0.1:8088/platform/modules -H 'content-type: application/json' \
  -H "$TOKEN" --data-binary @hello-1.json | jq .
```

```json
{
  "id": "hello",
  "version": "1",
  "trustTier": "TRUSTED",
  "desiredState": "ACTIVE",
  "controllerFqcn": null,
  "mode": "in-process",
  "needsSharedBeans": false,
  "bridgedInterfaces": [],
  "boundGeneration": 0,
  "kind": "NORMAL",
  "exports": [],
  "uses": [],
  "boundLibraryGenerations": [],
  "libraryGeneration": null,
  "scope": null,
  "runtimeId": "main",
  "observedState": "active",
  "artifactDigest": "sha256:938960abca8e65659759697e07f1daa69d112635c27bec2c7cf275b0ba479267",
  "dependencyGenerations": [],
  "stickyReason": null
}
```

The answer is `201 Created` with `Location: /platform/modules/hello`. The module now serves its
route:

```sh
curl -s -X POST http://127.0.0.1:8088/hello -d 'world'
```

```text
hello, world
```

A route matches on exact method and path; there are no path templates or prefixes. The query
string is ignored for matching and is not passed to the component. An unmatched request is
`404`. Sending the same envelope again is an idempotent replay and returns the same result.

## Module status fields

`GET /platform/modules`, `GET /platform/modules/{id}`, the deploy responses and the MCP module
tools all return this object.

| Field | Meaning |
| --- | --- |
| `id` | Module id |
| `version` | The **revision** number as a string, not the manifest's `version`. Use it for rollback |
| `desiredState` | `ACTIVE`, `PENDING_APPROVAL` or `INACTIVE` |
| `observedState` | `absent`, `preparing`, `active`, `draining` or `degraded` |
| `stickyReason` | Why the module is not on its latest wish, for example a failed restart or rebind. The previous revision keeps serving where it can |
| `mode` | Isolation mode it runs under: `in-process`, `worker` or `container` |
| `runtimeId` | `main` for in-process, the worker or container runtime id otherwise; `null` unless active |
| `artifactDigest` | Digest of the artifact this revision runs |
| `scope` | Database scope, or `null` |
| `kind`, `exports`, `libraryGeneration` | `LIBRARY` modules ([page 6](06-sharing-code.md#library-modules)) |
| `uses`, `boundLibraryGenerations` | Libraries this module links and their generations |
| `boundGeneration`, `dependencyGenerations` | Shared-lib store generation and the exact lib bytes bound (`shared-lib:<name>@<sha256>`) ([page 6](06-sharing-code.md#shared-libs)) |
| `needsSharedBeans`, `bridgedInterfaces` | Host services the module declares ([page 7](07-host-services.md)) |
| `trustTier`, `controllerFqcn` | Protean compatibility fields; always `TRUSTED` and `null` |

## Update

Sign a new revision. The program from page 2 takes the revision as an argument; this one adds a
second route:

```sh
sign-module/target/release/sign-module release-1.seed release-1 \
  hello-module/hello.component.wasm hello 1.1.0 2 "POST /hello" "POST /hello/v2" > hello-2.json
jq '.expected_revision = 1' hello-2.json > hello-2-guarded.json
curl -s -X PUT http://127.0.0.1:8088/platform/modules/hello -H 'content-type: application/json' \
  -H "$TOKEN" --data-binary @hello-2-guarded.json | jq '{id, version, observedState, artifactDigest}'
```

```json
{
  "id": "hello",
  "version": "2",
  "observedState": "active",
  "artifactDigest": "sha256:2bb91beeb7e91e728abc91c90cd040f5084bbd5732fa290c00b0b940b113eef4"
}
```

The new revision is prepared and verified while the old one serves, then the routes switch
atomically. If preparation fails, the old revision keeps serving. `PUT` needs the module to
exist (`404 MODULE_NOT_FOUND` otherwise) and the path id to match the body. `POST` to
`/platform/modules` with a new revision also updates an existing module; `PUT` is authorized as
an update rather than a deploy.

`expected_revision` guards against concurrent changes. Sent again under a new idempotency key
after the update above, it fails:

```json
{
  "type": "urn:protean:error:state-conflict",
  "title": "State conflict",
  "status": 409,
  "detail": "revision conflict: expected Some(Revision(1)), actual Some(Revision(2))",
  "code": "STATE_CONFLICT",
  "traceId": "dcb566a9-9e1f-4ca7-b6cf-1b1be7270178"
}
```

A module's isolation mode cannot change through an update; uninstall and install again.

## History and rollback

```sh
curl -s http://127.0.0.1:8088/platform/modules/hello/routes
curl -s http://127.0.0.1:8088/platform/modules/hello/versions | jq -c '.[] | {version, artifactDigest}'
```

```text
[{"methods":["POST"],"patterns":["/hello"]},{"methods":["POST"],"patterns":["/hello/v2"]}]
{"version":"2","artifactDigest":"sha256:2bb91beeb7e91e728abc91c90cd040f5084bbd5732fa290c00b0b940b113eef4"}
{"version":"1","artifactDigest":"sha256:938960abca8e65659759697e07f1daa69d112635c27bec2c7cf275b0ba479267"}
```

Roll back by revision. Rollback redeploys the stored artifact of that revision as a **new**
revision:

```sh
curl -s -X POST 'http://127.0.0.1:8088/platform/modules/hello/rollback?version=1' -H "$TOKEN" \
  | jq '{id, version, artifactDigest}'
curl -s http://127.0.0.1:8088/platform/modules/hello/routes
```

```text
{
  "id": "hello",
  "version": "3",
  "artifactDigest": "sha256:938960abca8e65659759697e07f1daa69d112635c27bec2c7cf275b0ba479267"
}
[{"methods":["POST"],"patterns":["/hello"]}]
```

## Approval

With `gate.approval.required` on (LIVE, default `false`), a new install is parked as
`PENDING_APPROVAL` and serves nothing until someone approves it. Updates of an already active
module are not parked.

```sh
curl -s -X PATCH http://127.0.0.1:8088/platform/config -H 'content-type: application/json' \
  -H "$TOKEN" -d '{"gate.approval.required": true}'
sign-module/target/release/sign-module release-1.seed release-1 \
  hello-module/hello.component.wasm greeter 1.0.0 1 "POST /greet" > greeter-1.json
curl -s -X POST http://127.0.0.1:8088/platform/modules -H 'content-type: application/json' \
  -H "$TOKEN" --data-binary @greeter-1.json | jq '{id, desiredState, observedState}'
curl -s -o /dev/null -w '%{http_code}\n' -X POST http://127.0.0.1:8088/greet -d x
curl -s -X POST 'http://127.0.0.1:8088/platform/modules/greeter/approve?approver=alice' \
  -H "$TOKEN" | jq '{id, desiredState, observedState}'
curl -s -X POST http://127.0.0.1:8088/greet -d 'alice'
```

```text
{"applied":true,"outcomes":[{"key":"gate.approval.required","tier":"LIVE","outcome":"APPLIED_LIVE","reason":null}]}
{
  "id": "greeter",
  "desiredState": "PENDING_APPROVAL",
  "observedState": "absent"
}
404
{
  "id": "greeter",
  "desiredState": "ACTIVE",
  "observedState": "active"
}
hello, alice
```

`approver` is required (`400` without it). `POST /platform/modules/{id}/reject?approver=...`
removes a pending module and answers `204`. A pending module is listed by
`GET /platform/modules/{id}` but not by `GET /platform/modules`, which lists installed modules
that are not pending.

## Uninstall

```sh
curl -s -o /dev/null -w '%{http_code}\n' -X DELETE http://127.0.0.1:8088/platform/modules/greeter -H "$TOKEN"
```

```text
204
```

The routes are removed first; on `worker` and `oci` hosts the worker module or container pair is
drained and stopped.

## Promotion gates

Every deploy and update runs through these checks, in order. A failure is `422 GATE_FAILED`
with the gate's name in `gate`, and the previous revision keeps serving. Approving a pending
install does not run the first three again: the deploy that parked it already passed them.

| Gate | Checks | Switch (LIVE) |
| --- | --- | --- |
| `signature` | Signer trusted, signature valid, manifest id, digest and scope equal the record | `gate.signature.required` (default `true`): when off, unsigned artifacts are accepted; signed ones are still verified |
| `tests` | Calls the component's `tests.run(name)` for each name in the manifest's `tests`, each in a fresh instance. While on, a module that bundles no tests is refused (`unit tests are required (tests must be bundled)`) | `gate.tests-enabled` (default `false`). `mcp.capture-test-output` appends what failing tests logged |
| `policy` | Every declared capability is in `allowed_capabilities`; none is declared twice | `gate.review-enabled` (default `true`) |
| `verification` | After preparation, before routing: the manifest's `verification` probes are sent to the candidate | none; runs when the manifest has a plan |

A verification plan uses Protean's JSON names:

```json
"verification": {
  "integration": [{"method": "GET", "path": "/hello", "expectedStatus": 200, "bodyContains": "hello"}],
  "loadPath": "/hello",
  "concurrency": 4,
  "requestsPerThread": 10,
  "maxAvgLatencyMs": 200,
  "maxHeapGrowthBytes": 50000000
}
```

`integration` probes default to `GET`. The load run (`loadPath` with `concurrency`) sends `GET`
requests and fails on non-2xx answers or when the average latency or the host's resident-memory
growth exceeds the limits.

## Patch and resource reload

`PATCH /platform/modules/{id}` and `POST /platform/modules/{id}/reload-resources` take a delta
plus the complete signed artifact the delta produces. The host has no signing key: it checks that
applying the delta to the stored base artifact gives exactly the signed candidate, then deploys
it as a new revision. Body fields:

| Field | Meaning |
| --- | --- |
| `idempotency_key`, `expected_revision`, `record`, `routes` | As in the deploy envelope |
| `base_digest` | Digest of the stored artifact the delta applies to |
| `add_or_replace` | Path to file bytes (byte arrays) |
| `remove` | Paths to delete |
| `version` | New manifest `version`, optional |
| `signed_artifact` | The signed result |

`reload-resources` accepts only paths under `resources/`.

## REST reference

All paths are under the fixed `/platform` namespace. Reads are open; every change needs the
host identity ([page 1](01-getting-started.md#the-bootstrap-file)).

| Method and path | Does | Answer |
| --- | --- | --- |
| `GET /platform/modules` | Installed modules (not pending) | `200` list of module status |
| `POST /platform/modules` | Install or update from a deploy envelope | `201` status, `Location` header |
| `POST /platform/modules/from-manifest` | The same envelope as YAML | `201` status |
| `GET /platform/modules/{id}` | One module, pending included | `200` status, `404 MODULE_NOT_FOUND` |
| `PUT /platform/modules/{id}` | Update an existing module | `200` status |
| `PATCH /platform/modules/{id}` | Update from a signed delta | `200` status |
| `DELETE /platform/modules/{id}` | Uninstall | `204` |
| `GET /platform/modules/{id}/routes` | Installed routes | `200` `[{methods, patterns}]` |
| `GET /platform/modules/{id}/versions` | Revision history, newest first | `200` list of status |
| `POST /platform/modules/{id}/approve?approver=` | Promote a pending install | `200` status |
| `POST /platform/modules/{id}/reject?approver=` | Drop a pending install | `204` |
| `POST /platform/modules/{id}/rollback?version=` | Redeploy a stored revision as a new revision | `200` status |
| `POST /platform/modules/{id}/reload-resources` | Update `resources/` from a signed delta | `200` status |
| `GET /platform/runtimes` | `main` and every worker or container, with hosted module ids | `200` list |
| `GET`, `PATCH /platform/config`, `GET /platform/config/{key}` | Runtime config ([page 4](04-configuration.md)) | |
| `GET /platform/traces`, `/traces/metrics`, `/traces/stream` | Request traces ([page 8](08-debugging-and-observability.md)) | |
| `GET`, `POST /platform/shared-libs`, `GET`, `DELETE /platform/shared-libs/{name}` | Shared-lib store ([page 6](06-sharing-code.md#shared-libs)) | |
| `/platform/scopes...` | DB scopes, only when the host auto-provisions ([page 9](09-databases.md#worker-and-oci-auto-provisioned-scopes)) | |
| `POST`, `GET`, `DELETE /platform/mcp` | MCP Streamable HTTP, when `mcp.enabled` | |

With `admin.enabled: false` (restart), `/platform/modules`, `/config`, `/traces`, `/scopes` and
`/shared-libs` answer `404`; `/platform/runtimes` and MCP keep working.

Errors are RFC 9457 problems with a stable `code`:

| Status | `code` | Typical cause |
| --- | --- | --- |
| 400 | `INVALID_ARGUMENT` | Malformed envelope, invalid route, missing `approver`, unknown config key |
| 403 | `FORBIDDEN` | No or wrong bearer token |
| 404 | `MODULE_NOT_FOUND`, `SHARED_LIB_NOT_FOUND` | Unknown id |
| 409 | `STATE_CONFLICT` | Revision conflict, isolation-mode change, unsupported mode, library not active |
| 422 | `GATE_FAILED` | A promotion gate refused the artifact (`gate` names which) |
| 500 | `INTERNAL_ERROR` | Runtime or store failure; read `detail` |

## MCP

Enable with `"config": {"mcp.enabled": true}` (restart). The endpoint is `POST /platform/mcp`
(JSON-RPC, protocol `2025-11-25`), `GET` for the notification stream and `DELETE` to end a
session. Set `mcp.stdio: true` as well to serve MCP on the host's stdin and stdout; stdio
requests are treated as the local operator and may change things without a token.

```sh
curl -s -i http://127.0.0.1:8088/platform/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}'
```

```text
mcp-session-id: 3f6c2a9e-8d41-4b7a-9c35-0e2f7d1b6a84
{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{"listChanged":true},"resources":{"subscribe":true},"prompts":{},"logging":{},"completions":{}},"serverInfo":{"name":"protean","version":"0.1.0"}}}
```

Send `Mcp-Session-Id` on later requests if you want session features (notifications,
cancellation); plain `tools/call` requests work without it. The bearer token works exactly as on
REST.
A session belongs to the identity that initialized it: requests from any other identity (or
without a token, for a token-initialized session) get `404` as for an unknown session. Sessions
idle for 30 minutes are reclaimed; initialize again after a `404`.

`protean.deploy_module` and `protean.update_module` take the deploy envelope itself as
`arguments`:

```sh
sign-module/target/release/sign-module release-1.seed release-1 \
  hello-module/hello.component.wasm hello-mcp 1.0.0 1 "POST /hello-mcp" > hello-mcp-1.json
jq '{jsonrpc: "2.0", id: 2, method: "tools/call",
     params: {name: "protean.deploy_module", arguments: .}}' hello-mcp-1.json \
  | curl -s http://127.0.0.1:8088/platform/mcp -H 'content-type: application/json' \
      -H "$TOKEN" --data-binary @- \
  | jq '.result | {isError, text: .content[0].text, mode: .structuredContent.mode}'
```

```json
{
  "isError": false,
  "text": "Module hello-mcp deployed (ACTIVE)",
  "mode": "in-process"
}
```

A tool call refused by authorization is a tool error, not an HTTP error:

```text
{"isError":true,"text":"[PERMISSION_DENIED] authenticated host identity is required"}
```

The structured problem is in the result's `_meta["org.htcom.protean/problem"]`, with `code`,
`detail` and the `action` and `tool` that were denied.

| Tools | Arguments | Notes |
| --- | --- | --- |
| `protean.list_modules` | `query`, `mode`, `trustTier`, `limit`, `cursor` (all optional) | Read |
| `protean.get_module`, `protean.module_versions` | `id` | Read |
| `protean.list_runtimes` | `mode`, `scope` (optional) | Read |
| `protean.deploy_module`, `protean.update_module` | the deploy envelope | |
| `protean.patch_module`, `protean.reload_module_resources` | `id` plus the patch body | |
| `protean.rollback_module` | `id`, `version` (the revision, as a string) | |
| `protean.uninstall_module` | `id` | |
| `protean.approve_module`, `protean.reject_module` | `id`, `approver` | |
| `protean.query_traces`, `protean.module_metrics` | see [page 8](08-debugging-and-observability.md) | Read |
| `config.list`, `config.get`, `config.set` | `key`; `changes` for `config.set` | `config.set` is a change |
| `protean.deploy_shared_lib`, `list_shared_libs`, `get_shared_lib`, `remove_shared_lib` | see [page 6](06-sharing-code.md#shared-libs) | |
| `protean.scope_list`, `scope_get`, `scope_create`, `scope_open`, `scope_close`, `scope_detach`, `scope_destroy` | `name`; `confirm` for destroy | Listed always; answer `STATE_CONFLICT` without auto-provisioning |
| `debug.*` | see [page 8](08-debugging-and-observability.md#mcp-debug-tools) | Need `mcp.debug.enabled` |

The scenario files in [`examples/scenarios`](../../examples/scenarios) are complete, tested
sequences of MCP calls and HTTP requests against each topology; each `"deploy"` step stands for
a `deploy_module` call whose arguments are a signed envelope like the one above.

Other MCP features:

- Resources `protean://modules`, `protean://modules/{id}/versions`,
  `protean://modules/{id}/routes` and `protean://traces`; subscribers get
  `notifications/resources/updated` when a module changes.
- A `tools/call` with `_meta.progressToken` is answered as a server-sent event stream of
  `notifications/progress` (deploy stages `gates (signature/capability)`, `prepare`,
  `verification`, `active (ACTIVE)`) ending with the result. `notifications/cancelled` stops a
  deploy at the next stage while the previous revision keeps serving.
- List methods return at most 100 entries plus `nextCursor`.
- `mcp.strict-schema` (LIVE) validates tool arguments and results against their schemas.
- `mcp.session.enabled: false` (restart) turns sessions off.
- Setting `mcp.authorization.resource` serves OAuth protected-resource metadata at
  `/.well-known/oauth-protected-resource`.

Design 17 ([`docs/design/17-mcp-session-and-extension-contract.md`](../design/17-mcp-session-and-extension-contract.md),
in Korean) is the full MCP contract.

Next: [configuration](04-configuration.md).
