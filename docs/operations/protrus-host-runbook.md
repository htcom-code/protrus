# Protrus Docker OCI host runbook

`protrus-host` is the production composition for signed OCI worker/gateway
pairs. It preserves the existing `/platform` control-plane paths; its JSON
bootstrap file is a host-private deployment input, not a Java configuration
property or a new public API.

## Module store

Module records live under `state_root` (or `module-store.dir`) by default. To keep them in a
database, as Protean's `module-store.backend=jdbc` does, set `"module_store_url"` in the bootstrap
(`sqlite:///srv/protrus/modules.db?mode=rwc`, `postgres://user:pass@db/protrus` or
`mysql://user:pass@db/protrus`) and `"config": {"module-store.backend": "jdbc"}`. The host creates
the `module` and `module_version` tables if they are missing and checks the column types at
startup. A MySQL account must use `mysql_native_password` unless the connection uses TLS. Scope
records stay under `state_root/scopes` either way (design 03 §5).

## Prepare host-owned inputs

1. Publish the signed worker component artifact to the filesystem repository
   under `state_root`.
2. Publish the signed `gateway-profile` artifact to the same repository. Its
   `gateway-image.digest` must exactly match `gateway_image_digest`.
3. Pull the pinned worker and gateway images by their configured `sha256:`
   digests. Create the configured internal Docker network before startup.
4. Create the control-secret file outside the artifact tree. It is read by the
   host and mounted read-only into workers; never put its bytes in JSON,
   command arguments, or environment variables.

Example ownership and permissions (adapt the service account):

```sh
install -d -m 0750 -o protrus -g protrus /etc/protrus /run/protrus/control
install -m 0600 -o protrus -g protrus /secure/input/control-secret /etc/protrus/control-secret
```

Copy [`../examples/protrus-host-bootstrap.json`](../examples/protrus-host-bootstrap.json)
to an absolute host-owned path. Replace every placeholder digest and signing
key. The `state_root`, `artifact_root`, control paths, capability policy, and
Docker network must be reviewed together; artifact manifests do not choose
any of them.

## Start and verify

```sh
cargo run -p protrus-host --bin protrus-host -- \
  /etc/protrus/bootstrap.json 127.0.0.1:8088
curl --fail http://127.0.0.1:8088/platform/modules
```

Once the listener is bound, the host writes a `protrus_host_listening` event
with the bound `address` to stderr (stdout stays free for MCP stdio). With
port `0` the operating system picks the port, and this event is how to find
it.

Deploy only through the established signed `/platform/modules` workflow.
After an active deployment, confirm that Docker shows a worker and its
associated gateway pair, while only the gateway has a host-loopback published
port. Send public module traffic through the host listener, never directly to
the worker control socket or Docker worker container.

## Replace, drain, and rollback

Use the normal `/platform` replace/rollback operations. The host adapter
fences the prior pair before it is drained; a failed replacement restores the
watcher fence. A successful replacement removes the old watcher and registers
the new pair. Uninstall similarly fences, drains, cleans both containers, and
removes its watcher.

To roll a gateway release back, deploy a bootstrap JSON whose gateway image
digest and signed profile artifact digest are the prior matching pair, then
restart the host. Do not combine a new image digest with an old profile
artifact. Existing workers remain pinned to their launch configuration;
redeploy modules to create pairs under the new profile.

## Runtime config

Settings that have a Protean config key are set by that key, not by a
bootstrap field. Put initial values in the bootstrap `config` map, using
Protean's key names with or without the `protean.` prefix:

```json
"config": {"gate.approval.required": true, "mcp.enabled": true}
```

An unknown key, a JVM-only key (such as `worker.jvm-args`), or a value of the
wrong type stops startup. The removed fields `gate_approval_required`,
`mcp_enabled`, `mcp_stdio`, and `container_auto_restart` also stop startup with
the key that replaces them.

At runtime, `GET /platform/config` lists every key with its value, tier, and
`liveApplicable`; `PATCH /platform/config` (and the MCP `config.set` tool)
changes LIVE keys immediately. A key whose `liveApplicable` is `false` answers
`REQUIRES_RESTART`: change it in the bootstrap map and restart. Every applied
change is written to stderr as a `protrus_config_changed` event with the actor
(`rest` or `mcp:<principal>`) and the changed keys.

## Approval gate

`gate.approval.required` (LIVE, default `false`) matches Protean's
`protean.gate.approval.required`. When it is on, every install is stored as
`pending_approval` and is not served until `POST
/platform/modules/{id}/approve?approver=` promotes it; reject removes it. The
host decides this, not the deploy request. Updates of an already active module
are not parked, as in Protean.

## MCP

MCP is off by default in every `execution_mode`, as Protean's
`protean.mcp.enabled` is. Set `mcp.enabled: true` in the `config` map to mount
`POST /platform/mcp`; add `mcp.stdio: true` to also serve MCP on stdio (ignored
unless `mcp.enabled` is on, as in Protean). Both need a restart. Tool names and
argument names are Protean's: the module tools `protean.list_modules`,
`get_module`, `module_versions`, `deploy_module`, `update_module`,
`patch_module`, `reload_module_resources`, `rollback_module`,
`uninstall_module`, `approve_module`, `reject_module` (a module is named by
`id`), the trace tools `protean.query_traces` and `protean.module_metrics`,
`config.list`, `config.get`, `config.set`, and the scope tools
`protean.scope_list`, `scope_get`, `scope_create`, `scope_open`,
`scope_close`, `scope_detach`, `scope_destroy` (a scope is named by `name`).
`deploy_module` and `update_module` take the same signed artifact envelope as
`POST /platform/modules`; `patch_module` and `reload_module_resources` take
`id` plus the `PATCH /platform/modules/{id}` body, signed candidate included;
`rollback_module`'s `version` is the revision number that `get_module` reports
as `version`. The trace tools and the `protean://traces` resource (newest 50
traces) read the same ring and metrics as `/platform/traces*`, so the
`trace.*` keys govern both. `list_runtimes` and `GET /platform/runtimes` list
`main` plus each worker or container with its scope, `LIVE`/`RETIRING` state,
start time, and hosted module ids (design 24 §Runtime admin surface).
`get_module_source` has no Wasm equivalent and returns `UNKNOWN_TOOL`.

Every list method (`tools/list`, `resources/list`, `resources/templates/list`,
`prompts/list`) returns at most 100 entries and a `nextCursor` to pass back as
`cursor`. `logging/setLevel`, `completion/complete` (module ids for the
`protean://modules/{id}/...` templates), and `resources/subscribe` and
`unsubscribe` behave as in Protean (design 17 §4.6). The log threshold and the
subscriptions are server-wide, not per session. When a module is deployed,
approved, rejected, rolled back, rebound, or uninstalled, subscribers of
`protean://modules` and `protean://modules/{id}/versions` get
`notifications/resources/updated`. `initialize` advertises
`tools.listChanged`: an embedder that registers or removes a tool at runtime
(`McpSessionStore::register_tool`) sends `notifications/tools/list_changed`.

A `tools/call` that carries `_meta.progressToken` is answered as an SSE stream
of `notifications/progress` that ends with the response; the deploy tools
report the stages `gates (signature/capability)`, `prepare`, `verification`,
and `active (ACTIVE)`. `notifications/cancelled` stops a call at the next of
those checkpoints while the previous revision still serves. Set
`mcp.strict-schema: true` (a live key) to validate tool arguments and results
against their JSON schemas. Setting `mcp.authorization.resource` serves OAuth
protected resource metadata at `/.well-known/oauth-protected-resource`, with
the live `mcp.authorization.authorization-servers`, `scopes-supported`, and
`bearer-methods-supported` (default `["header"]`) lists.

The debug tools (`debug.list_sessions`, `debug.launch`, `debug.set_breakpoint`,
`debug.continue`, `debug.step`, `debug.await_stop`, `debug.frames`,
`debug.get_variables`, `debug.terminate`, `debug.traps`) are always listed and
refuse with `DEBUG_DISABLED` unless `mcp.debug.enabled: true` is in the bootstrap
`config` map (it needs a restart). Guest traps are recorded on every execution
mode (workers and containers report them to the host proxy): the last trap of a
module (`id`) with its Wasm frames, the next one (`timeoutMs`, default 10000), or
the most recent across modules. Frames carry source file names and lines when the
module was built with DWARF. Interactive sessions (breakpoints, stepping, frames,
variables) open where the module runs: in the host for in-process modules, in the
module's worker or container otherwise. Evaluation and redefinition have no Wasm
counterpart (design 17 §5).

The shared-lib tools (`protean.deploy_shared_lib`, `list_shared_libs`,
`get_shared_lib`, `remove_shared_lib`) and `/platform/shared-libs` manage the
live shared-lib store on every topology (design 17 §4.4). Upload a bundle as
multipart (`name`, `version`, one `file` part per lib, optional `signerKeyId`
and `signature`) or one lib over MCP as `bytesBase64`. Each change publishes
the next generation id. Libs are kept under `module.shared-lib-store-dir`,
or `<state_root>/shared-libs` when that key is empty, and are restored at
startup. With `gate.signature.shared-lib-required: true` (a live key) every
lib needs a Base64 Ed25519 signature over its bytes from a key in
`trusted_signers_hex`.

A module links a stored lib by naming it in its signed manifest,
`"dependencies": [{"name": "math"}]`. The lib is a Wasm component; each
interface it exports satisfies the module's import of the same name. At deploy
the host binds the name to the lib's current bytes and records them in the
module's `dependencyGenerations` as `shared-lib:<name>@<sha256>`. A lib that is
not stored, does not compile, or does not match what the module imports fails
the deploy while the previous revision keeps serving.

When a lib is replaced with different bytes or removed, and
`module.shared-lib.eager-invalidation` (a live key, default `true`) is on, every
active module that uses the lib is redeployed under a new revision against the
store as it is now. A module that fails keeps serving its previous revision,
with the reason in `/platform/modules` as `stickyReason`. Each outcome is
written to stderr as a `protrus_shared_lib_rebind` event. With the key off,
modules keep their bound bytes until they are redeployed. Bytes that no live
lib and no installed module uses are deleted after each change and at startup.
Every execution mode links libs. A `worker` or `oci` worker reads its libs at
startup from `<store>/blobs`, which an OCI container gets as a read-only mount
at the same path, and a lib change relaunches the module's worker under the
new revision.

The scope tools and `/platform/scopes` manage DB scopes when the host
auto-provisions: the bootstrap has `database_provisioning` and
`worker.db.auto-provision` is not `false` (unset follows the section; `true`
without the section fails to start). The admin connection is the
`worker.db.admin-url`, `admin-username` and `admin-password` keys, seeded
from the section's `database_url`, `admin_user` and `admin_password_file`;
rotate it with `config.set` and the next provision, detach or destroy uses
the new values (an empty password key falls back to the file). The REST
routes are mounted only then; the tools are always listed and answer
`STATE_CONFLICT` without it. Known scopes are the seed `worker.db.scopes`
(a live key, set in the bootstrap `config` map; empty means `default`) plus
any created through the API, recorded under `<state_root>/scopes/`. A
bootstrap that still has `database_provisioning.allowed_scopes` fails to
start; move the list to `"config": {"worker.db.scopes": [...]}`. A
module deploys only to a known ACTIVE scope: `close` stops new deploys,
`open` or `create` reactivates, `detach` undeploys the scope's modules and
disables its login (data kept). `destroy` drops the schema and role
irreversibly and needs both `worker.db.allow-destroy: true` (a live key) and
`confirm` equal to the scope name.

A host restarted while a scope is CLOSED still starts. Startup skips each
module it cannot redeploy, as Protean does, and logs a
`protrus_reconcile_skipped` event plus a `protrus_reconcile` summary
(`recovered`/`total`). Skipped modules stay DEGRADED with the reason in
`/platform/modules`; reopen the scope and restart to bring them back.

Every MCP tool call is authorized, as in Protean. The host binary lets reads
(`list_modules`, `get_module`, `module_versions`, the trace tools,
`config.list`, `config.get`, `scope_list`, `scope_get`) through as it does `GET /platform/*`, and
requires the configured identity (or local stdio) for every change, including
`/platform/scopes` changes. An
embedder that wants a different policy supplies its own `ControlAuthorizer`,
which receives the action and the target module id.

## Request traces

Every `execution_mode` serves Protean's trace surface: `GET /platform/traces`
(filters `limit`, `moduleId`, `errorsOnly`, `status`, `minLatencyMs`, `since`,
`beforeSeq`), `GET /platform/traces/metrics`, and the Console stream
`GET /platform/traces/stream`. Every other request, `/platform` included, is
recorded into an in-memory ring. Requests served by a module carry its id;
the rest are aggregated under `(platform)`.

All `trace.*` keys are live: `trace.enabled` (default `true`),
`trace.capacity` (default `200`; lowering it trims at once),
`trace.summary-window-ms` (default `60000`), and `trace.metrics.enabled`
(default `false`). `trace.metrics.latency-buckets` and
`trace.metrics.max-modules` apply to modules tracked after the change. Turning
metrics off stops aggregation but keeps the rows already collected. The ring
is not persisted; a restart starts it empty.

## Crash and telemetry response

`worker.container.auto-restart` (LIVE) defaults to `false`, matching Protean's
container policy. When enabled, the watcher requests stored signed-record reconciliation
once per crashed pair; it never launches an unverified replacement itself.

The process emits JSON stderr events named `protrus_pair_watch` for retiring,
suppressed, reconciled, already-observed, and failed polls, and
`protrus_pair_watch_registry_error` for registry faults. Forward stderr to the
host log collector and alert on `ReconcileTriggered`, `RestartSuppressed`, or
an error outcome. The in-process counters are deliberately private rather
than exposed as a `/platform` metric because pair crash identity is not a
stable public request metric.

If a pair crash does not reconcile, preserve the corresponding structured log,
inspect the signed artifact/profile availability in `state_root`, then verify
the configured image digests, signer key, internal network, and control
secret permissions before retrying the deployment.
