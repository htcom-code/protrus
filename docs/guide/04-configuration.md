# 4. Configuration

Protrus has two layers of configuration:

- The **bootstrap file** ([page 1](01-getting-started.md#the-bootstrap-file)): paths, binaries,
  images, signer keys, identity, database admin settings. Read once at startup.
- The **runtime config registry**: Protean's `protean.*` keys, with the same names, types and
  defaults (two defaults differ, see below). Initial values come from the bootstrap `config` map;
  many keys can be changed at runtime over `/platform/config` or the MCP `config.*` tools.

The registry is implemented in
[`crates/protrus-config/src/lib.rs`](../../crates/protrus-config/src/lib.rs). The full table of
all 64 keys, with the decision behind each, is
[design 30](../design/30-runtime-config-registry.md) (in Korean).

## Tiers

Each key has a tier that says when a change takes effect:

| Tier | Takes effect | Change at runtime |
| --- | --- | --- |
| `LIVE` | Immediately | Yes |
| `FUTURE` | For instances created afterward (the next placement, the next container) | Yes |
| `RESTART_CONDITIONAL` | Decides which components the host builds at startup | No: set it in the bootstrap and restart |
| `RESTART_ARTIFACT` | Built into something made at startup | No: set it in the bootstrap and restart |

`liveApplicable` in each entry tells you whether a change applies on **this** host now. A
`LIVE` or `FUTURE` key is `false` when no consumer on this topology reads it, for example the
`worker.*` keys on an `async-wasm` host.

## Set initial values

Put keys in the bootstrap `config` map. The `protean.` prefix is optional.

```json
"config": {
  "mcp.enabled": true,
  "gate.approval.required": true,
  "trace.metrics.enabled": true
}
```

The host validates every key at startup: an unknown key, a value of the wrong type, or a
Protean key that has no Protrus equivalent (for example `worker.jvm-args`) stops startup with a
message naming the key.

## Read and change at runtime

```sh
curl -s http://127.0.0.1:8088/platform/config                 # every key
curl -s http://127.0.0.1:8088/platform/config/trace.capacity  # one key
```

Each entry is `{"key", "value", "tier", "liveApplicable"}`. Secret keys
(`worker.db.admin-password`) show `"***"` when set.

`PATCH /platform/config` takes an object of key to value, needs the host identity (`$TOKEN` as
set on [page 3](03-deploying-and-operating.md)), and applies the batch atomically: if any key
is unknown or invalid, nothing is applied.

```sh
curl -s -X PATCH http://127.0.0.1:8088/platform/config -H 'content-type: application/json' \
  -H "$TOKEN" -d '{"trace.capacity": 1000, "mcp.debug.enabled": true}' | jq .
```

```json
{
  "applied": true,
  "outcomes": [
    { "key": "trace.capacity", "tier": "LIVE", "outcome": "APPLIED_LIVE", "reason": null },
    { "key": "mcp.debug.enabled", "tier": "RESTART_CONDITIONAL", "outcome": "REQUIRES_RESTART",
      "reason": "requires restart: decides which components the host builds at startup" }
  ]
}
```

A key that needs a restart is reported, not applied, and does not abort the batch. An invalid
value does:

```sh
curl -s -X PATCH http://127.0.0.1:8088/platform/config -H 'content-type: application/json' \
  -H "$TOKEN" -d '{"trace.capacity": 0, "gate.approval.required": true}' | jq .
```

```json
{
  "applied": false,
  "outcomes": [
    { "key": "trace.capacity", "tier": "LIVE", "outcome": "REJECTED_INVALID", "reason": "must be >= 1" },
    { "key": "gate.approval.required", "tier": "LIVE", "outcome": "NOT_APPLIED_BATCH_ABORTED",
      "reason": "batch aborted due to another invalid/unknown key" }
  ]
}
```

The answer is `200` when the batch applied and `400` when it did not. Outcomes are
`APPLIED_LIVE`, `APPLIED_FUTURE`, `REQUIRES_RESTART`, `REJECTED_UNKNOWN`, `REJECTED_INVALID`
and `NOT_APPLIED_BATCH_ABORTED`. MCP `config.set` takes `{"changes": {...}}` and returns the
same result.

Each applied change is logged on stderr:

```text
{"event":"protrus_config_changed","actor":"rest","keys":["gate.approval.required"]}
```

**Runtime changes are not persisted.** A restart starts again from the bootstrap `config` map.
Copy any change you want to keep into the bootstrap.

## Key groups

Defaults are Protean's, except `gate.signature.required` (`true`) and `gate.tests-enabled`
(`false`).

### Gates and approval (all LIVE, all topologies)

| Key | Default | Effect |
| --- | --- | --- |
| `gate.signature.required` | `true` | Off accepts unsigned artifacts ([page 2](02-building-and-signing-modules.md#trust-the-key-on-the-host)) |
| `gate.signature.keys` | `{}` | Extra trusted keys, id to Base64 X.509 Ed25519 public key |
| `gate.review-enabled` | `true` | Off skips the capability policy gate |
| `gate.tests-enabled` | `false` | Runs bundled unit tests before deploy |
| `gate.approval.required` | `false` | New installs wait for approval |
| `gate.signature.shared-lib-required` | `false` | Shared-lib uploads must be signed |
| `mcp.capture-test-output` | `false` | Failing unit-test output in the gate message |

### Module execution

| Key | Tier | Default | Effect |
| --- | --- | --- | --- |
| `module.request-timeout-ms` | LIVE | `0` (none) | Per-request deadline; `0` still leaves the in-process fuel limit |
| `isolation.mode` | FUTURE | the topology's default | Mode for modules whose manifest names none ([page 5](05-isolation-and-workers.md)) |
| `module.shared-lib.eager-invalidation` | LIVE | `true` | Redeploy dependents when a shared lib changes |
| `module.shared-lib-store-dir` | RESTART_ARTIFACT | `""` (`<state_root>/shared-libs`) | Shared-lib store location |

### Workers and containers

| Key | Tier | Default | Topology |
| --- | --- | --- | --- |
| `worker.modules-per-worker` | FUTURE | `128` | `worker` |
| `worker.min-warm` | FUTURE | `0` | `worker` |
| `worker.auto-restart` | LIVE | `false` | `worker` |
| `worker.shutdown-grace-ms` | LIVE | `5000` | `worker` |
| `worker.rpc-bridge` | RESTART_CONDITIONAL | `false` | `worker` ([page 7](07-host-services.md)) |
| `worker.container.auto-restart` | LIVE | `false` | `oci` |
| `worker.container.image`, `.network`, `.memory` (`512m`), `.pids-limit` (`1024`), `.seccomp`, `.db-host` (`host.docker.internal`) | FUTURE | | `oci` |

See [page 5](05-isolation-and-workers.md) for what each does.

### Databases

`worker.db.auto-provision` (RESTART_CONDITIONAL), `worker.db.scopes` (LIVE),
`worker.db.allow-destroy` (LIVE), `worker.db.admin-url`, `worker.db.admin-username`,
`worker.db.admin-password` (FUTURE, secret), and `module-store.backend`, `module-store.dir`,
`module-store.dialect` (restart). See [page 9](09-databases.md).

### MCP and admin surface (restart unless noted)

| Key | Default | Effect |
| --- | --- | --- |
| `admin.enabled` | `true` | Off: admin REST paths answer 404 |
| `mcp.enabled` | `false` | Mount `/platform/mcp` |
| `mcp.stdio` | `false` | Also serve MCP on stdio (needs `mcp.enabled`) |
| `mcp.session.enabled` | `true` | Issue MCP sessions |
| `mcp.debug.enabled` | `false` | Allow the `debug.*` tools |
| `mcp.debug.session-idle-timeout` | `PT30M` | Interactive debug sessions resume after this idle time |
| `mcp.strict-schema` | `false` | LIVE: validate tool input and output |
| `mcp.authorization.resource` | unset | Serve OAuth protected-resource metadata |
| `mcp.authorization.authorization-servers`, `scopes-supported`, `bearer-methods-supported` | `[]`, `[]`, `["header"]` | LIVE, used when `resource` is set |

### Traces (all LIVE except the last two, which are FUTURE)

`trace.enabled` (`true`), `trace.capacity` (`200`), `trace.summary-window-ms` (`60000`),
`trace.metrics.enabled` (`false`), `trace.metrics.latency-buckets` (`20`),
`trace.metrics.max-modules` (`512`). See [page 8](08-debugging-and-observability.md).

### Keys with no Protrus equivalent

JVM-only keys (`worker.jvm-args`, `worker.runtime`, `worker.container.jar`, `worker.sidecar.*`,
`module.shared-lib-dir`), `module.executor.pool-size`, `worker.datasource.url`, and the
`bridge.*` HTTP bridge keys (Protrus bridges over a private socket instead) are listed for
compatibility. Setting them in the bootstrap stops startup. At runtime a change to one of them
is rejected (`REJECTED_INVALID`, which aborts the batch) or, for a restart-tier key, reported as
`REQUIRES_RESTART` with the reason.

Next: [isolation and workers](05-isolation-and-workers.md).
