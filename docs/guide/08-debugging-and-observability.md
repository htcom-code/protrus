# 8. Debugging and observability

## Host log events

The host writes structured JSON events, one per line, to **stderr** (stdout is reserved for MCP
stdio). Collect stderr. Events you will see:

| `event` | When |
| --- | --- |
| `protrus_host_listening` | The listener is bound; carries `address` |
| `protrus_reconcile`, `protrus_reconcile_skipped` | Startup redeploy of stored modules: `recovered`/`total`, and each module that could not come back with its `error` |
| `protrus_config_changed` | A runtime config change: `actor` (`rest` or `mcp:<principal>`) and `keys` |
| `protrus_gate_skipped` | A deploy skipped the unit-test gate because `gate.tests-enabled` is off |
| `protrus_worker_crash`, `protrus_worker_shutdown` | Worker exits and host shutdown (`worker` topology) |
| `protrus_pair_watch`, `protrus_pair_watch_registry_error`, `protrus_oci_shutdown` | Container pair supervision (`oci` topology) |
| `protrus_shared_lib_rebind`, `protrus_shared_lib_rebind_error`, `protrus_shared_lib_skipped` | Shared-lib changes propagating to modules |
| `protrus_scope_admin` | DB scope operations |
| `protrus_wasm_scope_ignored`, `protrus_in_process_scope_ignored` | A module's `scope` has no effect where it runs |

After a restart, look for `protrus_reconcile_skipped`. A module that fails to come back is left
`degraded` with the reason in `stickyReason`, and the host still starts:

```text
{"event":"protrus_reconcile_skipped","error":"gate signature rejected deployment: untrusted signer release-2"}
{"event":"protrus_reconcile","recovered":2,"total":3}
```

## Request traces

Every request the host serves, `/platform` included, is recorded in an in-memory ring. Requests
served by a module carry its id; the rest are attributed to `(platform)`. The ring is not
persisted.

```sh
curl -s 'http://127.0.0.1:8088/platform/traces?moduleId=hello&limit=1' | jq .
```

```json
[
  {
    "seq": 2,
    "epochMillis": 1795509889139,
    "method": "POST",
    "uri": "/hello",
    "pattern": null,
    "moduleId": "hello",
    "status": 200,
    "latencyMs": 8,
    "error": null,
    "traceId": "e56c105b-9dbb-48bf-8d31-1aeb125ac222"
  }
]
```

`traceId` is the request's `X-Request-Id`, so a client-side id leads straight to the trace.

| Route | Query parameters |
| --- | --- |
| `GET /platform/traces` | `limit` (default 50), `moduleId`, `errorsOnly`, `status`, `minLatencyMs`, `since` (epoch ms), `beforeSeq` (page into the past) |
| `GET /platform/traces/metrics` | `moduleId`. Per-module count, error count and rate, latency percentiles, max, last seen. Empty unless `trace.metrics.enabled` |
| `GET /platform/traces/stream` | Server-sent events for a live console: `ready`, then `trace`, `metrics`, `modules` and `summary` events |

MCP: `protean.query_traces` (same filters, result `{enabled, traces}`),
`protean.module_metrics` (`moduleId`, result `{enabled, metrics}`), and the resource
`protean://traces` (newest 50).

Trace keys, all LIVE: `trace.enabled` (`true`), `trace.capacity` (`200`; lowering it trims at
once), `trace.summary-window-ms` (`60000`), `trace.metrics.enabled` (`false`). FUTURE, for
modules tracked afterward: `trace.metrics.latency-buckets` (`20`), `trace.metrics.max-modules`
(`512`).

## Guest traps

When a module's code traps (a Rust panic, an out-of-bounds access, running out of fuel), the
request fails with `500` and the host records the trap with its WebAssembly backtrace: module id,
revision, time, the trap message, and frames (`module`, `function`, `offset`, and `file`/`line`
when the component was built with DWARF debug info). The last 256 traps are kept. Traps from
workers and containers are reported back to the host with the failed response, so all three
topologies record them.

For readable frames, build the component with debug info, for example
`CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release --target wasm32-unknown-unknown`.
Only the file name is kept, not the build path.

## MCP debug tools

The `debug.*` tools are always listed but refuse with `DEBUG_DISABLED` until the host starts
with `"config": {"mcp.debug.enabled": true}` (restart):

```text
{"isError":true,"text":"[DEBUG_DISABLED] debug surface disabled (protean.mcp.debug.enabled=false)"}
```

Once enabled they need the host identity, like any change.

| Tool | Arguments | Result |
| --- | --- | --- |
| `debug.traps` | `id` (optional), `limit` (default 20) | Recent traps, newest first |
| `debug.frames` | `id`, or `sessionId` | The module's last trap backtrace, or the stopped request's frames |
| `debug.await_stop` | `id` or `sessionId`, `timeoutMs` (default 10000) | Waits for the module's next trap, or the session's next stop |
| `debug.launch` | `id` | Opens an interactive session on a deployed module; returns `sessionId` |
| `debug.set_breakpoint` | `sessionId` and one of `file`+`line` (needs DWARF), `function`, or `offset` (+ `module`) | Applies to requests that start afterward |
| `debug.continue` | `sessionId` | Resumes the stopped request |
| `debug.step` | `sessionId`, `depth` (`over`, `into`, `out`) | Executes one instruction and stops |
| `debug.get_variables` | `sessionId`, `frame` (default 0) | WebAssembly locals (`local<N>`); they have no names |
| `debug.list_sessions` | | Open sessions |
| `debug.terminate` | `sessionId` | Ends the session and resumes everything it stopped |

A typical session:

1. `debug.launch {"id": "hello"}` returns a `sessionId`.
2. `debug.set_breakpoint {"sessionId": ..., "function": "..."}`.
3. Send a request to the module. It stops at the breakpoint and waits.
4. `debug.await_stop {"sessionId": ...}` reports where it stopped; `debug.frames` and
   `debug.get_variables` inspect it; `debug.step` or `debug.continue` moves on.
5. `debug.terminate` ends the session.

Sessions run where the module runs: in the host process for `in-process` modules, inside the
worker or container otherwise. A request left stopped resumes by itself after
`mcp.debug.session-idle-timeout` (restart, default `PT30M`, an ISO 8601 duration). Evaluating
expressions and redefining code are not available for WebAssembly.

The scenarios [`worker-mcp.json`](../../examples/scenarios/worker-mcp.json) and
[`container-mcp.json`](../../examples/scenarios/container-mcp.json) include complete debug
sessions. [Design 17](../design/17-mcp-session-and-extension-contract.md) section 5 (in Korean)
is the debug contract.

## Checklist when a module does not answer

| Symptom | Check |
| --- | --- |
| `404` on the module's path | `GET /platform/modules/{id}/routes`; routes match exact method and path |
| `404` right after deploy with approval on | `desiredState` is `PENDING_APPROVAL`; approve it |
| `500` from the module | `debug.traps` (with `mcp.debug.enabled`), or `/platform/traces?errorsOnly=true` |
| Module `degraded` after restart | `stickyReason`, and `protrus_reconcile_skipped` on stderr |
| Deploy refused | The problem's `code` and `gate`: `GATE_FAILED` (signature, tests, policy, verification) or `STATE_CONFLICT` (revision, mode, library) |
| Every change `403` | Missing `identity` in the bootstrap, or wrong `Authorization: Bearer` token |

Next: [databases](09-databases.md).
