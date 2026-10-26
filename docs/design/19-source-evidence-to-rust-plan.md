# 19 — Source Evidence 기반 Rust 이식 계획

## 1. 목적

이 문서는 Protean의 Java package와 회귀 테스트 군을 Protrus crate, 대체 방식, milestone, acceptance
evidence에 연결한다. 기능을 읽었다는 사실이 아니라 구현 완료 시 어떤 source contract가 충족됐는지를
추적하기 위한 표다.

## 2. producer package 매핑

| Protean package | Java 책임 | Protrus crate | 이식 방식 | milestone |
| --- | --- | --- | --- | --- |
| `autoconfigure`, `boot` | library bootstrap, typed `protean.*`, worker/stdio launcher | `protrus-core`, `protrus-web`, adapters | builder + typed config; framework-specific bootstrap 분리 | M0/M3 |
| `error` | stable error code, Problem Details | `protrus-core`, `protrus-web` | `DomainError` + RFC 9457 adapter | M0 |
| `module` | descriptor, lifecycle facade, store, reconcile, patch, resource, history | `core`, `artifact`, `store-fs`, `gate` | canonical artifact/revision state machine | M0/M1 |
| `compiler` | runtime Java compile, classloader, shared-lib/library generations | `runtime-wasm`, `artifact` | component compile cache + WIT/digest generation; no classloader ABI | M2 |
| `dynamic` | runtime MVC mapping register/deregister | `router` | immutable route table / Arc pointer swap | M1 |
| `gate` | test/review/verify/signature/approval | `gate`, `artifact` | artifact policy + private candidate verification | M1 |
| `isolation`, `worker`, `proxy` | in-process/worker/container, admin, pool, proxy, supervisor | `runtime-api`, `runtime-wasm`, `runtime-worker`, `runtime-oci`, `router` | backend trait + worker protocol | M2/M4 |
| `bridge` | worker→main typed RPC, HMAC, error propagation | `runtime-worker`, `sdk` | versioned schema/WIT capability; host handles | M4/M5 |
| `db` | scope lifecycle, provisioning, dialect/store SPI | `store-sqlx`, `runtime-*` | host-owned scope/DB capability, optional dialects | M5 |
| `runtime` | correlation, timeout, trace store/query, aggregate metrics/debug routes | `observe`, `router`, `core` | cancellation group + bounded TraceStore | M2/M3 |
| `web` | REST admin, status, SSE stream | `web`, `observe` | Axum adapters + Console compatibility contract | M3 |
| `config` | live registry, tier/effect event | `core`, `web` | typed config pointer + effect tier | M3 |
| `mcp`, `mcp/tools`, `mcp/session`, `mcp/debug`, `mcp/transport` | dispatcher, tools, resources, sessions, stdio/HTTP, debug | `mcp`, `sdk` | rmcp adapter behind compatibility policy | M5/P8 |

## 3. source test family → Protrus evidence

| Protean test family | Preserved assertion | Protrus test location |
| --- | --- | --- |
| `ModuleLifecycle`, `ModulePlatform`, `VersionRollback` | durable lifecycle, rollback, cleanup | `protrus-testkit::lifecycle_conformance` |
| `DynamicEndpointRegistrar`, `HotSwapConcurrency`, `PathConflict` | atomic route ownership/update | `router::atomic_swap` |
| `PromotionGate`, `ReviewGate`, `VerificationGate`, signature/approval | no gate bypass, pending/not served | `gate::pipeline_conformance` |
| `GenerationModel`, shared-lib/module invalidation | generation binding + sticky fallback | `runtime_api::generation_conformance` |
| `Worker*`, `Container*`, `OsIsolation` | proxy parity, supervision, secret/hardening/reconcile | `testkit::backend_matrix` |
| `Scope*`, DB dialect/provisioning, transaction | scope/lease cleanup and DB boundary | `store_sqlx::scope_contract` |
| `RuntimeTrace`, `Trace*`, timeout/correlation | trace/filter/metric/timeout contracts | `observe::trace_contract` |
| `Mcp*` | protocol/schema/session/authorization/resource/progress/cancel | `mcp::compatibility_suite` |
| `Debug*` | exposure/execution separation, lifecycle | `mcp::diagnostic_surface` |
| Console hook/storage tests | SSE, history/replay/clear/search/storage health | `console-e2e` fixtures against Protrus |
| OAuth MCP example tests | PKCE scope mapping, 401 metadata, discovery/key continuity | `examples/oauth-mcp-host` integration profile |

## 4. replacement decisions requiring non-parity label

| Java capability | Protrus replacement | compatibility limit |
| --- | --- | --- |
| runtime Java compile | prebuilt signed component/native artifact | Java source input is not accepted |
| Spring bean injection/AOP/context | WIT capability handle + Tower middleware | bean scanning/proxy semantics unavailable |
| JVM ClassLoader/library typed sharing | WIT package version/digest | Rust type identity cannot cross runtime boundary |
| JDI evaluate/redefine | WASM/worker diagnostics | arbitrary code evaluation/redefine excluded |
| in-place resource classloader mutation | candidate target replacement | resource update may create a new instance |
| Spring Security implementation | host middleware + `Authorizer` trait | OAuth issuer/session/provider outside core |

Every `non-parity` row needs an example and a user-facing migration note before release. It may not silently inherit
the Java endpoint/tool name if its semantics differ.

## 5. milestone exit gate

| milestone | required source evidence |
| --- | --- |
| M0 | error/config/artifact/store tests; crash injection; signature vectors |
| M1 | module/gate/router/patch/canary test families |
| M2 | compiler generation replacement, in-process timeout/trace/hot-swap proof |
| M3 | web/config/runtime trace + Console SSE/history fixture suite |
| M4 | worker/container/proxy/bridge/reconcile matrix |
| M5 | MCP full compatibility, DB scope/provisioning, OAuth example integration |
| release | all completed rows have testkit evidence and all non-parity rows have migration documentation |

## 6. enforcement

`protrus-testkit::backend_matrix` defines the machine-readable six-cell verdict shape and rejects missing/duplicate
criteria or a cell claiming pass with skipped/blocked evidence. The current evidence snapshot is
[`docs/verification/backend-matrix-2026-10-12.json`](../verification/backend-matrix-2026-10-12.json), with a human
review at [`docs/verification/backend-matrix-2026-10-12.md`](../verification/backend-matrix-2026-10-12.md). The snapshot
is explicitly not a release verdict. A CI producer that executes every criterion and attaches run metadata remains
open; until then no milestone or backend cell may be described as complete from the snapshot alone. New Protean source
features must add a row here before their Protrus implementation begins.
