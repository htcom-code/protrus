# 25 — Module HTTP dispatch boundary

## 1. source evidence

Protean production source의 module request 경계는 다음과 같다.

| Java source | confirmed behavior |
| --- | --- |
| `proxy/ReverseProxy.java` | registered exact module path만 dispatcher에 등록하고, request method·query·headers·body를 worker로 전달한다. response status·filtered headers·body를 되돌리며 worker failure는 502다. |
| `dynamic/DynamicEndpointRegistrar.java` | in-process handler mapping의 module ownership과 hot-swap/unregister lifecycle을 관리한다. |
| `runtime/RequestTraceFilter.java` | selected mapping pattern에서 module id를 찾고, status/latency/error/trace id를 `TraceStore`와 metrics에 기록한다. |

Rust source의 현재 근거는 다음과 같다.

| Rust source | confirmed behavior |
| --- | --- |
| `protrus-router::RouteRegistry` | `(method, exact path)` → immutable `RouteTarget` snapshot이며 `/platform`은 예약된다. |
| `protrus-runtime-wasm::component_host` | bounded P2 `HttpRequest`/`HttpResponse`, header filtering, deadline/cancellation, trace adapter를 제공한다. |
| `protrus-web` | `/platform` control-plane routes만 제공하며 module-serving fallback은 없다. |

## 2. P2 dispatch contract

P2 in-process component dispatch는 `RouteRegistry` snapshot에서 exact `(method, path)`를 resolve한다.
일치하지 않으면 module runtime을 acquire하지 않고 404를 반환한다. 이 404는 module에 귀속되지 않은 요청으로만
기록된다(§5). `RouteTarget`을 얻은 뒤에만
해당 revision의 invocation handle을 acquire한다. 이 순서는 hot-swap에서 한 요청이 old 또는 new revision 하나만
보게 하는 기존 ArcSwap invariant를 유지한다.

request metadata는 method, URI path, repeated headers, bounded owned body, trace id, deadline으로 구성된다.
query string은 Java proxy가 path에 보존하지만 P2 WIT request에는 field가 없다. 따라서 P2에서는 query를 path에
합치지 않으며, query-aware WIT field가 versioned ABI로 도입될 때까지 guest에 전달하지 않는다. 이는 명시적
non-parity다.

## 3. response and error mapping

| boundary result | HTTP result | trace reason |
| --- | --- | --- |
| route miss | 404 | none (request layer records it unattributed, §5) |
| invocation deadline | 504 | `deadline` |
| `module.request-timeout-ms` watchdog(설계 30 D2) | 503, `text/plain;charset=UTF-8`, 본문 `module execution timeout` | `timeout`(worker·OCI는 host proxy 구간의 watchdog이라 request layer가 503으로 기록) |
| cancellation, queue, drain, fuel | 503 | corresponding stable phase |
| component trap / ABI error | 500 | `invoke` |
| request body/header policy error | 400 | `http` |

response headers use the component host filtering policy. P2 body is bounded `Vec<u8>` ownership; Java's streamed
proxy body behavior is deferred to the P7 stream resource contract, not silently emulated by buffering unbounded data.

## 4. implementation order

1. `ComponentInvocation` owns component bytes, `ModuleRecord`, HTTP/deadline policy and trace store. It uses
   `invoke_component_http_traced`; each call receives a new cancellation group. `ComponentInvocationRegistry`
   resolves only an exact `(module id, revision)` immutable target. This step is implemented.
2. `component_dispatch_router` resolves immutable `RouteRegistry` before acquiring the exact revision invocation.
   `router_with_component_dispatch` merges it beneath `/platform` control-plane routes. It bounds owned request
   bodies and maps component errors to the status table above.
3. `DeploymentService`의 opt-in `DataPlaneActivation`은 runtime activate 뒤·route publish 전에 새
   revision target을 등록하고, old target은 drain 성공 뒤에만 제거한다. `ComponentDataPlaneActivation`은
   signed artifact의 digest/module ID/revision binding으로 이를 구현한다. revision-keyed registry가
   old/new target을 함께 보존하므로 요청은 route snapshot이 선택한 revision만 acquire한다. host가 service
   construction 때 이 activation을 연결해야 한다. deployment→route→fallback replacement test는
   revision fencing을 검증한다.
4. Add request disconnect cancellation and P7 streaming only with versioned WIT and explicit ownership tests.

The runtime has steps 1–2 and an ordered activation/drain hook. `ComponentDispatch` is the host composition helper:
its `activation()` is attached to `DeploymentService`, and `router_for_service()` uses that same registry and the
service's `RouteRegistry`. A production release still requires a real signed WIT component hot-swap integration
test rather than the deterministic policy-rejection fixture.

## 5. request trace recording

Java's `RequestTraceFilter` runs outermost and records every request except `/platform/traces*`: platform requests
under the `(platform)` metrics key, module requests attributed through the registrar or the reverse proxy's path map.
`protrus_web::with_request_traces` is that filter. Every host topology applies it through `with_trace_surface`,
outside the config router, so `/platform/modules`, `/platform/config` and `/platform/mcp` are recorded too.

- **Attribution.** The data-plane fallback marks its response with the resolved module id and route path. Proxied
  worker and OCI routes are attributed this way, as Java's `ReverseProxy.moduleIdForPattern` does.
- **One record per request.** A component invocation already records its request with the runtime phase as `error`
  (§3), so the layer skips the trace for that response and only feeds metrics. Every other response is recorded by
  the layer.
- **Switches.** `trace.enabled` gates both recorders; `trace.metrics.enabled` gates aggregation (design 30).
- **상관 id(correlation id).** Java `CorrelationIdFilter`는 `protrus_web::with_correlation_id`다. host 바이너리가
  HTTP로 서빙하는 application의 맨 바깥에 씌운다(stdio MCP는 servlet filter를 거치지 않으므로 제외). 공백이 아닌
  `X-Request-Id`는 trim해서 그대로 쓰고, 없거나 공백이면 UUID를 만든다. 이 값을 응답 `X-Request-Id`로 돌려주고,
  요청 헤더에 다시 넣어 trace의 `traceId`와 module dispatch가 같은 값을 보게 한다. 또 request 범위(task-local,
  Java MDC)로 두어 그 요청이 만드는 모든 RFC 9457 problem(REST 본문, MCP tool `_meta`, JSON-RPC `error.data`,
  MCP transport problem)에 `traceId`를 넣는다. problem에 이미 `traceId`가 있으면 덮어쓰지 않는다(`ProblemDetail.toJson`).
  검증: `the_correlation_id_reaches_the_response_problems_and_traces`.

Non-parity, with the user impact:

| difference | impact | condition to close |
| --- | --- | --- |
| `pattern` of a platform route is axum's template (`/platform/modules/{module_id}`), not Spring's (`{id}`) | a Console filtering on the literal pattern string sees a different placeholder name | rename the path parameters when the REST routes are next audited |
| `error` is the runtime phase for component requests and `null` otherwise; Rust handlers do not throw, so there is no exception class name | a 5xx from a handler has `error: null`, as a Java 5xx without an exception does | none |
| latency of a component request is measured around the invocation, not around the whole request | excludes request body buffering | none while the invocation records the phase |
| the trace surface is mounted whatever `admin.enabled` says | the key is not yet honored for any `/platform` route | wire `admin.enabled` for the whole REST surface |
