# 17 — MCP Session과 Extension 계약

## 1. Console SSE와 분리

MCP Streamable HTTP session은 Console SSE와 다른 protocol surface다. Console stream은 best-effort live
observability이고 replay id를 쓰지 않는다. MCP session은 client-specific state와 server→client request를
가질 수 있으므로 session-scoped event id/replay를 제공한다.

Protean source/test parity의 최소 transport 근거는 `POST /platform/mcp` JSON-RPC와 protocol version
`2025-11-25` initialize 응답이다. `protean.mcp.enabled` 기본값은 off이며, 비활성 상태에서는 dispatcher
bean과 endpoint를 함께 노출하지 않는다. 따라서 Protrus도 `/platform/mcp` 외 namespace나 활성화 기본값을
임의로 추가하지 않는다. 현재 adapter slice는 이 transport boundary, stateless POST, module tools(§4.1), trace tools(§4.2),
resources/prompts catalog까지만 다룬다. Rust에서는 `router_with_mcp(source, true)`로만 opt-in하며, 기존
`router(source)`는 endpoint를 등록하지 않는다. host 바이너리는 모든 `execution_mode`에서 부트스트랩
`config` map의 `mcp.enabled`/`mcp.stdio`(Protean과 같은 key, 기본 off)로 이를 켠다. tool 이름은 Protean과 같은
`protean.*`이고, 설정 레지스트리가 있으면 Protean처럼 `config.list`/`config.get`/`config.set`도 등록한다(설계 30). 이 slice는 session 발급/검증, GET SSE replay, DELETE 종료까지
지원하며, read-only resources/prompts 기본 catalog도 제공한다. stdio는 host 바이너리가 같은 router로 제공한다.

Java `McpDispatcher`에 있고 Rust에 아직 없는 기능은 제외가 아니라 **순차 구현 대상**이다(§4 원칙): tools·resources·
prompts list의 cursor pagination, `logging/setLevel`, `completion/complete`, `resources/subscribe`·`unsubscribe`와
`notifications/resources/updated`, tool progress와 `notifications/cancelled`, `mcp.strict-schema`의 input schema 검증과
output schema 적합성 검사, protected resource metadata, list-changed 알림. 그 전까지 이 method들은 Java가 모르는
method와 같게 `METHOD_NOT_FOUND`다.

JSON-RPC envelope은 Java dispatcher처럼 `id`와 `method`만 읽는다(`jsonrpc` member는 검사하지 않는다). protocol
error는 Java `ErrorCode` 표의 JSON-RPC code·title을 쓰고 `error.data`에 `status` 없는 problem을 싣는다:
`method`가 없으면 `-32600 MALFORMED_REQUEST`, 모르는 method는 `-32601 METHOD_NOT_FOUND`, 인자 오류는
`-32602 INVALID_ARGUMENT`, store 실패는 `-32603 INTERNAL_ERROR`. tool `arguments`가 object가 아니어도 거부하지
않는다 — Java처럼 그 안에 field가 없는 것으로 읽는다. 명시된
`MCP-Protocol-Version` header는
`2025-11-25`만 허용하고, 다른 값은 HTTP 400 `application/problem+json`으로 거부한다.

## 2. session lifecycle

1. compatible `initialize`는 optional session을 만들고 `Mcp-Session-Id`를 반환한다.
2. session-bound POST/GET는 존재하는 id여야 하며 unknown id는 404, missing required session id는 400이다.
3. stateless POST는 session 없이도 지원할 수 있지만 server push/replay/subscription을 약속하지 않는다.
4. GET stream은 `Last-Event-ID` 뒤의 buffered event를 순서대로 먼저 replay하고 그 뒤 live event를 받는다.
5. event id는 session-local monotonic이며 buffer eviction 이전 구간만 replay한다. evicted gap은 client가
   `tools/list`·`resources/list/read` re-sync로 복구한다.
6. 15초 heartbeat comment와 idle timeout sweep은 proxy liveness/session reclaim을 위한 것이며 tool progress
   event를 대체하지 않는다.

### 2.1 session id·소유자·유휴 회수 (issue #113, 2026-11-29)

Java 근거: `McpSessionRegistry.create(owner)`(`UUID.randomUUID()`, 89행), `get(id, principalName)`(98–105행,
소유자가 다르면 없는 session과 같이 null, 성공한 조회만 activity), `sweep()`(296–304행, 유휴 회수는
`terminate`로 stream까지 닫는다), `McpHttpController`(POST 107–113행 404 problem, GET 165–168행 본문 없는 404,
DELETE 174–182행 다른 principal이면 아무것도 하지 않고 204), `McpConfiguration`의 `protean.mcp.session.timeout:30m`.
테스트는 `McpSessionOwnershipHttpTest`.

- session id는 UUID v4(CSPRNG)다. 순번 id(`mcp-<n>`)는 쓰지 않는다.
- `initialize`한 요청의 principal(`AuthenticatedPrincipal`, 없으면 미인증)이 소유자다. 그 뒤 POST·GET·DELETE는
  같은 principal이어야 한다. 미인증 session은 미인증 요청만 쓴다. 다른 principal의 POST는 `UNKNOWN_SESSION`
  404 problem, GET은 본문 없는 404, DELETE는 204지만 session은 남는다 — 모르는 session과 구별되지 않는다.
- 소유자가 맞는 조회만 activity로 센다. 30분 넘게 조회가 없으면 session을 지우고 열린 GET stream을 닫는다.
  회수는 요청이 올 때와 열린 stream마다 15초(Java heartbeat 주기)에 한 번 돈다.
- stdio transport의 session은 `stdio-local` principal 소유이므로 같은 store를 쓰는 HTTP listener에서는 보이지
  않는다. EOF 때 같은 principal로 DELETE해 닫는다. Java stdio는 session을 만들지 않는다.
- session 수 상한은 두지 않는다 — Java에도 없다(parity). 유휴 회수가 수명을 제한한다.

**non-parity — 유휴 시한 설정 키.** Java는 Spring property `protean.mcp.session.timeout`(기본 30m, 0 이하면 회수
끔)으로 바꾼다. 이 키는 Java `ConfigRegistry`에 없으므로 Protrus 설정 레지스트리에도 넣지 않는다. 사유: 레지스트리는
Java `ConfigRegistry` 목록을 따르고(설계 30), Spring property 층은 Protrus host 부트스트랩에 대응이 없다.
사용자 영향: 단독 host는 30분 고정이다. embedder는 `McpSessionStore::set_session_idle_timeout`(`Duration::ZERO`면
회수 끔)으로 바꾼다. migration note: Java에서 `protean.mcp.session.timeout`을 바꿔 쓰던 배포는 host에서는
기본값을 받는다. 검증: `mcp_sessions_are_reclaimed_after_the_idle_timeout`.

**replay buffer (issue #119, 2026-11-29).** Java는 session마다 최근 event를 `protean.mcp.session.replay-buffer`(기본
256, `McpConfiguration` 113행)개까지 두고 넘치면 가장 오래된 것부터 버린다(`McpSession` 99–100행). Protrus도 기본
256개를 같은 순서로 버린다(전에는 100개 고정이었다). 이 키도 Java `ConfigRegistry`에 없으므로 유휴 시한과 같은
non-parity다 — 단독 host는 256개 고정이고, embedder는 `McpSessionStore::set_session_replay_buffer`(0이면 두지
않음)로 바꾼다. migration note: Java에서 이 값을 바꿔 쓰던 배포는 host에서 기본값을 받는다. 검증:
`mcp_sessions_replay_the_newest_events_up_to_the_buffer_cap`.

session stream attach, replay, live delivery는 한 session lock에서 순서 보장한다. send failure는 stream만
detach하고 buffer/session은 남겨 reconnect replay를 허용한다. terminate/shutdown은 stream과 pending
server-request future를 모두 complete한다.

## 3. server/client requests

server→client request는 `srv:<monotonic-id>` correlation id, pending future, timeout을 가진다. client POST가
그 id의 JSON-RPC response이면 dispatcher가 아니라 pending future로 전달한다. client capabilities는 initialize
때 session에 저장하고 sampling/roots/elicitation 같은 server request는 capability가 advertized된 session에만
보낸다.

## 4. extension surface

| surface | Protrus contract |
| --- | --- |
| tools | paginated list, input/output schema, title/annotations, runtime list-changed notification |
| resources | modules/traces static URI, module source/version/route templates, read snapshot |
| subscriptions | subscribed URI만 resources/updated notification. Java처럼 server-global(§4.6) |
| prompts | create-module prompt catalog/get |
| completion | module id template argument prefix completion, bounded result |
| progress/cancel/meta | operation stage progress, cooperative cancellation registry, request/result metadata propagation |
| logging | negotiated level과 server notification; secret redaction |

tool annotation은 Java 각 도구의 `annotations()` 값을 그대로 싣는다. Java가 `McpToolAnnotations.readOnly()`를 쓰는
읽기 도구(module·runtime·version·trace·config·shared-lib·scope 조회)는 모두 같은 함수 `mcp_read_only_annotations`로
`readOnlyHint`·`idempotentHint: true`·`openWorldHint: false` 셋을 낸다. `config.set`은 Java `ConfigSetTool`이
`McpTool` 기본값 `null`을 두므로 `annotations` 필드가 없다. 2026-11-01 이전에는 module·trace·config 읽기 도구 7개가
`readOnlyHint`만 냈다.

`resources/read`는 Java `McpResources.resolve`를 따른다: `protean://modules/{id}/{kind}`를 첫 `/`에서 나누고 `kind`는
정확히 `versions`·`routes`만 받는다. 없는 module의 versions는 빈 배열, routes는 `module not found: <id>`
`INVALID_ARGUMENT`이고, 그 밖의 uri는 `unknown resource uri: <uri>`다.

현재 resources slice는 Java `McpResources`의 static `protean://modules`·`protean://traces`와 durable
`protean://modules/{id}/versions`, `protean://modules/{id}/routes` templates를 이식한다. `protean://traces`는 Java
`traceStore.recent(50, null)`처럼 최신 50건의 bare array이고, §4.2 도구와 같은 trace surface를 읽으므로
`with_trace_surface`가 붙은 router에서만 list·read된다.

Protrus는 라이브러리다. 어떤 표면을 공개할지는 소비자가 정하며(MCP 자체가 `mcp.enabled` opt-in이고 인증·권한은
host의 `ControlAuthorizer`), 라이브러리는 Java가 가진 기능을 전부 제공한다. 기능을 빼는 사유는 기술적 불가나
원칙 위반뿐이고, 일이 크면 제외가 아니라 순차 구현이다. Java source resource(`.../source`)는 server-side Java
source file map인데 Protrus artifact의 `component.wasm`은 source로 역변환할 수 없어 그 의미가 성립하지 않는다 —
이것이 유일한 **non-parity** resource다. MCP client는 artifact 내용을 deploy 때 보낸 signed artifact로 확인한다.

### 4.1 module tools

Protean `mcp/tools`의 module 도구를 같은 이름·인자 이름으로 이식한다. 대상 module은 Java처럼 `id`로 받는다.

| tool | 인자 | 결과 | 권한(problem `action`) |
| --- | --- | --- | --- |
| `protean.list_modules` | `query`, `mode`, `trustTier`, `limit`, `cursor` (모두 선택) | `{modules, nextCursor?}` | `Read` (`READ`) |
| `protean.get_module` | `id` | ModuleStatus | `Read` (`READ`) |
| `protean.list_runtimes` | `mode`, `scope` (모두 선택) | `{runtimes}` | `Read` (`READ`) |
| `protean.module_versions` | `id` | `{versions}` | `Read` (`READ`) |
| `protean.deploy_module` | signed artifact envelope | ModuleStatus | `Deploy` (`DEPLOY`) |
| `protean.update_module` | signed artifact envelope | ModuleStatus | `Update` (`UPDATE`) |
| `protean.patch_module` | `id` + signed patch envelope | ModuleStatus | `Update` (`UPDATE`) |
| `protean.reload_module_resources` | `id` + signed patch envelope | ModuleStatus | `Update` (`UPDATE`) |
| `protean.rollback_module` | `id`, `version` | ModuleStatus | `Rollback` (`UPDATE`) |
| `protean.uninstall_module` | `id` | text | `Uninstall` (`DELETE`) |
| `protean.approve_module` | `id`, `approver` | ModuleStatus | `Approve` (`APPROVE`) |
| `protean.reject_module` | `id`, `approver` | text | `Reject` (`APPROVE`) |

**권한**: Java dispatcher처럼 **모든** tool(read·trace·`config.*` 포함)이 인자를 읽기 전에 host의
`ControlAuthorizer::authorize(principal, action, module_id)`를 거친다. `module_id`는 Java `McpTool.targetModuleId`처럼
`id` 인자를 Jackson `asText`로 읽은 값이다(없거나 null이면 `None`, 존재 여부는 확인하지 않는다). 거부 사유가 빈
문자열이면 Java처럼 `authorizer denied`로 답한다. 무엇을 허용할지는 라이브러리가 아니라 host가 정한다 — 기본
`PermissiveControlAuthorizer`는 모두 허용하고, host 바이너리는 read를 REST `GET`처럼 열고 변경에는 설정된 identity를
요구한다. REST 변경 명령도 같은 authorizer에 대상 module id를 넘기며, `PUT`·`PATCH`·reload-resources는 `Update`다.

`list_modules`는 Java `ListModulesTool`과 같다: 활성 module을 `query`(id·controllerFqcn 부분 일치, 대소문자 무시)·
`mode`(정확히 일치)·`trustTier`(대소문자 무시, 모르는 값은 `INVALID_ARGUMENT` tool result)로 거르고 id 순으로
정렬해, `limit`(기본 50·최대 200·0은 무제한·음수는 기본값)과 opaque `cursor`(offset의 URL-safe Base64, padding 없음;
깨지면 처음부터)로 나눈다. 남은 것이 있으면 `nextCursor`와 `N module(s) (of T, more available)`을 준다.

오류는 Java `McpDispatcher`의 세 갈래를 따른다. 필수 인자가 없거나 비어 있으면(absent·null·blank가 같은
경우) JSON-RPC `-32602` `[INVALID_ARGUMENT] <tool>: <field> is required`와 `error.data` problem을 낸다.
권한 거부는 tool result `PERMISSION_DENIED` problem(`action`, `tool` 확장), 대상이 없으면
`MODULE_NOT_FOUND` problem(`moduleId` 확장)이다. 배포·갱신이 gate에서 거부되면 Java `GateFailedException`처럼
`GATE_FAILED` problem(`promotion gate <gate> failed: <reason>`, `gate` 확장)이다. gate 이름은 Java와 같은
`signature`와 Rust capability policy gate의 `policy`다(Java의 `tests`·`review`·`verification`은 아직 없다).
control plane은 이것을 `ControlError::Problem`으로 넘긴다. 그 밖의 도메인 실패는 code 없는 `isError` text다.
code가 붙은 tool 오류는 `[CODE] detail` text와 함께 RFC 9457 problem을 result `_meta["org.htcom.protean/problem"]`
(`MCP_PROBLEM_META_KEY`, Java `McpToolResult.PROBLEM_META_KEY`)에 싣고 `structuredContent`는 싣지 않는다(Java PR #91).
선언된 `outputSchema`는 성공 payload를 기술하고, 오류 result까지 검증하는 client는 실제 오류 대신 schema 위반을
보고하기 때문이다. 성공 result와 JSON-RPC `error.data`는 그대로다.
get·versions·update·patch·reload·uninstall은 Java처럼 실행 전에 존재를 확인하고, approve·reject·rollback은 domain 실패로
돌려준다. module id 형식이 틀리면 Java에서 조회가 비는 것과 같게 `MODULE_NOT_FOUND`로 답한다.

patch·reload는 REST `PATCH /platform/modules/{id}`·`POST .../reload-resources`와 같은 검사 함수(`prepare_patch`)를
쓴다. signed candidate가 저장된 base artifact에 delta를 적용한 결과와 정확히 같아야 하고, reload는 `resources/`
아래 경로만 바꿀 수 있다. Java `ModulePatch.apply`는 실패하지 않으므로 이 검사들에는 Java 대응 code가 없다 —
Java dispatcher가 code 없는 `RuntimeException`을 다루는 길을 따라 code 없는 `isError` text로 답한다(존재하지
않는 module만 `MODULE_NOT_FOUND`). envelope 자체가 역직렬화되지 않거나 route가 틀리면 deploy처럼
`INVALID_ARGUMENT` protocol error다. REST PATCH·reload-resources도 `PUT`처럼 `Update` 권한을 거친다 — 이전에는
authorizer를 건너뛰어 변경이 거부된 principal도 patch로 새 revision을 올릴 수 있었다.

**non-parity**

| 항목 | Protean | Protrus | 사용자 영향·migration |
| --- | --- | --- | --- |
| deploy/update 입력 | `files[]` 또는 `manifest` source | REST `POST`/`PUT /platform/modules`와 같은 signed artifact envelope | 서버 컴파일·서명이 없다는 [12](12-protean-parity-matrix.md) 결정의 연장. agent는 서명된 artifact를 만들어 보낸다 |
| patch/reload 입력 | `id`, `version`, `files[]{kind, filename, content, base64}`, `removeFiles` | `id` + REST PATCH body(`base_digest`, `add_or_replace` path→bytes, `remove`, `version`, 결과 `signed_artifact` 등) | 서버가 서명하지 않으므로 delta만으로는 배포물을 만들 수 없다. agent는 delta와 그 결과를 서명한 artifact를 함께 보낸다. `files[]`의 FQCN 유도·`kind`는 Java 소스 개념이라 없다 |
| reload 의미 | 컨텍스트 재구성 없이 classpath resource를 제자리 교체 | `resources/`만 바뀐 새 revision을 활성화 | REST와 같다([24](24-http-admin-route-parity.md)). 결과는 새 revision이며 rollback 대상이 된다 |
| rollback `version` | history의 version label | revision 번호(문자열·숫자). `get_module`·`module_versions`의 `version`이 그 값 | REST `?version=`과 같다. 숫자가 아니면 `INVALID_ARGUMENT` |
| `module_versions` 항목 | `ModuleVersion{seq, version, savedAtMillis, desiredState}` | REST `/versions`와 같은 ModuleStatus | `version`·`desiredState`는 같은 이름. `seq`·`savedAtMillis`는 store가 시각을 기록하지 않아 없다 |
| rollback·reject 권한 | `UPDATE`·`APPROVE`로 판정 | host에는 더 좁은 `Rollback`·`Reject`가 간다. problem의 `action`은 Java 이름 | host가 Java처럼 묶고 싶으면 두 action을 같은 규칙으로 판정하면 된다 |

이 PR 이전의 `protean.uninstall_module`은 `module_id`를 받았다. Java와 같게 `id`로 바꿨으며 `module_id`는
별칭으로 남기지 않는다(AGENTS 4).

`protean.list_runtimes`는 Java `ListRuntimesTool`이다. `GET /platform/runtimes`와 같은 `ModulePlatform.runtimes()`
목록을 `mode`·`scope` 정확 일치로 거르고 mode → `runtimeId` 순으로 정렬해 `{runtimes}`로 감싼다. text는
`N runtime(s)`이고 module 없는 runtime이 있으면 `, M hosting no modules`가 붙는다. annotation은 Java
`McpToolAnnotations.readOnly()` 그대로(`readOnlyHint`·`idempotentHint: true`·`openWorldHint: false`)다. runtime 목록의
출처와 non-parity는 [24](24-http-admin-route-parity.md) §Runtime admin surface.

### 4.2 trace tools

`protean.query_traces`·`protean.module_metrics`는 Java `QueryTracesTool`·`ModuleMetricsTool`의 이름·인자·결과를
따르며, `with_trace_surface`가 붙인 `/platform/traces*`와 **같은** `TraceStore`·`TraceMetrics`를 읽는다. 그래서
`trace.*` 설정 키(설계 30)가 REST와 MCP에 함께 적용된다. 둘 다 `Read`(`READ`)로 권한을 거친다(§4.1).

| tool | 인자 | 결과 |
| --- | --- | --- |
| `protean.query_traces` | `moduleId`, `errorsOnly`, `status`, `minLatencyMs`, `since`, `beforeSeq`, `limit` (모두 선택) | `{enabled, traces[]}` newest-first |
| `protean.module_metrics` | `moduleId` (선택) | `{enabled, metrics[]}` |

- `limit`은 기본 50, 최대 500, 0 이하는 기본값이다. 인자 해석은 Jackson 2.21로 실측한 값과 같다: 정수 필터는
  JSON number만 읽고(문자열은 미설정) 소수는 버림, `asInt` 필드(`status`·`limit`)는 Java `(int)`처럼 32비트로
  감싼다(2^32+200은 200). `errorsOnly`는 `true`·0 아닌 정수·trim 후 `"true"`만 참이고 소수(`2.5`)·`"TRUE"`는
  거짓이다. 빈 `moduleId`는 미설정이다.
- 음수 하한(`minLatencyMs`·`since`)은 아무것도 거르지 않고, 음수 `beforeSeq`나 HTTP status 범위 밖의 `status`는
  Java의 signed 비교처럼 아무것도 고르지 않는다.
- `enabled`는 항상 있다. `query_traces`는 `trace.enabled`, `module_metrics`는 Java `TraceMetrics.enabled()`처럼
  `trace.enabled && trace.metrics.enabled`이다. 꺼져 있으면 빈 배열과 Java와 같은 안내 text를 돌려준다.

**non-parity**: Java는 `TraceStore` bean이 항상 있어 MCP가 켜지면 두 도구를 늘 등록한다. Rust는 router에
trace surface가 붙었을 때만(`with_trace_surface`) `tools/list`에 넣는다. host 바이너리는 모든 `execution_mode`에서
붙이므로 운영자에게는 차이가 없고, trace surface 없이 `router_with_mcp`만 쓰는 embedder에게는 두 도구가
`UNKNOWN_TOOL`이다. 읽을 store가 없는데 늘 빈 결과를 내는 도구를 공개하지 않기 위한 선택이며, `config.*`가 설정
레지스트리 유무를 따르는 것과 같은 규칙이다.

### 4.3 scope tools

`protean.scope_list`·`scope_get`·`scope_create`·`scope_open`·`scope_close`·`scope_detach`·`scope_destroy`는 Java
`ScopeTools`의 이름·인자·결과·annotation을 따르며, `with_scopes`가 붙인 `/platform/scopes`와 **같은**
`ScopeAdminSource`(host의 `DbScopeAdmin`)를 쓴다. 계약 전체와 non-parity는 [29](29-db-scope-provisioning-contract.md)
§Scope admin surface에 있다.

| tool | 인자 | 결과 | 권한(problem `action`) |
| --- | --- | --- | --- |
| `protean.scope_list` | 없음 | `{scopes}` | `Read` (`READ`) |
| `protean.scope_get` | `name` | ScopeView | `Read` (`READ`) |
| `protean.scope_create`·`scope_open`·`scope_close` | `name` | ScopeView | `ManageScope` (`CUSTOM`) |
| `protean.scope_detach` | `name` | ScopeView | `DetachScope` (`DELETE`) |
| `protean.scope_destroy` | `name`, `confirm` | `{name, destroyed}` | `DestroyScope` (`DELETE`) |

- Java처럼 MCP가 켜지면 늘 `tools/list`에 있고(trace·config와 달리 surface 유무를 따르지 않는다), 호출은
  권한 → 선언된 필수 인자(absent·null·blank text면 `INVALID_ARGUMENT` tool problem `'<field>' is required`) →
  auto-provision gate(service가 없으면 `STATE_CONFLICT` problem) → 실행 순서다. 대상 module은 없다(`id` 인자를
  authorizer에 넘기지 않는다).
- service 실패(모르는 scope, destroy guard, provisioner 오류)는 Java dispatcher가 일반 `RuntimeException`을 다루듯
  code 없는 `isError` text다.

### 4.4 shared-lib tools

`protean.deploy_shared_lib`·`list_shared_libs`·`get_shared_lib`·`remove_shared_lib`와 REST
`/platform/shared-libs`는 Java `SharedLibStore`·`SharedLibSignatureGate`·`SharedLibAdminController`·`*SharedLibTool`의
이름·인자·결과·annotation·오류를 따르며, `with_shared_libs`가 붙인 **같은** `SharedLibSource`(host의
`protrus_host::shared_lib::SharedLibStore`)를 쓴다. host 바이너리는 세 `execution_mode` 모두에서 붙인다.

| 표면 | Java 계약 (Protrus 동일) |
| --- | --- |
| `GET /platform/shared-libs` · `list_shared_libs` | `{generation, libs[]}`; lib은 `{name, version, sha256, size, signerKeyId, signature}`(서명 없으면 null). text `Shared libs: N (generation G)` |
| `GET /platform/shared-libs/{name}` · `get_shared_lib` | StoredLib; 없으면 404 / `SHARED_LIB_NOT_FOUND` problem(`shared lib not found: {name}`, `name` 확장) |
| `POST /platform/shared-libs` (multipart) | 평행 `name`·`version`(+선택 `signerKeyId`·`signature`) field와 lib마다 `file` part = 한 bundle = 한 generation. 201 + view. 개수 불일치는 Java 문구의 `INVALID_ARGUMENT` |
| `deploy_shared_lib` | `name`·`version`·`bytesBase64` 필수(`<tool>: <field> is required`), Base64는 Java `Base64.getDecoder()`(padding 선택). 둘 다 protocol `INVALID_ARGUMENT`. text `Shared lib N V stored → generation G` |
| `DELETE /platform/shared-libs/{name}` · `remove_shared_lib` | 204 / view. 없으면 `SHARED_LIB_NOT_FOUND`. text `Shared lib N removed → generation G` |

- store 규칙: name당 활성 version 하나, 같은 `name+version+sha256`은 no-op(모두 no-op이면 generation 그대로), 같은
  `name+version`에 다른 bytes는 `STATE_CONFLICT`(`name`·`version` 확장), 새 version은 그 자리를 교체한다. name·version은
  `[A-Za-z0-9][A-Za-z0-9._-]*`, 빈 bytes는 `INVALID_ARGUMENT`. generation은 0에서 시작해 store를 바꾸는 deploy/remove마다
  1씩 오르고, 기동 시 저장된 lib이 있으면 1로 게시한다(Java `load`).
- 서명 gate: `gate.signature.shared-lib-required`(LIVE, 기본 false, bound)가 켜지면 lib마다 bytes에 대한 Ed25519
  서명을 요구한다. 실패는 `GATE_FAILED`(422) `promotion gate shared-lib-signature failed: <reason> — shared lib <name>`,
  reason은 Java의 `signature missing …`·`untrusted keyId=…`·`signature mismatch …`다. gate는 bundle 전체에 대해 store보다
  먼저 돈다.
- 권한: list/get은 `Read`(`READ`), deploy는 `DeploySharedLib`, remove는 `RemoveSharedLib`(둘 다 Java 기본
  action `CUSTOM`). 대상 module은 Java `McpTool` 기본값대로 `id` 인자다. 도구는 Java처럼 MCP가 켜지면 늘
  `tools/list`에 있고(config 도구 뒤, scope 도구 앞), store가 없는 embedder에서는 `STATE_CONFLICT` problem이다.
- I/O 실패는 Java `UncheckedIOException`처럼 MCP에서 code 없는 `isError` text다.

**non-parity**

| Java | Rust | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| lib은 native jar이고 generation이 parent-tier ClassLoader가 된다. 모든 module이 모든 jar를 보고, 실제 사용은 javac 파일 접근으로 관측한다 | lib은 interface를 export하는 Wasm component이고, module은 서명된 manifest에 쓸 lib을 이름으로 선언한다. 아래 「링크」 절 | lib을 쓰려면 manifest `dependencies`에 이름을 적어야 한다. 선언하지 않은 lib은 보이지 않는다 | `a_declared_shared_lib_is_bound_at_deploy_and_linked_into_each_request` |
| `SharedLibInvalidator`가 바뀐 jar를 쓴 module을 같은 revision 안에서 hot-swap rebind한다 | 아래 「무효화」 절대로 module을 **새 revision으로 재배포**한다(사용자 결정 ④). 실패하면 옛 revision이 sticky로 남는다 | module 이력에 lib 교체마다 revision이 하나 쌓인다 | `a_changed_shared_lib_rebinds_its_modules_and_a_failing_one_stays_sticky` |
| `module.shared-lib-dir` seed jar가 모든 generation에 합쳐진다 | seed가 없다(그 key는 JVM 전용 X) | generation의 활성 집합은 store뿐이다 | — |
| store가 bundle의 lib을 하나씩 저장하다 뒤 lib에서 실패하면 앞 lib만 남는다(generation은 그대로) | bundle 전체를 검사한 뒤에만 쓴다 | 거부된 bundle은 store를 바꾸지 않는다 | `malformed_input_is_rejected_and_a_rejected_bundle_writes_nothing` |
| 신뢰 key는 `gate.signature.keys`(Base64 X.509) | 같은 key(Java 형식, live) ∪ host 부트스트랩 `trusted_signers_hex`. module 배포와 같은 trust store다(설계 30 D8). 서명 형식(Base64 64-byte Ed25519)은 같다 | bootstrap signer도 신뢰된다 | `signature_gate_is_off_by_default_and_verifies_when_required` |
| 빈 `module.shared-lib-store-dir`는 `java.io.tmpdir/protean-shared-libs` | `<state_root>/shared-libs` | host 상태가 한 root 아래에 남고 host끼리 섞이지 않는다 | `shared_lib_store_is_mounted_and_its_signature_switch_is_live` |
| controller에 권한 검사가 없다 | REST 변경(deploy·remove)도 authorizer를 거친다(scope와 같다) | 거부되면 403 `FORBIDDEN` | `shared_lib_rest_changes_are_authorized_and_reads_are_not` |
| multipart 누락은 Spring 기본 오류 JSON, 크기 한도는 Spring 기본(file 1MB, request 10MB) | 같은 문구의 `INVALID_ARGUMENT` problem, request 한도 10 MiB(file 한도 없음) | 오류가 problem 형식이다 | `shared_lib_rest_follows_protean_shared_lib_admin` |

#### 링크

Java는 store의 모든 jar를 한 generation의 parent-tier ClassLoader로 묶어 모든 module에 주고, 매 (재)컴파일이 현재
generation에 묶인다. Wasm component는 import를 이름과 타입으로 선언하므로 Protrus는 lib을 **interface를 export하는
component**로 두고 module의 같은 이름 import에 연결한다(사용자 결정 2026-10-30).

- **선언**: 서명된 `ManifestV1.dependencies: [{name}]`(store lib 이름, 링크 순서). 비어 있으면 직렬화하지 않아 기존
  artifact digest가 바뀌지 않는다. 설계 03의 `{name, digest}` 원안은 **이름만**으로 바꿨다 — digest를 서명하면 lib을
  바꿀 때마다 module을 다시 서명해야 하고, Java처럼 store의 현재 lib에 묶이는 동작(그리고 3b-2의 eager rebind)이 불가능하다.
- **고정**: 배포(설치·갱신·rollback·reconcile, 승인은 pending 때 고정한 값) 때 서버가 선언된 이름마다 store의 현재
  bytes를 `shared-lib:<name>@<sha256>` generation으로 `dependency_generations`에 넣는다. 호출자가 record에 넣은 shared-lib
  generation은 버린다(서버 소유). store에 없으면 `dependency resolution failure: shared lib not found: <name>`, lib을 링크하지
  않는 배포(store를 붙이지 않은 embedder)는 `shared lib <name> cannot be linked: this deployment links no shared
  libs`로 거부한다. Java는 없는 class가 컴파일 실패로 gate에서 떨어진다.
- **보관**: store는 bytes를 `blobs/<sha256>`에도 둔다. 교체·삭제해도 blob은 남아 옛 generation에 묶인 module이 계속
  링크한다. 링크할 때 bytes가 digest와 다르면 거부한다. 아래 「무효화」의 GC가 아무도 쓰지 않는 blob을 지운다.
- **검사(배포 시)**: lib을 선언 순서대로 컴파일하고, 각 lib의 import가 host interface와 앞선 lib으로 채워지는지,
  export interface가 `protrus:` 이름공간이 아닌지, 두 lib이 같은 interface를 export하지 않는지, resource를 주고받지
  않는지 본다. 그다음 module이 lib에서 가져오는 함수마다 lib export와 **타입이 구조적으로 같은지** 비교한다(전달 함수는
  동적이라 wasmtime이 instantiate 때 검사하지 않는다). 실패하면 그 revision이 거부되고 옛 revision이 계속 서비스한다.
- **실행(요청마다)**: module과 같은 store에서 lib을 먼저 instantiate하고, export 함수를 linker에 같은 interface 이름으로
  전달(`call` + `post_return`)한 뒤 module을 instantiate한다. lib은 module의 store·fuel·deadline·host capability를 함께 쓴다
  (jar가 module ClassLoader 안에서 도는 것과 같다). host의 세 `execution_mode` 모두 링크한다: `async-wasm`은 host
  프로세스 안에서, `worker`·`oci`는 worker가 기동할 때 host의 `blobs` 디렉터리(`PROTRUS_WORKER_SHARED_LIB_DIRECTORY`,
  OCI는 같은 경로로 read-only mount)에서 자기 generation의 bytes만 읽어 digest를 검사한 뒤 링크한다. host도 launch 전에
  같은 검사를 한다. sync(`ComponentInvocation::with_shared_libs`)
  모두 지원한다. core-module `WasmBackend`는 링크하지 않는다(non-parity, core module은 이름 있는 interface가 없다).

| Java | Rust | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| 모든 jar가 모든 module에 보인다 | 선언한 lib만 링크한다 | manifest에 이름을 적는다 | `preflight_rejects_a_missing_lib_a_type_mismatch_and_a_host_namespace_export` |
| class 공유(객체 전달 포함) | 값 타입만 주고받는다. resource를 쓰는 lib은 거부한다 | lib API를 값 타입으로 설계한다 | 같은 테스트 |
| worker·container에 store bundle 전체를 HTTP로 밀어 넣고(`WorkerSharedLibPropagator`), 새 worker는 기동 시 seed한다 | worker는 module당 프로세스라 lib이 바뀌면 새 revision의 worker를 띄운다(사용자 결정 ④). bytes는 host `blobs` 디렉터리를 읽기 전용으로 읽는다(OCI는 mount). push 프로토콜은 없다 | 컨테이너에서 다른 lib의 bytes도 읽을 수 있다(lib은 비밀이 아니고 누구나 선언할 수 있는 공유 자원이다) | `a_worker_links_its_declared_shared_lib_and_a_change_relaunches_it`, `shared_libs_are_mounted_read_only_and_named_to_the_worker` |

#### 무효화

Java `SharedLibInvalidator`·`SharedLibUsageIndex`를 따른다.

- store가 바뀌면(deploy·remove) 교체된 lib(sha가 달라진 것)과 지워진 lib의 이전 generation을 listener에 알린다. 추가된
  lib과 bytes가 같은 새 version은 아무 module도 바꾸지 않으므로 알리지 않는다(Java `diff`).
- `module.shared-lib.eager-invalidation`(LIVE, 기본 true, 세 토폴로지에서 bound)이 켜져 있으면 그 lib **이름**을 쓰는
  active module마다(Java usage index처럼 sha 무관) 새 revision으로 재배포한다. 재배포가 store의 현재 bytes로 다시
  고정하고 검사를 거친다. 실패하면 옛 revision이 계속 서비스하고 `sticky_reason`이 남는다(Java Plan B). lib을 지워도
  허용되고(Java `remove`), 그 lib을 쓰던 module은 `shared lib not found`로 sticky가 된다. 결과마다 stderr
  `protrus_shared_lib_rebind`(`lib`, `module_id`, `outcome`)를 남긴다. 꺼져 있으면 module은 다음 배포까지 옛 bytes를 쓴다.
- 그다음, 그리고 기동 때 reconcile 뒤에 GC가 live lib과 설치된 module의 현재 record(active와 승인 대기,
  `ModuleStore::list_current`)가 쓰지 않는 blob을 지운다(Java `closeUnreferencedGenerations`).

| Java | Rust | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| in-process module은 같은 revision에서 hot-swap, worker는 `admin.redeploy` | 모든 module을 새 revision으로 재배포(drain·rollback 경로 그대로) | 교체마다 revision이 오른다 | `a_changed_shared_lib_rebinds_its_modules_and_a_failing_one_stays_sticky` |
| 추가된 jar도 worker로 밀어 넣는다 | 추가는 아무 module도 바꾸지 않는다(선언한 lib만 링크하므로) | — | `a_change_reports_replaced_and_removed_libs_but_not_additions` |

### 4.5 아직 구현하지 않은 Java 도구

Java `McpConfiguration`의 아래 도구는 Rust에 없다. 구현 전까지 호출하면 `UNKNOWN_TOOL`이고, 같은 이름에 다른
의미를 임시로 붙이지 않는다(AGENTS 4).

| Java 도구 | Java 의미 | Rust 현황 | 구현에 필요한 것 |
| --- | --- | --- | --- |
| `protean.get_module_source` | 서버의 Java source file map | — | 기술적 불가(§4 `.../source`). 유일한 제외 |

검증 조건: `tools/list`에 위 이름이 없고 호출이 `UNKNOWN_TOOL`이다.

`create-module` prompt는 Java controller/source input이 아니라 complete signed artifact deployment envelope을
안내한다. 이는 Protrus가 서버 컴파일이나 서버 서명을 제공하지 않는 [12 parity 결정](12-protean-parity-matrix.md)의
의도된 non-parity다.

MCP adapter는 current SDK 기능을 그대로 노출하지 않는다. `McpCompatibilityPolicy`가 protocol version, session
mode, enabled extensions, maximum replay buffer/message size를 고정한다. capability/extension이 미협상일 때
server는 notification/request를 조용히 보내지 않고 deterministic protocol error 또는 no-op semantics를 쓴다.

### 4.6 dispatcher 기능 (Java `McpDispatcher`)

Java dispatcher의 server-global 상태(log threshold, resource subscription, page size)는 `McpSessionStore`에 있다.
embedder는 `router_with_mcp_session_store`로 store를 쥐고 Java의 library primitive `emitLog`·`notifyResourceUpdated`에
해당하는 `emit_log`·`notify_resource_updated`를 부른다. 둘 다 Java `McpSessionRegistry.broadcast`처럼 **모든 session**의
stream(replay buffer 포함)으로 보낸다.

| method | 계약 |
| --- | --- |
| `tools/list`·`resources/list`·`resources/templates/list`·`prompts/list` | 완성된 목록을 `paginate`: `params.cursor` 다음부터 page size(기본 100, `set_page_size`, 0은 무시)만큼, 남으면 `nextCursor`. cursor는 10진 offset의 URL-safe Base64(padding 없음). 디코드·`Integer.parseInt` 실패나 음수는 `INVALID_ARGUMENT` `invalid cursor`, 끝을 넘는 offset은 빈 page |
| `logging/setLevel` | `level`을 대소문자 무시로 `debug…emergency`에서 찾는다. 결과 `{}`. 모르면 `unknown log level: <level|null>`. 기본 `info`. threshold 이상만 `notifications/message {level, logger?, data}` |
| `completion/complete` | params 없으면 `completion/complete: params required`. `ref/prompt`은 후보 없음, `ref/resource`는 uri가 `protean://modules/`로 시작하고 인자가 `id`일 때 활성 module id를 prefix로 골라 정렬·최대 100. 다른 ref type은 `unknown completion ref type: <type|null>`. 결과 `{completion: {values, total, hasMore: false}}` |
| `resources/subscribe`·`unsubscribe` | `uri` 필수(`<method>: uri required`), 멱등, 결과 `{}`. subscribe된 uri만 `notifications/resources/updated {uri}` |

`initialize`는 Java처럼 구현한 것만 알린다: `tools.listChanged: true`, `resources.subscribe`, `prompts`, `logging`,
`completions`.

**module 변경 알림.** `DeploymentService::add_change_listener`는 Java `ModulePlatform.addChangeListener`다. deploy(install·
update·rollback·propagation rebind 포함)·approve가 성공하면(같은 요청의 replay `Duplicate`는 제외), reject·uninstall이
성공하면 module id를 알린다. listener의 panic은 Java가 예외를 삼키듯 무시한다. `McpSessionStore::resource_update_bridge`는
Java `McpResourceUpdateBridge`로, 바뀐 module마다 `protean://modules`와 `protean://modules/{id}/versions`를 갱신 알림한다
(Java의 `.../source`는 §4 non-parity라 없다). 알림은 Tokio task 하나가 순서대로 보내므로 deploy 호출을 막지 않는다.
host 바이너리는 MCP가 켜진 세 `execution_mode` 모두에서 store 하나를 router(`McpMount::On`)와 bridge에 함께 쓴다.

**runtime tool 등록.** `McpTool` trait는 Java `McpTool`이다(name·description·inputSchema 필수, title·outputSchema·
annotations 선택, `action` 기본 `ControlAction::Custom`(`CUSTOM`), `target_module_id` 기본 `id` 인자).
`McpSessionStore::register_tool`은 Java `registerTool`처럼 이름으로 추가하거나 **built-in 도구까지** 교체하고,
`unregister_tool`은 있던 이름일 때만 지운다. 둘 다 모든 session에 `notifications/tools/list_changed`를 보낸다.
`tools/list`는 등록 도구를 built-in 목록 위에 겹친다(같은 이름은 그 자리에서 교체, 새 이름은 끝에). 호출은 Java
`callTool` 순서대로 권한(`PERMISSION_DENIED`의 `action`은 `ControlAction::java_name`) → `call`이며, 결과
`McpToolOutcome`은 `Result`(그대로), `Problem`(code problem), `Failure`(code 없는 `isError` text),
`InvalidParams`(protocol `INVALID_ARGUMENT`)로 Java의 `McpToolResult`·`ProteanException`·`RuntimeException`·
`McpException`에 대응한다.

**progress·cancel.** Java `McpHttpController`처럼 `_meta.progressToken`이 있는 `tools/call`은 SSE stream으로 답한다:
`notifications/progress {progressToken, progress, total?, message?}`를 보낸 뒤 마지막 event가 응답이다. version·session
검사는 stream을 열기 전에 한다. id가 있는 모든 요청은 `<session|null>|<id>` 키로 in-flight에 등록되고,
`notifications/cancelled {requestId, reason?}`가 그 요청을 취소한다(모르는 id는 무시, reason 기본 `client cancelled`).
취소된 호출은 다음 checkpoint에서 code 없는 `isError` `Request cancelled: <reason>`으로 끝난다. stdio host는 stream의
event를 한 줄씩 쓴다. 등록 도구는 `McpCallContext`의 `report_progress`·`is_cancelled`·`meta`를 쓴다.

deploy 계열 도구(deploy·update·patch·reload)는 Java `report(++step, 0, stage)`처럼 단계를 보낸다. **non-parity**(사용자
결정 2026-10-29): 단계 이름은 Java의 컴파일 단계가 아니라 Rust의 실제 단계 `gates (signature/capability)` →
`prepare` → `verification` → `active (ACTIVE)`(승인 대기면 `awaiting approval (PENDING_APPROVAL)`)이다. 취소는 Java처럼
모든 단계가 아니라 **옛 revision이 계속 서비스하는 지점**(gates·prepare·verification 직전)에서만 받는다. prepare 뒤의
취소는 실패한 후보와 같은 경로로 후보를 내리고, 서비스 중인 revision에 sticky 사유를 남기지 않는다. 활성화 뒤에는
취소가 효과가 없다.

**schema 검사.** Java `callTool` 순서를 따른다: `mcp.strict-schema`(LIVE, 기본 false, host가 MCP store에 bound)가 켜지면
권한보다 먼저 인자(`{}` 대입)를 `inputSchema`로 검증해 `INVALID_ARGUMENT` `arguments violate inputSchema: <위반; …>`를
낸다. 성공 결과는 `outputSchema`를 선언한 도구에 한해 늘 검사한다: 꺼져 있으면 Java `outputSchemaViolation`(object인지,
top-level `required`), 켜져 있으면 draft 2020-12 전체 검증. 위반은 `OUTPUT_SCHEMA_VIOLATION`
`output schema violation: <위반>`이다. 검증기는 `jsonschema` crate(네트워크·파일 resolver 없이)로, 사용자 결정에 따라
Java의 networknt 대신 넣었다. 위반 문구는 networknt처럼 JSON 경로(`$.a.0.b: …`)로 시작하지만 나머지 문장은 검증기
고유다(non-parity). **non-parity**: `config.set`의 `tier`·`reason`과 `list_runtimes`의 `scope`는 null을 보내는데 Java
schema는 `string`만 선언해 Java strict 모드에서 자기 결과가 거부된다. Rust는 `["string","null"]`로 고쳤다
(`strict_schema_checks_input_and_accepts_every_built_in_tools_own_output`).

**protected resource metadata.** Java `McpProtectedResourceMetadataController`(RFC 9728)다. `mcp.authorization.resource`가
`false` 아닌 값으로 설정되면 세 `execution_mode` 모두 `GET /.well-known/oauth-protected-resource`를 마운트한다(MCP
켜짐과 무관, Java와 같다). 본문은 `resource` 뒤에 비어 있지 않은 `authorization_servers`·`scopes_supported`·
`bearer_methods_supported`만 Java 순서로 싣고, 세 목록은 LIVE로 요청마다 읽는다. `bearer-methods-supported` 기본값은
Java 필드처럼 `["header"]`다(설계 30 표의 `[]`는 오류였다).

## 5. debug

Protean의 `debug.*` tools는 JDI로 JVM에 붙어 breakpoint·evaluate·redefine을 한다. Java에서도 도구는 늘 등록되고
실행은 `protean.mcp.debug.enabled`(기본 off)가 막으며, 켤지는 소비자가 정한다. Protrus는 JVM이 없어 JDI 의미가
성립하지 않는다(기술적 불가 — `mcp.debug.*` 키가 설계 30에서 `jvm`으로 분류된 이유). 그러나 디버그 기능 자체는
제외가 아니라 **순차 구현 대상**이다: Wasm trap/backtrace·source map·worker 상태·bounded snapshot부터 Java처럼
도구 등록과 실행 gate(`mcp.debug.enabled`)를 나누어 이식하고, evaluate·redefine에 해당하는 기능은 Wasm 런타임이
제공하는 수단을 조사해 같은 순서로 붙인다. 노출 여부는 Java와 같이 소비자의 설정과 authorizer가 정한다.

### 5.1 1단계: guest trap (사용자 결정 2026-10-30)

- **포착**: in-process component 호출(async·sync)이 trap으로 끝나면, 오류를 문자열로 바꾸기 전에 wasmtime `Trap`과
  `WasmBacktrace`를 꺼내 `TraceStore`의 `TrapStore`(host당 최근 256개)에 `{seq, moduleId, revision, epochMillis, trap,
  frames}`로 남긴다. frame은 안쪽부터 `{index, module, function(이름 없으면 func[N]), offset, file, line}`이다.
  engine은 `wasm_backtrace_details`를 켜서 module에 DWARF가 있으면 file:line을 싣는다. file은 **파일 이름만** 남긴다
  (설계 08: build machine 경로를 내보내지 않는다). epoch interrupt(취소·deadline)는 host가 일으킨 것이라 기록하지 않는다.
  관찰은 요청 DB finalizer보다 먼저 한다(finalizer 실패가 trap을 가리지 않게).
- **도구**: Java처럼 MCP가 켜지면 늘 `tools/list`에 있다(scope 도구 뒤). 뜻이 맞는 것만 Java 이름을 쓴다.

| tool | 인자 | 결과 | Java 대응 |
| --- | --- | --- | --- |
| `debug.frames` | `id`(필수) | module의 마지막 trap `{frames[], trap, revision}`(없으면 빈 frames·null) | `debug.frames`(멈춘 thread의 stack) |
| `debug.await_stop` | `id`(필수), `timeoutMs`(기본 10000) | 호출 뒤 그 module의 **다음** trap `{stopped:true, trap, revision, frames}` 또는 `{stopped:false}`(`No stop (timeout)`) | `debug.await_stop`(다음 breakpoint/step 정지) |
| `debug.traps` | `id`(선택), `limit`(기본 20) | 최근 trap, 최신 먼저 `{traps[]}` | 없음(Wasm 전용) |

- **gate**: `mcp.debug.enabled`(RESTART_CONDITIONAL, 기본 false)를 host가 기동 때 읽어 `DebugSurface`에 싣고
  (`DebugSurface::set_enabled`가 Java `DebugSurfaceState`처럼 실행 중 전환), 꺼져 있거나 surface가 없으면(Java의 null
  state) strict-schema 검사와 authorizer **전에** `DEBUG_DISABLED` problem
  `debug surface disabled (protean.mcp.debug.enabled=false)`로 끝낸다. 켜져 있으면 authorizer에 `ControlAction::Debug`
  (`DEBUG`)를 묻는다. 필수 인자 누락은 Java `str(args, key)`처럼 protocol `INVALID_ARGUMENT`
  `missing required argument: <key>`다. annotation은 Java `OBSERVE`(readOnly·idempotent, openWorld false).
- **범위**: host 바이너리는 세 모드 모두 surface를 붙인다. `async-wasm`은 같은 프로세스에서 trap을 잡는다(사용자 결정 ③).
- **worker·OCI 전달** (사용자 결정 2026-11-01: 응답 헤더): worker 바이너리는 호출이 guest trap으로 끝나면 자기 500
  응답에 private 헤더 `x-protrus-guest-trap`(URL-safe base64 JSON `{trap, frames}`)을 싣는다. 헤더는 4096 byte 이하로
  묶고, 넘으면 바깥 frame부터 버린다(gateway 헤더 한도, 예: Node 기본 16 KiB). guest가 정상 응답에 같은 이름의 헤더를
  넣으면 worker가 지운다. host `WorkerHttpProxy`는 그 헤더를 **항상** 떼어 내고, `record_traps_into`로 받은 `TrapStore`에
  proxy가 아는 module id·revision과 host 시각으로 기록한다. 깨진 값은 기록하지 않는다. OCI는 같은 worker 바이너리와
  gateway를 거친다. 새 control 채널은 없다. 2026-11-01 이전에는 `worker`·`oci` 모드에서 debug 도구가 늘 `DEBUG_DISABLED`였다.
  검증: `a_worker_reports_its_guest_trap_to_the_host_proxy`(실제 worker 프로세스),
  `proxy_records_a_reported_guest_trap_and_never_forwards_the_header`,
  `a_guest_trap_report_fits_the_header_bound_keeping_inner_frames`.

**non-parity**

| Java | Rust | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| JDI 12개 도구(attach·launch·set_breakpoint·continue·step·get_variables·evaluate·redefine·terminate·list_sessions 포함) | §5.1은 trap 3개. 대화형 도구는 wasmtime 50의 guest debug로 §5.3에서 더한다(evaluate·redefine·attach 제외) | §5.3 참고 | `debug_tools_are_gated_first_then_read_the_guest_traps` |
| `debug.frames`·`await_stop`은 `sessionId`로 세션을 고른다. `targetModuleId`는 null | `sessionId`면 §5.3 session, `id`면 그 module의 trap(authorizer target은 그 id) | trap은 session 없이 module로 본다 | 같은 테스트 |
| frame은 `{index, className, method, line}` | `{index, module, function, offset, file, line}` | Wasm에는 class가 없다 | `a_guest_trap_keeps_its_code_and_named_frames` |
| `tools/list` 순서는 HashMap 순서(2026-10-30 jar 실측: 정해진 순서 없음) | 등록 순서(module → trace → config → shared-lib → scope → debug) | 순서에 기대지 않는다 | `mcp_module_tools_follow_the_protean_contract` |

### 5.3 2단계: 대화형 debug session (사용자 결정 2026-11-02)

wasmtime 50의 guest debug(`Config::guest_debug`, store별 breakpoint·single-step, 멈춘 frame의 local 읽기,
`DebugHandler`)를 쓴다. 범위는 in-process async component(ABI 1과 ABI 2 stream)다. worker·OCI는 §5.4의
debug channel로 같은 session을 worker 안에서 연다. ABI 2 stream host는 deadline을 절대 시각으로 받으므로, 멈춘 시간만큼 그 시각을 뒤로 민다
(`a_debug_session_stops_an_abi_2_stream_component_without_spending_its_stream_deadline`).

- **session**: `debug.launch{id}`가 배포된 module 하나에 session을 연다(module당 하나).
  Java launch는 deploy 입력으로 JDWP worker에 재배포하지만, Rust는 요청마다 engine·store를 새로 만들므로 재배포가
  필요 없다: session이 있는 module의 **새** 요청은 `guest_debug` engine으로 컴파일되고(비용은 debug 중인 module만
  치른다) store에 session handler와 breakpoint가 걸린다. 진행 중이던 요청에는 걸리지 않는다. `debug.terminate`는
  멈춘 요청을 모두 continue로 풀고 session을 지운다. `debug.attach`(host:port)는 대응이 없어 등록하지 않는다.
- **breakpoint 위치**: `{file, line}`(DWARF), `{function}`(name section 이름 또는 `func[N]`, 그 함수의 첫 명령),
  `{offset}`(core module 기준 byte offset, `debug.frames`·`debug.traps`의 `offset`과 같은 단위) 중 하나. Java처럼
  `line`을 먼저 보고(`line`이 있으면 `file` 필수), 없으면 `function`, 그다음 `offset`이다. 명령 경계가 아니면
  wasmtime이 다음 명령으로 옮긴다.
- **DWARF**: wasmtime은 PC→소스 변환을 공개하지 않아 Protrus가 core module의 `.debug_*` section을 `gimli`(wasmtime과
  같은 0.33)로 읽는다. Wasm DWARF 주소는 code section 내용 기준이라 code section 시작 offset을 더해 module PC로 바꾼다.
  `file`은 파일 이름이나 경로 끝부분으로 맞추고, 그 줄의 statement 행이 이어지는 구간마다 첫 PC에 breakpoint를 건다.
  frame의 `file`은 파일 이름만 싣는다(설계 08). 맞는 줄이 없거나 DWARF가 없으면 breakpoint는 걸리지 않는다(resolution은
  각 요청이 instantiate된 뒤라 set_breakpoint 시점에는 module bytes가 없다).
- **멈춤**: breakpoint에 걸리면 handler가 그 자리의 frame(안쪽부터 `{index, module, function, offset}`)과 frame마다
  local 값을 snapshot으로 남기고(DWARF가 있으면 frame에 `file`·`line`), continue·step 명령을 기다린다. 기다리는 동안 요청 deadline은 흐르지 않고
  (멈춘 시간을 뺀다. ABI 2는 stream 읽기의 deadline도 같다), fuel은 wasm이 돌지 않아 줄지 않는다. 멈춘 채 `mcp.debug.session-idle-timeout`(기본 `PT30M`,
  기동 때 읽음)을 넘으면 handler가 스스로 continue한다. 한 session에 여러 요청이 멈추면 먼저 멈춘 것이 현재 stop이고,
  continue·step은 현재 stop에 작용한다.
- **step**: DWARF가 있으면 Java처럼 줄 단위다. `over`=같은 frame에서 줄이 바뀌거나 return한 곳, `into`=그것 또는
  callee의 첫 줄, `out`=return한 곳. 줄 정보가 없는 명령(예: DWARF 없는 adapter)은 지나친다. DWARF가 없으면 명령
  단위(`into`=다음 명령, `over`=깊이가 같거나 얕아진 다음 명령, `out`=깊이가 얕아진 다음 명령). single-step 사건마다는
  깊이와 맨 안쪽 위치만 보고, frame·local은 실제로 멈출 때만 읽는다.

| tool | 인자 | 결과 | Java 대응 |
| --- | --- | --- | --- |
| `debug.list_sessions` | 없음 | `{sessions:[{sessionId, vmName, idleMs, paused, lastStop}]}`, `vmName`은 module id, `lastStop`은 `function+0x<offset>` | 같다(`owner` 없음) |
| `debug.launch` | `id` | `{sessionId, vmName, moduleId}`, text `debug-launch: <id> → session <sessionId>` | 같은 이름(입력은 deploy 입력 대신 배포된 module id, `workerPort`·`jdwpPort`·`paths` 없음) |
| `debug.set_breakpoint` | `sessionId`, `file`+`line`, `function`, 또는 `offset`(+`module`) | text `Breakpoint set` | `{sessionId, className, line}` |
| `debug.continue` | `sessionId` | `Resumed` | 같다 |
| `debug.step` | `sessionId`, `depth`(`over`·`into`·`out`, 기본 `over`) | `{depth}` | 같다(명령 단위) |
| `debug.await_stop` | `sessionId` 또는 `id`, `timeoutMs` | `sessionId`: 다음 stop `{stopped, moduleId, revision, function, offset, file, line, frames}` / `id`: §5.1 trap | `{stopped, className, method, line, threadId}` |
| `debug.frames` | `sessionId` 또는 `id` | `sessionId`: 현재 stop의 frame / `id`: §5.1 | 같은 이름 |
| `debug.get_variables` | `sessionId`, `frame`(기본 0) | `{local0: "21", …}` (Wasm local은 이름이 없다) | 같다(이름은 `-g` 대신 index) |
| `debug.terminate` | `sessionId` | `Session terminated` | 같다 |

모든 도구는 §5.1의 gate(`mcp.debug.enabled`)와 `ControlAction::Debug` 권한을 따른다. authorizer target은 Java
`targetModuleId`처럼 `launch`와 trap 도구는 `id`, session 도구는 없음(null)이다. 필수 인자 누락과 잘못된 `depth`는
protocol `INVALID_ARGUMENT`이고, 없는 session(`no debug session: <id>`)과 멈춰 있지 않은 session에 대한
continue·step·frames·get_variables(`thread is not in a stopped state`)는 Java `IllegalStateException`처럼 code 없는
도구 오류(`isError`)다. 이미 session이 있는 module의 launch는 `module <id> already has debug session <sessionId>`,
session backend를 붙이지 않은 surface(host 바이너리 밖의 embedder)는 `interactive debug sessions are not available in this execution mode`다.
host 바이너리는 세 topology 모두 붙인다(worker·OCI는 §5.4).

**non-parity**

| Java | Rust | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| `debug.evaluate`(임의 Java 식), `debug.redefine`(class 교체), `debug.attach`(JDWP host:port) | 미등록 | 식 평가 대신 `get_variables`로 local을 본다. 고친 코드는 새 revision으로 배포한다 | `debug_session_tools_follow_protean_debug_tools` |
| breakpoint는 `className:line` | `file:line`(DWARF), `function`, `offset` | class 대신 소스 파일 이름. DWARF 없는 module은 함수나 offset으로 준다 | `a_debug_session_stops_at_a_source_line_and_steps_by_line`, `a_debug_session_stops_a_request_at_a_function_breakpoint_and_resumes_it` |
| step은 줄 단위 | DWARF가 있으면 줄 단위, 없으면 명령 단위 | DWARF 없이 빌드한 module은 step 한 번이 Wasm 명령 하나다 | `steps_go_by_line_with_dwarf_and_by_instruction_without` |
| 없는 줄은 `line has no executable location` 오류 | breakpoint를 받아 두고 요청마다 맞춰 본다(맞는 줄이 없으면 걸리지 않음) | 잘못된 줄은 오류 대신 멈추지 않는 것으로 드러난다 | `the_line_table_maps_pcs_to_lines_and_lines_to_their_first_pcs` |
| variable은 이름→값 | `local<N>`→값 | 값만 보고 이름은 소스로 맞춘다 | 같은 테스트 |
| 한 session에 여러 VM thread가 멈출 수 있고 `threadId`로 구분 | 멈춘 요청은 순서대로 쌓이고 가장 먼저 멈춘 것이 현재 stop | 동시에 멈춘 요청은 하나씩 다룬다 | `a_session_reports_each_stop_once_and_resumes_the_oldest_first` |

### 5.4 worker·OCI의 대화형 session (2026-11-05 결정)

Java `debug.launch`는 JDWP를 켠 **전용 worker JVM**을 띄워 module을 재배포하고 그 경로를 넘겨받는다
(`WorkerProcessIsolation.launchDebugWorker`: pool 밖, `ReverseProxy.repoint`, `priorPorts` 보관, 종료 때 복원).
JDWP는 JVM을 띄울 때만 켤 수 있어서다. container 모드에는 debug-launch가 없다(`SCENARIO-container-mcp.md`의
"no debug-launch across the container boundary"). Protrus worker는 §5.3처럼 요청마다 store를 새로 만들므로 module의
**지금 worker**가 session을 연다. 재배포·경로 넘겨받기가 없다.

- **channel**: worker HTTP listener의 `POST /__admin/debug`. `/__admin/mutation`과 같은 `X-Protean-Bridge-Ts`·
  `-Nonce`·`-Sig`(HMAC-SHA256, ±30s, nonce 재사용 거부)로 서명한다. OCI는 기존 control secret
  (`/etc/protrus/control-secret`)을 쓰고 gateway를 거친다. process worker는 host가 spawn마다 32 byte secret을 새로 만들어
  control socket 옆 owner-only 파일(`<socket>.debug-secret`, 0600)에 두고 `PROTRUS_WORKER_CONTROL_SECRET_FILE`로
  알린다. 파일은 socket과 함께 지운다. process worker는 이 secret으로 debug channel만 열고 HTTP mutation은 열지 않는다
  (lifecycle은 계속 socket).
- **명령**(JSON `op`): `launch{moduleId, idleTimeoutMs}`·`set_breakpoint{sessionId, breakpoint}`·
  `resume{sessionId, resume: continue|over|into|out}`·`await_stop{sessionId, timeoutMs}`·`current`·`status`·`terminate`.
  worker는 자기 `DebugSessions`로 실행하고(`serve_worker_debug`), stop은 frame과 local을 함께 돌려준다. worker가 모르는
  session은 `missing`이다. 다른 module의 launch는 400이다.
- **host relay**(`WorkerDebugRelay`): session id는 host가 `worker-<n>`으로 정하고 (module, revision, worker session)을
  기억한다. launch는 module의 지금 revision worker로 보낸다(배포되지 않았거나 worker가 없으면
  `module <id> has no running worker`). worker가 사라졌거나(재배포·uninstall·crash) session을 모르면 session은 끝난다:
  `debug session <id> ended: the worker of module <id> is gone`, 그 뒤로는 `no debug session: <id>`.
  `await_stop`은 `timeoutMs`+10s, 나머지 명령은 10s를 기다린다.
- **debug 중인 module**(Java `DebugRouteRegistry`): launch가 proxy에 module을 표시하고 terminate·종료가 지운다. 표시된
  module의 요청은 `module.request-timeout-ms` watchdog을 건너뛰고, proxy는 worker 응답을 시간 제한 없이 기다린다
  (breakpoint가 요청을 붙잡으므로). worker 안의 요청 deadline(30s)은 §5.3처럼 멈춘 시간을 빼고, 멈춘 채
  `mcp.debug.session-idle-timeout`(launch가 worker에 전달)을 넘으면 스스로 continue한다.

**non-parity**

| Java | Rust | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| worker debug-launch는 deploy 입력으로 전용 JDWP worker를 띄우고 경로를 넘겨받는다(결과에 `workerPort`·`jdwpPort`·`paths`) | 배포된 module의 지금 worker가 session을 연다. 결과는 §5.3과 같은 `{sessionId, vmName, moduleId}` | 재배포 없이 바로 멈춘다. debug 중에도 같은 worker가 다른 요청을 받는다(멈춘 요청만 붙잡힌다) | `a_worker_debug_session_stops_a_request_in_the_worker_and_skips_the_request_timeout` |
| container 모드에는 debug-launch가 없다 | OCI worker도 같은 channel로 session을 연다(gateway 경유) | container module도 debug할 수 있다(강화) | 같은 channel 테스트: `a_debug_command_is_signed_with_the_control_secret_and_needs_one` |
| debug worker는 session 동안 유지되고 종료 때 원래 port로 복원 | session은 그 worker의 수명을 따른다. 재배포·crash면 session이 끝난다 | 새 revision을 debug하려면 다시 launch한다 | 위 worker 테스트의 uninstall 단계 |

migration note: Java의 `debug.launch{files|manifest, id, version, isolationMode}`는 먼저 `protean.deploy_module`로
배포한 뒤 `debug.launch{id}`로 옮긴다(§5.3과 같다).

## 6. acceptance tests

1. initialize/session header, stateless POST, missing/unknown session, unsupported version을 구분한다.
2. disconnect 후 Last-Event-ID replay가 ordered/no duplicate이며 buffer eviction은 explicit re-sync를 요구한다.
3. subscription 없는 session에는 resource update가 전달되지 않는다.
4. progress/cancel/meta, pagination malformed cursor, schema violation, output schema violation이 stable error를 낸다.
5. server→client request timeout/shutdown이 pending future를 leak하지 않는다.
6. debug tool이 exposed-but-disabled일 때 execution을 허용하지 않고 secret/runtime internals를 반환하지 않는다.
