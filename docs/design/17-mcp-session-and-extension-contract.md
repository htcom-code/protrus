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
지원하며, read-only resources/prompts 기본 catalog도 제공한다. stdio, authorization metadata,
subscriptions, progress/cancel은 아직 노출하지 않는다. 명시된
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
| subscriptions | session별 subscribed URI만 resources/updated notification 수신 |
| prompts | create-module prompt catalog/get |
| completion | module id template argument prefix completion, bounded result |
| progress/cancel/meta | operation stage progress, cooperative cancellation registry, request/result metadata propagation |
| logging | negotiated level과 server notification; secret redaction |

현재 resources slice는 Java `McpResources`의 static `protean://modules`와 durable
`protean://modules/{id}/versions`, `protean://modules/{id}/routes` templates를 이식한다. Java source
resource는 server-side Java source file map을 반환하지만 Protrus artifact의 `component.wasm`는 source로
역변환할 수 없고 그 의미를 갖지 않는다. 따라서 `.../source`는 **non-parity**로 공개하지 않는다. Trace
resource도 MCP source에 `TraceStore` snapshot authority가 주입되는 시점까지 공개하지 않는다. 사용자 영향은
MCP client가 source/traces 대신 기존 `/platform` diagnostics surface를 사용해야 한다는 점이며, 이후 노출은
source authority·snapshot size limit·authorization 검증을 포함한 별도 contract test를 전제로 한다. trace store는
§4.2 도구로 MCP에 닿았지만 `protean://traces` resource는 아직 이 조건(크기 제한 계약)을 채우지 않아 공개하지 않는다.

### 4.1 module tools

Protean `mcp/tools`의 module 도구를 같은 이름·인자 이름으로 이식한다. 대상 module은 Java처럼 `id`로 받는다.

| tool | 인자 | 결과 | 권한(problem `action`) |
| --- | --- | --- | --- |
| `protean.list_modules` | — | `{modules}` | 검사 없음 (`READ`) |
| `protean.get_module` | `id` | ModuleStatus | 검사 없음 (`READ`) |
| `protean.module_versions` | `id` | `{versions}` | 검사 없음 (`READ`) |
| `protean.deploy_module` | signed artifact envelope | ModuleStatus | `Deploy` (`DEPLOY`) |
| `protean.update_module` | signed artifact envelope | ModuleStatus | `Deploy` (`UPDATE`) |
| `protean.patch_module` | `id` + signed patch envelope | ModuleStatus | `Deploy` (`UPDATE`) |
| `protean.reload_module_resources` | `id` + signed patch envelope | ModuleStatus | `Deploy` (`UPDATE`) |
| `protean.rollback_module` | `id`, `version` | ModuleStatus | `Rollback` (`UPDATE`) |
| `protean.uninstall_module` | `id` | text | `Uninstall` (`DELETE`) |
| `protean.approve_module` | `id`, `approver` | ModuleStatus | `Approve` (`APPROVE`) |
| `protean.reject_module` | `id`, `approver` | text | `Reject` (`APPROVE`) |

오류는 Java `McpDispatcher`의 세 갈래를 따른다. 필수 인자가 없거나 비어 있으면(absent·null·blank가 같은
경우) JSON-RPC `-32602` `[INVALID_ARGUMENT] <tool>: <field> is required`와 `error.data` problem을 낸다.
권한 거부는 tool result `PERMISSION_DENIED` problem(`action`, `tool` 확장), 대상이 없으면
`MODULE_NOT_FOUND` problem(`moduleId` 확장)이다. 그 밖의 도메인 실패는 code 없는 `isError` text다.
get·versions·update·patch·reload·uninstall은 Java처럼 실행 전에 존재를 확인하고, approve·reject·rollback은 domain 실패로
돌려준다. module id 형식이 틀리면 Java에서 조회가 비는 것과 같게 `MODULE_NOT_FOUND`로 답한다.

patch·reload는 REST `PATCH /platform/modules/{id}`·`POST .../reload-resources`와 같은 검사 함수(`prepare_patch`)를
쓴다. signed candidate가 저장된 base artifact에 delta를 적용한 결과와 정확히 같아야 하고, reload는 `resources/`
아래 경로만 바꿀 수 있다. 이 검사 실패는 Java에서 overlay 실패가 그렇듯 code 없는 `isError` text다(존재하지
않는 module만 `MODULE_NOT_FOUND`). envelope 자체가 역직렬화되지 않거나 route가 틀리면 deploy처럼
`INVALID_ARGUMENT` protocol error다. 같은 정리로 REST PATCH·reload-resources도 `PUT`처럼 `Deploy` 권한을
거친다 — 이전에는 authorizer를 건너뛰어 deploy가 거부된 principal도 patch로 새 revision을 올릴 수 있었다.

**non-parity**

| 항목 | Protean | Protrus | 사용자 영향·migration |
| --- | --- | --- | --- |
| deploy/update 입력 | `files[]` 또는 `manifest` source | REST `POST`/`PUT /platform/modules`와 같은 signed artifact envelope | 서버 컴파일·서명이 없다는 [12](12-protean-parity-matrix.md) 결정의 연장. agent는 서명된 artifact를 만들어 보낸다 |
| patch/reload 입력 | `id`, `version`, `files[]{kind, filename, content, base64}`, `removeFiles` | `id` + REST PATCH body(`base_digest`, `add_or_replace` path→bytes, `remove`, `version`, 결과 `signed_artifact` 등) | 서버가 서명하지 않으므로 delta만으로는 배포물을 만들 수 없다. agent는 delta와 그 결과를 서명한 artifact를 함께 보낸다. `files[]`의 FQCN 유도·`kind`는 Java 소스 개념이라 없다 |
| reload 의미 | 컨텍스트 재구성 없이 classpath resource를 제자리 교체 | `resources/`만 바뀐 새 revision을 활성화 | REST와 같다([24](24-http-admin-route-parity.md)). 결과는 새 revision이며 rollback 대상이 된다 |
| rollback `version` | history의 version label | revision 번호(문자열·숫자). `get_module`·`module_versions`의 `version`이 그 값 | REST `?version=`과 같다. 숫자가 아니면 `INVALID_ARGUMENT` |
| `module_versions` 항목 | `ModuleVersion{seq, version, savedAtMillis, desiredState}` | REST `/versions`와 같은 ModuleStatus | `version`·`desiredState`는 같은 이름. `seq`·`savedAtMillis`는 store가 시각을 기록하지 않아 없다 |
| READ 권한 | authorizer가 `READ`를 판정 | `ControlAction`에 read가 없어 검사하지 않음 | REST GET과 같다. read 권한 분리는 host authz 설계 때 함께 다룬다 |
| update 권한 | `UPDATE` | `ControlAction::Deploy`(REST `PUT`과 같음). problem의 `action`은 Java 이름 `UPDATE` | 거부 사유 문자열은 같다 |

이 PR 이전의 `protean.uninstall_module`은 `module_id`를 받았다. Java와 같게 `id`로 바꿨으며 `module_id`는
별칭으로 남기지 않는다(AGENTS 4).

### 4.2 trace tools

`protean.query_traces`·`protean.module_metrics`는 Java `QueryTracesTool`·`ModuleMetricsTool`의 이름·인자·결과를
따르며, `with_trace_surface`가 붙인 `/platform/traces*`와 **같은** `TraceStore`·`TraceMetrics`를 읽는다. 그래서
`trace.*` 설정 키(설계 30)가 REST와 MCP에 함께 적용된다. 둘 다 read라 Rust에서는 권한 검사를 하지 않는다(§4.1).

| tool | 인자 | 결과 |
| --- | --- | --- |
| `protean.query_traces` | `moduleId`, `errorsOnly`, `status`, `minLatencyMs`, `since`, `beforeSeq`, `limit` (모두 선택) | `{enabled, traces[]}` newest-first |
| `protean.module_metrics` | `moduleId` (선택) | `{enabled, metrics[]}` |

- `limit`은 기본 50, 최대 500, 0 이하는 기본값이다. 인자 해석은 Jackson과 같다: 정수 필터는 JSON number만 읽고
  (문자열은 미설정), `errorsOnly`는 `true`·0 아닌 수·문자열 `"true"`, 빈 `moduleId`는 미설정이다.
- 음수 하한(`minLatencyMs`·`since`)은 아무것도 거르지 않고, 음수 `beforeSeq`나 HTTP status 범위 밖의 `status`는
  Java의 signed 비교처럼 아무것도 고르지 않는다.
- `enabled`는 항상 있다. `query_traces`는 `trace.enabled`, `module_metrics`는 Java `TraceMetrics.enabled()`처럼
  `trace.enabled && trace.metrics.enabled`이다. 꺼져 있으면 빈 배열과 Java와 같은 안내 text를 돌려준다.

**non-parity**: Java는 `TraceStore` bean이 항상 있어 MCP가 켜지면 두 도구를 늘 등록한다. Rust는 router에
trace surface가 붙었을 때만(`with_trace_surface`) `tools/list`에 넣는다. host 바이너리는 모든 `execution_mode`에서
붙이므로 운영자에게는 차이가 없고, trace surface 없이 `router_with_mcp`만 쓰는 embedder에게는 두 도구가
`UNKNOWN_TOOL`이다. 읽을 store가 없는데 늘 빈 결과를 내는 도구를 공개하지 않기 위한 선택이며, `config.*`가 설정
레지스트리 유무를 따르는 것과 같은 규칙이다.

### 4.3 등록하지 않는 Java 도구

Java `McpConfiguration`의 아래 도구는 Rust 플랫폼에 같은 개념이나 그 개념을 노출하는 control-plane 표면이 없어
등록하지 않는다. 이름을 비워 두는 것이 계약이다 — 호출하면 `UNKNOWN_TOOL`이고, 같은 이름의 대체 의미로 공개하지
않는다(AGENTS 4). 각 행의 "노출 조건"이 채워질 때 별도 contract와 함께 연다.

| Java 도구 | Java 의미 | Rust 현황 | 노출 조건 |
| --- | --- | --- | --- |
| `protean.deploy_shared_lib`, `list_shared_libs`, `get_shared_lib`, `remove_shared_lib` | `SharedLibStore`에 native jar(Base64)를 올리고 parent-tier ClassLoader generation을 게시 | jar·parent ClassLoader가 없다. 공유 코드는 WIT package/interface와 library module generation으로 대체한다([12](12-protean-parity-matrix.md) "shared-lib generation: 이식(ABI로 대체)", "LIBRARY typed sharing: 대체"). core의 `GenerationRegistry`는 in-process 의존 추적이며 바이트 저장소·게시 API가 아니다. REST `/platform/shared-libs`도 없다 | 서명된 library artifact 게시 계약이 생기면 그 계약 위에 새 도구로 설계한다. jar 업로드 의미로는 열지 않는다 |
| `protean.scope_list`, `scope_get`, `scope_create`, `scope_open`, `scope_close`, `scope_detach`, `scope_destroy` | `ScopeAdminService`(auto-provision 켜짐)의 scope CRUD. 꺼져 있으면 `STATE_CONFLICT` | DB scope는 이식 대상이지만([29](29-db-scope-provisioning-contract.md)) host 라이브러리 연산 `open/detach/destroy_database_scope`만 있다. `ScopeView{name, state, dialectId, modules}` 목록·조회, `create`·`close` 의미, REST `/platform/scopes`가 없고, 이 연산은 `protrus-web`의 `ControlPlaneSource`에서 닿지 않는다 | 설계 29가 미룬 `/platform/scopes` REST 계약(상태 모델·destroy 확인·권한)을 먼저 정하고, MCP는 그 위에 같은 이름으로 붙인다 |
| `protean.list_runtimes` | `ModulePlatform.runtimes()`: runtime별 `runtimeId·mode·scope·state(LIVE/RETIRING)·sinceEpochMs·moduleIds`, 아무 module도 없는 warm runtime 포함 | module별 `runtime_id`만 있다(`ModuleStatus.runtimeId`). runtime 목록·상태·시작 시각을 가진 registry와 REST `GET /platform/runtimes`가 없다([08](08-control-plane-contract.md)에는 계획만 있다) | backend가 runtime registry를 노출하면 REST와 함께 연다. 활성 module을 `runtimeId`로 묶어 흉내 내지 않는다 — 빈 runtime과 RETIRING을 보여 주는 것이 Java 도구의 목적이라 그 근사는 틀린 답이다 |
| `protean.get_module_source` | 서버의 Java source file map | `component.wasm`은 source로 역변환되지 않는다 | §4 resources의 `.../source`와 같은 이유로 공개하지 않는다 |

사용자 영향: 이 도구를 쓰던 agent는 Rust host에서 `UNKNOWN_TOOL`을 받는다. migration은 shared-lib는 library module
배포(`deploy_module`), runtime 배치는 `list_modules`의 `runtimeId`, scope 운영은 host 라이브러리 연산으로 대신한다.
검증 조건: `tools/list`에 위 이름이 없고 호출이 `UNKNOWN_TOOL`인 것 — 노출할 때는 그 계약 test가 이 행을 대체한다.

`create-module` prompt는 Java controller/source input이 아니라 complete signed artifact deployment envelope을
안내한다. 이는 Protrus가 서버 컴파일이나 서버 서명을 제공하지 않는 [12 parity 결정](12-protean-parity-matrix.md)의
의도된 non-parity다.

MCP adapter는 current SDK 기능을 그대로 노출하지 않는다. `McpCompatibilityPolicy`가 protocol version, session
mode, enabled extensions, maximum replay buffer/message size를 고정한다. capability/extension이 미협상일 때
server는 notification/request를 조용히 보내지 않고 deterministic protocol error 또는 no-op semantics를 쓴다.

## 5. debug

Protean의 JDI `debug.*` tools는 JVM code redefine까지 제공한다. Protrus는 같은 tool name/semantic parity를
약속하지 않는다. 대신 MCP debug extension은 default off이며, WASM trap/source-map/stack, worker status,
bounded diagnostic snapshot만 P8에서 설계한다. code evaluation, arbitrary memory read, live redefine은 별도
threat-model/PoC 없이 노출하지 않는다. tool exposure와 execution enable은 별도 config gate다.

## 6. acceptance tests

1. initialize/session header, stateless POST, missing/unknown session, unsupported version을 구분한다.
2. disconnect 후 Last-Event-ID replay가 ordered/no duplicate이며 buffer eviction은 explicit re-sync를 요구한다.
3. subscription 없는 session에는 resource update가 전달되지 않는다.
4. progress/cancel/meta, pagination malformed cursor, schema violation, output schema violation이 stable error를 낸다.
5. server→client request timeout/shutdown이 pending future를 leak하지 않는다.
6. debug tool이 exposed-but-disabled일 때 execution을 허용하지 않고 secret/runtime internals를 반환하지 않는다.
