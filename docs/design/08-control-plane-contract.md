# 08 — Control Plane REST·MCP 계약

## 1. 도메인 API 우선

REST와 MCP는 transport adapter다. 둘은 `ControlPlane` command/query API와 동일한 request id,
authorizer, audit pipeline을 호출한다. handler가 store나 backend를 직접 호출하면 안 된다.

```rust
trait ControlPlane {
  async fn execute(&self, actor: Actor, command: Command) -> Result<CommandReceipt, DomainError>;
  async fn query(&self, actor: Actor, query: Query) -> Result<QueryResult, DomainError>;
}
```

`Actor`는 transport authentication이 끝난 뒤의 immutable identity/claims 요약이다. 인증을 사용하지
않는 host는 `Anonymous` actor를 명시적으로 넣으며, approval/audit policy는 이를 별도로 거부할 수 있다.
`Action`의 기본 partition은 `read`와 `deploy/update/delete/approve/debug/custom`이다. OAuth 예제처럼
`mcp.read`는 read만, `mcp.write`는 모든 write action을 허용하는 deny-by-default mapping을 제공한다.

## 2. command와 상태

| command | idempotency key | 성공 결과 | 권한 |
| --- | --- | --- | --- |
| `DeployArtifact` | caller key 또는 artifact digest+module id | revision, pending/active, operation id | deploy |
| `UpdateArtifact` | caller key | new revision 또는 superseded | deploy |
| `Approve` / `Reject` | pending revision id | new desired state | approve |
| `Rollback` | target history revision | new deployment revision | deploy |
| `Uninstall` | module id + current revision | draining operation id | deploy |
| `SetConfig` | request id | changed keys/effect tier | configure |
| `Reconcile` | operation id | per-module outcomes | operate |

명령은 요청 수락과 완료를 혼동하지 않는다. 짧은 command는 final receipt를 반환하지만, worker/container
deploy처럼 길어질 수 있는 작업은 `operation_id`를 먼저 반환하고 query/MCP progress로 관찰한다.

## 3. REST v1

`/platform`은 예약 prefix다. 모든 JSON response에는 `request_id`가 있고, mutation에는 `operation_id`
또는 `deployment_revision`이 있다.

| method/path | command/query |
| --- | --- |
| `POST /platform/modules` | deploy artifact upload/reference |
| `GET /platform/modules` | list modules + observed state |
| `GET /platform/modules/{id}` | module detail/history/routes/bindings |
| `PUT /platform/modules/{id}` | replace/update with `If-Match: revision` |
| `POST /platform/modules/{id}/approve` | approve pending revision |
| `POST /platform/modules/{id}/reject` | reject pending revision |
| `POST /platform/modules/{id}/rollback` | rollback by history revision |
| `DELETE /platform/modules/{id}` | uninstall |
| `GET /platform/runtimes` | runtime status |
| `GET /platform/operations/{id}` | long operation status |
| `GET /platform/traces` | filtered trace query |
| `PATCH /platform/config` | typed config change |

Upload은 `application/vnd.protrus.module+tar` 또는 bounded multipart만 지원한다. server-side URL fetch는
v1에서 제공하지 않는다. `PUT`은 `If-Match` 없이는 current active revision을 대체할 수 없으며,
409 conflict에 current revision을 포함한다.

## 4. MCP surface

MCP는 기본 비활성이다(`mcp.enabled`). 켜면 모든 도구가 등록되고, 누가 무엇을 호출할 수 있는지는 라이브러리가
아니라 host가 주입한 `ControlAuthorizer`가 도구마다 판정한다(설계 17 §4.1). 도구 이름은 transport-independent
command schema로 매핑된다.

| MCP tool | 도메인 동작 | 위험 등급 |
| --- | --- | --- |
| `list_modules`, `get_module`, `list_runtimes` | query | read |
| `deploy_module`, `update_module`, `rollback_module`, `uninstall_module` | mutation | RCE/control |
| `approve_module`, `reject_module` | approval | privileged |
| `get_config`, `set_config` | config | privileged |
| `query_traces` | query | read-sensitive |

MCP input schema는 REST DTO와 동일 semantic validation을 사용하되, artifact bytes처럼 transport에 부적합한
대형 입력에는 multipart REST 또는 local path adapter를 쓴다. MCP progress는 operation stage만 노출하고
secret, raw source, internal worker command를 message에 넣지 않는다. cancellation은 operation cancellation
정책으로 전달하며 activate 이후에는 "cancel requested"이지 완료 rollback 보장이 아니다.

공식 Rust MCP SDK의 protocol 변화가 빠르므로 지원 protocol version을 Cargo dependency와 별도로
`McpCompatibilityPolicy`에 고정한다. 새 SDK upgrade는 stdio/Streamable HTTP/tools/resources/prompts/
progress/cancellation/auth regression matrix 통과가 전제다.

## 5. error model

도메인 error는 stable machine code, HTTP status, retryability, safe message, request id로 구성된다.

| group | HTTP | 예 |
| --- | --- | --- |
| invalid argument | 400 | malformed artifact, invalid route |
| unauthorized/forbidden | 401/403 | actor policy denial |
| conflict | 409 | route owner, stale revision, duplicate active module |
| gate rejected | 422 | signature/test/policy/verification failure |
| unavailable | 503 | required backend unavailable |
| internal | 500 | unexpected host failure |

backend stderr, panic backtrace, filesystem path, secret, raw compiler error는 external message에 넣지 않는다.
그 내용은 request id로 연결되는 protected diagnostic event에만 둔다. MCP error와 REST problem JSON은 같은
machine code를 유지한다.

## 6. config tier

config key는 `startup-only`, `future-deploy`, `live` 중 하나다. `PATCH /config` response는 적용 tier와
영향 받는 module/runtime을 명시한다. isolation default 같은 `future-deploy` key는 이미 active인 module을
몰래 migration하지 않으며, TLS/listen address 같은 `startup-only` key는 restart required로 응답한다.

## 7. acceptance tests

1. REST와 MCP가 같은 invalid command, gate failure, authorization denial에 같은 code/audit outcome을 남긴다.
2. stale `If-Match`, duplicate idempotency key, retry timeout이 두 개의 active revision을 만들지 않는다.
3. pending artifact가 list/detail에는 보이지만 public route/MCP data plane에는 보이지 않는다.
4. auth 없이 MCP mutation tool이 노출되지 않는 host policy와 explicit dev override를 모두 검증한다.
5. 모든 error surface에서 secret, filesystem absolute path, worker command가 발견되지 않는다.
