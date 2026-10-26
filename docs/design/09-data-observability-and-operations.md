# 09 — 데이터·관측·운영 계약

## 1. 데이터 접근 범위

Protrus는 DB driver, ORM, schema migration 정책을 module artifact에 포함시키지 않는다. host가 database
adapter와 scope policy를 구성하고, 모듈은 선언된 `db.query` capability로만 접근한다. 이는 Protean의
"driver/ORM은 host bundle, module은 source-only" 원칙을 component model에 맞게 옮긴 것이다.

### DB scope

`DbScope`는 이름, database identity, lifecycle state, owner, lease count, credential reference로 구성된다.
credential 원문은 module record/audit/trace에 저장하지 않는다.

| state | 의미 | 허용 동작 |
| --- | --- | --- |
| `open` | 새 invocation 허용 | query/transaction |
| `closing` | 새 lease 거부, 기존 drain | read status |
| `closed` | pool/credential lease 반환 | reopen/destroy |
| `detached` | Protrus가 더 이상 DB를 소유하지 않음 | status/destroy metadata |

auto-provision은 worker/container에만 먼저 허용한다. in-process에서는 host process의 DB privilege 경계가
더 넓으므로 P4 matrix가 끝날 때까지 별도 명시 enable이 필요하다. vendor provisioning은 `DbProvisioner`
trait이며 Postgres/MySQL 구현은 optional crate로 둔다.

### transaction

- 기본 transaction scope는 하나의 HTTP/MCP invocation이다.
- nested transaction은 v1에서 지원하지 않고, 동일 invocation의 재진입은 savepoint policy가 정의된 뒤에만 연다.
- module update/drain은 새 transaction을 열지 못하게 하고 기존 transaction에는 deadline을 준다.
- retry는 host가 SQL state를 근거로 할 때만 수행하며, mutation query는 idempotency declaration 없이는 재시도하지 않는다.

## 2. trace와 metrics

모든 public request는 trace root를 만들며 다음 필드를 갖는다.

```text
request_id, correlation_id, actor_kind, module_id, deployment_revision,
artifact_digest, runtime_id, backend_mode, dependency_generations,
route_key, outcome_code, duration, cancellation_reason
```

module이 내보내는 `observe.event` attribute는 count/length/키 allow-list를 제한한다. high-cardinality
attribute(원문 요청 body, access token, arbitrary user id)는 trace/metric label로 넣지 않는다.

metrics는 module id·backend·outcome처럼 bounded cardinality label만 쓴다. module version/digest/runtime id는
trace에는 적합하지만 global metric label에는 부적합하다. 기본은 internal in-memory aggregate이며 Prometheus
또는 OTLP exporter는 optional adapter다.

Console이 소비하는 SSE 세부 wire/reconnect 계약은 [Console SSE 계약](13-console-sse-contract.md)에
분리한다. REST polling을 SSE로 단순 치환하지 않으며, initial snapshot, delta, heartbeat, stream health,
browser `EventSource` 인증 제약을 모두 public compatibility surface로 취급한다.

## 3. audit와 forensic 경계

audit event는 append-only logical record다.

```text
event_id, time, request_id, actor, action, module_id, old_revision, new_revision,
artifact_digest, desired_state, observed_state, result_code, runtime_summary
```

audit은 trace와 달리 sampling하지 않는다. 그러나 artifact source/secret/raw HTTP body를 복사하지 않는다.
retention/immutability는 storage adapter와 deployment policy의 책임이며 filesystem v1은 checksum chain을
추가하기 전까지 tamper-proof log라고 주장하지 않는다.

## 4. runtime status 진실성

control plane의 desired state와 worker/WASM backend의 observed state를 같은 필드로 합치지 않는다.

| field | 작성자 | 의미 |
| --- | --- | --- |
| `desired_state` | DeploymentService | 재시작 뒤에 원하는 상태 |
| `observed_state` | backend report | 현재 실제 상태 |
| `observed_binding` | backend report | 실제 artifact/dependency generation |
| `last_transition` | service/audit | 마지막 시도 결과 |

예: shared dependency rebind가 실패하면 `desired_state=active`, `observed_state=active`,
`observed_binding=old-generation`, `sticky_reason=compatibility-failed`가 된다. 이 경우 UI/API가
"업데이트 완료"라고 표현하면 안 된다.

## 5. 운영 작업

- **reconcile**: dependency DAG 순서로 active target을 복구한다. failure isolation, bounded parallel prepare,
  serialized route commit을 사용한다.
- **GC**: artifact/history/audit retention과 target/generation refcount가 모두 release된 항목만 제거한다.
  GC는 deployment lock과 분리되지만 deletion 직전에 refcount를 재확인한다.
- **backup/restore**: artifact blobs, module revisions, audit log를 함께 내보낸다. restore는 실행 상태를
  복사하지 않으며 restore 뒤 normal reconcile을 수행한다.
- **config reload**: file watcher는 config candidate만 생성한다. typed validation과 effect-tier evaluation
  뒤에만 current config pointer를 교체한다.
- **rate/concurrency limit**: per-route와 per-module queue bound를 제공한다. queue full은 timeout 대기가
  아니라 explicit overload error로 끝낸다.

## 6. acceptance tests

1. scope close/destroy와 module drain이 pool lease/transaction을 남기지 않는다.
2. trace가 update 전후 request의 artifact/runtime/generation을 구분하며 high-cardinality secret을 노출하지 않는다.
3. sticky dependency 상태가 REST, MCP, runtime status에서 같은 observed binding으로 보인다.
4. backup→restore→reconcile이 artifact digest와 active route를 재현하지만 stale runtime을 재사용하지 않는다.
5. config live/future/startup tier가 문서·response·실제 runtime 동작에서 일치한다.
