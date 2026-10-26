# 04 — 배포와 런타임 프로토콜

## 1. 소유권 모델

`DeploymentService`가 deployment revision의 유일한 writer이며, `RuntimeBackend`가 실행 리소스의
유일한 owner다. Router는 실행을 소유하지 않고 `RouteTarget`의 참조만 보유한다.

```text
DeploymentService
  ├─ ModuleStore: desired state + revision + audit
  ├─ DependencyRegistry: resolved generation lease
  ├─ RuntimeBackend: PreparedTarget / ActiveTarget의 owner
  └─ AtomicRouteRegistry: active target의 reader
```

`ActiveTarget`은 `Arc`로 공유되는 immutable handle이다. Handle의 마지막 strong reference가 사라진다고
backend 종료를 암묵적으로 수행하지 않는다. 서비스가 registry detach → inflight drain → backend stop의
순서로 명시적으로 관리한다. 이는 shutdown 중 route reader가 target을 다시 잡는 race를 제거한다.

## 2. backend 계약

```rust
pub trait RuntimeBackend: Send + Sync {
    fn mode(&self) -> RuntimeMode;
    fn supports(&self, input: &DeploymentInput) -> Result<(), CapabilityError>;
    fn prepare(&self, input: DeploymentInput) -> BoxFuture<Result<PreparedTarget, PrepareError>>;
    fn verify(&self, target: &PreparedTarget, plan: &VerificationPlan)
        -> BoxFuture<Result<(), VerifyError>>;
    fn activate(&self, target: PreparedTarget) -> BoxFuture<Result<ActiveTarget, ActivateError>>;
    fn begin_drain(&self, target: &ActiveTarget) -> BoxFuture<Result<(), DrainError>>;
    fn stop(&self, target: ActiveTarget) -> BoxFuture<Result<(), StopError>>;
}
```

### pre/postcondition

| 호출 | 성공 시 | 실패 시 | idempotency |
| --- | --- | --- | --- |
| `supports` | capability가 허용됨 | 어떤 영속/실행 변경도 없음 | yes |
| `prepare` | 비가시 target과 dependency lease 확보 | 외부 route 없음, 획득분 즉시 반환 | operation id 단위 yes |
| `verify` | target이 아직 비가시 상태에서 검증됨 | 기존 ACTIVE 영향 없음 | yes |
| `activate` | 요청을 받을 준비가 된 target | prepared target은 caller가 stop | 한 번만 성공 |
| `begin_drain` | 새 invocation 거부, 기존 invocation은 유지 | caller가 재시도/stop 결정 | yes |
| `stop` | 프로세스·instance·lease가 해제됨 | leak-safe 재시도 정보 반환 | yes |

backend는 `prepare` 중 externally visible route, fixed public port, global mutable singleton을 만들 수 없다.
worker/container backend의 readiness admin endpoint는 loopback 또는 private control channel만 사용한다.

## 3. install / update / rollback transaction

```text
lock(module id)
  validate manifest + policy + requested backend
  resolve immutable dependency generations
  run automatic gates
  persist PENDING_APPROVAL or PREPARING revision
unlock

if pending: return

prepare new target
verify new target
lock(module id)
  re-read current revision and confirm optimistic revision match
  activate new target
  atomically replace routes(old -> new)
  persist ACTIVE revision + observed binding
unlock

drain old target outside lock
stop old target; release old generation leases
append outcome audit
```

module lock을 풀고 prepare하는 동안 다른 update가 들어올 수 있다. activation 직전의 optimistic revision
검사는 stale prepared target이 최신 target을 덮지 못하게 한다. mismatch이면 새 target을 stop하고
`superseded` 결과로 끝낸다.

rollback은 history의 artifact digest를 새 input으로 삼는 일반 update다. 과거 runtime id나 과거
generation id를 복원하려 하지 않고, 현재 policy 아래에서 dependency를 다시 resolve하고 gate를 다시
수행한다.

## 4. route registry

각 route key는 `(normalized_method, normalized_path, host_constraint)`다. 등록 전 후보 target 전체에
대해 다음을 검사한다.

- 다른 module id가 같은 key를 소유하면 거부한다.
- 같은 module id의 update는 candidate routes가 기존 소유 route를 원자적으로 대체할 수 있다.
- parameterized route의 overlap은 P1에서 지원하지 않는다. literal segment만 허용한 뒤 별도
  path-template matcher 도입 시 conflict lattice를 명세한다.
- module route는 reserved control-plane prefix (`/platform`, 구성 가능)를 소유할 수 없다.

Router의 dispatch는 read lock을 잡지 않는다. immutable routing table을 `ArcSwap`으로 교체하고
요청은 하나의 table snapshot을 취한다. update는 새 table을 완성한 뒤 한 pointer store만 수행한다.

## 5. drain과 timeout

각 target은 `accepting | draining | stopped` 상태와 inflight counter를 가진다.

1. route 교체 뒤 old target은 `draining`이 된다.
2. 새 request는 registry에서 old target을 발견할 수 없다.
3. old target은 deadline까지 inflight=0을 기다린다.
4. deadline 뒤 backend cancellation을 요청하고, 다시 bounded grace 뒤 stop한다.
5. 강제 stop 여부, 취소된 request 수, leak recovery 결과를 audit/trace에 남긴다.

WASM의 cancellation은 epoch/deadline interruption과 host future 취소를 함께 적용해야 한다. worker와
container는 protocol cancel → graceful shutdown → OS kill의 escalation을 사용한다. 호출자가 HTTP
연결을 끊어도 backend cancellation을 반드시 보장하는 것은 아니며, module capability가 cancellation
token을 관찰해야 한다.

## 6. reconcile

서버 시작 시 `desired_state=active` revision을 revision 순서가 아닌 dependency DAG 순서로 준비한다.
library artifact가 먼저, 그에 의존하는 module이 뒤다. 서로 독립인 module은 bounded concurrency로
prepare하고, route activation은 conflict 검사를 위해 serialized commit한다.

- 하나의 module 실패는 전체 reconcile을 중단하지 않는다.
- 실패한 module은 `desired_state=active`를 보존하되 `observed_state=degraded`와 원인을 기록한다.
- route가 아직 없는 degraded module은 active라고 보고하지 않는다.
- `pending_approval`과 `inactive`는 prepare하지 않는다.

## 7. acceptance tests

1. 동시에 두 update를 요청하면 하나만 ACTIVE가 되고, 다른 하나는 `superseded`로 정리된다.
2. prepare/verify/activate/route-commit 각각의 실패가 old route와 old dependency lease를 보존한다.
3. route pointer 교체 중 요청 10만 건이 old 또는 new version만 받고 5xx/혼합 response를 받지 않는다.
4. drain deadline 뒤 task/process/instance/lease가 회수되며 repeated stop도 안전하다.
5. restart reconcile에서 dependency DAG, degraded observability, pending 비노출이 유지된다.
