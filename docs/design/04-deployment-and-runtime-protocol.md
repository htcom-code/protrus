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

### 3.1 promotion gate ③ verification (사용자 결정 2026-11-05)

Protean `VerificationGate`를 이식한다. module이 plan을 선언하면 후보 revision을 실제로 호출해 integration·다중
요청·지연·메모리를 검사하고, 실패하면 `GATE_FAILED`(`gate=verification`, REST 422)로 그 revision을 거부한다. plan이
없으면 아무것도 하지 않는다(Java no-op).

- **plan 위치**: 서명된 `ManifestV1.verification`. 형태는 Java `VerificationPlan` 그대로다 —
  `integration[{method, path, expectedStatus, bodyContains}]`, `loadPath`, `concurrency`, `requestsPerThread`(기본 10),
  `maxAvgLatencyMs`, `maxHeapGrowthBytes`. 빠진 항목은 그 검사를 건너뛴다. plan이 없으면 직렬화하지 않아 기존 artifact
  digest가 바뀌지 않는다. 서명된 manifest에 있으므로 승인·rollback·shared-lib rebind·reconcile 모두 같은 plan으로 검사한다.
- **시점**: backend activate와 data plane 등록 **뒤**, route 교체 **앞**. 후보는 호출할 수 있지만 아직 외부 요청을 받지
  않는다. 실패하면 일반 lifecycle 실패와 같이 후보를 내리고 옛 revision이 계속 서비스한다(옛 revision에 sticky 사유를
  남긴다). 
- **호출 경로**: host가 붙인 `CandidateProbe`가 data plane과 같은 dispatch(`dispatch_to_target`)로 `(module, revision)`을
  직접 부른다. 세 `execution_mode` 모두 같다(async-wasm은 invocation registry, worker·OCI는 `WorkerHttpProxy`).
  probe가 없는 배포에서 plan을 선언하면 Java의 port 미확정과 같은 `server port not resolved (verification needs a live
  server environment)`로 거부한다.
- **검사와 문구**: Java와 같다. integration은 순서대로 보내 status가 다르면 `integration failed: <M> <path> expected <E>
  actual <A>`, body가 포함하지 않으면 `integration failed: <path> body does not contain '<s>'`. 부하는 `concurrency`개
  thread가 `loadPath`에 GET을 `requestsPerThread`번씩 보내고, 60초 안에 끝나지 않으면 `multi-request load: timed out`,
  2xx가 아니거나 호출이 실패한 것이 있으면 `multi-request load failed: non-2xx responses <n>/<total>`, 평균 지연이 넘으면
  `latency failed: avg <a>ms > <m>ms`. 호출 자체가 실패한 integration은 `request failed: <path> - <reason>`.
- **메모리**: 같은 필드를 host 프로세스 상주 메모리(RSS) 증가로 잰다. 문구는 Java `memory failed: heap growth <g>B >
  <m>B` 그대로다. Linux는 `/proc/self/statm`의 현재 RSS, 그 밖의 Unix는 `getrusage`의 최대 RSS다. Java도 GC 잡음 때문에
  정밀하지 않다고 하므로 넉넉한 값을 권장한다.

**non-parity** (brain `knowledge/protrus/protean-differences` 레지스터에도 기록)

| Java | Rust | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| plan은 deploy 입력 `verification` | 서명된 manifest `verification` | plan을 바꾸려면 artifact를 다시 서명한다. 승인·rollback·rebind에서도 같은 plan이 돈다 | `verification_plan_round_trips_and_is_absent_from_old_digests` |
| 활성화 **뒤** `localhost:<port>`로 live 검사, 실패하면 undeploy(그동안 잘못된 revision이 서비스됨) | route 교체 **앞** 후보를 직접 호출, 실패해도 옛 revision이 계속 서비스 | 실패한 revision이 외부 요청을 받지 않는다 | `a_failing_verification_plan_keeps_the_old_revision_serving` |
| probe는 server 전체로 가서 다른 module·`/platform`에도 닿는다 | probe는 후보 module에만 간다 | 다른 module의 route를 probe로 검사할 수 없다 | 같은 테스트 |
| `maxHeapGrowthBytes`는 JVM heap | host RSS 증가 | 값의 의미가 프로세스 메모리다 | `memory_growth_over_the_limit_fails_verification` |

### 3.2 promotion gate ① unit test (2026-11-24, 사용자 위임)

Java `PromotionPipeline.enforceTestGate`는 descriptor에 번들된 test source를 main source와 함께 일회용 loader로 컴파일하고
JUnit(`ModuleTestRunner`)으로 돌린다. test가 없으면 `unit tests are required (tests must be bundled)`, 하나라도 실패하면
`unit tests failed <실패>/<전체> [<실패 목록>]`으로 `GATE_FAILED`(gate=`tests`)다. 순서는 signature → tests → review다.

Protrus는 source를 컴파일하지 않으므로 test도 서명된 component 안에 있다.

- **번들 형식.** component가 `protrus:module/tests` interface(`run: func(name: string) -> result<_, string>`)를 export하고
  (`poc/module-component/wit/module.wit`의 `tested-module` world), 서명된 manifest `tests`가 test 이름을 나열한다(Java
  descriptor `tests`의 key 목록에 해당). `tests`가 비면 digest에서 빠져 옛 artifact의 digest가 바뀌지 않는다.
- **실행.** `UnitTestGate`(signature 다음, capability policy 앞)가 `UnitTestRunner`를 부른다. host 구현
  `WasmUnitTestRunner`는 main process에서 test마다 component를 새 instance로 만든다(JUnit의 test마다 새 instance). manifest가
  링크하는 shared lib은 store의 현재 generation으로 먼저 링크한다(Java `resolveParentTier`). host import는 stub이다:
  `config.get`은 none, `control.cancelled`는 false, `observe.log`는 test output으로 모으고, 그 밖의 import(bridge, db,
  stream)는 부르면 trap한다. unit test는 DB·bridge에 닿지 않는다. test마다 fuel 상한(`TEST_FUEL`)을 둬 끝나지 않는 test가
  배포를 붙잡지 않게 한다. 실패 사유는 test의 `Err` 문자열 또는 trap과 Wasm backtrace다(Java는 stack trace).
- **세 topology 공통.** Java처럼 placement 전에 main process에서 돈다. worker·OCI 모듈도 같다.
- **설정.** `gate.tests-enabled`(LIVE)와 `mcp.capture-test-output`(LIVE)이 `GateSwitches`로 bound다. 끄면 배포마다
  stderr `protrus_gate_skipped` 이벤트를 남긴다(Java의 WARN 로그). capture가 켜져 있고 실패했을 때만
  `\n--- test output ---\n<로그>`를 덧붙인다.

| Java | Protrus | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| `gate.tests-enabled` 기본 true | **기본 false**(설계 30 D9) | 켜기 전에는 test 없이 배포된다. 켜면 test를 번들하지 않은 artifact는 모두 거부된다 | `the_test_gate_follows_protean_messages_and_switches` |
| test는 Java source, JUnit | component export `protrus:module/tests`의 이름별 호출 | test 작성 방식이 다르다(WIT export) | in-process 시나리오 S3·C1·C9 |
| test가 stdout/stderr에 쓰면 capture | `observe.log` 줄을 `[level] message`로 capture | 출력 형식이 다르다 | C9 |
| 시간 제한 없음 | test마다 fuel 상한 | 무한 루프 test는 trap으로 실패한다 | — |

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
