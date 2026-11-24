# 01 — 런타임 아키텍처

## 1. 상위 구조

```text
 REST admin ─┐                         ┌─ filesystem store (P1)
 MCP server ─┼─> ControlPlane ────────┼─ database store (후속)
 reconcile ──┘          │              │
                         v              v
                  DeploymentService → ModuleStore
                         │
              ┌──────────┼───────────┐
              v          v           v
        GatePipeline  Dependency   RuntimeBackend
                      Registry      ├─ WasmBackend
                                    ├─ WorkerBackend
                                    └─ ContainerBackend
                                           │
 HTTP request → AtomicRouteRegistry → RouteTarget → module invocation
```

Control plane은 command/query 경계이고 data plane은 route dispatch 경계다. MCP가 배포를
요청하더라도 모듈 실행 권한을 별도로 획득하는 것이 아니다. MCP 노출 자체는 opt-in이며,
인증/인가 정책은 host application이 공급한다.

## 2. 핵심 타입과 상태 전이

```rust
trait RuntimeBackend: Send + Sync {
    fn mode(&self) -> RuntimeMode;
    fn supports(&self, record: &ModuleRecord) -> Result<(), CapabilityError>;
    async fn prepare(&self, input: PreparedArtifact) -> Result<PreparedTarget, DeployError>;
    async fn activate(&self, target: PreparedTarget) -> Result<ActiveTarget, DeployError>;
    async fn drain_and_stop(&self, target: ActiveTarget, deadline: Deadline);
    fn runtime_status(&self) -> Vec<RuntimeStatus>;
}
```

`prepare`는 비가시 단계다. 컴파일/컴포넌트 검증, dependency 해석, runtime 시작 및 readiness를
완료하지만 route를 등록하지 않는다. `activate` 이후에만 `AtomicRouteRegistry`가 target을
교체한다. update/rollback/reconcile은 모두 이 protocol을 재사용한다.

```text
ABSENT ─install─> PREPARING ─gate failure─> REJECTED
                    │
                    ├─ approval required ─> PENDING_APPROVAL ─approve─> PREPARING
                    │
                    └─ prepare + verify ─> ACTIVE ─uninstall─> DRAINING ─> ABSENT
                                          └─ update ─> PREPARING (old ACTIVE 유지)
```

`REJECTED`는 audit 결과이지 desired state로 저장할 필요는 없다. 보존해야 하는 것은 실패한
배포 시도가 기존 `ACTIVE`를 훼손하지 않는다는 점이다.

## 3. in-process: WASM component backend

### 확정 경계

- 모듈 ABI는 Rust trait object가 아니라 versioned WIT/component interface다.
- in-process 모듈은 Wasmtime component instance로 실행한다. 매 요청마다 host가 request context,
  capability handle, deadline 및 cancellation을 전달한다.
- 모듈이 호스트의 DB, 설정, logging, trace, HTTP egress, bridge를 쓰려면 각각 명시된 host ABI를
  통해야 한다. 직접적인 Rust object/메모리 공유는 제공하지 않는다.
- WASM instance는 generation에 귀속된다. 새 artifact/generation으로 새 instance pool을 준비한 뒤
  route target을 교체한다. 이미 실행 중인 instance의 코드를 재정의하지 않는다.

초기 ABI는 JSON-like value를 사용해 의미를 먼저 고정한다. 고빈도 경로의 typed record 또는
streaming ABI는 P2 latency/ownership 측정 뒤에 별도 버전으로 도입한다.

```text
world protrus-module@0.1.0 {
  export handle: func(request: request) -> result<response, module-error>;
  import config-get: func(key: string) -> option<string>;
  import log: func(level: log-level, message: string);
  import trace-event: func(name: string, attributes: list<tuple<string, string>>);
}
```

DB, transaction, bridge, outbound HTTP는 이 최소 world에 섞지 않는다. 각 capability는 feature flag와
명시적 권한 declaration을 가진 별도 interface로 추가한다.

### 검증 필요

- async host call, cancellation, epoch interruption 및 instance pool 반환의 정확한 결합.
- Wasmtime resource drop이 모듈별 task/stream을 완전히 중단시키는가.
- component model에서 Rust SDK가 안정된 빌드·package·ABI 경로를 제공하는가.

## 4. worker와 container backend

worker는 Protrus worker binary를 별도 프로세스로 실행한다. container는 동일한 worker protocol을
OCI runtime 위에 올린다. 따라서 control-plane handshake, artifact fetch/push, readiness, metrics,
route proxy 및 drain protocol은 하나의 versioned worker protocol로 공유한다.

- worker 관리자 인증 secret은 argv, environment dump, container inspect에 노출하지 않는다.
  permissions가 제한된 파일 또는 OS secret handle로 전달한다.
- supervisor는 runtime id, pid/container id, start time, artifact digest, 실제 dependency binding,
  health와 drain state를 보고한다.
- worker 재시작은 desired-state reconcile로 복구하며, stale/orphan runtime을 식별·정리한다.
- container hardening(seccomp, read-only filesystem, non-root, network policy)은 capability profile로
  선언하고 실제 inspect/e2e로 검증한다.

## 5. 라우팅과 관측성

`AtomicRouteRegistry`는 path/method 충돌을 activation 전에 검사한다. 동일 route의 replace는 같은
module id와 update transaction에서만 허용한다. request trace에는 최소한 correlation id, module id,
artifact version, runtime id, dependency generation, latency, outcome을 남긴다.

route target은 `Arc`로 참조된다. registry에서 제거된 old target은 새 요청을 받지 않고 마지막
참조가 사라진 뒤 backend의 drain/stop을 수행한다. 이 규칙은 Rust ownership으로 Protean의
"unload 뒤 ClassLoader collectible" 계약을 대체한다.

## 6. 공유 라이브러리와 library module

두 종류를 분리한다.

1. **host dependency bundle**: host가 제공하는 검증된 WASM component/worker dependency bundle.
2. **library module**: 다른 module artifact가 import하는 API를 게시하는 모듈.

둘 모두 immutable digest generation을 가지지만, typed API sharing은 WASM component interface와
package digest로 모델링한다. Rust crate type identity를 런타임에 공유하는 방식은 사용하지 않는다.
library module의 ABI 변경은 새 interface version으로 취급하며, 의존 모듈의 prepare와 테스트가
통과할 때만 rebind한다.

### 6.1 LIBRARY module 이식 (Protean `ModuleKind.LIBRARY`, 2026-11-24)

- **선언.** 서명된 manifest에 `module_kind: "LIBRARY"`, `exports`(빌려주는 WIT interface 이름, Java의 export package),
  `uses`(링크할 LIBRARY module id)를 둔다. 셋 다 비면 digest에서 빠진다. LIBRARY는 route를 갖지 않는다.
- **게시.** LIBRARY의 활성화는 서비스가 아니라 generation 게시다. 서버가 `provided_generation =
  library:<id>@<revision>:<digest>`를 정하고, host는 component가 선언한 `exports`를 실제로 export하는지(shared lib과 같은
  규칙: host namespace·resource 금지) 확인만 한다. `libraryGeneration`은 그 revision이다(Java의 library별 단조 번호).
- **해석.** 배포 때 `uses`의 각 id를 그 library의 현재 generation으로 묶어 `dependency_generations`에 넣는다(Java
  `resolveParentTier`). 의존 모듈은 그 library의 component를 shared lib과 같은 linker로 링크한다. 문구는 Java와 같고
  `STATE_CONFLICT`다: 활성 library가 아니면 `module uses library 'L', which is not an active library module (deploy it
  first)`, 함께 쓰는 library가 같은 interface를 내면 `libraries used together export the same package '…' — ambiguous
  shared type route`, `uses` 그래프가 순환하면 `module 'X' declares a cyclic \`uses\` dependency (via 'L') — library
  dependencies must form a DAG`.
- **전파.** library가 새 revision으로 바뀌면 generation이 바뀌고, 기존 `propagate_generation`이 활성 의존 모듈을 다음
  revision으로 다시 배포한다. 실패한 모듈은 옛 revision으로 계속 서비스하고 sticky다(Java Plan B). 재기동 reconcile은
  provider를 먼저 올린다(Java `topoSortLibraries`).
- **topology.** LIBRARY는 서비스하지 않고 host 프로세스에서 게시되므로 in-process mode에서만 받는다(설계 30 D10). worker·OCI
  host에서는 `isolation_mode: in-process`로 고정해야 하고, 고정하지 않아 기본 mode로 가면 `LIBRARY modules run on
  in-process isolation (design 01 §6); module '…' is routed to worker (pin isolation_mode: in-process)`로 거부된다(Java
  runbook S7.1의 "LIBRARY는 in-process에 고정" 형태). 의존 모듈은 어느 mode든 된다. Java가 의존 모듈의 worker에 library
  source를 밀어 넣듯, host는 의존 모듈을 띄울 때 묶인 각 library의 서명된 artifact를 읽기 전용으로 실체화해 worker에
  넘긴다(`WorkerLibrary { name, directory, component_digest }`, 단일 module worker는 `PROTRUS_WORKER_LIBRARIES`). worker는
  `component.wasm`의 digest를 확인한 뒤 library를 shared lib보다 먼저 링크한다(host와 같은 순서). container에는 그
  디렉터리를 같은 경로로 읽기 전용 마운트한다. library가 갱신되면 전파가 의존 모듈을 다음 revision으로 다시 배포하므로
  새 worker가 새 library를 받는다(packing의 hot swap 규칙대로 다른 worker에 놓인다).

| Java | Protrus | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| library 갱신 시 의존 모듈 `version` 유지, `boundLibraryGenerations`만 증가(Plan A1) | 의존 모듈을 같은 artifact의 다음 revision으로 재배포(shared lib과 같다) | 의존 모듈의 revision이 하나 오른다 | `shared-module-mcp.json` S4 |
| export 단위는 Java package | WIT interface 이름 | ambiguous 판정 단위가 interface다 | 같은 시나리오 Ambiguity |
| worker/container 의존 모듈에 library source를 밀어 넣음 | 의존 모듈의 worker·container에 library component를 실체화해 넘긴다. LIBRARY 자체는 in-process 고정 | worker·OCI host에서 LIBRARY는 `isolation_mode: in-process`를 선언해야 한다 | `shared-module-worker-mcp.json`, container 시나리오 LIBRARY, `libraries_are_mounted_read_only_and_named_to_the_worker`, `library_modules_run_in_process_only_on_a_host_that_mixes_modes` |
| 제거 시 의존 모듈 검사 없음 | 같다 | — | — |
