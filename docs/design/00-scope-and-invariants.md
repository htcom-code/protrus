# 00 — 범위와 불변 계약

## 1. 목표

Protrus는 신뢰된 개발자가 제공한 모듈 artifact를 런타임에 검증·저장·활성화하고,
HTTP 및 MCP control plane으로 관리하는 Rust 플랫폼 라이브러리다. 모듈은 다음 세 실행
경로 중 하나에서 실행될 수 있어야 한다.

| 경로 | 목적 | Protrus의 방향 |
| --- | --- | --- |
| in-process | 가장 낮은 지연과 호스트 통합 | WASM component를 호스트 ABI로 실행 |
| worker | 프로세스 격리와 감독 | 네이티브 worker 프로세스 |
| container | OS/컨테이너 경계 | OCI 컨테이너의 네이티브 worker |

이는 Protean의 `in-process` / `worker` / `container` capability 모델을 보존하되,
Java ClassLoader 및 Spring child-context 의존을 Rust의 안전한 런타임 경계로 바꾸는 것이다.

## 2. 명시적 비목표

- Java source, Spring annotation, JVM bytecode 또는 JDI 디버거의 호환 실행은 v1의 목표가 아니다.
- 임의의 비신뢰 코드를 완전한 sandbox 없이 실행하는 것은 지원한다고 주장하지 않는다.
  Protean과 동일하게 artifact 작성자는 신뢰된 개발자라는 전제가 기본이다.
- 프로세스 내 Rust `cdylib`의 unload/reload는 v1 경로가 아니다. Rust ABI 안정성 및 로더
  수명 규칙 때문에 이를 hot-swap 기반으로 삼지 않는다.
- 컨테이너 egress 차단은 Docker의 `internal` network만으로 해결됐다고 간주하지 않는다.
  공개 라우팅과 양립하는 firewall-network PoC가 통과하기 전에는 hard security guarantee가 아니다.

## 3. 반드시 보존할 계약

### 3.1 배포 상태와 내구성

모듈의 단일 내구 표현은 artifact와 선언적 `ModuleRecord`다. 최소 필드는 아래와 같다.

```text
id, version, desired_state, kind, runtime_request, scope,
source_or_component, resources, tests, verification_plan,
dependency_pins, exports, uses, signature, signer_key_id
```

- `desired_state`는 `inactive | pending_approval | active`다.
- `active`만 재시작 reconcile의 대상이다.
- approval이 켜져 있으면 자동 게이트를 통과한 artifact는 `pending_approval`으로 저장되며,
  승인 전에는 data plane에 노출되지 않는다. approval 여부는 Protean `gate.approval.required`(LIVE,
  기본 off)와 같이 **host가 정한다.** deploy 요청의 `desired_state`는 무시하므로 호출자가 active
  record를 보내 승인을 건너뛸 수 없다. Protean `ModulePlatform.install`과 같이 install(현재 active가
  아닌 module)에만 적용하고, active module의 update는 대기시키지 않는다. 값은 설정 레지스트리
  key `gate.approval.required`이며 부트스트랩 `config` map으로 초기화하고 `/platform/config`·`config.set`으로
  live 변경한다(설계 30).
- 승인은 Protean `ModulePlatform.approve`와 같이 대기 record를 그대로 승격한다. 서명·capability 등 promotion
  gate는 대기시킨 deploy에서 이미 통과했으므로 다시 돌지 않는다(대기 중 `gate.signature.required` 등이 바뀌어도
  승인된다).
- 환경 간 이동은 artifact export/import다. 실행 캐시, compiled blob, worker id, generation id를
  복사하여 승격하지 않는다. 대상 환경에서 다시 검증하고 의존성을 해석한다.

### 3.2 게이트는 우회 불가

기본 순서는 다음과 같다.

```text
정규화 → 서명 확인(선택) → 테스트 → 정적 정책 검사 → 승인(선택)
        → prepare → atomic activate → live verification → ACTIVE
```

- 검증 실패는 기존 active 버전을 보존하고 새 배포를 노출하지 않는다.
- `pending_approval` 및 승인 경로도 게이트를 건너뛰지 않는다.
- 관리 REST, MCP, reconcile, shared-library 전파는 하나의 `DeploymentService`를 통해 같은
  상태 전이와 게이트를 사용한다.
- 모든 전이에는 artifact digest, requester/approver(식별 가능할 때), 시간, 결과, runtime 및
  generation binding을 audit event로 남긴다.

### 3.3 무중단 교체

- 새 실행 인스턴스는 기존 라우팅을 건드리기 전에 준비·health/verification을 끝낸다.
- 라우터는 준비 완료된 새 `RouteTarget`으로 한 번에 pointer를 교체한다.
- 기존 요청은 이전 target에서 drain하고, 새 요청만 새 target으로 보낸다.
- prepare 또는 verification 실패 시 pointer는 바뀌지 않는다. 이것이 기본 sticky fallback이다.
- 종료 시 target이 획득한 리소스(실행 인스턴스, 작업, DB 핸들, trace subscription)를 반드시
  해제한다. WASM store/instance와 worker process도 이 소유권 규칙에 포함된다.

### 3.4 generation과 의존성

- 공유 라이브러리와 library-module은 불변 generation으로 게시한다.
- 모듈은 배포 시 실제로 해석된 dependency digest/generation에 pin된다.
- 새 generation은 정확한 역의존 인덱스로 영향 받는 active 모듈만 후보로 삼는다.
- provider의 generation 변경이 활성 배포로 commit되면, 역의존 consumer마다 기존 서명 artifact를 다시 검증하고
  새 deployment revision으로 prepare/verify/activate한다. artifact digest는 유지하고 관측 dependency binding만 갱신한다.
- 호환성 및 모듈 검증에 성공한 경우에만 새 target으로 rebind한다. 실패한 모듈은 이전 binding을
  계속 사용하고 관측 표면에 `sticky` 이유를 표시한다.
- 런타임이 보고한 실제 binding과 control plane의 희망 상태를 분리한다. 희망 상태만으로
  "전파 완료"라고 표시하지 않는다.

### 3.5 격리 capability

`RuntimeBackend::supports(record)`가 배포 전에 capability를 판정하며, 불가능한 조합은
명시적으로 거부한다. 예: 직접 호스트 객체 공유를 요구하는 모듈은 worker/container에서
실행할 수 없고, ABI로 표현된 bridge capability가 있어야 한다.

## 4. Protean 대응표

| Protean 개념 | Protrus 대응 | 이식 원칙 |
| --- | --- | --- |
| `ModuleDescriptor` | `ModuleRecord` + canonical artifact | 저장 가능한 선언과 서버 관측 binding 분리 |
| `ModulePlatform` | `DeploymentService` | 모든 진입점의 단일 상태 전이 facade |
| `IsolationStrategy` | `RuntimeBackend` trait | capability 판정, prepare/activate/drain/stop 통일 |
| `DynamicEndpointRegistrar` | atomic route registry | framework mapping mutation 대신 target pointer 교체 |
| ClassLoader generation | dependency generation | 불변 snapshot, ref-count drain 후 회수 |
| child Spring context | WASM instance / worker process | 명시적인 resource ownership |
| worker RPC bridge | versioned host ABI / RPC | 직렬화 계약을 먼저 고정 |
| `ModuleStore` | `ModuleStore` trait | filesystem 먼저, DB는 후속 adapter |
| REST/MCP tools | control-plane adapters | 도메인 service를 직접 호출하지 않고 command schema 공유 |
