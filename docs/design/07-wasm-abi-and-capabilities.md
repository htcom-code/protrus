# 07 — WASM ABI와 Capability 계약

## 1. ABI 원칙

모듈은 host Rust type, raw pointer, host filesystem path, network socket을 직접 받지 않는다. 모든
in-process interaction은 versioned WIT world와 capability handle을 통한다. ABI가 바뀌면 같은
`world`를 수정하지 않고 새 package version을 게시한다.

```text
artifact manifest ─ declares ─> requested capabilities
host policy ─ grants ─────────> invocation capability set
WIT linker ─ exposes ─────────> only granted interfaces
```

capability는 `allow` boolean이 아니라 최소 권한 handle이다. 예컨대 database handle은 특정 scope와
transaction lifetime에 한정되고, HTTP handle은 allow-list/timeout/body size 정책을 포함한다.

## 2. world v0.1

P2의 최소 world는 stateless request/response와 안전한 observability만 가진다.

```wit
package protrus:module@0.1.0;

interface types {
  record request { method: string, path: string, headers: list<tuple<string, string>>, body: list<u8> }
  record response { status: u16, headers: list<tuple<string, string>>, body: list<u8> }
  variant module-error { bad-request(string), forbidden(string), internal(string), timeout }
}

interface config { get: func(key: string) -> option<string>; }
interface observe {
  enum level { trace, debug, info, warn, error }
  log: func(level: level, message: string);
  event: func(name: string, attributes: list<tuple<string, string>>);
}
interface control { cancelled: func() -> bool; }

world module {
  import config;
  import observe;
  import control;
  export handle: func(request: types.request) -> result<types.response, types.module-error>;
}
```

HTTP method/path는 router가 검증한 request metadata다. guest가 response의 hop-by-hop header,
control-plane reserved header 또는 header injection 문자를 쓰면 host가 제거하고 policy error를 기록한다.
body size, fuel, wall-clock deadline은 guest 선언이 아니라 host policy다.
P2 body는 호출 경계에서 소유권이 이전되는 `list<u8>`이며, streaming request/response resource는 아직
이 ABI에 없다. Java `ReverseProxy`가 servlet/worker body를 stream하는 것과의 의도적 non-parity이며,
`protrus:stream`의 credit·drop·deadline 계약을 갖추는 P7 전에는 이를 streaming으로 표현하지 않는다.

## 3. capability 확장 규칙

| capability | WIT package | 권한 parameter | P7 전 상태 |
| --- | --- | --- | --- |
| config.read | `protrus:config` | allowed key prefix | P2 최소 구현 |
| trace.write | `protrus:observe` | attribute limits | P2 최소 구현 |
| db.query | `protrus:db` | scope, operation, statement policy | 설계만, P7 구현 |
| tx | `protrus:db` | request-bound transaction | 설계만, P7 구현 |
| bridge.call | `protrus:bridge` | named host service + schema | 설계만, P7 구현 |
| http.fetch | `protrus:http` | host allow-list, method, size | disabled by default |
| stream | `protrus:stream` | bounded credit/window | P7 PoC 후 |
| task.spawn | `protrus:task` | module quota, cancellation group | disabled until lifecycle proof |

새 capability는 다음을 모두 제공해야 한다: manifest declaration, host policy, WIT interface, audit event,
timeout/cancellation path, max resource quota, route-independent integration test. 이 중 하나라도 없으면
P2 world에 추가하지 않는다.

## 4. request context와 cancellation

각 invocation은 host-only `InvocationContext`를 갖는다.

```text
invocation_id, module_id, deployment_revision, artifact_digest,
runtime_id, dependency_generations, deadline, cancellation_token,
principal_summary, granted_capabilities, trace_context
```

guest에는 opaque cancellation-aware handle만 노출한다. guest는 cancellation 여부를 확인하거나
long-running ABI call에서 `cancelled` error를 받을 수 있지만 host task를 detach할 수 없다. 모든 host
future는 invocation cancellation group에 가입한다.

fuel은 untrusted-loop 방어를 보조하지만 sandbox claim의 근거가 아니다. wall clock deadline, memory
limit, instance pool queue limit을 함께 설정하고, 어느 하나의 초과인지 trace에서 구분한다.

## 5. DB / transaction 설계

`db.query`는 raw connection을 guest에 내주지 않는다. prepared statement parameter와 row value는 ABI
value로 직렬화하며, host는 allow-list된 DSN/scope의 pool을 소유한다. transaction resource는 request에서
생성되어 request 종료 시 자동 rollback한다. 명시 commit 성공 뒤에도 handle은 종료된다.

streaming row cursor는 P7 전까지 지원하지 않는다. 도입 시 cursor는 credit 기반 read, max row/byte,
deadline, drop 시 close를 갖는 WIT resource여야 한다. guest가 task에 transaction/cursor handle을 넘기는
것은 금지한다.

Protean source/test parity 확인 결과, `WorkerRpcBridgeStreamTest`는 worker bridge의 Java
`InputStream`/chunked `application/octet-stream` response를 500,000 byte payload로 소비하고
`close()`하는 흐름만 검증한다. HMAC은 작은 JSON invocation request에 적용되고 streamed response body와
독립적이다. Java 구현도 response body를 lazy `InputStream`으로 반환할 뿐, credit/window/deadline
resource를 wire contract로 정의하지 않는다. 이는 guest가 소유하는 WIT cursor/stream resource의
근거가 아니므로, Rust에서 해당 이름·method·credit parameter를 선제 공개하지 않는다. P7 구현 전제는 (1) versioned
WIT shape와 migration note, (2) max row/byte 및 credit exhaustion negative test, (3) guest drop·trap·disconnect
시 close exactly-once fixture, (4) worker bridge와 in-process의 공통 conformance evidence다.

### P7 request transaction baseline

`protrus:db@0.1.0`은 `begin(scope) -> transaction`과 transaction의 `query`, `commit`, `rollback`을
WIT resource로 노출한다. `RequestDbSession`은 driver/DSN/credential를 모르는 runtime-owned lifecycle
boundary다. host가 허용한 scope에서만 `DbExecutor`로 transaction을 열고, query
statement/parameter/result byte limit을 적용한다. commit과 rollback은 handle을 소비하며, request
finalizer와 `Drop`은 남은 모든 handle을 best-effort rollback한다. driver error가 하나 있어도 후속 handle
cleanup은 계속한다.

현재 component host는 명시적으로 `with_database`로 주입된 adapter가 없으면 `not_configured`를 반환한다.
`ComponentInvocation`은 immutable adapter/policy configuration을 revision target에 묶고 request마다 새
session을 생성한다. 따라서 transaction은 instance pool, route hot-swap, drain 경계를 넘어 재사용될 수 없다.
`DatabaseCapabilityRegistry`는 host application이 module ID마다 capability를 명시 grant/revoke하는
copy-on-write snapshot이며, 등록이 없으면 deny (`not_configured`)다. artifact가 DSN·credential·다른 module의
scope를 선택할 수는 없다. SQLx pool과 scope-admin persistence는 아직 열지 않았다. SQLx는 async driver인
반면 현재 WIT hostcall은 sync이므로, blocking bridge를 넣지 않고 async component hostcall 전환과 함께
adapter를 도입한다. cursor streaming은 credit/max row/byte 계약을 함께 추가할 때만 연다.

## 6. bridge 설계

bridge는 Java interface proxy의 이식물이 아니다. host service는 이름·input schema·output schema·
error set·idempotency 성격을 등록하고, artifact는 manifest에서 service name/version을 요청한다.

```text
bridge call = (service name, semantic version, canonical input bytes, deadline, trace context)
```

### P7 bridge ABI (implemented baseline)

`protrus:bridge@0.1.0`의 `bridge.call(service, version, input)`은 `result<list<u8>,
failure>`를 반환한다. `input`과 성공 출력은 host와 service 등록자가 합의한 canonical bytes이며, 기본
표현은 canonical JSON UTF-8이다. WIT는 DTO/Java class/bean name이나 reflection entry point를 노출하지
않는다.

- host는 정확한 `(service, semantic version)` key로만 handler를 등록한다. 미등록 key는 `not_found`로
  거절한다.
- input/output은 capability별 byte quota를 넘을 수 없고, cancellation 또는 deadline 뒤에는 handler를
  실행하지 않는다.
- handler failure는 `failure { code, message }`라는 guest-visible business outcome이다. raw host error,
  secret, stack trace는 전달하거나 audit에 기록하지 않는다.
- host는 호출 시 `(service, version, input byte length)`만 audit 후보로 보관한다. trace context와
  deadline은 invocation의 request-owned group에서 상속한다.

이는 Java의 `/__bridge/invoke` + interface reflection + HMAC 전송과 의도적으로 호환되지 않는다. Java
endpoint는 worker/main 프로세스 사이의 trusted HTTP hop을 인증하는 계약이고, Protrus component ABI는
동일 host process 내부의 capability boundary다. Java shared bean을 migration하려면 host application이
명시적 bridge service adapter를 등록하고 schema/version을 새로 선언해야 한다. 검증은 unknown service,
quota, cancellation, handler failure 및 successful canonical-byte round trip을 포함한다.

host의 Rust trait는 내부 adapter이며 ABI에 노출되지 않는다. schema-compatible change만 같은 major
version에서 허용하고, 호출 실패는 remote stack을 그대로 전달하지 않고 stable error code와 correlation
id를 반환한다.

worker parity를 위한 private frame baseline도 고정했다. `BridgeCall`은 operation id, exact service/version,
bounded input bytes를 가지며 `BridgeReply`는 success bytes 또는 stable error envelope 중 하나만 허용한다.
`WorkerAgent::serve_bridge_one`과 검증된 Unix control client가 handshake 뒤 한 번의 bridge call/reply를
왕복하며, shape/size validation과 output envelope 검증을 적용한다. `WorkerBridgeRegistry`는 exact
service/version routing과 `not_found`/stable failure envelope를 제공한다. HMAC HTTP parity와
stream/credit ABI는 별도 gate로 남긴다. verified worker/OCI runtime은 이 private bridge 호출을
lifecycle control과 같은 authenticated session으로 전달한다. Java `/__bridge/invoke`의 reflection
JSON/HMAC payload를 Rust protocol에 재사용하지 않는다.

### host service 등록과 module 선언 (설계 30 D12)

제품 host는 deployment마다 `HostBridgeServices`를 두고, 라이브러리 사용자가 `(service, version)`으로 handler를 등록한다.
module은 서명된 manifest `bridged_services`로 부를 service를 선언하고, 선언한 것만 닿는다(나머지는 `not_found`).
in-process module은 invocation의 bridge capability로 바로 부른다. worker module은 `worker.rpc-bridge`가 켜졌을 때 module마다
host가 여는 private socket으로 `BridgeCall`/`BridgeReply`를 주고받는다. worker의 component host는 `*` router capability로
모든 `bridge.call`을 그 socket에 넘기고, 선언 확인과 dispatch는 host가 한다. container module은 bridge를 쓸 수 없다(Java
container track과 같다).

## 7. ABI compatibility와 SDK

- artifact에는 `world` package/version 및 component interface digest를 기록한다.
- host는 지원하는 version 집합을 advertise하고 major mismatch를 prepare 전에 거부한다.
- minor version은 additive interface만 허용한다. host/guest가 모르는 optional interface는 grant하지 않는다.
- SDK는 WIT binding을 생성할 뿐 deployment API, host internals, secret을 포함하지 않는다.
- ABI golden fixture는 Rust guest 외에 최소 하나의 다른 language guest로 호환성을 검증한다.

## 8. acceptance tests

1. 선언하지 않은 capability import와 policy가 거절한 import는 instantiate 전에 실패한다.
2. cancellation, fuel, epoch deadline, memory limit이 각각 trace에 구별되어 기록되고 instance는 pool에 재사용되지 않는다.
3. transaction/cursor/stream resource가 request 종료·trap·guest drop에서 모두 release된다.
4. same-major additive ABI와 major mismatch가 명세대로 negotiate된다.
5. guest가 header injection, control route, secret/config key traversal을 시도해도 host policy를 넘지 못한다.
