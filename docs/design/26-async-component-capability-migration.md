# 26 — Async component capability 전환

## 1. 결정

`protrus:db`와 이후 bridge/stream hostcall은 async I/O를 필요로 한다. SQLx `Pool::begin`과 query를
현재 sync component hostcall에서 `block_on`하거나 별도 thread pool으로 숨기지 않는다. 그 방식은 Axum
runtime worker를 block하고 request cancellation, deadline, DB connection lease의 ownership을 흐린다.

따라서 SQLx adapter보다 먼저 Wasmtime component invocation을 async bindings로 전환한다. WIT wire shape는
`protrus:module@0.1.0`을 유지한다. 바뀌는 것은 host execution model이며, async hostcall이 guest에게는
여전히 blocking call처럼 보이되 host는 await 가능한 I/O를 수행한다.

## 2. source/implementation evidence

- Wasmtime 38 bindgen은 import/export별 `async` 옵션과 `Config::async_support(true)`를 제공한다. async
  component는 `instantiate_async`와 async export call로 실행해야 한다.
- SQLx `Pool::begin`이 async transaction을 만들며, transaction은 commit/rollback 전에 drop되면 rollback을
  시도한다. Protrus는 이 driver safety net에만 의존하지 않고 request finalizer가 명시 rollback한다.
- 현재 `component_host`는 sync `call_handle`, thread-based epoch deadline, request-local
  `CancellationToken`을 사용한다. `RequestDbSession` 및 `DatabaseCapabilityRegistry`는 이미 request/revision
  ownership을 분리했으므로 async executor trait로 교체할 준비가 되어 있다.

## 3. migration slices

| slice | change | compatibility / gate |
| --- | --- | --- |
| A | `bindings_sync`를 유지한 채 `bindings_async`를 별도 module로 생성 | existing TinyGo sync fixture와 모든 P2/M3 test 유지 |
| B | async engine/linker/store path와 `invoke_async` 추가 | sync router는 기존 path, async fixture만 새 path |
| C | `AsyncDbExecutor`/`AsyncDbTransaction`과 async request finalizer | cancellation/deadline/race에서 every lease releases |
| D | `protrus-store-sqlx` optional crate, first SQLite then Postgres | runtime crate does not depend on SQLx type |
| E | web dispatcher가 async invocation 선택 | library dispatcher selection implemented; production host composition remains a separate gate |
| F | production host composition for async Wasm, if adopted | no bootstrap key or runtime mode until parity/non-parity decision is recorded |

동일 WIT world를 sync와 async linker가 동시에 제공하는 동안 artifact manifest에는 execution profile을
기록하지 않는다. host가 capability grant를 가진 target만 async path로 선택한다. async resource fixture가
실제 도입된 뒤에만 manifest-level mode pin을 추가할지 결정한다.

Slice A는 `async_component_host` module과 `async_component_engine()`으로 구현됐다. 기존
`component_host`는 sync binding/engine을 그대로 유지한다. 이 slice에는 linker나 serving route가 없으므로
artifact traffic은 아직 sync path만 사용한다.

Slice B preparation은 모든 current WIT import를 가진 async linker까지 구현됐다. 기존 TinyGo component를
async store에서 `instantiate_async`했을 때 guest `_initialize` trap이 재현되어, 해당 sync fixture를 async
artifact fixture로 재사용할 수 없음이 확인됐다. 따라서 web dispatcher에는 연결하지 않는다. Slice B를
닫으려면 TinyGo 또는 Rust guest로 만든 async-compatible component fixture와
`instantiate_async`/async export integration test가 먼저 필요하다. async bridge는 host-owned
service/version registry로 연결했다. DB는 Slice C에서 `AsyncDbExecutor`와 `AsyncRequestDbSession`으로 대체했다.
host가 명시적으로 executor/policy를 주입한 invocation만 async `begin/query/commit/rollback`을 사용할 수
있으며, scope/quota 검증, cancellation, resource drop, request-end `finish` rollback을 같은 session이
소유한다. bridge는 service/version allow-list, call/input/output quota, cancellation을 적용하며, 미등록
service는 `not_found`로 거부한다. `invoke_component_http_async`는 instantiate 실패와 export 성공·guest error·trap 모두에서
`finish`를 await한다. 아직 web dispatcher가 async invocation을 선택하지 않으므로, Slice E는 이 boundary를
호출만 해야 하며 별도 finalizer를 만들지 않는다.

WASI-free guest fixture의 `/bridge` 경로가 `echo@1` service를 호출하고, async host integration test가
host-registered handler의 `guest-bridge` bytes를 회수한다. 이 검증으로 bridge service selection과 bounded
result path를 닫았지만, production bridge transport/auth와 worker RPC parity는 별도 P4/P7 gate다.

`component_dispatch_router_with_async`는 host가 등록한 exact `(module id, revision)` async target을 같은
immutable route snapshot에서 선택한다. execution profile은 request나 artifact manifest에 노출되지 않는다.
`AsyncComponentDataPlaneActivation`은 signed artifact digest/module/revision을 검증해 route publish 전에
target을 등록하고, deployment service가 drain을 마친 revision만 제거한다. host는 async activation과 async
router를 같은 registry로 구성해야 한다.

`protrus-host` binary는 OCI worker composition을 유지하면서 별도 `execution_mode: "async-wasm"` topology를
제공한다. Async Wasm mode는 signed component activation, startup reconcile, exact route snapshot dispatch와
host-owned SQLite scope pool을 연결한다. execution mode를 생략한 기존 bootstrap은 OCI로 처리한다.

### Production host composition decision (adopted)

Protean의 `worker.runtime`은 `embed` 또는 `sidecar`이며, worker process/container topology를 선택한다.
현재 확인한 Java production source에는 Wasmtime async component runtime에 대응하는 실행 모드가 없다.
따라서 `protrus-host`가 async Wasm을 production에서 실행하도록 확장하는 것은 direct parity가 아니며,
별도 runtime topology를 추가하는 non-parity 제안이다.

2026-10-06에 async Wasm production composition을 도입하기로 결정했다. DB binding은 artifact schema를 확장하지
않고 private host bootstrap의 module ID → 허용 scope 목록과 scope → SQLite pool 설정으로 관리한다. 이 매핑은
revision 간 자동 승계가 host 운영자 설정의 책임임을 의미한다. scope pool은 host가 열고, module별 `DbPolicy`는
activation 시 revision target에 고정한다. 초기 production slice는 SQLite pool adapter를 제공하며, PostgreSQL과
MySQL adapter는 현재의 embedding integration으로 계속 사용할 수 있으나 async host bootstrap 지원은 별도 확장이다.

- **사유:** async Wasm component와 capability ABI는 Protean JVM worker runtime에 대응물이 없는 non-parity 실행
  topology다.
- **사용자 영향:** 운영자는 OCI worker와 별도로 async component runtime을 선택하고, private bootstrap에서 module의
  DB scope 권한과 각 scope의 SQLite pool 경로를 관리한다. 이는 Protean의 DB auto-provision/scope admin 기능과
  동일하지 않으며 DB 파일과 권한 수명은 운영자가 관리한다.
- **migration note:** OCI bootstrap 입력은 기존대로 유지한다. Async Wasm은 bootstrap JSON의
  `execution_mode: "async-wasm"`을 선택하고 `sqlite_scopes` 및 선택적인 `module_db_scopes`를 구성한다. mode를
  생략한 기존 OCI 입력은 OCI로 처리한다. 기존 signed artifact 형식은 바뀌지 않는다.
- **검증 조건:** signed artifact activation, 동일 route snapshot dispatch, failed activation rollback, revision drain,
  graceful shutdown 중 in-flight request finalizer 완료, module별 scope 제한 및 미등록 scope 거부, OCI 경로 회귀를
  production composition 경로에서 검증한다.

이 결정은 DB capability를 모든 module에 자동 허용하지 않는다. module mapping이 없으면 component에 DB capability가
주입되지 않고, 등록되지 않은 scope는 module policy와 executor 양쪽에서 거부된다.

Async Wasm bootstrap 예시:

```json
{
  "execution_mode": "async-wasm",
  "state_root": "/var/lib/protrus/state",
  "artifact_root": "/var/lib/protrus/artifacts",
  "trusted_signers_hex": { "release": "<64 hex characters>" },
  "allowed_capabilities": ["db"],
  "sqlite_scopes": { "orders": "sqlite:///var/lib/protrus/db/orders.sqlite?mode=rwc" },
  "module_db_scopes": { "orders-api": ["orders"] }
}
```

기존 OCI bootstrap 파일은 `execution_mode`를 생략할 수 있고 OCI로 유지된다. SQLite 파일 디렉터리는 운영자가
미리 만들고 host 프로세스에 적절한 권한을 부여한다.

### Production composition gate evidence

- `async_host_composition::signed_activation_failure_rolls_back_and_successful_revision_drains_old_target` 확인:
  서명된 target 배포, malformed component 및 linker에 없는 import의 activation rollback, 기존 revision route 유지,
  성공한 revision 교체와 이전 invocation 제거, process restart reconcile 뒤 target 복구.
- `async_host_composition::database_grants_reject_unassigned_modules_and_unknown_scopes_and_shutdown_rolls_back`
  확인: DB grant 없는 활성화 거부, 등록된 scope query, module policy의 unknown scope 거부, guest transaction 도중
  graceful server stop 및 fuel interruption 뒤 rollback 보존.
- `async_host_composition::bootstrap_rejects_module_scope_grants_without_a_registered_pool` 확인: pool이 없는
  scope를 module grant에 연결하면 bootstrap에서 거부.
- `host_binary_e2e::host_binary_defaults_to_oci_and_binds_its_listener_without_launching_a_worker` 확인: 기존
  OCI 설정에서 execution mode를 생략해도 binary가 OCI control plane으로 시작.
- `cargo test -p protrus-host -p protrus-gate -p protrus-web` 성공: host 통합/OCI E2E, deployment gate 및 web async
  dispatcher regression suite 통과.

Production activation은 route publication 전에 `Component::new`, async linker의 동기 `instantiate_pre`, 필수
`handle` export 존재를 검증한다. 따라서 linker에 없는 import와 컴포넌트 parse/compile 실패는 기존 revision을
보존하며 activation에서 rollback된다. 실제 async instance 생성과 start-time 동작은 여전히 첫 요청에 수행되므로,
그 단계의 trap은 최초 요청 실패로 나타날 수 있다.

Async invocation도 sync 경로와 동일한 epoch deadline을 사용한다. deadline thread가 cancellation을 먼저
전파하고 epoch을 증가시키며, export 완료 후 DB finalizer를 실행한 다음 `deadline exceeded`를 반환한다.
따라서 web adapter는 이 결과를 504/`deadline`으로 분류하고, cancellation·fuel·drain은 기존 503 계열로
분류한다. 이는 `protrus-web` library dispatcher 경로의 보장이며, production `protrus-host`의 async-wasm
composition도 이 adapter를 사용한다. OCI deployment graph는 계속 기존 worker dispatch 경로를 사용한다.

현재 `cargo component` Rust fixture는 `wasi:cli/environment@0.2.3`를 import하며 Protrus의 explicit WASI
deny 정책에서 거절된다. WASI를 linker에 열어 fixture를 통과시키지 않는다. Slice B fixture는 WASI 없는
component를 별도 생성해야 한다. `poc/module-component/build-async-fixture.sh`는
`wasm32-unknown-unknown` core module을 WASI adapter 없이 componentize하며, resulting fixture는 async
linker의 `instantiate_async` regression test와 async HTTP export-call regression test를 통과한다.
따라서 Slice B의 fixture/instantiate/export gate는 닫혔다. Slice E의 web selection은 exact
`(module id, revision)` registry를 통해 구현됐고 sync fallback과 같은 immutable route snapshot을 사용한다.
web dispatcher는 async invocation을 request handler와 별도 task에서 소유한다. handler future가 drop되면
request cancellation token이 취소되고 Wasmtime epoch을 증가시킨다. invocation task는 drop되지 않으므로
component가 trap/hostcall cancellation으로 빠져나온 뒤 request DB finalizer가 rollback을 await한다.
`protrus-web`의 `client_disconnect_cancels_async_invocation_and_rolls_back_its_db_lease` 통합 테스트는 DB
query가 대기 중인 구 revision 요청의 실제 loopback HTTP 연결을 끊고 route를 신 revision으로 교체한 다음,
신 revision 응답과 이전 invocation의 rollback 한 번을 검증한다. 같은 시나리오에서 deployment backend가
첫 drain 호출에 deadline 오류를 반환하면 이전 async target을 유지하고, 요청 rollback 완료 뒤 drain 재시도가
성공해야 이전 target을 제거한다. 새 revision은 이전 request DB capability를 받지 않는다.
disconnect된 요청 trace에는 기존 mapping과 동일하게 HTTP 503 및 `cancelled` reason을 기록한다.

`protrus-store-sqlx`의 SQLite integration test도 `/db-bridge` fixture에서 transaction을 연 뒤 pending
bridge를 cancellation하고, finalizer 완료 후 max-connection-one pool에서 새 lease acquire가 성공하는 것을
확인한다. 이 테스트는 실제 SQLx connection 반환을 검증하며, web/deployment lifecycle 통합 테스트는 fake
executor로 exactly-once rollback 순서를 검증한다. SQLite는 이 검증용 adapter이고 production tenant
isolation을 의미하지 않는다.

Postgres/MySQL executor는 backend feature compile 및 disposable live-server 통합 검증을 통과했다. 각 backend
테스트는 별도 scope user로 typed binds, 다른 schema/database 접근 거부, rollback, pool lease 재취득을 확인한다.
MySQL은 prepared statement protocol로 transaction control SQL을 실행할 수 없어 SQLx `Pool::begin` transaction
API를 사용한다. 운영별 pool/credential 연결은 [scope pool 운영 안내](../operations/async-sqlx-scope-pools.md)를
따른다.
취소 시 query future를 중단하고 request finalizer가 rollback을 시도한다. 드라이버가 중단된 작업의 연결을
정리할 수 없으면 SQLx pool 반환 경로가 연결을 검사/폐기한다. 업무 DB의 statement 자체를 강제 중단하는
server-side timeout 정책은 이번 adapter가 설정하지 않는다.

## 4. async execution contract

1. `ComponentInvocation::invoke_async`는 request-owned cancellation group, revision target, trace context를
   sync path와 동일하게 받는다.
2. deadline은 epoch interruption을 유지하되 hostcall await에도 cancellation token/deadline budget을 전달한다.
   timeout 뒤 새 DB begin/query는 시작하지 않으며, 이미 시작한 driver future는 adapter-defined close/rollback
   escalation으로 정리한다.
3. WIT `transaction` resource의 guest drop, component trap, response completion, drain deadline은 모두 하나의
   request finalizer로 합류한다. commit/rollback 이후 resource re-use는 stable `transaction_not_found`다.
4. `AsyncDbExecutor`는 `Pool`/connection/transaction을 host internal로만 보관한다. WIT에는 scope name,
   statement, canonical parameter bytes, bounded result bytes만 남는다.
5. async hostcall error는 `failure { code, message }` 또는 component trap으로 분류한다. SQL state, URL,
   credential, raw query parameter는 guest result/audit/trace에 넣지 않는다.

## 5. SQLx crate boundary

```text
protrus-runtime-wasm     AsyncDbExecutor trait, WIT adapter, no SQLx dependency
protrus-store-sqlx       feature-gated Sqlx*Executor implementations, pool/scope lifecycle
protrus-web              async component dispatch only
```

`protrus-store-sqlx`는 default workspace build에서 제외된 optional runtime integration이다. SQLite, Postgres,
MySQL adapter는 host-owned scope-mapped pools를 사용하며, 이 crate는 scope provisioning을 하지 않는다.
SQLite를 production tenant isolation과 동치라고 주장하지 않는다.

### Postgres/MySQL adapter baseline 및 non-parity

Protean의 `DbDialect`/`DbScopeProvisioner`는 scope마다 MySQL database 또는 PostgreSQL schema와 전용 계정을
만들고 GRANT로 격리한다. `PostgresScopeProvisioningTest`와 `MySqlScopeProvisioningTest`는 다른 scope에 대한
접근 거부, detach 뒤 데이터 보존, destroy/re-provision을 검증한다. module은 Spring/JDBC의 일반 parameter
타입과 `DataSource`를 사용하므로 query 값의 별도 wire encoding은 없다.

Protrus에서는 adapter와 scope provisioning을 분리한다. **이번 SQLx adapter는 DB/schema/role을 만들거나
삭제하지 않고**, host가 미리 격리해 만든 pool을 정확한 scope name에 매핑한다. `begin(scope)`는 등록된 scope만
선택하고 unknown scope는 acquire 전에 실패한다. host가 같은 pool을 여러 scope에 직접 재사용하면 그 scope들은
DB 권한상 격리되지 않는다. Operator provisioning과 scope admin은 별도 gate다.

WIT의 기존 `parameters: list<u8>`를 다음 canonical JSON array bytes로 해석한다. 입력 bytes는
`serde_json::to_vec`의 canonical serialization과 정확히 같아야 한다. 각 array 원소는 `null`, boolean,
signed 64-bit integer, finite number, string 또는 단일 `$bytes` key를 가진 standard-Base64 object다.
중첩 array/object, unsigned 64-bit 범위 초과, invalid/non-canonical JSON은 driver acquire 전에 거부한다.
빈 parameter set은 empty byte list가 아니라 `[]` (`b"[]"`)다. 쿼리의 placeholder 문법은 backend-native다
(`?` for SQLite/MySQL, `$1`… for PostgreSQL). 결과는 기존과 같이 첫 column의 bytes로 제한한다.

이는 **의도적 non-parity**다. WIT value bytes를 type-erased JDBC parameters와 동치로 취급할 수 없고, Rust는
module에 임의 JDBC type/connection을 노출하지 않는다. 기존 Protrus 소비자는 opaque bytes를 보냈다면 canonical
array로 변경해야 한다. 예: no arguments는 `[]`; binary 값은 `{"$bytes":"<base64>"}`. SQL text와 backend
placeholder는 그대로 두고, parameter value만 새 encoding으로 migration한다. canonical encoding positive/negative
cases, 각 backend feature compile, SQLite typed binding, unknown scope 거부, 세 backend transaction cleanup과
pool lease 재취득 검증은 통과했다. Postgres/MySQL disposable live-server 테스트와 실행 절차는
`crates/protrus-store-sqlx/test-live-backends.sh`에 있다.

Slice D의 첫 구현은 `protrus-store-sqlx`의 `sqlite` feature다. `SqliteExecutor`는 host-owned
scope-mapped `SqlitePool`에서 scope 검증 이후 connection을 acquire하고 `BEGIN`/`COMMIT`/`ROLLBACK`을 명시적으로
수행한다. SQLx error detail은 guest failure message로 노출하지 않고 안정적인 `driver_error`로 축약한다.
parameter는 앞서 정의한 canonical array에서 decode한 뒤 prepared binds로 전달한다. query 결과는 bounded WIT byte
result의 첫 column으로 제한하며, 일반적인 row/cursor streaming은 P7 stream contract가 정해질 때까지 지원하지
않는다.

WASI-free Rust guest fixture의 `/db` 경로가 `begin("test")` → `SELECT payload FROM records` →
`rollback`을 실행하고, SQLite feature integration test가 host pool을 통해 `guest-db` bytes를 회수하는
end-to-end 검증도 추가했다. 이 fixture는 production schema나 tenant provisioning 계약을 의미하지 않는다.

## 6. required verification

1. async DB success/driver failure/cancellation/deadline의 invocation trace reason을 보존한다. success와
   driver failure의 lease 반환은 실제 backend 테스트로, cancellation의 lease 반환은 SQLite SQLx 테스트로,
   status/error mapping은 trace unit test로 확인한다.
2. guest `drop(transaction)`, trap, HTTP disconnect, deployment drain, component replacement에서 rollback이
   exactly once 시도되고 pool lease가 돌아온다. resource drop/trap은 SQLite 데이터 보존 및 pool 재취득으로,
   disconnect/drain/hot-swap은 web integration test의 rollback event로 확인한다.
3. quota/scope denial이 `Pool::begin` 전에 발생하며 unknown module은 pool을 acquire하지 않는다.
4. async DB component hot-swap 중 old revision transaction은 drain deadline까지 정리되고 new revision이 old
   scope/pool handle을 받지 않는다.
5. sync fixture, bridge fixture, current REST/SSE behavior가 async migration의 regression suite를 통과한다.

## 7. non-goals

- sync hostcall 위의 hidden `block_on` 또는 unbounded blocking worker pool
- guest-provided JDBC/SQLx URL, driver feature, credential, raw connection
- v1 nested transaction/savepoint exposure
- cursor/row streaming without credit, byte/row quota, deadline, and drop cleanup
