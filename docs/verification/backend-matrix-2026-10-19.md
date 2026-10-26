# Backend / provisioning matrix — 2026-10-19

이 문서는 `ac3b230`의 구현을 검증한 결과다. 상세 criterion과 근거는
[JSON 행렬](backend-matrix-2026-10-19.json)에 기록했다. `partial`, `blocked`, `skipped`는
release pass가 아니다. 기준은 [검증 아키텍처](../design/20-verification-architecture.md)의
route, propagation, reporting, secrets, reconcile, legacy_scenario 여섯 항목이다.

## 현재 판정

| Backend | Provisioning off | Provisioning on |
| --- | --- | --- |
| WASM | **partial** — signed route, host restart, dependency 자동 재결합 통과; provisioning-on propagation 미검증 | **blocked** — 명시적 SQLite grant는 동작하지만 Protean in-process AP-on 계약과 propagation 미검증 |
| Worker | **partial** — signed route, 자동 generation 교체·sticky fallback, host restart와 drain 통과 | **partial** — PostgreSQL route와 자동 generation 교체, host restart, credential rotation, detach/reopen과 데이터 보존 통과 |
| OCI | **partial** — Docker control/lifecycle 및 gateway fixture 통과; provisioning-off propagation 미검증 | **partial** — signed PostgreSQL route와 자동 generation 교체, stale pair 교체, credential rotation, inspect·read-only mount, detach/reopen과 데이터 보존 통과 |

Worker × on은 `signed_worker_postgres_scope_routes_and_reuses_data_after_host_restart`에서 실제 PostgreSQL
16을 사용한다. OCI × on은 `signed_oci_postgres_scope_routes_and_reuses_data_after_host_restart`에서 production
Linux worker image와 signed gateway profile을 배포한다. OCI credential 문서는 loopback DB host만 내부
`pg`로 바꾸고 port/path를 보존한다. 이 fixture는 PostgreSQL의 host/internal port를 같게 설정한다.

## 이번 실행

- `cargo test -p protrus-host --test async_host_composition` — 7 passed, 1 ignored.
- `cargo test -p protrus-host stream_server_rejects_wrong_identity_unknown_service_and_closes_on_disconnect -- --nocapture` — passed.
- `PROTRUS_OCI_WORKER_IMAGE=protrus-worker-runtime:local cargo test -p protrus-host --test async_host_composition signed_oci_postgres_scope_routes_and_reuses_data_after_host_restart -- --ignored --nocapture` — passed.
- `cargo test -p protrus-host --test async_host_composition signed_worker_ -- --nocapture` — 4 passed.
- `cargo test -p protrus-host -p protrus-runtime-wasm --lib` — 20 host and 44 WASM tests passed.
- `cargo test -p protrus-gate` — 30 passed; reverse dependency propagation and sticky fallback unit scenario.
- `cargo test -p protrus-host --test async_host_composition` — 8 passed, 1 ignored; WASM propagation, worker off sticky fallback, and worker PostgreSQL propagation.
- `PROTRUS_OCI_WORKER_IMAGE=protrus-worker-runtime:local cargo test -p protrus-host --test async_host_composition signed_oci_postgres_scope_routes_and_reuses_data_after_host_restart -- --ignored --nocapture` — passed with OCI PostgreSQL provisioning-on propagation.
- Docker Engine 29.8.2, linux/aarch64; Rust 1.97.1. ABI 1 fixture digest: `sha256:ce66b83e48f8d247a0547f7be6499dea8d7533195b92e0b8132ea3ffc6a07164`. ABI 2 stream fixture digest: `sha256:321eae877b13b849a92fba10625c7e20d86f00f46b6c5295e8b2ab2ac8260565`.

P7 ABI 2 fixture는 in-process host와 production process worker route에서 동일한 host stream service를
open/read/EOF/close한다. worker UDS는 다른 deployment identity와 미등록 service를 거절하고 연결 종료 시
남은 producer를 닫는다. 이 검증은 WIT bridge stream에 대한 것이다. Public HTTP request/response body
streaming은 아직 구현·검증 대상이다.

## 남은 release gate

- WASM provisioning-on 및 OCI provisioning-off 셀의 dependency generation update를 검증한다. WASM off와 worker/OCI
  provisioning-on에서는 실패 dependent의 sticky fallback까지 해당 backend route 호출로 추가 증명한다.
- REST/MCP 상태의 artifact·dependency 값은 worker off/on 및 OCI on에서 일치한다. `runtimeId`의 고정값 `rust`를 실제 worker/container identity로 연결하고 WASM·OCI off까지 비교한다.
- process argv/environment와 config/error/trace를 포함한 secret 검사를 실행한다.
- Java `poc` 및 `java_mcp` consumer 시나리오 runner를 이식해 각 셀에 연결한다.
- WASM provisioning-on의 Protean no-scope 계약을 판정하고, 셀별 실행 시간·fixture digest·cleanup scan을 자동 보고한다.

이 항목들이 남아 전체 release verdict는 **blocked**다. 2026-10-12 보고서는 당시 증거의 기록으로 보존한다.
