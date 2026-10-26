# Backend / provisioning matrix — 2026-10-20

이 문서는 구현 revision `e0ec1bb`의 검증 결과다. 상세 criterion과 실행 근거는
[JSON 행렬](backend-matrix-2026-10-20.json)에 기록했다. 여섯 backend/provisioning cell에서 dependency
generation 자동 재결합과 재결합 실패 시 기존 binding·route 유지가 모두 통과했다.

## 현재 판정

| Backend | Provisioning off | Provisioning on |
| --- | --- | --- |
| WASM | **skipped** — route·propagation·reconcile·runtimeId `main` reporting 통과; legacy scenario 미실행 | **pass** — route·propagation·reconcile·reporting 통과; secrets와 legacy는 not_applicable(spawn된 자격증명 없음 · in-process AP-on 구성 불가, 설계 29 non-parity) |
| Worker | **partial** — route·propagation·runtimeId reporting 통과; secret·legacy gate 미완료 | **partial** — PostgreSQL scope lifecycle·propagation·runtimeId reporting 통과; secret·legacy gate 미완료 |
| OCI | **partial** — signed route·sticky propagation·container runtimeId reporting 통과; secret·legacy gate 미완료 | **partial** — PostgreSQL scope lifecycle·propagation·container runtimeId reporting 통과; secret·legacy gate 미완료 |

실패 경로는 보관 artifact를 fixture 실행 중 손상시켜 자동 재결합의 검증을 실패시키고, 이전 consumer revision의
observed dependency generation과 실제 route 응답이 유지되는지 확인한다. 원본 artifact를 복구한 뒤 fixture를
정리하며, OCI 컨테이너 cleanup scan도 통과했다.

## 실행 결과

- `cargo test -p protrus-gate` — 30 passed.
- `cargo test -p protrus-host --test async_host_composition` — 8 passed, 1 ignored.
- `PROTRUS_OCI_WORKER_IMAGE=protrus-worker-runtime:local cargo test -p protrus-host --test async_host_composition signed_oci_postgres_scope_routes_and_reuses_data_after_host_restart -- --ignored --nocapture` — passed; OCI on/off propagation 및 PostgreSQL lifecycle.
- runtime reporting: worker off/on과 OCI on에서 REST/MCP `runtimeId`가 각 worker handshake 또는 container ID와 일치함을 통합 테스트로 확인했다. WASM runtime ID는 `main`이다.
- `cargo check -p protrus-web -p protrus-runtime-worker -p protrus-runtime-oci -p protrus-gate -p protrus-host` 및 REST/MCP status unit tests — passed.
- `cargo test -p protrus-web` — 39 passed, 1 failed. 실패한 `async_component_data_plane_installs_and_removes_the_pinned_revision`은 fixture WebAssembly parse error를 냈다.
- `docker ps -a` fixture cleanup scan — 남은 OCI/PostgreSQL 테스트 컨테이너 없음.

전체 release verdict는 아직 **blocked**다. reporting은 여섯 셀 모두 통과했다(WASM grant 구성 변형은 이 갱신과 함께 추가). 남은 gate는 config/error/trace까지 포함한 secret scan,
Java consumer scenario 이식, 셀별 실행 시간 자동 기록이다. WASM provisioning-on의 scope 계약은 `8be0c7a`에서 Java AP-off
parity(scope 무시 + 구조화 경고)로 결정했다.
