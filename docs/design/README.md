# Protrus 설계 문서

Protrus는 Protean의 동적 모듈 플랫폼을 Rust로 이식한다. 이 디렉터리는 구현보다 먼저
고정해야 할 계약과, 그 계약을 검증 가능한 단위로 구현하는 순서를 기록한다.

## 문서 순서

1. [00-scope-and-invariants.md](00-scope-and-invariants.md) — 이식 대상, 비목표, 반드시 보존할 계약
2. [01-runtime-architecture.md](01-runtime-architecture.md) — 런타임 경계, 모듈 모델, 교체 프로토콜
3. [02-delivery-plan.md](02-delivery-plan.md) — 단계, 각 단계의 완료 조건과 PoC 게이트
4. [03-artifact-and-store.md](03-artifact-and-store.md) — artifact 경계, 서명, 파일 저장소 crash 규칙
5. [04-deployment-and-runtime-protocol.md](04-deployment-and-runtime-protocol.md) — 배포 transaction, backend lifecycle, route ownership
6. [05-worker-protocol.md](05-worker-protocol.md) — worker/container control protocol과 감독 경계
7. [06-java-rust-gap-and-library-study.md](06-java-rust-gap-and-library-study.md) — Java/Spring 이식 차이와 Rust 후보 조사
8. [07-wasm-abi-and-capabilities.md](07-wasm-abi-and-capabilities.md) — WIT ABI, capability 권한과 resource lifetime
9. [08-control-plane-contract.md](08-control-plane-contract.md) — REST/MCP command·query·error 계약
10. [09-data-observability-and-operations.md](09-data-observability-and-operations.md) — DB scope, trace, config, 운영 계약
11. [10-security-and-verification.md](10-security-and-verification.md) — 위협 경계와 CI/PoC 완료 조건
12. [11-crate-layout-and-implementation-order.md](11-crate-layout-and-implementation-order.md) — crate API 경계와 구현 백로그
13. [12-protean-parity-matrix.md](12-protean-parity-matrix.md) — Protean 기능별 이식 범위·대체 방식·단계
14. [13-console-sse-contract.md](13-console-sse-contract.md) — Protean Console 호환 SSE 관측 스트림
15. [14-source-analysis-and-design-gap.md](14-source-analysis-and-design-gap.md) — 전체 소스 재분석 기준과 설계 누락 추적표
16. [15-consumer-examples-contract.md](15-consumer-examples-contract.md) — Quickstart·OAuth MCP 소비자 예제 계약
17. [16-console-history-and-trace-query-contract.md](16-console-history-and-trace-query-contract.md) — Console REST fallback·history·검색 계약
18. [17-mcp-session-and-extension-contract.md](17-mcp-session-and-extension-contract.md) — MCP 세션·replay·subscription·extension 계약
19. [18-artifact-delta-and-canary-contract.md](18-artifact-delta-and-canary-contract.md) — patch·resource·canary update 계약
20. [19-source-evidence-to-rust-plan.md](19-source-evidence-to-rust-plan.md) — Java source/test evidence 기반 Rust 이식 계획
21. [20-verification-architecture.md](20-verification-architecture.md) — unit·conformance·PoC·MCP scenario 검증 설계
22. [21-implementation-ready-baseline.md](21-implementation-ready-baseline.md) — v1 고정 결정과 구현 시작 gate
23. [22-p2-wasm-poc-result.md](22-p2-wasm-poc-result.md) — Wasmtime lifecycle PoC 결과와 미해결 gate
24. [24-http-admin-route-parity.md](24-http-admin-route-parity.md) — Protean admin URL 근거와 공개 조건
25. [25-module-http-dispatch-boundary.md](25-module-http-dispatch-boundary.md) — component routing과 lifecycle 경계
26. [26-async-component-capability-migration.md](26-async-component-capability-migration.md) — async hostcall·SQLx 도입 순서

## 기준과 상태

- 기준 구현: [Protean](https://github.com/htcom-code/protean)의 Java 구현과 `docs/guide/` 영문 가이드.
- 설계 기준일: 2026-09-18.
- 이 문서들은 Protrus의 설계 기록이며 저장소와 함께 관리한다.
- `확정`은 Protrus가 따라야 할 설계 결정, `검증 필요`는 코드 작성 전에 독립 PoC로
  닫아야 하는 위험이다. Java의 내부 구현을 기계적으로 재현한다는 뜻은 아니다.

## 운영 문서

- [Protrus Docker OCI host runbook](../operations/protrus-host-runbook.md) — bootstrap, pair lifecycle,
  rollback, and private watcher telemetry.

## 용어

- **control plane**: 모듈 배포·승인·관측·설정을 다루는 관리 API/MCP 표면.
- **data plane**: 배포된 모듈의 실제 HTTP 요청 실행 경로.
- **artifact**: 재현 가능한 모듈 입력(소스, 리소스, 매니페스트, 서명). 실행 중 생성된
  바이트코드나 호스트 고유 상태는 artifact가 아니다.
- **generation**: 불변 의존성 스냅샷. 새 라이브러리 게시가 기존 generation을 수정하지 않는다.
- **sticky fallback**: 새 generation으로의 전환이 실패해도 현재 정상 generation을 계속 서빙하는 정책.
