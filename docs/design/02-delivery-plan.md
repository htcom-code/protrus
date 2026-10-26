# 02 — 단계별 구현 및 검증 계획

각 단계는 이전 단계의 계약 위에만 쌓는다. 기능 목록이 아니라 독립적으로 실행 가능한
vertical slice가 단위다. `완료` 표시는 아래 완료 조건과 검증을 모두 충족할 때만 사용한다.

| 단계 | 산출물 | 완료 조건 |
| --- | --- | --- |
| P0 | workspace, domain model, error/audit conventions | `ModuleRecord` canonical serialization과 상태 전이 단위 테스트 |
| P1 | filesystem store, control-plane skeleton, route registry | fixture artifact install → GET → uninstall이 단일 프로세스에서 동작 |
| P2 | WASM in-process PoC와 SDK/ABI | pool + atomic swap + cancellation + leak/drain probe 통과 |
| P3 | gate pipeline, approval, reconcile, generation registry | 실패가 기존 ACTIVE를 보존하고 restart가 desired state를 복구 |
| P4 | worker backend와 supervisor | restart/secret absence/runtime probe + private bridge frame·registry baseline; stream ABI는 P7 |
| P5 | container backend와 hardening | OCI lifecycle + proxy + security profile 검증; egress claim은 별도 PoC |
| P6 | REST admin 및 MCP adapter | 두 surface가 동일 command schema/인가 경계를 사용 |
| P7 | data/bridge capability | transaction/DB scope/streaming을 명시적 ABI와 lifecycle으로 검증 |
| P8 | trace, metrics, debug surface | module/generation/runtime correlation과 opt-in debug gate |
| P9 | SDK, examples, bilingual docs, release gate | 소비자 프로젝트가 artifact를 재현·운영할 수 있음 |

## P0 — foundation

초기 crate 후보는 `protrus-core`, `protrus-store-fs`, `protrus-router`, `protrus-gate`다. 아직
WASM/HTTP/DB crate를 core에 강제 의존시키지 않는다. public model은 serde canonicalization 규칙을
갖고, 서명 대상과 server-observed field를 분리한다.

이 단계에서 고정한 결정은 [artifact·서명·저장소 명세](03-artifact-and-store.md)를 따른다.
즉 manifest는 canonical JSON, artifact identity는 framed SHA-256, module id는 제한된 ASCII
형식, audit은 filesystem append-only logical record로 시작한다. 보존 기간과 tamper-proof storage는
host deployment policy 및 후속 store adapter의 책임으로 남기되, core state machine의 의미를 바꾸지 않는다.

## P1 — 저장·배포·라우팅 최소 수직 절단

fixture backend로 `RuntimeBackend` protocol을 먼저 검증한다. 실제 WASM보다 먼저 store transaction,
gate ordering, route conflict, rollback, reconcile의 정확성을 고정하기 위함이다.

필수 시나리오:

1. install이 durable write와 activation 뒤에 route를 제공한다.
2. route conflict / prepare failure / live verification failure가 기존 active route를 보존한다.
3. approval required일 때 pending artifact가 절대 route를 만들지 않는다.
4. restart 후 active만 reconcile하며 pending/inactive는 노출하지 않는다.

## P2 — 가장 큰 기술 위험: WASM hot swap

P2는 이후의 설계 가정을 승인하는 PoC gate다. 이 단계 전에는 worker/container API를 대량 구현하지
않는다. artifact A가 요청을 처리하는 동안 artifact B를 준비하고 route를 교체한 뒤, A의 inflight
요청이 완료·drain되고 B가 새 요청만 처리하는 것을 관찰한다.

필수 검증:

- A/B 응답 version으로 atomic cutover를 증명한다.
- B의 compile/instantiate/verification 실패 시 A가 계속 응답한다.
- deadline/cancellation 후 instance가 pool에 오염되지 않는다.
- 반복 update/uninstall 후 WASM store, task, socket, file handle이 누적되지 않는다.
- ABI version mismatch와 미선언 capability 요청은 activation 전에 거부한다.

## P3 — promotion과 dependency generation

P3에서 fixture backend와 WASM backend 양쪽에 gate를 적용한다. 테스트 → policy → approval → live
verification의 순서는 어떠한 API에도 우회 경로가 없어야 한다. generation registry는 content digest
기반 idempotency, 역의존 인덱스, runtime-observed binding 및 sticky 상태를 제공한다.

## P4/P5 — 격리 확장

Protean에서 정한 6개 조합을 Protrus에도 적용한다.

| backend | auto-provision off | auto-provision on |
| --- | --- | --- |
| in-process WASM | PoC | PoC |
| worker process | PoC | PoC |
| container worker | PoC | PoC |

모든 칸에서 다음을 증명한다: route 작동, dependency 갱신과 sticky fallback, 실제 상태 보고,
secret 비노출, restart/reconcile/scope 재사용, 기존 시나리오 회귀 없음. skip은 CI에서 성공으로
처리하지 않는다. 성능 수치와 메모리 벤치마크는 이 기능 gate와 분리한다.

## P6 이후

MCP는 deployment RCE 표면이므로 기본 비활성이다. HTTP와 stdio transport는 동일 dispatcher와
schema를 공유한다. authorization은 host가 제공하는 principal/authorizer trait를 통해 적용하고,
tool annotation·output schema·cancellation·progress는 protocol compliance 테스트로 고정한다.

데이터 접근과 bridge는 "호스트 번들/명시적 capability/정리 가능한 리소스" 원칙을 유지한다.
특히 transaction과 stream은 단순 JSON RPC에 숨기지 않고 lifetime 및 cancellation을 포함한 ABI로
별도 설계한다.

## 선행 설계 백로그

다음 문서는 P0 구현 전에 추가한다.

1. artifact manifest와 signature canonicalization 명세
2. WIT world 및 capability/권한 모델
3. `RuntimeBackend` prepare/activate/drain 정확한 오류·소유권 명세
4. filesystem store 원자성, locking, reconcile crash matrix
5. worker protocol과 secret 전달 방식
6. route conflict 및 proxy forwarding 규칙
