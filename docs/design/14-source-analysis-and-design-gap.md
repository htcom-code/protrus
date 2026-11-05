# 14 — 기준 소스 재분석과 설계 누락 추적표

## 1. 목적과 완료 기준

이 문서는 Protrus 설계가 Protean의 실제 producer·consumer 계약을 빠뜨리지 않도록 하는 기준표다.
가이드 문서는 기능 탐색용 보조 자료이며, 설계의 정본은 소스와 회귀 테스트다. 특히 별도 저장소인
`protean-console`과 두 consumer example은 optional UI/example이 아니라 외부 계약을 검증하는 소비자다.

**완료 판단 규칙:** 각 source cluster는 (a) 외부 계약, (b) state/ownership, (c) failure/cleanup,
(d) test evidence, (e) Protrus 대응 설계 문서를 모두 가져야 한다. 하나라도 없으면 전체 설계 완료라고
표시하지 않는다.

## 2. 분석 대상 인벤토리

| 대상 | 규모 | 역할 |
| --- | ---: | --- |
| `../protean/src/main/java/org/htcom/protean` | 192 Java 파일 | 플랫폼 producer 구현 |
| `../protean/src/test/java/org/htcom/protean` | 기능별 회귀·PoC 테스트 | 동작 및 failure contract 정본 |
| `../protean/docs/guide/01..13` | 13 영문/국문 가이드 | 사용자 공개 설명과 config/API 표면 |
| `../protean-console/src` | 68 TS/TSX 파일 | REST/SSE consumer와 운영 UX 계약 |
| `../protean/examples/quickstart` | Java 5개 + profile config | in-process/worker/container/MCP 소비자 통합 예제 |
| `../protean/examples/oauth-mcp` | Java 5개 + config/tests | OAuth discovery·scope delegation 소비자 예제 |

## 3. source cluster별 분석 순서

| 순서 | cluster | source 패키지/consumer | 핵심 질문 |
| ---: | --- | --- | --- |
| A | bootstrap/config/error | `autoconfigure`, `config`, `error`, `boot` | host library가 어떤 default/typed config/error를 약속하는가 |
| B | lifecycle/store | `module`, `compiler`, `dynamic` | deployment, rollback, reload, generation, cleanup은 어떤 순서인가 |
| C | gate/isolation | `gate`, `isolation`, `worker`, `proxy`, `bridge` | 어떤 capability·secret·recovery 계약이 있는가 |
| D | data/runtime | `db`, `runtime` | scope, timeout, correlation, trace, metrics의 ownership은 무엇인가 |
| E | control plane | `web`, `mcp`, `mcp/session`, `mcp/debug`, tools | REST/MCP schema, progress, session, auth, debug surface는 무엇인가 |
| F | console consumer | `protean-console/src`, docs, tests | SSE/REST payload·reconnect·storage·auth UX가 무엇인가 |
| G | consumer examples | quickstart, oauth-mcp source/config/tests | host integration과 delegated security가 무엇인가 |

각 cluster는 public type/controller만 읽지 않고 그에 대응하는 test 이름과 source의 cleanup/error branch까지
읽는다. 예를 들어 `TraceStreamService`만 보면 SSE event를 알 수 있지만 Console hook/tests를 읽어야
reconnect와 malformed-frame 계약을 알 수 있다.

## 4. 이전 설계의 실제 누락

| ID | 누락 | 원인 | 영향 | 상태 |
| --- | --- | --- | --- |
| GAP-01 | Console SSE wire/reconnect/auth contract | guide와 producer를 우선 읽고 Console consumer를 범위에 넣지 않음 | SSE를 단순 trace stream으로 축소 | **닫음** — 13 |
| GAP-02 | Console IndexedDB history, REST fallback, filter/paging UX | Console data/store consumer 미분석 | trace retention/query API가 UI 소비와 불일치 가능 | **닫음** — 16 source/test 대조 |
| GAP-03 | MCP session/replay/subscription/client capability 세부 | MCP tools 중심으로 분석 | current protocol과 session lifecycle 누락 가능 | **닫음** — 17 source/test 대조 |
| GAP-04 | debug surface의 exposure/execution 분리 및 worker lifecycle | JDI 자체를 비목표로만 기록 | Rust diagnostic surface의 compatibility 범위 미정 | **닫음** — 17 source/test 대조 |
| GAP-05 | module patch/diff/canary/resource reload contract | lifecycle facade 중심 분석 | update API의 artifact delta semantics 누락 | **닫음** — 18 source/test 대조 |
| GAP-06 | full runtime trace/filter/error surface | SSE 중심으로 runtime 요약 | REST query/correlation/Problem Details contract 누락 가능 | **닫음** — 16 source/test 대조 |
| GAP-07 | Quickstart host integration profile matrix | example source/config 미분석 | consumer-facing configuration/embedding contract 누락 | **닫음** — 15 source/test 대조 |
| GAP-08 | OAuth MCP delegated auth/discovery example | security를 platform policy로만 설계 | host-owned OAuth boundary와 metadata discovery 누락 | **닫음** — 15 source/test 대조 |
| GAP-09 | Java-to-Rust feature parity evidence | package summary를 complete evidence로 오인 | 구현 우선순위/비목표가 불완전 | **닫음** — 19 source/test/crate/milestone 대조 |

`닫음`은 문서가 생겼다는 뜻이 아니라 producer와 consumer test fixture까지 대조해 acceptance test가 적힌
경우에만 허용한다. GAP-01은 이 기준을 충족한다.

## 5. 현재 source-to-design 대응

| source cluster | 현재 문서 | 판정 |
| --- | --- | --- |
| artifact/store/lifecycle/generation | 00, 03, 04 | 부분 대응; patch/canary/resource delta 보강 필요 |
| isolation/worker/container/bridge | 01, 04, 05, 07 | 부분 대응; actual worker protocol parity 보강 필요 |
| gate/signature/approval | 00, 03, 10 | 대응; source test matrix 재대조 필요 |
| DB scope/data | 07, 09 | 부분 대응; quickstart DB consumer로 검증 필요 |
| REST/config/error | 08, 09, 24 | 대응; `/platform/*` 오류는 Java `ErrorCode` RFC 9457 problem(설계 24 §Module error bodies). problem의 `traceId`는 `with_correlation_id`(Java `CorrelationIdFilter`)가 붙인다 |
| MCP transport/tools/session/debug | 06, 08, 17 | session/replay/subscription/debug boundary 대응 |
| runtime trace/metrics/SSE | 09, 13, 16 | SSE, REST query, correlation/history 대응 |
| Console | 13, 16 | stream, fallback, local history consumer 대응 |
| quickstart | 15 | 분석·설계 진행 중 |
| oauth-mcp | 15 | 분석·설계 진행 중 |

## 6. 진행 순서

GAP-01~09는 source type·test evidence·Protrus replacement를 `12`, `15`~`19`에 반영했다. 이후 새 source
기능은 이 표와 `19`에 대응 행을 추가하기 전에는 구현 백로그에 넣지 않는다.

이 순서가 끝나기 전에는 설계를 "전체 완료"로 표현하지 않는다.
