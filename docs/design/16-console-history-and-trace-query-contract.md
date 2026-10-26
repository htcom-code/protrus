# 16 — Console History와 Trace Query 계약

## 1. 역할 분리

Protrus server의 live trace store는 bounded operational ring buffer다. 운영 Console은 그 buffer보다 긴
browser-local history를 보관할 수 있으며, 둘은 서로 대체하지 않는다.

| 계층 | 책임 | 보장하지 않는 것 |
| --- | --- | --- |
| server `TraceStore` | SSE initial/delta, 최근 REST query, metrics/summary 계산 | 장기 forensic archive |
| Console IndexedDB | 사용자가 관찰한 trace의 local history·검색·paging | 모든 server trace의 완전 수집 |
| audit store | mutation/security event의 durable record | request telemetry query UX |

server ring buffer의 기본 initial SSE snapshot은 최대 200 trace다. Console은 매 SSE `trace` batch를
IndexedDB에 upsert해 buffer eviction과 page reload 뒤에도 관찰한 history를 유지한다.

## 2. REST fallback / query

SSE가 live primary path이지만 Console은 다음 REST endpoints를 유지한다.

| endpoint | query/용도 | 실패 처리 |
| --- | --- | --- |
| `GET /platform/traces` | `limit`, `moduleId`, `errorsOnly`, `status`, `minLatencyMs`, `since`, `beforeSeq`; AND, newest-first | 401/403=auth, other non-2xx=server, timeout/network/CORS=unreachable |
| `GET /platform/traces/metrics` | point-in-time module aggregates | snapshot failure |
| `GET /platform/modules` | metrics join용 module mode/trust/status | snapshot failure |
| `GET /platform/modules/{id}/routes` | module detail drawer | 404=`unavailable`, other failure=`error` |

REST snapshot은 8초 abort timeout을 둔다. 모든 endpoint를 하나의 `get_json` auth/error boundary로 통과시켜
Console이 sample fallback과 auth failure를 혼동하지 않게 한다. stream은 EventSource 제약으로 HTTP status를
알기 어려우므로, browser UI가 auth-required를 정확히 표시해야 할 때 REST readiness probe를 별도로 사용한다.

`beforeSeq`는 단일 server process 내 ring-buffer pagination cursor다. server restart 시 seq가 reset하므로
Console history의 identity로 사용하지 않는다.

## 3. Console local history identity와 retention

IndexedDB record key는 다음 순서다.

```text
traceId when present
else "{epochMillis}-{seq}"
```

이유는 `seq`가 process-local monotonic이며 restart 뒤 재사용되기 때문이다. `traceId`는 correlation ID로
서버 logs/RFC 9457 problem body/Console row를 연결한다. traceId가 없는 record만 synthetic fallback을 쓴다.

- default retention은 50,000 rows이며 user setting은 그보다 낮을 수 없다.
- batch upsert는 하나의 IndexedDB read-write transaction에서 수행한다.
- overflow가 나면 oldest-first로 prune하며 eviction factor가 overflow보다 큰 headroom을 요청할 수 있다.
- storage open/write/read/clear 실패는 memory fallback으로 숨기지 않는다. operation별 failed count, total,
  DOM error name을 UI에 표시한다.
- sample-data mode는 IndexedDB를 읽거나 쓰지 않는다.

## 4. clear / replay / race 규칙

SSE reconnect는 server의 initial buffer snapshot을 다시 보낸다. clear 직후 그 snapshot이 history를 되살리면
"clear"의 의미가 깨진다. Console은 server epoch clock 기준 `cleared_before_epoch` watermark를 저장하여
그 시각 이하의 replayed trace를 거부하고, 이후 새 trace는 허용한다.

clear는 in-flight async upsert와 경합할 수 있다. clear generation을 증가시켜 이전 batch continuation이
clear 뒤 empty view를 repaint하지 못하게 한다. clear는 local history만 비우며, live rolling window와
summary/metrics chart를 초기화하지 않는다.

## 5. 검색과 paging

filter는 현재 메모리 page가 아니라 **retained history 전체**에 대한 질의다. server-side filter가
장기 history를 대체한다고 가정하지 않는다.

1. filter 변경은 debounce 후 IndexedDB epoch index를 newest-first로 한 번 cursor scan한다.
2. limit만큼 match를 모으면 `complete=false`; oldest까지 스캔하면 `complete=true`다.
3. filtered view의 `has_more`는 "더 많은 match가 있는가"이며, complete이면 load-more를 숨긴다.
4. scan 중 새 trace가 도착하면 현재 filter에 match할 경우 결과의 앞에 즉시 merge한다.
5. filter generation을 사용해 늦게 끝난 이전 scan이 새 filter 결과를 덮지 못하게 한다.
6. epoch paging boundary가 같은 millisecond record를 누락할 수 있으므로, v1은 Console local single-node
  view임을 명시한다. 완전한 cursor paging은 `(epochMillis, traceKey)` 복합 index migration으로 해결한다.

## 6. Protrus server 설계 반영

- `RequestTrace`의 `trace_id`는 optional이지만 live Console을 지원하는 host에서는 strong random ID로 생성한다.
- RFC 9457 Problem Details와 application log/span은 같은 correlation/trace id를 참조한다.
- TraceStore query result의 sort/filter semantics와 SSE payload field schema는 JSON-schema/golden fixture로
  고정한다.
- server trace retention, Console local retention, audit retention을 하나의 설정값으로 합치지 않는다.
- module route detail endpoint는 P6 REST surface에 포함한다. backend가 route를 아직 알 수 없으면 404를
  contract-preserving `unavailable`로 반환할 수 있지만, authorization denial을 404로 위장하지 않는다.

## 7. acceptance tests

1. server restart 뒤 overlapping seq라도 traceId-based upsert가 history를 덮어쓰지 않는다.
2. reconnect initial dump이 history row를 중복하지 않고, clear watermark 이전 row를 되살리지 않는다.
3. clear와 in-flight write의 모든 순서에서 settled IndexedDB와 screen rows가 일치한다.
4. buried error/filter match가 loaded page 밖에 있어도 one-scan query로 발견되며 false "no match"를 보이지 않는다.
5. storage quota/open/clear failure가 명시적으로 표시되고 sample mode가 local history를 오염시키지 않는다.
6. REST 401/403, 5xx, timeout, route endpoint 404가 서로 다른 Console 상태로 분류된다.
