# 13 — Protean Console SSE 관측 스트림

## 1. 목적과 범위

Protrus는 Protean Console과 같은 운영 콘솔이 한 개의 SSE 연결로 live trace, metric, module 상태,
window summary를 받을 수 있는 관측 스트림을 제공한다. endpoint는 `GET /platform/traces/stream`이며
admin/control-plane surface가 활성일 때만 host process에 존재한다. worker에는 이 endpoint를 노출하지
않는다.

이 문서는 Protean의 `TraceStreamService`, `TraceAdminController`와 `protean-console`의
`use-console-data.ts`가 실제로 사용하는 계약을 이식한다. SSE는 MCP Streamable HTTP transport와 별개다.

## 2. connection과 HTTP 정책

```text
GET /platform/traces/stream
Accept: text/event-stream
Cache-Control: no-cache
Connection: keep-alive
```

- 응답은 `Content-Type: text/event-stream; charset=utf-8`, `Cache-Control: no-cache, no-transform`,
  `X-Accel-Buffering: no`를 보낸다.
- server/application timeout은 무한으로 두지 않고 SSE-specific idle policy를 적용한다. 정상 heartbeat가
  1초마다 있으므로 proxy idle timeout보다 짧은 server timeout은 금지한다.
- endpoint 자체와 Console의 REST admin request는 request trace recording에서 제외한다. Console polling/
  streaming이 자기 자신을 metric에 넣으면 latency/error KPI가 오염된다.
- single host process는 하나의 ticker/read loop만 가진다. client N개가 연결되어도 trace store를 N번
  polling하지 않고, ticker가 한 delta를 읽어 connected client에 fan-out한다.
- stream은 best-effort live view다. durable audit/event log replay 채널이 아니며 exact-once delivery를
  주장하지 않는다.

## 3. event 종류와 payload

v1은 연결 ack `ready`와 named SSE data event 네 개를 보낸다. payload는 JSON이며 event 이름과
top-level shape는 Console compatibility 계약이다.

| event | payload | cadence | 의미 |
| --- | --- | --- | --- |
| `ready` | `StreamReady` | 연결마다 한 번, 맨 앞 | 연결 시점의 사실을 알리는 ack. data frame이 아니다 |
| `trace` | `RequestTrace[]` | initial + 새 trace가 있을 때 | initial은 최근 200개, 이후는 forward seq delta |
| `metrics` | `ModuleMetricsSnapshot[]` | initial + 매 ticker | 모듈별 point-in-time aggregate snapshot |
| `modules` | `ModuleStatus[]` | initial + 매 ticker | active/pending/inactive 및 observed binding 상태 |
| `summary` | `TraceSummary` | initial + 매 ticker | rolling request/error/latency 및 active module 수 |

최초 연결은 `ready → trace → metrics → modules → summary` 순서로 다섯 event를 모두 보낸다. 이 초기
snapshot과 `ready`는 host 시작 시점이 아니라 **연결마다** 새로 읽는다(Java `TraceStreamService.open()`과
같다). reconnect한 client는 연결 시점의 사실을 다시 받는다. 새 trace가 없어도
`metrics`, `modules`, `summary`를 보낸다. 이것은 Console에 freshness heartbeat를 제공하고 proxy가
half-open connection을 유지하는 문제를 탐지하게 한다.

```text
event: trace
data: [{"seq":1042,"epochMillis":...}]

event: metrics
data: [{"moduleId":"hello","count":42,...}]

event: modules
data: [{"id":"hello","desiredState":"ACTIVE",...}]

event: summary
data: {"windowMs":900000,"count":42,...}

```

SSE `id:` / `Last-Event-ID` replay는 v1에 사용하지 않는다. 초기 trace snapshot + Console의 `(seq, epoch)`
dedup이 reconnect gap을 보완한다. trace store retention보다 긴 단절의 완전한 history recovery는 REST
cursor query 또는 Console IndexedDB history가 담당한다. 정확한 replay가 필요해지면 v2 envelope와
durable sequence 정책을 별도 도입한다. 기존 raw-array event에 `id:` 의미를 덧붙여 애매하게 만들지 않는다.

## 4. payload 상세

### `StreamReady`

Java `org.htcom.protean.web.StreamReady`와 Protean 계약(2026-09-21 확정)을 그대로 따른다.

```text
event: ready
data: {"platform":"protrus","platformVersion":"0.1.0","tracesEnabled":true,
       "metricsEnabled":false,"buffered":0,"tickMs":1000,"capacity":4}
```

| field | 값 | 규칙 |
| --- | --- | --- |
| `platform` | `"protrus"` | 표시·진단용. client는 이 값으로 동작을 분기하지 않는다 |
| `platformVersion` | `protrus-web` crate version | Rust는 compile time에 버전이 정해지므로 null이 되지 않는다. 필드 타입은 계약대로 `string \| null`이다 |
| `tracesEnabled` | `ConsoleStreamSettings.traces_enabled` | Protrus에는 아직 `trace.enabled` live key가 없으므로 embedder가 선언한다(기본 `true`) |
| `metricsEnabled` | `traces_enabled AND metrics_enabled` | 실효값. raw metrics switch를 보내면 계약 위반이다. 기본 `metrics_enabled`는 `false`다. 이 crate의 production path에는 `TraceMetrics.observe()` 호출이 없어서 `true`를 기본으로 두면 오지 않을 행을 약속하게 된다 |
| `buffered` | 뒤따르는 `trace` frame의 행 수 | ring 보유 수가 아니다. replay 상한은 Java `INITIAL_TRACES`와 같은 200이다 |
| `tickMs` | `max(tick, 250ms)` | embedder가 요청한 값이 아니라 ticker가 실제로 도는 간격이다. 주기 보장이 아니라 하한이다 |
| `capacity` | 이 연결 시점의 `TraceStore.capacity()` | 이후의 live 변경은 이미 연결된 client에 전달되지 않는다. reconnect하면 새 값을 받는다 |

client는 모르는 필드를 무시한다. 1초 `heartbeat` SSE comment는 named-event listener를 깨우지 않으므로
Console watchdog을 먹이지 않는다. watchdog을 먹이는 것은 `metrics`/`modules`/`summary` frame이다.

### `RequestTrace`

필수 호환 필드는 다음이다.

```text
seq, epochMillis, method, uri, pattern|null, moduleId|null,
status, latencyMs, error|null, traceId|null
```

Protrus extension field(`artifactDigest`, `runtimeId`, `deploymentRevision`, `generation`)은 additive JSON
field로만 넣는다. Console은 unknown field를 무시해야 하며 Protrus는 existing field의 타입/의미를
바꾸지 않는다. trace delta는 `seq` 오름차순이고 Console은 최신순으로 재정렬한다.

### `ModuleMetricsSnapshot`

```text
moduleId, count, errorCount, errorRate,
p50LatencyMs, p95LatencyMs, p99LatencyMs, maxLatencyMs, lastSeenEpochMillis
```

metric aggregation이 disabled면 빈 array를 보낸다. event를 생략하면 Console이 connection failure와
"metric 미활성"을 구분할 수 없으므로 안 된다.

### `ModuleStatus`

기존 필드 `id`, `version`, `trustTier`, `desiredState`, `mode`, `needsSharedBeans`, `bridgedInterfaces`를
제공한다. Protrus는 `observedState`, `runtimeId`, `artifactDigest`, `dependencyGenerations`, `stickyReason`
을 additive로 제공한다. `desiredState=ACTIVE`만으로 runtime 정상이라고 표현하지 않는다.

### `TraceSummary`

```text
windowMs, count, errorCount, errorRate,
p50LatencyMs, p95LatencyMs, p99LatencyMs, maxLatencyMs,
requestsDeltaPct|null, errorRateDeltaPp|null, p95DeltaMs|null,
activeModules, modulesByMode
```

summary window는 live config key이며 최소 1초로 clamp한다. 비교할 과거 window에 표본이 없으면 delta
세 값은 0이 아니라 `null`이다. 이는 UI가 "변화 없음"이라는 허위 trend를 표시하지 않게 한다.

## 5. server algorithm과 backpressure

Ticker 주기는 기본 1초(`CONSOLE_STREAM_DEFAULT_TICK`)다. embedder가 `ConsoleStreamSettings.tick`으로
바꿀 수 있지만 250ms 미만은 250ms로 올린다. `ready.tickMs`는 이렇게 올린 실효값을 보고한다. `TraceStore.after(last_seq)`를
한 번 읽어 global cursor를 새 delta의 마지막 seq로 전진시킨다. 연결 client가 0개여도 cursor는 전진한다.
새 client에는 global cursor 이전의 최근 200개 snapshot을 별도 조회하므로 backlog가 누적되지 않는다.

각 client는 bounded outbound queue를 갖는다. queue가 full이면 ticker thread를 block하지 않는다.

1. `trace` delta는 coalesce할 수 있으나 seq ordering은 유지한다.
2. `metrics`/`modules`/`summary`는 마지막 snapshot만 남기는 last-value-wins다.
3. queue가 연속 3 ticker 동안 drain되지 않으면 client를 `slow_consumer` reason으로 close한다.
4. client는 EventSource reconnect 후 initial snapshot을 받는다.

fan-out serialization은 payload별 한 번만 수행한다. 같은 ticker의 JSON bytes를 모든 client가 공유한다.
write error, close, timeout은 connection registry에서 즉시 제거하며, registry lock을 잡은 채 socket write를
하지 않는다.

## 6. Console client 요구사항

Console은 `EventSource`로 연결하며 다음 상태를 독립적으로 관리한다.

- `initial`: 아직 open/event 없음
- `live`: 읽을 수 있는 event를 마지막 freshness window 안에 수신
- `sample`: 첫 연결 자체가 불가능하고 local sample data를 선택한 경우
- `disconnected`: previously live였으나 event silence/error 발생; 마지막 정상 data를 stale로 유지
- `unreadable`: event는 오지만 channel payload가 연속 malformed
- `paused`: 사용자가 stream을 명시적으로 닫음

connection-level watchdog은 마지막 **정상** event에서 6초(기본) 후 stale로 판단한다. `EventSource.onerror`
만으로 판단하지 않는다. 프록시는 upstream이 죽어도 browser socket을 half-open으로 남길 수 있다.
malformed payload는 channel별로 세 번 연속 실패한 뒤 해당 panel만 stale로 표시하며, 다른 channel의
정상 데이터는 유지한다.

reconnect backoff의 시작값은 5초이며 jitter와 max delay를 둔다. reconnect가 성공하면 snapshot을
merge한다. trace는 `(seq, epochMillis)` key로 dedup하고 최대 500개의 rolling window를 최신순으로
유지한다. full trace history는 별도 IndexedDB/REST cursor query의 책임이다.

## 7. 인증과 CORS

browser native `EventSource`는 임의 `Authorization` header를 붙일 수 없다. 따라서 기본 권고는
same-origin session cookie다.

- same-origin: HttpOnly/Secure/SameSite session cookie와 normal CSRF/origin policy를 사용한다.
- cross-origin cookie: `withCredentials`, exact origin allow-list, `Access-Control-Allow-Credentials: true`가
  함께 필요하다. wildcard origin은 금지한다.
- bearer/API-key가 필수인 deployment: native EventSource에 query token을 넣지 않는다. URL/log/referrer
  노출 위험이 있으므로, `fetch` + SSE parser adapter로 header-capable stream을 사용하거나 BFF를 둔다.
- stream authorization failure는 EventSource API가 HTTP status를 제공하지 않을 수 있다. Console은
  REST readiness/auth probe로 401/403을 구분하고 stream failure 자체는 generic disconnect로 처리한다.

SSE endpoint의 authz는 `/platform` REST read scope와 같은 policy를 사용하되, trace payload의 민감도를
별도 scope(`observe:read`)로 분리할 수 있다.

## 8. 테스트·완료 조건

1. 새 연결은 `ready`와 네 initial event를 순서대로 받고, trace 없는 tick도 세 snapshot/summary heartbeat를 받는다.
2. N=100 client에서도 trace store delta read는 tick당 한 번이며 slow client가 정상 client/ticker를 막지 않는다.
3. disconnect/reconnect, duplicate delta, cursor gap에서 Console trace merge가 중복·역순·blank panel을 만들지 않는다.
4. half-open proxy fixture에서 6초 watchdog이 `disconnected`를 표시하고 reconnect한다.
5. trace/metrics/modules/summary 각각의 malformed event가 해당 panel만 stale로 만들고 다음 정상 event가 회복한다.
6. endpoint와 Console admin polling이 observability trace에 기록되지 않는다.
7. cookie auth, unauthenticated denial, cross-origin credential/CORS, header-required fetch-SSE adapter를 integration test한다.
8. secret, access token, raw authorization header가 SSE payload·error·connection log에 없다.
