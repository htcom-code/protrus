# 06 — Java↔Rust 차이 및 라이브러리 조사

조사일: 2026-09-18. 버전 번호는 결정을 위한 스냅샷이며 Cargo lockfile에 고정하기 전에는
재검증한다. 이 문서는 Spring 기능의 이름만 대응시키지 않고 Protrus의 계약을 만족하는지로 판단한다.

## 1. 결론

Protrus는 Spring Boot의 대체 구현이 아니다. Spring의 핵심 강점인 reflection 기반 DI, annotation
controller discovery, child `ApplicationContext`, JVM ClassLoader unload를 복제하면 Rust의 정적 타입·
소유권 모델과 충돌한다. 그 자리는 다음으로 치환한다.

| Java/Spring 관용구 | Protrus 선택 | 이유 |
| --- | --- | --- |
| Spring child context | WASM instance / worker process + explicit ABI | unload 가능한 실행 경계와 capability 제한 |
| `@RequestMapping` 동적 등록 | immutable route table + atomic pointer swap | reflection/mutable framework cache 없이 무중단 교체 |
| DI/Bean scope | host capability handles + typed `AppState` | 의존성을 artifact에 숨기지 않고 권한화 |
| ClassLoader parent tier | content-addressed component/interface generation | 타입 정체성 대신 ABI/digest 호환성 |
| AOP/filter chain | Tower `Service` middleware | timeout/auth/trace의 명시적 조합 |
| Spring config binder | typed config struct + source merge | runtime 변경 범위를 key별로 명세 |

따라서 Rust 모듈이 Java module source와 같은 방식으로 host object를 import하는 것은 지원하지 않는다.
호스트 연동은 WIT interface 또는 worker RPC schema로만 한다.

## 2. 이식 차이와 설계 영향

| 축 | Protean (Java) | Protrus (Rust) | 반드시 달라지는 점 |
| --- | --- | --- | --- |
| 동적 코드 | JSR-199 Java source compile | prebuilt WASM component 또는 native worker payload | Rust source runtime compile은 기본 경로가 아님 |
| in-process unload | ClassLoader/context/ThreadLocal cache 정리 | WASM instance/store drop + task cancellation | `cdylib` unload를 hot-swap에 사용하지 않음 |
| 의존성 공유 | parent ClassLoader와 shared typed library | versioned WIT package/component digest | Rust struct type identity 공유를 제공하지 않음 |
| 웹 프레임워크 | Spring MVC dynamic mappings | Axum/Hyper 위 custom route registry | Axum router 자체를 매 update mutate하지 않음 |
| async | servlet/thread + executor | Tokio future/cancellation | blocking DB/host call을 async runtime에 그대로 올리지 않음 |
| DI | runtime bean graph | compile-time composition + runtime handles | bean scanning / annotation SPI 없음 |
| AOP | proxy/reflection | Tower layer, trait wrapper, instrumentation | interception 대상은 명시적으로 조립 |
| DB transaction | Spring transaction manager | SQLx transaction handle capability | transaction lifetime은 request/ABI lifetime에 묶임 |
| Debug | JDI redefine/breakpoint | WASM/worker-specific diagnostics | Java fix-and-continue parity는 비목표 |

### 가장 큰 위험 4개

1. **WASM capability ABI**: DB, stream, cancellation을 JSON value 하나로 뭉치면 ownership과 error
   semantics가 사라진다. 초기 최소 ABI 뒤 capability별 WIT를 버전화한다.
2. **async cancellation**: Tokio task abort가 외부 DB query/process를 자동 정리하지 않는다. 모든
   backend에서 cancellation → drain → kill/close의 escalation을 구현한다.
3. **type sharing 착시**: Rust crate를 동적으로 load해 shared trait object를 주고받는 설계는 ABI,
   allocator, unload 수명 문제를 만든다. component interface로 바꾼다.
4. **framework locking**: HTTP framework router를 in-place로 변경하면 update 중 route visibility와
   inflight request 경계를 증명하기 어렵다. Protrus가 table ownership을 가져야 한다.

## 3. 채택 후보

### 3.1 플랫폼 필수 후보

| 기능 | 후보 | 판단 | 채택 조건 |
| --- | --- | --- | --- |
| async runtime | Tokio | 채택 | process, IO, timer, cancellation의 공통 기반 |
| HTTP + middleware | Axum + Hyper + Tower/Tower-HTTP | 채택 | public/admin HTTP, custom `Service` route target; dynamic routes는 Protrus registry가 소유 |
| WASM component | Wasmtime | 채택 | component model, pooling, epoch interruption PoC 통과 후 P2 사용 |
| canonical serialization | Serde + `serde_json` | 채택 | artifact canonicalizer는 별도 구현·golden vector로 고정; `serde_json` 출력에 서명을 위임하지 않음 |
| digest | `sha2` | 채택 | artifact framing bytes의 SHA-256 |
| Ed25519 | `ed25519-dalek` | 채택 | detached signature, trust key parsing/rotation policy는 Protrus가 소유 |
| tracing | `tracing` + `tracing-subscriber` | 채택 | module/runtime/generation field를 모든 span에 넣음 |
| OpenTelemetry | `opentelemetry` + `tracing-opentelemetry` | opt-in | core는 exporter를 강제하지 않으며 feature로 분리 |
| TLS | Rustls | 채택 | control plane 및 remote worker의 TLS; crypto provider/FIPS 요구는 별도 profile |

Axum은 Tokio/Hyper 위에서 동작하고 middleware를 자체 체계 대신 Tower `Service`로 구성한다.
이는 timeout·인증·trace를 Protrus가 조합해야 한다는 요구와 맞는다.
[Axum 문서](https://docs.rs/axum/latest/axum/)

Wasmtime의 component는 컴파일 후 thread-safe하게 공유할 수 있고 serialize/deserialize를 지원한다.
그러나 compiled cache는 host ABI/Wasmtime 버전에 묶이므로 artifact와 분리된 재생성 가능한 cache로만
쓴다. [Wasmtime Component 문서](https://docs.rs/wasmtime/latest/wasmtime/component/struct.Component.html)

Rustls는 기본적으로 obsolete crypto/unsafe 기능을 피하는 TLS 1.2/1.3 구현이다.
[Rustls 문서](https://docs.rs/rustls/latest/rustls/). `ed25519-dalek`은 Ed25519 생성·서명·검증을
제공한다. [ed25519-dalek 문서](https://docs.rs/ed25519-dalek/latest/ed25519_dalek/)

### 3.2 control plane 및 MCP

| 기능 | 후보 | 판단 | 주의점 |
| --- | --- | --- | --- |
| REST admin | Axum | 채택 | domain command를 handler에 넣지 않음 |
| MCP stdio/Streamable HTTP | 공식 `rmcp` | 조건부 채택 | MCP protocol version pin 및 compatibility suite 필수 |
| HTTP authorization | host `Authorizer` trait + Axum extractor | 채택 | OAuth/JWT provider를 core가 강제하지 않음 |
| JWT/JWK 검증 | `jsonwebtoken` | optional adapter | crypto backend/algorithm allow-list를 host policy로 고정 |
| RPC worker protocol | Tonic/protobuf **또는** custom framed CBOR | P4 PoC에서 선택 | v1은 하나만 채택; gRPC가 필요 없는 local Unix socket에 강제하지 않음 |

공식 MCP Rust SDK인 `rmcp`는 stdio와 Streamable HTTP transport, tools/resources/prompts, OAuth feature를
제공한다. 다만 공식 문서는 Rust SDK를 Tier 2로 분류하며, 최신 protocol 지원은 beta 성격이므로
Protrus가 wire compatibility와 legacy 지원 범위를 직접 테스트해야 한다.
[공식 SDK 목록](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/main/docs/docs/2026-07-28/sdk.mdx),
[rmcp README](https://github.com/modelcontextprotocol/rust-sdk/blob/main/crates/rmcp/README.md)

Tonic은 Tokio/Hyper/Tower 기반 gRPC 구현으로 unary 및 양방향 streaming을 제공한다.
remote worker와 다중 언어 worker가 실제 요구될 때 채택하며, local-only control channel에는 Unix socket
framing이 더 단순할 수 있다. [Tonic 문서](https://docs.rs/tonic/latest/tonic/)

### 3.3 저장소·데이터

| 기능 | 후보 | 판단 | 원칙 |
| --- | --- | --- | --- |
| 기본 module store | `std::fs` + 자체 atomic protocol | 채택 | dependency zero 원칙을 지키며 P0 crash test로 증명 |
| SQLite/Postgres/MySQL store | SQLx | optional adapter | `ModuleStore` trait 뒤에 숨김, core 비의존 |
| ORM | SeaORM | 현재 미채택 | Protrus core metadata에는 ORM 불필요; 소비자/extension 선택 |
| migration | SQLx migrations 또는 별도 SQL adapter | 후속 | schema ownership과 rollback 정책이 먼저 |
| connection pool | SQLx pool | optional | scope lifecycle 및 shutdown과 lease를 통합 |

SQLx는 DB driver를 보통 compile time에 선택하고 Postgres/MySQL/SQLite 등에 Tier 1 지원을 명시한다.
이는 host-bundled DB driver와 feature-gated adapter 원칙에 맞는다.
[SQLx database 문서](https://docs.rs/sqlx/latest/sqlx/database/)

SeaORM은 비동기 ORM이지만, 동적 module platform metadata에 바로 도입하면 모델·migration·feature
의존성이 core에 새 정책을 강제한다. 따라서 P0~P5에서는 채택하지 않는다.
[SeaORM 문서](https://docs.rs/sea-orm/latest/sea_orm/)

### 3.4 관측·설정·운영

| 기능 | 후보 | 판단 | 조건 |
| --- | --- | --- | --- |
| 구조화 log/span | `tracing` | 채택 | library는 subscriber를 설치하지 않음 |
| OTLP/metrics exporter | OpenTelemetry Rust | opt-in | host가 provider/exporter를 구성 |
| Prometheus surface | `metrics` ecosystem 또는 OTel exporter | P8 PoC | 하나의 metric source만 유지 |
| typed config merge | Figment 또는 자체 loader | P0 PoC | precedence/unknown key/runtime mutability를 명세 |
| file watching | `notify` | 후속 | watch event가 곧 activation이 되지 않도록 debounce + gate |
| process supervision | Tokio `process` + 자체 supervisor | 채택 | external supervisor framework는 P4까지 도입하지 않음 |

OpenTelemetry Rust는 trace/metrics/logs API와 `tracing` bridge를 제공한다. Protrus는 API instrumentation만
갖고 exporter를 기본 의존성으로 넣지 않는다.
[OpenTelemetry 문서](https://docs.rs/opentelemetry/latest/opentelemetry/),
[tracing-opentelemetry 문서](https://docs.rs/tracing-opentelemetry/latest/tracing_opentelemetry/)

Figment는 여러 configuration source를 typed struct로 추출하는 후보지만, Spring `@ConfigurationProperties`
수준의 runtime mutation을 제공한다는 뜻은 아니다. Protrus가 key별 mutability와 effect를 정의해야 한다.
[Figment 문서](https://docs.rs/figment/latest/figment/)

## 4. Cargo feature / crate 경계 제안

```text
protrus-core                 # domain, traits, canonical artifacts; no HTTP/DB/MCP runtime
protrus-store-fs             # std filesystem store
protrus-runtime-wasm         # wasmtime (optional)
protrus-runtime-worker       # tokio process + worker protocol (optional)
protrus-runtime-container    # OCI adapter (optional)
protrus-web                  # axum/tower admin + data-plane adapter (optional)
protrus-mcp                  # rmcp (optional)
protrus-store-sqlx           # sqlx DB adapters (optional)
protrus-observe              # tracing integration; OTel feature optional
protrus-sdk                  # WIT bindings, artifact author tooling
```

`protrus-core`의 public API에는 Axum request, SQLx pool, Wasmtime store, rmcp type을 노출하지 않는다.
이 규칙이 Protean의 "기본 core가 소비자에게 불필요한 transitive cost를 강제하지 않는다"는 원칙을
Rust에서도 지키는 방법이다.

## 5. 채택 전 PoC와 배제 기준

| 후보 | 반드시 통과할 PoC | 탈락/보류 조건 |
| --- | --- | --- |
| Wasmtime | 1만회 swap/drain, epoch cancellation, store/resource 누수 검사 | guest cancellation 또는 component ABI가 lifecycle 계약을 못 지킴 |
| Axum/Tower | route table atomic swap와 middleware trace propagation | framework router mutation이 필요한 구조가 됨 |
| rmcp | stdio+HTTP, auth, cancel/progress, resource update, protocol pin regression | target MCP versions를 안정적으로 협상/검증 못 함 |
| SQLx | FS/DB store 동일 crash/reconcile contract, scope transaction cleanup | DB driver/feature가 core에 누출 |
| Tonic | remote worker mTLS, stream cancellation, retry idempotency | local worker만의 단순성보다 운영 복잡도가 큼 |

## 6. 이후 결정 순서

1. P2 Wasmtime component lifecycle PoC 결과로 `protrus-runtime-wasm` 채택을 확정한다.
2. P0 configuration source precedence 및 public feature matrix를 확정한다.
3. P4에서 local Unix socket framed protocol과 Tonic을 latency보다 운영·보안·cross-language 기준으로 비교한다.
4. P6 직전에 `rmcp`의 고정 protocol versions와 compatibility policy를 정하고, 필요하면 adapter를
   얇게 유지해 교체 가능하게 만든다.
