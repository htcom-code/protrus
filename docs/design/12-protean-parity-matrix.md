# 12 — Protean 기능 이식 추적표

이 표는 Protean `docs/guide/01`~`13`과 핵심 패키지(`module`, `gate`, `isolation`, `compiler`,
`dynamic`, `mcp`, `db`, `runtime`, `web`)를 Protrus 설계 문서에 대응시킨다. `대체`는 기능을
삭제한다는 뜻이 아니라 Rust/WASM 모델에서 같은 사용자 계약을 다른 방식으로 제공한다는 뜻이다.

| Protean 표면 | Protrus 상태 | 설계 위치 | 구현 단계 |
| --- | --- | --- | --- |
| 동적 module install/update/uninstall | 이식 | 00, 04, 08 | M1 |
| descriptor FS/JDBC persistence/history | 이식 | 03 §5, 09 | M0 / M5 — FS(`protrus-store-fs`)·SQL(`protrus-store-sql`, SQLite·PostgreSQL·MySQL) 완료 |
| runtime Java compile | 대체 | 00, 01, 07 | prebuilt WASM/native artifact |
| module resources/live reload | 이식(제한) | 03, 04 | M2 이후; resource-only route target swap |
| dynamic MVC mapping | 대체 | 01, 04 | immutable route table |
| child application context / DI | 대체 | 00, 06, 07 | capability handles |
| managed executor/unload callback | 대체 | 04, 07 | task group + explicit target stop |
| promotion test/review/verify | 이식 | 00, 10 | M1 |
| signature / approval | 이식 | 03, 08, 10 | M0/M1 |
| forbidden API rule SPI | 대체 | 10, 11 | WASM import/manifest/static policy |
| in-process isolation | 이식(대체 runtime) | 01, 07 | M2 |
| worker process isolation | 이식 | 05 | M4 |
| container isolation/hardening | 이식 | 05, 10 | M4 |
| per-module isolation mode (`isolation.mode`, `isolationMode`) | 이식 | 30 D10 | manifest `isolation_mode`, 갱신 가드·알 수 없는 mode·in-process scope 거부. worker host는 in-process·worker, OCI host는 in-process·container 혼재(debug session 포함) |
| worker pool/supervision/reaper | 이식 | 05 §3.1, 30 D11 | process worker packing(`worker.modules-per-worker` 128·`worker.min-warm`), hot swap retire, scope 경계. container는 pair마다 module 하나 |
| worker→host RPC bridge | 대체 | 07 §6, 30 D12 | host가 등록한 named service(Java shared bean)를 manifest `bridged_services`로 선언해 부른다. in-process 직접, worker는 `worker.rpc-bridge`일 때 private socket, container는 거부 |
| reverse proxy routing | 이식 | 04, 05 | M3/M4 |
| shared-lib generation/invalidation | 이식(ABI로 대체) | 00, 01, 04, 07, 17 §4.4 | M2/M5. store·REST·MCP·서명 gate 이식, 선언 lib의 component 링크·무효화(새 revision 재배포)·blob GC를 세 토폴로지에 이식(17 §4.4) |
| LIBRARY module typed sharing | 대체 | 01 §6.1, 07 | WIT interface. kind·exports·uses·generation·전파·DAG 이식. LIBRARY는 in-process 고정, 의존 모듈은 in-process·worker·container 모두 |
| DB scopes/auto provisioning | 이식 | 09 | M5 (P4 matrix required) |
| DB dialect SPI | 이식 | 09, 11 | optional provisioner crate |
| module transactions/data access | 대체 | 07, 09 | DB capability |
| REST admin | 이식 | 08 | M3 |
| config registry/live effects | 이식 | 08, 09 | M3 |
| traces/metrics/stream | 이식 | 09, 13, 16 | M3/M5 |
| timeout/watchdog | 이식(대체 mechanism) | 04, 07 | M2 |
| MCP HTTP/stdio/tools | 이식 | 06, 08 | M5 |
| MCP resources/prompts/notifications | 이식 | 08 | M5, protocol pin required |
| MCP authorization metadata | 이식 | 08, 10 | M5 |
| JDI debug/evaluate/redefine | 대체 | 00, 06, 17 §5 | guest trap 도구(`debug.frames`·`await_stop`·`traps`)는 세 topology 모두(worker·OCI는 private 응답 헤더로 전달). 대화형 session(launch·breakpoint·continue/step·frames·variables)은 wasmtime guest debugging으로 in-process·worker·container 모두. evaluate·redefine·attach는 Wasm에 대응이 없어 목록에 없다 |
| SPI extension points | 이식(축소) | 11 | conformance-gated traits |
| startup reconcile | 이식 | 04, 09 | M1 |
| consumer build/publish operations | 이식 | 11 | M0 onward |

## 명시적 기능 차이

다음은 Protrus가 Protean과 API/실행 형식을 동일하게 유지하지 않는 항목이다.

1. Java source와 `@Controller`를 artifact에 넣어 즉시 컴파일하지 않는다. Rust/WASM artifact와 WIT ABI가
   새 authoring model이다.
2. Spring Bean typed sharing과 ClassLoader parent tier를 재현하지 않는다. stable component interface와
   artifact digest가 공유 계약이다.
3. JDI breakpoint/evaluate/redefine은 JVM 전용이다. Protrus debug는 WASM trap/backtrace, source map,
   worker process diagnostics로 별도 정의하며 P9 이전 public compatibility 약속을 하지 않는다.
4. Module resources의 "in-place ClassLoader resource swap"은 보장하지 않는다. resource-only update도
   새 prepared target을 만들고 atomic route swap하는 기본을 따른다. init-time resource consumer와
   request-time consumer의 차이를 숨기지 않는다.

## 누락 방지 규칙

새 Protean 기능을 이식할 때에는 이 표에 행을 추가하고, 다음 중 하나를 반드시 선택한다.

- **이식**: 외부 계약을 유지하며 설계/acceptance test 위치를 적는다.
- **대체**: 어떤 Rust primitive/ABI로 계약을 구현하는지 적는다.
- **비목표**: 이유, 사용자 영향, 재검토 milestone을 적는다.

선택하지 않은 기능은 구현 백로그에 들어갈 수 없다. 이 규칙은 Java 구현 세부를 무심코 복사하거나,
반대로 저 ROI라는 이유만으로 라이브러리 기능을 빠뜨리는 일을 막는다.
