# 20 — 검증 아키텍처

## 1. 원칙

Protrus의 테스트는 구현 상세를 확인하는 보조물이 아니라 플랫폼의 안전·무중단·관측 주장을 승인하는
증거다. Protean의 `src/test`와 `poc` harness, `java_mcp` runbook은 다음 네 계층으로 분리해 이식한다.

```text
unit/property → crate conformance → backend/PoC matrix → MCP black-box scenarios
```

상위 계층은 하위 계층을 대체하지 않는다. 예를 들어 artifact canonicalization unit test가 통과해도,
MCP를 통한 deployment 및 worker/container lifecycle 시나리오가 통과하기 전에는 release 근거가 아니다.

## 2. 테스트 workspace

```text
crates/*/tests/                 # crate-local unit/property tests
crates/protrus-testkit/         # fixtures, fake clock/store/backend, conformance traits
tests/integration/              # HTTP, filesystem crash, artifact, route lifecycle
tests/backend-matrix/           # wasm / worker / oci × provisioning off/on
tests/mcp-scenarios/            # black-box MCP client runner + fixture artifacts
tests/console-e2e/              # SSE + REST + browser storage fixtures
examples/scenarios/             # user-runnable counterparts of black-box scenarios
artifacts/verification/         # CI verdict/SBOM/coverage output; gitignored build output
```

## 3. unit/property layer

각 public invariant는 deterministic unit/property test를 먼저 가진다.

| 영역 | 필수 검증 |
| --- | --- |
| artifact | canonical bytes, digest, signature, path normalization, binary/text resources |
| state machine | desired/observed transition, idempotency, stale revision, approval/pending |
| store | atomic write/crash injection, history, lock, GC refcount |
| router | conflict, immutable swap, drain, no mixed target response |
| gate | order, no bypass, signature/policy/verify failure rollback |
| config | type/range/unknown key, atomic batch abort, live/future/restart effect tier |
| trace | filter/sort/cursor, correlation, metric toggle/capacity trim |
| protocol | MCP/worker schema, malformed input, output schema, cancellation/meta |

property tests use generated path, manifest, patch, cursor, and concurrent command sequences. Every bug regression
gets a minimal fixture and stable error code assertion rather than only a snapshot string assertion.

## 4. conformance layer

`protrus-testkit` defines executable trait suites.

```rust
backend_conformance!(RuntimeBackend);
store_conformance!(ModuleStore);
authorizer_conformance!(Authorizer);
artifact_policy_conformance!(ArtifactPolicy);
```

Backend conformance covers `supports → prepare → verify → activate → drain → stop`, cancellation, observed binding,
repeat stop, route parity and cleanup. Store conformance covers write-ahead/recovery/history/locking. Extension crate
cannot advertise production support until its relevant suite passes.

## 5. six-cell PoC matrix

Protean POC harness의 기준을 보존한다.

| backend | provisioning off | provisioning on |
| --- | --- | --- |
| WASM in-process | required | required when DB capability exists |
| native worker | required | required |
| OCI worker | required | required |

각 cell은 `route`, `propagation`, `reporting`, `secrets`, `reconcile`, `legacy_scenario`를 기록한다.

- **route**: artifact deploy 뒤 public route가 실제 응답한다.
- **propagation**: provider의 committed generation update가 역의존 active consumer의 새 deployment revision을 자동으로
  만들고 route가 계속 동작하는지 증명한다. consumer 검증 실패 시 기존 route와 observed binding이 유지되며 sticky 이유가
  기록되는지도 확인한다. backend/provisioning cell별 evidence가 필요하다.
- **reporting**: REST/MCP/runtime status가 실제 artifact/runtime/dependency binding과 일치한다. `runtimeId`는
  in-process runtime의 `main` 또는 worker handshake가 반환한 opaque identity를 사용하며, 상태 응답 생성 시
  임의의 backend marker를 합성하지 않는다.
- **secrets**: argv, environment, container inspect, config/error/trace output에 secret이 없다.
- **reconcile**: restart 후 desired active 복구, stale runtime fencing, scope reuse를 증명한다.
- **legacy_scenario**: 아래 MCP scenario artifact와 command가 변경 없이 실행된다.

CI verdict는 `artifacts/verification/poc-report.json`과 사람이 읽을 Markdown을 함께 만든다. 각 row에는
git commit, started/finished time, OS/runtime/tool versions, fixture digest를 포함한다. `skipped`는 pass가
아니며 required cell의 skip/미보고은 release failure다. `not_applicable`은 capability 자체가 존재하지
않는 경우에만 허용하고 reason code를 요구한다.

생성기는 `cargo run -p protrus-testkit --bin backend-matrix`다. 가장 최근의
`docs/verification/backend-matrix-*.json`에서 criterion 판정과 evidence를 읽고, 셀마다 그 셀에만 속한
테스트를 `--exact --include-ignored`로 다시 실행한다. 셀의 시작·종료 시각과 명령별 소요 시간, git
revision, OS/rustc/Docker 버전, fixture digest, fixture container cleanup scan을
`artifacts/verification/poc-report.{json,md}`에 쓴다. 이름으로 지정한 테스트가 하나라도 실행되지 않거나
실패하면 그 셀은 `fail`이다. `--exact` 필터가 아무것도 고르지 못해도 cargo는 성공으로 끝나기 때문이다.
여러 셀을 한 함수에서 함께 검증하는 테스트는 셀별 시간을 낼 수 없으므로 셀 단위 테스트로 나눈다.
worker와 OCI 셀에는 Docker가 필요하다. 판정을 기록으로 남길 때는 생성된 JSON을 새 날짜의
`docs/verification/backend-matrix-<date>.json`으로 커밋한다.

## 6. MCP black-box scenario suite

`java_mcp`의 runbook과 fixture들을 Rust artifact 형태로 이식한다. runner는 HTTP/stdio MCP client이며,
implementation crate internals에 접근하지 않는다.

| scenario family | Protean fixture 예 | Protrus assertion |
| --- | --- | --- |
| in-process MCP | echo, todo, order, YAML/base64 artifact | deploy/list/get/update/rollback/uninstall + route response |
| gates | failing test, forbidden capability, approval | rejection reason, pending non-serving, approve/reject |
| worker | compute, bridge, gate fail | proxy route parity, host bridge marker, cleanup |
| container | self-contained artifact, hardening/network | OCI status, route, inspect security profile |
| shared dependency | library/consumer, live generation | compatible rebind vs sticky dependent |
| config reload | live/future/restart keys | REST=MCP same source, atomic invalid batch, actual live effect |
| trace/MCP | trace query, metrics, progress/cancel | structured output over summary text, correlation and cancellation |
| stress | churn/compute script | bounded resource growth and no route/status divergence |

Scenario manifest is declarative: prerequisites, host config, artifact inputs, ordered MCP/HTTP actions, expected
status/schema/body, cleanup, required backend cells. The same manifest drives CI and a documented `protrus scenario run`
developer command. Shell scripts can wrap the command but do not become the only source of assertions.

### 6.1 구현 상태 (2026-11-03)

- manifest는 `examples/scenarios/<name>.json`, fixture component는 `examples/artifacts/scenario-modules`
  (cargo feature 하나가 `java_mcp` 예제 module 하나, `build.sh`가 `target/<module>.wasm`을 만든다)다.
- runner는 `crates/protrus-host/tests/mcp_scenarios.rs`다. manifest마다 `protrus-host` 바이너리를 띄우고 HTTP로만
  MCP·route를 부른다. client처럼 deploy 입력(서명된 artifact envelope)을 만드는 데에만 `protrus-artifact`를 쓴다.
  `cargo test -p protrus-host --test mcp_scenarios`가 CI와 개발자 실행을 겸한다(`protrus scenario run` CLI는 아직 없다).
- host binary는 변경 도구에 설정된 identity를 요구하므로(설계 17) manifest `operator`가 bootstrap `identity`와
  bearer token을 준다. Java 기본 authorizer는 모두 허용한다.
- step의 `gap`은 Java 계약과 다른 알려진 차이다. `gap.expect`는 Java 계약이고 지금은 실패해야 한다. 통과하기
  시작하면 run이 실패해 manifest를 `expect`로 옮기게 한다. 적용되지 않는 runbook 절은 `not_applicable`에 사유와 함께 둔다.

| runbook | manifest | 결과 | 남은 차이 |
| --- | --- | --- | --- |
| `SCENARIO-inprocess-mcp.md` | `inprocess-mcp.json` | S1·S2·S4·S5·S8·cleanup 통과 | S1 입력은 query 대신 body(설계 25 §2 non-parity). S3는 `gate.tests-enabled`를 live로 켜서 돈다(Protrus 기본 off, 설계 30 D9): 실패 test는 `unit tests failed 1/2 [...]`·404·목록 제외, test 없는 artifact는 `unit tests are required`, 모두 통과하면 배포. 같은 흐름에서 C9(capture)·C1(끄면 통과)도 확인한다 |
| `SCENARIO-container-mcp.md` | `container-mcp.json` | S1·S2(`docker inspect`: read-only rootfs, `CapDrop=[ALL]`, `no-new-privileges`, pids·memory 상한)·S4(gate 거부 시 container 없음)·S5·S6·S7(기본 off: 자가 복구 없음, update로 복구)·S7 opt-in(`worker.container.auto-restart`로 그 module만 새 container, 이웃 module은 그대로)·configuration C26(`worker.container.network`를 바꾸면 다음 spawn이 새 `--internal` network에 붙고 계속 서비스한다. Java는 이 경우 배포가 실패하는 확인된 한계다)·configuration C4(`module.request-timeout-ms`가 host proxy 구간에 live로 적용)·대화형 debug(Java에는 container debug-launch가 없다. container worker가 session을 열어 `handle`에서 멈추고, 300ms watchdog을 넘겨 붙잡혀도 continue 뒤 200, 설계 17 §5.4)·LIBRARY(in-process로 고정한 library를 container 소비자가 읽기 전용 마운트로 링크해 `p=80`)·S2 mixed(`isolation_mode: in-process`인 `ip-mixed`가 container 기본 host의 main에서 돌고 container는 생기지 않는다. debug session은 host에서 `wasm-1`로 열리고 container로 바꾸는 update는 Java 문구로 거부)·Shutdown(graceful host stop이 Java `ContainerWorkerIsolation.shutdown`처럼 모든 container를 retire하고, 재기동이 stored module을 새 container로 다시 서비스)·cleanup(container 제거) 통과 | S3 test gate는 host에서 placement 전에 돌아 in-process·worker 시나리오가 확인한다(설계 04 §3.2). packing(`worker.modules-per-worker`, P\*)이 없어 module마다 worker/gateway pair 하나라 kill은 그 module만 내린다(Java `modules-per-worker=1`과 같다). Docker가 필요해 `#[ignore]`다 |
| `SCENARIO-worker-mcp.md` | `worker-mcp.json` | S1·S2(`isolation_mode: in-process`인 module이 worker 기본 host의 main에서 돌고 wk-calc는 worker에서 돈다: `list_modules`·`list_runtimes`의 mode와 runtimeId가 Java pid 증거를 대신한다. 재기동 뒤 reconcile이 두 mode를 그대로 복원하고, mode를 바꾸는 update와 host에 없는 mode는 Java 문구로 거부된다. 모듈 id는 S6의 worker `ip-echo`와 겹치지 않게 `ip-mixed`)·S2 debug(Protrus 전용: 같은 host에서 in-process module의 세션은 host 프로세스에서 `wasm-1`로, worker module의 세션은 worker에서 `worker-1`로 열리고 in-process 쪽 breakpoint가 요청을 멈췄다가 continue 뒤 200)·S3(test gate를 live로 켜면 실패 test가 worker spawn 전에 막힌다)·S4·S5(hot swap: v2는 다른 worker에 놓이고 빈 옛 worker는 retire되어 worker 하나)·S6(Java처럼 `worker.modules-per-worker` 128에서 wk-calc와 ip-echo가 한 worker에 실리고, 그 worker를 죽이면 둘 다 502, main은 산다)·S7(기본 off: 자가 복구 없음, update로 복구, 함께 죽은 ip-echo도 복구 없이 uninstall된다)·S7 opt-in(`worker.auto-restart`를 MCP로 켜면 같은 revision으로 스스로 복구)·C20(configuration C20: `worker.rpc-bridge`가 꺼진 기본값에서 host service를 선언한 module은 Java 문구로 거부. 켠 쪽의 호출은 host가 service를 등록해야 해 통합 테스트가 맡는다, 설계 30 D12)·S16(config-reload S16의 worker 트랙: 용량 1이면 다음 두 module이 서로 다른 worker)·S16 min-warm(`worker.min-warm` 1이면 빈 worker가 module 없이 남고 다음 배포가 재사용, 0이면 retire)·cleanup 통과 | — |

| `SCENARIO-configuration.md` | `configuration-mcp.json` | C2(`gate.review-enabled`를 live로 끄면 허용 목록 밖 capability를 쓰는 module이 배포된다. Java의 review gate 자리는 capability policy다)·C3(approval)·C4(request-timeout, key가 live인지와 그 아래 요청 처리)·C5(metrics)·C6(strict-schema)·C7(mcp.session.enabled)·C8(debug gate)·C10(`admin.enabled=false`면 admin REST는 404이고 `/platform/runtimes`와 MCP는 동작)·C11(mcp.enabled)·C12·C13·C14(trace)·C33(서명 필수, `gate.signature.required=false`면 서명 없는 배포를 받고 다시 켜면 거부)·C34(protected-resource metadata) 통과 | C4의 timeout 발화는 component에 clock·sleep이 없어 단위 테스트로 대신한다. C1·C9는 in-process 시나리오에서 확인한다(test gate, 설계 04 §3.2). C17–C32는 P\*·JVM 전용·Docker |
| `SCENARIO-config-reload.md` | `config-reload-mcp.json` | S1–S9·S11–S13·S15 통과(REST와 MCP가 같은 64개 key, LIVE 적용, restart key 보고, 원자 abort, trace·metrics live 전환) | **gap**: spawn key는 컨테이너를 띄우는 OCI host에서만 bound라(설계 30 D6), 이 시나리오의 async-wasm host에서는 `APPLIED_FUTURE` 대신 `REQUIRES_RESTART`다(S14). `worker.datasource.url`은 X다. trace가 꺼진 동안 metrics도 세지 않는 것은 Java `RequestTraceFilter`와 같다 |
| `SCENARIO-shared-lib-module.md`(shared-module 절반, worker 트랙) | `shared-module-worker-mcp.json` | S2(LIBRARY를 `isolation_mode: in-process`로 고정해 게시)·S3(worker 기본 mode의 소비자가 자기 worker에서 library를 링크해 `p=80`)·S4(library 갱신이 worker 소비자를 다시 배포해 `p=79`, `boundLibraryGenerations [2]`)·S6(고정하지 않은 LIBRARY는 Java 문구로 거부, 재기동 뒤 library 먼저 게시하고 worker 소비자 복원) 통과 | S7은 scope model(PostgreSQL/MySQL admin)이 필요하다 |
| `SCENARIO-shared-lib-module.md` | `shared-lib-mcp.json` | S1(push·list·같은 좌표 no-op·다른 bytes `STATE_CONFLICT`)·S3의 shared-lib 절반(manifest `dependencies`로 lib을 선언한 소비자 `price-only`, `p=80`)·S5(다른 bytes로 eager rebind `p=79`, 링크할 수 없는 교체는 bound generation에 sticky, 호환 교체로 다시 전진)·S6의 재시작 절반(같은 store로 host 재기동 → reconcile가 route와 lib binding 복원, store generation 1로 재게시)·cleanup 통과 | `boundGeneration`은 rebind로 1→2, sticky면 2 그대로, 재전진 4, 재시작 뒤 1(설계 24). rebind는 새 revision이라 `version`이 오른다(설계 17 §4.4 non-parity). S2·S4·S3의 shared-module 절반·S6 isolation 절은 LIBRARY module이 P\*라 해당 없음(worker·OCI 링크는 host 테스트가 맡는다), S7은 DB scope·packing(P\*) |

configuration처럼 launch 설정이 다른 항목은 manifest `runs`로 host를 run마다 따로 띄운다(각 run의 `config`가 bootstrap
`config`에 더해진다).

container manifest는 runner가 operator처럼 미리 준비한 값을 쓴다: worker·gateway image(`PROTRUS_OCI_WORKER_IMAGE`가
있으면 그 worker image, 없으면 `poc/worker-container-fixture/Dockerfile.runtime`으로 빌드), `--internal` network,
container 사용자(65532)가 읽는 control secret, host artifact store에 게시한 서명된 gateway profile. fixture image는 고정 태그(`protrus-runtime-worker:fixture`·`protrus-runtime-gateway:fixture`)와 label `protrus.test=fixture`로 빌드하고, 재빌드로 태그를 잃은 이전 image는 바로 prune한다. 테스트가 강제 종료되면 `Drop` 정리가 돌지 않으므로, 다음 실행이 시작할 때 소유 프로세스가 없는 test network(`protrus-scenario-psc-*`·`protrus-db-*`)와 거기 붙은 container를 지운다(`tests/support/docker_sweep.rs`). runner는 두 번째 `--internal` network(`${network_b}`)도 만들고, 이 placeholder들은 step의 action·expect에도 들어간다. `container` step은
module의 최신 running container를 `docker inspect`하고(없으면 404), `kill_container`는 그것을 `docker kill`한다.
실행: `PROTRUS_OCI_WORKER_IMAGE=<image> cargo test -p protrus-host --test mcp_scenarios java_mcp_container_scenario -- --ignored`.

shared-lib manifest의 artifact `dependencies`는 서명된 manifest에 lib 이름을 넣고, MCP 인자의 `${component_base64:<name>}`은 그
fixture component의 bytes(Base64)로 바뀐다(client가 `deploy_shared_lib`에 보내는 것과 같다). `restart_host` step은 host 프로세스를
죽이고 같은 bootstrap(같은 `state_root`)으로 다시 띄운다. reconcile을 기다리는 뒤 step은 `until_ms`를 쓴다.

worker manifest는 `${sockets}`(macOS Unix socket 경로 길이 때문에 `/tmp` 아래 짧은 경로)와 `${worker_program}`
(`protrus-worker` 바이너리)를 runner가 채운다. `kill_worker` step은 module의 control socket
`<module>-<revision>.sock`을 연 `protrus-worker` 프로세스를 `lsof`로 찾아 `kill -9`한다.

## 7. config verification

`java_mcp` configuration runbooks establish two separate tests:

1. **surface equivalence** — REST and MCP list/get/set expose the same key/value/tier/live-applicable state.
2. **effect proof** — a LIVE key changes real traffic immediately; FUTURE changes only subsequently created targets;
   RESTART key remains unchanged and reports restart required.

invalid/unknown changes abort the entire batch. Secret config is masked in every surface. A disabled trace capture may
retain old rows, so structured `enabled` state—not human summary text—is the source of truth.

## 8. test isolation and cleanup

Every scenario gets unique module ids, store directory/namespace, ports, artifact digest and scope name. Teardown is
best-effort but a postcondition scanner verifies no target, worker, container, temp artifact, DB scope or background
task survives. Test retries may retry infrastructure acquisition only; they never convert a deterministic assertion
failure into pass. Flaky timeout evidence is captured separately from platform failures.

## 9. release gate

Release requires: all unit/conformance/integration tests, supported-platform scenario suite, required six-cell verdict,
Console E2E fixture suite, OAuth example integration suite, dependency/license/SBOM scan, and a clean post-test resource
scan. `cargo test` success alone is insufficient.
