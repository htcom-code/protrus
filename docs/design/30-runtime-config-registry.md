# 30 — Runtime config registry (Protean `ConfigRegistry` 이식)

상태: **결정 확정(2026-10-26, 사용자).** 구현 단계는 §6에 적는다. 기준은 Protean이다. Rust/WASM 플랫폼에서
구현할 수 없는 키만 예외로 둔다.

## 1. Source evidence

- `protean/config/ConfigTier.java`: `LIVE`, `FUTURE`, `RESTART_CONDITIONAL`, `RESTART_ARTIFACT`.
  `applicable()`은 LIVE/FUTURE만 참이다.
- `protean/config/ConfigKey.java`: key마다 tier, getter, parser, setter, `liveReadPending`이 있다.
  `liveApplicable = tier.applicable() && !liveReadPending`이다. live-read가 아직 연결되지 않은 key는 restart가
  필요하다고 정직하게 보고한다.
- `protean/config/ProteanConfigService.java`: `apply(patch, actor)`는 두 단계로 동작하고 원자적이다.
  - Phase A는 모든 key를 검증한다.
  - unknown 또는 invalid key가 하나라도 있으면 batch 전체를 `NOT_APPLIED_BATCH_ABORTED`로 중단한다.
  - restart tier key는 `REQUIRES_RESTART`를 받지만 batch를 중단하지 않는다.
  - commit하면 actor와 바뀐 key를 audit log에 남기고 `ConfigChangedEvent`를 발행한다.
- `protean/web/ConfigAdminController.java`: `GET /platform/config`, `GET /platform/config/{key}`,
  `PATCH /platform/config`가 있다. batch가 중단되면 400이다.
- 등록부 key는 64개다: LIVE 23, FUTURE 22, RESTART_CONDITIONAL 11, RESTART_ARTIFACT 8.
- MCP 도구는 `config.list`, `config.get`, `config.set`이다(prefix 없음, `mcp/tools/Config*Tool.java`).
  set의 actor는 `mcp:<principal|anonymous>`이다.
- secret 값은 모든 표면에서 `***`로 마스킹한다(`ConfigRegistry.mask`). 비어 있으면 `""`이다.
- 기본값은 `autoconfigure/ProteanProperties.java`가 정한다.

## 2. 이식 계약

1. key 이름, tier, 기본값, outcome enum, REST path와 status, MCP tool 이름과 schema는 Protean과 같다. key는
   `protean.` 없는 상대 이름이다(`trace.capacity`).
2. `liveApplicable`은 Protrus 소비자가 실제로 값을 live로 읽을 때만 참이다. 소비자가 아직 없는 key는
   `liveReadPending`으로 등록한다. 그런 key는 목록에 나오지만 변경하면 `REQUIRES_RESTART`를 받는다. 목록에서
   빼지 않는다. 빼면 표면이 Protean과 달라진다.
3. 부트스트랩 초기값은 Protean key 이름의 map으로 받는다(D3): `"config": {"trace.capacity": 50}`. 설정 key에
   대응하던 snake_case 필드는 없앤다(`gate_approval_required`, `mcp_enabled`, `mcp_stdio`, `container_auto_restart`
   등). 토폴로지 고유 값(`state_root`, signer, image digest처럼 Protean key가 없는 것)은 필드로 남긴다.
   없앤 필드가 부트스트랩에 남아 있으면 무시하지 않고 대체 key 이름과 함께 기동을 멈춘다. 무시하면 승인 요구 같은
   보안 설정이 조용히 꺼지기 때문이다. 부트스트랩 map의 값은 restart 등급 key까지 key 타입으로 검증한다. unknown
   key와 X key도 기동을 멈춘다. Spring이 잘못된 property로 기동에 실패하는 것과 같다.
4. batch outcome은 요청의 key 순서를 따른다(Java `LinkedHashMap`). 이를 위해 workspace의 `serde_json`은
   `preserve_order`를 켠다. artifact 서명 digest는 `canonical_json`이 key를 명시적으로 정렬하므로 영향이 없다.

## 3. Key 분류 (64)

범례
- **P**: 지금 이식한다. 소비자가 있거나 이 작업에서 만든다.
- **P\***: 이식하되, 소비자가 아키텍처 단계(LIBRARY linking 등)에서 생긴다.
  그 전까지는 `liveReadPending`이다.
- **X**: JVM 고유라 구현 불가다. key는 목록에 남긴다. 변경 시도에 대한 응답은 등급에 따른다. LIVE/FUTURE key는
  `REJECTED_INVALID`로 batch를 중단하고, restart 등급 key는 Java와 같이 `REQUIRES_RESTART`를 받는다. 부트스트랩
  초기값으로도 받지 않는다.
- **D**: 결정이 필요하다.

| key | tier | Protean 기본 | 분류 | Protrus 소비자 / 메모 |
|---|---|---|---|---|
| gate.tests-enabled | LIVE | true → **Protrus false** | P (D9, non-parity 기본값) | 세 토폴로지에서 bound(`GateSwitches`, 배포마다 읽음). 켜면 `UnitTestGate`가 component의 `protrus:module/tests` export로 manifest `tests`를 돌린다(설계 04 §3.2) |
| gate.review-enabled | LIVE | true | P (D1/D4) | false면 capability policy gate를 건너뛴다. 세 토폴로지에서 bound(`GateSwitches`, 배포마다 읽음). worker·OCI는 launch 때도 같은 값을 읽는다 |
| module.shared-lib.eager-invalidation | LIVE | true | P | 바뀐·지워진 lib을 쓰는 module을 새 revision으로 재배포(설계 17 §4.4 「무효화」). 세 토폴로지에서 bound |
| gate.signature.required | LIVE | false → **Protrus true** | P (D1, non-parity 기본값) | false면 서명 없는 artifact를 받는다. 서명이 있으면 늘 검증한다(설계 03 §4). 세 토폴로지에서 bound(`GateSwitches`). worker·OCI는 launch 때도 같은 값을 읽는다 |
| gate.signature.shared-lib-required | LIVE | false | P | shared-lib store의 서명 gate(설계 17 §4.4). 세 토폴로지에서 bound |
| gate.signature.keys | LIVE | {} | P (D8) | Java 형식(key id → Base64 X.509 Ed25519 공개키). 신뢰 key는 bootstrap `trusted_signers_hex` ∪ 이 key이고 같은 id면 bootstrap이 이긴다. 세 토폴로지에서 bound(`protrus_gate::TrustStore`). module 배포 gate, worker·OCI launch 재검증, shared-lib 서명 gate가 같은 store를 매번 읽는다 |
| gate.approval.required | LIVE | false | P | `DeploymentService::set_approval_required` (#10). 세 토폴로지 모두 bound |
| mcp.capture-test-output | LIVE | false | P | 세 토폴로지에서 bound. test gate가 실패할 때만 test의 `observe.log` 줄을 `--- test output ---` 뒤에 덧붙인다 |
| mcp.strict-schema | LIVE | false | P | MCP input/output schema 검증(설계 17 §4.6). MCP가 켜진 세 토폴로지에서 bound |
| module.request-timeout-ms | LIVE | 0 (없음) | P (D2) | >0이면 요청 deadline. 0이어도 fuel 한도는 남는다. async-wasm host에서 bound(`AsyncComponentInvocationRegistry::request_timeout`, 매 요청 읽음). worker·OCI는 host proxy 구간에 bound(`WorkerHttpProxy::set_request_timeout_millis`, Java main의 `ModuleTimeoutFilter`가 reverse proxy를 감싸는 것과 같다) |
| trace.enabled | LIVE | true | P | `TraceStore::set_enabled`. 요청 기록 layer와 component 호출 기록이 함께 따른다. 세 토폴로지 모두 bound |
| trace.capacity | LIVE | 200 | P | `TraceStore::set_capacity`(줄이면 즉시 trim). 세 토폴로지 모두 bound |
| trace.summary-window-ms | LIVE | 60 000 | P | `ConsoleStreamHub::set_summary_window_ms`. tick과 연결마다 읽는다 |
| trace.metrics.enabled | LIVE | false | P | `TraceMetrics::set_enabled`. `observe`만 막고 이미 집계된 행은 남긴다(Java와 같다) |
| worker.auto-restart | LIVE | false | P | process worker crash watch(`WorkerProcessDeployment::start_crash_watch`). Java `onWorkerExit`처럼 crash를 볼 때의 값을 읽고, 켜져 있으면 같은 revision을 새 worker에 다시 배포한다 |
| worker.shutdown-grace-ms | LIVE | 5 000 | P | host 종료 시 worker에 SIGTERM 뒤 SIGKILL까지 기다리는 시간(Java `WorkerProcessIsolation.shutdown`, 0이면 즉시 SIGKILL). process worker topology에서 bound, 종료 순간의 값을 읽는다(설계 05 §5) |
| worker.container.auto-restart | LIVE | false | P | OCI pair watcher의 `LiveAutoRestart`. bound |
| worker.db.allow-destroy | LIVE | false | P | `DbScopeAdmin`의 destroy guard(설계 29). DB provisioning이 있는 worker·OCI에서 bound |
| bridge.hmac-window-ms | LIVE | 30 000 | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| mcp.authorization.scopes-supported | LIVE | [] | P | OAuth protected-resource metadata(설계 17 §4.6). resource가 설정되면 bound |
| mcp.authorization.authorization-servers | LIVE | [] | P | 위와 같음 |
| mcp.authorization.bearer-methods-supported | LIVE | ["header"] | P | 위와 같음. 기본값은 Java 필드 기본값 |
| worker.db.scopes | LIVE | [] | P | `database_provisioning`이 있으면 scope registry의 seed로 bound(빈 목록은 `default`, 설계 29). 옛 부트스트랩 `allowed_scopes`는 기동 오류로 이전을 안내한다(2026-11-01) |
| isolation.mode | FUTURE | in-process | P | manifest `isolation_mode`가 없는 module의 mode. host 기본값은 topology의 mode(D10) |
| module.executor.pool-size | FUTURE | 2 | X (D7) | Java는 module이 주입받는 백그라운드 작업 executor(`ProteanTaskExecutor`)의 크기다. Rust component에는 백그라운드 작업 API가 없다 |
| worker.modules-per-worker | FUTURE | 128 | P | process worker packing(D11) |
| worker.min-warm | FUTURE | 0 | P | 빈 worker 유지 수. auto-provisioning 중에는 0으로 본다(D11) |
| worker.jvm-args | FUTURE | [] | X | JVM 인자 |
| worker.datasource.url | FUTURE | "" | X (D6) | worker 수동 datasource (AP-off). Protrus worker는 서명된 scope로만 DB에 닿는다 |
| worker.container.image | FUTURE | eclipse-temurin:21-jdk | P (D6) | OCI host에서 bound(`OciSpawnSettings`, 다음 spawn부터). `sha256:` digest만 받는다. 기본값("")이면 bootstrap `worker_image_digest`를 쓴다 |
| worker.container.jar | FUTURE | "" | X | JVM jar |
| worker.container.memory | FUTURE | 512m | P | OCI host에서 bound. Docker `--memory` 값 그대로(숫자 + `b`/`k`/`m`/`g`). worker와 gateway 컨테이너 모두 |
| worker.container.pids-limit | FUTURE | 1024 | P | OCI host에서 bound(`--pids-limit`) |
| worker.container.network | FUTURE | "" | P (D6) | OCI host에서 bound(다음 spawn부터 worker가 gateway 뒤에서 붙는 내부 network). 기본값("")이면 bootstrap `worker_network`를 쓴다. Docker network 이름만 받는다 |
| worker.container.seccomp | FUTURE | "" | P | OCI host에서 bound. ""이면 Docker 기본 profile |
| worker.container.db-host | FUTURE | host.docker.internal | P | OCI host에서 bound. 기본값이면 bootstrap `database_provisioning.container_db_host`를 쓴다 |
| worker.db.dialect | FUTURE | "" | P | postgres 지원, mysql 미지원은 값 검증으로 거부 |
| worker.db.admin-url | FUTURE | "" | P | DB provisioning이 있는 worker·OCI에서 bound. provision·detach·destroy마다 읽는다(Java `DbScopeProvisioner`의 supplier). 비어 있으면 부트스트랩 `database_provisioning.database_url`로 시작하고, 둘 다 있으면 같아야 한다(다르면 기동 오류). scope가 보고하는 URL은 그 login을 만든 시점의 값이다 |
| worker.db.admin-username | FUTURE | "" | P | admin-url과 같다. 부트스트랩 필드는 `admin_user` |
| worker.db.admin-password | FUTURE | "" (마스킹) | P | admin-url과 같이 bound. 값이 있으면 그 값, 비어 있으면 부트스트랩 `admin_password_file`을 그 연산 때 읽는다(결정 2026-11-22). 둘 다 없으면 기동 오류. 읽을 때는 `***` |
| worker.sidecar.jar | FUTURE | "" | X | JVM sidecar |
| worker.sidecar.image | FUTURE | "" | X | JVM sidecar |
| worker.sidecar.shared-api | FUTURE | "" | X | JVM sidecar |
| trace.metrics.latency-buckets | FUTURE | 20 | P | `TraceMetrics::set_latency_buckets`. 이후 새로 추적하는 모듈부터 |
| trace.metrics.max-modules | FUTURE | 512 | P | `TraceMetrics::set_max_modules`. 다음 새 모듈부터 eviction 상한 |
| admin.enabled | RESTART_CONDITIONAL | true | P | 세 host가 기동 때 읽는다. false면 Java가 `@ConditionalOnProperty`로 거는 REST controller의 경로(`/platform/modules`·`config`·`traces`(stream 포함)·`scopes`·`shared-libs`)가 404다(`protrus_web::with_admin_rest`). `/platform/runtimes`(Java `RuntimeAdminController`는 조건 없음)·`/platform/mcp`·protected-resource metadata는 남고, MCP 도구는 그대로 동작한다 |
| mcp.enabled | RESTART_CONDITIONAL | false | P | 기동 시 `/platform/mcp` 마운트 (#11) |
| mcp.stdio | RESTART_CONDITIONAL | false | P | 기동 시 stdio transport (#11) |
| mcp.session.enabled | RESTART_CONDITIONAL | true | P | MCP session 발급. host가 기동 때 읽는다. 끄면 `initialize`가 `Mcp-Session-Id`를 주지 않고, session id를 검사하지 않으며, GET은 405다(Java `McpHttpController`의 registry 부재와 같다) |
| mcp.debug.enabled | RESTART_CONDITIONAL | false | P | debug 도구 실행 gate(설계 17 §5.1). 세 모드의 host가 기동 때 읽는다 |
| mcp.authorization.resource | RESTART_CONDITIONAL | — | P | metadata endpoint 마운트 |
| bridge.auth-enabled | RESTART_CONDITIONAL | false | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| worker.rpc-bridge | RESTART_CONDITIONAL | false | P | worker module의 host service 호출(D12). worker host가 기동 때 읽는다 |
| worker.runtime | RESTART_CONDITIONAL | embed | X | JVM `WorkerRuntimeProvider` (embed/sidecar) |
| module-store.backend | RESTART_CONDITIONAL | filesystem | P | 세 host가 기동 때 읽는다. `filesystem`은 `protrus-store-fs`, `jdbc`는 부트스트랩 `module_store_url`의 `protrus-store-sql`(SQLite·PostgreSQL·MySQL, 설계 03 §5). 응답 값은 연 저장소다 |
| worker.db.auto-provision | RESTART_CONDITIONAL | false | P (non-parity 2건) | worker·OCI가 기동 때 읽는다. false면 `database_provisioning`이 있어도 scope provisioning을 만들지 않는다. true면 그 section이 있어야 한다(scope 자격증명을 쓰는 `secret_directory`는 Protean key가 없다). **non-parity**: 값을 주지 않으면 section 유무가 정한다(Java 기본 false와 다름, 기존 부트스트랩 호환). 응답 값은 기동 때 정해진 실제 상태다 |
| module.shared-lib-dir | RESTART_ARTIFACT | "" | X | JAR classpath 디렉터리 |
| module.shared-lib-store-dir | RESTART_ARTIFACT | "" | P | shared-lib store 디렉터리(설계 17 §4.4). 비면 `<state_root>/shared-libs`(non-parity: Java는 tmpdir) |
| module-store.dir | RESTART_ARTIFACT | tmp/protean-modules → **Protrus ""** | P | 파일 저장소 위치. 비어 있으면 `state_root`(Java 기본 tmp 경로 대신), 있으면 그 절대경로. 응답 값은 실제 위치다. jdbc면 쓰지 않는다 |
| module-store.dialect | RESTART_ARTIFACT | "" | P | jdbc store의 vendor override(`sqlite`·`postgresql`(`postgres`)·`mysql`). 비면 URL scheme으로 찾고, 응답 값은 고른 dialect다. `h2`는 기동 오류 |
| bridge.secret | RESTART_ARTIFACT | "" (마스킹) | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| bridge.url | RESTART_ARTIFACT | "" | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| bridge.auth-mode | RESTART_ARTIFACT | token | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| mcp.debug.session-idle-timeout | RESTART_ARTIFACT | PT30M | P | debug session에서 멈춘 요청이 이만큼 기다리면 스스로 continue(설계 17 §5.3). `async-wasm` host가 기동 때 읽는다(ISO-8601) |

## 4. 결정 (2026-10-26, 사용자)

- **D1/D4 보안 gate.** `gate.signature.required`와 `gate.review-enabled`를 이식해 끌 수 있게 한다. 다만
  `gate.signature.required`의 Protrus 기본값은 **true**다. non-parity 사유: Protean은 소비자 애플리케이션의
  보안 경계 안에 내장되는 라이브러리이고, Protrus host는 단독 프로세스로 `/platform`을 직접 노출한다. 사용자
  영향: 서명 없는 배포를 받으려면 명시적으로 false로 둬야 한다. `gate.review-enabled=false`는 Protean처럼
  정적 검사 gate(Protrus에서는 capability policy)를 건너뛴다.
  구현(2026-11-21): 두 key는 `protrus_gate::GateSwitches`에 bound이고 `SignatureGate`·`CapabilityPolicyGate`가 배포마다
  읽는다(Java `PromotionPipeline.runGates`가 `props.getGate()`를 매번 읽는 것과 같다). 서명 없는 artifact는 envelope의
  `signer_key_id`와 `signature`가 둘 다 빈 것이다. 서명 없는 artifact가 거부되면 사유는 Java 문구
  `signature missing (signerKeyId/signature required) — module <id>`다.
  non-parity 두 가지. ① `gate.signature.required=false`여도 서명이 붙어 있으면 검증한다(설계 03 §4). Java는 꺼져
  있으면 서명을 보지 않는다. 사유: 잘못된 서명을 unsigned로 낮춰 받지 않는다. 사용자 영향: 신뢰하지 않는 key로
  서명한 artifact는 key가 꺼져 있어도 `GATE_FAILED`(`signature`)다. 서명을 떼고 보내면 받는다. ② worker·OCI는
  worker를 띄울 때마다(재시작·reconcile·auto-restart 포함) 그때의 두 값을 다시 적용한다. Java는 배포 때만 gate를
  돈다. 사유: launch resolver의 서명·capability 재검증은 변조된 store를 막는 기존 방어선이고, 기본 설정에서 이를
  약하게 하지 않는다. 사용자 영향: key를 끈 동안 배포한 서명 없는 module이나 허용 목록 밖 capability를 쓰는
  module은 key를 다시 켠 뒤에는 worker·OCI에서 다시 뜨지 않는다(DEGRADED, 사유 기록). async-wasm은 launch 재검증이
  없어 그대로 뜬다. migration: key를 다시 켜기 전에 서명한 artifact로 다시 배포한다. 검증: 단위 테스트
  `the_gate_switches_are_read_at_each_deploy`, `a_launch_applies_the_gate_switches_current_at_that_launch`,
  configuration 시나리오 C2·C33.
- **D2 request timeout.** 기본 0은 Protean과 같이 요청 watchdog이 없다는 뜻이다. 0보다 크면 epoch deadline이
  되고, 넘기면 503을 낸다(Protean과 같은 status). 0일 때도 호출당 fuel 한도는 내부 안전망으로 남아 guest가
  host를 무한히 점유하지 못한다. fuel 한도는 config key가 아니다.
  구현(2026-11-04): 0이면 호출의 내부 deadline(30초, 설계 25의 504/`deadline`)이 그대로 안전망으로 남는다.
  0보다 크면 그 값이 내부 deadline을 대신하고, 넘기면 Protean `ModuleTimeoutFilter.handleTimeout`처럼 503,
  `text/plain;charset=UTF-8`, 본문 `module execution timeout`을 내며 trace phase는 `timeout`(503)이다.
  Protean의 `DebugRouteRegistry` 면제처럼 debug session이 붙은 모듈의 요청에는 watchdog을 걸지 않는다.
  non-parity: Protean은 0이면 wall-clock 상한이 전혀 없지만 Protrus는 이 30초 내부 상한을 유지한다. 사유: async
  host call(DB, bridge, stream)은 fuel을 쓰지 않고 기다리므로 fuel만으로는 무한 대기를 막지 못한다. 사용자 영향:
  30초를 넘는 요청은 key를 그보다 크게 두어야 한다(key가 내부 상한을 대신한다). 검증: 단위 테스트
  `request_timeout_is_off_at_zero_and_under_a_debug_session`,
  `only_a_watchdog_deadline_is_reported_as_module_execution_timeout`, configuration 시나리오 C4.
  worker·OCI(2026-11-05): Java는 main의 `ModuleTimeoutFilter`가 worker로 가는 reverse proxy 호출도 감싸므로, Protrus도
  worker protocol에 deadline field를 더하지 않고 host의 proxy 구간에 watchdog을 둔다. 값이 0보다 크면 web dispatch가
  worker 응답을 그 시간만 기다리고, 넘기면 같은 503 `module execution timeout`을 낸다. worker 안의 호출은 Java의
  cooperative interrupt처럼 끝까지 돌고 그 응답은 버린다(worker 내부 30초 deadline이 상한). 설계 17 §5.4의 debug
  session이 붙은 module은 watchdog을 건너뛴다(Java `DebugRouteRegistry`). trace는 host의 요청 기록 layer가 503으로
  남긴다. 검증: `the_request_timeout_wraps_the_worker_proxy_except_under_a_debug_session`,
  `a_worker_debug_session_stops_a_request_in_the_worker_and_skips_the_request_timeout`.
- **D3 부트스트랩.** Protean key map으로 받는다(§2-3).
- **D6 container spawn key (2026-11-04, 사용자).** `worker.container.image`는 실행 중 바꿀 수 있지만 `sha256:`
  digest만 받는다. non-parity 사유: Protrus는 worker image를 digest로 고정한다(bootstrap 검증과 같은 원칙). 사용자
  영향: Java처럼 `eclipse-temurin:21-jdk` 같은 tag는 `REJECTED_INVALID`다. bootstrap `worker_image_digest`가 초기값이고,
  config map에 다른 digest를 함께 주면 기동 오류다(`container_db_host`도 같은 규칙). 바뀐 값은 다음 컨테이너부터
  적용되고 실행 중인 컨테이너는 그대로다. `worker.container.network`도 같은 규칙이다(bootstrap `worker_network`가
  초기값, config map의 다른 값은 기동 오류, 바뀐 값은 다음 spawn부터). gateway 서명(provenance)은 image digest만
  증명하고 network는 host 설정이므로 이 key를 바꿔도 검증이 깨지지 않는다. non-parity 사유: Protrus worker는 늘
  gateway 뒤 내부 network에 있으므로 Java의 ""(Docker 기본 network, egress 허용)를 값으로 받지 않는다. 사용자 영향:
  `config.set`에 ""나 Docker network 이름이 아닌 값은 `REJECTED_INVALID`다. 바꾼 network는 운영자가 미리 `--internal`로
  만들어 둬야 하며, 없으면 그 spawn이 실패해 module이 배포되지 않는다. `worker.datasource.url`은 X다. non-parity 사유: Protrus worker는 서명된
  scope와 provisioning으로만 DB에 닿고(설계 29), auto-provision이 꺼진 worker에 공용 DB URL을 넘기는 경로가 없다.
  사용자 영향: 이 key를 bootstrap `config`에 넣으면 기동 오류이고, `config.set`은 `REQUIRES_RESTART`(사유 포함)다.
  migration: AP-off worker의 공용 datasource가 필요하면 scope를 provisioning한다. 검증: 단위 테스트
  `container_spawn_keys_seed_from_bootstrap_and_apply_to_the_next_spawn`,
  `a_spawn_joins_the_worker_network_current_at_that_spawn`,
  `a_config_map_image_that_differs_from_the_bootstrap_digest_is_a_startup_error`,
  `a_spawn_reads_the_limits_current_at_that_spawn`, `container_image_and_memory_are_validated_like_a_spawn_needs_them`.
- **D7 module executor (2026-11-22, 사용자).** `module.executor.pool-size`는 X다. Java에서는 `ModuleContainer`가 module
  child context마다 lazy로 등록하는 `ProteanTaskExecutor`(module이 주입해 백그라운드 작업을 돌리는 pool)의 크기이고,
  새로 배포되는 module부터 적용된다. Protrus component는 요청 안에서만 실행되고 백그라운드 작업을 맡길 API가 없다(설계 12
  「managed executor」는 task group으로 대체). 처음 이 표는 이 key를 「async component 동시 실행 상한」으로 적었는데 Java
  의미와 달라 정정했다. 사용자 영향: `config.set`은 `REJECTED_INVALID`로 batch를 중단하고, bootstrap `config`에 넣으면 기동
  오류다. migration: 없음(이전에도 효과가 없었다). 검증: `the_module_executor_pool_has_no_counterpart`.
- **D8 signer keys (2026-11-22, 사용자).** `gate.signature.keys`의 값은 Java와 같은 key id → Base64(표준 alphabet)
  X.509 DER Ed25519 공개키 map이다(`ModuleSigning.publicKeyFromBase64`). 신뢰 key는 bootstrap `trusted_signers_hex`와 이 key의
  합집합이다(`protrus_gate::TrustStore`). 같은 id가 둘 다에 있으면 bootstrap key가 이긴다. config로 기동 때의 signer를 바꿔치기할
  수 없게 하기 위해서다. bootstrap signer는 gateway profile 검증에도 쓰이므로 없애지 않는다. 바꾼 key는 다음 배포,
  worker·OCI launch, shared-lib push부터 적용된다. non-parity 셋. ① 형식이 틀린 key(Base64가 아니거나 Ed25519 X.509가
  아닌 것)는 `config.set`에서 `REJECTED_INVALID`로 batch를 중단한다. Java는 문자열 map이면 받고 쓸 때 실패한다. ② Java
  `SignatureGate`는 trust store를 생성 때 한 번만 만들어 module 서명에는 이 key의 변경이 반영되지 않는다(shared-lib gate만 live로
  읽는다). Protrus는 Java registry가 보고하는 대로(`liveApplicable: true`) module 서명에도 live로 적용한다. ③ bootstrap
  signer가 함께 신뢰된다. 사용자 영향: key를 지우면 그 signer로 서명된 module은 worker·OCI에서 다음 launch 때 뜨지 않는다
  (D1/D4의 launch 재검증과 같다). 검증: `signer_keys_take_java_base64_x509_ed25519_keys`,
  `configured_signers_join_the_bootstrap_signers_live`, `configured_signer_keys_reach_the_gate_and_the_worker_launch`,
  `signature_gate_is_off_by_default_and_verifies_when_required`.
- **D9 test gate 기본값 (2026-11-24, 사용자 위임).** `gate.tests-enabled`의 Protrus 기본값은 false다. Java는 module을
  source로 받아 test를 같은 descriptor에 번들하므로 기본으로 켜 둘 수 있다. Protrus artifact는 미리 빌드해 서명한 component라
  test 번들은 새 export(`protrus:module/tests`)를 요구한다. 기본으로 켜면 지금까지 서명된 모든 artifact가 `unit tests are
  required`로 거부된다. 사용자 영향: 켜기 전에는 gate ①이 돌지 않고 배포마다 `protrus_gate_skipped`가 남는다. 켜면 Java와 같은
  문구·순서로 강제된다. migration: test를 export하는 component로 다시 빌드·서명한 뒤 켠다. 검증:
  `the_test_gate_follows_protean_messages_and_switches`, in-process 시나리오 S3·C1·C9.
- **D10 isolation mode (2026-11-24, 사용자 위임).** Java `ModulePlatform`처럼 module마다 isolation mode를 고른다.
  서명된 manifest의 `isolation_mode`(Java descriptor `isolationMode`)가 있으면 그 mode, 없으면 배포 시점의
  `isolation.mode`다. 배포 서비스가 Java `moduleMode`와 같은 메모리 표(id → mode)를 두고, 시스템 재배포(전파·rollback·crash
  재시작)는 지금 mode를 이어받는다. 재기동 reconcile은 표가 비어 있으므로 Java처럼 manifest와 그때의 기본값으로 다시 정한다.
  mode 결정은 gate보다 먼저이고 문구는 Java와 같다(`unknown isolation mode: X (available: [...])`, `cannot change the
  isolation mode of module '…' via update (old -> new); uninstall and install to change the mode`, auto-provision이 켜진
  host에서 scope를 선언한 in-process module 거부). LIBRARY와 `uses`는 in-process mode에서만 받는다(worker LIBRARY는 후속).
  worker·OCI host의 대화형 debug session도 module이 도는 곳에서 열린다. in-process module은 이 프로세스에서(설계 17 §5.3,
  세션 id `wasm-…`), worker module은 그 worker에서(§5.4, `worker-…`) 열리고, 이후 도구는 세션 id를 가진 쪽으로 간다.
  non-parity 셋. ① Java는 세 strategy가 항상 있지만 Protrus host는 topology가 제공하는 mode만 받는다. worker host는
  `in-process`·`worker`, async-wasm host는 `in-process`, OCI host는 `in-process`·`container`다. worker host와 OCI host의
  in-process module은 host 프로세스의 async component data plane에서 돌고, OCI host는 그 module에 container pair도
  crash watch도 만들지 않는다.
  없는 mode는 `unknown isolation mode`로 거부된다. ② 기본값은 Java의 `in-process`가 아니라 host topology의 mode다(worker
  host는 `worker`, OCI host는 `container`). 부트스트랩 `config`에 `isolation.mode`가 있으면 그 값이고, host가 제공하지 않는
  값이면 Java `validateMode`와 같은 문구로 기동이 실패한다. ③ module status의 `mode`는 module이 실제로 배포된 mode다. Java
  `effectiveMode`는 descriptor의 mode가 없으면 지금의 기본값을 보고해, 기본값을 바꾸면 이미 배포된 module의 보고가 달라진다.
  사용자 영향: 기존 bootstrap과 artifact는 이전과 같은 곳에 배치된다. `config.get isolation.mode`가 이제
  `liveApplicable: true`이고 값은 host의 기본 mode다. migration: Java처럼 in-process를 기본으로 쓰려면 worker host
  bootstrap `config`에 `"isolation.mode": "in-process"`를 둔다. 검증: `each_module_runs_under_its_manifest_mode_or_the_live_default`,
  `a_mode_the_host_does_not_serve_and_a_failed_install_leave_no_mode_behind`,
  `an_in_process_module_with_a_scope_is_refused_while_auto_provision_is_on`,
  `library_modules_run_in_process_only_on_a_host_that_mixes_modes`, `isolation_modes_validate_the_default_and_resolve_like_protean`,
  worker 시나리오 S2(혼재·재기동·갱신 가드·알 수 없는 mode)와 S2 debug(in-process·worker 세션 동시), container
  시나리오 S2 mixed(in-process module은 main에서 돌고 container 없음, 세션은 host에서, 갱신 가드), config-reload
  시나리오 S5.
- **D11 worker packing (2026-11-24, 사용자 위임: Java와 같은 결정).** process worker는 Java처럼 pool로 운영하고 기본값도
  Java와 같다(`worker.modules-per-worker` 128, `worker.min-warm` 0). 그래서 기본 설정에서 worker module들은 한 worker
  프로세스를 공유하고 운명도 공유한다(Java 런북 worker S6). 배치·비우기·hot swap·auto-provisioning scope 경계는 설계 05
  §3.1. non-parity 둘. ① container는 packing하지 않는다. Java는 container도 scope/general pool로 묶지만, Protrus OCI pair는
  module마다 gateway를 두는 구조라 pair마다 module 하나다(Java `modules-per-worker=1`과 같은 동작). ② Java는 hot swap으로 빈
  옛 worker를 1초 뒤 kill하지만 Protrus는 옛 revision의 stop이 끝나면 바로 retire한다. 사용자 영향: 이전 build는 module마다
  worker 하나였다. 이제 기본값에서 한 worker의 crash가 그 worker의 module을 함께 내리고, `runtimeId`가 같은 worker의
  module 사이에 같다. migration: 이전처럼 격리하려면 `worker.modules-per-worker`를 1로 둔다(다음 배치부터). 검증:
  `packing_takes_the_first_worker_with_room_that_does_not_hold_the_module`, worker 시나리오 S5(hot swap 뒤 worker 하나)·
  S6(같은 worker의 두 module이 함께 502)·S16(용량 1이면 서로 다른 worker)·S16 min-warm(빈 worker 유지와 재사용, 0이면
  retire).
- **D12 RPC bridge (2026-11-24, 사용자 위임).** Java의 shared bean(main application의 Spring bean)은 Protrus에서 host가
  등록하는 bridge service다(설계 07 §6). 라이브러리 사용자는 deployment의 `bridge_services`(`HostBridgeServices`)에
  `(service, version)`으로 handler를 등록한다. module은 서명된 manifest `bridged_services`(`service@version` 목록, Java
  `bridgedInterfaces`)로 부를 service를 선언하고, 선언한 것만 닿는다. module status의 `needsSharedBeans`는 선언이 있으면
  true, `bridgedInterfaces`는 그 목록이다. 실행 위치는 Java `IsolationStrategy.supports`와 같다. in-process module은 바로
  부르고, worker module은 `worker.rpc-bridge`가 켜졌을 때만 배포된다(꺼져 있으면 `isolation mode 'worker' does not support
  module '…' (e.g. shared-bean dependency). Deployment rejected.`). container module은 언제나 거부된다. worker module의
  `bridge.call`은 module마다 host가 여는 private Unix socket(`<module>-<rev>.bridge.sock`, owner-only)으로 host에 전달되고,
  host가 선언 목록을 확인한 뒤 등록된 handler를 부른다(Java main의 `/__bridge/invoke`). worker 쪽 방어로 resolver도 Java
  worker의 `bridgedInterfaces declared but rpc-bridge is not enabled: <id>`를 낸다. non-parity 둘. ① Java는 interface FQCN을
  proxy로 주입하고 method 호출을 reflection JSON으로 보낸다. Protrus는 named service와 canonical bytes다(설계 07 §6, Java
  payload와 호환되지 않는다). ② Java bridge의 HMAC/token 인증(`bridge.*` key, D5에서 X)은 private socket 권한으로 대신한다.
  사용자 영향: 지금까지 `bridge.call`은 제품 host에서 언제나 `not_found`였다. 이제 등록한 service에 닿는다. migration:
  host service를 쓰는 module은 manifest에 `bridged_services`를 선언하고 다시 서명한다. worker에서 쓰려면 bootstrap `config`에
  `"worker.rpc-bridge": true`. 검증: `modules_reach_declared_host_services_in_process_and_over_the_worker_rpc_bridge`
  (in-process 직접 호출, 선언하지 않은 service 차단, worker의 socket 경유 호출, 꺼진 worker 거부),
  `a_module_that_needs_host_services_runs_where_protean_supports_it`(container 거부, 형식 검사, status 목록).
- **D5 bridge.** private socket과 파일 권한이 token/HMAC의 목적(인증되지 않은 호출 차단)을 네트워크 노출 없이
  달성하므로, bridge key 5개는 X다(§3 X 규칙).

## 5. 검증 조건

- REST와 MCP의 list/get이 같은 key, value, tier, liveApplicable을 낸다(config-reload S1~S3).
- invalid 또는 unknown key가 섞인 batch는 아무것도 적용하지 않고 REST 400을 낸다(S9).
- LIVE 변경은 다음 요청부터 효과가 보인다. trace.enabled, trace.capacity trim, metrics gating이
  대상이다(S11~S13).
- FUTURE 변경은 이후 생성분에만 적용된다. restart key는 값이 그대로 남고 `REQUIRES_RESTART`를 받는다.
- secret key는 모든 표면에서 `***`이다(S7). audit에 actor와 바뀐 key가 남는다(S10).

## 6. 구현 단계

1. **등록부와 REST.** `protrus-config` crate(64 key, 원자 apply, masking)와 `GET/PATCH /platform/config`.
2. **host 연결과 MCP.**
   - MCP `config.list`·`config.get`·`config.set`: 이름, schema, 요약 문구, 오류 결과(`[CODE]` 접두 text와 RFC 9457
     problem을 result `_meta["org.htcom.protean/problem"]`에, abort 시 `outcomes` 확장)가 Java와 같다. set은 `ControlAction::Configure`로
     인가하고, 거부되면 `PERMISSION_DENIED`(`action: CUSTOM`, `tool`)다. Java처럼 MCP가 켜져 있을 때만 보인다.
   - 세 `execution_mode` 모두 `/platform/config`를 마운트하고 부트스트랩 `config` map으로 레지스트리를 초기화한다.
   - bound key: `gate.approval.required`·`gate.signature.required`·`gate.review-enabled`·`gate.signature.keys`(세 토폴로지), `worker.auto-restart`·`worker.shutdown-grace-ms`(worker), `worker.container.auto-restart`(OCI),
     `worker.db.allow-destroy`·`worker.db.admin-url`·`admin-username`·`admin-password`(DB provisioning이 있는 worker·OCI), `gate.signature.shared-lib-required`(세 토폴로지), `module.shared-lib.eager-invalidation`(세 토폴로지),
     `mcp.strict-schema`(MCP가 켜졌을 때), `mcp.authorization.*` 세 목록(`mcp.authorization.resource`가 있을 때),
     `module.request-timeout-ms`(세 토폴로지), `worker.container.image`·`memory`·`pids-limit`·`seccomp`·`db-host`·`network`(OCI).
     기동 시 읽는 restart key: `module-store.backend`·`dir`·`dialect`(세 host), `admin.enabled`, `mcp.enabled`, `mcp.stdio`, `module.shared-lib-store-dir`, `mcp.authorization.resource`, `worker.db.auto-provision`(worker·OCI).
   - audit: 적용된 batch마다 stderr에 `{"event":"protrus_config_changed","actor":…,"keys":[…]}`를 쓴다. actor는
     REST가 `rest`, MCP가 `mcp:<principal|anonymous>`다.
3. **trace 표면.** 세 `execution_mode` 모두 `/platform/traces`, `/platform/traces/metrics`, `/platform/traces/stream`을
   마운트하고, 요청 기록 layer(Java `RequestTraceFilter`, design 25 §5)로 모든 요청을 기록한다. `trace.*` 6개 key가
   모두 bound다(`protrus_host::trace_surface`).
4. **남은 P key.** 나머지 P key는 아직 `liveReadPending`이다. 각 소비자 작업에서 연결한다.
