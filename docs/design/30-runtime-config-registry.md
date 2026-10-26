# 30 — Runtime config registry (Protean `ConfigRegistry` 이식)

상태: **결정 확정(2026-10-26, 사용자).** 1단계 구현: `protrus-config` crate(등록부·서비스)와 REST
`/platform/config`. MCP `config.*` 도구와 host 연결(부트스트랩 map, 소비자 바인딩)은 다음 단계다. 기준은 Protean이다. Rust/WASM 플랫폼에서 구현할 수 없는 키만 예외로 둔다.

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

## 3. Key 분류 (64)

범례
- **P**: 지금 이식한다. 소비자가 있거나 이 작업에서 만든다.
- **P\***: 이식하되, 소비자가 아키텍처 단계(혼재 isolation, packing, LIBRARY linking, test gate)에서 생긴다.
  그 전까지는 `liveReadPending`이다.
- **X**: JVM 고유라 구현 불가다. key는 목록에 남긴다. 변경 시도에 대한 응답은 등급에 따른다. LIVE/FUTURE key는
  `REJECTED_INVALID`로 batch를 중단하고, restart 등급 key는 Java와 같이 `REQUIRES_RESTART`를 받는다. 부트스트랩
  초기값으로도 받지 않는다.
- **D**: 결정이 필요하다.

| key | tier | Protean 기본 | 분류 | Protrus 소비자 / 메모 |
|---|---|---|---|---|
| gate.tests-enabled | LIVE | true | P\* | test gate |
| gate.review-enabled | LIVE | true | P (D1/D4) | false면 capability policy gate를 건너뛴다 |
| module.shared-lib.eager-invalidation | LIVE | true | P\* | LIBRARY linking |
| gate.signature.required | LIVE | false → **Protrus true** | P (D1, non-parity 기본값) | false면 서명 검증을 건너뛴다 |
| gate.signature.shared-lib-required | LIVE | false | P\* | LIBRARY linking |
| gate.signature.keys | LIVE | {} | P | trusted signers (live 교체) |
| gate.approval.required | LIVE | false | P | `DeploymentService::set_approval_required` (#10) |
| mcp.capture-test-output | LIVE | false | P\* | test gate |
| mcp.strict-schema | LIVE | false | P | MCP input/output schema 검증 |
| module.request-timeout-ms | LIVE | 0 (없음) | P (D2) | >0이면 요청 deadline. 0이어도 fuel 한도는 남는다 |
| trace.enabled | LIVE | true | P | 기록 경로에 스위치 추가 |
| trace.capacity | LIVE | 200 | P | `TraceStore::set_capacity` (host는 현재 10 000 고정) |
| trace.summary-window-ms | LIVE | 60 000 | P | console summary window |
| trace.metrics.enabled | LIVE | false | P | 기록 경로에서 `TraceMetrics.observe` 연결(현재 미연결) |
| worker.auto-restart | LIVE | false | P | process worker supervisor |
| worker.shutdown-grace-ms | LIVE | 5 000 | P | worker drain |
| worker.container.auto-restart | LIVE | false | P | `container_auto_restart` |
| worker.db.allow-destroy | LIVE | false | P | scope destroy (scope 도구와 함께) |
| bridge.hmac-window-ms | LIVE | 30 000 | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| mcp.authorization.scopes-supported | LIVE | [] | P | OAuth protected-resource metadata (설계 15) |
| mcp.authorization.authorization-servers | LIVE | [] | P | 위와 같음 |
| mcp.authorization.bearer-methods-supported | LIVE | [] | P | 위와 같음 |
| worker.db.scopes | LIVE | [] | P | `allowed_scopes` |
| isolation.mode | FUTURE | in-process | P\* | 모듈별 isolation 혼재 |
| module.executor.pool-size | FUTURE | 2 | P | async component 동시 실행 상한 |
| worker.modules-per-worker | FUTURE | 128 | P\* | packing |
| worker.min-warm | FUTURE | 0 | P\* | packing |
| worker.jvm-args | FUTURE | [] | X | JVM 인자 |
| worker.datasource.url | FUTURE | "" | P | worker 수동 datasource (AP-off) |
| worker.container.image | FUTURE | eclipse-temurin:21-jdk | P | `worker_image_digest`. 기본값은 Protrus worker image로 둔다 |
| worker.container.jar | FUTURE | "" | X | JVM jar |
| worker.container.memory | FUTURE | 512m | P | `memory_limit_bytes` (engine 기본 512 MiB와 같음) |
| worker.container.pids-limit | FUTURE | 1024 | P | `pids_limit` (같음) |
| worker.container.network | FUTURE | "" | P | `worker_network` |
| worker.container.seccomp | FUTURE | "" | P | `seccomp_profile` |
| worker.container.db-host | FUTURE | host.docker.internal | P | `container_db_host` |
| worker.db.dialect | FUTURE | "" | P | postgres 지원, mysql 미지원은 값 검증으로 거부 |
| worker.db.admin-url | FUTURE | "" | P | `database_url` |
| worker.db.admin-username | FUTURE | "" | P | `admin_user` |
| worker.db.admin-password | FUTURE | "" (마스킹) | P | `admin_password_file`과 관계는 D3 |
| worker.sidecar.jar | FUTURE | "" | X | JVM sidecar |
| worker.sidecar.image | FUTURE | "" | X | JVM sidecar |
| worker.sidecar.shared-api | FUTURE | "" | X | JVM sidecar |
| trace.metrics.latency-buckets | FUTURE | 20 | P | `TraceMetrics::new` |
| trace.metrics.max-modules | FUTURE | 512 | P | `TraceMetrics::new` |
| admin.enabled | RESTART_CONDITIONAL | true | P | `/platform` REST 마운트 |
| mcp.enabled | RESTART_CONDITIONAL | false | P | `mcp_enabled` (#11) |
| mcp.stdio | RESTART_CONDITIONAL | false | P | `mcp_stdio` (#11) |
| mcp.session.enabled | RESTART_CONDITIONAL | true | P | MCP session 발급 |
| mcp.debug.enabled | RESTART_CONDITIONAL | false | X (현재) | JDI. WASM debugger가 생기면 다시 본다 |
| mcp.authorization.resource | RESTART_CONDITIONAL | — | P | metadata endpoint 마운트 |
| bridge.auth-enabled | RESTART_CONDITIONAL | false | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| worker.rpc-bridge | RESTART_CONDITIONAL | false | P\* | bridge service 등록 |
| worker.runtime | RESTART_CONDITIONAL | embed | X | JVM `WorkerRuntimeProvider` (embed/sidecar) |
| module-store.backend | RESTART_CONDITIONAL | filesystem | P | `protrus-store-fs` / `protrus-store-sqlx` |
| worker.db.auto-provision | RESTART_CONDITIONAL | false | P | 지금은 `database_provisioning`이 있으면 켜짐 |
| module.shared-lib-dir | RESTART_ARTIFACT | "" | X | JAR classpath 디렉터리 |
| module.shared-lib-store-dir | RESTART_ARTIFACT | "" | P\* | LIBRARY artifact 저장소 |
| module-store.dir | RESTART_ARTIFACT | tmp/protean-modules | P | `state_root` |
| module-store.dialect | RESTART_ARTIFACT | "" | P | sqlx store dialect |
| bridge.secret | RESTART_ARTIFACT | "" (마스킹) | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| bridge.url | RESTART_ARTIFACT | "" | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| bridge.auth-mode | RESTART_ARTIFACT | token | X (D5) | private socket bridge가 같은 목적을 이룬다(설계 07) |
| mcp.debug.session-idle-timeout | RESTART_ARTIFACT | — | X (현재) | JDI |

## 4. 결정 (2026-10-26, 사용자)

- **D1/D4 보안 gate.** `gate.signature.required`와 `gate.review-enabled`를 이식해 끌 수 있게 한다. 다만
  `gate.signature.required`의 Protrus 기본값은 **true**다. non-parity 사유: Protean은 소비자 애플리케이션의
  보안 경계 안에 내장되는 라이브러리이고, Protrus host는 단독 프로세스로 `/platform`을 직접 노출한다. 사용자
  영향: 서명 없는 배포를 받으려면 명시적으로 false로 둬야 한다. `gate.review-enabled=false`는 Protean처럼
  정적 검사 gate(Protrus에서는 capability policy)를 건너뛴다.
- **D2 request timeout.** 기본 0은 Protean과 같이 요청 watchdog이 없다는 뜻이다. 0보다 크면 epoch deadline이
  되고, 넘기면 503을 낸다(Protean과 같은 status). 0일 때도 호출당 fuel 한도는 내부 안전망으로 남아 guest가
  host를 무한히 점유하지 못한다. fuel 한도는 config key가 아니다.
- **D3 부트스트랩.** Protean key map으로 받는다(§2-3).
- **D5 bridge.** private socket과 파일 권한이 token/HMAC의 목적(인증되지 않은 호출 차단)을 네트워크 노출 없이
  달성하므로, bridge key 5개는 X다(§3 X 규칙).

## 5. 검증 조건

- REST와 MCP의 list/get이 같은 key, value, tier, liveApplicable을 낸다(config-reload S1~S3).
- invalid 또는 unknown key가 섞인 batch는 아무것도 적용하지 않고 REST 400을 낸다(S9).
- LIVE 변경은 다음 요청부터 효과가 보인다. trace.enabled, trace.capacity trim, metrics gating이
  대상이다(S11~S13).
- FUTURE 변경은 이후 생성분에만 적용된다. restart key는 값이 그대로 남고 `REQUIRES_RESTART`를 받는다.
- secret key는 모든 표면에서 `***`이다(S7). audit에 actor와 바뀐 key가 남는다(S10).
