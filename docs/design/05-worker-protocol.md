# 05 — Worker 및 Container 프로토콜

## 1. 경계

worker와 container는 동일한 `MutationCommand`/`MutationReply` lifecycle model을 구현하지만 private
transport는 다르다. Process worker는 verified UDS handshake를 쓰고, OCI worker는 loopback HMAC HTTP control을
쓴다. ContainerBackend는 그 payload model 위에 OCI lifecycle을 추가할 뿐 module lifecycle을 별도로 재구현하지 않는다.

```text
host DeploymentService ─ private authenticated channel ─ protrus-worker
        │                                                   │
        └─ public route proxy ───────────────────────────────┘
```

public route proxy와 worker control channel을 섞지 않는다. local process worker는 Unix socket을 쓴다.
Container worker는 Protean `ContainerWorkerIsolation` parity에 따라 worker HTTP port를 host loopback에만
publish하고, `GET /__admin/health` readiness probe 뒤 authenticated `POST /__admin/*` control call을 쓴다.
Docker Desktop bind-mounted Unix socket은 host client 연결이 재현 가능하게 실패했으므로 container control의
production transport로 쓰지 않는다.

Java는 admin auth가 opt-in이며 HMAC-SHA256 기본값은 exact body에 대해
`timestamp + "\\n" + nonce + "\\n" + body`를 서명하고 stale timestamp/replayed nonce를 거부한다. Rust도
container control에서는 이 canonical signing, loopback-only publish, owner-only secret file의 read-only mount,
health unauthenticated 예외를 따른다. secret value는 Docker argv/environment/inspect에 넣지 않는다.

Rust `Prepare`/`Verify`/`Activate`/`Drain`/`Stop` frame payload는 Java의 source-descriptor
`/__admin/deploy`/`redeploy`/`undeploy` JSON과 동치가 아니다. 이는 artifact/WIT authoring model의 **non-parity**다.
사용자 영향은 Java source descriptor를 Rust container control endpoint에 보낼 수 없다는 점이며, Rust deployment
service만 signed artifact record에서 control payload를 만든다. verification은 HMAC rejection/replay, inspect secret
absence, health-before-mutation, exact lifecycle response fixture로 고정한다.

첫 Rust HTTP transport slice의 private mutation endpoint는 `POST /__admin/mutation`이며 JSON body는
`MutationCommand`, response body는 `MutationReply`다. 이 endpoint name/shape는 Java 공개 controller와
non-parity인 private worker implementation detail이다; host public listener에는 등록하지 않는다. `protrus-worker`
binary는 OCI mode에서 `PROTRUS_WORKER_HTTP_PORT`에 고정 bind하고, health probe는 공개, mutation은 mounted
control-secret file로 검증한 HMAC-SHA256와 30초 timestamp window 및 replay nonce cache로 보호한다. Mutation은
signed module/revision identity에 bind되며 `Activate` 전 data-plane route를 거부한다. Process mode는 별도의
verified Unix-socket control handshake를 계속 사용한다. OCI launcher는 verified resolver가 계산한 component
digest, ABI, capability grants 및 dependency generations를 worker env에 넣고 secret bytes는 read-only file mount에만 둔다.

### P4 data-plane slice

Java `ReverseProxy`와 `WorkerFullMethodForwardingTest`/`ContainerFullMethodForwardingTest`의 근거에 따라,
host proxy는 exact `(module id, revision)` worker target을 immutable snapshot에서 고른다. request는 method,
absolute path, query, repeated headers, bounded body를 그대로 전달하고 response의 status, repeated headers,
bounded body를 되돌린다. `host`, `content-length`, `connection`, `transfer-encoding`, `upgrade`, `keep-alive`,
`proxy-*`, `sec-*` 등 hop-by-hop 또는 transport-owned request header와 response의 hop-by-hop/
`content-length` header는 양방향에서 제거한다. target이 없거나 transport가 실패하면 proxy adapter는 502로
분류한다.

이 slice의 Rust `WorkerHttpProxy`는 target registry와 header/body policy를 제공하고,
`component_dispatch_router_with_worker`가 host route snapshot에 조립한다. `LoopbackHttpWorkerTarget`은
private worker loopback address만 받아 HTTP/1.1 method/query/headers/body를 전달하며 non-loopback peer를
거절한다. `OciWorkerRuntime::with_data_plane`은 verified container target을 `Activate` 뒤 exact revision으로
등록하고, 성공한 `Drain`/`Stop` 뒤 제거한다. 따라서 host는 이 runtime과 web router에 **같은** proxy registry를
주입해야 한다.

`WorkerProcessRuntimeFactory`는 Unix host process의 prepare/verify/activate/drain 경로를 구현한다.
host-owned `WorkerProcessResolver`가 signed module record와 일치하는 실행 파일, 인자, control socket,
artifact directory, expectation, session을 제공한다. Worker의 `Ready`는 실제로 바인딩한 loopback data-plane
주소를 보고하고 host는 이 주소를 검증한 뒤 사용한다. resolver output은 module/revision/artifact digest에 대해
검증하고, private UDS handshake가 준비된 뒤 lifecycle을 진행한다. supervisor는
module/revision별 process를 유지하므로 새 revision이 준비·활성화되는 동안 이전 revision이 살아 있으며,
drain은 정확한 revision의 route target과 process만 제거한다. 실패 cleanup도 candidate revision으로 한정한다.
`WorkerProcessRuntimeFactory::proxy()`를 `component_dispatch_router_with_worker`에 전달해 동일한 proxy registry를
공유한다.

이는 library-level execution과 route composition seam을 채운다. worker executable은 materialized
`component.wasm`을 host와 같은 async HTTP WIT로 실행하고, lifecycle Activate 전에 HTTP route를 거부한다.
Private worker bootstrap JSON은 host-owned 실행 파일·인자, state/artifact/socket 절대 경로, signer와 capability
policy를 선택한다. 이 배포 설정은 Java property/REST parity가 없는 **non-parity**다. Migration은 worker mode를
선택한 host에 이 private file을 배포하고 worker binary를 함께 설치하는 것이다; signed artifact와 public
`/platform` 계약에는 새 필드를 추가하지 않는다. 검증은 signed deploy→worker Ready binding 확인→route 200→
rollback/drain 뒤 process와 target 제거, 그리고 artifact가 실행 파일이나 endpoint를 선택하지 않는 조건이다.
Response는 `Content-Length`가 있는 bounded owned bytes만 허용하며
chunked/streaming body forwarding은 P7 stream ABI가 확정될 때까지 **non-parity**다. 이 제한은
worker/container route proxy·P4/P5 matrix 완료를 의미하지 않는다.

### Docker CLI adapter boundary

Java `ContainerWorkerIsolation`은 container port `8080`을 `127.0.0.1:0:8080`으로만 publish하고 Docker의
resolved host port를 proxy target으로 사용한다. Rust `DockerCliEngine`도 동일하게 digest-pinned image에
read-only rootfs, `--cap-drop=ALL`, `no-new-privileges`, configured memory/PID limits, writable tmpfs,
numeric non-root `--user`, read-only artifact mount를 적용하고 `docker port` 결과가 loopback address인지 확인한 뒤에만
`OciContainer.data_plane_address`로 등록한다. CLI command/inspect에 control secret을 넣지 않는다.
`docker port`가 image metadata에 따라 빈 결과를 주는 Docker Desktop에서는 exact `PORT/tcp` inspect binding을
fallback으로 읽는다. 이 fallback도 `127.0.0.1` 또는 `::1` binding만 수락한다. `PROTRUS_DOCKER_IMAGE`가
local digest-pinned Node fixture를 가리킬 때 OCI integration test는 실제 non-root container launch, port
discovery, loopback HTTP response, teardown을 검증한다.

Container control migration은 worker HTTP port의 authenticated `/__admin/*` handler와 owner-only secret-file
mount를 구현하는 slice에서 닫는다. 그 전까지 current UDS-backed `OciWorkerRuntime`은 Docker Desktop production
transport로 승인되지 않으며 fixture failure를 skip/pass로 바꾸지 않는다.

### Reconcile name collision

Java `ContainerWorkerIsolation.spawnContainer`는 unclean host exit 뒤 deterministic name을 다시 만들 때
`docker run --name`가 125 collision으로 실패하지 않도록, spawn 전에 stale same-name container를 강제 제거한다.
Rust `DockerCliEngine`도 `protrus-{module}-{revision}` 이름에 대해 같은 선행 `docker rm -f`를 수행하고, 그 호출이
`docker run`보다 앞서는지 fake Docker CLI test로 고정한다. Java처럼 `docker run --rm`도 사용해 stopped
container metadata가 남는 범위를 줄인다. Docker fixture는 실제 orphan process가 그 이름을 점유한 상태에서
새 worker command로 교체되어 authenticated lifecycle까지 완료하는 것을 검증한다. 이는 stale-container
reconcile safety net일 뿐이다.

OCI host도 Java `ModuleReconciler`처럼 기동 시 stored ACTIVE module을 reconcile한다
(`DockerOciControlPlane::reconcile_stored`). 실패한 module은 `protrus_reconcile_skipped`로 남기고 DEGRADED로
건너뛰며(설계 29), 복구된 pair마다 배포와 같은 crash watch를 등록한다. 이전 host가 남긴 같은 이름의 container는 위의
선행 `docker rm -f`가 치운다. 2026-10-31 이전 build는 이 호출이 없어, 재기동한 OCI host가 stored module을 서비스하지 않았다.
Java의 opt-in crash watcher처럼 route를 새 container로 repoint하는 auto-restart는 Rust deployment/reconcile
owner가 record와 revision fence를 보존한 상태로 구현해야 하므로 아직 제공하지 않는다.

Container control이 crash 때문에 `Drain`/`Stop` reply를 주지 못해도 Rust runtime은 exact proxy target을 먼저
제거하고 Docker cleanup을 best-effort로 시도한 뒤 control failure를 caller에 반환한다. 이는 auto-restart가 아니라,
reconcile 전 dead loopback target이 계속 request를 받지 않게 하는 fencing이다.

`DockerCliEngine::is_running`은 worker와 associated gateway 모두의 running state를 확인하는 crash-detection
primitive다. 하나라도 exited/missing이면 false다. 이 값은 runtime 직접 재생성에 쓰지 않고,
`DeploymentService::reconcile_stored()`가 signed artifact와 expected revision을 다시 검증하도록 하는 trigger로만
사용한다.

`OciCrashWatcher`는 host launcher가 polling 또는 provider exit event에 연결하는 단발 trigger seam이다. intentional
drain/stop 전에 `mark_retiring()`을 호출하면 exit를 무시하고, pair crash는 한 번만 `StoredReconcileTrigger`에
전달한다. host는 이 callback을 `DeploymentService::reconcile_stored()`에 연결할 수 있지만, OCI crate는 runtime
factory나 deployment store를 소유하지 않으므로 직접 container를 재생성하지 않는다. `protrus-host`의
`watch_oci_factory_pair`는 crash를 관측하면 먼저 factory의 exact revision entry와 proxy target을 best-effort로
reap한 뒤, 그 module 하나만 persisted signed record에서 다시 배포한다
(`DeploymentService::redeploy_reaped_after_crash`, 그 revision이 아직 ACTIVE일 때만). 따라서 stale local runtime
entry가 replacement Prepare를 막지 않는다. Java container watcher도 종료된 container만 다시 띄운다.
2026-11-05 이전 build는 여기서 `reconcile_stored()` 전체를 호출해, 살아 있는 다른 module의 pair까지 다시
Prepare하다 `runtime already exists`로 DEGRADED·sticky로 만들고 그 module의 uninstall을 실패시켰다
(container 시나리오 S7 opt-in에서 발견, `a_reaped_crash_brings_back_only_that_module`).
실행 binary의 scheduler/event-loop wiring은 host application이 소유한다. `OciHttpWorkerRuntime::container()`은
그 launcher가 watcher를 구성할 수 있게 immutable worker+gateway pair identity만 제공하며, OCI engine operation은 노출하지 않는다.
Java `worker.container.auto-restart`와 같이 auto-restart flag는 exit가 관측된 순간에 샘플한다. disabled 상태의
crash는 `RestartSuppressed`로 소비되며, 나중에 flag를 enabled로 바꿔도 이미 종료된 pair를 소급 재기동하지 않는다.

`protrus-host::DeploymentReconcileTrigger`는 이 callback의 host composition 구현이다. `DeploymentService`의
`reconcile_stored()` 결과 중 개별 deployment failure도 trigger failure로 전파하므로 launcher는 이를 audit/metrics로
기록할 수 있다. `watch_oci_pair` builder는 OCI pair와 이 trigger만 결합해 direct restart callback을 만들 수 없게 한다.
`OciPairWatchRegistry`는 host event loop가 여러 pair를 snapshot polling하고, intentional drain/stop 전 retirement
fence를 설정하며, retired/replaced pair를 명시적으로 제거할 수 있게 한다. `poll_once_with_auto_restart`는 live flag를
한 poll에 한 번만 읽어 각 exited pair의 재기동 여부를 결정한다. `OciPairWatchScheduler`는 optional host-owned
background driver이며 `LiveAutoRestart`를 매 poll 샘플하고 pair outcome/registry error를 injected event sink로 보낸다.
stop/drop은 watcher thread를 unpark하고 join한다. 이 crate는 public listener, manifest field, `/platform` route를
추가하지 않는다.

`OciRuntimeFactory`는 module id/revision별 `OciHttpWorkerRuntime`을 Prepare에서 만들고 Verify/Activate까지 보관한 뒤
Drain/Stop에서 exact pair를 retire하는 host backend다. `OciLaunchResolver`가 record와 일치하는 host-owned image,
gateway/network, artifact directory, secret을 제공해야 하며, resolver는 artifact manifest에서 launch input을 읽어서는
안 된다. resolver failure 또는 record mismatch는 OCI engine start 전에 실패한다. Prepare 뒤 `container(record)`는
scheduler registry에 등록할 immutable pair identity만 제공하며 lifecycle operation은 노출하지 않는다.
`FsArtifactMaterializer`는 resolver의 signature/digest verification 뒤에만 signed bundle files를 digest-named absolute
worker mount directory로 materialize한다. module record가 임의 host path를 제공할 수 없으며, existing completed
digest directory는 idempotently 재사용한다.

`PairWatchMetrics`는 running, retiring, restart-suppressed, reconcile-triggered, already-triggered, failure를
host-private counter로 유지한다. 기존 request trace metric이나 `AuditEvent`에는 pair crash를 기록하지 않는다. crash
시점에는 trustworthy module id/revision이 없고, 그것은 signed reconciliation 완료 뒤에만 deployment audit이 소유하기
때문이다. 이는 Java supervisor의 internal crash logging과 같은 범위의 non-public observability다.
`protrus-host` binary는 `PairWatchTelemetry`를 scheduler sink로 사용해 이 counter를 유지하고 steady `Running`을
제외한 watcher result를 private JSON stderr event로 내보낸다. log collector는 이를 운영 alert에 사용할 수 있지만
이 telemetry 때문에 `/platform` route, Console metric, 또는 module audit contract를 추가하지 않는다.

network name은 host deployment configuration으로 전달할 수 있지만, 그 이름만으로 outbound egress 차단을
주장하지 않는다. Docker Desktop의 `--internal` network는 worker container published port를 host에 노출하지 않아,
direct host-loopback data-plane과 함께 사용할 수 없었다. P5 fixture는 untrusted worker를 `--internal` network에만
연결하고, host-loopback port를 publish하는 trusted gateway를 worker network와 host-facing network에 연결한다.
실제 Docker test는 gateway를 거친 worker route가 200인 동시에 worker가 numeric public address `1.1.1.1:80`에
여는 TCP connect가 실패하는 것을 확인한다. DNS나 policy name만으로 egress를 추정하지 않는다.

`DockerCliEngine`은 optional host-owned gateway profile에서 worker port publish를 제거하고, gateway만 loopback에
publish한 뒤 worker internal network에 attach한다. start 중 어느 단계가 실패해도 worker/gateway pair를 함께
제거하며, discovered gateway loopback port가 control 및 data-plane target이다. gateway image provenance,
its request/header policy 및 provider별 packet test가 완성되기 전에는 OCI isolation complete 또는 egress-deny
release claim을 하지 않는다.

### P5 production gateway profile (non-parity)

Protean `ContainerWorkerIsolation`은 worker port를 host loopback에 직접 publish하고 optional Docker network만
받는다. 그것은 Docker Desktop에서 outbound deny와 동시에 성립하지 않으므로, Protrus가 egress-deny profile을
제공하려면 다음의 **non-parity** topology를 채택해야 한다.

- untrusted worker는 internal network 하나에만 연결하고 published port를 갖지 않는다.
- host-owned gateway만 worker network와 host-facing network에 연결하며, gateway port만 `127.0.0.1`에 publish한다.
- gateway image는 host configuration의 digest-pinned, signed artifact여야 하며 worker artifact가 image, command,
  upstream address 또는 egress rule을 정할 수 없다.
- deployment owner는 worker가 healthy/verified 된 뒤 gateway target을 register하고, drain 때 gateway route를 먼저
  제거한 후 두 container를 함께 retire한다. revision mismatch/crash는 route registration을 만들지 않는다.

OCI runtime identity는 primary worker id와 associated host-owned runtime ids의 pair다. 현재 direct profile은
associated ids가 비어 있으며, `DockerCliEngine` gateway profile은 Docker cleanup에서 primary와 associated ids를 한
`rm -f` operation으로 retire한다. worker launch, gateway launch, internal-network attach 또는 loopback port discovery 중
어느 하나라도 실패하면 같은 pair cleanup을 수행한다. 이는 partial cleanup으로 stale gateway 또는 worker가 남는 것을
막는 lifecycle invariant다.

사용자 영향은 container worker의 runtime id가 single container id가 아니라 worker+gateway pair가 된다는 점이다.
기존 direct-loopback profile은 유지하며 egress-deny는 explicit provider profile opt-in으로만 도입한다. migration은
gateway artifact digest와 provider network identifiers를 host configuration에 추가하는 방식이며, 기존 module manifest나
public `/platform` surface에는 새 field/route를 추가하지 않는다. 현재 implementation verification은 (1) fixture의
packet-level deny와 gateway route success, (2) gateway/worker inspect에 secret·artifact-controlled argv가 없음을 확인,
(3) gateway와 worker 각각의 강제 종료가 pair crash로 감지되고 stored-reconcile trigger를 한 번만 호출함, (4)
drain/stop 및 gateway launch 실패 때 pair orphan이 남지 않음이다. host scheduler/registry는 이 trigger만 호출하며,
runtime을 직접 재생성하거나 stale revision을 proxy에 재등록하지 않는다.

Gateway image provenance는 Java parity가 없는 host-private **non-parity** contract다. host configuration의 gateway
image digest는 trusted signer가 서명한 `gateway-profile` artifact의 exact `gateway-image.digest` file과 일치해야 한다.
그 profile은 Docker image digest만 attest하며, worker artifact와 profile 어느 쪽도 gateway command 또는 worker network를
정할 수 없다; 둘은 host configuration에서 전달한다. migration은 gateway digest와 profile artifact digest를 함께 배포하는
것이며 module manifest·public API 변경은 없다. verification은 signer, profile bundle digest, manifest kind, exact image
digest file, pinned `sha256:` image를 모두 확인하는 것이다.
`docker_engine_with_verified_gateway`만이 host bootstrap에서 provenance result를 `DockerCliEngine.gateway`에 적용하는
helper이며, command와 worker network는 이 call의 host-owned input이다.

`HostBootstrapConfig` JSON file은 state/artifact/control absolute paths, worker image digest, gateway image/profile
digest, internal network, gateway command, trusted signer key를 담는 private deployment configuration이다. Java
property/config REST parity는 의도하지 않으며, migration은 host 운영자가 이 file을 배포·reload policy와 함께 관리하는
방식이다. invalid relative path, unpinned digest, invalid signer key는 process composition 전에 거부한다.
`DockerOciBootstrap::from_config`은 filesystem module/artifact stores, verified gateway Docker engine, signed launch
resolver를 이 config로 조립한다. `into_deployment`은 그 값을 one `DeploymentService`, shared OCI runtime factory,
route registry, worker proxy로 연결하며, activated pair는 `register_pair_watch`로 scheduler registry에 넣는다.
intentional drain은 service stop 전에 `mark_pair_retiring`을 호출한다. 이 조립은 public listener를 시작하지 않으며,
application binary가 scheduler와 listener lifecycle을 소유한다.

### Host bootstrap JSON example

[`../examples/protrus-host-bootstrap.json`](../examples/protrus-host-bootstrap.json)는 production host가 읽는
private bootstrap file의 complete example이다. Digest와 signer key는 모두 placeholder이므로 그대로 배포하면 안 된다.
모든 path는 absolute여야 하며 `state_root`는 signed artifact repository와 module store를, `artifact_root`는 verified
bundle의 digest-named materialization directory를 소유한다. `control_secret_file`은 host가 읽고 worker에는 read-only
mount로만 전달한다; JSON, Docker command, environment에는 secret 값이 들어가지 않는다.

`worker_image_digest`, `gateway_image_digest`, `gateway_profile_artifact_digest`는 모두 `sha256:` digest다.
gateway profile artifact는 trusted signer로 검증되고, 그 `gateway-image.digest` file이 configured gateway image와
정확히 일치해야 한다. `worker_network`, `worker_command`, `gateway_command`는 반드시 host가 결정한다. `allowed_capabilities`도 host
policy이며 signed module manifest가 이 set의 subset일 때만 launch된다.

자동 재시작은 설정 key `worker.container.auto-restart`(LIVE, default `false`, Java와 같음)다. 부트스트랩 `config`
map으로 초기화하고 `/platform/config`로 live 변경한다(설계 30). enabled인 경우에도
crash watcher는 persisted signed record reconciliation만 요청하며 container를 직접 재생성하지 않는다.
`pair_watch_interval_ms`는 0일 수 없고 default는 1000 ms다. 이 JSON은 Java config REST/property namespace의
parity surface가 아닌 host deployment input이라는 non-parity 결정이다.

Gateway HTTP policy는 worker proxy와 같은 bounded owned-body policy를 따른다. request/response header는 8 KiB까지,
body는 1 MiB까지 허용하며 `host`, `content-length`, hop-by-hop, `proxy-*`, `sec-*` header를 worker upstream으로
전달하지 않는다. gateway는 body를 buffering하고 자체 `Content-Length`를 넣어 chunked forwarding을 허용하지 않는다.
oversize request는 413, oversize upstream response와 upstream failure는 502다. 이는 P7 streaming ABI 전의 non-parity
제한이며 gateway image release test로 고정한다.

## 2. handshake

worker는 시작 때 한 번만 `Hello`를 보낸다. host가 기대한 protocol version과 artifact digest가 다르면
ready가 될 수 없다.

```text
Hello {
  protocol_version, worker_build_digest, runtime_id,
  supported_component_abi_versions, supported_capabilities,
  artifact_digest, resolved_dependency_digests, nonce
}
HostAccept { protocol_version, session_id, deadline_policy, capability_grants }
Ready { session_id, listening_endpoint, observed_bindings, health }
```

`runtime_id`는 opaque UUID이며 pid/container id와 구분한다. `observed_bindings`는 control plane이
push하려 했던 값이 아닌, worker가 실제로 load한 artifact·dependency digest다.

## 3. 명령

| 명령 | 의미 | 재시도 key |
| --- | --- | --- |
| `Prepare` | artifact 수신/검증/instance 준비, route 비노출 | deployment operation id |
| `Verify` | private probe 수행 | operation id + plan digest |
| `Activate` | public proxy가 연결 가능한 target 준비 | prepared target id |
| `Drain` | 새 request 거부, inflight 보고 | target id |
| `Stop` | target·worker 종료 또는 release | target id |
| `Status` | liveness, binding, inflight, generation | n/a |
| `Cancel` | invocation/stream cancellation | invocation id |

guest trap은 명령이 아니라 data plane으로 돌아온다: worker는 trap으로 끝난 요청의 500 응답에 private 헤더
`x-protrus-guest-trap`을 싣고, host proxy가 그 헤더를 떼어 debug surface의 `TrapStore`에 기록한다(설계 17 §5.1).

대화형 debug session은 lifecycle 명령과 섞지 않고 worker HTTP listener의 `POST /__admin/debug`로 따로 보낸다(설계 17
§5.4). mutation endpoint와 같은 HMAC 헤더·timestamp window·replay nonce cache로 검증한다. OCI는 mounted control secret을,
process mode는 host가 spawn마다 control socket 옆에 쓰는 owner-only `<socket>.debug-secret` 파일
(`PROTRUS_WORKER_CONTROL_SECRET_FILE`)을 쓴다. process mode의 lifecycle은 계속 Unix socket이고, HTTP mutation은 열지 않는다.

모든 mutation reply는 `(operation_id, outcome, observed_state, retryable)`를 포함한다. timeout 뒤
host가 재시도해도 worker가 같은 operation을 두 번 실행하지 않도록 최근 결과를 bounded journal에
보관한다.

## 3.1 packing (process worker)

Protean `WorkerProcessIsolation`처럼 process worker는 pool로 운영한다(`worker.modules-per-worker` 기본 128,
`worker.min-warm` 기본 0, 둘 다 FUTURE로 배치할 때마다 읽는다). host는 `PROTRUS_WORKER_POOL_SOCKET`만 주고 worker를 빈
채로 띄운다. worker는 그 socket에서 host의 연결 하나를 받아 `WorkerPoolCommand::Load { spec: WorkerModuleSpec }`마다
module을 하나 올리고 `WorkerPoolReply { error }`로 답한다. `WorkerModuleSpec`은 단일 module worker가 환경 변수로 받는 값과
같다(module id·revision, module 제어 socket, stream socket, artifact directory와 digest, ABI, capability, dependency
generation, DB scope와 자격증명 파일, shared-lib directory, debug secret 파일). 올라온 module은 지금과 똑같이 자기 제어
socket·handshake(서명된 deployment record와 대조)·loopback listener·stream session·DB pool을 가진다. 그래서 host는
module을 단일 module worker와 같은 명령으로 다루고, 바뀌는 것은 어느 프로세스에 올리느냐뿐이다. module 제어 session이
끝나면 그 module은 worker에서 내려간다(별도 Unload 명령이 없다). pool 채널이 닫히면 worker 프로세스가 끝난다.

- **배치(Protean `acquireWorker`)**: spawn 순서로 첫 worker 중 살아 있고, 용량이 남고, 같은 module id를 갖지 않은 것.
  새 revision은 옛 revision 옆에 놓이지 않는다(hot swap). auto-provisioning 중에는 scope가 경계라 같은 scope의 worker에만
  싣고, `worker.min-warm`은 0으로 본다. 맞는 것이 없으면 새 worker를 띄운다. warm worker를 미리 띄우지 않는다.
- **비우기(Protean `retireOrKeepWarm`)**: module을 내려 worker가 비면, 그 module이 다른 worker로 옮겨 간 hot swap이거나,
  그 worker를 띄운 prepare가 실패했거나, worker가 죽었거나, 빈 worker가 `worker.min-warm`보다 많으면 retire한다(그 동안
  `RETIRING`). 아니면 warm으로 남아 `/platform/runtimes`에 module 없이 보인다.
- **운명 공유**: 같은 worker의 module은 프로세스를 공유한다. worker가 죽으면 그 module이 모두 down이고, crash watch는
  module마다 따로 처리한다(`(runtime id, module)` 단위). `runtimeId`는 프로세스의 id라 같은 worker의 module이 같은 값을
  보고한다.
- **socket 이름**: pool socket은 제어 socket 디렉터리의 `w<번호>.sock`이다(Unix socket 경로 길이 제한).

container worker는 packing하지 않는다. pair마다 module 하나다(설계 30 D11 non-parity).

## 4. artifact 및 secret 전달

artifact는 host가 검증한 digest를 기준으로 전달한다. v1은 worker가 host-owned read-only artifact
directory를 읽도록 하며, remote/sidecar 배포는 chunked upload + digest 확인을 추가한다. worker가
임의 URL을 fetch하지 않는다.

control secret은 다음 중 하나로 전달한다.

- Unix socket peer credential + per-session nonce (동일 host)
- root/worker만 읽을 수 있는 credential file descriptor 또는 tmpfs 파일
- mTLS workload identity (원격/컨테이너)

argv, 환경 변수, container labels/inspect, public `/health` 응답에 secret을 넣지 않는다. CI는
실제 spawn command와 container inspect를 검사한다.

## 5. supervisor와 container profile

Supervisor는 exponential backoff와 crash-loop budget을 적용한다. deployment revision이 바뀌면
이전 worker가 복구 대상이 되지 않도록 revision fencing token을 준다. orphan cleanup은 runtime id,
parent instance id, control session expiry를 함께 확인한 뒤만 실행한다.

host가 정상 종료하면(SIGTERM·Ctrl-C로 HTTP 서버가 끝나거나 stdio가 닫히면) process worker topology는 crash watch를
먼저 멈추고 spawn한 worker를 모두 정리한다. Protean `WorkerProcessIsolation.shutdown`(`@PreDestroy`)과 같다. 각
worker에 SIGTERM을 보내고, `worker.shutdown-grace-ms`(그 시점의 값, 기본 5000) 안에 끝나지 않으면 SIGKILL한 뒤
반드시 reap한다. 0이면 바로 SIGKILL이다. worker는 병렬로 정리하고 control socket과 debug secret 파일도 지운다.
결과는 stderr `{"event":"protrus_worker_shutdown","workers":N,"grace_ms":G}`다. 자식 프로세스는 부모가 끝나도
죽지 않으므로 이 정리가 없으면 worker가 고아로 남는다. host가 비정상 종료(SIGKILL·crash)하면 이 경로를 타지
않는다(Java도 같다).

OCI host도 정상 종료하면 Protean `ContainerWorkerIsolation.shutdown`(`@PreDestroy`)처럼 소유한 pair를 모두 retire한다.
pair-watch scheduler를 먼저 멈추고, 등록된 pair를 모두 retiring으로 fence해 그 exit가 crash로 잡히지 않게 한 뒤,
worker와 gateway container를 drain 없이 `docker rm -f`한다(Java `retire`와 같다). 결과는 stderr
`{"event":"protrus_oci_shutdown","pairs":N,"failed":[{"runtime_id":…,"error":…}]}`다. detached container는 host가 끝나도
남으므로 이 정리가 없으면 다음 기동이 남은 container를 상대해야 한다(그 경우의 안전망은 위의 spawn 전 same-name 제거다).
scope 자격증명 사본은 revision을 넘어 재사용하므로 지우지 않는다. 검증은 container 시나리오 `Shutdown` 단계(Docker):
graceful stop 뒤 module container가 없고, 재기동이 stored module을 새 container로 다시 서비스한다.

container profile의 최소값은 non-root user, read-only rootfs, 명시된 writable tmpfs, dropped Linux
capabilities, resource limit, seccomp, private control network다. 네트워크 egress 차단은 profile 이름만으로
성립하지 않는다. 공개 proxy 요청은 허용하면서 외부 internet 연결을 막는 네트워크 구현을 P5 PoC에서
실제 packet-level로 증명해야 한다.

## 6. worker acceptance tests

1. protocol/ABI/digest mismatch는 Ready 전에 실패하고 route가 노출되지 않는다.
2. 동일 operation id의 retry가 한 번의 prepare/activate 결과만 만든다.
3. worker crash, host crash, stale worker의 세 경우에서 fenced revision만 reconcile된다.
4. command line, process environment, Docker inspect에 control secret이 없다.
5. drain/stop escalation이 hung module을 정리하고 proxy가 새 target을 계속 제공한다.
6. private bridge call은 bounded frame과 operation correlation을 검증하고, exact service/version
   registry routing·`not_found`·stable failure envelope를 유지한다.
