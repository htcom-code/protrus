# 15 — Consumer Example 계약

## 1. 예제의 지위

Quickstart와 OAuth MCP 예제는 단순 샘플 코드가 아니다. 각각 Protrus를 host application에 embed하는
기본 경로와, platform이 인증을 소유하지 않고 host의 OAuth principal/정책에 위임하는 경로를 고정한다.
따라서 Protrus SDK와 example workspace는 이 두 contract를 executable integration test로 제공해야 한다.

## 2. Quickstart 분석

Protean Quickstart는 하나의 host application이 profile/property 조합으로 다음을 보이는 구조다.

| scenario | host가 구성하는 것 | module 동작 | Protrus 대응 |
| --- | --- | --- | --- |
| 기본 in-process | web + JDBC/H2 + platform | item insert/count route | WASM module + host DB capability |
| worker demo | worker mode + reverse proxy | compute square route | native worker + public proxy |
| MCP | MCP adapter만 활성 | agent deploy module | MCP control adapter, auto deploy 없음 |
| MCP + approval | approval required | pending → approve/reject | same command/state model |
| container | OCI profile + host artifact mount | self-contained module | OCI worker backend + profile |
| MCP + worker debug | MCP + isolated execution | interactive debug | Rust diagnostic surface; Java JDI parity 아님 |

### 설계 요구

1. Host application은 `ProtrusBuilder` 또는 framework adapter로 platform을 구성한다. default core는 HTTP,
   DB, WASM, MCP를 모두 강제 연결하지 않는다.
2. in-process DB example은 module이 DB URL/driver를 가지지 않고 host-granted `db.query` capability를
   사용함을 보여야 한다.
3. worker/container에서도 public route가 같고 backend만 달라야 한다. host proxy는 route ownership과
   correlation id를 보존한다.
4. profile 대신 typed configuration overlay를 사용한다. `worker` 같은 internal runtime role과 consumer
   scenario 이름이 충돌하지 않도록 `RuntimeMode`와 host feature toggle namespace를 분리한다.
5. container example은 self-contained artifact와 host capability 의존 artifact의 차이를 명시한다.
   capability bridge가 구현되기 전에는 unsupported 조합을 prepare 단계에서 거부한다.

### Protrus example workspace

```text
examples/
  quickstart-host/          # Axum host + SQLite/H2-equivalent local DB adapter
  artifacts/hello/          # minimal component
  artifacts/items/          # db.query capability
  artifacts/compute/        # worker/container self-contained
  scenarios/                # in-process, worker, container, mcp, approval fixtures
```

각 scenario는 command line 하나와 probe 하나를 문서화하고 CI가 실행한다. 단순 "build succeeds"가 아니라
deploy → route → status → uninstall/reconcile을 증명한다.

## 3. OAuth MCP example 분석

Protean OAuth 예제에서 플랫폼은 OAuth authorization server/resource server가 아니다. host application이
JWT를 검증해 `Principal`을 만들고, platform은 `ModuleActionAuthorizer` SPI에 그 principal과 action을
전달한다. 예제의 권한 규칙은 `mcp.read`는 query만, `mcp.write`는 deploy/update/delete/approve/debug 등을
허용한다.

native OAuth profile은 unauthenticated MCP 요청의 `WWW-Authenticate`에 RFC 9728 protected-resource
metadata URL을 넣고, `/ .well-known/oauth-protected-resource`의 metadata에서 resource, authorization server,
supported scopes를 제공한다. signing key persistence는 예제의 token continuity를 위한 host 책임이다.

### Protrus 설계 요구

| concern | Protrus contract |
| --- | --- |
| authentication | platform core는 provider를 구현하지 않는다; Axum/host middleware가 `Actor`를 생성 |
| authorization | `Authorizer::authorize(actor, Action, target)` trait가 read/deploy/update/delete/approve/debug/custom을 판정 |
| OAuth discovery | optional `protrus-mcp-oauth-metadata` adapter가 RFC 9728 metadata를 expose; token validation과 AS는 host 책임 |
| scope policy | host example은 `mcp.read`/`mcp.write`를 action set으로 매핑하고 deny-by-default를 보임 |
| 401 challenge | bearer auth adapter가 metadata pointer를 포함할 수 있으나 secret/token details를 error body에 넣지 않음 |
| stateful login | session/Redis/authorization-code/PKCE는 consumer example dependency이지 Protrus core dependency가 아님 |

### Protrus OAuth example workspace

```text
examples/
  oauth-mcp-host/
    auth middleware adapter
    local test issuer/JWKS fixture
    protected-resource metadata adapter
    scope authorizer
    MCP HTTP integration tests
```

필수 test는 no token=401 + metadata challenge, read token으로 query 가능/mutation 불가, write token으로
mutation 가능, metadata discovery, key rotation/restart 뒤의 expected token/JWKS behavior다. production OAuth
server와 Redis는 integration profile로 분리하고 base test는 ephemeral issuer로 재현 가능해야 한다.

## 4. Source-test 대조 결과

### Quickstart evidence

- `DataAccessDeployer`는 default host에서 install을 호출하고, reconcile로 복구된 module id를
  idempotent하게 처리한다. Protrus startup deploy는 durable desired-state reconcile과 충돌하지 않아야 한다.
- data-access artifact는 host `JdbcTemplate`을 받아 H2 table을 만들고 insert/count한다. Protrus에서는
  이를 host-granted `db.query` capability로 바꾸며 artifact에는 DB credential이나 DSN을 넣지 않는다.
- compute artifact는 shared host dependency가 없어 worker/container에 배치 가능하고, 동일 public route가
  main proxy를 통해 유지된다.
- `worker`는 consumer scenario가 아니라 spawned JVM 내부 role이다. Protrus는 이 role을 environment/profile
  이름으로 표현하지 않고 worker handshake role로만 표현한다.
- `SharedGreeting`은 host method가 worker가 아닌 main process에서 실행됨을 PID로 증명한다. Protrus bridge
  example은 `runtime_id`와 host-generated marker로 같은 경계를 증명한다.
- container profile은 read-only rootfs, tmpfs, cap drop, no-new-privileges, memory/pid limits를 기본으로 하며
  host bean 의존 module을 지원하지 않는다. Protrus도 unsupported capability를 prepare 전에 거부한다.

### OAuth MCP evidence

- authorizer action boundary는 `READ` 대 `DEPLOY/UPDATE/DELETE/APPROVE/DEBUG/CUSTOM`이다. Protrus도 이
  보수적 write partition을 유지한다.
- integration test는 authorization-code + PKCE로 실제 user token을 발급하고, write admin은 deploy를 통과,
  read viewer는 deploy 거부·list 허용을 검증한다. Protrus example도 static claim fixture만으로 끝내지 않는다.
- token-less MCP는 401 + `WWW-Authenticate`를 내고 protected-resource metadata는 public이다.
- native OAuth profile은 `resource_metadata` challenge, OIDC discovery, file-backed signing key와 JWT `kid`
  continuity를 검증한다. Protrus는 issuer가 아니지만 metadata adapter와 issuer/JWKS restart semantics를
  example integration contract로 유지한다.

## 5. 설계 반영과 상태

GAP-07과 GAP-08은 source/config/test 대조까지 마쳤다. `08`의 `Action`은 `read` 및
`deploy/update/delete/approve/debug/custom` partition을 따르고, `07` bridge ABI는 host execution과
runtime identity 관측을 제공한다. `05`의 OCI backend는 unsupported capability를 prepare-time에 거부한다.
`11` example workspace에는 OAuth PKCE/metadata integration profile을 포함한다.

`14`의 GAP-07/08은 **닫음**이다.
