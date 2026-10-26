# 11 — Crate 구조와 구현 순서

## 1. workspace

```text
crates/
  protrus-core/             # IDs, records, state machine, errors, traits
  protrus-artifact/         # manifest, canonical framing, digest, signature
  protrus-store-fs/         # write-ahead filesystem store + crash hooks
  protrus-router/           # immutable table, target lifecycle, proxy adapter
  protrus-gate/             # policy/test/approval orchestration
  protrus-runtime-api/      # RuntimeBackend, status, capability model
  protrus-runtime-wasm/     # Wasmtime component backend
  protrus-runtime-worker/   # worker protocol, supervisor, Unix socket
  protrus-runtime-oci/      # OCI/container adapter
  protrus-web/              # Axum REST adapters
  protrus-mcp/              # rmcp adapter
  protrus-store-sqlx/       # optional SQLx implementations
  protrus-observe/          # tracing/OTel adapters
  protrus-sdk/              # WIT + artifact author tooling
  protrus-testkit/          # fixtures, backend conformance suite
```

dependency direction은 outer adapter가 inner domain에 의존하는 단방향이다. `core`는 runtime/web/store
구현 crate를 모른다. `testkit`만 여러 crate를 의존할 수 있다.

## 2. public trait 최소화

`ModuleStore`, `RuntimeBackend`, `Authorizer`, `ArtifactPolicy`, `Clock`, `AuditSink`, `TraceSink`만 P0의
공개 extension seam이다. 모든 struct를 public으로 만들어 Spring bean registration의 유연성을 흉내 내지
않는다. 확장점은 capability 축이 실제로 독립 변동할 때만 공개한다.

SPI는 semver 비용을 가진다. 각 trait에는 object safety, async runtime assumption, cancellation ownership,
thread safety, error code stability, versioning policy를 문서화한다. third-party backend가 core invariant를
깰 수 있으므로 conformance suite를 통과해야 `RuntimeBackend`로 등록된다.

## 3. 구현 순서

### M0 — model and artifact

`protrus-core`, `protrus-artifact`, `protrus-store-fs`를 구현한다. Rust stable MSRV, license policy,
feature policy를 `Cargo.toml`에 고정한다. canonical vector와 crash-injection test를 먼저 만든다.

### M1 — fixture backend vertical slice

`protrus-router`, `protrus-gate`, in-memory fixture backend를 구현한다. install/update/approval/rollback/
uninstall/reconcile이 executable spec가 되게 한다. 실제 HTTP/WASM는 이 단계의 전제가 아니다.

### M2 — WASM proof

WIT package, guest fixture, Wasmtime backend, fuel/deadline/memory/pool/drain PoC를 만든다. 이 결과가
in-process backend의 유지/수정/중단 결정을 내리는 hard gate다.

### M3 — web and persistence

Axum REST adapter와 filesystem store recovery를 합친다. MCP는 아직 넣지 않는다. operation/status/audit
model을 먼저 외부화한다.

### M4 — worker then OCI

local Unix socket worker protocol과 supervisor를 먼저, 이후 OCI adapter를 구현한다. OCI는 worker protocol
재사용을 증명해야 하며, 별도 lifecycle implementation을 만들지 않는다.

### M5 — policy surfaces

MCP, SQLx store/DB capability, OTel exporter, debug surface를 feature-gated로 추가한다. 각각 transport/
backend conformance suite에 편입한다.

## 4. definition of done

각 milestone은 code complete가 아니라 다음을 충족해야 한다: public contract 문서, negative test, failure
cleanup test, observability field, dependency/license/SBOM 검사, example consumer, upgrade/rollback note.
이 문서의 `P*` 단계와 `M*` milestone은 1:1이 아니며 M2가 P2의 핵심 위험을 먼저 닫도록 의도했다.
