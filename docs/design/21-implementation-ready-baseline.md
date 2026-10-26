# 21 — 구현 직전 v1 Baseline

## 1. 이 문서의 효력

이 문서는 P0~P1 구현을 시작할 때 해석 여지를 없애는 고정 결정이다. 여기 없는 기능은 구현하지 않는다.
P2 이후의 runtime-dependent 항목은 아래 PoC gate가 통과하기 전까지 public API로 확정하지 않는다.

## 2. 고정 결정

| 영역 | v1 결정 |
| --- | --- |
| language/toolchain | Rust stable, workspace Cargo.lock committed; MSRV는 첫 `Cargo.toml`에서 고정 |
| core dependency | `protrus-core`는 HTTP, DB, WASM, MCP runtime type을 public API에 노출하지 않음 |
| artifact | canonical JSON manifest + framed SHA-256 + detached Ed25519 signature |
| durable default | filesystem store, per-module lock, temp+fsync+atomic rename, append-only revision/audit |
| module execution | in-process=WASM component; worker/container=native worker protocol |
| route update | immutable route table + atomic pointer swap + old target drain |
| control plane | `/platform` REST; MCP default off; one `ControlPlane` domain API |
| config | typed key registry with LIVE/FUTURE/RESTART tiers and atomic batch validation |
| observability | correlation trace + bounded TraceStore + Console-compatible SSE |
| authorization | host creates Actor; core Authorizer is deny-by-policy extension seam; OAuth is adapter/example |
| dependency sharing | WIT package/component digest generation; no dynamic Rust type sharing |
| updates | full artifact canonical; patch is local overlay that creates a full candidate |
| validation | testkit conformance + required PoC/scenario artifact before release |

## 3. P0 crate/API starting point

P0 creates only these crates and types.

```text
protrus-core:     ModuleId, Revision, DesiredState, ObservedState, DomainError,
                  ModuleRecord, DeploymentService trait-facing model
protrus-artifact: ManifestV1, ArtifactBundle, Canonicalizer, Digest, SignatureVerifier
protrus-store-fs: FsModuleStore implements ModuleStore
protrus-testkit:  fake clock/store/backend, golden artifact vectors, crash hooks
```

P0 must not add Axum, Wasmtime, SQLx, rmcp, OCI, or worker process dependencies. Its executable proof is: create
artifact → canonicalize/sign → durable save/history → injected crash point → restart read of either old or new complete
revision, never partial state.

## 4. P1 fixed vertical slice

P1 adds `protrus-router`, `protrus-gate`, and fixture `RuntimeBackend`. It implements deploy/update/approve/reject/
rollback/uninstall/reconcile, gate ordering, patch overlay, route conflict, operation/audit records. Fixture backend
must model prepare/activate/drain/stop so lifecycle semantics are tested without a WASM engine.

Exit proof: candidate failure preserves old route; pending is never served; same command idempotency key never produces
two active revisions; reconcile activates only desired active records.

## 5. hard PoC gates, not implementation ambiguity

| gate | decision after proof | blocks |
| --- | --- | --- |
| P2 Wasmtime lifecycle | pool sizing/cancellation/fuel/memory defaults | public in-process runtime implementation |
| P4 local worker protocol | framed Unix socket vs Tonic selection | remote worker API commitment |
| P5 OCI network | public proxy + egress-deny profile proof | security claim of internet isolation |
| P7 DB/stream ABI | WIT resource/transaction/cursor schemas | DB capability public stabilization |
| P8 diagnostics | source-map/trap/worker tool schemas | MCP debug tool exposure |
| MCP compatibility | concrete rmcp version + supported protocol list | MCP feature stabilization |

Until a gate passes, its crate may contain private experiment code only and cannot be used by the example/release API.

## 6. Definition of implementation-ready

P0/P1 are implementation-ready now because their model, ownership, error, durability, tests, and non-goals are fixed.
P2+ are implementation-ready only at the boundary/fixture level; the explicit PoC gates are intentional evidence gaps,
not missing design. An implementation PR must cite its baseline section and required testkit family from `19`/`20`.
