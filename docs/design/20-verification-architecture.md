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
