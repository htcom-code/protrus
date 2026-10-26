# 10 — 보안 경계와 검증 전략

## 1. 위협 모델

기본 전제는 artifact 작성자가 신뢰된 개발자라는 것이다. Protrus는 악성 Rust/WASM가 모든 side channel을
탈출하지 못한다는 완전 sandbox를 v1에서 보장하지 않는다. 대신 무결성, 정책 gate, capability 최소화,
control plane 인증, 실행 경계, secret 비노출을 보장 대상으로 한다.

| 위협 | 방어 | 비보장/추가 조건 |
| --- | --- | --- |
| artifact tamper | canonical digest + Ed25519 trust policy | trusted signer의 악성 코드 |
| gate bypass | single DeploymentService + audit + adapter tests | host가 직접 backend를 노출하면 안 됨 |
| control-plane RCE | MCP default off, authz, mutation allow-list | unauthenticated dev override의 운영 사용 |
| worker impersonation | private channel/mTLS/nonce/fencing | host OS가 완전히 침해된 경우 |
| secret disclosure | FD/file/mTLS identity, redaction tests | core dump/privileged host forensic policy |
| stale runtime | fencing token, orphan reaper, observed binding | distributed consensus across multiple hosts (v1 비목표) |
| egress abuse | capability default deny + container network profile | custom firewall PoC 전의 강한 network isolation claim |

## 2. security defaults

- MCP, outbound HTTP, DB auto-provision, debug execution, container backend는 default off다.
- signature 및 approval은 configurable이지만 production profile은 policy가 둘 다 required로 강제할 수 있다.
- admin route는 application route와 별도 auth middleware/namespace를 가진다.
- artifact max bytes, file count, decompression ratio, source/resource path length, request body, response body,
  trace attribute, worker message size에 hard limit을 둔다.
- error/trace/log redactor는 token/password/authorization/cookie/private-key/credential reference pattern과
  explicit secret type을 모두 처리한다. heuristic redaction만 의존하지 않는다.

## 3. gate pipeline

```text
parse+canonicalize → signature/trust → artifact test → static policy
  → optional human approval → backend prepare → private live verification → atomic route commit
```

static policy는 WASM import/capability/world version, forbidden component features, manifest limits,
dependency allow-list를 검사한다. runtime policy는 backend capability, host authorization, resource quota를
검사한다. 둘 중 하나가 다른 하나를 대체하지 않는다.

live verification은 public route pointer 교체 전 private target endpoint로 수행한다. verification request는
production actor credential을 재사용하지 않고 restricted verifier identity를 쓴다.

## 4. CI 계층

| 계층 | 매 PR | nightly/release | 목적 |
| --- | --- | --- | --- |
| unit/property | yes | yes | canonicalization, state machine, path, schema, idempotency |
| integration | yes | yes | FS store crash injection, route swap, gate pipeline, ABI fixture |
| process | yes (지원 OS) | yes | worker secret, restart, orphan, drain |
| container | capability runner | required | OCI hardening, auto-provision, proxy, inspect |
| six-cell PoC | report artifact | required | backend × auto-provision behavioral proof |
| dependency/license/SBOM | yes | release | supply-chain review |

skip은 unsupported platform의 정보일 뿐 성공이 아니다. release gate는 required matrix가 실제로 실행된
runner evidence와 tool version/digest를 artifact로 남긴다.

## 5. six-cell PoC matrix

| backend | provisioning off | provisioning on |
| --- | --- | --- |
| WASM in-process | required | required after DB capability |
| worker process | required | required |
| OCI container | required | required |

각 cell은 route success, generation rebind/sticky fallback, observed status 정확성, argv/env/inspect secret
absence, restart/reconcile/scope reuse, existing scenario regression을 검증한다. 성능 benchmark는 유용하지만
이 acceptance gate의 대체 증거가 아니다.

## 6. release blocking criteria

다음 중 하나면 출시를 막는다: canonical artifact mismatch, gate bypass, route atomicity violation, leaked
target/worker/generation, secret exposure, required backend matrix skip, unsupported protocol version의 조용한
downgrade, observed/desired state 불일치의 은폐. 각 fail은 stable code와 최소 재현 fixture를 만든다.
