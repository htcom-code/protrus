# 24 — HTTP Admin Route Parity

## Status

The control plane uses the Protean administrative namespace: `/platform`. A route is not
published merely because a Rust domain method has a similarly named operation. Its path,
parameters, actor/audit semantics, input contract, and response must be evidenced by the
Protean controller before exposure.

This corrects an early Protrus web scaffold that exposed provisional `/v1/*` paths. Those paths
are removed and must not be treated as an API version or a compatibility alias.

## Source evidence

`protean/src/main/java/org/htcom/protean/web/ModuleAdminController.java` defines these module
administration routes:

| Java route | Protrus status | Requirement before exposure |
| --- | --- | --- |
| `GET /platform/modules` | exposed | Java class/controller metadata is non-parity; Rust status includes artifact/binding fields |
| `GET /platform/modules/{id}` | exposed | returns the same Rust `ModuleStatus` projection as the collection |
| `POST /platform/modules` | exposed | canonical signed-artifact input replaces Java `ModuleDescriptor`; returns 201 + `Location` and the Rust `ModuleStatus` projection |
| `POST /platform/modules/from-manifest` | exposed | YAML representation of Rust's complete signed deployment envelope; does not accept Java source/controller manifests or sign server-side |
| `PUT /platform/modules/{id}` | exposed | complete newly signed artifact replacement; path/body IDs must match and an existing module is required. Authorized as `Update` |
| `PATCH /platform/modules/{id}` | exposed | base digest + file delta + an exactly matching newly signed complete candidate; server never signs a patch. Authorized as `Update`, like `PUT` |
| `POST /platform/modules/{id}/reload-resources` | exposed | `resources/`-only delta plus matching signed candidate; activates a new revision rather than Java's in-place reload. Authorized as `Update`, like `PUT` |
| `GET /platform/modules/{id}/versions` | exposed | Rust uses durable numeric revisions rather than Java author versions |
| `GET /platform/modules/{id}/routes` | exposed | route-registry projection; component dispatch lifecycle is available through the opt-in host composition |
| `POST /platform/modules/{id}/rollback?version=` | exposed | Rust `version` is the durable numeric revision, not Java's author version string |
| `POST /platform/modules/{id}/approve?approver=` | exposed | supplied actor is recorded in durable audit; authentication integration remains a host concern |
| `POST /platform/modules/{id}/reject?approver=` | exposed | supplied actor is recorded in durable audit; authentication integration remains a host concern |
| `DELETE /platform/modules/{id}` | exposed | standard lifecycle error-to-Problem mapping |

`ScopeAdminController` routes (`GET/POST /platform/scopes`, `GET /platform/scopes/{name}`,
`POST /platform/scopes/{name}/{close,open,detach,destroy}`) are exposed by `with_scopes` when the
host provisions DB scopes. Their statuses, bodies, and non-parity are in design 29 §Scope admin surface.

`RuntimeAdminController`'s `GET /platform/runtimes` is exposed on every topology (§Runtime admin surface).

`McpProtectedResourceMetadataController`'s `GET /.well-known/oauth-protected-resource` is exposed on every topology
when `mcp.authorization.resource` is set (design 17 §4.6).

`SharedLibAdminController` routes (`GET/POST /platform/shared-libs`, `GET/DELETE /platform/shared-libs/{name}`)
are exposed by `with_shared_libs` on every topology. Their statuses, bodies, and non-parity are in design 17
§4.4.

`GET /platform/traces`, `GET /platform/traces/metrics`, and `GET /platform/traces/stream` belong
to `TraceAdminController`, not to the deployment audit store. The stream uses one host ticker,
bounded fan-out, and the `ready → trace → metrics → modules → summary` initial-event order,
read per connection. Every host topology mounts all three (design 25 §5). The 1-second ticker is
fixed as Java's `TICK_MS` is, with a 250 ms floor for embedders (reported as `ready.tickMs`).
`trace.enabled`, `trace.capacity`, `trace.summary-window-ms` and `trace.metrics.*` are live config keys
(design 30): `ready` and the summary read them per connection and per tick. A broadcast receiver that
falls behind skips the events it missed and keeps the connection; the Java three-tick slow consumer
threshold is not yet preserved.

## Rules

1. Do not add `/v1` aliases.
2. Do not accept or ignore an `approver` query field until the authenticated actor is included in
   the audit event.
3. Do not expose rollback from a caller-supplied deployment request: the Java contract chooses a
   stored historical version.
4. Every newly exposed route gets an HTTP contract test with its exact method, path, query, and
   response/error mapping.

## Module error bodies

Source: `web/ProteanAdminErrorAdvice.java`, `error/ProblemDetail.java`, `error/ErrorCode.java`,
`ModuleAdminController.java`, `ModulePlatform.java`; tests `ModuleAdminControllerTest` (422 gate),
`VersionRollbackTest` (409), `ModuleManifestTest` (400).

Every `/platform/modules` error is an RFC 9457 `application/problem+json` body with Java's members:
`type` (`urn:protean:error:<code-kebab>`), `title` (the `ErrorCode` title), `status`, `detail`, `code`,
and the code's extension members. The status comes from the code, as `ProteanAdminErrorAdvice` does.

요청이 `with_correlation_id` 안에서 처리되면 problem에 그 요청의 `traceId`도 붙는다(Java MDC `traceId`, 설계 25 §5).

| Failure | Java | Rust |
| --- | --- | --- |
| Unknown module on `GET /{id}`, `PUT`, `PATCH`, `reload-resources`, `versions`, `routes`, `DELETE` | 404 `MODULE_NOT_FOUND`, detail `module not found: <id>`, `moduleId` extension | same |
| Invalid input (path/body id mismatch, bad deploy envelope or manifest, bad patch, blank approver) | 400 `INVALID_ARGUMENT` (`IllegalArgumentException` or explicit throw) | same |
| A gate rejects the candidate | 422 `GATE_FAILED` with the `gate` extension | same, from `ControlError::Problem` |
| A domain failure without a stable code (no pending module to approve, unknown rollback target, superseded deploy) | 409 `STATE_CONFLICT` (`IllegalStateException`) | same |
| A store read fails | Spring's default 500 | 500 `INTERNAL_ERROR` problem |

Previously Rust answered these with `{code, message}` bodies and its own lowercase codes (`module_not_found`,
`deploy_rejected`, `status_unavailable`, ...). Clients that read `code` or `message` move to `code` with Java's
names and to `detail`. Statuses are unchanged except two: `DELETE` of an unknown module was 409 and is now 404,
as in Java; an authorization denial was 409 and is now 403.

Non-parity:

| Java | Rust | User impact | Verification |
| --- | --- | --- | --- |
| REST module changes are not authorized by the controller | Denial is a 403 `FORBIDDEN` problem, as for config, scopes, and shared libs (design 17 §4.4, 29) | Same shape as the other authorized REST routes | `rest_module_errors_are_java_problems` |
| An id is looked up as given | A malformed id is a 400 `INVALID_ARGUMENT` before any lookup | A malformed id is a 400, not a 404 | same |
| The descriptor `id` in a deploy body is stored as given | 배포 envelope 의 `record.module_id` 와 서명 manifest 의 `id` 는 `ModuleId::parse` 를 거쳐서만 역직렬화된다. 거부된 JSON 본문(`POST`/`PUT`)과 manifest YAML 은 400 `INVALID_ARGUMENT` 이고, content type 오류는 axum 의 거부 그대로다 | id 는 저장소 디렉터리와 worker/OCI 제어 소켓 경로의 한 세그먼트라 `../` 같은 값이 경로를 벗어나지 못한다. 예전에는 JSON 본문 거부가 axum 의 422 평문이었다 | `deploy_rejects_a_body_module_id_that_is_not_a_path_segment`, `module_id_deserializes_only_through_parse` |
| A missing manifest field adds `missingFields` | Not added: the Rust manifest is a signed envelope that serde rejects as a whole | `detail` names the field | — |

## Module status non-parity

Rust has no Java controller FQCN, so `ModuleStatus` sets `controllerFqcn=null`. Java's shared beans are host bridge
services (design 30 D12): `bridgedInterfaces` lists the `service@version` entries the signed manifest's
`bridged_services` declares, and `needsSharedBeans` is true when there is any.
`mode` is the isolation mode the module runs under (`in-process`, `worker`, `container`; design 30 D10). A worker
host runs a module whose manifest names `in-process` on `main` and the rest in workers, so one host reports both.
`list_modules`' `mode` filter and `/platform/runtimes` use it. Earlier builds reported the constant
`"rust"`, which matched none of Java's mode names. Every Protrus artifact is signature-gated, so `trustTier="TRUSTED"`. Its `version`
is the durable numeric revision rather than Java's author-supplied version string; Rust-specific
`observedState`, `artifactDigest`, `dependencyGenerations`, and `stickyReason` are additive fields.

Java's generation and sharing fields are reported with Java's names and types (user decision 2026-11-05:
same as Java). `boundGeneration` is the shared-lib store generation the serving revision was activated
against, as `RuntimeCompiler.boundGeneration` records the parent-tier generation a module compiled
against: `0` before any lib is published (Java gen0), unchanged by a rebind that went sticky (Plan B),
re-learned by reconcile after a restart (the store republishes as generation 1, Java `load`), and `null`
when the module is not serving or the host links no shared libs. `scope` echoes the record's scope.
LIBRARY modules (design 01 §6) fill Java's fields from the record: `kind` is `LIBRARY` when the record
publishes a library generation, `exports` is that library's signed `exports` (WIT interface names),
`libraryGeneration` is the revision that published it, and a consumer's `uses` and
`boundLibraryGenerations` list each bound library and its generation number. Other modules keep
`NORMAL` with empty lists and `null`.

## Runtime admin surface

### Source evidence

`web/RuntimeAdminController` maps `GET /platform/runtimes` to `ModulePlatform.runtimes()`, a read-only list of
`isolation/RuntimeInfo` `{runtimeId, mode, scope, state, sinceEpochMs, moduleIds}` (`state` is `LIVE` or `RETIRING`;
`scope` is null without auto-provision). Each `IsolationStrategy.runtimes()` reports its runtimes with empty
membership: `InProcessIsolation` always reports `main`, and the worker and container strategies report every pooled
worker, warm and retiring ones included. The platform then fills `moduleIds` by grouping the store's active modules on
`runtimeId(moduleId)`, so the list cannot disagree with module status. `ListRuntimesTool` filters by exact `mode` and
`scope`, sorts by mode then id, and wraps the list as `{runtimes}`. Tests: `WorkerPoolTest.runtimes_report_a_worker_that_hosts_no_modules`.

### Adopted parity

- `RuntimeBackend::runtimes()` is `IsolationStrategy.runtimes()`. The worker-process factory and the OCI factory
  record each runtime when it is prepared (start time, the record's scope) and report it `RETIRING` while
  `drain_and_stop` runs, then drop it. `DeploymentService::runtimes()` adds `main` (`in-process`, the service's start
  time) and fills `moduleIds` from the active modules whose status `runtimeId` it is.
- `RuntimeBackend::isolation_mode()` names the topology's mode (`in-process`, `worker`, `container`). Module status
  reports `DeploymentService::isolation_mode_of`: the mode the module was routed to (design 30 D10), which on a
  single-mode host is the topology's.
- REST returns the list in platform order; reads are not authorized, as for the other `GET /platform/*` routes.
- The OCI control plane now forwards `runtimeId` from the deployment service. It previously dropped it, so OCI module
  status reported no `runtimeId`.

### Non-parity

| Java | Rust | User impact | Verification |
| --- | --- | --- | --- |
| A worker pool packs a scope's modules into shared workers, so a LIVE worker can host nothing (warm) | One runtime per module revision; there is no pool, so a LIVE runtime always hosts its module. Runtimes hosting nothing are `main` on worker and OCI hosts and `RETIRING` runtimes | "Hosting no modules" means a draining runtime or the host process, never a warm worker | `runtimes_report_main_and_backend_runtimes_with_membership_by_runtime_id` |
| `main` hosts in-process modules | `main` is listed on every topology; on worker and OCI hosts it runs no modules | Same list shape on every host | worker integration (`signed_worker_deployment_composes_ready_endpoint_into_host_route_and_drains`) |
| `worker:<uuid>` | The worker's handshake id, `worker-<pid>-<nonce>`; containers are `container:<name>` as in Java | `runtimeId` stays opaque and joins to module status | same |
| `scope` is null without auto-provision | `scope` is the module record's scope | A scoped module on a host without provisioning shows its scope | — |
| A runtime list cannot fail | A store read failure is a 500 `INTERNAL_ERROR` problem, as `GET /platform/modules` | — | — |

