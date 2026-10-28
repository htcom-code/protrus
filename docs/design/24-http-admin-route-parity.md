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

## Module status non-parity

Rust has no Java controller FQCN, Spring shared-bean wiring, or Java RPC bridge. `ModuleStatus`
therefore sets `controllerFqcn=null`, `needsSharedBeans=false`, `bridgedInterfaces=[]`, and
`mode="rust"`. Every Protrus artifact is signature-gated, so `trustTier="TRUSTED"`. Its `version`
is the durable numeric revision rather than Java's author-supplied version string; Rust-specific
`observedState`, `artifactDigest`, `dependencyGenerations`, and `stickyReason` are additive fields.
