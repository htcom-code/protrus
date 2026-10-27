# P6 / P7 source contract audit and Rust decisions

This note records the source comparison required before changing REST, MCP, or WIT contracts. It narrows the Rust
implementation target and makes the intentional Java differences visible to consumers.

## P6 — REST/MCP command and authorization equivalence

### Protean source evidence

- `ModuleAdminController` maps module lifecycle operations below `/platform/modules`; it delegates to `ModulePlatform`.
  Its class documentation leaves authentication/authorization to the consuming application and assumes trusted
  developers by default.
- `McpHttpController` maps Streamable HTTP to `/platform/mcp`: POST dispatches JSON-RPC, GET opens the session event
  stream, and DELETE terminates a session. `McpStdioServer` is the other transport adapter for the same dispatcher.
- `McpDispatcher.callTool` resolves the registered tool, applies strict input schema validation when enabled, asks
  `ModuleActionAuthorizer` for the action decision, invokes the tool, and returns structured tool errors. The default
  authorizer is permissive. `McpAuthorizationMetadataTest` verifies OAuth protected-resource metadata discovery, not
  authentication or token validation.
- `McpWriteToolsTest` covers deploy → serve → uninstall and gate-error mapping. `McpDispatcherTest`,
  `McpHttpControllerTest`, `McpStdioServerTest`, and authorization tests cover dispatcher, transport, and action policy.
- `java_mcp/SCENARIO-configuration.md` and the `java_mcp/examples` fixtures consume names such as
  `protean.deploy_module` and `protean.uninstall_module`, with Java source/manifest payloads. `protean-console` uses
  `/platform` REST and has no MCP command client fixture.

### Rust decision

Rust MCP tools will be adapters over the same typed control commands used by REST. Their request fields and output
projection will follow the Rust `/platform` request/response contracts, including signed artifact deployment input;
they will not accept Java `files[]`, Java source, or server-side signing. A single host-provided authorizer will receive
the same action and authenticated principal for both adapters. MCP remains disabled by default. `approver` remains an
audited command field and is not treated as proof of identity.

This deliberately differs from Protean's transport-specific tool schema and its split REST/MCP authorization hooks.
Migration: MCP clients must submit the same signed deployment envelope as REST and hosts must wire the common
authorizer/principal adapter before exposing either write surface. Verification: table-driven command tests must run
each operation through REST and MCP and compare domain effects, stable errors, and authorizer calls; a denial must
produce no lifecycle side effect.

### Host-binary identity / stdio non-parity

Protean leaves REST authentication to the embedding application. The Rust standalone host has no embedding security
framework, so its optional private bootstrap `identity` setting uses one operator-supplied Bearer token file and a
principal name. The binary compares the `Authorization: Bearer` token and injects the configured principal; it does not
trust caller-supplied principal headers. The host authorizer denies missing identities. This is intentionally narrower
than OAuth/multi-principal application auth and differs from Java's delegated auth boundary. Migration: deploy the host
behind TLS or a trusted TLS terminator, provision the token file with owner-only permissions, and configure an
application-specific identity provider instead when multiple actors/scopes are needed. MCP stdio injects the fixed
`stdio-local` principal because the spawning local process is the trust boundary; this adapts Java's null caller to an
explicit Rust principal, while both transports still pass through the same authorizer. MCP follows Protean's
`mcp.enabled` and `mcp.stdio`: the bootstrap `config` map takes those exact keys (`mcp.enabled` mounts `/platform/mcp`,
`mcp.stdio` adds stdio only when MCP is enabled), and both default to off in every `execution_mode` (design 30). The former `oci-stdio`/`worker-stdio` modes are removed;
they made MCP a topology choice, which Protean never did.

### Implementation status

`protrus-web` now routes REST deploy/replace/uninstall and MCP deploy/uninstall through the same typed command
dispatcher and injected `ControlAuthorizer`. A host may attach its authenticated identity as
`AuthenticatedPrincipal` request extension and construct the application with `router_with_mcp_and_authorizer`.
The compatibility constructor retains Protean's permissive default. MCP remains opt-in and exposes signed-envelope
deployment; it does not accept Java source or `files[]`. A test sends the same principal/action through REST and MCP
and verifies both are denied by the same authorizer. The Java MCP tool fixtures expose deploy and uninstall writes;
approval, rejection, and rollback remain REST-only admin commands. The common authorizer will cover those REST
operations without adding MCP tools. The host binary now validates an optional owner-only bearer-token file, injects the configured principal for REST requests, and defaults write authorization to deny when identity is absent. `worker-stdio` and `oci-stdio` enable MCP and forward each JSON-RPC line through the same in-process `/platform/mcp` handler and authorizer; the local stdio principal is `stdio-local`, and its session is closed at EOF. The standalone binary accepts one configured principal/token pair, while embedding applications retain the identity-provider hook. P6 command/authorization dispatch is composed; REST/stdio end-to-end conformance and per-action authorization policy remain to verify.

## P7 — streaming capability boundary

### Protean source evidence

- `BridgeController` detects a bridge method returning `InputStream` and responds with lazy
  `application/octet-stream` content. `BridgeInvocationHandler.receiveStream` uses
  `HttpResponse.BodyHandlers.ofInputStream`; the HMAC authenticates the small invocation request, not each response
  chunk.
- `WorkerRpcBridgeStreamTest` consumes a deterministic 500,000-byte result in 8 KiB reads and closes the stream.
  It does not specify credits, sequence numbers, retry, or stream deadlines on the wire.
- `WorkerRpcBridgeTest` and `WorkerRpcBridgeHmacTest` cover ordinary bridge results and request authentication.

### Rust decision

Rust streaming will be a versioned WIT pull-reader resource. `read(credit)` returns at most the requested bounded byte
count and an explicit end marker; one outstanding read is the credit window. The resource is bound to the current
invocation deadline/cancellation group, has a host-enforced total byte limit, and is closed exactly once on explicit
close, guest drop, trap, request completion, or disconnect. It does not expose a socket, file descriptor, arbitrary
producer, or Java reflection method. The private worker transport carries bounded chunk frames over the already
authenticated session; it does not reuse Java `/__bridge/invoke` JSON or claim Java wire compatibility.

This is intentional non-parity with `InputStream`: the WIT guest sees an owned capability resource with pull credit,
and chunk boundaries are observable. Migration: bridge providers must register a versioned stream handler and
consumers must read/close the WIT resource; existing Java `StreamPort` signatures do not translate automatically.
Verification: test max chunk and total bytes, zero/oversized credit, cancellation/deadline, sequence/eof behavior,
producer error, and close-exactly-once on explicit close/drop/trap/disconnect. Run the same conformance fixtures for
in-process and worker bridge transports. Do not add a streaming HTTP proxy behavior until that same lifecycle is
proven for request and response bodies.

### Implementation ordering

1. Define `protrus:stream@0.1.0` and a new module world version without changing the existing v0.1 world.
2. Implement the reader state machine and common conformance tests.
3. Wire async in-process hostcalls and private worker chunk frames.
4. Publish the migration example and only then enable the new capability in signed-artifact policy.

### P7 implementation status

`poc/module-component/wit-v02/module.wit` defines the separate v0.2 stream reader resource and `call-stream` bridge
entry; generated bindings are compiled alongside the unchanged v0.1 bindings. `protrus-runtime-wasm::stream::PullStreamReader`
implements pull credit, sequence, chunk/total bounds, deadline/cancellation, EOF, and close-once behavior. The
generated `stream-module` conformance world has a registered async linker adapter, and host-trait coverage exercises
open, read, EOF, close, and close-once. Signed ABI 2 now selects `http-stream-module` for async in-process HTTP
invocation, with preflight before activation and bounded providers registered through
`AsyncWasmDeployment.stream_bridges`. ABI 2 also requires the signed `stream` capability.

The worker's private stream frame now has an internal Rust protocol type with a 16 KiB payload ceiling, monotonic
sequence, and explicit EOF. `WorkerAgent::serve_stream` carries credit requests and validated chunk frames over the
handshaken worker session. The production host-side verified control client is not connected to those frames, so OCI
and process workers reject ABI 2 and remain ABI 1 only. This is not a Java wire contract and does not change public
HTTP body buffering. Host binary provider bootstrap configuration and worker chunk transport remain open.

### Process worker transport decision

The process worker needs to pull from a host-owned bridge provider, so the worker sends credit requests and the host
answers with chunks. This is the reverse direction from `WorkerAgent::serve_stream`'s worker-produced stream frame.
The process runtime will therefore use a second private UDS side channel adjacent to the existing worker control socket;
each stream connection binds module, revision, and artifact digest, while the host resolves service/version only through
its registered `AsyncStreamBridgeRegistry`. The socket remains inside the private control directory and is closed when
the exact worker revision drains. This Rust-only non-parity has no Java wire migration; host and worker binaries must be
upgraded together. Verification will cover identity mismatch, unknown service, credit/sequence/total limits, EOF, and
producer close after explicit close or disconnect. OCI stays ABI 1 until container-side socket permission and lifecycle
are proven in its runtime fixture.

### Production HTTP ABI selection

The signed Rust manifest gains an optional `component_abi_version` selector, defaulting to `1` and omitting that value
from canonical serialization so existing signatures remain stable. Version `2` selects the v0.2
`http-stream-module` world, including its WIT pull-reader import; async in-process host preflight checks this world
before activation. ABI 2 requires the signed `stream` capability. Process workers connect ABI 2 through the private UDS
stream side channel and reject the combined `db` grant until the streaming WIT world imports the database capability.
OCI remains ABI 1 because its private transport does not carry stream chunks. This selector is a Rust-only non-parity extension because Protean's
Java module descriptor does not carry a WIT ABI. Migration: existing artifacts remain ABI 1; authors set ABI 2 and
re-sign after adopting the v0.2 world. This lets a guest consume a bounded bridge stream inside an ordinary bounded
HTTP invocation; it does not make public HTTP request/response bodies streaming. Production runtime transport evidence
and OCI stream transport remain open.
