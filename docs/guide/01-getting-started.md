# 1. Getting started

This page builds the host, explains the three host topologies, and starts a host you can talk to.
Every command and output below was run against this repository; long outputs are trimmed.

## Prerequisites

| For | You need |
| --- | --- |
| Building the host | Rust 1.97 or newer (the workspace `rust-version`) |
| Building modules ([page 2](02-building-and-signing-modules.md)) | the `wasm32-unknown-unknown` target (`rustup target add wasm32-unknown-unknown`) and [`wasm-tools`](https://github.com/bytecodealliance/wasm-tools) |
| Signing keys | OpenSSL 3 or newer (Ed25519 support), or any Ed25519 tool |
| The `oci` topology ([page 5](05-isolation-and-workers.md#oci-host-requirements)) | Docker |
| The examples on these pages | `curl` and `jq` |

## Build

From the repository root:

```sh
cargo build --release -p protrus-host
ls target/release/protrus-host target/release/protrus-worker
```

```text
target/release/protrus-host
target/release/protrus-worker
```

- `protrus-host` is the server: the `/platform` control plane, MCP, and module traffic.
- `protrus-worker` is the out-of-process worker. The `worker` topology starts it as a child
  process; the `oci` topology runs it inside a container image. You never start it by hand.

The rest of this guide assumes `PROTRUS_REPO` points at your checkout:

```sh
export PROTRUS_REPO=/path/to/protrus
```

## Choose a topology

The host reads one JSON bootstrap file. Its `execution_mode` field selects the topology. When the
field is absent, the host starts in `oci` mode, which needs Docker and several extra fields; set
the field explicitly.

| `execution_mode` | Modules run | Isolation modes served | Default for a module that names none | Extra requirements |
| --- | --- | --- | --- | --- |
| `async-wasm` | in the host process | `in-process` | `in-process` | none |
| `worker` | in pooled `protrus-worker` child processes, or in the host | `in-process`, `worker` | `worker` | `worker_program`, `control_socket_root` |
| `oci` (default) | in Docker worker+gateway container pairs, or in the host | `in-process`, `container` | `container` | Docker, pinned images, an internal network, a control secret, a signed gateway profile |

Start with `async-wasm`: it has no moving parts outside the host process. See
[page 5](05-isolation-and-workers.md) for how modules are placed on the other two.

## The bootstrap file

The bootstrap file is private host configuration, not a module manifest and not an API. Fields
common to all topologies:

| Field | Required | Meaning |
| --- | --- | --- |
| `execution_mode` | no (default `oci`) | `async-wasm`, `worker` or `oci` |
| `state_root` | yes | Absolute path. Module records (file store), the signed artifact store (`worker`/`oci`), shared libs, scope records |
| `artifact_root` | yes | Absolute path. `async-wasm`: the signed artifact store. `worker`/`oci`: where verified artifacts are materialized for workers |
| `trusted_signers_hex` | yes (may be `{}`) | Signer key id to 32-byte Ed25519 public key, hex. See [page 2](02-building-and-signing-modules.md#trust-the-key-on-the-host) |
| `identity` | no, but see below | `{"principal": "...", "bearer_token_file": "/abs/path"}`: the bearer token that authorizes changes |
| `allowed_capabilities` | no (default empty) | Capabilities a signed manifest may declare, for example `["db"]` |
| `module_store_url` | no | SQL module store URL; see [page 9](09-databases.md#module-store-backends) |
| `config` | no | Initial values of runtime config keys, for example `{"mcp.enabled": true}`; see [page 4](04-configuration.md) |

Mode-specific fields are listed with each topology: `async-wasm` adds `sqlite_scopes` and
`module_db_scopes` ([page 9](09-databases.md)); `worker` adds `control_socket_root`,
`worker_program`, `worker_args` and `database_provisioning`; `oci` adds the container fields on
[page 5](05-isolation-and-workers.md#oci-host-requirements).

Things that commonly trip up a first start:

- **All paths must be absolute.** A relative `state_root` fails with
  `module-store.dir must be an absolute path`.
- **Without `identity`, every change is refused.** Reads (`GET /platform/*`, read-only MCP tools)
  are open, but deploys, config changes and every other write answer `403 FORBIDDEN`
  (`authenticated host identity is required`). Clients send
  `Authorization: Bearer <token>`, where the token is the file's content without its trailing
  newline.
- **The token file must be private.** It must be a regular file that group and others cannot
  read (mode `0600`), or startup fails with
  `host bearer token file must not be accessible by group or others`.
- **MCP is off by default.** Set `"mcp.enabled": true` in `config`, or `/platform/mcp` answers 404.
- **Unknown top-level fields are ignored**, so a misspelled field name (for example
  `trusted_signer_hex`) silently does nothing. Unknown keys inside `config` do stop startup
  (`bootstrap config: unknown config key: ...`).
- Some fields moved into `config`. The old fields `gate_approval_required`, `mcp_enabled`,
  `mcp_stdio`, `container_auto_restart` and `database_provisioning.allowed_scopes` stop startup
  with a message naming the key that replaced them.

## Start an async-wasm host

```sh
mkdir -p /tmp/protrus-demo && cd /tmp/protrus-demo
umask 077
openssl rand -hex 32 > operator-token
cat > async-wasm.json <<'EOF'
{
  "execution_mode": "async-wasm",
  "state_root": "/tmp/protrus-demo/state",
  "artifact_root": "/tmp/protrus-demo/artifacts",
  "trusted_signers_hex": {},
  "identity": {
    "principal": "operator",
    "bearer_token_file": "/tmp/protrus-demo/operator-token"
  },
  "config": {
    "mcp.enabled": true
  }
}
EOF
"$PROTRUS_REPO/target/release/protrus-host" async-wasm.json 127.0.0.1:8088
```

The command line is exactly `protrus-host <bootstrap.json> <listen-address>`. The directories are
created on first use. Once the listener is bound, the host writes one JSON event to stderr
(stdout is reserved for MCP stdio):

```text
{"event":"protrus_host_listening","address":"127.0.0.1:8088"}
```

With port `0` the operating system picks a free port; read it from this event.

`trusted_signers_hex` is empty for now, so the host trusts no signer yet and would refuse every
signed deploy. [Page 2](02-building-and-signing-modules.md) creates a key and adds it.

## Verify it

In a second terminal:

```sh
curl -s http://127.0.0.1:8088/platform/modules
curl -s http://127.0.0.1:8088/platform/runtimes
curl -s http://127.0.0.1:8088/platform/config/isolation.mode
```

```text
[]
[{"runtimeId":"main","mode":"in-process","scope":null,"state":"LIVE","sinceEpochMs":1795509858576,"moduleIds":[]}]
{"key":"isolation.mode","value":"in-process","tier":"FUTURE","liveApplicable":true}
```

A change without the token is refused; with it, it applies:

```sh
curl -s -X PATCH http://127.0.0.1:8088/platform/config \
  -H 'content-type: application/json' -d '{"trace.capacity": 500}'
curl -s -X PATCH http://127.0.0.1:8088/platform/config \
  -H 'content-type: application/json' \
  -H "Authorization: Bearer $(cat /tmp/protrus-demo/operator-token)" \
  -d '{"trace.capacity": 500}'
```

```text
{"type":"urn:protean:error:forbidden","title":"Forbidden","status":403,"code":"FORBIDDEN","detail":"authenticated host identity is required","traceId":"e5991ca0-8c88-4d1b-8e4a-34441257e9b5"}
{"applied":true,"outcomes":[{"key":"trace.capacity","tier":"LIVE","outcome":"APPLIED_LIVE","reason":null}]}
```

Every response carries an `x-request-id` header, and every error body is an RFC 9457 problem
(`application/problem+json`) whose `traceId` is that id. Send your own `X-Request-Id` to correlate
requests.

Stop the host with Ctrl-C or `SIGTERM`. Deployed modules are stored under `state_root`; the next
start redeploys them before it accepts requests.

## Start a worker host

The worker topology needs the absolute path of `protrus-worker` and a directory for the Unix
sockets between host and workers. The JSON below is written with an unquoted heredoc so the
shell fills in `$PROTRUS_REPO`:

```sh
cd /tmp/protrus-demo
cat > worker.json <<EOF
{
  "execution_mode": "worker",
  "state_root": "/tmp/protrus-demo/worker-state",
  "artifact_root": "/tmp/protrus-demo/worker-artifacts",
  "control_socket_root": "/tmp/protrus-demo/sock",
  "worker_program": "$PROTRUS_REPO/target/release/protrus-worker",
  "trusted_signers_hex": {},
  "identity": {
    "principal": "operator",
    "bearer_token_file": "/tmp/protrus-demo/operator-token"
  },
  "config": {
    "mcp.enabled": true
  }
}
EOF
"$PROTRUS_REPO/target/release/protrus-host" worker.json 127.0.0.1:8088
```

```sh
curl -s http://127.0.0.1:8088/platform/runtimes
curl -s http://127.0.0.1:8088/platform/config/isolation.mode
```

```text
[{"runtimeId":"main","mode":"in-process","scope":null,"state":"LIVE","sinceEpochMs":1795509859688,"moduleIds":[]}]
{"key":"isolation.mode","value":"worker","tier":"FUTURE","liveApplicable":true}
```

No worker process exists until the first module is deployed. On shutdown the host stops its
workers and reports it on stderr:

```text
{"event":"protrus_worker_shutdown","workers":0,"grace_ms":5000}
```

Keep `control_socket_root` short. Unix socket paths are limited to about 104 bytes on macOS
(108 on Linux), and the host creates sockets such as `<root>/<module>-<revision>.streams.sock`
inside it.

## Start an OCI host

The `oci` topology needs images, a Docker network, a control secret and a signed gateway profile
prepared before startup. [Page 5](05-isolation-and-workers.md#oci-host-requirements) lists them;
[`docs/examples/protrus-host-bootstrap.json`](../examples/protrus-host-bootstrap.json) is a
complete bootstrap with placeholder digests and keys, and
[`docs/operations/protrus-host-runbook.md`](../operations/protrus-host-runbook.md) is the
operations runbook for it.

## Startup errors

| Message | Cause |
| --- | --- |
| `usage: protrus-host <bootstrap-config.json> <listen-address>` | Missing argument |
| `unsupported host execution_mode: ...` | `execution_mode` is not `async-wasm`, `worker` or `oci` |
| `module-store.dir must be an absolute path`, `... paths must be absolute` | A relative path in the bootstrap |
| `host bearer token file must not be accessible by group or others` | Token file mode is not `0600` |
| `bootstrap config: unknown config key: ...` | A typo in a `config` key |
| `bootstrap config: worker.jvm-args: JVM-only in Protean; ...` | A Protean key that has no Protrus equivalent |
| `bootstrap field ... was replaced by the config key ...` | A removed bootstrap field; move it into `config` |
| `no strategy for default isolation.mode='worker' (available: [in-process])` | `isolation.mode` names a mode this topology does not serve |
| `worker executable is missing or not a regular file` | `worker_program` is wrong |
| `trusted signer ... must be a 32-byte hex key` | A malformed `trusted_signers_hex` value |

Next: [build and sign a module](02-building-and-signing-modules.md).
