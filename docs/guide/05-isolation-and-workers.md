# 5. Isolation and workers

Each module runs under one isolation mode. Which modes are available depends on the host's
topology:

| Topology | Modes served | Default (`isolation.mode`) |
| --- | --- | --- |
| `async-wasm` | `in-process` | `in-process` |
| `worker` | `in-process`, `worker` | `worker` |
| `oci` | `in-process`, `container` | `container` |

- `in-process`: the component runs inside the host process, on the runtime reported as `main`.
  Fastest, but a module shares the host's process.
- `worker`: the component runs in a `protrus-worker` child process. Several modules share one
  worker ("packing").
- `container`: the component runs in its own Docker container pair, one module per pair.

## How a module's mode is chosen

1. The signed manifest's `isolation_mode`, if set.
2. Otherwise `isolation.mode` (FUTURE) as it is at deploy time. A bootstrap value must be one of
   the host's modes or startup fails (`no strategy for default isolation.mode=...`).

A mode the host does not serve is refused with `409 STATE_CONFLICT`
(`unknown isolation mode: worker (available: [in-process])`). The mode is fixed for the life of
the installed module: an update that would resolve to another mode is refused
(`cannot change the isolation mode of module ... via update`); uninstall and install again.
Restarts, rollbacks and shared-lib rebinds keep the mode the module runs under.

Some modules must be in a particular mode:

| Module | Allowed modes |
| --- | --- |
| `LIBRARY` ([page 6](06-sharing-code.md#library-modules)) | `in-process` only; pin `isolation_mode: "in-process"` on `worker` and `oci` hosts |
| Declares `bridged_services` ([page 7](07-host-services.md)) | `in-process`; `worker` only while `worker.rpc-bridge` is on; never `container` |
| Declares a `scope` while the host auto-provisions ([page 9](09-databases.md)) | `worker` or `container`; `in-process` is refused |

## Worker topology

### Packing

The host starts empty workers and loads modules into them over a pool socket. Placement and
retirement follow Protean's pool:

| Key | Tier | Default | Effect |
| --- | --- | --- | --- |
| `worker.modules-per-worker` | FUTURE | `128` | Modules one worker may hold; read at every placement |
| `worker.min-warm` | FUTURE | `0` | Empty workers to keep instead of retiring them |

- **Placement:** the first live worker, in spawn order, that has room and does not already hold
  the same module id. A new revision is never placed next to its old revision, so an update
  moves the module to another worker. When nothing fits, a new worker starts. Workers are not
  pre-started.
- **Retirement:** a worker that becomes empty is retired (state `RETIRING`, then gone) when its
  module moved to another worker in an update, when the load that started it failed, when it
  died, or when more than `worker.min-warm` empty workers would remain. Otherwise it stays warm
  and shows in `/platform/runtimes` with no modules.
- **Shared fate:** modules in one worker share its process. If it dies, all of them are down,
  and they all report the same `runtimeId`.
- Under database auto-provisioning a worker holds modules of one scope only, and `min-warm` is
  treated as `0`.

`GET /platform/runtimes` (or MCP `protean.list_runtimes`) shows the layout:

```text
[{"runtimeId":"main","mode":"in-process","scope":null,"state":"LIVE","sinceEpochMs":1795509423662,"moduleIds":[]},
 {"runtimeId":"worker-47543-d2cce2bd5ad0655f","mode":"worker","scope":null,"state":"LIVE","sinceEpochMs":1795509426557,"moduleIds":["ip-echo"]}]
```

`state` is `LIVE` or `RETIRING`.

### Crashes and auto-restart

The host watches its workers. With `worker.auto-restart` (LIVE) off, the default, a module whose
worker exits stays down until it is updated or the host restarts. With it on, the module is
redeployed at the same revision on a fresh worker. Each crash is logged:

```text
{"event":"protrus_worker_crash","module_id":"ip-echo","revision":1,"runtime_id":"worker-47543-d2cce2bd5ad0655f","outcome":"restarted"}
```

With the switch off, `outcome` is `left down (worker.auto-restart is off)`.

### Shutdown and timeouts

- On `SIGTERM` or Ctrl-C the host stops every worker: `SIGTERM`, then `SIGKILL` after
  `worker.shutdown-grace-ms` (LIVE, default `5000`; `0` kills at once). Workers do not outlive a
  graceful host stop; after a `SIGKILL` of the host they can.
- `module.request-timeout-ms` (LIVE, default `0` = none) is enforced on the host side of the
  proxy. Past it the client gets a timeout answer while the worker finishes on its own.
- Requests and responses through a worker are limited to 1 MiB.

### Bootstrap fields

| Field | Meaning |
| --- | --- |
| `control_socket_root` | Absolute directory for the host-to-worker Unix sockets (owner-only, mode `0600`). Keep the path short |
| `worker_program` | Absolute path of `protrus-worker` |
| `worker_args` | Extra arguments for it (default none) |
| `database_provisioning` | Optional; see [page 9](09-databases.md#worker-and-oci-auto-provisioned-scopes) |

On a worker host the signed artifact store is `<state_root>/artifacts`, and verified bundles are
materialized read-only under `artifact_root` for workers to load.

## OCI host requirements

The `oci` topology runs each container module as a **pair**: a worker container on an internal
Docker network with no published port, and a gateway container that is the only thing published,
on `127.0.0.1` with a random port. This is a deliberate difference from Protean (which publishes
the worker directly), so that worker egress can be denied; see
[design 05](../design/05-worker-protocol.md) (in Korean), section "P5 production gateway
profile".

Prepare, before the host starts:

1. **Images.** A worker image whose entrypoint is a Linux `protrus-worker`, and a gateway image
   that listens on port 8080 and forwards to the `WORKER_ORIGIN` the host passes it.
   [`poc/worker-container-fixture/Dockerfile.runtime`](../../poc/worker-container-fixture/Dockerfile.runtime)
   builds a worker image from this repository; the `Dockerfile` and `gateway.js` next to it are
   a test gateway. Containers run as user `65532:65532`.
2. **Pinned image ids.** The bootstrap names images by id, not tag:
   `docker image inspect --format '{{.Id}}' <image>` prints the `sha256:...` value.
3. **An internal network** for workers: `docker network create --internal <name>`.
4. **A control secret file.** The host reads it and mounts it read-only into each worker at
   `/etc/protrus/control-secret`. Never put the secret in JSON, arguments or environment. The
   container user must be able to read the file.
5. **A control socket directory** (`control_socket_root`), bind-mounted into the worker at the
   same path. The container user must be able to create its socket there.
6. **A signed gateway profile.** An artifact with `kind: "gateway-profile"` whose only file,
   `gateway-image.digest`, holds exactly the gateway image id, signed by a key in
   `trusted_signers_hex` and published into `<state_root>/artifacts/`. The host refuses to start
   unless the profile verifies and attests `gateway_image_digest`.

A program that signs and publishes the profile, compiled against this repository (same
`Cargo.toml` as the signing program on [page 2](02-building-and-signing-modules.md#sign-with-a-small-rust-program)):

```rust
//! Signs a gateway profile that attests a gateway image id, and publishes it into the
//! OCI host's artifact store (`<state_root>/artifacts/`). Prints the profile digest for
//! `gateway_profile_artifact_digest`.
//!
//! usage: gateway-profile <seed-file> <key-id> <state_root> <gateway-image-id>
use ed25519_dalek::SigningKey;
use protrus_artifact::{ArtifactBundle, ArtifactRepository, FsArtifactRepository, ManifestV1, SignedArtifact};
use protrus_core::ModuleId;
use std::{collections::BTreeMap, env, fs};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let [seed_file, key_id, state_root, gateway_image] = args.as_slice() else {
        return Err("usage: gateway-profile <seed-file> <key-id> <state_root> <gateway-image-id>".into());
    };
    let seed: [u8; 32] = fs::read(seed_file)?
        .try_into()
        .map_err(|_| "the seed file must hold exactly 32 bytes")?;
    let manifest = ManifestV1 {
        api_version: "protrus/v1".into(),
        kind: "gateway-profile".into(),
        id: ModuleId::parse("gateway-profile")?,
        version: "1".into(),
        component_abi_version: 1,
        scope: None,
        routes: vec![],
        capabilities: vec![],
        dependencies: vec![],
        verification: None,
        tests: vec![],
        module_kind: None,
        exports: vec![],
        uses: vec![],
        isolation_mode: None,
        bridged_services: vec![],
    };
    let bundle = ArtifactBundle {
        manifest,
        // The exact image id the host's `gateway_image_digest` names, with no newline.
        files: BTreeMap::from([("gateway-image.digest".to_owned(), gateway_image.as_bytes().to_vec())]),
    };
    let signed = SignedArtifact::sign(bundle, key_id.as_str(), &SigningKey::from_bytes(&seed))?;
    let digest = FsArtifactRepository::new(state_root).publish(&signed)?;
    println!("{}", digest.0);
    Ok(())
}
```

### OCI bootstrap fields

In addition to the common fields ([page 1](01-getting-started.md#the-bootstrap-file)):

| Field | Required | Meaning |
| --- | --- | --- |
| `control_socket_root` | yes | Absolute directory for worker control sockets |
| `control_secret_file` | yes | Absolute path of the control secret |
| `worker_image_digest` | yes | `sha256:` id of the worker image |
| `gateway_image_digest` | yes | `sha256:` id of the gateway image |
| `gateway_profile_artifact_digest` | yes | Digest of the signed gateway profile in `<state_root>/artifacts/` |
| `worker_network` | yes | The internal Docker network |
| `worker_command`, `gateway_command` | no | Arguments appended after the image (default: the image's entrypoint alone) |
| `pair_watch_interval_ms` | no (`1000`) | How often pairs are checked for crashes; must not be `0` |
| `database_provisioning` | no | See [page 9](09-databases.md#worker-and-oci-auto-provisioned-scopes) |

[`docs/examples/protrus-host-bootstrap.json`](../examples/protrus-host-bootstrap.json) is a
complete example with placeholder values.

### Container settings

Each worker container runs with a read-only root filesystem, all Linux capabilities dropped,
`no-new-privileges`, a 64 MiB `/tmp` tmpfs, and these FUTURE keys, read at each spawn:

| Key | Default | Notes |
| --- | --- | --- |
| `worker.container.image` | `worker_image_digest` | Must be a pinned `sha256:` id; a value different from an explicit bootstrap field is a startup error |
| `worker.container.network` | `worker_network` | Must not be empty |
| `worker.container.memory` | `512m` | Docker memory size |
| `worker.container.pids-limit` | `1024` | |
| `worker.container.seccomp` | `""` | Path of a seccomp profile |
| `worker.container.db-host` | `host.docker.internal` | Replaces `localhost`/`127.0.0.1` in the scoped database URL given to containers |

`worker.container.auto-restart` (LIVE, default `false`): when a pair crashes, the host asks for
the stored signed record to be reconciled once; it never starts an unverified replacement.
Pair-watch outcomes are logged as `protrus_pair_watch` events. On a graceful stop the host
removes its pairs. The [runbook](../operations/protrus-host-runbook.md) covers gateway rollback
and crash response.

Next: [sharing code](06-sharing-code.md).
