# Protrus Docker OCI host runbook

`protrus-host` is the production composition for signed OCI worker/gateway
pairs. It preserves the existing `/platform` control-plane paths; its JSON
bootstrap file is a host-private deployment input, not a Java configuration
property or a new public API.

## Prepare host-owned inputs

1. Publish the signed worker component artifact to the filesystem repository
   under `state_root`.
2. Publish the signed `gateway-profile` artifact to the same repository. Its
   `gateway-image.digest` must exactly match `gateway_image_digest`.
3. Pull the pinned worker and gateway images by their configured `sha256:`
   digests. Create the configured internal Docker network before startup.
4. Create the control-secret file outside the artifact tree. It is read by the
   host and mounted read-only into workers; never put its bytes in JSON,
   command arguments, or environment variables.

Example ownership and permissions (adapt the service account):

```sh
install -d -m 0750 -o protrus -g protrus /etc/protrus /run/protrus/control
install -m 0600 -o protrus -g protrus /secure/input/control-secret /etc/protrus/control-secret
```

Copy [`../examples/protrus-host-bootstrap.json`](../examples/protrus-host-bootstrap.json)
to an absolute host-owned path. Replace every placeholder digest and signing
key. The `state_root`, `artifact_root`, control paths, capability policy, and
Docker network must be reviewed together; artifact manifests do not choose
any of them.

## Start and verify

```sh
cargo run -p protrus-host --bin protrus-host -- \
  /etc/protrus/bootstrap.json 127.0.0.1:8088
curl --fail http://127.0.0.1:8088/platform/modules
```

Deploy only through the established signed `/platform/modules` workflow.
After an active deployment, confirm that Docker shows a worker and its
associated gateway pair, while only the gateway has a host-loopback published
port. Send public module traffic through the host listener, never directly to
the worker control socket or Docker worker container.

## Replace, drain, and rollback

Use the normal `/platform` replace/rollback operations. The host adapter
fences the prior pair before it is drained; a failed replacement restores the
watcher fence. A successful replacement removes the old watcher and registers
the new pair. Uninstall similarly fences, drains, cleans both containers, and
removes its watcher.

To roll a gateway release back, deploy a bootstrap JSON whose gateway image
digest and signed profile artifact digest are the prior matching pair, then
restart the host. Do not combine a new image digest with an old profile
artifact. Existing workers remain pinned to their launch configuration;
redeploy modules to create pairs under the new profile.

## Approval gate

`gate_approval_required` (default `false`) maps Protean's
`protean.gate.approval.required`. When it is on, every install is stored as
`pending_approval` and is not served until `POST
/platform/modules/{id}/approve?approver=` promotes it; reject removes it. The
host decides this, not the deploy request. Updates of an already active module
are not parked, as in Protean.

## MCP

MCP is off by default in every `execution_mode`, as Protean's
`protean.mcp.enabled` is. Set `mcp_enabled: true` to mount `POST
/platform/mcp`; add `mcp_stdio: true` to also serve MCP on stdio (ignored unless
`mcp_enabled` is on, matching `protean.mcp.stdio`). Both need a restart. Tool
names are Protean's: `protean.list_modules`, `protean.deploy_module`, ….

## Crash and telemetry response

`container_auto_restart` defaults to `false`, matching Protean's container
policy. When enabled, the watcher requests stored signed-record reconciliation
once per crashed pair; it never launches an unverified replacement itself.

The process emits JSON stderr events named `protrus_pair_watch` for retiring,
suppressed, reconciled, already-observed, and failed polls, and
`protrus_pair_watch_registry_error` for registry faults. Forward stderr to the
host log collector and alert on `ReconcileTriggered`, `RestartSuppressed`, or
an error outcome. The in-process counters are deliberately private rather
than exposed as a `/platform` metric because pair crash identity is not a
stable public request metric.

If a pair crash does not reconcile, preserve the corresponding structured log,
inspect the signed artifact/profile availability in `state_root`, then verify
the configured image digests, signer key, internal network, and control
secret permissions before retrying the deployment.
