# Backend matrix run — 2026-10-26T05:42:45Z

- Revision: `9a83122`
- Environment: macos aarch64; rustc 1.97.1 (8bab26f4f 2026-07-14); Docker 29.8.2 linux/arm64
- Release verdict: **Blocked**
- Criteria from backend-matrix-2026-10-26.json; every cell re-ran its own tests. Not passing: Wasm/Off Skipped, Worker/Off Skipped, Worker/On Skipped, Oci/Off Skipped, Oci/On Skipped.

| Backend | Provisioning | Verdict | Started (UTC) | Finished (UTC) | Run time |
| --- | --- | --- | --- | --- | --- |
| Wasm | Off | Skipped | 2026-10-26T05:42:08Z | 2026-10-26T05:42:12Z | 4.8 s |
| Wasm | On | Pass | 2026-10-26T05:42:12Z | 2026-10-26T05:42:16Z | 3.4 s |
| Worker | Off | Skipped | 2026-10-26T05:42:16Z | 2026-10-26T05:42:22Z | 5.6 s |
| Worker | On | Skipped | 2026-10-26T05:42:22Z | 2026-10-26T05:42:30Z | 8.5 s |
| Oci | Off | Skipped | 2026-10-26T05:42:30Z | 2026-10-26T05:42:38Z | 8.1 s |
| Oci | On | Skipped | 2026-10-26T05:42:38Z | 2026-10-26T05:42:45Z | 7.2 s |

## Commands

- report: `cargo test --workspace --no-run` — Pass — test targets built (3.3 s)
- report: `docker build -q -f poc/worker-container-fixture/Dockerfile.runtime .` — Pass — worker image layers cached (1.8 s)
- report: `docker build -q -f poc/worker-container-fixture/Dockerfile poc/worker-container-fixture` — Pass — gateway image layers cached (1.2 s)
- report: `docker ps -a --format {{.Names}}` — Pass — no fixture containers remained after the matrix run (0.0 s)
- wasm/off: `cargo test -p protrus-host --test async_host_composition -- --exact --include-ignored --test-threads=1 signed_activation_failure_rolls_back_and_successful_revision_drains_old_target signed_wasm_provider_update_rebinds_dependent_route_automatically_provisioning_off async_wasm_status_reports_the_main_runtime_on_rest_and_mcp_provisioning_off` — Pass — 3/3 named tests ran; all passed (4.8 s)
- wasm/on: `cargo test -p protrus-host --test async_host_composition -- --exact --include-ignored --test-threads=1 signed_scope_is_inert_on_the_wasm_topology database_grants_reject_unassigned_modules_and_unknown_scopes_and_shutdown_rolls_back bootstrap_rejects_module_scope_grants_without_a_registered_pool signed_wasm_provider_update_rebinds_dependent_route_automatically_provisioning_on async_wasm_status_reports_the_main_runtime_on_rest_and_mcp_provisioning_on` — Pass — 5/5 named tests ran; all passed (3.4 s)
- worker/off: `cargo test -p protrus-host --test async_host_composition -- --exact --include-ignored --test-threads=1 signed_worker_deployment_composes_ready_endpoint_into_host_route_and_drains signed_worker_dependency_update_keeps_old_route_on_failed_consumer signed_worker_stream_component_reads_registered_host_service` — Pass — 3/3 named tests ran; all passed (5.6 s)
- worker/on: `cargo test -p protrus-host --test async_host_composition -- --exact --include-ignored --test-threads=1 signed_worker_postgres_scope_routes_and_reuses_data_after_host_restart` — Pass — 1/1 named tests ran; all passed (6.3 s)
- worker/on: `cargo test -p protrus-host --lib -- --exact --include-ignored --test-threads=1 db_scope::postgres_integration_tests::failed_provisioning_does_not_echo_the_role_password` — Pass — 1/1 named tests ran; all passed (2.2 s)
- oci/off: `cargo test -p protrus-runtime-oci --lib -- --exact --include-ignored --test-threads=1 tests::docker_fixture_completes_control_handshake_and_lifecycle` — Pass — 1/1 named tests ran; all passed (4.8 s)
- oci/off: `cargo test -p protrus-host --test async_host_composition -- --exact --include-ignored --test-threads=1 signed_oci_provisioning_off_keeps_sticky_route_and_reports_status` — Pass — 1/1 named tests ran; all passed (3.4 s)
- oci/on: `cargo test -p protrus-host --test async_host_composition -- --exact --include-ignored --test-threads=1 signed_oci_postgres_scope_routes_and_reuses_data_after_host_restart` — Pass — 1/1 named tests ran; all passed (7.2 s)

## Fixture digests

- http_abi1: `sha256:ce66b83e48f8d247a0547f7be6499dea8d7533195b92e0b8132ea3ffc6a07164`
- http_stream_abi2: `sha256:321eae877b13b849a92fba10625c7e20d86f00f46b6c5295e8b2ab2ac8260565`
