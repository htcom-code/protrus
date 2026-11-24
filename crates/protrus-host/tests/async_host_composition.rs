#[path = "support/docker_sweep.rs"]
mod docker_sweep;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use ed25519_dalek::SigningKey;
use http_body_util::BodyExt;
use protrus_artifact::{
    ArtifactBundle, ArtifactRepository, FsArtifactRepository, ManifestV1, Route, SignedArtifact,
};
use protrus_core::{DesiredState, GenerationId, ModuleId, ModuleRecord, ObservedState, Revision};
use protrus_gate::DeployRequest;
use protrus_host::{
    AsyncWasmBootstrapConfig, AsyncWasmDeployment, DatabaseProvisioningBootstrapConfig,
    DockerOciBootstrap, HostBootstrapConfig, WorkerProcessBootstrapConfig, WorkerProcessDeployment,
};
use protrus_host::db_scope::DbScopeAdmin;
use protrus_router::RouteKey;
use protrus_web::{ScopeAdminSource, ScopeState};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    process::Command,
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tower::ServiceExt;

struct TestDirectory(PathBuf);
struct SocketDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(1);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "protrus-async-host-{}-{nonce}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Drop for SocketDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fixture() -> &'static Vec<u8> {
    static FIXTURE: OnceLock<Vec<u8>> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let root = manifest.join("../..");
        let script = root.join("poc/module-component/build-async-fixture.sh");
        let component = root.join("poc/module-component/target/protrus-async-fixture.wasm");
        let status = Command::new("sh")
            .arg(script)
            .status()
            .expect("run async fixture build script");
        assert!(status.success(), "async fixture build failed");
        std::fs::read(component).expect("read WASI-free async component fixture")
    })
}

/// The async fixture built with the dev profile, so it carries DWARF.
fn debug_fixture() -> &'static Vec<u8> {
    static FIXTURE: OnceLock<Vec<u8>> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let script = root.join("poc/module-component/build-async-fixture.sh");
        assert!(
            Command::new("sh")
                .arg(script)
                .arg("debug")
                .status()
                .unwrap()
                .success()
        );
        std::fs::read(root.join("poc/module-component/target/protrus-async-fixture-debug.wasm"))
            .expect("read the async fixture with DWARF")
    })
}

fn stream_fixture() -> &'static Vec<u8> {
    static FIXTURE: OnceLock<Vec<u8>> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let script = root.join("poc/module-component-stream/build-fixture.sh");
        assert!(Command::new("sh").arg(script).status().unwrap().success());
        std::fs::read(root.join("poc/module-component-stream/target/protrus-stream-fixture.wasm"))
            .expect("read ABI 2 stream component")
    })
}

fn key_hex(key: &SigningKey) -> String {
    key.verifying_key()
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn config(directory: &TestDirectory, key: &SigningKey) -> AsyncWasmBootstrapConfig {
    AsyncWasmBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(key))]),
        allowed_capabilities: BTreeSet::from(["db".into()]),
        sqlite_scopes: BTreeMap::new(),
        module_db_scopes: BTreeMap::new(),
        config: Default::default(),
        identity: None,
    }
}

fn artifact(key: &SigningKey, version: &str, capabilities: &[&str]) -> SignedArtifact {
    SignedArtifact::sign(
        ArtifactBundle {
            manifest: ManifestV1 {
                verification: None,
                tests: Vec::new(),
                module_kind: None,
                exports: Vec::new(),
                uses: Vec::new(),
                isolation_mode: None,
                bridged_services: Vec::new(),
                api_version: "protrus/v1".into(),
                kind: "module".into(),
                id: ModuleId::parse("hello").unwrap(),
                version: version.into(),
                component_abi_version: 1,
                scope: None,
                routes: vec![
                    Route {
                        method: "GET".into(),
                        path: "/hello".into(),
                    },
                    Route {
                        method: "GET".into(),
                        path: "/db".into(),
                    },
                    Route {
                        method: "GET".into(),
                        path: "/db-unknown".into(),
                    },
                    Route {
                        method: "GET".into(),
                        path: "/db-deadline".into(),
                    },
                ],
                capabilities: capabilities.iter().map(|value| (*value).into()).collect(),
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), fixture().clone())]),
        },
        "host-test",
        key,
    )
    .unwrap()
}

fn scoped_worker_artifact(key: &SigningKey, module_id: &ModuleId) -> SignedArtifact {
    SignedArtifact::sign(
        ArtifactBundle {
            manifest: ManifestV1 {
                verification: None,
                tests: Vec::new(),
                module_kind: None,
                exports: Vec::new(),
                uses: Vec::new(),
                isolation_mode: None,
                bridged_services: Vec::new(),
                api_version: "protrus/v1".into(),
                kind: "module".into(),
                id: module_id.clone(),
                version: "1".into(),
                component_abi_version: 1,
                scope: Some("test".into()),
                routes: vec![Route {
                    method: "GET".into(),
                    path: "/db".into(),
                }],
                capabilities: vec!["db".into()],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), fixture().clone())]),
        },
        "host-test",
        key,
    )
    .unwrap()
}

fn dependency_worker_artifact(key: &SigningKey, version: &str) -> SignedArtifact {
    SignedArtifact::sign(
        ArtifactBundle {
            manifest: ManifestV1 {
                verification: None,
                tests: Vec::new(),
                module_kind: None,
                exports: Vec::new(),
                uses: Vec::new(),
                isolation_mode: None,
                bridged_services: Vec::new(),
                api_version: "protrus/v1".into(),
                kind: "module".into(),
                id: ModuleId::parse("library").unwrap(),
                version: version.into(),
                component_abi_version: 1,
                scope: Some("test".into()),
                routes: vec![Route {
                    method: "GET".into(),
                    path: "/library".into(),
                }],
                capabilities: vec!["db".into()],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), fixture().clone())]),
        },
        "host-test",
        key,
    )
    .unwrap()
}

fn deploy_request(
    artifact: SignedArtifact,
    revision: u64,
    expected: Option<u64>,
    key: &str,
) -> DeployRequest {
    let digest = artifact.bundle.digest().unwrap().0;
    DeployRequest {
        idempotency_key: key.into(),
        expected_revision: expected.map(Revision),
        record: ModuleRecord {
            module_id: ModuleId::parse("hello").unwrap(),
            revision: Revision(revision),
            scope: None,
            artifact_digest: digest,
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Absent,
        },
        routes: ["/hello", "/db", "/db-unknown", "/db-deadline"]
            .into_iter()
            .map(|path| RouteKey::parse("GET", path).unwrap())
            .collect(),
        signed_artifact: Some(artifact),
    }
}

async fn get(router: axum::Router, path: &str) -> (StatusCode, Vec<u8>) {
    let response = router
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, body)
}

/// Values that must never reach an observable surface, each with a label for failure messages.
/// Design 20 scopes the scan to argv, environment, container inspect, config, error and trace
/// output. Files whose job is to hold a secret (credential documents, the control secret file)
/// live outside the state and artifact roots this scans.
struct SecretScan(Vec<(&'static str, String)>);

impl SecretScan {
    fn check(&self, surface: &str, text: &str) {
        for (label, secret) in &self.0 {
            assert!(!secret.is_empty(), "{label} must be a non-empty secret");
            assert!(!text.contains(secret.as_str()), "{label} appeared in {surface}");
        }
    }

    /// Argv and environment of every process this user can see, the host's workers included.
    fn check_processes(&self) {
        let output = Command::new("ps").args(["eww", "-A"]).output().unwrap();
        assert!(output.status.success());
        self.check("process argv/environment", &String::from_utf8_lossy(&output.stdout));
    }

    /// Persisted records, audit, and artifacts under `root`.
    fn check_tree(&self, root: &std::path::Path) {
        let mut pending = vec![root.to_path_buf()];
        let mut files = 0;
        while let Some(path) = pending.pop() {
            if path.is_dir() {
                pending.extend(std::fs::read_dir(&path).unwrap().map(|entry| entry.unwrap().path()));
            } else if path.is_file() {
                files += 1;
                let bytes = std::fs::read(&path).unwrap();
                self.check(&format!("persisted file {}", path.display()), &String::from_utf8_lossy(&bytes));
            }
        }
        assert!(files > 0, "{} holds no files to scan", root.display());
    }

    /// `docker inspect` and logs of every running container the host launched. The test's own
    /// PostgreSQL fixture (`protrus-pg-`) is started with the admin password and is excluded.
    fn check_containers(&self) {
        let names = Command::new("docker")
            .args(["ps", "--format", "{{.Names}}", "--filter", "name=^protrus-"])
            .output()
            .unwrap();
        assert!(names.status.success());
        let names = String::from_utf8_lossy(&names.stdout).into_owned();
        let launched: Vec<_> = names
            .lines()
            .filter(|name| !name.starts_with("protrus-pg-"))
            .collect();
        assert!(!launched.is_empty(), "no host-launched container is running to scan");
        for name in launched {
            for args in [vec!["inspect", name], vec!["logs", name]] {
                let output = Command::new("docker").args(&args).output().unwrap();
                self.check(
                    &format!("docker {} {name}", args[0]),
                    &format!(
                        "{}{}",
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr)
                    ),
                );
            }
        }
    }

    /// REST module list and detail, plus the MCP module listing.
    async fn check_platform(
        &self,
        source: std::sync::Arc<dyn protrus_web::ControlPlaneSource>,
        application: axum::Router,
    ) {
        let (status, body) = get(application.clone(), "/platform/modules").await;
        assert_eq!(status, StatusCode::OK);
        self.check("GET /platform/modules", &String::from_utf8_lossy(&body));
        let modules: serde_json::Value = serde_json::from_slice(&body).unwrap();
        for module in modules.as_array().unwrap() {
            let path = format!("/platform/modules/{}", module["id"].as_str().unwrap());
            let (status, body) = get(application.clone(), &path).await;
            assert_eq!(status, StatusCode::OK);
            self.check(&format!("GET {path}"), &String::from_utf8_lossy(&body));
        }
        let response = protrus_web::router_with_mcp(source, true)
            .oneshot(Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"protean.list_modules","arguments":{}}}"#))
                .unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        self.check("MCP protean.list_modules", &String::from_utf8_lossy(&body));
    }
}

#[test]
#[should_panic(expected = "fixture secret appeared in GET /platform/modules")]
fn secret_scan_names_the_surface_that_leaked() {
    SecretScan(vec![("fixture secret", "s3cr3t".into())])
        .check("GET /platform/modules", r#"[{"id":"hello","note":"s3cr3t"}]"#);
}

/// The worker launcher clears the inherited environment, so a worker must not see host variables
/// such as `HOME`, where an operator's credentials could also sit. Workers are pooled, so the
/// check covers every pooled worker under `sockets` (the one serving `module_id` among them).
fn assert_worker_environment_is_cleared(module_id: &ModuleId, sockets: &std::path::Path) {
    let output = Command::new("ps").args(["eww", "-A"]).output().unwrap();
    assert!(output.status.success());
    let processes = String::from_utf8_lossy(&output.stdout);
    let marker = format!("PROTRUS_WORKER_POOL_SOCKET={}/", sockets.display());
    let home = format!("HOME={}", std::env::var("HOME").expect("test process has HOME"));
    let workers: Vec<Vec<&str>> = processes
        .lines()
        .map(|line| line.split_whitespace().collect())
        .filter(|tokens: &Vec<&str>| tokens.iter().any(|token| token.starts_with(marker.as_str())))
        .collect();
    assert!(!workers.is_empty(), "no running worker for {module_id}");
    for tokens in workers {
        assert!(
            !tokens.contains(&home.as_str()),
            "worker for {module_id} inherited the host environment"
        );
    }
}

async fn assert_status_equivalence(
    source: std::sync::Arc<dyn protrus_web::ControlPlaneSource>,
    application: axum::Router,
    record: &ModuleRecord,
) {
    let path = format!("/platform/modules/{}", record.module_id);
    let (status, body) = get(application, &path).await;
    assert_eq!(status, StatusCode::OK);
    let rest: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let response = protrus_web::router_with_mcp(source.clone(), true)
        .oneshot(Request::post("/platform/mcp")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"protean.list_modules","arguments":{}}}"#))
            .unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let mcp: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(mcp["result"]["isError"], false);
    let mcp_status = mcp["result"]["structuredContent"]["modules"]
        .as_array()
        .unwrap()
        .iter()
        .find(|module| module["id"] == record.module_id.as_str())
        .expect("MCP list reports the active module");
    assert_eq!(&rest, mcp_status);
    assert_eq!(rest["artifactDigest"], record.artifact_digest);
    assert_eq!(rest["observedState"], "active");
    assert_eq!(rest["runtimeId"], serde_json::json!(source.runtime_id(record)));
    assert_eq!(
        rest["dependencyGenerations"],
        serde_json::to_value(&record.dependency_generations).unwrap()
    );
}

#[tokio::test]
async fn signed_activation_failure_rolls_back_and_successful_revision_drains_old_target() {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[23; 32]);
    let deployment = AsyncWasmDeployment::from_config(config(&directory, &key)).unwrap();

    deployment
        .deploy(deploy_request(artifact(&key, "1", &[]), 1, None, "first"))
        .unwrap();
    let id = ModuleId::parse("hello").unwrap();
    assert!(deployment.invocations.resolve(&id, &Revision(1)).is_some());
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    let mut broken = artifact(&key, "2", &[]);
    broken
        .bundle
        .files
        .insert("component.wasm".into(), b"not a component".to_vec());
    broken = SignedArtifact::sign(broken.bundle, "host-test", &key).unwrap();
    assert!(
        deployment
            .deploy(deploy_request(broken, 2, Some(1), "broken"))
            .is_err()
    );
    assert!(deployment.invocations.resolve(&id, &Revision(1)).is_some());
    assert!(deployment.invocations.resolve(&id, &Revision(2)).is_none());
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    let mut missing_imports = artifact(&key, "2-import-mismatch", &[]);
    missing_imports.bundle.files.insert(
        "component.wasm".into(),
        wat::parse_str("(component (import \"protrus:module/not-declared@0.1.0\" (func)))")
            .expect("valid component with an unsupported import"),
    );
    missing_imports = SignedArtifact::sign(missing_imports.bundle, "host-test", &key).unwrap();
    let error = deployment
        .deploy(deploy_request(
            missing_imports,
            2,
            Some(1),
            "missing-imports",
        ))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("component linker validation failed"),
        "unexpected activation rejection: {error}"
    );
    assert!(deployment.invocations.resolve(&id, &Revision(1)).is_some());
    assert!(deployment.invocations.resolve(&id, &Revision(2)).is_none());
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    deployment
        .deploy(deploy_request(
            artifact(&key, "3", &[]),
            2,
            Some(1),
            "replacement",
        ))
        .unwrap();
    assert!(deployment.invocations.resolve(&id, &Revision(1)).is_none());
    assert!(deployment.invocations.resolve(&id, &Revision(2)).is_some());
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    let restarted = AsyncWasmDeployment::from_config(config(&directory, &key)).unwrap();
    assert!(restarted.invocations.resolve(&id, &Revision(2)).is_some());
    assert_eq!(get(restarted.router(), "/hello").await.0, StatusCode::OK);
}

#[tokio::test]
async fn approval_required_host_parks_installs_until_approved() {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[37; 32]);
    let mut bootstrap = config(&directory, &key);
    bootstrap
        .config
        .insert("gate.approval.required".into(), true.into());
    let mut registry = protrus_host::config_registry(&bootstrap.config).unwrap();
    let deployment = AsyncWasmDeployment::from_config(bootstrap).unwrap();
    deployment.bind_config(&mut registry).unwrap();
    let config = protrus_host::config_service(registry);

    // The request asks for an active install; the host's approval gate decides.
    let outcome = deployment
        .deploy(deploy_request(artifact(&key, "1", &[]), 1, None, "parked"))
        .unwrap();
    assert_eq!(outcome.record.desired_state, DesiredState::PendingApproval);
    assert_ne!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    let response = deployment
        .router()
        .oneshot(
            Request::post("/platform/modules/hello/approve?approver=reviewer")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    // `gate.approval.required` is LIVE: turning it off applies to the next install.
    let control = protrus_web::with_config(
        deployment.router(),
        config,
        std::sync::Arc::new(AllowAll),
    );
    let response = control
        .oneshot(
            Request::patch("/platform/config")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"gate.approval.required": false}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let other = ModuleId::parse("other").unwrap();
    let mut bundle = artifact(&key, "1", &[]).bundle;
    bundle.manifest.id = other.clone();
    bundle.manifest.routes.truncate(1);
    bundle.manifest.routes[0].path = "/other".into();
    let mut request = deploy_request(
        SignedArtifact::sign(bundle, "host-test", &key).unwrap(),
        1,
        None,
        "direct",
    );
    request.record.module_id = other;
    request.routes = vec![RouteKey::parse("GET", "/other").unwrap()];
    let outcome = deployment.deploy(request).unwrap();
    assert_eq!(outcome.record.desired_state, DesiredState::Active);
}

struct AllowAll;
impl protrus_web::ControlAuthorizer for AllowAll {
    fn authorize(
        &self,
        _: Option<&protrus_web::AuthenticatedPrincipal>,
        _: protrus_web::ControlAction,
        _: Option<&str>,
    ) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test]
async fn deployment_change_listeners_hear_installs_and_uninstalls() {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[31; 32]);
    let deployment = AsyncWasmDeployment::from_config(config(&directory, &key)).unwrap();
    let heard = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let sink = heard.clone();
    deployment.add_change_listener(std::sync::Arc::new(move |id: &ModuleId| {
        sink.lock().unwrap().push(id.to_string())
    }));
    deployment
        .deploy(deploy_request(artifact(&key, "1", &[]), 1, None, "listened"))
        .unwrap();
    protrus_web::UninstallSource::uninstall(
        &*deployment.control_plane_source(),
        &ModuleId::parse("hello").unwrap(),
    )
    .unwrap();
    assert_eq!(*heard.lock().unwrap(), ["hello", "hello"]);
}

#[tokio::test]
async fn signed_scope_is_inert_on_the_wasm_topology() {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[29; 32]);
    let deployment = AsyncWasmDeployment::from_config(config(&directory, &key)).unwrap();
    let mut bundle = artifact(&key, "1", &[]).bundle;
    bundle.manifest.scope = Some("tenant-a".into());
    let scoped = SignedArtifact::sign(bundle, "host-test", &key).unwrap();
    let mut request = deploy_request(scoped, 1, None, "scoped");
    request.record.scope = Some("tenant-a".into());

    deployment.deploy(request).unwrap();
    let id = ModuleId::parse("hello").unwrap();
    assert!(deployment.invocations.resolve(&id, &Revision(1)).is_some());
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);
    // The scope grants nothing: the database route still has no host grant.
    assert_ne!(get(deployment.router(), "/db").await.0, StatusCode::OK);
}

/// Re-signs `signed` declaring `plan` as its promotion gate 3 (design 04 §3.1).
fn verifying(signed: SignedArtifact, key: &SigningKey, plan: serde_json::Value) -> SignedArtifact {
    let mut bundle = signed.bundle;
    bundle.manifest.verification = Some(serde_json::from_value(plan).unwrap());
    SignedArtifact::sign(bundle, "host-test", key).unwrap()
}

#[tokio::test]
async fn gate_three_checks_an_async_candidate_before_it_is_routed() {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[53; 32]);
    let deployment = AsyncWasmDeployment::from_config(config(&directory, &key)).unwrap();
    // Protean's plan shape: probes, then a load with latency and memory limits.
    let passing = verifying(
        artifact(&key, "1", &[]),
        &key,
        serde_json::json!({
            "integration": [{"method": "GET", "path": "/hello", "expectedStatus": 200}],
            "loadPath": "/hello", "concurrency": 2, "requestsPerThread": 3,
            "maxAvgLatencyMs": 5000, "maxHeapGrowthBytes": 1_000_000_000u64
        }),
    );
    deployment.deploy(deploy_request(passing, 1, None, "verified")).unwrap();
    let (status, served) = get(deployment.router(), "/hello").await;
    assert_eq!(status, StatusCode::OK);

    let failing = verifying(
        artifact(&key, "2", &[]),
        &key,
        serde_json::json!({"integration": [
            {"path": "/hello", "expectedStatus": 200, "bodyContains": "not in the body"}]}),
    );
    let error = deployment
        .deploy(deploy_request(failing, 2, Some(1), "unverified"))
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "gate verification rejected deployment: integration failed: /hello body does not contain 'not in the body'"
    );
    let id = ModuleId::parse("hello").unwrap();
    assert!(deployment.invocations.resolve(&id, &Revision(2)).is_none(), "the failed candidate is gone");
    assert_eq!(get(deployment.router(), "/hello").await, (StatusCode::OK, served));
}

#[tokio::test]
async fn gate_three_checks_a_worker_candidate_before_it_is_routed() {
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(std::env::temp_dir().join(format!(
        "pv-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    let key = SigningKey::from_bytes(&[59; 32]);
    let deployment = WorkerProcessDeployment::from_config(WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: Vec::new(),
        allowed_capabilities: BTreeSet::new(),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: None,
        config: Default::default(),
        identity: None,
    })
    .unwrap();
    let request = |signed, revision, expected, idempotency| {
        let mut request = deploy_request(signed, revision, expected, idempotency);
        request
    };
    let passing = verifying(
        artifact(&key, "1", &[]),
        &key,
        serde_json::json!({"integration": [{"path": "/hello", "expectedStatus": 200}],
                           "loadPath": "/hello", "concurrency": 2, "requestsPerThread": 2}),
    );
    deployment.service.deploy(request(passing, 1, None, "worker-verified")).unwrap();
    let hello = || async {
        deployment
            .application()
            .oneshot(Request::get("/hello").body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    };
    assert_eq!(hello().await, StatusCode::OK);

    let failing = verifying(
        artifact(&key, "2", &[]),
        &key,
        serde_json::json!({"integration": [{"path": "/hello", "expectedStatus": 201}]}),
    );
    let error = deployment
        .service
        .deploy(request(failing, 2, Some(1), "worker-unverified"))
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "gate verification rejected deployment: integration failed: GET /hello expected 201 actual 200"
    );
    let id = ModuleId::parse("hello").unwrap();
    let record = deployment.service.module_record(&id).unwrap().unwrap();
    assert_eq!(record.revision, Revision(1));
    assert_eq!(hello().await, StatusCode::OK);
    deployment.service.uninstall(&id).unwrap();
}

/// A shared lib exporting `acme:math/ops` (design 17 §4.4).
const MATH_LIB: &str = r#"
    (component
      (core module $m
        (func (export "add") (param i32 i32) (result i32)
          local.get 0 local.get 1 i32.add))
      (core instance $i (instantiate $m))
      (func $add (param "a" u32) (param "b" u32) (result u32) (canon lift (core func $i "add")))
      (instance $ops (export "add" (func $add)))
      (export "acme:math/ops" (instance $ops)))
"#;

#[tokio::test]
async fn a_declared_shared_lib_is_bound_at_deploy_and_linked_into_each_request() {
    use protrus_web::{IncomingLib, SharedLibSource};
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[31; 32]);
    let store = std::sync::Arc::new(
        protrus_host::shared_lib::SharedLibStore::open(directory.0.join("libs"), BTreeMap::new()).unwrap(),
    );
    let deployment =
        AsyncWasmDeployment::from_config_with_shared_libs(config(&directory, &key), Some(store.clone())).unwrap();
    let declaring = |version: &str, names: &[&str]| {
        let mut bundle = artifact(&key, version, &[]).bundle;
        bundle.manifest.dependencies = names
            .iter()
            .map(|name| protrus_artifact::ManifestDependency { name: (*name).into() })
            .collect();
        SignedArtifact::sign(bundle, "host-test", &key).unwrap()
    };
    let lib = |name: &str, bytes: Vec<u8>| IncomingLib {
        name: name.into(),
        version: "1".into(),
        bytes,
        signer_key_id: None,
        signature: None,
    };

    // Not stored yet: the deploy is refused, and nothing serves.
    let error = deployment
        .deploy(deploy_request(declaring("1", &["math"]), 1, None, "missing"))
        .unwrap_err();
    assert_eq!(error.to_string(), "dependency resolution failure: shared lib not found: math");
    assert_ne!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    // Stored: the server binds the current bytes, whatever the caller put in the record.
    let math = wat::parse_str(MATH_LIB).unwrap();
    store.deploy(vec![lib("math", math.clone())]).unwrap();
    let mut request = deploy_request(declaring("1", &["math"]), 1, None, "linked");
    request.record.dependency_generations = vec![GenerationId::shared_lib("math", "forged")];
    let outcome = deployment.deploy(request).unwrap();
    let sha = store.get("math").unwrap().unwrap().sha256;
    assert_eq!(outcome.record.dependency_generations, vec![GenerationId::shared_lib("math", &sha)]);
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    // A lib that does not link fails the revision; the bound one keeps serving.
    store.deploy(vec![lib("broken", b"not a component".to_vec())]).unwrap();
    let error = deployment
        .deploy(deploy_request(declaring("2", &["math", "broken"]), 2, Some(1), "broken"))
        .unwrap_err()
        .to_string();
    assert!(error.contains("shared lib broken: component validation failed"), "{error}");
    let id = ModuleId::parse("hello").unwrap();
    assert!(deployment.invocations.resolve(&id, &Revision(1)).is_some());
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_changed_shared_lib_rebinds_its_modules_and_a_failing_one_stays_sticky() {
    use protrus_web::{IncomingLib, SharedLibSource};
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[37; 32]);
    let libs = directory.0.join("libs");
    let store = std::sync::Arc::new(
        protrus_host::shared_lib::SharedLibStore::open(&libs, BTreeMap::new()).unwrap(),
    );
    let deployment =
        AsyncWasmDeployment::from_config_with_shared_libs(config(&directory, &key), Some(store.clone())).unwrap();
    let lib = |version: &str, bytes: Vec<u8>| IncomingLib {
        name: "math".into(),
        version: version.into(),
        bytes,
        signer_key_id: None,
        signature: None,
    };
    let blob = |sha: &str| libs.join("blobs").join(sha);
    let id = ModuleId::parse("hello").unwrap();
    let current = || deployment.control_plane_source().module(&id).unwrap().unwrap();

    let v1 = wat::parse_str(MATH_LIB).unwrap();
    store.deploy(vec![lib("1", v1)]).unwrap();
    let sha1 = store.get("math").unwrap().unwrap().sha256;
    let mut bundle = artifact(&key, "1", &[]).bundle;
    bundle.manifest.dependencies = vec![protrus_artifact::ManifestDependency { name: "math".into() }];
    let declaring = SignedArtifact::sign(bundle, "host-test", &key).unwrap();
    deployment.deploy(deploy_request(declaring, 1, None, "v1")).unwrap();

    // A compatible replacement redeploys the module under the next revision; the old bytes go.
    let v2 = wat::parse_str(MATH_LIB.replace("i32.add))", "i32.add i32.const 0 i32.add))")).unwrap();
    store.deploy(vec![lib("2", v2)]).unwrap();
    let sha2 = store.get("math").unwrap().unwrap().sha256;
    let record = current();
    assert_eq!(record.revision, Revision(2));
    assert_eq!(record.dependency_generations, vec![GenerationId::shared_lib("math", &sha2)]);
    assert_eq!(record.sticky_reason, None);
    assert!(!blob(&sha1).exists() && blob(&sha2).exists());
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    // A replacement that does not link leaves the module on its bound revision, sticky.
    store.deploy(vec![lib("3", b"not a component".to_vec())]).unwrap();
    let record = current();
    assert_eq!(record.revision, Revision(2));
    assert!(
        record.sticky_reason.as_deref().unwrap().contains("shared lib math: component validation failed"),
        "{record:?}"
    );
    assert!(blob(&sha2).exists(), "the bound bytes stay while the module uses them");
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    // Removing the lib is allowed, as in Protean; the module stays sticky on its bytes.
    store.remove("math").unwrap();
    let record = current();
    assert_eq!(record.revision, Revision(2));
    assert_eq!(
        record.sticky_reason.as_deref(),
        Some("dependency resolution failure: shared lib not found: math")
    );
    assert!(blob(&sha2).exists());
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);

    // With eager invalidation off, a change leaves bound modules alone until they redeploy.
    store.set_eager_invalidation(false);
    store.deploy(vec![lib("4", wat::parse_str(MATH_LIB).unwrap())]).unwrap();
    assert_eq!(current().revision, Revision(2));
}

#[tokio::test]
async fn a_worker_links_its_declared_shared_lib_and_a_change_relaunches_it() {
    use protrus_web::{IncomingLib, SharedLibSource};
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(std::env::temp_dir().join(format!(
        "pl-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    let key = SigningKey::from_bytes(&[43; 32]);
    let store = std::sync::Arc::new(
        protrus_host::shared_lib::SharedLibStore::open(directory.0.join("libs"), BTreeMap::new()).unwrap(),
    );
    let worker_config = WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: Vec::new(),
        allowed_capabilities: BTreeSet::new(),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: None,
        config: Default::default(),
        identity: None,
    };
    let deployment =
        WorkerProcessDeployment::from_config_with_shared_libs(worker_config, Some(store.clone())).unwrap();
    let lib = |version: &str, bytes: Vec<u8>| IncomingLib {
        name: "math".into(),
        version: version.into(),
        bytes,
        signer_key_id: None,
        signature: None,
    };
    store.deploy(vec![lib("1", wat::parse_str(MATH_LIB).unwrap())]).unwrap();
    let mut bundle = artifact(&key, "1", &[]).bundle;
    bundle.manifest.dependencies = vec![protrus_artifact::ManifestDependency { name: "math".into() }];
    let declaring = SignedArtifact::sign(bundle, "host-test", &key).unwrap();
    let mut request = deploy_request(declaring, 1, None, "worker-lib");
    let outcome = deployment.service.deploy(request).unwrap();
    let sha1 = store.get("math").unwrap().unwrap().sha256;
    assert_eq!(outcome.record.dependency_generations, vec![GenerationId::shared_lib("math", &sha1)]);
    let hello = || async {
        deployment
            .application()
            .oneshot(Request::get("/hello").body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    };
    assert_eq!(hello().await, StatusCode::OK);

    // A replacement relaunches the worker under the next revision, linked to the new bytes.
    let v2 = wat::parse_str(MATH_LIB.replace("i32.add))", "i32.add i32.const 0 i32.add))")).unwrap();
    store.deploy(vec![lib("2", v2)]).unwrap();
    let id = ModuleId::parse("hello").unwrap();
    let record = deployment.service.module_record(&id).unwrap().unwrap();
    let sha2 = store.get("math").unwrap().unwrap().sha256;
    assert_eq!(record.revision, Revision(2));
    assert_eq!(record.dependency_generations, vec![GenerationId::shared_lib("math", &sha2)]);
    assert_eq!(record.sticky_reason, None);
    assert_eq!(hello().await, StatusCode::OK);

    // A replacement the worker cannot link keeps the running worker, sticky.
    store.deploy(vec![lib("3", b"not a component".to_vec())]).unwrap();
    let record = deployment.service.module_record(&id).unwrap().unwrap();
    assert_eq!(record.revision, Revision(2));
    assert!(record.sticky_reason.is_some());
    assert_eq!(hello().await, StatusCode::OK);
    deployment.service.uninstall(&id).unwrap();
}

async fn wasm_provider_update_rebinds_dependent_route(provisioning_on: bool) {
    let key = SigningKey::from_bytes(&[24; 32]);
    let directory = TestDirectory::new();
    let mut bootstrap = config(&directory, &key);
    if provisioning_on {
        bootstrap.sqlite_scopes = BTreeMap::from([(
            "test".into(),
            format!("sqlite://{}", directory.0.join("test.sqlite").display()),
        )]);
        bootstrap.module_db_scopes =
            BTreeMap::from([("hello".into(), BTreeSet::from(["test".into()]))]);
    }
    let deployment = AsyncWasmDeployment::from_config(bootstrap).unwrap();
    let generation_one = GenerationId("sha256:wasm-library-one".into());
    let generation_two = GenerationId("sha256:wasm-library-two".into());
    let generation_three = GenerationId("sha256:wasm-library-three".into());
    let signed = |id: &str, version: &str, path: &str| {
        SignedArtifact::sign(
            ArtifactBundle {
                manifest: ManifestV1 {
                    verification: None,
                    tests: Vec::new(),
                    module_kind: None,
                    exports: Vec::new(),
                    uses: Vec::new(),
                    isolation_mode: None,
                    bridged_services: Vec::new(),
                    api_version: "protrus/v1".into(),
                    kind: "module".into(),
                    id: ModuleId::parse(id).unwrap(),
                    version: version.into(),
                    component_abi_version: 1,
                    scope: (provisioning_on && id == "hello").then(|| "test".into()),
                    routes: vec![Route {
                        method: "GET".into(),
                        path: path.into(),
                    }],
                    capabilities: if provisioning_on && id == "hello" {
                        vec!["db".into()]
                    } else {
                        vec![]
                    },
                    dependencies: Vec::new(),
                },
                files: BTreeMap::from([("component.wasm".into(), fixture().clone())]),
            },
            "host-test",
            &key,
        )
        .unwrap()
    };
    let deploy = |artifact: SignedArtifact,
                  id: &str,
                  revision: u64,
                  expected: Option<u64>,
                  path: &str,
                  dependencies: Vec<GenerationId>,
                  provided: Option<GenerationId>,
                  key: &str| {
        let digest = artifact.bundle.digest().unwrap().0;
        DeployRequest {
            idempotency_key: key.into(),
            expected_revision: expected.map(Revision),
            record: ModuleRecord {
                module_id: ModuleId::parse(id).unwrap(),
                revision: Revision(revision),
                scope: (provisioning_on && id == "hello").then(|| "test".into()),
                artifact_digest: digest,
                dependency_generations: dependencies,
                provided_generation: provided,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", path).unwrap()],
            signed_artifact: Some(artifact),
        }
    };

    deployment
        .deploy(deploy(
            signed("library", "1", "/library"),
            "library",
            1,
            None,
            "/library",
            vec![],
            Some(generation_one.clone()),
            "wasm-library-one",
        ))
        .unwrap();
    deployment
        .deploy(deploy(
            signed("hello", "1", "/hello"),
            "hello",
            1,
            None,
            "/hello",
            vec![generation_one],
            None,
            "wasm-consumer-one",
        ))
        .unwrap();
    assert_eq!(
        get(deployment.router(), "/hello").await,
        (StatusCode::OK, b"GET /hello".to_vec())
    );

    deployment
        .deploy(deploy(
            signed("library", "2", "/library"),
            "library",
            2,
            Some(1),
            "/library",
            vec![],
            Some(generation_two.clone()),
            "wasm-library-two",
        ))
        .unwrap();
    let (status, body) = get(deployment.router(), "/platform/modules/hello").await;
    assert_eq!(status, StatusCode::OK);
    let consumer: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        consumer["dependencyGenerations"],
        serde_json::json!([generation_two])
    );
    assert_eq!(
        get(deployment.router(), "/hello").await,
        (StatusCode::OK, b"GET /hello".to_vec())
    );

    let consumer_status = |router: axum::Router| async move {
        let (status, body) = get(router, "/platform/modules/hello").await;
        assert_eq!(status, StatusCode::OK);
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()
    };
    let before_failure = consumer_status(deployment.router()).await;
    let artifact_digest = before_failure["artifactDigest"].as_str().unwrap();
    let stored_artifact = directory
        .0
        .join("artifacts/artifacts")
        .join(format!("{artifact_digest}.json"));
    let artifact_bytes = std::fs::read(&stored_artifact).unwrap();
    std::fs::write(&stored_artifact, b"corrupt signed artifact fixture").unwrap();
    deployment
        .deploy(deploy(
            signed("library", "3", "/library"),
            "library",
            3,
            Some(2),
            "/library",
            vec![],
            Some(generation_three),
            "wasm-library-three",
        ))
        .unwrap();
    let sticky = consumer_status(deployment.router()).await;
    assert_eq!(
        sticky["dependencyGenerations"],
        serde_json::json!([generation_two])
    );
    assert!(sticky["stickyReason"].as_str().is_some());
    assert_eq!(
        get(deployment.router(), "/hello").await,
        (StatusCode::OK, b"GET /hello".to_vec())
    );
    std::fs::write(stored_artifact, artifact_bytes).unwrap();
}

#[tokio::test]
async fn signed_wasm_provider_update_rebinds_dependent_route_automatically_provisioning_off() {
    wasm_provider_update_rebinds_dependent_route(false).await;
}

#[tokio::test]
async fn signed_wasm_provider_update_rebinds_dependent_route_automatically_provisioning_on() {
    wasm_provider_update_rebinds_dependent_route(true).await;
}

#[tokio::test]
async fn signed_worker_deployment_composes_ready_endpoint_into_host_route_and_drains() {
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(std::env::temp_dir().join(format!(
        "pw-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    let key = SigningKey::from_bytes(&[41; 32]);
    let worker_program = PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker"));
    let worker_config = WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program,
        worker_args: Vec::new(),
        allowed_capabilities: BTreeSet::new(),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: None,
        config: Default::default(),
        identity: None,
    };
    let deployment = WorkerProcessDeployment::from_config(worker_config.clone()).unwrap();
    let signed = artifact(&key, "1", &[]);
    let digest = signed.bundle.digest().unwrap().0;
    deployment
        .service
        .deploy(DeployRequest {
            idempotency_key: "worker-route-1".into(),
            expected_revision: None,
            record: ModuleRecord {
                module_id: ModuleId::parse("hello").unwrap(),
                revision: Revision(1),
                scope: None,
                artifact_digest: digest,
                dependency_generations: Vec::new(),
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: Vec::new(),
                pending_cleanup: Vec::new(),
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            // The routes the artifact signs.
            routes: ["/hello", "/db", "/db-unknown", "/db-deadline"]
                .into_iter()
                .map(|path| RouteKey::parse("GET", path).unwrap())
                .collect(),
            signed_artifact: Some(signed),
        })
        .unwrap();

    let response = deployment
        .application()
        .oneshot(Request::get("/hello").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "GET /hello"
    );

    drop(deployment);
    let deployment = WorkerProcessDeployment::from_config(worker_config).unwrap();
    deployment.reconcile_stored().unwrap();
    assert_eq!(
        get(deployment.application(), "/hello").await,
        (StatusCode::OK, b"GET /hello".to_vec())
    );
    let reported = deployment
        .service
        .module_record(&ModuleId::parse("hello").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(reported.observed_state, ObservedState::Active);
    assert_eq!(
        reported.observed_binding.as_ref().unwrap().artifact_digest,
        reported.artifact_digest
    );
    let source: std::sync::Arc<dyn protrus_web::ControlPlaneSource> = deployment.service.clone();
    let runtime_id = source.runtime_id(&reported).unwrap();
    assert_status_equivalence(source, deployment.application(), &reported).await;
    assert_worker_environment_is_cleared(&reported.module_id, &sockets.0);

    // `/platform/runtimes`: the host process plus the worker, which hosts the module status names.
    let (status, modules) = get(deployment.application(), "/platform/modules").await;
    assert_eq!(status, StatusCode::OK);
    let modules: serde_json::Value = serde_json::from_slice(&modules).unwrap();
    assert_eq!(modules[0]["mode"], "worker");
    let runtimes = |deployment: &WorkerProcessDeployment| {
        let application = deployment.application();
        async move {
            let (status, body) = get(application, "/platform/runtimes").await;
            assert_eq!(status, StatusCode::OK);
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()
        }
    };
    let listed = runtimes(&deployment).await;
    assert_eq!(listed.as_array().unwrap().len(), 2, "{listed}");
    assert_eq!(listed[0]["runtimeId"], "main");
    assert_eq!(listed[0]["moduleIds"], serde_json::json!([]));
    assert_eq!(listed[1]["runtimeId"], runtime_id.as_str());
    assert_eq!(listed[1]["mode"], "worker");
    assert_eq!(listed[1]["state"], "LIVE");
    assert!(listed[1]["sinceEpochMs"].as_u64().unwrap() > 0);
    assert_eq!(listed[1]["moduleIds"], serde_json::json!(["hello"]));

    deployment
        .service
        .uninstall(&ModuleId::parse("hello").unwrap())
        .unwrap();
    let response = deployment
        .application()
        .oneshot(Request::get("/hello").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    // A stopped worker leaves the list; only the host process remains.
    let listed = runtimes(&deployment).await;
    assert_eq!(listed.as_array().unwrap().len(), 1, "{listed}");
    assert_eq!(listed[0]["runtimeId"], "main");
}

#[tokio::test]
async fn signed_worker_dependency_update_keeps_old_route_on_failed_consumer() {
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(PathBuf::from(format!(
        "/tmp/pd-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 1_000_000
    )));
    let key = SigningKey::from_bytes(&[51; 32]);
    let deployment = WorkerProcessDeployment::from_config(WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: vec![],
        allowed_capabilities: BTreeSet::new(),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: None,
        config: Default::default(),
        identity: None,
    })
    .unwrap();
    let signed = |id: &str, version: &str, path: &str, broken: bool| {
        SignedArtifact::sign(
            ArtifactBundle {
                manifest: ManifestV1 {
                    verification: None,
                    tests: Vec::new(),
                    module_kind: None,
                    exports: Vec::new(),
                    uses: Vec::new(),
                    isolation_mode: None,
                    bridged_services: Vec::new(),
                    api_version: "protrus/v1".into(),
                    kind: "module".into(),
                    id: ModuleId::parse(id).unwrap(),
                    version: version.into(),
                    component_abi_version: 1,
                    scope: None,
                    routes: vec![Route {
                        method: "GET".into(),
                        path: path.into(),
                    }],
                    capabilities: vec![],
                    dependencies: Vec::new(),
                },
                files: BTreeMap::from([(
                    "component.wasm".into(),
                    if broken {
                        b"broken component".to_vec()
                    } else {
                        fixture().clone()
                    },
                )]),
            },
            "host-test",
            &key,
        )
        .unwrap()
    };
    let request = |artifact: SignedArtifact,
                   id: &str,
                   revision: u64,
                   expected: Option<u64>,
                   path: &str,
                   dependencies: Vec<GenerationId>,
                   provided: Option<GenerationId>,
                   key: &str| {
        let digest = artifact.bundle.digest().unwrap().0;
        DeployRequest {
            idempotency_key: key.into(),
            expected_revision: expected.map(Revision),
            record: ModuleRecord {
                module_id: ModuleId::parse(id).unwrap(),
                revision: Revision(revision),
                scope: None,
                artifact_digest: digest,
                dependency_generations: dependencies,
                provided_generation: provided,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", path).unwrap()],
            signed_artifact: Some(artifact),
        }
    };
    let first = GenerationId("sha256:library-v1".into());
    let second = GenerationId("sha256:library-v2".into());
    let third = GenerationId("sha256:library-v3".into());
    deployment.service.dependencies().publish(first.clone());
    deployment
        .service
        .deploy(request(
            signed("library", "1", "/library", false),
            "library",
            1,
            None,
            "/library",
            vec![],
            Some(first.clone()),
            "library-first",
        ))
        .unwrap();
    deployment
        .service
        .deploy(request(
            signed("hello", "1", "/hello", false),
            "hello",
            1,
            None,
            "/hello",
            vec![first.clone()],
            None,
            "consumer-first",
        ))
        .unwrap();
    assert_eq!(
        get(deployment.application(), "/hello").await,
        (StatusCode::OK, b"GET /hello".to_vec())
    );

    deployment.service.dependencies().publish(second.clone());
    deployment
        .service
        .deploy(request(
            signed("library", "2", "/library", false),
            "library",
            2,
            Some(1),
            "/library",
            vec![],
            Some(second.clone()),
            "library-second",
        ))
        .unwrap();
    let propagated = deployment
        .service
        .module_record(&ModuleId::parse("hello").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(propagated.revision, Revision(2));
    assert_eq!(
        propagated.observed_binding.unwrap().dependency_generations,
        vec![second.clone()]
    );
    assert_eq!(
        get(deployment.application(), "/hello").await,
        (StatusCode::OK, b"GET /hello".to_vec())
    );
    let consumer_digest = deployment
        .service
        .module_record(&ModuleId::parse("hello").unwrap())
        .unwrap()
        .unwrap()
        .artifact_digest;
    let stored_artifact = directory
        .0
        .join("state/artifacts")
        .join(format!("{consumer_digest}.json"));
    let artifact_bytes = std::fs::read(&stored_artifact).unwrap();
    std::fs::write(&stored_artifact, b"corrupt signed artifact fixture").unwrap();
    deployment
        .service
        .deploy(request(
            signed("library", "3", "/library", false),
            "library",
            3,
            Some(2),
            "/library",
            vec![],
            Some(third.clone()),
            "library-third",
        ))
        .unwrap();
    let sticky = deployment
        .service
        .module_record(&ModuleId::parse("hello").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(sticky.revision, Revision(2));
    assert_eq!(sticky.dependency_generations, vec![second.clone()]);
    assert!(sticky.sticky_reason.is_some());
    assert_eq!(
        get(deployment.application(), "/hello").await,
        (StatusCode::OK, b"GET /hello".to_vec())
    );
    std::fs::write(&stored_artifact, artifact_bytes).unwrap();
    assert!(
        deployment
            .service
            .deploy(request(
                signed("hello", "3-broken", "/hello", true),
                "hello",
                3,
                Some(2),
                "/hello",
                vec![third.clone()],
                None,
                "consumer-broken",
            ))
            .is_err()
    );
    let old = deployment
        .service
        .module_record(&ModuleId::parse("hello").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(old.revision, Revision(2));
    assert_eq!(
        old.observed_binding.unwrap().dependency_generations,
        vec![second.clone()]
    );
    assert!(old.sticky_reason.is_some());
    assert_eq!(
        get(deployment.application(), "/hello").await,
        (StatusCode::OK, b"GET /hello".to_vec())
    );

    deployment
        .service
        .deploy(request(
            signed("hello", "3", "/hello", false),
            "hello",
            3,
            Some(2),
            "/hello",
            vec![third.clone()],
            None,
            "consumer-second",
        ))
        .unwrap();
    let active = deployment
        .service
        .module_record(&ModuleId::parse("hello").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        active.observed_binding.unwrap().dependency_generations,
        vec![third]
    );
    assert_eq!(
        get(deployment.application(), "/hello").await,
        (StatusCode::OK, b"GET /hello".to_vec())
    );
    deployment
        .service
        .uninstall(&ModuleId::parse("hello").unwrap())
        .unwrap();
    deployment
        .service
        .uninstall(&ModuleId::parse("library").unwrap())
        .unwrap();
}

#[tokio::test]
async fn signed_worker_stream_component_reads_registered_host_service() {
    use protrus_runtime_wasm::{
        async_component_host::{AsyncStreamBridgeService, StreamProducerFuture},
        stream::{StreamFailure, StreamProducer},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct Producer {
        remaining: Vec<u8>,
        closed: Arc<AtomicUsize>,
    }
    impl StreamProducer for Producer {
        fn read(&mut self, credit: usize) -> Result<Option<Vec<u8>>, StreamFailure> {
            if self.remaining.is_empty() {
                return Ok(None);
            }
            let len = credit.min(self.remaining.len());
            Ok(Some(self.remaining.drain(..len).collect()))
        }
        fn close(&mut self) -> Result<(), StreamFailure> {
            self.closed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    struct Service(Arc<AtomicUsize>);
    impl AsyncStreamBridgeService for Service {
        fn open(&self, service: &str, version: &str, input: &[u8]) -> StreamProducerFuture<'_> {
            assert_eq!(
                (service, version, input),
                ("fixture-stream", "1", b"stream-input".as_slice())
            );
            let closed = self.0.clone();
            Box::pin(async move {
                Ok(Box::new(Producer {
                    remaining: b"stream-over-worker-uds".to_vec(),
                    closed,
                }) as Box<dyn StreamProducer>)
            })
        }
    }

    let directory = TestDirectory::new();
    let sockets = SocketDirectory(PathBuf::from(format!(
        "/tmp/ps-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 1_000_000
    )));
    let key = SigningKey::from_bytes(&[49; 32]);
    let deployment = WorkerProcessDeployment::from_config(WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: vec![],
        allowed_capabilities: BTreeSet::from(["stream".into()]),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: None,
        config: Default::default(),
        identity: None,
    })
    .unwrap();
    let closed = Arc::new(AtomicUsize::new(0));
    deployment
        .stream_bridges
        .register("fixture-stream", "1", Arc::new(Service(closed.clone())))
        .unwrap();
    let direct_host = deployment
        .stream_bridges
        .invocation_host(
            protrus_runtime_wasm::component_host::CancellationToken::default(),
            std::time::Instant::now() + Duration::from_secs(30),
            protrus_runtime_wasm::stream::DEFAULT_STREAM_TOTAL_BYTES,
        )
        .unwrap();
    let direct = protrus_runtime_wasm::async_component_host::invoke_component_http_stream_async(
        stream_fixture(),
        protrus_runtime_wasm::component_host::HttpRequest {
            method: "GET".into(),
            path: "/stream".into(),
            headers: vec![],
            body: vec![],
        },
        protrus_runtime_wasm::component_host::HttpLimits {
            max_request_body: 64 * 1024,
            max_response_body: 64 * 1024,
        },
        100_000_000,
        direct_host,
    )
    .await
    .expect("direct ABI 2 invocation");
    assert_eq!(
        direct.status,
        200,
        "{}",
        String::from_utf8_lossy(&direct.body)
    );
    assert_eq!(direct.body, b"/stream:stream-over-worker-uds");
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    let signed = SignedArtifact::sign(
        ArtifactBundle {
            manifest: ManifestV1 {
                verification: None,
                tests: Vec::new(),
                module_kind: None,
                exports: Vec::new(),
                uses: Vec::new(),
                isolation_mode: None,
                bridged_services: Vec::new(),
                api_version: "protrus/v1".into(),
                kind: "module".into(),
                id: ModuleId::parse("hello").unwrap(),
                version: "2".into(),
                component_abi_version: 2,
                scope: None,
                routes: vec![Route {
                    method: "GET".into(),
                    path: "/stream".into(),
                }],
                capabilities: vec!["stream".into()],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), stream_fixture().clone())]),
        },
        "host-test",
        &key,
    )
    .unwrap();
    let digest = signed.bundle.digest().unwrap().0;
    deployment
        .service
        .deploy(DeployRequest {
            idempotency_key: "worker-stream-route".into(),
            expected_revision: None,
            record: ModuleRecord {
                module_id: ModuleId::parse("hello").unwrap(),
                revision: Revision(1),
                scope: None,
                artifact_digest: digest,
                dependency_generations: vec![],
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", "/stream").unwrap()],
            signed_artifact: Some(signed),
        })
        .unwrap();
    let response = deployment
        .application()
        .oneshot(Request::get("/stream").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(body, b"/stream:stream-over-worker-uds".as_slice());
    assert_eq!(closed.load(Ordering::SeqCst), 2);
    deployment
        .service
        .uninstall(&ModuleId::parse("hello").unwrap())
        .unwrap();
}

#[test]
fn signed_worker_postgres_scope_routes_and_reuses_data_after_host_restart() {
    let docker = Command::new("docker")
        .args(["info", "--format", "{{.ServerVersion}}"])
        .output()
        .expect("Docker CLI is installed");
    assert!(
        docker.status.success(),
        "Docker daemon is required for this integration fixture"
    );

    let directory = TestDirectory::new();
    let sockets = SocketDirectory(std::env::temp_dir().join(format!(
        "pw-pg-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    let container_name = format!("protrus-worker-pg-{}", std::process::id());
    let container = Command::new("docker")
        .args([
            "run",
            "-d",
            "--rm",
            "--name",
            &container_name,
            "-e",
            "POSTGRES_PASSWORD=protrus-test-admin",
            "-p",
            "127.0.0.1::5432",
            "postgres:16-alpine",
        ])
        .output()
        .expect("start PostgreSQL container");
    assert!(
        container.status.success(),
        "could not start PostgreSQL: {}",
        String::from_utf8_lossy(&container.stderr)
    );
    let container_id = String::from_utf8_lossy(&container.stdout).trim().to_owned();
    struct Container(String);
    impl Drop for Container {
        fn drop(&mut self) {
            let _ = Command::new("docker").args(["rm", "-f", &self.0]).output();
        }
    }
    let _container = Container(container_id);
    let inspect = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{(index (index .NetworkSettings.Ports \"5432/tcp\") 0).HostPort}}",
            &container_name,
        ])
        .output()
        .expect("inspect PostgreSQL port");
    assert!(inspect.status.success());
    let port = String::from_utf8_lossy(&inspect.stdout).trim().to_owned();
    let database_url = format!("postgres://127.0.0.1:{port}/postgres");
    let password_file = directory.0.join("postgres-admin-password");
    std::fs::write(&password_file, "protrus-test-admin\n").unwrap();
    let key = SigningKey::from_bytes(&[43; 32]);
    let config = WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: Vec::new(),
        allowed_capabilities: BTreeSet::from(["db".into()]),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: Some(DatabaseProvisioningBootstrapConfig {
            database_url: database_url.clone(),
            admin_user: "postgres".into(),
            admin_password_file: Some(password_file),
            secret_directory: directory.0.join("scope-secrets"),
            container_db_host: "host.docker.internal".into(),
        }),
        config: serde_json::Map::from_iter([(
            "worker.db.scopes".into(),
            serde_json::json!(["test"]),
        )]),
        identity: None,
    };

    let mut admin = None;
    for _ in 0..40 {
        match postgres::Client::connect(
            &format!(
                "host=127.0.0.1 port={port} user=postgres password=protrus-test-admin dbname=postgres"
            ),
            postgres::NoTls,
        ) {
            Ok(client) => {
                admin = Some(client);
                break;
            }
            Err(_) => std::thread::sleep(Duration::from_millis(250)),
        }
    }
    let admin = admin.expect("PostgreSQL became ready");
    drop(admin);

    let deployment = WorkerProcessDeployment::from_config(config.clone()).unwrap();
    let generation_one = GenerationId("sha256:worker-pg-library-one".into());
    let generation_two = GenerationId("sha256:worker-pg-library-two".into());
    let generation_three = GenerationId("sha256:worker-pg-library-three".into());
    let library = dependency_worker_artifact(&key, "1");
    deployment
        .service
        .deploy(DeployRequest {
            idempotency_key: "worker-pg-library-one".into(),
            expected_revision: None,
            record: ModuleRecord {
                module_id: ModuleId::parse("library").unwrap(),
                revision: Revision(1),
                scope: Some("test".into()),
                artifact_digest: library.bundle.digest().unwrap().0,
                dependency_generations: vec![],
                provided_generation: Some(generation_one.clone()),
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", "/library").unwrap()],
            signed_artifact: Some(library),
        })
        .unwrap();
    let signed = scoped_worker_artifact(&key, &ModuleId::parse("hello").unwrap());
    let digest = signed.bundle.digest().unwrap().0;
    deployment
        .service
        .deploy(DeployRequest {
            idempotency_key: "worker-postgres-route-1".into(),
            expected_revision: None,
            record: ModuleRecord {
                module_id: ModuleId::parse("hello").unwrap(),
                revision: Revision(1),
                scope: Some("test".into()),
                artifact_digest: digest,
                dependency_generations: vec![generation_one.clone()],
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: Vec::new(),
                pending_cleanup: Vec::new(),
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", "/db").unwrap()],
            signed_artifact: Some(signed),
        })
        .unwrap();

    let library = dependency_worker_artifact(&key, "2");
    deployment
        .service
        .deploy(DeployRequest {
            idempotency_key: "worker-pg-library-two".into(),
            expected_revision: Some(Revision(1)),
            record: ModuleRecord {
                module_id: ModuleId::parse("library").unwrap(),
                revision: Revision(2),
                scope: Some("test".into()),
                artifact_digest: library.bundle.digest().unwrap().0,
                dependency_generations: vec![],
                provided_generation: Some(generation_two.clone()),
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", "/library").unwrap()],
            signed_artifact: Some(library),
        })
        .unwrap();
    let propagated = deployment
        .service
        .module_record(&ModuleId::parse("hello").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(propagated.revision, Revision(2));
    assert_eq!(
        propagated.dependency_generations,
        vec![generation_two.clone()]
    );

    let credential_file = directory.0.join("scope-secrets/scope-test.json");
    let credentials: serde_json::Value =
        serde_json::from_slice(&std::fs::read(credential_file).unwrap()).unwrap();
    let first_password = credentials["password"].as_str().unwrap().to_owned();
    let processes = Command::new("ps").args(["eww", "-A"]).output().unwrap();
    assert!(processes.status.success());
    let process_dump = String::from_utf8_lossy(&processes.stdout);
    assert!(
        !process_dump.contains(&first_password),
        "database password appeared in process argv/environment"
    );
    let mut scoped: postgres::Config = credentials["url"].as_str().unwrap().parse().unwrap();
    scoped
        .user(credentials["username"].as_str().unwrap())
        .password(credentials["password"].as_str().unwrap());
    scoped
        .connect(postgres::NoTls)
        .unwrap()
        .batch_execute(
            "CREATE TABLE records (id integer primary key, payload bytea not null);\
             INSERT INTO records VALUES (1, 'worker-db-ok'::bytea)",
        )
        .unwrap();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let response = runtime
        .block_on(
            deployment
                .application()
                .oneshot(Request::get("/db").body(Body::empty()).unwrap()),
        )
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        runtime
            .block_on(response.into_body().collect())
            .unwrap()
            .to_bytes(),
        b"worker-db-ok".as_slice()
    );

    // A CLOSED scope rejects its module on restart, but, as in Protean's reconcile, the host
    // still starts and leaves the module DEGRADED until the scope is reopened.
    let scopes = deployment.scope_admin().unwrap().unwrap();
    assert_eq!(scopes.close("test").unwrap().state, ScopeState::Closed);
    drop(scopes);
    drop(deployment);
    let closed = WorkerProcessDeployment::from_config(config.clone()).unwrap();
    assert_eq!(closed.reconcile_stored().unwrap(), 0);
    let skipped = |id: &str| {
        let record = closed
            .service
            .module_record(&ModuleId::parse(id).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(record.observed_state, ObservedState::Degraded);
        record.sticky_reason.unwrap()
    };
    let library = skipped("library");
    assert!(library.contains("is not ACTIVE"), "{library}");
    // The dependent fails too: its library generation was never republished.
    skipped("hello");
    let scopes = closed.scope_admin().unwrap().unwrap();
    assert_eq!(scopes.open("test").unwrap().state, ScopeState::Active);
    drop(scopes);
    drop(closed);

    let restarted = WorkerProcessDeployment::from_config(config).unwrap();
    assert_eq!(restarted.reconcile_stored().unwrap(), 2);
    let credentials: serde_json::Value = serde_json::from_slice(
        &std::fs::read(directory.0.join("scope-secrets/scope-test.json")).unwrap(),
    )
    .unwrap();
    assert_ne!(credentials["password"].as_str().unwrap(), first_password);
    let response = runtime
        .block_on(
            restarted
                .application()
                .oneshot(Request::get("/db").body(Body::empty()).unwrap()),
        )
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        runtime
            .block_on(response.into_body().collect())
            .unwrap()
            .to_bytes(),
        b"worker-db-ok".as_slice()
    );

    let reported = restarted
        .service
        .module_record(&ModuleId::parse("hello").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(reported.observed_state, ObservedState::Active);
    assert_eq!(reported.scope.as_deref(), Some("test"));
    assert_eq!(
        reported.observed_binding.as_ref().unwrap().artifact_digest,
        reported.artifact_digest
    );
    let source: std::sync::Arc<dyn protrus_web::ControlPlaneSource> = restarted.service.clone();
    assert!(source.runtime_id(&reported).is_some());
    runtime.block_on(assert_status_equivalence(
        source,
        restarted.application(),
        &reported,
    ));

    let scan = SecretScan(vec![
        ("rotated scope database password", first_password.clone()),
        (
            "scope database password",
            credentials["password"].as_str().unwrap().to_owned(),
        ),
        ("database admin password", "protrus-test-admin".into()),
    ]);
    scan.check_processes();
    scan.check_tree(&directory.0.join("state"));
    scan.check_tree(&directory.0.join("artifacts"));
    let source: std::sync::Arc<dyn protrus_web::ControlPlaneSource> = restarted.service.clone();
    runtime.block_on(scan.check_platform(source, restarted.application()));
    assert_worker_environment_is_cleared(&ModuleId::parse("hello").unwrap(), &sockets.0);

    let stored_artifact = directory
        .0
        .join("state/artifacts")
        .join(format!("{}.json", reported.artifact_digest));
    let artifact_bytes = std::fs::read(&stored_artifact).unwrap();
    std::fs::write(&stored_artifact, b"corrupt signed artifact fixture").unwrap();
    let library = dependency_worker_artifact(&key, "3");
    restarted
        .service
        .deploy(DeployRequest {
            idempotency_key: "worker-pg-library-three".into(),
            expected_revision: Some(Revision(2)),
            record: ModuleRecord {
                module_id: ModuleId::parse("library").unwrap(),
                revision: Revision(3),
                scope: Some("test".into()),
                artifact_digest: library.bundle.digest().unwrap().0,
                dependency_generations: vec![],
                provided_generation: Some(generation_three),
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", "/library").unwrap()],
            signed_artifact: Some(library),
        })
        .unwrap();
    let sticky = restarted
        .service
        .module_record(&reported.module_id)
        .unwrap()
        .unwrap();
    assert_eq!(sticky.revision, Revision(2));
    assert_eq!(sticky.dependency_generations, vec![generation_two]);
    assert!(sticky.sticky_reason.is_some());
    let response = runtime
        .block_on(
            restarted
                .application()
                .oneshot(Request::get("/db").body(Body::empty()).unwrap()),
        )
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        runtime
            .block_on(response.into_body().collect())
            .unwrap()
            .to_bytes(),
        b"worker-db-ok".as_slice()
    );
    std::fs::write(stored_artifact, artifact_bytes).unwrap();

    let scopes = restarted.scope_admin().unwrap().unwrap();
    assert_eq!(scopes.detach("test").unwrap().state, ScopeState::Detached);
    assert!(!directory.0.join("scope-secrets/scope-test.json").exists());
    let missing = runtime
        .block_on(
            restarted
                .application()
                .oneshot(Request::get("/db").body(Body::empty()).unwrap()),
        )
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(scopes.open("test").unwrap().state, ScopeState::Active);
    let renewed = restarted
        .database_credentials
        .as_ref()
        .unwrap()
        .ensure("test")
        .unwrap();
    let renewed: serde_json::Value =
        serde_json::from_slice(&std::fs::read(renewed.path).unwrap()).unwrap();
    let mut reopened: postgres::Config = renewed["url"].as_str().unwrap().parse().unwrap();
    reopened
        .user("test")
        .password(renewed["password"].as_str().unwrap());
    let row = reopened
        .connect(postgres::NoTls)
        .unwrap()
        .query_one("SELECT payload FROM records WHERE id = 1", &[])
        .unwrap();
    assert_eq!(row.get::<_, Vec<u8>>(0), b"worker-db-ok");

    scopes.set_allow_destroy(true);
    scopes.destroy("test", Some("test")).unwrap();
}

struct OciDockerCleanup {
    network: String,
    postgres: String,
    worker: String,
    gateway: String,
}

impl Drop for OciDockerCleanup {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.postgres, &self.worker, &self.gateway])
            .output();
        let _ = Command::new("docker")
            .args(["network", "rm", &self.network])
            .output();
    }
}

/// Shared Docker setup for the two OCI matrix cells: signed worker and gateway images, an
/// internal network, the gateway profile, and host config. PostgreSQL starts only for the
/// auto-provisioning cell, so each cell's run time is its own.
struct OciFixture {
    directory: TestDirectory,
    nonce: String,
    module_id: ModuleId,
    key: SigningKey,
    profile: SignedArtifact,
    config: HostBootstrapConfig,
    postgres_port: Option<String>,
    _cleanup: OciDockerCleanup,
    _control_guard: SocketDirectory,
}

fn oci_fixture(with_postgres: bool) -> OciFixture {
    use std::os::unix::fs::PermissionsExt;


    let directory = TestDirectory::new();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    // Both matrix cells run in one process and, with cached images, can start in the same
    // millisecond: the counter keeps their network and container names apart.
    static NEXT_FIXTURE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let nonce = format!(
        "{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
        NEXT_FIXTURE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let module_id = ModuleId::parse(format!("ocidb-{nonce}")).unwrap();
    let worker_container = format!("protrus-{module_id}-1");
    let gateway_container = format!("{worker_container}-gateway");
    docker_sweep::sweep_dead_runs();
    let worker_tag = "protrus-runtime-worker:fixture".to_owned();
    let gateway_tag = "protrus-runtime-gateway:fixture".to_owned();
    for (tag, dockerfile, context) in [
        (
            &worker_tag,
            root.join("poc/worker-container-fixture/Dockerfile.runtime"),
            root.clone(),
        ),
        (
            &gateway_tag,
            root.join("poc/worker-container-fixture/Dockerfile"),
            root.join("poc/worker-container-fixture"),
        ),
    ] {
        if tag == &worker_tag && std::env::var_os("PROTRUS_OCI_WORKER_IMAGE").is_some() {
            continue;
        }
        assert!(docker_sweep::build_fixture_image(tag, &dockerfile, &context));
    }
    let image_id = |tag: &str| -> String {
        let output = Command::new("docker")
            .args(["image", "inspect", tag, "--format", "{{.Id}}"])
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    let worker_image = image_id(&std::env::var("PROTRUS_OCI_WORKER_IMAGE").unwrap_or(worker_tag));
    let gateway_image = image_id(&gateway_tag);
    let network = format!("protrus-db-{nonce}");
    assert!(
        Command::new("docker")
            .args(["network", "create", "--internal", &network])
            .status()
            .unwrap()
            .success()
    );
    let pg_name = format!("protrus-pg-{nonce}");
    let cleanup = OciDockerCleanup {
        network: network.clone(),
        postgres: pg_name.clone(),
        worker: worker_container.clone(),
        gateway: gateway_container,
    };
    // Only the auto-provisioning cell needs a database; the AP-off cell runs without one.
    let postgres = with_postgres.then(|| {
        let reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = reservation.local_addr().unwrap().port().to_string();
        drop(reservation);
        let published_port = format!("127.0.0.1:{port}:{port}");
        let postgres_port = format!("port={port}");
        let pg = Command::new("docker")
            .args([
                "run",
                "-d",
                "--rm",
                "--name",
                &pg_name,
                "-e",
                "POSTGRES_PASSWORD=protrus-test-admin",
                "-p",
                &published_port,
                "postgres:16-alpine",
                "postgres",
                "-c",
                &postgres_port,
            ])
            .output()
            .unwrap();
        assert!(
            pg.status.success(),
            "{}",
            String::from_utf8_lossy(&pg.stderr)
        );
        assert!(
            Command::new("docker")
                .args(["network", "connect", "--alias", "pg", &network, &pg_name])
                .status()
                .unwrap()
                .success()
        );
        for attempt in 0..40 {
            if postgres::Client::connect(&format!("host=127.0.0.1 port={port} user=postgres password=protrus-test-admin dbname=postgres"), postgres::NoTls).is_ok() { break; }
            assert!(attempt < 39, "PostgreSQL did not become ready");
            std::thread::sleep(Duration::from_millis(250));
        }
        (format!("postgres://127.0.0.1:{port}/postgres"), port)
    });
    let postgres_port = postgres.as_ref().map(|(_, port)| port.clone());
    let database_url = postgres.map(|(url, _)| url);

    let key = SigningKey::from_bytes(&[47; 32]);
    let repository = FsArtifactRepository::new(directory.0.join("state"));
    let profile = SignedArtifact::sign(
        ArtifactBundle {
            manifest: ManifestV1 {
                verification: None,
                tests: Vec::new(),
                module_kind: None,
                exports: Vec::new(),
                uses: Vec::new(),
                isolation_mode: None,
                bridged_services: Vec::new(),
                api_version: "protrus/v1".into(),
                kind: "gateway-profile".into(),
                id: ModuleId::parse("gateway-profile").unwrap(),
                version: "1".into(),
                component_abi_version: 1,
                scope: None,
                routes: vec![],
                capabilities: vec![],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([(
                "gateway-image.digest".into(),
                gateway_image.as_bytes().to_vec(),
            )]),
        },
        "host-test",
        &key,
    )
    .unwrap();
    let profile_digest = repository.publish(&profile).unwrap();
    let password_file = directory.0.join("postgres-admin-password");
    std::fs::write(&password_file, "protrus-test-admin\n").unwrap();
    let control_guard = SocketDirectory(PathBuf::from(format!(
        "/tmp/pc-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 1_000_000
    )));
    let control_root = control_guard.0.clone();
    std::fs::create_dir_all(&control_root).unwrap();
    std::fs::set_permissions(&control_root, std::fs::Permissions::from_mode(0o777)).unwrap();
    let control_secret_file = control_root.join("secret");
    std::fs::write(&control_secret_file, "fixture-control-secret").unwrap();
    std::fs::set_permissions(&control_secret_file, std::fs::Permissions::from_mode(0o444)).unwrap();
    let config = HostBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: control_root,
        control_secret_file,
        worker_image_digest: worker_image,
        gateway_image_digest: gateway_image,
        gateway_profile_artifact_digest: profile_digest.0,
        worker_network: network,
        worker_command: vec![],
        gateway_command: vec!["node".into(), "/fixture/gateway.js".into()],
        allowed_capabilities: BTreeSet::from(["db".into()]),
        pair_watch_interval_ms: 1_000,
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: database_url.map(|database_url| {
            DatabaseProvisioningBootstrapConfig {
                database_url,
                admin_user: "postgres".into(),
                admin_password_file: Some(password_file),
                secret_directory: directory.0.join("scope-secrets"),
                container_db_host: "pg".into(),
            }
        }),
        config: serde_json::Map::from_iter([(
            "worker.db.scopes".into(),
            serde_json::json!(["test"]),
        )]),
        identity: None,
    };
    OciFixture {
        directory,
        nonce,
        module_id,
        key,
        profile,
        config,
        postgres_port,
        _cleanup: cleanup,
        _control_guard: control_guard,
    }
}

#[test]
#[ignore = "builds production Linux worker image and requires Docker PostgreSQL"]
fn signed_oci_postgres_scope_routes_and_reuses_data_after_host_restart() {
    use std::sync::Arc;

    let OciFixture {
        directory,
        module_id,
        key,
        config,
        postgres_port,
        _cleanup,
        _control_guard,
        ..
    } = oci_fixture(true);
    let port = postgres_port.expect("auto-provisioning fixture starts PostgreSQL");
    let make_deployment = || {
        DockerOciBootstrap::from_config(
            config.clone(),
            Arc::new(|| Ok(b"fixture-control-secret".to_vec())),
            BTreeSet::from(["db".into()]),
        )
        .unwrap()
        .into_deployment(64 * 1024)
    };
    let deployment = make_deployment();
    let generation_one = GenerationId("sha256:oci-library-one".into());
    let generation_two = GenerationId("sha256:oci-library-two".into());
    let generation_three = GenerationId("sha256:oci-library-three".into());
    let library = dependency_worker_artifact(&key, "1");
    deployment
        .service
        .deploy(DeployRequest {
            idempotency_key: "oci-library-one".into(),
            expected_revision: None,
            record: ModuleRecord {
                module_id: ModuleId::parse("library").unwrap(),
                revision: Revision(1),
                scope: Some("test".into()),
                artifact_digest: library.bundle.digest().unwrap().0,
                dependency_generations: vec![],
                provided_generation: Some(generation_one.clone()),
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", "/library").unwrap()],
            signed_artifact: Some(library),
        })
        .unwrap();
    let signed = scoped_worker_artifact(&key, &module_id);
    let digest = signed.bundle.digest().unwrap().0;
    let record = ModuleRecord {
        module_id: module_id.clone(),
        revision: Revision(1),
        scope: Some("test".into()),
        artifact_digest: digest,
        dependency_generations: vec![generation_one.clone()],
        provided_generation: None,
        observed_binding: None,
        sticky_reason: None,
        routes: vec![],
        pending_cleanup: vec![],
        desired_state: DesiredState::Active,
        observed_state: ObservedState::Absent,
    };
    deployment
        .service
        .deploy(DeployRequest {
            idempotency_key: "oci-db-first".into(),
            expected_revision: None,
            record: record.clone(),
            routes: vec![RouteKey::parse("GET", "/db").unwrap()],
            signed_artifact: Some(signed),
        })
        .unwrap();
    let library = dependency_worker_artifact(&key, "2");
    deployment
        .service
        .deploy(DeployRequest {
            idempotency_key: "oci-library-two".into(),
            expected_revision: Some(Revision(1)),
            record: ModuleRecord {
                module_id: ModuleId::parse("library").unwrap(),
                revision: Revision(2),
                scope: Some("test".into()),
                artifact_digest: library.bundle.digest().unwrap().0,
                dependency_generations: vec![],
                provided_generation: Some(generation_two.clone()),
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", "/library").unwrap()],
            signed_artifact: Some(library),
        })
        .unwrap();
    let propagated = deployment
        .service
        .module_record(&record.module_id)
        .unwrap()
        .unwrap();
    assert_eq!(propagated.revision, Revision(2));
    assert_eq!(
        propagated.dependency_generations,
        vec![generation_two.clone()]
    );
    let propagated_worker = format!("protrus-{module_id}-2");
    let propagated_gateway = format!("{propagated_worker}-gateway");
    struct PropagatedPairCleanup(String, String);
    impl Drop for PropagatedPairCleanup {
        fn drop(&mut self) {
            let _ = Command::new("docker")
                .args(["rm", "-f", &self.0, &self.1])
                .output();
        }
    }
    let _propagated_pair_cleanup =
        PropagatedPairCleanup(propagated_worker.clone(), propagated_gateway.clone());
    let host_credentials: serde_json::Value = serde_json::from_slice(
        &std::fs::read(directory.0.join("scope-secrets/scope-test.json")).unwrap(),
    )
    .unwrap();
    let first_password = host_credentials["password"].as_str().unwrap().to_owned();
    let oci_credentials: serde_json::Value = serde_json::from_slice(
        &std::fs::read(directory.0.join("scope-secrets/oci-scope-test.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        oci_credentials["url"],
        format!("postgres://pg:{port}/postgres")
    );
    let inspect = Command::new("docker")
        .args(["inspect", &propagated_worker])
        .output()
        .unwrap();
    assert!(inspect.status.success());
    assert!(
        !inspect
            .stdout
            .windows(first_password.len())
            .any(|window| window == first_password.as_bytes())
    );
    assert!(Command::new("docker").args(["exec", &propagated_worker, "sh", "-c", "test -r /run/protrus/db-credentials.json && test ! -w /run/protrus/db-credentials.json"]).status().unwrap().success());
    let mut scoped: postgres::Config = host_credentials["url"].as_str().unwrap().parse().unwrap();
    scoped.user("test").password(&first_password);
    scoped.connect(postgres::NoTls).unwrap().batch_execute(
        "CREATE TABLE records (id integer primary key, payload bytea not null); INSERT INTO records VALUES (1, 'worker-db-ok'::bytea)",
    ).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let request = || Request::get("/db").body(Body::empty()).unwrap();
    let route = |deployment: &protrus_host::DockerOciDeployment| {
        let source: Arc<dyn protrus_web::ControlPlaneSource> = deployment.service.clone();
        protrus_web::router_with_worker_dispatch(
            source,
            deployment.router.clone(),
            deployment.worker_proxy.clone(),
        )
    };
    let response = runtime
        .block_on(route(&deployment).oneshot(request()))
        .unwrap();
    let status = response.status();
    let body = runtime
        .block_on(response.into_body().collect())
        .unwrap()
        .to_bytes();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"worker-db-ok".as_slice());
    drop(deployment);
    let restarted = make_deployment();
    let outcomes = restarted.service.reconcile_stored().unwrap();
    assert!(outcomes.into_iter().all(|outcome| outcome.is_ok()));
    let rotated: serde_json::Value = serde_json::from_slice(
        &std::fs::read(directory.0.join("scope-secrets/scope-test.json")).unwrap(),
    )
    .unwrap();
    assert_ne!(rotated["password"].as_str().unwrap(), first_password);
    let response = runtime
        .block_on(route(&restarted).oneshot(request()))
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        runtime
            .block_on(response.into_body().collect())
            .unwrap()
            .to_bytes(),
        b"worker-db-ok".as_slice()
    );
    let reported = restarted
        .service
        .module_record(&record.module_id)
        .unwrap()
        .unwrap();
    assert_eq!(reported.observed_state, ObservedState::Active);
    assert_eq!(reported.scope.as_deref(), Some("test"));
    assert_eq!(
        reported.observed_binding.as_ref().unwrap().artifact_digest,
        reported.artifact_digest
    );
    let source: Arc<dyn protrus_web::ControlPlaneSource> = restarted.service.clone();
    assert!(source.runtime_id(&reported).is_some());
    runtime.block_on(assert_status_equivalence(
        source,
        route(&restarted),
        &reported,
    ));
    let scan = SecretScan(vec![
        ("OCI control secret", "fixture-control-secret".into()),
        ("rotated scope database password", first_password.clone()),
        (
            "scope database password",
            rotated["password"].as_str().unwrap().to_owned(),
        ),
        ("database admin password", "protrus-test-admin".into()),
    ]);
    scan.check_processes();
    scan.check_containers();
    scan.check_tree(&directory.0.join("state"));
    scan.check_tree(&directory.0.join("artifacts"));
    runtime.block_on(scan.check_platform(restarted.service.clone(), route(&restarted)));

    let stored_artifact = directory
        .0
        .join("state/artifacts")
        .join(format!("{}.json", reported.artifact_digest));
    let artifact_bytes = std::fs::read(&stored_artifact).unwrap();
    std::fs::write(&stored_artifact, b"corrupt signed artifact fixture").unwrap();
    let library = dependency_worker_artifact(&key, "3");
    restarted
        .service
        .deploy(DeployRequest {
            idempotency_key: "oci-library-three".into(),
            expected_revision: Some(Revision(2)),
            record: ModuleRecord {
                module_id: ModuleId::parse("library").unwrap(),
                revision: Revision(3),
                scope: Some("test".into()),
                artifact_digest: library.bundle.digest().unwrap().0,
                dependency_generations: vec![],
                provided_generation: Some(generation_three),
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", "/library").unwrap()],
            signed_artifact: Some(library),
        })
        .unwrap();
    let sticky = restarted
        .service
        .module_record(&reported.module_id)
        .unwrap()
        .unwrap();
    assert_eq!(sticky.revision, Revision(2));
    assert_eq!(sticky.dependency_generations, vec![generation_two]);
    assert!(sticky.sticky_reason.is_some());
    let response = runtime
        .block_on(route(&restarted).oneshot(request()))
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        runtime
            .block_on(response.into_body().collect())
            .unwrap()
            .to_bytes(),
        b"worker-db-ok".as_slice()
    );
    std::fs::write(stored_artifact, artifact_bytes).unwrap();

    let scopes = DbScopeAdmin::new(
        restarted.database_credentials.clone().unwrap(),
        restarted.service.clone(),
    )
    .unwrap();
    assert_eq!(scopes.detach("test").unwrap().state, ScopeState::Detached);
    assert!(!directory.0.join("scope-secrets/scope-test.json").exists());
    assert!(
        !directory
            .0
            .join("scope-secrets/oci-scope-test.json")
            .exists()
    );
    let missing = runtime
        .block_on(route(&restarted).oneshot(request()))
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(scopes.open("test").unwrap().state, ScopeState::Active);
    let renewed = restarted
        .database_credentials
        .as_ref()
        .unwrap()
        .ensure("test")
        .unwrap();
    let renewed: serde_json::Value =
        serde_json::from_slice(&std::fs::read(renewed.path).unwrap()).unwrap();
    let mut reopened: postgres::Config = renewed["url"].as_str().unwrap().parse().unwrap();
    reopened
        .user("test")
        .password(renewed["password"].as_str().unwrap());
    let row = reopened
        .connect(postgres::NoTls)
        .unwrap()
        .query_one("SELECT payload FROM records WHERE id = 1", &[])
        .unwrap();
    assert_eq!(row.get::<_, Vec<u8>>(0), b"worker-db-ok");
    scopes.set_allow_destroy(true);
    scopes.destroy("test", Some("test")).unwrap();
}

#[test]
#[ignore = "builds production Linux worker image and runs signed OCI pairs in Docker"]
fn signed_oci_provisioning_off_keeps_sticky_route_and_reports_status() {
    use std::{os::unix::fs::PermissionsExt, sync::Arc};

    let OciFixture {
        directory,
        nonce,
        key,
        profile,
        config,
        _cleanup,
        _control_guard,
        ..
    } = oci_fixture(false);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut off_config = config.clone();
    off_config.state_root = directory.0.join("off-state");
    off_config.artifact_root = directory.0.join("off-artifacts");
    off_config.control_socket_root = directory.0.join("off-control");
    off_config.database_provisioning = None;
    std::fs::create_dir_all(&off_config.control_socket_root).unwrap();
    std::fs::set_permissions(
        &off_config.control_socket_root,
        std::fs::Permissions::from_mode(0o777),
    )
    .unwrap();
    let off_repository = FsArtifactRepository::new(&off_config.state_root);
    let off_profile_digest = off_repository.publish(&profile).unwrap();
    off_config.gateway_profile_artifact_digest = off_profile_digest.0;
    let off_deployment = DockerOciBootstrap::from_config(
        off_config.clone(),
        Arc::new(|| Ok(b"fixture-control-secret".to_vec())),
        BTreeSet::from(["db".into()]),
    )
    .unwrap()
    .into_deployment(64 * 1024);
    let off_library_id = ModuleId::parse(format!("liboff-{nonce}")).unwrap();
    let off_consumer_id = ModuleId::parse(format!("ocoff-{nonce}")).unwrap();
    let off_generation_one = GenerationId(format!("sha256:oci-off-{nonce}-one"));
    let off_generation_two = GenerationId(format!("sha256:oci-off-{nonce}-two"));
    let off_worker = format!("protrus-{off_consumer_id}-1");
    let off_library_one = format!("protrus-{off_library_id}-1");
    let off_library_two = format!("protrus-{off_library_id}-2");
    struct OffPairCleanup(Vec<String>);
    impl Drop for OffPairCleanup {
        fn drop(&mut self) {
            let mut args = vec!["rm".to_owned(), "-f".to_owned()];
            args.extend(self.0.iter().cloned());
            let _ = Command::new("docker").args(args).output();
        }
    }
    let _off_pair_cleanup = OffPairCleanup(
        [
            off_worker.clone(),
            format!("{off_worker}-gateway"),
            off_library_one.clone(),
            format!("{off_library_one}-gateway"),
            off_library_two.clone(),
            format!("{off_library_two}-gateway"),
        ]
        .into(),
    );
    let off_signed = |id: &ModuleId, version: &str, path: &str| {
        let mut bundle = dependency_worker_artifact(&key, version).bundle;
        bundle.manifest.id = id.clone();
        bundle.manifest.scope = None;
        bundle.manifest.routes = vec![Route {
            method: "GET".into(),
            path: path.into(),
        }];
        bundle.manifest.capabilities.clear();
        SignedArtifact::sign(bundle, "host-test", &key).unwrap()
    };
    let deploy_off = |artifact: SignedArtifact,
                      id: &ModuleId,
                      revision: u64,
                      expected: Option<u64>,
                      path: &str,
                      dependencies: Vec<GenerationId>,
                      provided: Option<GenerationId>,
                      request_key: &str| {
        let digest = artifact.bundle.digest().unwrap().0;
        off_deployment.service.deploy(DeployRequest {
            idempotency_key: request_key.into(),
            expected_revision: expected.map(Revision),
            record: ModuleRecord {
                module_id: id.clone(),
                revision: Revision(revision),
                scope: None,
                artifact_digest: digest,
                dependency_generations: dependencies,
                provided_generation: provided,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", path).unwrap()],
            signed_artifact: Some(artifact),
        })
    };
    deploy_off(
        off_signed(&off_library_id, "1", "/off-library"),
        &off_library_id,
        1,
        None,
        "/off-library",
        vec![],
        Some(off_generation_one.clone()),
        "oci-off-library-one",
    )
    .unwrap();
    let off_consumer_artifact = off_signed(&off_consumer_id, "1", "/off");
    deploy_off(
        off_consumer_artifact.clone(),
        &off_consumer_id,
        1,
        None,
        "/off",
        vec![off_generation_one.clone()],
        None,
        "oci-off-consumer-one",
    )
    .unwrap();
    let off_digest = off_consumer_artifact.bundle.digest().unwrap().0;
    let off_artifact_path = off_config
        .state_root
        .join("artifacts")
        .join(format!("{off_digest}.json"));
    let off_artifact_bytes = std::fs::read(&off_artifact_path).unwrap();
    std::fs::write(&off_artifact_path, b"corrupt signed artifact fixture").unwrap();
    deploy_off(
        off_signed(&off_library_id, "2", "/off-library"),
        &off_library_id,
        2,
        Some(1),
        "/off-library",
        vec![],
        Some(off_generation_two),
        "oci-off-library-two",
    )
    .unwrap();
    let off_sticky = off_deployment
        .service
        .module_record(&off_consumer_id)
        .unwrap()
        .unwrap();
    assert_eq!(off_sticky.revision, Revision(1));
    assert_eq!(off_sticky.dependency_generations, vec![off_generation_one]);
    assert!(off_sticky.sticky_reason.is_some());
    let off_source: Arc<dyn protrus_web::ControlPlaneSource> = off_deployment.service.clone();
    let off_router = || {
        protrus_web::router_with_worker_dispatch(
            off_source.clone(),
            off_deployment.router.clone(),
            off_deployment.worker_proxy.clone(),
        )
    };
    let response = runtime
        .block_on(off_router().oneshot(Request::get("/off").body(Body::empty()).unwrap()))
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        runtime
            .block_on(response.into_body().collect())
            .unwrap()
            .to_bytes(),
        b"GET /off".as_slice()
    );
    let off_reported = off_deployment
        .service
        .module_record(&off_consumer_id)
        .unwrap()
        .unwrap();
    assert!(off_source.runtime_id(&off_reported).is_some());
    runtime.block_on(assert_status_equivalence(
        off_source.clone(),
        off_router(),
        &off_reported,
    ));
    std::fs::write(off_artifact_path, off_artifact_bytes).unwrap();
    let scan = SecretScan(vec![("OCI control secret", "fixture-control-secret".into())]);
    scan.check_processes();
    scan.check_containers();
    scan.check_tree(&off_config.state_root);
    scan.check_tree(&off_config.artifact_root);
    runtime.block_on(scan.check_platform(off_source.clone(), off_router()));
}

#[tokio::test]
async fn a_guest_trap_is_kept_with_its_frames_for_the_debug_surface() {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[47; 32]);
    let database_path = directory.0.join("trap.sqlite");
    let database_url = format!("sqlite://{}?mode=rwc", database_path.display());
    let pool = sqlx::SqlitePool::connect(&database_url).await.unwrap();
    // The fixture's `/db-trap` deletes row 1 and then executes `unreachable`.
    sqlx::query("CREATE TABLE records (id INTEGER PRIMARY KEY, payload BLOB NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO records (id, payload) VALUES (1, x'00')")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let mut granted = config(&directory, &key);
    granted.sqlite_scopes.insert("test".into(), database_url);
    granted
        .module_db_scopes
        .insert("hello".into(), BTreeSet::from(["test".into()]));
    let deployment = AsyncWasmDeployment::from_config(granted).unwrap();
    let mut bundle = artifact(&key, "1", &["db"]).bundle;
    bundle.manifest.routes.push(Route {
        method: "GET".into(),
        path: "/db-trap".into(),
    });
    let signed = SignedArtifact::sign(bundle, "host-test", &key).unwrap();
    let mut request = deploy_request(signed, 1, None, "trap");
    request.routes.push(RouteKey::parse("GET", "/db-trap").unwrap());
    deployment.deploy(request).unwrap();

    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);
    assert!(deployment.traces.traps().recent(None, 0, 10).is_empty(), "a served request records no trap");
    assert_eq!(get(deployment.router(), "/db-trap").await.0, StatusCode::INTERNAL_SERVER_ERROR);
    let traps = deployment.traces.traps().recent(Some("hello"), 0, 10);
    assert_eq!(traps.len(), 1, "{traps:?}");
    assert_eq!((traps[0].module_id.as_str(), traps[0].revision), ("hello", 1));
    assert!(traps[0].trap.contains("unreachable"), "{}", traps[0].trap);
    assert!(!traps[0].frames.is_empty());
    assert!(traps[0].frames.iter().all(|frame| frame.file.as_deref().is_none_or(|file| !file.contains('/'))));
}

#[tokio::test]
async fn a_debug_session_stops_a_request_at_a_function_breakpoint_and_resumes_it() {
    use protrus_runtime_wasm::debug_session::{BreakpointSpec, Resume, StepDepth};
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[49; 32]);
    let deployment = AsyncWasmDeployment::from_config(config(&directory, &key)).unwrap();
    let mut bundle = artifact(&key, "1", &[]).bundle;
    bundle.manifest.routes.push(Route {
        method: "GET".into(),
        path: "/trap".into(),
    });
    let signed = SignedArtifact::sign(bundle, "host-test", &key).unwrap();
    let mut request = deploy_request(signed, 1, None, "debug-session");
    request
        .routes
        .push(RouteKey::parse("GET", "/trap").unwrap());
    deployment.deploy(request).unwrap();

    // The trap names the guest function that also serves `/hello`.
    assert_eq!(
        get(deployment.router(), "/trap").await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    let handler = deployment.traces.traps().recent(Some("hello"), 0, 1)[0].frames[0]
        .function
        .clone();

    let sessions = deployment.invocations.debug_sessions().clone();
    let session = sessions.launch("hello").unwrap();
    session.set_breakpoint(BreakpointSpec::Function(handler.clone()));
    let request = tokio::spawn(get(deployment.router(), "/hello"));
    let stop = session
        .await_stop(Duration::from_secs(10))
        .await
        .expect("the request stops");
    assert_eq!((stop.module_id.as_str(), stop.revision), ("hello", 1));
    assert_eq!(stop.frames[0].function, handler);
    assert!(
        !stop.frames[0].locals.is_empty(),
        "the handler's locals are read"
    );
    assert!(
        !request.is_finished(),
        "the request waits at the breakpoint"
    );

    // A step stops again one instruction on, in the same request.
    assert!(session.resume(Resume::Step(StepDepth::Into)));
    let stepped = session
        .await_stop(Duration::from_secs(10))
        .await
        .expect("the step stops");
    assert!(stepped.seq > stop.seq);
    assert_ne!(
        (stepped.frames.len(), stepped.frames[0].offset),
        (stop.frames.len(), stop.frames[0].offset)
    );
    assert!(session.resume(Resume::Continue));
    assert_eq!(
        request.await.unwrap(),
        (StatusCode::OK, b"GET /hello".to_vec())
    );

    // Terminating releases a stopped request; later requests run without the session.
    let request = tokio::spawn(get(deployment.router(), "/hello"));
    session
        .await_stop(Duration::from_secs(10))
        .await
        .expect("the request stops");
    assert!(sessions.terminate(&session.id));
    assert_eq!(request.await.unwrap().0, StatusCode::OK);
    assert_eq!(get(deployment.router(), "/hello").await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_debug_session_stops_at_a_source_line_and_steps_by_line() {
    use protrus_runtime_wasm::debug_session::{BreakpointSpec, Resume, StepDepth};
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[50; 32]);
    let deployment = AsyncWasmDeployment::from_config(config(&directory, &key)).unwrap();
    let mut bundle = artifact(&key, "1", &[]).bundle;
    bundle
        .files
        .insert("component.wasm".into(), debug_fixture().clone());
    let signed = SignedArtifact::sign(bundle, "host-test", &key).unwrap();
    deployment
        .deploy(deploy_request(signed, 1, None, "debug-lines"))
        .unwrap();

    // The guest's `/trap` check runs for every request, `/hello` included.
    let source = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../poc/module-component/src/lib.rs"),
    )
    .unwrap();
    let line = source
        .lines()
        .position(|text| text.contains(r#"request.path == "/trap""#))
        .unwrap() as u32
        + 1;

    let sessions = deployment.invocations.debug_sessions().clone();
    let session = sessions.launch("hello").unwrap();
    session.set_breakpoint(BreakpointSpec::Line {
        file: "lib.rs".into(),
        line,
    });
    let request = tokio::spawn(get(deployment.router(), "/hello"));
    let stop = session
        .await_stop(Duration::from_secs(10))
        .await
        .expect("the request stops at the line");
    let top = &stop.frames[0];
    assert_eq!(
        (top.file.as_deref(), top.line),
        (Some("lib.rs"), Some(line)),
        "{top:?}"
    );
    assert!(
        stop.location().ends_with(&format!("lib.rs:{line}")),
        "{}",
        stop.location()
    );

    // Over steps to another line of the same function.
    assert!(session.resume(Resume::Step(StepDepth::Over)));
    let stepped = session
        .await_stop(Duration::from_secs(10))
        .await
        .expect("the step stops");
    let next = &stepped.frames[0];
    assert_eq!(stepped.frames.len(), stop.frames.len(), "{next:?}");
    assert_eq!(next.file.as_deref(), Some("lib.rs"));
    assert_ne!(next.line, Some(line), "{next:?}");
    assert!(session.resume(Resume::Continue));
    assert_eq!(
        request.await.unwrap(),
        (StatusCode::OK, b"GET /hello".to_vec())
    );
    sessions.terminate(&session.id);
}

#[tokio::test]
async fn a_worker_reports_its_guest_trap_to_the_host_proxy() {
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(std::env::temp_dir().join(format!(
        "pw-trap-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    let key = SigningKey::from_bytes(&[48; 32]);
    let deployment = WorkerProcessDeployment::from_config(WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: Vec::new(),
        allowed_capabilities: BTreeSet::new(),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: None,
        config: Default::default(),
        identity: None,
    })
    .unwrap();
    let traps = std::sync::Arc::new(protrus_observe::TrapStore::new(8));
    deployment.worker_proxy.record_traps_into(traps.clone());
    // The fixture's `/trap` executes `unreachable`.
    let mut bundle = artifact(&key, "1", &[]).bundle;
    bundle.manifest.routes.push(Route {
        method: "GET".into(),
        path: "/trap".into(),
    });
    let signed = SignedArtifact::sign(bundle, "host-test", &key).unwrap();
    let mut request = deploy_request(signed, 1, None, "worker-trap");
    request
        .routes
        .push(RouteKey::parse("GET", "/trap").unwrap());
    deployment.service.deploy(request).unwrap();

    assert_eq!(
        get(deployment.application(), "/hello").await.0,
        StatusCode::OK
    );
    assert!(
        traps.recent(None, 0, 10).is_empty(),
        "a served request reports no trap"
    );
    let response = deployment
        .application()
        .oneshot(Request::get("/trap").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        response
            .headers()
            .get(protrus_runtime_worker::GUEST_TRAP_HEADER)
            .is_none()
    );
    let recorded = traps.recent(Some("hello"), 0, 10);
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    assert_eq!(
        (recorded[0].module_id.as_str(), recorded[0].revision),
        ("hello", 1)
    );
    assert!(
        recorded[0].trap.contains("unreachable"),
        "{}",
        recorded[0].trap
    );
    assert!(!recorded[0].frames.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn configured_signer_keys_reach_the_gate_and_the_worker_launch() {
    use base64::Engine as _;
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(std::env::temp_dir().join(format!(
        "pw-signers-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    let bootstrap = SigningKey::from_bytes(&[53; 32]);
    let rotated = SigningKey::from_bytes(&[54; 32]);
    let deployment = WorkerProcessDeployment::from_config(WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: Vec::new(),
        allowed_capabilities: BTreeSet::new(),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&bootstrap))]),
        database_provisioning: None,
        config: Default::default(),
        identity: None,
    })
    .unwrap();
    let mut registry = protrus_config::ConfigRegistry::default();
    deployment.bind_config(&mut registry).unwrap();
    let config = protrus_config::ConfigService::new(registry);
    let set_keys = |keys: serde_json::Value| {
        let patch = serde_json::json!({"gate.signature.keys": keys});
        let result = config.apply(patch.as_object().unwrap(), "rest");
        assert!(result.applied, "{:?}", result.outcomes);
    };
    let rotated_artifact = |version: &str| {
        let bundle = artifact(&bootstrap, version, &[]).bundle;
        SignedArtifact::sign(bundle, "rotated", &rotated).unwrap()
    };

    let mut der = vec![0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00];
    der.extend_from_slice(rotated.verifying_key().as_bytes());
    let encoded = base64::engine::general_purpose::STANDARD.encode(der);
    assert!(deployment
        .service
        .deploy(deploy_request(rotated_artifact("1"), 1, None, "signers-1"))
        .is_err());
    set_keys(serde_json::json!({"rotated": encoded}));
    assert!(config.get("gate.signature.keys").unwrap().live_applicable);
    // The gate admits the configured signer, and so does the worker launch, which verifies again.
    deployment
        .service
        .deploy(deploy_request(rotated_artifact("1"), 1, None, "signers-2"))
        .unwrap();
    assert_eq!(get(deployment.application(), "/hello").await.0, StatusCode::OK);

    // Removed again, the next deploy by that signer is refused.
    set_keys(serde_json::json!({}));
    assert!(deployment
        .service
        .deploy(deploy_request(rotated_artifact("2"), 2, Some(1), "signers-3"))
        .is_err());
    deployment.shutdown_workers();
}

#[tokio::test(flavor = "multi_thread")]
async fn host_shutdown_stops_every_worker_with_the_live_grace() {
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(std::env::temp_dir().join(format!(
        "pw-shutdown-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    let key = SigningKey::from_bytes(&[52; 32]);
    let deployment = WorkerProcessDeployment::from_config(WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: Vec::new(),
        allowed_capabilities: BTreeSet::new(),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: None,
        config: Default::default(),
        identity: None,
    })
    .unwrap();
    let mut registry = protrus_config::ConfigRegistry::default();
    deployment.bind_config(&mut registry).unwrap();
    let grace = registry.get("worker.shutdown-grace-ms").unwrap();
    assert!(grace.live_applicable());
    assert_eq!(grace.value(), serde_json::json!(5000));

    let signed = artifact(&key, "1", &[]);
    deployment
        .service
        .deploy(deploy_request(signed, 1, None, "worker-shutdown"))
        .unwrap();
    assert_eq!(get(deployment.application(), "/hello").await.0, StatusCode::OK);

    // A worker exits on SIGTERM well inside the 5 s grace.
    let started = std::time::Instant::now();
    assert_eq!(deployment.shutdown_workers(), 1);
    assert!(started.elapsed() < Duration::from_secs(4), "{:?}", started.elapsed());
    assert_ne!(get(deployment.application(), "/hello").await.0, StatusCode::OK);
    assert_eq!(deployment.shutdown_workers(), 0);
    let left: Vec<_> = std::fs::read_dir(&sockets.0)
        .map(|entries| entries.flatten().map(|entry| entry.file_name()).collect())
        .unwrap_or_default();
    assert!(
        left.iter().all(|name| !name.to_string_lossy().ends_with(".sock")),
        "control sockets left behind: {left:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_debug_session_stops_a_request_in_the_worker_and_skips_the_request_timeout() {
    use protrus_runtime_wasm::debug_session::{BreakpointSpec, Resume, StepDepth};
    use protrus_web::DebugBackend;
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(std::env::temp_dir().join(format!(
        "pw-debug-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    let key = SigningKey::from_bytes(&[51; 32]);
    let deployment = WorkerProcessDeployment::from_config(WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: Vec::new(),
        allowed_capabilities: BTreeSet::new(),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(&key))]),
        database_provisioning: None,
        config: Default::default(),
        identity: None,
    })
    .unwrap();
    let traps = std::sync::Arc::new(protrus_observe::TrapStore::new(8));
    deployment.worker_proxy.record_traps_into(traps.clone());
    let mut bundle = artifact(&key, "1", &[]).bundle;
    bundle.manifest.routes.push(Route {
        method: "GET".into(),
        path: "/trap".into(),
    });
    let signed = SignedArtifact::sign(bundle, "host-test", &key).unwrap();
    let mut request = deploy_request(signed, 1, None, "worker-debug");
    request
        .routes
        .push(RouteKey::parse("GET", "/trap").unwrap());
    deployment.service.deploy(request).unwrap();
    let module_id = ModuleId::parse("hello").unwrap();

    // The trap names the guest function that also serves `/hello`.
    assert_eq!(
        get(deployment.application(), "/trap").await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    let handler = traps.recent(Some("hello"), 0, 1)[0].frames[0]
        .function
        .clone();

    let relay = protrus_host::worker_debug::WorkerDebugRelay::new(
        deployment.worker_proxy.clone(),
        deployment.service.clone(),
        Duration::from_secs(60),
    );
    assert_eq!(
        relay.launch("absent").await,
        Err("module absent has no running worker".into())
    );
    let session = relay.launch("hello").await.unwrap();
    assert!(deployment.worker_proxy.is_debugging(&module_id));
    assert_eq!(
        relay.launch("hello").await,
        Err(format!("module hello already has debug session {session}"))
    );
    relay
        .set_breakpoint(&session, BreakpointSpec::Function(handler.clone()))
        .await
        .unwrap();
    // The watchdog is shorter than the pause below; a debugged module's requests skip it. It
    // still leaves room for an ordinary request, which compiles the component on a slow runner.
    deployment.worker_proxy.set_request_timeout_millis(2_000);

    let request = tokio::spawn(get(deployment.application(), "/hello"));
    let stop = relay
        .await_stop(&session, Duration::from_secs(10))
        .await
        .unwrap()
        .expect("the request stops in the worker");
    assert_eq!((stop.module_id.as_str(), stop.revision), ("hello", 1));
    assert_eq!(stop.frames[0].function, handler);
    assert!(!stop.frames[0].locals.is_empty(), "the worker reads the handler's locals");
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(!request.is_finished(), "the request waits at the breakpoint");
    assert_eq!(relay.current(&session).await.unwrap().as_deref(), Some(&*stop));
    let listed = relay.list().await;
    assert_eq!(listed.len(), 1);
    assert!(listed[0].paused);
    assert_eq!(listed[0].module_id, "hello");

    assert!(relay.resume(&session, Resume::Step(StepDepth::Into)).await.unwrap());
    let stepped = relay
        .await_stop(&session, Duration::from_secs(10))
        .await
        .unwrap()
        .expect("the step stops");
    assert!(stepped.seq > stop.seq);
    assert!(relay.resume(&session, Resume::Continue).await.unwrap());
    assert_eq!(
        request.await.unwrap(),
        (StatusCode::OK, b"GET /hello".to_vec())
    );
    assert!(!relay.resume(&session, Resume::Continue).await.unwrap(), "nothing is stopped");

    // Terminating releases a stopped request and gives the module its watchdog back.
    let request = tokio::spawn(get(deployment.application(), "/hello"));
    relay
        .await_stop(&session, Duration::from_secs(10))
        .await
        .unwrap()
        .expect("the request stops");
    relay.terminate(&session).await;
    assert_eq!(request.await.unwrap().0, StatusCode::OK);
    assert!(!relay.has_session(&session));
    assert!(!deployment.worker_proxy.is_debugging(&module_id));
    assert_eq!(get(deployment.application(), "/hello").await.0, StatusCode::OK);
    assert_eq!(
        relay.current(&session).await,
        Err(format!("no debug session: {session}"))
    );

    // A session ends with its worker.
    let session = relay.launch("hello").await.unwrap();
    deployment.service.uninstall(&module_id).unwrap();
    assert_eq!(
        relay.current(&session).await,
        Err(format!(
            "debug session {session} ended: the worker of module hello is gone"
        ))
    );
    assert!(!relay.has_session(&session));
    assert!(!deployment.worker_proxy.is_debugging(&module_id));
}

#[tokio::test]
async fn database_grants_reject_unassigned_modules_and_unknown_scopes_and_shutdown_rolls_back() {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[31; 32]);
    let database_path = directory.0.join("scope.sqlite");
    let database_url = format!("sqlite://{}?mode=rwc", database_path.display());
    let pool = sqlx::SqlitePool::connect(&database_url).await.unwrap();
    sqlx::query("CREATE TABLE records (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO records (id, payload) VALUES (1, 'guest-db')")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let mut no_grant = config(&directory, &key);
    no_grant
        .sqlite_scopes
        .insert("test".into(), database_url.clone());
    let denied = AsyncWasmDeployment::from_config(no_grant).unwrap();
    assert!(
        denied
            .deploy(deploy_request(
                artifact(&key, "1", &["db"]),
                1,
                None,
                "no-grant"
            ))
            .is_err()
    );
    assert!(
        denied
            .invocations
            .resolve(&ModuleId::parse("hello").unwrap(), &Revision(1))
            .is_none()
    );

    let mut granted = config(&directory, &key);
    granted
        .sqlite_scopes
        .insert("test".into(), database_url.clone());
    granted
        .module_db_scopes
        .insert("hello".into(), BTreeSet::from(["test".into()]));
    let deployment = AsyncWasmDeployment::from_config(granted).unwrap();
    deployment
        .deploy(deploy_request(
            artifact(&key, "1", &["db"]),
            1,
            None,
            "granted",
        ))
        .unwrap();
    let (status, body) = get(deployment.router(), "/db").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "DB route response body: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(body, b"guest-db");
    let (status, _) = get(deployment.router(), "/db-unknown").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, deployment.router())
            .with_graceful_shutdown(async {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
    });
    let request = tokio::task::spawn_blocking(move || {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
            .write_all(b"GET /db-deadline HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        std::thread::sleep(Duration::from_millis(10));
        let _ = stop_tx.send(());
        let mut response = Vec::new();
        stream.read_to_end(&mut response).unwrap();
        response
    });
    let response = tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .unwrap()
        .unwrap();
    assert!(
        response.starts_with(b"HTTP/1.1 "),
        "request did not finish during graceful shutdown"
    );
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();

    let pool = sqlx::SqlitePool::connect(&database_url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM records WHERE id = 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        count, 1,
        "guest DELETE must roll back after fuel interruption during shutdown"
    );
}

async fn wasm_status_reports_the_main_runtime(provisioning_on: bool) {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[31; 32]);
    let mut bootstrap = config(&directory, &key);
    let capabilities: &[&str] = if provisioning_on {
        let url = format!("sqlite://{}?mode=rwc", directory.0.join("scope.sqlite").display());
        bootstrap.sqlite_scopes.insert("test".into(), url);
        bootstrap
            .module_db_scopes
            .insert("hello".into(), BTreeSet::from(["test".into()]));
        &["db"]
    } else {
        &[]
    };
    let deployment = AsyncWasmDeployment::from_config(bootstrap).unwrap();
    let signed = artifact(&key, "1", capabilities);
    let digest = signed.bundle.digest().unwrap().0;
    deployment
        .deploy(deploy_request(signed, 1, None, "status"))
        .unwrap();

    let source = deployment.control_plane_source();
    let reported = source
        .module(&ModuleId::parse("hello").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(reported.artifact_digest, digest);
    assert_eq!(source.runtime_id(&reported).as_deref(), Some("main"));
    assert_eq!(source.isolation_mode(), "in-process");
    let runtimes = source.runtimes().unwrap();
    assert_eq!(runtimes.len(), 1);
    assert_eq!(runtimes[0].runtime_id, "main");
    assert_eq!(runtimes[0].module_ids, ["hello"]);
    assert_status_equivalence(source, deployment.router(), &reported).await;
}

#[tokio::test]
async fn async_wasm_status_reports_the_main_runtime_on_rest_and_mcp_provisioning_off() {
    wasm_status_reports_the_main_runtime(false).await;
}

#[tokio::test]
async fn async_wasm_status_reports_the_main_runtime_on_rest_and_mcp_provisioning_on() {
    wasm_status_reports_the_main_runtime(true).await;
}

#[test]
fn bootstrap_rejects_module_scope_grants_without_a_registered_pool() {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[41; 32]);
    let mut config = config(&directory, &key);
    config
        .module_db_scopes
        .insert("hello".into(), BTreeSet::from(["missing".into()]));
    assert!(AsyncWasmDeployment::from_config(config).is_err());
}

#[tokio::test]
async fn a_debug_session_stops_an_abi_2_stream_component_without_spending_its_stream_deadline() {
    use protrus_runtime_wasm::async_component_host::{
        AsyncComponentInvocation, AsyncStreamBridgeRegistry, AsyncStreamBridgeService,
        StreamProducerFuture,
    };
    use protrus_runtime_wasm::debug_session::{BreakpointSpec, DebugSessions, Resume};
    use protrus_runtime_wasm::stream::{StreamFailure, StreamProducer};
    use std::sync::Arc;

    struct Producer(Vec<u8>);
    impl StreamProducer for Producer {
        fn read(&mut self, credit: usize) -> Result<Option<Vec<u8>>, StreamFailure> {
            if self.0.is_empty() {
                return Ok(None);
            }
            let rest = self.0.split_off(credit.min(self.0.len()));
            Ok(Some(std::mem::replace(&mut self.0, rest)))
        }
        fn close(&mut self) -> Result<(), StreamFailure> {
            Ok(())
        }
    }
    struct Service;
    impl AsyncStreamBridgeService for Service {
        fn open(&self, _service: &str, _version: &str, _input: &[u8]) -> StreamProducerFuture<'_> {
            Box::pin(async {
                Ok(Box::new(Producer(b"after-the-pause".to_vec())) as Box<dyn StreamProducer>)
            })
        }
    }

    let bridges = AsyncStreamBridgeRegistry::default();
    bridges
        .register("fixture-stream", "1", Arc::new(Service))
        .unwrap();
    let sessions = Arc::new(DebugSessions::default());
    // The stream deadline starts after compilation, so a loaded machine does not spend it.
    let deadline = Duration::from_secs(3);
    let record = ModuleRecord {
        module_id: ModuleId::parse("hello").unwrap(),
        revision: Revision(1),
        scope: None,
        artifact_digest: String::new(),
        dependency_generations: vec![],
        provided_generation: None,
        observed_binding: None,
        sticky_reason: None,
        routes: vec![],
        pending_cleanup: vec![],
        desired_state: DesiredState::Active,
        observed_state: ObservedState::Absent,
    };
    let invocation = Arc::new(
        AsyncComponentInvocation::new(
            record,
            stream_fixture().clone(),
            protrus_runtime_wasm::component_host::HttpLimits::default(),
            100_000_000,
            deadline,
            Arc::new(protrus_observe::TraceStore::new(100)),
        )
        .with_component_abi(2, bridges)
        .with_debug_sessions(sessions.clone()),
    );
    let session = sessions.launch("hello").unwrap();
    session.set_breakpoint(BreakpointSpec::Function("handle".into()));
    let request = {
        let invocation = invocation.clone();
        tokio::spawn(async move {
            invocation
                .invoke(
                    protrus_runtime_wasm::component_host::HttpRequest {
                        method: "GET".into(),
                        path: "/stream".into(),
                        headers: vec![],
                        body: vec![],
                    },
                    0,
                    None,
                )
                .await
        })
    };
    let stop = session
        .await_stop(Duration::from_secs(10))
        .await
        .expect("the ABI 2 request stops");
    assert_eq!(stop.frames[0].function, "handle");

    // Stopped longer than the whole deadline; the stream it opens next still reads.
    tokio::time::sleep(deadline + Duration::from_millis(500)).await;
    assert!(
        !request.is_finished(),
        "the request waits at the breakpoint"
    );
    assert!(session.resume(Resume::Continue));
    let response = request.await.unwrap().expect("the request completes");
    assert_eq!(
        (response.status, response.body.as_slice()),
        (200, b"/stream:after-the-pause".as_slice()),
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    assert!(sessions.terminate(&session.id));
}

/// A host service a module reaches through `bridge.call` (Protean's main shared bean).
struct HostEcho;

impl protrus_runtime_wasm::async_component_host::AsyncBridgeService for HostEcho {
    fn call(&self, input: &[u8]) -> protrus_runtime_wasm::async_component_host::BridgeFuture<'_> {
        let mut output = b"host:".to_vec();
        output.extend_from_slice(input);
        Box::pin(async move { Ok(output) })
    }
}

/// The fixture's `/bridge` route calls `bridge.call("echo", "1", "guest-bridge")`.
fn bridged_artifact(key: &SigningKey, version: &str, bridged: &[&str]) -> SignedArtifact {
    let mut bundle = artifact(key, version, &[]).bundle;
    bundle.manifest.routes = vec![Route {
        method: "GET".into(),
        path: "/bridge".into(),
    }];
    bundle.manifest.bridged_services = bridged.iter().map(|value| (*value).into()).collect();
    SignedArtifact::sign(bundle, "host-test", key).unwrap()
}

/// `deploy_request` serving the artifact's own manifest routes.
fn bridged_request(artifact: SignedArtifact, revision: u64, expected: Option<u64>, key: &str) -> DeployRequest {
    let routes = artifact
        .bundle
        .manifest
        .routes
        .iter()
        .map(|route| RouteKey::parse(&route.method, &route.path).unwrap())
        .collect();
    let mut request = deploy_request(artifact, revision, expected, key);
    request.routes = routes;
    request
}

fn worker_bootstrap(
    directory: &TestDirectory,
    sockets: &SocketDirectory,
    key: &SigningKey,
    rpc_bridge: bool,
) -> WorkerProcessBootstrapConfig {
    WorkerProcessBootstrapConfig {
        module_store_url: None,
        state_root: directory.0.join("state"),
        artifact_root: directory.0.join("artifacts"),
        control_socket_root: sockets.0.clone(),
        worker_program: PathBuf::from(env!("CARGO_BIN_EXE_protrus-worker")),
        worker_args: Vec::new(),
        allowed_capabilities: BTreeSet::new(),
        trusted_signers_hex: BTreeMap::from([("host-test".into(), key_hex(key))]),
        database_provisioning: None,
        config: serde_json::json!({"worker.rpc-bridge": rpc_bridge})
            .as_object()
            .unwrap()
            .clone(),
        identity: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn modules_reach_declared_host_services_in_process_and_over_the_worker_rpc_bridge() {
    let key = SigningKey::from_bytes(&[61; 32]);

    // In-process: the module calls the host service directly (Protean injects the shared bean).
    let directory = TestDirectory::new();
    let deployment = AsyncWasmDeployment::from_config(config(&directory, &key)).unwrap();
    deployment
        .bridge_services
        .register("echo", "1", std::sync::Arc::new(HostEcho))
        .unwrap();
    deployment
        .deploy(bridged_request(bridged_artifact(&key, "1", &["echo@1"]), 1, None, "bridge-in-process"))
        .unwrap();
    let (status, body) = get(deployment.router(), "/bridge").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"host:guest-bridge");
    // An undeclared service is not reachable even though the host registered it.
    deployment
        .deploy(bridged_request(bridged_artifact(&key, "2", &["other@1"]), 2, Some(1), "bridge-undeclared"))
        .unwrap();
    assert_ne!(get(deployment.router(), "/bridge").await.0, StatusCode::OK);

    // Worker with `worker.rpc-bridge` on: the call crosses the private bridge socket.
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(PathBuf::from(format!(
        "/tmp/pw-bridge-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().subsec_nanos()
    )));
    let workers = WorkerProcessDeployment::from_config(worker_bootstrap(&directory, &sockets, &key, true))
        .unwrap();
    workers
        .bridge_services
        .register("echo", "1", std::sync::Arc::new(HostEcho))
        .unwrap();
    let outcome = workers
        .service
        .deploy(bridged_request(bridged_artifact(&key, "1", &["echo@1"]), 1, None, "bridge-worker"))
        .unwrap();
    assert_eq!(workers.service.isolation_mode_of(&outcome.record), "worker");
    assert_eq!(workers.service.bridged_services(&outcome.record), ["echo@1"]);
    let (status, body) = get(workers.application(), "/bridge").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"host:guest-bridge");
    workers.shutdown_workers();

    // Off (the default): Protean's worker does not support a module that needs shared beans.
    let directory = TestDirectory::new();
    let sockets = SocketDirectory(PathBuf::from(format!(
        "/tmp/pw-nobridge-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().subsec_nanos()
    )));
    let workers = WorkerProcessDeployment::from_config(worker_bootstrap(&directory, &sockets, &key, false))
        .unwrap();
    let refused = workers
        .service
        .deploy(bridged_request(bridged_artifact(&key, "1", &["echo@1"]), 1, None, "bridge-off"))
        .unwrap_err();
    assert_eq!(
        refused.to_string(),
        "isolation mode 'worker' does not support module 'hello' (e.g. shared-bean dependency). Deployment rejected."
    );
    workers.shutdown_workers();
}
