//! End-to-end coverage for production host startup modes.

use ed25519_dalek::SigningKey;
use protrus_artifact::{
    ArtifactBundle, ArtifactRepository, FsArtifactRepository, ManifestV1, SignedArtifact,
};
use protrus_core::ModuleId;
use serde_json::json;
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

struct TestDirectory(std::path::PathBuf);

impl TestDirectory {
    fn new() -> Self {
        // The clock alone is not unique: tests run in parallel threads and macOS reports
        // microseconds, so two directories created together would share bootstrap and state.
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "protrus-host-e2e-{}-{nonce}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).expect("create test directory");
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts the host binary on port 0 and returns the address it reports binding. Reserving a
/// free port and handing it over races other processes for it: the host then fails with
/// `AddrInUse` while the test talks to whoever holds the port.
fn spawn_host(config_path: &Path) -> (ChildGuard, SocketAddr) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_protrus-host"))
        .arg(config_path)
        .arg("127.0.0.1:0")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start production host binary");
    let stderr = child.stderr.take().expect("host stderr");
    let child = ChildGuard(child);
    let (sender, receiver) = mpsc::channel();
    // Keep draining stderr after the address so the host never blocks on a full pipe.
    thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let event = serde_json::from_str::<serde_json::Value>(&line).ok();
            let address = event
                .as_ref()
                .filter(|event| event["event"] == "protrus_host_listening")
                .and_then(|event| event["address"].as_str()?.parse::<SocketAddr>().ok());
            let _ = sender.send(address.ok_or(line));
        }
    });
    let mut output = Vec::new();
    loop {
        match receiver.recv_timeout(Duration::from_secs(10)) {
            Ok(Ok(address)) => return (child, address),
            Ok(Err(line)) => output.push(line),
            Err(error) => panic!("host did not report its listener ({error}): {output:?}"),
        }
    }
}

#[test]
fn host_binary_defaults_to_oci_and_binds_its_listener_without_launching_a_worker() {
    let directory = TestDirectory::new();
    let key = SigningKey::from_bytes(&[12; 32]);
    let image_digest = "sha256:gateway-image";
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
                image_digest.as_bytes().to_vec(),
            )]),
        },
        "e2e-signer",
        &key,
    )
    .unwrap();
    let repository = FsArtifactRepository::new(directory.0.join("state"));
    let profile_digest = repository.publish(&profile).unwrap();
    let secret_path = directory.0.join("control-secret");
    std::fs::write(&secret_path, b"test-control-secret").unwrap();
    let public_key = key
        .verifying_key()
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let config_path = directory.0.join("bootstrap.json");
    let config = json!({
        "state_root": directory.0.join("state"),
        "artifact_root": directory.0.join("materialized"),
        "control_socket_root": directory.0.join("control"),
        "control_secret_file": secret_path,
        "worker_image_digest": "sha256:worker-image",
        "gateway_image_digest": image_digest,
        "gateway_profile_artifact_digest": profile_digest.0,
        "worker_network": "protrus-e2e-internal",
        "trusted_signers_hex": { "e2e-signer": public_key }
    });
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();

    let (_host, address) = spawn_host(&config_path);
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream
        .write_all(
            b"GET /platform/modules HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "unexpected host response: {response}"
    );
    assert!(
        response
            .to_ascii_lowercase()
            .contains("content-type: application/json")
    );
}

/// Writes `config` and starts the host binary on it.
fn start_host(directory: &TestDirectory, config: serde_json::Value) -> (ChildGuard, SocketAddr) {
    let config_path = directory.0.join("bootstrap.json");
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
    spawn_host(&config_path)
}

fn post_mcp(address: SocketAddr, body: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "POST /platform/mcp HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

fn async_wasm_config(directory: &TestDirectory, mcp_enabled: bool) -> serde_json::Value {
    json!({
        "execution_mode": "async-wasm",
        "state_root": directory.0.join("state"),
        "artifact_root": directory.0.join("artifacts"),
        "trusted_signers_hex": {},
        "config": {"mcp.enabled": mcp_enabled}
    })
}

fn get_path(address: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[test]
fn mcp_is_off_by_default_and_mounted_with_protean_tool_names_when_enabled() {
    const TOOLS_LIST: &str = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#;

    let disabled = TestDirectory::new();
    let (_host, address) = start_host(&disabled, async_wasm_config(&disabled, false));
    let response = post_mcp(address, TOOLS_LIST);
    assert!(
        response.starts_with("HTTP/1.1 404"),
        "MCP must stay unmounted unless mcp.enabled: {response}"
    );

    let enabled = TestDirectory::new();
    let (_host, address) = start_host(&enabled, async_wasm_config(&enabled, true));
    let response = post_mcp(address, TOOLS_LIST);
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    for tool in [
        "protean.list_modules",
        "protean.deploy_module",
        "protean.uninstall_module",
        "config.list",
        "config.get",
        "config.set",
        "protean.deploy_shared_lib",
        "protean.list_shared_libs",
        "protean.get_shared_lib",
        "protean.remove_shared_lib",
    ] {
        assert!(
            response.contains(tool),
            "tools/list lacks {tool}: {response}"
        );
    }
    assert!(!response.contains("protrus."), "{response}");

    // With MCP mounted, strict schema checking is a live switch on its session store.
    let response = get_path(address, "/platform/config/mcp.strict-schema");
    assert!(
        response.contains(r#""value":false"#) && response.contains(r#""liveApplicable":true"#),
        "{response}"
    );

    // The registry reports the bootstrap value; mcp.enabled is restart-tier.
    let response = get_path(address, "/platform/config/mcp.enabled");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.contains(r#""value":true"#) && response.contains(r#""liveApplicable":false"#),
        "{response}"
    );
}

#[test]
fn shared_lib_store_is_mounted_and_its_signature_switch_is_live() {
    let directory = TestDirectory::new();
    let (_host, address) = start_host(&directory, async_wasm_config(&directory, false));
    let response = get_path(address, "/platform/shared-libs");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.ends_with(r#"{"generation":0,"libs":[]}"#),
        "{response}"
    );
    let response = get_path(address, "/platform/shared-libs/acme");
    assert!(response.starts_with("HTTP/1.1 404"), "{response}");
    assert!(
        response.contains(r#""code":"SHARED_LIB_NOT_FOUND""#),
        "{response}"
    );
    let response = get_path(
        address,
        "/platform/config/gate.signature.shared-lib-required",
    );
    assert!(
        response.contains(r#""value":false"#) && response.contains(r#""liveApplicable":true"#),
        "{response}"
    );
}

#[test]
fn protected_resource_metadata_is_served_only_when_the_resource_is_set() {
    let directory = TestDirectory::new();
    let (_host, address) = start_host(&directory, async_wasm_config(&directory, false));
    let response = get_path(address, "/.well-known/oauth-protected-resource");
    assert!(response.starts_with("HTTP/1.1 404"), "{response}");

    let directory = TestDirectory::new();
    let mut config = async_wasm_config(&directory, false);
    config["config"] = json!({
        "mcp.authorization.resource": "https://host/platform/mcp",
        "mcp.authorization.authorization-servers": ["https://as.example.com"],
        "mcp.authorization.scopes-supported": ["mcp.read", "mcp.write"]
    });
    let (_host, address) = start_host(&directory, config);
    let response = get_path(address, "/.well-known/oauth-protected-resource");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.ends_with(
            r#"{"resource":"https://host/platform/mcp","authorization_servers":["https://as.example.com"],"scopes_supported":["mcp.read","mcp.write"],"bearer_methods_supported":["header"]}"#
        ),
        "{response}"
    );
    let response = get_path(
        address,
        "/platform/config/mcp.authorization.scopes-supported",
    );
    assert!(response.contains(r#""liveApplicable":true"#), "{response}");
}

#[test]
fn trace_surface_records_host_requests_under_the_registry() {
    let directory = TestDirectory::new();
    let mut config = async_wasm_config(&directory, false);
    config["config"] = json!({"trace.capacity": 5});
    let (_host, address) = start_host(&directory, config);
    get_path(address, "/platform/modules");
    get_path(address, "/platform/traces/metrics");

    let response = get_path(address, "/platform/traces");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.contains(r#""uri":"/platform/modules""#),
        "host requests are recorded: {response}"
    );
    assert!(
        !response.contains(r#""uri":"/platform/traces"#),
        "the trace surface does not record itself: {response}"
    );
    let response = get_path(address, "/platform/config/trace.capacity");
    assert!(
        response.contains(r#""value":5"#) && response.contains(r#""liveApplicable":true"#),
        "{response}"
    );

    // Java's CorrelationIdFilter: a generated id is echoed and named by the problem and the trace.
    let response = get_path(address, "/platform/modules/missing");
    let trace_id = response
        .lines()
        .find_map(|line| line.strip_prefix("x-request-id: "))
        .unwrap_or_else(|| panic!("the response echoes X-Request-Id: {response}"))
        .trim()
        .to_owned();
    assert!(response.starts_with("HTTP/1.1 404"), "{response}");
    assert!(response.contains(&format!(r#""traceId":"{trace_id}""#)), "{response}");
    let traces = get_path(address, "/platform/traces");
    assert!(traces.contains(&format!(r#""traceId":"{trace_id}""#)), "{traces}");
}

#[test]
fn removed_setting_fields_and_bad_config_values_stop_startup() {
    for (config, expected) in [
        (json!({"mcp_enabled": true}), "config key mcp.enabled"),
        (
            json!({"config": {"mcp.enabled": "yes"}}),
            "mcp.enabled: expected a boolean",
        ),
    ] {
        let directory = TestDirectory::new();
        let mut bootstrap = async_wasm_config(&directory, false);
        bootstrap.as_object_mut().unwrap().remove("config");
        bootstrap
            .as_object_mut()
            .unwrap()
            .extend(config.as_object().unwrap().clone());
        let config_path = directory.0.join("bootstrap.json");
        std::fs::write(&config_path, serde_json::to_vec(&bootstrap).unwrap()).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_protrus-host"))
            .arg(&config_path)
            .arg("127.0.0.1:0")
            .stdin(Stdio::null())
            .output()
            .expect("run production host binary");
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{stderr}");
    }
}
