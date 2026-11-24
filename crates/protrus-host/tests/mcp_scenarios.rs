//! MCP black-box scenarios (design 20 §6): the `java_mcp` runbooks as declarative manifests under
//! `examples/scenarios`, run against the production `protrus-host` binary over HTTP. The runner only
//! speaks MCP and HTTP; it builds signed deploy inputs the way a client would.
#[path = "support/docker_sweep.rs"]
mod docker_sweep;

use ed25519_dalek::SigningKey;
use protrus_artifact::{ArtifactBundle, ArtifactRepository, ManifestV1, SignedArtifact};
use protrus_core::{DesiredState, ModuleId, ModuleRecord, ObservedState, Revision};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        OnceLock,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const SIGNER: &str = "scenario-signer";

#[derive(Deserialize)]
struct Scenario {
    scenario: String,
    host: Value,
    /// When set, the host gets this identity and every request carries its bearer token.
    #[serde(default)]
    operator: Option<Value>,
    artifacts: BTreeMap<String, ArtifactSpec>,
    /// Runbook sections that do not apply to this topology, with why.
    #[serde(default)]
    not_applicable: Vec<Value>,
    #[serde(default)]
    steps: Vec<Step>,
    /// Separate hosts, each started with `host` plus its own `config` keys, for runbooks that
    /// set configuration at launch. Without runs, `steps` run against one host.
    #[serde(default)]
    runs: Vec<Run>,
}

/// One host to start: its run id (none for a single-host manifest), its config, and its steps.
type RunPlan<'a> = (
    Option<&'a str>,
    &'a serde_json::Map<String, Value>,
    &'a [Step],
);

#[derive(Deserialize)]
struct Run {
    id: String,
    #[serde(default)]
    config: serde_json::Map<String, Value>,
    steps: Vec<Step>,
}

#[derive(Deserialize)]
struct ArtifactSpec {
    module: String,
    version: String,
    component: String,
    revision: u64,
    #[serde(default)]
    expected_revision: Option<u64>,
    #[serde(default)]
    capabilities: Vec<String>,
    routes: Vec<Value>,
    /// Shared libs the signed manifest declares, by store name (design 17 §4.4).
    #[serde(default)]
    dependencies: Vec<String>,
    /// Sends the artifact with no signer and no signature: an unsigned deploy (design 03 §4).
    #[serde(default)]
    unsigned: bool,
    /// Unit tests the signed manifest bundles, by name (promotion gate 1, design 04 §3.2).
    #[serde(default)]
    tests: Vec<String>,
    /// Protean's module `kind` (`LIBRARY`), `exports` and `uses` (design 01 §6).
    #[serde(default)]
    module_kind: Option<String>,
    #[serde(default)]
    exports: Vec<String>,
    #[serde(default)]
    uses: Vec<String>,
    /// Protean's descriptor `isolationMode` (`in-process`, `worker`, `container`).
    #[serde(default)]
    isolation_mode: Option<String>,
    /// Host services the module reaches (`service@version`, Protean `bridgedInterfaces`).
    #[serde(default)]
    bridged_services: Vec<String>,
}

#[derive(Deserialize)]
struct Step {
    id: String,
    #[serde(default)]
    note: Option<String>,
    #[serde(rename = "do")]
    action: Value,
    expect: Value,
    /// Repeats the action until `expect` holds, for at most this long (asynchronous recovery).
    #[serde(default)]
    until_ms: Option<u64>,
    /// Performs the action this many times first (traffic); the last one is checked.
    #[serde(default)]
    repeat: Option<u64>,
    /// A known difference from Java: `expect` holds Java's contract, which must still fail, and
    /// `why` says what differs. A gap that starts passing fails the run so the manifest is updated.
    #[serde(default)]
    gap: Option<Gap>,
}

#[derive(Deserialize)]
struct Gap {
    expect: Value,
    why: String,
}

/// What one step observed, before its expectations are checked.
#[derive(Default, Debug)]
struct Observed {
    status: u16,
    headers: BTreeMap<String, String>,
    body: String,
    /// The JSON-RPC `result` of an MCP call.
    result: Option<Value>,
}

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "protrus-scenario-{name}-{}-{nonce}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).expect("create scenario directory");
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct SocketDirectory(PathBuf);

impl Drop for SocketDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Kills, as `kill -9` would, the worker process serving `module`: the one listening on its
/// control socket `<module>-<revision>.sock` (the newest revision).
fn kill_worker(sockets: &Path, module: &str) {
    let mut candidates: Vec<(u64, PathBuf)> = std::fs::read_dir(sockets)
        .expect("read the control socket directory")
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            let revision = name
                .strip_prefix(&format!("{module}-"))?
                .strip_suffix(".sock")?
                .parse()
                .ok()?;
            Some((revision, entry.path()))
        })
        .collect();
    candidates.sort();
    let (_, socket) = candidates
        .pop()
        .unwrap_or_else(|| panic!("no control socket for {module}"));
    let output = Command::new("lsof")
        .args(["-t"])
        .arg(&socket)
        .output()
        .expect("run lsof");
    let pids: Vec<String> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::to_owned)
        .filter(|pid| {
            Command::new("ps")
                .args(["-o", "comm=", "-p", pid])
                .output()
                .is_ok_and(|ps| String::from_utf8_lossy(&ps.stdout).contains("protrus-worker"))
        })
        .collect();
    assert_eq!(
        pids.len(),
        1,
        "one worker listens on {}: {pids:?}",
        socket.display()
    );
    let status = Command::new("kill")
        .args(["-9", &pids[0]])
        .status()
        .unwrap();
    assert!(status.success(), "kill -9 {}", pids[0]);
}

/// Docker resources an OCI scenario creates: the internal worker network and every container
/// named for one of its modules (`protrus-<module>-<revision>` and its `-gateway`).
struct OciCleanup {
    networks: Vec<String>,
    modules: Vec<String>,
}

impl Drop for OciCleanup {
    fn drop(&mut self) {
        for module in &self.modules {
            for name in containers(module, true) {
                let _ = Command::new("docker").args(["rm", "-f", &name]).output();
            }
        }
        for network in &self.networks {
            let _ = Command::new("docker").args(["network", "rm", network]).output();
        }
    }
}

/// Names of the containers that serve `module` (`protrus-<module>-<revision>`), newest revision
/// last; with `all`, stopped containers and gateways too.
fn containers(module: &str, all: bool) -> Vec<String> {
    let mut args = vec!["ps", "--format", "{{.Names}}"];
    if all {
        args.push("-a");
    }
    let output = Command::new("docker").args(args).output().expect("run docker ps");
    let prefix = format!("protrus-{module}-");
    let mut names: Vec<(u64, String)> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|name| {
            let rest = name.strip_prefix(&prefix)?;
            let revision = rest.parse().ok().or_else(|| {
                all.then(|| rest.strip_suffix("-gateway")?.parse().ok()).flatten()
            })?;
            Some((revision, name.to_owned()))
        })
        .collect();
    names.sort();
    names.into_iter().map(|(_, name)| name).collect()
}

/// A Docker image id for `tag`, building it from `dockerfile` first unless `prebuilt` names one.
fn docker_image(tag: &str, dockerfile: &Path, context: &Path, prebuilt: Option<String>) -> String {
    let tag = match prebuilt {
        Some(prebuilt) => prebuilt,
        None => {
            assert!(
                docker_sweep::build_fixture_image(tag, dockerfile, context),
                "docker build {tag}"
            );
            tag.to_owned()
        }
    };
    let output = Command::new("docker")
        .args(["image", "inspect", &tag, "--format", "{{.Id}}"])
        .output()
        .expect("run docker image inspect");
    assert!(output.status.success(), "docker image inspect {tag}");
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

/// The OCI images, built once per test process. `PROTRUS_OCI_WORKER_IMAGE` names a prebuilt
/// worker image (the production one compiles the workspace in Docker).
fn oci_images() -> &'static (String, String) {
    static IMAGES: OnceLock<(String, String)> = OnceLock::new();
    IMAGES.get_or_init(|| {
        docker_sweep::sweep_dead_runs();
        let root = repository_root();
        let fixture = root.join("poc/worker-container-fixture");
        let worker = docker_image(
            "protrus-runtime-worker:fixture",
            &fixture.join("Dockerfile.runtime"),
            &root,
            std::env::var("PROTRUS_OCI_WORKER_IMAGE").ok(),
        );
        let gateway = docker_image(
            "protrus-runtime-gateway:fixture",
            &fixture.join("Dockerfile"),
            &fixture,
            None,
        );
        (worker, gateway)
    })
}

/// Prepares what an OCI host needs before it starts, as an operator would: the images, an
/// internal worker network, a control secret the worker user can read, and the signed gateway
/// profile published to the host's artifact store. Returns the placeholder values.
fn oci_setup(
    directory: &Path,
    sockets: &Path,
    key: &SigningKey,
    modules: Vec<String>,
) -> (Vec<(&'static str, String)>, OciCleanup) {
    use std::os::unix::fs::PermissionsExt;
    let (worker_image, gateway_image) = oci_images().clone();
    let network = format!("protrus-scenario-{}", sockets.file_name().unwrap().to_str().unwrap());
    // A second internal network, for steps that move workers with `worker.container.network`.
    let network_b = format!("{network}-b");
    for network in [&network, &network_b] {
        let status = Command::new("docker")
            .args(["network", "create", "--internal", network])
            .status()
            .expect("run docker network create");
        assert!(status.success(), "docker network create {network}");
    }
    let cleanup = OciCleanup {
        networks: vec![network.clone(), network_b.clone()],
        modules,
    };
    // The worker container runs as 65532 and opens its control socket under this directory.
    std::fs::create_dir_all(sockets).unwrap();
    std::fs::set_permissions(sockets, std::fs::Permissions::from_mode(0o777)).unwrap();
    let secret = sockets.join("secret");
    std::fs::write(&secret, "scenario-control-secret").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o444)).unwrap();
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
        SIGNER,
        key,
    )
    .unwrap();
    let profile = protrus_artifact::FsArtifactRepository::new(directory.join("state"))
        .publish(&profile)
        .expect("publish the gateway profile");
    (
        vec![
            ("${worker_image}", worker_image),
            ("${gateway_image}", gateway_image),
            ("${gateway_profile}", profile.0),
            ("${control_secret}", secret.to_str().unwrap().to_owned()),
            ("${network_b}", network_b),
            ("${network}", network),
        ],
        cleanup,
    )
}

/// The newest running container of `module`: 200 with its `docker inspect` object, or 404.
fn inspect_container(module: &str) -> Observed {
    let Some(name) = containers(module, false).pop() else {
        return Observed {
            status: 404,
            ..Observed::default()
        };
    };
    let output = Command::new("docker")
        .args(["inspect", &name])
        .output()
        .expect("run docker inspect");
    let inspected: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    Observed {
        status: 200,
        body: inspected[0].to_string(),
        ..Observed::default()
    }
}

/// `docker kill` of the newest running container of `module`, as the runbook's crash.
fn kill_container(module: &str) {
    let name = containers(module, false)
        .pop()
        .unwrap_or_else(|| panic!("no running container for {module}"));
    let status = Command::new("docker").args(["kill", &name]).status().unwrap();
    assert!(status.success(), "docker kill {name}");
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn repository_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Builds the scenario components once per test process.
fn component(name: &str) -> Vec<u8> {
    static BUILT: OnceLock<()> = OnceLock::new();
    let directory = repository_root().join("examples/artifacts/scenario-modules");
    BUILT.get_or_init(|| {
        let status = Command::new("sh")
            .arg(directory.join("build.sh"))
            .status()
            .expect("run the scenario module build");
        assert!(status.success(), "scenario modules failed to build");
    });
    std::fs::read(directory.join(format!("target/{name}.wasm")))
        .unwrap_or_else(|error| panic!("read component {name}: {error}"))
}

/// Replaces each `${component_base64:<name>}` in the tool arguments with that component's bytes in
/// Base64, as a client sends a shared lib to `deploy_shared_lib`.
fn with_components(arguments: &Value) -> Value {
    use base64::Engine as _;
    const PLACEHOLDER: &str = "${component_base64:";
    let mut text = arguments.to_string();
    while let Some(start) = text.find(PLACEHOLDER) {
        let end = start + text[start..].find('}').expect("a closed component placeholder");
        let name = text[start + PLACEHOLDER.len()..end].to_owned();
        let encoded = base64::engine::general_purpose::STANDARD.encode(component(&name));
        text.replace_range(start..=end, &encoded);
    }
    serde_json::from_str(&text).unwrap()
}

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
    thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let address = serde_json::from_str::<Value>(&line)
                .ok()
                .filter(|event| event["event"] == "protrus_host_listening")
                .and_then(|event| event["address"].as_str()?.parse::<SocketAddr>().ok());
            let _ = sender.send(address.ok_or(line));
        }
    });
    let mut output = Vec::new();
    loop {
        match receiver.recv_timeout(Duration::from_secs(20)) {
            Ok(Ok(address)) => return (child, address),
            Ok(Err(line)) => output.push(line),
            Err(error) => panic!("host did not report its listener ({error}): {output:?}"),
        }
    }
}

/// One HTTP/1.1 exchange. `headers_only` returns once the head arrives, for streams left open.
fn http(
    address: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    body: &[u8],
    headers_only: bool,
) -> Observed {
    let mut stream = TcpStream::connect(address).expect("connect to host");
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(body).unwrap();
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line).unwrap();
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("bad status line: {status_line:?}"));
    let mut response_headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            response_headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    let mut body = Vec::new();
    if !headers_only {
        if response_headers
            .get("transfer-encoding")
            .map(String::as_str)
            == Some("chunked")
        {
            loop {
                let mut size = String::new();
                reader.read_line(&mut size).unwrap();
                let size = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
                if size == 0 {
                    break;
                }
                let mut chunk = vec![0; size + 2];
                reader.read_exact(&mut chunk).unwrap();
                body.extend_from_slice(&chunk[..size]);
            }
        } else {
            reader.read_to_end(&mut body).unwrap();
        }
    }
    Observed {
        status,
        headers: response_headers,
        body: String::from_utf8_lossy(&body).into_owned(),
        result: None,
    }
}

fn mcp_headers(session: Option<&str>, auth: &[(String, String)]) -> Vec<(String, String)> {
    let mut headers: Vec<(String, String)> = auth.to_vec();
    headers.extend([
        ("Content-Type".into(), "application/json".into()),
        (
            "Accept".into(),
            "application/json, text/event-stream".into(),
        ),
    ]);
    if let Some(session) = session {
        headers.push(("Mcp-Session-Id".into(), session.into()));
    }
    headers
}

/// The JSON-RPC message of a reply: the body itself, or the last `data:` event of a stream.
fn rpc_message(observed: &Observed) -> Value {
    let text = if observed
        .headers
        .get("content-type")
        .is_some_and(|value| value.starts_with("text/event-stream"))
    {
        observed
            .body
            .lines()
            .rev()
            .find_map(|line| line.strip_prefix("data:"))
            .unwrap_or("")
            .trim()
            .to_owned()
    } else {
        observed.body.clone()
    };
    serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("MCP reply is not JSON ({error}): {}", observed.body))
}

fn deploy_arguments(spec: &ArtifactSpec, key: &SigningKey, idempotency_key: &str) -> Value {
    let module_id = ModuleId::parse(&spec.module).unwrap();
    let mut signed = SignedArtifact::sign(
        ArtifactBundle {
            manifest: ManifestV1 {
                verification: None,
                tests: spec.tests.clone(),
                module_kind: spec.module_kind.clone(),
                exports: spec.exports.clone(),
                uses: spec.uses.clone(),
                isolation_mode: spec.isolation_mode.clone(),
                bridged_services: spec.bridged_services.clone(),
                api_version: "protrus/v1".into(),
                kind: "module".into(),
                id: module_id.clone(),
                version: spec.version.clone(),
                component_abi_version: 1,
                scope: None,
                routes: spec
                    .routes
                    .iter()
                    .map(|route| serde_json::from_value(route.clone()).unwrap())
                    .collect(),
                capabilities: spec.capabilities.clone(),
                dependencies: spec
                    .dependencies
                    .iter()
                    .map(|name| protrus_artifact::ManifestDependency { name: name.clone() })
                    .collect(),
            },
            files: BTreeMap::from([("component.wasm".into(), component(&spec.component))]),
        },
        SIGNER,
        key,
    )
    .unwrap();
    if spec.unsigned {
        signed.signer_key_id.clear();
        signed.signature.clear();
    }
    let record = ModuleRecord {
        module_id,
        revision: Revision(spec.revision),
        scope: None,
        artifact_digest: signed.bundle.digest().unwrap().0,
        dependency_generations: vec![],
        provided_generation: None,
        observed_binding: None,
        sticky_reason: None,
        routes: vec![],
        pending_cleanup: vec![],
        desired_state: DesiredState::Active,
        observed_state: ObservedState::Absent,
    };
    json!({
        "idempotency_key": idempotency_key,
        "expected_revision": spec.expected_revision,
        "record": record,
        "routes": spec.routes,
        "signed_artifact": signed,
    })
}

/// `expected` is contained in `actual`: objects by key, arrays by each expected element
/// matching some actual element, scalars by equality.
fn contains(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => expected
            .iter()
            .all(|(key, value)| actual.get(key).is_some_and(|found| contains(found, value))),
        (Value::Array(actual), Value::Array(expected)) => expected
            .iter()
            .all(|value| actual.iter().any(|found| contains(found, value))),
        _ => actual == expected,
    }
}

/// Checks one step's expectations and returns each mismatch.
fn check(observed: &Observed, expect: &Value) -> Vec<String> {
    let mut failures = Vec::new();
    let result = observed.result.as_ref();
    let structured = result.and_then(|result| result.get("structuredContent"));
    let text = result
        .and_then(|result| result["content"].as_array())
        .map(|content| {
            content
                .iter()
                .filter_map(|item| item["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    for (name, wanted) in expect.as_object().expect("expect is an object") {
        let ok = match name.as_str() {
            "status" => Some(observed.status as u64) == wanted.as_u64(),
            "status_in" => wanted
                .as_array()
                .unwrap()
                .iter()
                .any(|status| status.as_u64() == Some(observed.status as u64)),
            "body" => Some(observed.body.as_str()) == wanted.as_str(),
            "content_type" => observed
                .headers
                .get("content-type")
                .is_some_and(|value| value.starts_with(wanted.as_str().unwrap())),
            "header_present" => observed.headers.contains_key(wanted.as_str().unwrap()),
            "header_absent" => !observed.headers.contains_key(wanted.as_str().unwrap()),
            "body_contains" => observed.body.contains(wanted.as_str().unwrap()),
            "json" => serde_json::from_str::<Value>(&observed.body)
                .is_ok_and(|body| contains(&body, wanted)),
            "json_len" => {
                serde_json::from_str::<Value>(&observed.body)
                    .ok()
                    .and_then(|body| body.as_array().map(|items| items.len() as u64))
                    == wanted.as_u64()
            }
            "structured_len" => structured.is_some_and(|value| {
                wanted.as_object().unwrap().iter().all(|(field, length)| {
                    value[field].as_array().map(|items| items.len() as u64) == length.as_u64()
                })
            }),
            "is_error" => {
                result.map(|result| result["isError"].as_bool().unwrap_or(false))
                    == wanted.as_bool()
            }
            "text_contains" => text.contains(wanted.as_str().unwrap()),
            "structured" => structured.is_some_and(|value| contains(value, wanted)),
            "problem" => result
                .and_then(|result| result["_meta"].get("org.htcom.protean/problem"))
                .is_some_and(|value| contains(value, wanted)),
            "module_ids_exclude" => {
                let ids: Vec<&str> = structured
                    .and_then(|value| value["modules"].as_array())
                    .map(|modules| modules.iter().filter_map(|m| m["id"].as_str()).collect())
                    .unwrap_or_default();
                structured.is_some()
                    && wanted
                        .as_array()
                        .unwrap()
                        .iter()
                        .all(|id| !ids.contains(&id.as_str().unwrap()))
            }
            other => panic!("unknown expectation {other}"),
        };
        if !ok {
            failures.push(format!("{name}: expected {wanted}"));
        }
    }
    failures
}

fn run(manifest: &str) {
    let path = repository_root().join("examples/scenarios").join(manifest);
    let scenario: Scenario = serde_json::from_slice(
        &std::fs::read(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display())),
    )
    .unwrap_or_else(|error| panic!("parse {}: {error}", path.display()));
    let key = SigningKey::from_bytes(&[61; 32]);
    let public_key: String = key
        .verifying_key()
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let empty = serde_json::Map::new();
    let runs: Vec<RunPlan> = if scenario.runs.is_empty() {
        vec![(None, &empty, scenario.steps.as_slice())]
    } else {
        scenario
            .runs
            .iter()
            .map(|run| (Some(run.id.as_str()), &run.config, run.steps.as_slice()))
            .collect()
    };
    let mut report = Vec::new();
    let mut failed = false;
    for (run_id, overrides, steps) in runs {
        let directory = TestDirectory::new(&scenario.scenario);
        if let Some(run_id) = run_id {
            report.push(format!("RUN {run_id} {}", Value::Object(overrides.clone())));
        }
        // Unix socket paths are short on macOS, so worker control sockets live under /tmp. The
        // counter keeps scenarios that start together in this process apart.
        static NEXT_SOCKETS: AtomicUsize = AtomicUsize::new(0);
        let sockets = PathBuf::from(format!(
            "/tmp/psc-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_micros()
                % 1_000_000,
            NEXT_SOCKETS.fetch_add(1, Ordering::Relaxed)
        ));
        let _sockets = SocketDirectory(sockets.clone());
        let mut host = serde_json::to_string(&scenario.host)
            .unwrap()
            .replace("${sockets}", sockets.to_str().unwrap())
            .replace("${state}", directory.0.to_str().unwrap())
            .replace("${worker_program}", env!("CARGO_BIN_EXE_protrus-worker"));
        let mut substitutions: Vec<(&'static str, String)> = Vec::new();
        let _oci = (scenario.host["execution_mode"] == "oci").then(|| {
            let modules = scenario
                .artifacts
                .values()
                .map(|spec| spec.module.clone())
                .collect();
            let (values, cleanup) = oci_setup(&directory.0, &sockets, &key, modules);
            for (placeholder, value) in &values {
                host = host.replace(placeholder, value);
            }
            substitutions = values;
            cleanup
        });
        let mut config: Value = serde_json::from_str(&host).unwrap();
        let object = config.as_object_mut().expect("host is an object");
        object.insert("state_root".into(), json!(directory.0.join("state")));
        object.insert("artifact_root".into(), json!(directory.0.join("artifacts")));
        object.insert("trusted_signers_hex".into(), json!({ SIGNER: public_key }));
        let host_config = object
            .entry("config")
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .expect("host config is an object");
        host_config.extend(overrides.clone());
        let mut auth = Vec::new();
        if let Some(operator) = &scenario.operator {
            let token_file = directory.0.join("operator-token");
            std::fs::write(&token_file, b"scenario-operator-token").unwrap();
            // The host refuses a token file others can read.
            let mut permissions = std::fs::metadata(&token_file).unwrap().permissions();
            std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o600);
            std::fs::set_permissions(&token_file, permissions).unwrap();
            object.insert(
                "identity".into(),
                json!({"principal": operator["principal"], "bearer_token_file": token_file}),
            );
            auth.push((
                "Authorization".into(),
                "Bearer scenario-operator-token".into(),
            ));
        }
        let config_path = directory.0.join("bootstrap.json");
        std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
        let (mut host, mut address) = spawn_host(&config_path);

        let mut session: Option<String> = None;
        // Requests a step left running (`"background": <name>`), joined by `await_background`.
        let mut background: BTreeMap<String, thread::JoinHandle<Observed>> = BTreeMap::new();
        // The runner's placeholders also reach step actions and expectations (e.g. `${network_b}`).
        let substitute = |value: &Value| -> Value {
            let mut text = value.to_string();
            for (placeholder, replacement) in &substitutions {
                text = text.replace(placeholder, replacement);
            }
            serde_json::from_str(&text).unwrap()
        };
        for (index, step) in steps.iter().enumerate() {
            let action = &substitute(&step.action);
            let expect = substitute(&step.expect);
            let mut perform = || {
                if let Some(tool) = action["mcp"].as_str() {
                    let arguments = match action["deploy"].as_str() {
                        Some(name) => deploy_arguments(
                            &scenario.artifacts[name],
                            &key,
                            &format!("{}-{index}", scenario.scenario),
                        ),
                        None => with_components(&action["arguments"]),
                    };
                    let call = json!({"jsonrpc": "2.0", "id": index + 1, "method": "tools/call",
                              "params": {"name": tool, "arguments": arguments}});
                    let mut observed = http(
                        address,
                        "POST",
                        "/platform/mcp",
                        &mcp_headers(session.as_deref(), &auth),
                        call.to_string().as_bytes(),
                        false,
                    );
                    let message = rpc_message(&observed);
                    observed.result = Some(
                        message
                            .get("result")
                            .cloned()
                            .unwrap_or_else(|| json!({"rpcError": message["error"]})),
                    );
                    observed
                } else if action["initialize"].as_bool() == Some(true) {
                    let call = json!({"jsonrpc": "2.0", "id": index + 1, "method": "initialize",
                              "params": {"protocolVersion": "2025-11-25"}});
                    let observed = http(
                        address,
                        "POST",
                        "/platform/mcp",
                        &mcp_headers(None, &auth),
                        call.to_string().as_bytes(),
                        false,
                    );
                    session = observed.headers.get("mcp-session-id").cloned();
                    observed
                } else if action["restart_host"].as_bool() == Some(true) {
                    // A crash restart (Java: kill, then relaunch on the same store): the new
                    // process reconciles the durable state; later steps wait with `until_ms`.
                    let _ = host.0.kill();
                    let _ = host.0.wait();
                    (host, address) = spawn_host(&config_path);
                    Observed::default()
                } else if action["stop_host"].as_bool() == Some(true) {
                    // A graceful stop (SIGTERM): the host runs its shutdown hooks before exiting.
                    let pid = host.0.id().to_string();
                    let status = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
                    assert!(status.success(), "kill -TERM {pid}");
                    let deadline = std::time::Instant::now() + Duration::from_secs(30);
                    while host.0.try_wait().unwrap().is_none() {
                        assert!(std::time::Instant::now() < deadline, "host did not stop on SIGTERM");
                        thread::sleep(Duration::from_millis(100));
                    }
                    Observed::default()
                } else if let Some(module) = action["kill_worker"].as_str() {
                    kill_worker(&sockets, module);
                    Observed::default()
                } else if let Some(module) = action["container"].as_str() {
                    inspect_container(module)
                } else if let Some(module) = action["kill_container"].as_str() {
                    kill_container(module);
                    Observed::default()
                } else if let Some(name) = action["await_background"].as_str() {
                    background
                        .remove(name)
                        .unwrap_or_else(|| panic!("no background request {name}"))
                        .join()
                        .expect("the background request completes")
                } else if let Some(millis) = action["wait_ms"].as_u64() {
                    thread::sleep(Duration::from_millis(millis));
                    Observed::default()
                } else if let Some(method) = action["http"].as_str() {
                    let mut headers: Vec<(String, String)> = auth.clone();
                    headers.extend(
                        action["headers"]
                            .as_object()
                            .map(|headers| {
                                headers
                                    .iter()
                                    .map(|(name, value)| {
                                        (name.clone(), value.as_str().unwrap().to_owned())
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default(),
                    );
                    if action["session"].as_bool() == Some(true) {
                        headers.push((
                            "Mcp-Session-Id".into(),
                            session
                                .clone()
                                .expect("a session from an earlier initialize"),
                        ));
                    }
                    let path = action["path"].as_str().unwrap().to_owned();
                    let body = action["body"].as_str().unwrap_or("").as_bytes().to_vec();
                    let headers_only = action["headers_only"].as_bool() == Some(true);
                    match action["background"].as_str() {
                        // A request a later step expects to block (e.g. at a breakpoint).
                        Some(name) => {
                            let method = method.to_owned();
                            background.insert(
                                name.to_owned(),
                                thread::spawn(move || {
                                    http(address, &method, &path, &headers, &body, headers_only)
                                }),
                            );
                            Observed::default()
                        }
                        None => http(address, method, &path, &headers, &body, headers_only),
                    }
                } else {
                    panic!("step {index} ({}) has no known action: {action}", step.id);
                }
            };
            let deadline =
                std::time::Instant::now() + Duration::from_millis(step.until_ms.unwrap_or(0));
            for _ in 1..step.repeat.unwrap_or(1) {
                perform();
            }
            let (observed, failures) = loop {
                let observed = perform();
                let failures = check(&observed, &expect);
                if failures.is_empty() || std::time::Instant::now() >= deadline {
                    break (observed, failures);
                }
                thread::sleep(Duration::from_millis(100));
            };
            let label = format!(
                "{} #{index}{}",
                step.id,
                step.note
                    .as_deref()
                    .map(|note| format!(" — {note}"))
                    .unwrap_or_default()
            );
            let gap = step
                .gap
                .as_ref()
                .map(|gap| (gap, check(&observed, &gap.expect)));
            if let Some((gap, gap_failures)) = &gap {
                if gap_failures.is_empty() {
                    failed = true;
                    report.push(format!(
                        "GAP CLOSED {label}: Java's contract now holds; move it into `expect` ({})",
                        gap.why
                    ));
                } else {
                    report.push(format!("GAP {label}: {}", gap.why));
                }
            }
            if failures.is_empty() {
                report.push(format!("PASS {label}"));
            } else {
                failed = true;
                report.push(format!(
                    "FAIL {label}\n    {}\n    observed: status={} result={} body={}",
                    failures.join("\n    "),
                    observed.status,
                    observed
                        .result
                        .as_ref()
                        .map(Value::to_string)
                        .unwrap_or_default(),
                    observed.body.chars().take(400).collect::<String>()
                ));
            }
        }
    }
    for skipped in &scenario.not_applicable {
        report.push(format!(
            "N/A {}: {}",
            skipped["id"].as_str().unwrap_or("?"),
            skipped["reason"].as_str().unwrap_or("")
        ));
    }
    let report = report.join("\n");
    println!("{report}");
    assert!(!failed, "scenario {} failed:\n{report}", scenario.scenario);
}

#[test]
fn java_mcp_in_process_scenario() {
    run("inprocess-mcp.json");
}

#[test]
fn java_mcp_worker_scenario() {
    run("worker-mcp.json");
}

#[test]
fn java_mcp_configuration_scenario() {
    run("configuration-mcp.json");
}

#[test]
fn java_mcp_config_reload_scenario() {
    run("config-reload-mcp.json");
}

#[test]
#[ignore = "builds the production Linux worker image and runs signed OCI pairs in Docker"]
fn java_mcp_container_scenario() {
    run("container-mcp.json");
}

#[test]
fn java_mcp_module_store_scenario() {
    run("module-store-mcp.json");
}

#[test]
fn java_mcp_shared_module_scenario() {
    run("shared-module-mcp.json");
}

#[test]
fn java_mcp_shared_module_worker_scenario() {
    run("shared-module-worker-mcp.json");
}

#[test]
fn java_mcp_shared_lib_scenario() {
    run("shared-lib-mcp.json");
}
