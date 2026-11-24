//! OCI launch contract. Container lifecycle must reuse `protrus-worker/v1`;
//! this crate only validates OCI-specific isolation inputs before launch.
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use hmac::{Hmac, KeyInit, Mac};
use protrus_core::{ModuleId, ModuleRecord, Revision, RuntimeBackend, RuntimeError};
#[cfg(unix)]
use protrus_runtime_worker::VerifiedUnixWorkerControl;
use protrus_runtime_worker::{
    BridgeCall, BridgeReply, LoopbackHttpWorkerTarget, MutationCommand, MutationReply,
    ProtocolError, WorkerControl, WorkerExpectation, WorkerHttpError, WorkerHttpProxy,
    WorkerHttpTarget, WorkerRuntimeBackend,
};
use sha2::Sha256;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::PathBuf,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

/// Private loopback HTTP control client for a container worker. Its HMAC wire
/// form deliberately follows Protean's WorkerAdminClient/BridgeHmac contract.
pub struct HttpWorkerControl {
    address: SocketAddr,
    secret: Vec<u8>,
}

const MAX_CONTROL_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_CONTROL_HEADER_LINE_BYTES: usize = 8 * 1024;

fn read_control_header_line<R: BufRead>(reader: &mut R) -> Result<String, ProtocolError> {
    let mut line = Vec::new();
    reader
        .by_ref()
        .take((MAX_CONTROL_HEADER_LINE_BYTES + 1) as u64)
        .read_until(b'\n', &mut line)
        .map_err(|e| ProtocolError::Transport(e.to_string()))?;
    if line.len() > MAX_CONTROL_HEADER_LINE_BYTES || !line.ends_with(b"\n") {
        return Err(ProtocolError::Transport(
            "container control response header exceeds limit".into(),
        ));
    }
    String::from_utf8(line).map_err(|_| ProtocolError::Transport("invalid control header".into()))
}

impl HttpWorkerControl {
    pub fn new(address: SocketAddr, secret: impl AsRef<[u8]>) -> Result<Self, ProtocolError> {
        if !address.ip().is_loopback() || secret.as_ref().is_empty() {
            return Err(ProtocolError::Transport(
                "container HTTP control requires loopback and a secret".into(),
            ));
        }
        Ok(Self {
            address,
            secret: secret.as_ref().to_vec(),
        })
    }

    fn signature(&self, timestamp: u64, nonce: &str, body: &[u8]) -> String {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&self.secret).expect("HMAC accepts arbitrary key sizes");
        mac.update(format!("{timestamp}\n{nonce}\n").as_bytes());
        mac.update(body);
        STANDARD.encode(mac.finalize().into_bytes())
    }

    fn healthy(&self) -> Result<bool, ProtocolError> {
        let mut stream =
            TcpStream::connect_timeout(&self.address, std::time::Duration::from_secs(1))
                .map_err(|e| ProtocolError::Transport(e.to_string()))?;
        write!(
            stream,
            "GET /__admin/health HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
            self.address
        )
        .map_err(|e| ProtocolError::Transport(e.to_string()))?;
        let mut reader = BufReader::new(stream);
        let line = read_control_header_line(&mut reader)?;
        Ok(line.split_whitespace().nth(1) == Some("200"))
    }
}

impl WorkerControl for HttpWorkerControl {
    fn mutate(&self, command: MutationCommand) -> Result<MutationReply, ProtocolError> {
        let body =
            serde_json::to_vec(&command).map_err(|e| ProtocolError::Transport(e.to_string()))?;
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| ProtocolError::Transport(e.to_string()))?
            .as_millis() as u64;
        let mut nonce_bytes = [0_u8; 16];
        getrandom::fill(&mut nonce_bytes).map_err(|e| ProtocolError::Transport(e.to_string()))?;
        let nonce = URL_SAFE_NO_PAD.encode(nonce_bytes);
        let mut stream =
            TcpStream::connect_timeout(&self.address, std::time::Duration::from_secs(5))
                .map_err(|e| ProtocolError::Transport(e.to_string()))?;
        write!(stream, "POST /__admin/mutation HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nX-Protean-Bridge-Ts: {}\r\nX-Protean-Bridge-Nonce: {}\r\nX-Protean-Bridge-Sig: {}\r\nConnection: close\r\n\r\n", self.address, body.len(), timestamp, nonce, self.signature(timestamp, &nonce, &body)).map_err(|e| ProtocolError::Transport(e.to_string()))?;
        stream
            .write_all(&body)
            .map_err(|e| ProtocolError::Transport(e.to_string()))?;
        let mut reader = BufReader::new(stream);
        let status = read_control_header_line(&mut reader)?;
        if !status.split_whitespace().nth(1).is_some_and(|s| s == "200") {
            return Err(ProtocolError::Transport(
                "container control rejected mutation".into(),
            ));
        }
        let mut len = None;
        let mut header_bytes = 0;
        loop {
            let line = read_control_header_line(&mut reader)?;
            header_bytes += line.len();
            if header_bytes > MAX_CONTROL_HEADER_LINE_BYTES {
                return Err(ProtocolError::Transport(
                    "container control response headers exceed limit".into(),
                ));
            }
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                if len.is_some() {
                    return Err(ProtocolError::Transport(
                        "duplicate control content-length".into(),
                    ));
                }
                len = Some(
                    value
                        .trim()
                        .parse()
                        .map_err(|_| ProtocolError::Transport("invalid control length".into()))?,
                );
            }
        }
        let len = len.ok_or_else(|| ProtocolError::Transport("missing control length".into()))?;
        if len > MAX_CONTROL_RESPONSE_BYTES {
            return Err(ProtocolError::Transport(
                "container control response exceeds limit".into(),
            ));
        }
        let mut response = vec![0; len];
        reader
            .read_exact(&mut response)
            .map_err(|e| ProtocolError::Transport(e.to_string()))?;
        serde_json::from_slice(&response).map_err(|e| ProtocolError::Transport(e.to_string()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OciSecurityProfile {
    pub run_as_non_root: bool,
    pub read_only_rootfs: bool,
    pub drop_all_capabilities: bool,
    pub writable_tmpfs: Vec<PathBuf>,
    pub private_control_network: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OciWorkerLaunch {
    pub module_id: ModuleId,
    pub revision: Revision,
    pub image_digest: String,
    pub control_socket: PathBuf,
    pub artifact_directory: PathBuf,
    pub component_digest: String,
    pub control_secret_file: Option<PathBuf>,
    pub database_scope: Option<String>,
    pub database_credential_file: Option<PathBuf>,
    /// The host's shared-lib blob directory, mounted read-only at the same path; the worker
    /// reads the bytes of each `shared-lib:` generation it is launched with (design 17 §4.4).
    pub shared_lib_directory: Option<PathBuf>,
    /// The LIBRARY modules the module `uses` (design 01 §6): each library's materialized
    /// artifact is mounted read-only at the same path and named to the worker.
    pub libraries: Vec<protrus_runtime_worker::WorkerLibrary>,
    pub profile: OciSecurityProfile,
    pub worker_expectation: WorkerExpectation,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum OciLaunchError {
    #[error("OCI image must be pinned by sha256 digest")]
    UnpinnedImage,
    #[error("container must not run as root")]
    RootUser,
    #[error("container root filesystem must be read-only")]
    WritableRootfs,
    #[error("container Linux capabilities must be dropped")]
    CapabilitiesRetained,
    #[error("container control network must be private")]
    PublicControlNetwork,
    #[error("OCI launch revision does not match its worker expectation")]
    RevisionMismatch,
    #[error("OCI control socket and artifact directory must be distinct absolute paths")]
    InvalidHostPaths,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OciContainer {
    /// Primary worker runtime identity.
    pub runtime_id: String,
    /// Companion host-owned runtimes (for example a future egress gateway).
    /// They are not module-visible identities and are retired with `runtime_id`.
    pub associated_runtime_ids: Vec<String>,
    pub control_socket: PathBuf,
    /// Docker/OCI publishes the module HTTP port only on host loopback. The
    /// host proxy uses this address; it is never reported to public clients.
    pub data_plane_address: SocketAddr,
}

impl OciContainer {
    pub fn http_target(
        &self,
        max_response_body: usize,
    ) -> Result<LoopbackHttpWorkerTarget, WorkerHttpError> {
        LoopbackHttpWorkerTarget::new(self.data_plane_address, max_response_body)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum OciEngineError {
    #[error("OCI engine: {0}")]
    Message(String),
}

/// Adapter seam for a local Docker/Podman/CRI implementation. It starts only
/// a hardened worker container; all module lifecycle messages stay on the
/// worker control channel.
pub trait OciEngine: Send + Sync {
    fn start(&self, launch: &OciWorkerLaunch) -> Result<OciContainer, OciEngineError>;
    fn stop(&self, container: &OciContainer) -> Result<(), OciEngineError>;
    /// A launcher may use this only to decide whether to request signed-record
    /// reconciliation. Engines that cannot observe runtime state opt out.
    fn is_running(&self, _container: &OciContainer) -> Result<bool, OciEngineError> {
        Err(OciEngineError::Message(
            "OCI engine does not support runtime state inspection".into(),
        ))
    }
}

impl<T: OciEngine + ?Sized> OciEngine for &T {
    fn start(&self, launch: &OciWorkerLaunch) -> Result<OciContainer, OciEngineError> {
        (*self).start(launch)
    }
    fn stop(&self, container: &OciContainer) -> Result<(), OciEngineError> {
        (*self).stop(container)
    }
    fn is_running(&self, container: &OciContainer) -> Result<bool, OciEngineError> {
        (*self).is_running(container)
    }
}

/// What a container spawn reads, Protean's `worker.container.*` (FUTURE tier): a change applies
/// to the next container, never to one already running.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OciSpawnValues {
    /// The pinned worker image (`sha256:` digest).
    pub image_digest: String,
    /// Docker's `--memory` value, e.g. `512m`.
    pub memory: String,
    pub pids_limit: u64,
    pub seccomp_profile: Option<PathBuf>,
    /// The host a container reaches the database at.
    pub container_db_host: String,
    /// The internal network the worker joins behind its gateway (`worker.container.network`).
    /// Empty means the network the verified gateway was configured with.
    pub network: String,
}

impl Default for OciSpawnValues {
    fn default() -> Self {
        Self {
            image_digest: String::new(),
            memory: "512m".into(),
            pids_limit: 1024,
            seccomp_profile: None,
            container_db_host: "host.docker.internal".into(),
            network: String::new(),
        }
    }
}

/// Shared, updatable `OciSpawnValues`. The engine and the launch resolver hold the same one, and
/// each spawn reads it once.
#[derive(Debug, Default)]
pub struct OciSpawnSettings(std::sync::RwLock<OciSpawnValues>);

impl OciSpawnSettings {
    pub fn new(values: OciSpawnValues) -> Self {
        Self(std::sync::RwLock::new(values))
    }

    pub fn values(&self) -> OciSpawnValues {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn update(&self, change: impl FnOnce(&mut OciSpawnValues)) {
        change(
            &mut self
                .0
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
    }
}

/// Local Docker CLI adapter. The engine never accepts a target URL from an
/// artifact: it publishes the worker's fixed internal HTTP port onto host
/// loopback and discovers that port after Docker has started the container.
#[derive(Clone, Debug)]
pub struct DockerCliEngine {
    pub binary: PathBuf,
    pub container_http_port: u16,
    /// Memory, pids and seccomp, read at each spawn.
    pub spawn: Arc<OciSpawnSettings>,
    pub network: Option<String>,
    /// Numeric uid:gid avoids depending on a named user inside the image.
    pub user: String,
    /// The worker image entrypoint may be overridden by the host launcher.
    pub command: Vec<String>,
    /// Optional host-owned ingress gateway for an internal-only worker.
    pub gateway: Option<DockerGateway>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DockerGateway {
    pub image_digest: String,
    pub worker_network: String,
    pub command: Vec<String>,
}

impl Default for DockerCliEngine {
    fn default() -> Self {
        Self {
            binary: "docker".into(),
            container_http_port: 8080,
            spawn: Arc::default(),
            network: None,
            user: "65532:65532".into(),
            command: vec![],
            gateway: None,
        }
    }
}

impl DockerCliEngine {
    /// Returns false when either half of a gateway pair has exited. Callers
    /// must route a detected crash through signed-record reconciliation, not
    /// recreate a runtime directly.
    pub fn is_running(&self, container: &OciContainer) -> Result<bool, OciEngineError> {
        for runtime_id in
            std::iter::once(&container.runtime_id).chain(container.associated_runtime_ids.iter())
        {
            let output = self.output(&[
                "inspect".into(),
                "--format".into(),
                "{{.State.Running}}".into(),
                runtime_id.clone(),
            ])?;
            if !output.status.success() || String::from_utf8_lossy(&output.stdout).trim() != "true"
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
    fn gateway_args(
        &self,
        gateway: &DockerGateway,
        worker_name: &str,
        gateway_name: &str,
    ) -> Vec<String> {
        let spawn = self.spawn.values();
        let mut args = vec![
            "run".into(),
            "-d".into(),
            "--rm".into(),
            "--name".into(),
            gateway_name.into(),
            "--read-only".into(),
            "--cap-drop=ALL".into(),
            "--security-opt=no-new-privileges".into(),
            "--user".into(),
            self.user.clone(),
            "--pids-limit".into(),
            spawn.pids_limit.to_string(),
            "--memory".into(),
            spawn.memory,
            "--tmpfs".into(),
            "/tmp:rw,nosuid,nodev,noexec,size=64m".into(),
            "-p".into(),
            format!("127.0.0.1:0:{}", self.container_http_port),
            "-e".into(),
            format!(
                "WORKER_ORIGIN=http://{worker_name}:{}",
                self.container_http_port
            ),
            gateway.image_digest.clone(),
        ];
        args.extend(gateway.command.iter().cloned());
        args
    }

    /// The network a spawn puts the worker on behind its gateway: `worker.container.network` as
    /// it is at this spawn, else the verified gateway's network. `None` without a gateway.
    fn worker_network(&self) -> Option<String> {
        let gateway = self.gateway.as_ref()?;
        let configured = self.spawn.values().network;
        let network = if configured.is_empty() { gateway.worker_network.clone() } else { configured };
        (!network.is_empty()).then_some(network)
    }

    fn container_name(&self, launch: &OciWorkerLaunch) -> String {
        format!(
            "protrus-{}-{}",
            launch.module_id.as_str(),
            launch.revision.0
        )
    }

    fn run_args(
        &self,
        launch: &OciWorkerLaunch,
        name: &str,
        publish: bool,
        network: Option<&str>,
    ) -> Vec<String> {
        let spawn = self.spawn.values();
        let mut args = vec![
            "run".into(),
            "-d".into(),
            "--rm".into(),
            "--name".into(),
            name.into(),
            "--read-only".into(),
            "--cap-drop=ALL".into(),
            "--security-opt=no-new-privileges".into(),
            "--user".into(),
            self.user.clone(),
            "--pids-limit".into(),
            spawn.pids_limit.to_string(),
            "--memory".into(),
            spawn.memory.clone(),
            "--tmpfs".into(),
            "/tmp:rw,nosuid,nodev,noexec,size=64m".into(),
            "-v".into(),
            {
                let parent = launch
                    .control_socket
                    .parent()
                    .expect("absolute control socket has a parent");
                format!("{}:{}", parent.display(), parent.display())
            },
            "-v".into(),
            format!(
                "{}:{}:ro",
                launch.artifact_directory.display(),
                launch.artifact_directory.display()
            ),
            "-e".into(),
            format!(
                "PROTRUS_WORKER_CONTROL_SOCKET={}",
                launch.control_socket.display()
            ),
            "-e".into(),
            format!(
                "PROTRUS_WORKER_ARTIFACT_DIRECTORY={}",
                launch.artifact_directory.display()
            ),
            "-e".into(),
            format!(
                "PROTRUS_WORKER_ARTIFACT_DIGEST={}",
                launch.worker_expectation.artifact_digest
            ),
            "-e".into(),
            format!("PROTRUS_WORKER_MODULE_ID={}", launch.module_id),
            "-e".into(),
            format!(
                "PROTRUS_WORKER_COMPONENT_DIGEST={}",
                launch.component_digest
            ),
            "-e".into(),
            format!(
                "PROTRUS_WORKER_COMPONENT_ABI_VERSION={}",
                launch.worker_expectation.required_component_abi_version
            ),
            "-e".into(),
            format!(
                "PROTRUS_WORKER_GRANTED_CAPABILITIES={}",
                serde_json::to_string(&launch.worker_expectation.granted_capabilities)
                    .expect("capabilities serialize")
            ),
            "-e".into(),
            format!(
                "PROTRUS_WORKER_DEPENDENCY_GENERATIONS={}",
                serde_json::to_string(&launch.worker_expectation.resolved_dependency_generations)
                    .expect("dependency generations serialize")
            ),
            "-e".into(),
            format!("PROTRUS_WORKER_HTTP_PORT={}", self.container_http_port),
            "-e".into(),
            format!("PROTRUS_WORKER_REVISION={}", launch.revision.0),
        ];
        if let Some(secret_file) = &launch.control_secret_file {
            args.push("-v".into());
            args.push(format!(
                "{}:/etc/protrus/control-secret:ro",
                secret_file.display()
            ));
        }
        if let Some(directory) = &launch.shared_lib_directory {
            args.push("-v".into());
            args.push(format!("{}:{}:ro", directory.display(), directory.display()));
            args.push("-e".into());
            args.push(format!("PROTRUS_WORKER_SHARED_LIB_DIRECTORY={}", directory.display()));
        }
        if !launch.libraries.is_empty() {
            for library in &launch.libraries {
                args.push("-v".into());
                args.push(format!(
                    "{}:{}:ro",
                    library.directory.display(),
                    library.directory.display()
                ));
            }
            args.push("-e".into());
            args.push(format!(
                "{}={}",
                protrus_runtime_worker::WORKER_LIBRARIES_ENV,
                serde_json::to_string(&launch.libraries).expect("libraries are serializable")
            ));
        }
        if let Some(database_file) = &launch.database_credential_file {
            args.push("-v".into());
            args.push(format!(
                "{}:/run/protrus/db-credentials.json:ro",
                database_file.display()
            ));
            args.push("-e".into());
            args.push(
                "PROTRUS_WORKER_DATABASE_CREDENTIAL_FILE=/run/protrus/db-credentials.json".into(),
            );
            if let Some(scope) = &launch.database_scope {
                args.push("-e".into());
                args.push(format!("PROTRUS_WORKER_DATABASE_SCOPE={scope}"));
            }
        }
        if publish {
            args.push("-p".into());
            args.push(format!("127.0.0.1:0:{}", self.container_http_port));
        }
        if let Some(network) = network
            .or(self.network.as_deref())
            .filter(|network| !network.is_empty())
        {
            args.push("--network".into());
            args.push(network.into());
        }
        if let Some(profile) = spawn.seccomp_profile.as_ref() {
            args.push("--security-opt".into());
            args.push(format!("seccomp={}", profile.display()));
        }
        args.push(launch.image_digest.clone());
        args.extend(self.command.iter().cloned());
        args
    }

    fn output(&self, args: &[String]) -> Result<std::process::Output, OciEngineError> {
        Command::new(&self.binary)
            .args(args)
            .output()
            .map_err(|error| OciEngineError::Message(error.to_string()))
    }

    fn discovered_loopback_port(&self, name: &str) -> Result<SocketAddr, OciEngineError> {
        let args = vec![
            "port".into(),
            name.into(),
            format!("{}/tcp", self.container_http_port),
        ];
        let output = self.output(&args)?;
        if output.status.success()
            && let Some(address) = parse_loopback_port(&String::from_utf8_lossy(&output.stdout))
        {
            return Ok(address);
        }
        // Docker Desktop can expose a `-p 127.0.0.1:0:PORT` binding in
        // inspect while `docker port NAME PORT/tcp` prints no line for images
        // that do not declare EXPOSE. The inspect fallback reads only this
        // exact TCP binding and still rejects non-loopback hosts.
        let inspect_args = vec![
            "inspect".into(),
            "--format".into(),
            format!(
                "{{{{with index .NetworkSettings.Ports \"{}/tcp\"}}}}{{{{(index . 0).HostIp}}}}:{{{{(index . 0).HostPort}}}}{{{{end}}}}",
                self.container_http_port
            ),
            name.into(),
        ];
        let inspect = self.output(&inspect_args)?;
        if inspect.status.success()
            && let Some(address) = parse_loopback_port(&String::from_utf8_lossy(&inspect.stdout))
        {
            return Ok(address);
        }
        Err(OciEngineError::Message(format!(
            "worker port must have a loopback binding; docker port={:?}, inspect={:?}, stderr={:?}",
            String::from_utf8_lossy(&output.stdout).trim(),
            String::from_utf8_lossy(&inspect.stdout).trim(),
            String::from_utf8_lossy(&inspect.stderr).trim(),
        )))
    }
}

fn parse_loopback_port(output: &str) -> Option<SocketAddr> {
    for line in output.lines() {
        let line = line.trim();
        let port = if let Some(port) = line.strip_prefix("127.0.0.1:") {
            port.parse::<u16>()
                .ok()
                .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        } else if let Some(port) = line.strip_prefix("[::1]:") {
            port.parse::<u16>()
                .ok()
                .map(|port| SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], port)))
        } else {
            None
        };
        if let Some(address) = port.filter(|address| address.ip().is_loopback()) {
            return Some(address);
        }
    }
    None
}

impl OciEngine for DockerCliEngine {
    fn start(&self, launch: &OciWorkerLaunch) -> Result<OciContainer, OciEngineError> {
        let name = self.container_name(launch);
        // Reconciliation can re-derive this deterministic module/revision name
        // after an unclean host exit. Match Protean's spawnContainer safety net:
        // remove the stale same-name container before creating its replacement.
        // A missing name is intentionally ignored.
        let gateway_name = format!("{name}-gateway");
        let mut stale = vec!["rm".into(), "-f".into(), name.clone()];
        if self.gateway.is_some() {
            stale.push(gateway_name.clone());
        }
        let _ = self.output(&stale);
        let network = self.worker_network();
        let (publish, worker_network) = match (&self.gateway, &network) {
            (Some(gateway), Some(network)) if gateway.image_digest.starts_with("sha256:") => {
                (false, Some(network.as_str()))
            }
            (Some(_), _) => {
                return Err(OciEngineError::Message(
                    "gateway requires a digest-pinned image and worker network".into(),
                ));
            }
            (None, _) => (true, None),
        };
        let output = self.output(&self.run_args(launch, &name, publish, worker_network))?;
        if !output.status.success() {
            // Docker can reserve a name/create a stopped container even when
            // a later bind-mount or runtime setup step fails.
            let _ = self.output(&["rm".into(), "-f".into(), name.clone()]);
            return Err(OciEngineError::Message(
                String::from_utf8_lossy(&output.stderr).into(),
            ));
        }
        if let Some(gateway) = &self.gateway {
            let gateway_args = self.gateway_args(gateway, &name, &gateway_name);
            if !self.output(&gateway_args)?.status.success()
                || !self
                    .output(&[
                        "network".into(),
                        "connect".into(),
                        worker_network.unwrap_or_default().to_owned(),
                        gateway_name.clone(),
                    ])?
                    .status
                    .success()
            {
                let _ =
                    self.output(&["rm".into(), "-f".into(), name.clone(), gateway_name.clone()]);
                return Err(OciEngineError::Message("gateway launch failed".into()));
            }
        }
        let target_name = self
            .gateway
            .as_ref()
            .map(|_| gateway_name.as_str())
            .unwrap_or(&name);
        match self.discovered_loopback_port(target_name) {
            Ok(data_plane_address) => Ok(OciContainer {
                runtime_id: name,
                associated_runtime_ids: self
                    .gateway
                    .as_ref()
                    .map(|_| vec![gateway_name.clone()])
                    .unwrap_or_default(),
                control_socket: launch.control_socket.clone(),
                data_plane_address,
            }),
            Err(error) => {
                let _ = self.stop(&OciContainer {
                    runtime_id: name,
                    associated_runtime_ids: self
                        .gateway
                        .as_ref()
                        .map(|_| vec![gateway_name])
                        .unwrap_or_default(),
                    control_socket: launch.control_socket.clone(),
                    data_plane_address: SocketAddr::from(([127, 0, 0, 1], 1)),
                });
                Err(error)
            }
        }
    }

    fn stop(&self, container: &OciContainer) -> Result<(), OciEngineError> {
        let mut args = vec!["rm".into(), "-f".into(), container.runtime_id.clone()];
        args.extend(container.associated_runtime_ids.iter().cloned());
        let output = self.output(&args)?;
        if output.status.success() {
            Ok(())
        } else {
            Err(OciEngineError::Message(
                String::from_utf8_lossy(&output.stderr).into(),
            ))
        }
    }

    fn is_running(&self, container: &OciContainer) -> Result<bool, OciEngineError> {
        DockerCliEngine::is_running(self, container)
    }
}

pub struct OciSupervisor<E: OciEngine> {
    engine: E,
}

/// OCI lifecycle backend using the Java-parity loopback HTTP control transport.
/// The secret is host-owned and delivered through an owner-only read-only
/// Docker file mount; its value is never added to container arguments or
/// environment.
pub struct OciHttpWorkerRuntime<E: OciEngine> {
    supervisor: OciSupervisor<E>,
    container: OciContainer,
    worker: WorkerRuntimeBackend<HttpWorkerControl>,
    data_plane: Option<OciDataPlane>,
    /// Also signs the worker's debug channel (design 17 §5.4).
    control_secret: Vec<u8>,
}

impl<E: OciEngine> OciHttpWorkerRuntime<E> {
    pub fn launch(
        engine: E,
        launch: OciWorkerLaunch,
        control_secret: impl AsRef<[u8]>,
    ) -> Result<Self, OciRuntimeError> {
        let supervisor = OciSupervisor::new(engine);
        let container = supervisor.launch(&launch)?;
        let control_secret = control_secret.as_ref().to_vec();
        let control = match HttpWorkerControl::new(container.data_plane_address, &control_secret) {
            Ok(control) => control,
            Err(error) => {
                let _ = supervisor.stop(&container);
                return Err(error.into());
            }
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            match control.healthy() {
                Ok(true) => break,
                Ok(false) | Err(_) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                Ok(false) | Err(_) => {
                    let _ = supervisor.stop(&container);
                    return Err(OciRuntimeError::Worker(ProtocolError::Transport(
                        "container health readiness timeout".into(),
                    )));
                }
            }
        }
        Ok(Self {
            supervisor,
            container,
            worker: WorkerRuntimeBackend::new(control),
            data_plane: None,
            control_secret,
        })
    }

    /// Host launchers use this immutable pair identity when constructing an
    /// `OciCrashWatcher`. It intentionally exposes no engine operation and
    /// cannot be used to recreate a runtime outside stored reconciliation.
    pub fn container(&self) -> &OciContainer {
        &self.container
    }

    pub fn with_data_plane(
        mut self,
        proxy: Arc<WorkerHttpProxy>,
        max_response_body: usize,
    ) -> Result<Self, OciRuntimeError> {
        let target = match self.container.http_target(max_response_body) {
            Ok(target) => {
                Arc::new(target.with_control_secret(&self.control_secret)) as Arc<dyn WorkerHttpTarget>
            }
            Err(error) => {
                let _ = self.supervisor.stop(&self.container);
                return Err(error.into());
            }
        };
        self.data_plane = Some(OciDataPlane { proxy, target });
        Ok(self)
    }
}

impl<E: OciEngine> RuntimeBackend for OciHttpWorkerRuntime<E> {
    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.worker.prepare(record)
    }
    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.worker.verify(record)
    }
    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.worker.activate(record)?;
        if let Some(data_plane) = &self.data_plane {
            data_plane.proxy.register(
                record.module_id.clone(),
                record.revision.clone(),
                data_plane.target.clone(),
            );
        }
        Ok(())
    }
    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        // A crashed container cannot acknowledge Drain/Stop. It must still
        // lose its host proxy target before the caller records the failure;
        // otherwise an exact revision can keep receiving requests to a dead
        // loopback port while reconcile decides what to do next.
        let control_result = self.worker.drain_and_stop(record);
        if let Some(data_plane) = &self.data_plane {
            data_plane.proxy.remove(&record.module_id, &record.revision);
        }
        let stop_result = self
            .supervisor
            .stop(&self.container)
            .map_err(|error| RuntimeError {
                phase: "oci_stop",
                message: error.to_string(),
            });
        control_result?;
        stop_result
    }

    fn runtime_id(&self, _record: &ModuleRecord) -> Option<String> {
        Some(format!("container:{}", self.container.runtime_id))
    }

    fn isolation_mode(&self) -> &'static str {
        CONTAINER_MODE
    }
}

impl<E: OciEngine> OciSupervisor<E> {
    pub fn new(engine: E) -> Self {
        Self { engine }
    }

    pub fn launch(&self, launch: &OciWorkerLaunch) -> Result<OciContainer, OciSupervisorError> {
        launch.validate()?;
        Ok(self.engine.start(launch)?)
    }

    pub fn stop(&self, container: &OciContainer) -> Result<(), OciSupervisorError> {
        self.engine.stop(container)?;
        Ok(())
    }

    pub fn is_running(&self, container: &OciContainer) -> Result<bool, OciSupervisorError> {
        Ok(self.engine.is_running(container)?)
    }
}

/// Protean's mode name for a worker-container runtime.
pub const CONTAINER_MODE: &str = "container";

/// Host-owned callback for restoring deployments from persisted, signed
/// records. OCI crash handling deliberately cannot accept a direct runtime
/// factory: `DeploymentService::reconcile_stored()` remains the owner of the
/// artifact and revision fence.
pub trait StoredReconcileTrigger: Send + Sync {
    fn reconcile_stored(&self) -> Result<(), String>;
}

impl<F> StoredReconcileTrigger for F
where
    F: Fn() -> Result<(), String> + Send + Sync,
{
    fn reconcile_stored(&self) -> Result<(), String> {
        self()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrashWatchOutcome {
    Running,
    Retiring,
    /// The pair exited while host auto-restart was disabled. This exit is
    /// intentionally consumed and must not be retried if the flag changes.
    RestartSuppressed,
    ReconcileTriggered,
    AlreadyTriggered,
}

/// A host launcher polls this watcher or drives it from a provider exit event.
/// It issues at most one reconciliation request per observed pair crash and
/// never recreates a worker itself. Call `mark_retiring` before intentional
/// drain/stop so a normal lifecycle exit cannot cause a recovery request.
pub struct OciCrashWatcher<E: OciEngine, T: StoredReconcileTrigger> {
    supervisor: OciSupervisor<E>,
    container: OciContainer,
    trigger: T,
    retiring: AtomicBool,
    triggered: AtomicBool,
}

impl<E: OciEngine, T: StoredReconcileTrigger> OciCrashWatcher<E, T> {
    pub fn new(engine: E, container: OciContainer, trigger: T) -> Self {
        Self {
            supervisor: OciSupervisor::new(engine),
            container,
            trigger,
            retiring: AtomicBool::new(false),
            triggered: AtomicBool::new(false),
        }
    }

    pub fn mark_retiring(&self) {
        self.retiring.store(true, Ordering::Release);
    }

    /// Cancels an intent fence only when the host's stop/replacement attempt
    /// failed before it retired the pair. A watcher that has already consumed
    /// a crash remains one-shot through `triggered`.
    pub fn resume(&self) {
        self.retiring.store(false, Ordering::Release);
    }

    pub fn poll_once(&self) -> Result<CrashWatchOutcome, OciSupervisorError> {
        self.poll_once_with_auto_restart(true)
    }

    /// Mirrors Protean's exit-time auto-restart decision. A disabled flag
    /// consumes the observed crash, rather than allowing a later flag change
    /// to restart an already-dead pair.
    pub fn poll_once_with_auto_restart(
        &self,
        auto_restart: bool,
    ) -> Result<CrashWatchOutcome, OciSupervisorError> {
        if self.retiring.load(Ordering::Acquire) {
            return Ok(CrashWatchOutcome::Retiring);
        }
        if self.supervisor.is_running(&self.container)? {
            return Ok(CrashWatchOutcome::Running);
        }
        if self.triggered.swap(true, Ordering::AcqRel) {
            return Ok(CrashWatchOutcome::AlreadyTriggered);
        }
        if !auto_restart {
            return Ok(CrashWatchOutcome::RestartSuppressed);
        }
        self.trigger
            .reconcile_stored()
            .map_err(OciEngineError::Message)?;
        Ok(CrashWatchOutcome::ReconcileTriggered)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum OciSupervisorError {
    #[error(transparent)]
    Launch(#[from] OciLaunchError),
    #[error(transparent)]
    Engine(#[from] OciEngineError),
}

/// OCI does not introduce a second module lifecycle. Once the engine has
/// started a hardened container, this adapter delegates all lifecycle steps to
/// the verified worker control session exposed by that container.
#[cfg(unix)]
pub struct OciWorkerRuntime<E: OciEngine> {
    supervisor: OciSupervisor<E>,
    container: OciContainer,
    worker: WorkerRuntimeBackend<VerifiedUnixWorkerControl>,
    data_plane: Option<OciDataPlane>,
}

#[cfg(unix)]
struct OciDataPlane {
    proxy: Arc<WorkerHttpProxy>,
    target: Arc<dyn WorkerHttpTarget>,
}

#[cfg(unix)]
impl<E: OciEngine> OciWorkerRuntime<E> {
    pub fn launch(
        engine: E,
        launch: OciWorkerLaunch,
        session_id: impl Into<String>,
    ) -> Result<Self, OciRuntimeError> {
        let supervisor = OciSupervisor::new(engine);
        let container = supervisor.launch(&launch)?;
        let session_id = session_id.into();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let control = loop {
            match VerifiedUnixWorkerControl::connect(
                &container.control_socket,
                launch.worker_expectation.clone(),
                session_id.clone(),
                256,
            ) {
                Ok(control) => break Ok(control),
                Err(error @ protrus_runtime_worker::ProtocolError::Transport(_))
                    if std::time::Instant::now() < deadline =>
                {
                    let _ = error;
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
                Err(error) => break Err(error),
            }
        };
        let control = match control {
            Ok(control) => control,
            Err(error) => {
                // A failed private handshake must not leave a route-capable
                // container running without a supervising runtime.
                let _ = supervisor.stop(&container);
                return Err(error.into());
            }
        };
        Ok(Self {
            supervisor,
            container,
            worker: WorkerRuntimeBackend::new(control),
            data_plane: None,
        })
    }

    /// Couples this container's verified loopback listener to the host-owned
    /// immutable proxy registry. Registration happens only after `Activate`;
    /// successful drain/stop removes the exact revision target. This mirrors
    /// Protean's register/repoint-before-drain sequence without exposing the
    /// container port to the public route contract.
    pub fn with_data_plane(
        mut self,
        proxy: Arc<WorkerHttpProxy>,
        max_response_body: usize,
    ) -> Result<Self, OciRuntimeError> {
        let target = match self.container.http_target(max_response_body) {
            Ok(target) => Arc::new(target) as Arc<dyn WorkerHttpTarget>,
            Err(error) => {
                let _ = self.supervisor.stop(&self.container);
                return Err(error.into());
            }
        };
        self.data_plane = Some(OciDataPlane { proxy, target });
        Ok(self)
    }

    pub fn bridge(&self, call: BridgeCall) -> Result<BridgeReply, OciRuntimeError> {
        self.worker
            .bridge(call)
            .map_err(|error| OciRuntimeError::WorkerMessage(error.message))
    }
}

#[cfg(unix)]
impl<E: OciEngine> RuntimeBackend for OciWorkerRuntime<E> {
    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.worker.prepare(record)
    }
    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.worker.verify(record)
    }
    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.worker.activate(record)?;
        if let Some(data_plane) = &self.data_plane {
            data_plane.proxy.register(
                record.module_id.clone(),
                record.revision.clone(),
                data_plane.target.clone(),
            );
        }
        Ok(())
    }
    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let control_result = self.worker.drain_and_stop(record);
        if let Some(data_plane) = &self.data_plane {
            data_plane.proxy.remove(&record.module_id, &record.revision);
        }
        let stop_result = self
            .supervisor
            .stop(&self.container)
            .map_err(|error| RuntimeError {
                phase: "oci_stop",
                message: error.to_string(),
            });
        control_result?;
        stop_result
    }

    fn runtime_id(&self, _record: &ModuleRecord) -> Option<String> {
        Some(format!("container:{}", self.container.runtime_id))
    }

    fn isolation_mode(&self) -> &'static str {
        CONTAINER_MODE
    }
}

#[derive(Debug, thiserror::Error)]
pub enum OciRuntimeError {
    #[error(transparent)]
    Supervisor(#[from] OciSupervisorError),
    #[error("worker control handshake: {0}")]
    Worker(protrus_runtime_worker::ProtocolError),
    #[error("worker bridge: {0}")]
    WorkerMessage(String),
    #[error("OCI data-plane target: {0}")]
    DataPlane(#[from] WorkerHttpError),
}

#[cfg(unix)]
impl From<protrus_runtime_worker::ProtocolError> for OciRuntimeError {
    fn from(error: protrus_runtime_worker::ProtocolError) -> Self {
        Self::Worker(error)
    }
}

impl OciWorkerLaunch {
    pub fn validate(&self) -> Result<(), OciLaunchError> {
        if !self.image_digest.starts_with("sha256:") {
            return Err(OciLaunchError::UnpinnedImage);
        }
        if !self.profile.run_as_non_root {
            return Err(OciLaunchError::RootUser);
        }
        if !self.profile.read_only_rootfs {
            return Err(OciLaunchError::WritableRootfs);
        }
        if !self.profile.drop_all_capabilities {
            return Err(OciLaunchError::CapabilitiesRetained);
        }
        if !self.profile.private_control_network {
            return Err(OciLaunchError::PublicControlNetwork);
        }
        if self.revision != self.worker_expectation.revision {
            return Err(OciLaunchError::RevisionMismatch);
        }
        if !self.control_socket.is_absolute()
            || !self.artifact_directory.is_absolute()
            || self.control_socket == self.artifact_directory
        {
            return Err(OciLaunchError::InvalidHostPaths);
        }
        if self
            .control_secret_file
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
        {
            return Err(OciLaunchError::InvalidHostPaths);
        }
        if self.database_credential_file.as_ref().is_some_and(|path| {
            !path.is_absolute() || self.database_scope.as_deref().is_none_or(str::is_empty)
        }) {
            return Err(OciLaunchError::InvalidHostPaths);
        }
        if self
            .shared_lib_directory
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
        {
            return Err(OciLaunchError::InvalidHostPaths);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    /// Writes an executable fake `docker` at `path`. A separate `cp` process creates the file, so
    /// this test process never holds a write handle on it: on Linux a concurrent test's fork could
    /// inherit that handle and make running the script fail with `Text file busy`.
    #[cfg(unix)]
    fn fake_docker(path: &std::path::Path, script: &str) {
        use std::os::unix::fs::PermissionsExt;
        let source = path.with_extension("src");
        std::fs::write(&source, script).unwrap();
        assert!(std::process::Command::new("cp")
            .arg(&source)
            .arg(path)
            .status()
            .unwrap()
            .success());
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    use super::*;
    use protrus_runtime_worker::{PROTOCOL_VERSION, WorkerHttpTarget};
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::{
            Mutex, OnceLock,
            atomic::{AtomicUsize, Ordering},
        },
    };

    // The macOS sandbox used by the test environment permits one temporary
    // Unix-domain listener at a time. These two protocol tests exercise real
    // sockets, so serialize just that resource instead of making the crate's
    // entire suite single-threaded.
    static UNIX_SOCKET_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

    #[derive(Default)]
    struct RecordingEngine(AtomicUsize);

    impl OciEngine for RecordingEngine {
        fn start(&self, launch: &OciWorkerLaunch) -> Result<OciContainer, OciEngineError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(OciContainer {
                runtime_id: "oci-runtime".into(),
                associated_runtime_ids: vec![],
                control_socket: launch.control_socket.clone(),
                data_plane_address: "127.0.0.1:18080".parse().unwrap(),
            })
        }
        fn stop(&self, _: &OciContainer) -> Result<(), OciEngineError> {
            Ok(())
        }
    }

    struct ExitedEngine;

    impl OciEngine for ExitedEngine {
        fn start(&self, _: &OciWorkerLaunch) -> Result<OciContainer, OciEngineError> {
            unreachable!("crash watcher observes an existing container")
        }

        fn stop(&self, _: &OciContainer) -> Result<(), OciEngineError> {
            Ok(())
        }

        fn is_running(&self, _: &OciContainer) -> Result<bool, OciEngineError> {
            Ok(false)
        }
    }

    fn launch() -> OciWorkerLaunch {
        OciWorkerLaunch {
            module_id: ModuleId::parse("oci-worker").unwrap(),
            revision: Revision(4),
            image_digest: "sha256:image".into(),
            control_socket: "/private/protrus.sock".into(),
            artifact_directory: "/private/artifacts".into(),
            component_digest: "sha256:component".into(),
            control_secret_file: None,
            database_scope: None,
            database_credential_file: None,
            shared_lib_directory: None,
            libraries: Vec::new(),
            profile: OciSecurityProfile {
                run_as_non_root: true,
                read_only_rootfs: true,
                drop_all_capabilities: true,
                writable_tmpfs: vec!["/tmp".into()],
                private_control_network: true,
            },
            worker_expectation: WorkerExpectation {
                protocol_version: PROTOCOL_VERSION,
                artifact_digest: "sha256:artifact".into(),
                required_component_abi_version: 1,
                granted_capabilities: BTreeSet::new(),
                resolved_dependency_generations: vec![],
                revision: Revision(4),
            },
        }
    }

    #[test]
    fn crash_watcher_triggers_signed_reconcile_once_and_ignores_retirement() {
        let calls = Arc::new(AtomicUsize::new(0));
        let callback_calls = calls.clone();
        let watcher = OciCrashWatcher::new(
            ExitedEngine,
            OciContainer {
                runtime_id: "worker".into(),
                associated_runtime_ids: vec!["gateway".into()],
                control_socket: "/private/control.sock".into(),
                data_plane_address: "127.0.0.1:18080".parse().unwrap(),
            },
            move || {
                callback_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        );
        assert_eq!(
            watcher.poll_once().unwrap(),
            CrashWatchOutcome::ReconcileTriggered
        );
        assert_eq!(
            watcher.poll_once().unwrap(),
            CrashWatchOutcome::AlreadyTriggered
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        let suppressed_calls = Arc::new(AtomicUsize::new(0));
        let callback_calls = suppressed_calls.clone();
        let suppressed = OciCrashWatcher::new(ExitedEngine, watcher.container.clone(), move || {
            callback_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });
        assert_eq!(
            suppressed.poll_once_with_auto_restart(false).unwrap(),
            CrashWatchOutcome::RestartSuppressed
        );
        assert_eq!(
            suppressed.poll_once().unwrap(),
            CrashWatchOutcome::AlreadyTriggered
        );
        assert_eq!(suppressed_calls.load(Ordering::Relaxed), 0);

        let retiring = OciCrashWatcher::new(ExitedEngine, watcher.container.clone(), || Ok(()));
        retiring.mark_retiring();
        assert_eq!(retiring.poll_once().unwrap(), CrashWatchOutcome::Retiring);
    }

    #[test]
    fn http_control_signs_the_exact_mutation_body() {
        use protrus_core::ObservedState;
        use std::{
            io::{BufRead, BufReader, Read},
            net::TcpListener,
            thread,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            assert_eq!(line, "POST /__admin/mutation HTTP/1.1\r\n");
            let mut length = 0;
            let mut timestamp = None;
            let mut nonce = None;
            let mut signature = None;
            loop {
                line.clear();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.strip_prefix("Content-Length:") {
                    length = value.trim().parse().unwrap();
                }
                if let Some(value) = line.strip_prefix("X-Protean-Bridge-Ts:") {
                    timestamp = Some(value.trim().to_owned());
                }
                if let Some(value) = line.strip_prefix("X-Protean-Bridge-Nonce:") {
                    nonce = Some(value.trim().to_owned());
                }
                if let Some(value) = line.strip_prefix("X-Protean-Bridge-Sig:") {
                    signature = Some(value.trim().to_owned());
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let timestamp = timestamp.unwrap();
            let nonce = nonce.unwrap();
            assert_eq!(nonce.len(), 22);
            let mut mac = Hmac::<Sha256>::new_from_slice(b"test-secret").unwrap();
            mac.update(format!("{timestamp}\n{nonce}\n").as_bytes());
            mac.update(&body);
            assert_eq!(
                signature.unwrap(),
                STANDARD.encode(mac.finalize().into_bytes())
            );
            assert!(
                String::from_utf8(body)
                    .unwrap()
                    .contains("\"operation_id\":\"op-1\"")
            );
            let mut stream = reader.into_inner();
            let response = serde_json::to_vec(&MutationReply {
                operation_id: "op-1".into(),
                observed_state: protrus_core::ObservedState::Active,
                retryable: false,
                outcome: "ok".into(),
            })
            .unwrap();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                response.len()
            )
            .unwrap();
            stream.write_all(&response).unwrap();
        });
        let client = HttpWorkerControl::new(address, b"test-secret").unwrap();
        let reply = client
            .mutate(MutationCommand {
                operation_id: "op-1".into(),
                module_id: ModuleId::parse("oci-worker").unwrap(),
                revision: Revision(4),
                kind: protrus_runtime_worker::MutationKind::Activate,
            })
            .unwrap();
        assert_eq!(reply.observed_state, ObservedState::Active);
        server.join().unwrap();
    }

    #[test]
    fn http_control_rejects_unbounded_or_ambiguous_response_headers() {
        use std::{
            io::{BufRead, BufReader, Cursor, Write},
            net::TcpListener,
            thread,
        };

        let mut oversized =
            BufReader::new(Cursor::new(vec![b'x'; MAX_CONTROL_HEADER_LINE_BYTES + 1]));
        assert!(read_control_header_line(&mut oversized).is_err());

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            loop {
                line.clear();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
            }
            let mut stream = reader.into_inner();
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\ncontent-length: 2\r\n\r\n{}")
                .unwrap();
        });
        let control = HttpWorkerControl::new(address, b"test-secret").unwrap();
        let result = control.mutate(MutationCommand {
            operation_id: "header-test".into(),
            module_id: ModuleId::parse("oci-worker").unwrap(),
            revision: Revision(4),
            kind: protrus_runtime_worker::MutationKind::Verify,
        });
        assert!(
            matches!(result, Err(ProtocolError::Transport(message)) if message == "duplicate control content-length")
        );
        server.join().unwrap();
    }

    #[test]
    fn hardened_launch_is_accepted() {
        launch().validate().unwrap();
    }

    #[test]
    fn unsafe_profile_is_rejected_before_worker_session() {
        let mut unsafe_launch = launch();
        unsafe_launch.profile.run_as_non_root = false;
        assert_eq!(unsafe_launch.validate(), Err(OciLaunchError::RootUser));
    }

    #[test]
    fn supervisor_validates_before_starting_the_engine() {
        let engine = RecordingEngine::default();
        let supervisor = OciSupervisor::new(&engine);
        let mut unsafe_launch = launch();
        unsafe_launch.profile.private_control_network = false;
        assert!(matches!(
            supervisor.launch(&unsafe_launch),
            Err(OciSupervisorError::Launch(
                OciLaunchError::PublicControlNetwork
            ))
        ));
        assert_eq!(engine.0.load(Ordering::Relaxed), 0);
        let container = supervisor.launch(&launch()).unwrap();
        assert_eq!(container.runtime_id, "oci-runtime");
        assert_eq!(engine.0.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn container_data_plane_target_is_loopback_only() {
        let loopback = OciContainer {
            runtime_id: "oci-runtime".into(),
            associated_runtime_ids: vec![],
            control_socket: "/private/protrus.sock".into(),
            data_plane_address: "127.0.0.1:18080".parse().unwrap(),
        };
        assert!(loopback.http_target(1024).is_ok());
        let public = OciContainer {
            data_plane_address: "192.0.2.10:18080".parse().unwrap(),
            ..loopback
        };
        assert!(matches!(
            public.http_target(1024),
            Err(WorkerHttpError::InvalidRequest)
        ));
    }

    #[test]
    fn docker_cli_launch_keeps_data_plane_loopback_and_applies_hardening() {
        let engine = DockerCliEngine::default();
        let mut configured_launch = launch();
        configured_launch.control_secret_file = Some("/private/protrus-control-secret".into());
        let args = engine.run_args(&configured_launch, "protrus-oci-worker-4", true, None);
        assert!(
            args.windows(2)
                .any(|args| args == ["-p", "127.0.0.1:0:8080"])
        );
        assert!(args.iter().any(|arg| arg == "--read-only"));
        assert!(args.iter().any(|arg| arg == "--rm"));
        assert!(args.iter().any(|arg| arg == "--cap-drop=ALL"));
        assert!(
            args.iter()
                .any(|arg| arg == "--security-opt=no-new-privileges")
        );
        assert!(
            args.windows(2)
                .any(|args| args == ["--user", "65532:65532"])
        );
        assert!(args.windows(2).any(|args| args == ["--pids-limit", "1024"]));
        assert!(args.windows(2).any(|args| args == ["--memory", "512m"]));
        assert!(args.iter().any(|arg| arg.ends_with(":ro")));
        assert!(args.windows(2).any(|args| args
            == [
                "-v",
                "/private/protrus-control-secret:/etc/protrus/control-secret:ro"
            ]));
        assert!(
            !args
                .iter()
                .any(|arg| arg.contains("fixture-control-secret"))
        );
        assert!(
            !args
                .iter()
                .any(|arg| arg.contains("secret=") || arg.contains("password="))
        );
    }

    #[test]
    fn a_spawn_reads_the_limits_current_at_that_spawn() {
        let engine = DockerCliEngine::default();
        engine.spawn.update(|values| {
            values.memory = "1g".into();
            values.pids_limit = 64;
            values.seccomp_profile = Some("/etc/protrus/seccomp.json".into());
        });
        let args = engine.run_args(&launch(), "worker", true, None);
        assert!(args.windows(2).any(|args| args == ["--memory", "1g"]));
        assert!(args.windows(2).any(|args| args == ["--pids-limit", "64"]));
        assert!(args.windows(2).any(|args| args
            == ["--security-opt", "seccomp=/etc/protrus/seccomp.json"]));
    }

    #[test]
    fn a_spawn_joins_the_worker_network_current_at_that_spawn() {
        let engine = DockerCliEngine {
            gateway: Some(DockerGateway {
                image_digest: "sha256:gateway".into(),
                worker_network: "protrus-internal".into(),
                command: vec!["gateway".into()],
            }),
            ..Default::default()
        };
        assert_eq!(engine.worker_network().as_deref(), Some("protrus-internal"));
        engine.spawn.update(|values| values.network = "tenant-internal".into());
        assert_eq!(engine.worker_network().as_deref(), Some("tenant-internal"));
        assert_eq!(DockerCliEngine::default().worker_network(), None);
    }

    #[test]
    fn gateway_profile_keeps_the_worker_unpublished_on_its_internal_network() {
        let engine = DockerCliEngine {
            gateway: Some(DockerGateway {
                image_digest: "sha256:gateway".into(),
                worker_network: "protrus-internal".into(),
                command: vec!["gateway".into()],
            }),
            ..Default::default()
        };
        let args = engine.run_args(&launch(), "worker", false, Some("protrus-internal"));
        assert!(!args.iter().any(|arg| arg == "-p"));
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--network", "protrus-internal"])
        );
    }

    #[test]
    fn gateway_profile_hardens_and_publishes_only_loopback() {
        let engine = DockerCliEngine::default();
        let gateway = DockerGateway {
            image_digest: "sha256:gateway".into(),
            worker_network: "protrus-internal".into(),
            command: vec!["gateway".into()],
        };
        let args = engine.gateway_args(&gateway, "worker", "gateway");
        assert!(
            args.windows(2)
                .any(|pair| pair == ["-p", "127.0.0.1:0:8080"])
        );
        assert!(args.iter().any(|arg| arg == "--read-only"));
        assert!(args.iter().any(|arg| arg == "--cap-drop=ALL"));
        assert!(
            args.iter()
                .any(|arg| arg == "--security-opt=no-new-privileges")
        );
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--user", "65532:65532"])
        );
        assert!(
            args.iter()
                .any(|arg| arg == "WORKER_ORIGIN=http://worker:8080")
        );
    }

    #[cfg(unix)]
    #[test]
    fn docker_cli_removes_a_stale_deterministic_name_before_run() {
        use std::fs;

        let base = std::env::temp_dir().join(format!(
            "protrus-oci-reconcile-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&base).unwrap();
        let log = base.join("docker.log");
        let script = base.join("docker");
        fake_docker(
            &script,
            format!(
                "#!/bin/sh\nprintf '%s ' \"$@\" >> {}\nprintf '\\n' >> {}\nexit 1\n",
                log.display(),
                log.display()
            ).as_ref(),
        );
        let engine = DockerCliEngine {
            binary: script,
            ..Default::default()
        };
        assert!(engine.start(&launch()).is_err());
        let lines = fs::read_to_string(&log).unwrap();
        let expected = "rm -f protrus-oci-worker-4 ";
        assert!(lines.lines().next().is_some_and(|line| line == expected));
        assert!(
            lines
                .lines()
                .nth(1)
                .is_some_and(|line| line.starts_with("run "))
        );
        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn docker_cli_stops_the_primary_and_associated_runtimes_together() {
        use std::fs;

        let base = std::env::temp_dir().join(format!("protrus-oci-stop-{}", std::process::id()));
        fs::create_dir(&base).unwrap();
        let log = base.join("docker.log");
        let script = base.join("docker");
        fake_docker(
            &script,
            format!("#!/bin/sh\nprintf '%s ' \"$@\" > {}\n", log.display()).as_ref(),
        );
        let engine = DockerCliEngine {
            binary: script,
            ..Default::default()
        };
        engine
            .stop(&OciContainer {
                runtime_id: "worker".into(),
                associated_runtime_ids: vec!["gateway".into()],
                control_socket: "/private/control.sock".into(),
                data_plane_address: "127.0.0.1:18080".parse().unwrap(),
            })
            .unwrap();
        assert_eq!(fs::read_to_string(&log).unwrap(), "rm -f worker gateway ");
        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn gateway_pair_is_not_running_when_an_associated_runtime_exits() {
        use std::fs;

        let base = std::env::temp_dir().join(format!("protrus-oci-running-{}", std::process::id()));
        fs::create_dir(&base).unwrap();
        let script = base.join("docker");
        fake_docker(
            &script,
            "#!/bin/sh\nif [ \"$4\" = gateway ]; then echo false; else echo true; fi\n".as_ref(),
        );
        let engine = DockerCliEngine {
            binary: script,
            ..Default::default()
        };
        let pair = OciContainer {
            runtime_id: "worker".into(),
            associated_runtime_ids: vec!["gateway".into()],
            control_socket: "/private/control.sock".into(),
            data_plane_address: "127.0.0.1:18080".parse().unwrap(),
        };
        assert!(!engine.is_running(&pair).unwrap());
        fs::remove_dir_all(base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "requires Docker and PROTRUS_DOCKER_IMAGE (a locally available Node.js digest-pinned image)"]
    fn docker_cli_engine_starts_a_loopback_only_http_worker_fixture() {
        use std::{fs, os::unix::net::UnixListener};

        let image = std::env::var("PROTRUS_DOCKER_IMAGE")
            .expect("set PROTRUS_DOCKER_IMAGE to a local sha256 image reference");
        let nonce = format!(
            "{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .elapsed()
                .unwrap_or_default()
                .as_nanos()
        );
        let base = std::env::temp_dir().join(format!("protrus-oci-fixture-{nonce}"));
        fs::create_dir(&base).unwrap();
        let socket = base.join("control.sock");
        let _listener = UnixListener::bind(&socket).unwrap();
        let artifact_directory = base.join("artifacts");
        fs::create_dir(&artifact_directory).unwrap();
        let mut launch = launch();
        launch.module_id = ModuleId::parse(format!("oci-fixture-{}", std::process::id())).unwrap();
        launch.image_digest = image.clone();
        launch.control_socket = socket;
        launch.artifact_directory = artifact_directory;
        let engine = DockerCliEngine {
            command: vec![
                "node".into(),
                "-e".into(),
                "require('http').createServer((_,r)=>r.end('ok\\n')).listen(8080,'0.0.0.0')".into(),
            ],
            ..Default::default()
        };
        let container = engine.start(&launch).unwrap();
        let target = container.http_target(1024).unwrap();
        let request = protrus_runtime_worker::WorkerHttpRequest {
            method: "GET".into(),
            path: "/".into(),
            query: None,
            headers: BTreeMap::new(),
            body: vec![],
        };
        let mut result = Err(WorkerHttpError::Unavailable);
        for _ in 0..25 {
            result = target.call(request.clone());
            if result.is_ok() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        let stop = engine.stop(&container);
        fs::remove_dir_all(base).unwrap();
        let response = result.expect("loopback worker must serve an HTTP response");
        stop.expect("fixture container must be removed");
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"ok\n");
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "requires Docker build and local fixture image creation"]
    fn docker_fixture_completes_control_handshake_and_lifecycle() {
        use protrus_core::{DesiredState, ObservedState, RuntimeBackend};
        use std::{fs, os::unix::fs::PermissionsExt, process::Command};

        let nonce = format!("{}", std::process::id());
        let tag = format!("protrus-worker-fixture:{nonce}");
        let fixture =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../poc/worker-container-fixture");
        let built = Command::new("docker")
            .args(["build", "-t", &tag])
            .arg(&fixture)
            .status()
            .unwrap();
        assert!(built.success());
        let image = Command::new("docker")
            .args(["image", "inspect", &tag, "--format", "{{.Id}}"])
            .output()
            .unwrap();
        let image = String::from_utf8(image.stdout).unwrap().trim().to_owned();
        let network = format!("protrus-worker-internal-{nonce}");
        assert!(
            Command::new("docker")
                .args(["network", "create", "--internal", &network])
                .status()
                .unwrap()
                .success()
        );
        let base = std::env::temp_dir().join(format!("protrus-oci-control-{nonce}"));
        fs::create_dir(&base).unwrap();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o777)).unwrap();
        let artifacts = base.join("artifacts");
        fs::create_dir(&artifacts).unwrap();
        let secret_file = base.join("control-secret");
        fs::write(&secret_file, "fixture-control-secret\n").unwrap();
        fs::set_permissions(&secret_file, fs::Permissions::from_mode(0o600)).unwrap();
        let database_credential_file = base.join("db-credentials.json");
        fs::write(
            &database_credential_file,
            br#"{"scope":"fixture-scope","url":"postgres://db/postgres","username":"fixture-scope","password":"fixture-db-secret"}"#,
        )
        .unwrap();
        fs::set_permissions(&database_credential_file, fs::Permissions::from_mode(0o444)).unwrap();
        let mut launch = launch();
        launch.module_id = ModuleId::parse(format!("oci-control-{nonce}")).unwrap();
        launch.image_digest = image.clone();
        launch.control_socket = base.join("control.sock");
        launch.artifact_directory = artifacts;
        launch.control_secret_file = Some(secret_file);
        launch.database_scope = Some("fixture-scope".into());
        launch.database_credential_file = Some(database_credential_file);
        let stale_name = format!(
            "protrus-{}-{}",
            launch.module_id.as_str(),
            launch.revision.0
        );
        // Match Protean's ContainerReconcileNameCollisionTest: emulate a
        // detached orphan left by an unclean previous host exit. The launch
        // must replace it before it can start the real worker.
        assert!(
            Command::new("docker")
                .args([
                    "run",
                    "-d",
                    "--name",
                    &stale_name,
                    &launch.image_digest,
                    "node",
                    "-e",
                    "setInterval(() => {}, 60_000)",
                ])
                .status()
                .unwrap()
                .success()
        );
        let record = ModuleRecord {
            module_id: launch.module_id.clone(),
            revision: launch.revision.clone(),
            scope: None,
            artifact_digest: "sha256:artifact".into(),
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Preparing,
        };
        let proxy = Arc::new(WorkerHttpProxy::default());
        let launch_template = launch.clone();
        let runtime = OciHttpWorkerRuntime::launch(
            DockerCliEngine {
                command: vec!["node".into(), "/fixture/worker.js".into()],
                gateway: Some(DockerGateway {
                    image_digest: launch.image_digest.clone(),
                    worker_network: network.clone(),
                    command: vec!["node".into(), "/fixture/gateway.js".into()],
                }),
                ..Default::default()
            },
            launch,
            b"fixture-control-secret",
        )
        .unwrap()
        .with_data_plane(proxy.clone(), 1024)
        .unwrap();
        assert_eq!(runtime.container().associated_runtime_ids.len(), 1);
        let command = Command::new("docker")
            .args(["inspect", "--format", "{{.Path}} {{.Args}}", &stale_name])
            .output()
            .unwrap();
        assert!(command.status.success());
        assert!(
            String::from_utf8(command.stdout)
                .unwrap()
                .contains("/fixture/worker.js")
        );
        runtime.prepare(&record).unwrap();
        runtime.verify(&record).unwrap();
        runtime.activate(&record).unwrap();
        let body = serde_json::to_vec(&MutationCommand {
            operation_id: "stale".into(),
            module_id: record.module_id.clone(),
            revision: record.revision.clone(),
            kind: protrus_runtime_worker::MutationKind::Verify,
        })
        .unwrap();
        let stale = 1_u64;
        let nonce = "replayed-nonce";
        let mut mac = Hmac::<Sha256>::new_from_slice(b"fixture-control-secret").unwrap();
        mac.update(format!("{stale}\n{nonce}\n").as_bytes());
        mac.update(&body);
        let mut stream = TcpStream::connect(runtime.container.data_plane_address).unwrap();
        write!(stream, "POST /__admin/mutation HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nX-Protean-Bridge-Ts: {}\r\nX-Protean-Bridge-Nonce: {}\r\nX-Protean-Bridge-Sig: {}\r\nConnection: close\r\n\r\n", runtime.container.data_plane_address, body.len(), stale, nonce, STANDARD.encode(mac.finalize().into_bytes())).unwrap();
        stream.write_all(&body).unwrap();
        let mut status = String::new();
        BufReader::new(stream).read_line(&mut status).unwrap();
        assert!(status.starts_with("HTTP/1.1 401"));
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let nonce = "one-time-nonce";
        let mut mac = Hmac::<Sha256>::new_from_slice(b"fixture-control-secret").unwrap();
        mac.update(format!("{timestamp}\n{nonce}\n").as_bytes());
        mac.update(&body);
        let signature = STANDARD.encode(mac.finalize().into_bytes());
        for expected in ["HTTP/1.1 200", "HTTP/1.1 401"] {
            let mut stream = TcpStream::connect(runtime.container.data_plane_address).unwrap();
            write!(stream, "POST /__admin/mutation HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nX-Protean-Bridge-Ts: {}\r\nX-Protean-Bridge-Nonce: {}\r\nX-Protean-Bridge-Sig: {}\r\nConnection: close\r\n\r\n", runtime.container.data_plane_address, body.len(), timestamp, nonce, signature).unwrap();
            stream.write_all(&body).unwrap();
            let mut status = String::new();
            BufReader::new(stream).read_line(&mut status).unwrap();
            assert!(status.starts_with(expected), "{status}");
        }
        let inspect = Command::new("docker")
            .args(["inspect", "--format", "{{.Args}} {{.Config.Env}}"])
            .arg(format!(
                "protrus-{}-{}",
                record.module_id.as_str(),
                record.revision.0
            ))
            .output()
            .unwrap();
        assert!(inspect.status.success());
        let inspect = String::from_utf8(inspect.stdout).unwrap();
        assert!(!inspect.contains("fixture-control-secret"));
        assert!(!inspect.contains("fixture-db-secret"));
        let response = proxy
            .forward(
                &record.module_id,
                &record.revision,
                protrus_runtime_worker::WorkerHttpRequest {
                    method: "GET".into(),
                    path: "/fixture-route".into(),
                    query: None,
                    headers: BTreeMap::new(),
                    body: vec![],
                },
            )
            .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"GET:");
        let credential_probe = proxy
            .forward(
                &record.module_id,
                &record.revision,
                protrus_runtime_worker::WorkerHttpRequest {
                    method: "GET".into(),
                    path: "/__fixture/db-credential-probe".into(),
                    query: None,
                    headers: BTreeMap::new(),
                    body: vec![],
                },
            )
            .unwrap();
        assert_eq!(credential_probe.status, 200);
        assert_eq!(
            credential_probe.body,
            br#"{"readable":true,"writable":false,"scope":"fixture-scope"}"#
        );
        let mut stream = TcpStream::connect(runtime.container.data_plane_address).unwrap();
        write!(
            stream,
            "GET /__fixture/headers HTTP/1.1\r\nHost: {}\r\nX-Demo: safe\r\nProxy-Test: blocked\r\nSec-Test: blocked\r\nConnection: close\r\n\r\n",
            runtime.container.data_plane_address
        )
        .unwrap();
        let mut gateway_response = String::new();
        BufReader::new(stream)
            .read_to_string(&mut gateway_response)
            .unwrap();
        assert!(gateway_response.starts_with("HTTP/1.1 200"));
        assert!(gateway_response.ends_with(r#"{"demo":"safe","proxy":null,"sec":null}"#));
        let egress = proxy
            .forward(
                &record.module_id,
                &record.revision,
                protrus_runtime_worker::WorkerHttpRequest {
                    method: "GET".into(),
                    path: "/__fixture/egress-probe".into(),
                    query: None,
                    headers: BTreeMap::new(),
                    body: vec![],
                },
            )
            .unwrap();
        assert_eq!(egress.body, br#"{"connected":false}"#);
        runtime.drain_and_stop(&record).unwrap();
        assert_eq!(
            proxy.forward(
                &record.module_id,
                &record.revision,
                protrus_runtime_worker::WorkerHttpRequest {
                    method: "GET".into(),
                    path: "/fixture-route".into(),
                    query: None,
                    headers: BTreeMap::new(),
                    body: vec![],
                }
            ),
            Err(WorkerHttpError::Unavailable)
        );
        let mut failed = launch_template.clone();
        failed.module_id = ModuleId::parse(format!("oci-gateway-fail-{nonce}")).unwrap();
        failed.image_digest = image.clone();
        failed.control_socket = base.join("failed-control.sock");
        failed.artifact_directory = base.join("artifacts");
        failed.control_secret_file = Some(base.join("control-secret"));
        let failed_name = format!(
            "protrus-{}-{}",
            failed.module_id.as_str(),
            failed.revision.0
        );
        let failed_engine = DockerCliEngine {
            command: vec!["node".into(), "/fixture/worker.js".into()],
            gateway: Some(DockerGateway {
                image_digest: "sha256:missing-gateway".into(),
                worker_network: network.clone(),
                command: vec!["node".into(), "/fixture/gateway.js".into()],
            }),
            ..Default::default()
        };
        assert!(failed_engine.start(&failed).is_err());
        assert!(
            !Command::new("docker")
                .args(["inspect", &failed_name])
                .status()
                .unwrap()
                .success()
        );
        // A gateway exit is a pair crash even if the worker process itself
        // remains healthy. Detection must leave replacement to the signed
        // deployment reconcile owner; this engine only reports the fence.
        let mut crashed = launch_template;
        crashed.module_id = ModuleId::parse(format!("oci-gateway-crash-{nonce}")).unwrap();
        crashed.image_digest = image.clone();
        crashed.control_socket = base.join("crashed-control.sock");
        crashed.artifact_directory = base.join("artifacts");
        crashed.control_secret_file = Some(base.join("control-secret"));
        let crash_engine = DockerCliEngine {
            command: vec!["node".into(), "/fixture/worker.js".into()],
            gateway: Some(DockerGateway {
                image_digest: image,
                worker_network: network.clone(),
                command: vec!["node".into(), "/fixture/gateway.js".into()],
            }),
            ..Default::default()
        };
        let crashed_pair = crash_engine.start(&crashed).unwrap();
        assert!(crash_engine.is_running(&crashed_pair).unwrap());
        let reconcile_calls = Arc::new(AtomicUsize::new(0));
        let callback_calls = reconcile_calls.clone();
        let watcher = OciCrashWatcher::new(crash_engine.clone(), crashed_pair.clone(), move || {
            callback_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });
        assert!(
            Command::new("docker")
                .args(["kill", &crashed_pair.associated_runtime_ids[0]])
                .status()
                .unwrap()
                .success()
        );
        assert!(!crash_engine.is_running(&crashed_pair).unwrap());
        assert_eq!(
            watcher.poll_once().unwrap(),
            CrashWatchOutcome::ReconcileTriggered
        );
        assert_eq!(
            watcher.poll_once().unwrap(),
            CrashWatchOutcome::AlreadyTriggered
        );
        assert_eq!(reconcile_calls.load(Ordering::Relaxed), 1);
        crash_engine.stop(&crashed_pair).unwrap();
        assert!(
            !Command::new("docker")
                .args(["inspect", &crashed_pair.runtime_id])
                .status()
                .unwrap()
                .success()
        );
        // The primary worker has the same pair semantics: its exit leaves a
        // still-running gateway unusable, so it must request reconciliation
        // and pair cleanup must remove that gateway as well.
        let mut worker_crashed = crashed.clone();
        worker_crashed.module_id = ModuleId::parse(format!("oci-worker-crash-{nonce}")).unwrap();
        worker_crashed.control_socket = base.join("worker-crashed-control.sock");
        let worker_crashed_pair = crash_engine.start(&worker_crashed).unwrap();
        let worker_reconcile_calls = Arc::new(AtomicUsize::new(0));
        let callback_calls = worker_reconcile_calls.clone();
        let worker_watcher = OciCrashWatcher::new(
            crash_engine.clone(),
            worker_crashed_pair.clone(),
            move || {
                callback_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        );
        assert!(
            Command::new("docker")
                .args(["kill", &worker_crashed_pair.runtime_id])
                .status()
                .unwrap()
                .success()
        );
        assert!(!crash_engine.is_running(&worker_crashed_pair).unwrap());
        assert_eq!(
            worker_watcher.poll_once().unwrap(),
            CrashWatchOutcome::ReconcileTriggered
        );
        assert_eq!(worker_reconcile_calls.load(Ordering::Relaxed), 1);
        crash_engine.stop(&worker_crashed_pair).unwrap();
        assert!(
            !Command::new("docker")
                .args(["inspect", &worker_crashed_pair.associated_runtime_ids[0]])
                .status()
                .unwrap()
                .success()
        );
        fs::remove_dir_all(base).unwrap();
        let _ = Command::new("docker")
            .args(["image", "rm", "-f", &tag])
            .status();
        let _ = Command::new("docker")
            .args(["network", "rm", &network])
            .status();
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "requires Docker P5 gateway/internal-network topology"]
    fn docker_internal_worker_blocks_egress_through_a_loopback_gateway() {
        use std::{fs, os::unix::fs::PermissionsExt, process::Command};

        let nonce = format!("{}", std::process::id());
        let tag = format!("protrus-worker-p5:{nonce}");
        let network = format!("protrus-worker-internal-{nonce}");
        let worker = format!("protrus-p5-worker-{nonce}");
        let gateway = format!("protrus-p5-gateway-{nonce}");
        let fixture =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../poc/worker-container-fixture");
        assert!(
            Command::new("docker")
                .args(["build", "-t", &tag])
                .arg(&fixture)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("docker")
                .args(["network", "create", "--internal", &network])
                .status()
                .unwrap()
                .success()
        );
        let image = String::from_utf8(
            Command::new("docker")
                .args(["image", "inspect", &tag, "--format", "{{.Id}}"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_owned();
        let base = std::env::temp_dir().join(format!("protrus-p5-{nonce}"));
        fs::create_dir(&base).unwrap();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o777)).unwrap();
        let artifacts = base.join("artifacts");
        fs::create_dir(&artifacts).unwrap();
        let secret = base.join("control-secret");
        fs::write(&secret, "fixture-control-secret\n").unwrap();
        fs::set_permissions(&secret, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(
            Command::new("docker")
                .args([
                    "run",
                    "-d",
                    "--rm",
                    "--name",
                    &worker,
                    "--network",
                    &network,
                    "--read-only",
                    "--cap-drop=ALL",
                    "--security-opt=no-new-privileges",
                    "--user",
                    "65532:65532",
                    "--tmpfs",
                    "/tmp:rw,nosuid,nodev,noexec,size=64m",
                    "-v",
                    &format!("{}:{}", base.display(), base.display()),
                    "-v",
                    &format!("{}:{}:ro", artifacts.display(), artifacts.display()),
                    "-v",
                    &format!("{}:/etc/protrus/control-secret:ro", secret.display()),
                    "-e",
                    &format!(
                        "PROTRUS_WORKER_CONTROL_SOCKET={}",
                        base.join("control.sock").display()
                    ),
                    "-e",
                    "PROTRUS_WORKER_ARTIFACT_DIGEST=sha256:artifact",
                    "-e",
                    "PROTRUS_WORKER_REVISION=4",
                    &image,
                    "node",
                    "/fixture/worker.js",
                ])
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("docker")
                .args([
                    "run",
                    "-d",
                    "--rm",
                    "--name",
                    &gateway,
                    "-p",
                    "127.0.0.1:0:8080",
                    "-e",
                    &format!("WORKER_ORIGIN=http://{worker}:8080"),
                    &image,
                    "node",
                    "/fixture/gateway.js",
                ])
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("docker")
                .args(["network", "connect", &network, &gateway])
                .status()
                .unwrap()
                .success()
        );
        let worker_inspect = Command::new("docker")
            .args([
                "inspect",
                "--format",
                "{{json .NetworkSettings.Ports}} {{range $k, $_ := .NetworkSettings.Networks}}{{$k}} {{end}} {{.Config.Env}} {{.Args}}",
                &worker,
            ])
            .output()
            .unwrap();
        assert!(worker_inspect.status.success());
        let worker_inspect = String::from_utf8(worker_inspect.stdout).unwrap();
        assert!(worker_inspect.starts_with("{} "));
        assert!(worker_inspect.contains(&format!(" {network} ")));
        assert!(!worker_inspect.contains(" bridge "));
        assert!(!worker_inspect.contains("fixture-control-secret"));
        let gateway_networks = Command::new("docker")
            .args([
                "inspect",
                "--format",
                "{{range $k, $_ := .NetworkSettings.Networks}}{{$k}} {{end}}",
                &gateway,
            ])
            .output()
            .unwrap();
        let gateway_networks = String::from_utf8(gateway_networks.stdout).unwrap();
        assert!(gateway_networks.contains(&network));
        assert!(gateway_networks.contains("bridge"));
        let port = Command::new("docker")
            .args(["port", &gateway, "8080/tcp"])
            .output()
            .unwrap();
        let address = parse_loopback_port(&String::from_utf8(port.stdout).unwrap()).unwrap();
        let target = LoopbackHttpWorkerTarget::new(address, 1024).unwrap();
        let request = protrus_runtime_worker::WorkerHttpRequest {
            method: "GET".into(),
            path: "/__fixture/egress-probe".into(),
            query: None,
            headers: BTreeMap::new(),
            body: vec![],
        };
        let mut result = Err(WorkerHttpError::Unavailable);
        for _ in 0..25 {
            result = target.call(request.clone());
            if result.is_ok() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        let _ = Command::new("docker")
            .args(["rm", "-f", &gateway, &worker])
            .status();
        let _ = Command::new("docker")
            .args(["network", "rm", &network])
            .status();
        let _ = Command::new("docker")
            .args(["image", "rm", "-f", &tag])
            .status();
        fs::remove_dir_all(base).unwrap();
        let response = result.expect("gateway must reach the internal worker");
        assert_eq!(response.status, 200);
        assert_eq!(response.body, br#"{"connected":false}"#);
    }

    #[cfg(unix)]
    #[test]
    fn failed_control_handshake_stops_the_unmanaged_container() {
        use protrus_runtime_worker::{Hello, transport};
        use std::{os::unix::net::UnixListener, sync::Arc, thread};

        struct CleanupEngine {
            socket: PathBuf,
            stops: Arc<AtomicUsize>,
        }
        impl OciEngine for CleanupEngine {
            fn start(&self, _: &OciWorkerLaunch) -> Result<OciContainer, OciEngineError> {
                Ok(OciContainer {
                    runtime_id: "oci-runtime".into(),
                    associated_runtime_ids: vec![],
                    control_socket: self.socket.clone(),
                    data_plane_address: "127.0.0.1:18080".parse().unwrap(),
                })
            }
            fn stop(&self, _: &OciContainer) -> Result<(), OciEngineError> {
                self.stops.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }

        let _socket_guard = UNIX_SOCKET_TEST_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap();
        let socket = std::env::temp_dir().join(format!(
            "protrus-oci-failed-handshake-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            transport::write_frame(
                &mut stream,
                &Hello {
                    protocol_version: PROTOCOL_VERSION,
                    worker_build_digest: "sha256:worker".into(),
                    runtime_id: "oci-runtime".into(),
                    supported_component_abi_versions: BTreeSet::from([1]),
                    supported_capabilities: BTreeSet::new(),
                    artifact_digest: "sha256:wrong".into(),
                    resolved_dependency_generations: vec![],
                    nonce: vec![1],
                },
            )
            .unwrap();
        });
        let stops = Arc::new(AtomicUsize::new(0));
        let mut launch = launch();
        launch.control_socket = socket.clone();
        let result = OciWorkerRuntime::launch(
            CleanupEngine {
                socket: socket.clone(),
                stops: stops.clone(),
            },
            launch,
            "session-1",
        );
        assert!(matches!(result, Err(OciRuntimeError::Worker(_))));
        assert_eq!(stops.load(Ordering::Relaxed), 1);
        server.join().unwrap();
        std::fs::remove_file(socket).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn oci_runtime_delegates_lifecycle_to_the_verified_worker_socket() {
        use protrus_core::{DesiredState, ObservedBinding, ObservedState};
        use protrus_runtime_worker::{
            Hello, MutationKind, MutationReply, WorkerAgent, WorkerIdentity,
        };
        use std::{os::unix::net::UnixListener, thread};

        struct SocketEngine(PathBuf);
        impl OciEngine for SocketEngine {
            fn start(&self, _: &OciWorkerLaunch) -> Result<OciContainer, OciEngineError> {
                Ok(OciContainer {
                    runtime_id: "oci-runtime".into(),
                    associated_runtime_ids: vec![],
                    control_socket: self.0.clone(),
                    // A port just released, so no other local server answers the forward.
                    data_plane_address: std::net::TcpListener::bind("127.0.0.1:0")
                        .unwrap()
                        .local_addr()
                        .unwrap(),
                })
            }
            fn stop(&self, _: &OciContainer) -> Result<(), OciEngineError> {
                Ok(())
            }
        }

        let _socket_guard = UNIX_SOCKET_TEST_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap();
        let socket =
            std::env::temp_dir().join(format!("protrus-oci-runtime-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            WorkerAgent::new(WorkerIdentity {
                hello: Hello {
                    protocol_version: PROTOCOL_VERSION,
                    worker_build_digest: "sha256:worker".into(),
                    runtime_id: "oci-runtime".into(),
                    supported_component_abi_versions: BTreeSet::from([1]),
                    supported_capabilities: BTreeSet::new(),
                    artifact_digest: "sha256:artifact".into(),
                    resolved_dependency_generations: vec![],
                    nonce: vec![1],
                },
                observed_binding: ObservedBinding {
                    artifact_digest: "sha256:artifact".into(),
                    dependency_generations: vec![],
                },
                listening_endpoint: "127.0.0.1:8080".into(),
            })
            .serve(&mut stream, |command| MutationReply {
                operation_id: command.operation_id,
                observed_state: match command.kind {
                    MutationKind::Prepare | MutationKind::Verify => ObservedState::Preparing,
                    MutationKind::Activate => ObservedState::Active,
                    MutationKind::Drain => ObservedState::Draining,
                    MutationKind::Stop => ObservedState::Absent,
                },
                retryable: false,
                outcome: "ok".into(),
            })
            .unwrap();
        });
        let mut launch = launch();
        launch.control_socket = socket.clone();
        let data_plane = Arc::new(WorkerHttpProxy::default());
        let runtime = OciWorkerRuntime::launch(SocketEngine(socket.clone()), launch, "session-1")
            .unwrap()
            .with_data_plane(data_plane.clone(), 1024)
            .unwrap();
        let record = ModuleRecord {
            module_id: ModuleId::parse("oci-worker").unwrap(),
            revision: Revision(4),
            scope: None,
            artifact_digest: "sha256:artifact".into(),
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Absent,
        };
        runtime.prepare(&record).unwrap();
        runtime.verify(&record).unwrap();
        runtime.activate(&record).unwrap();
        assert!(matches!(
            data_plane.forward(
                &record.module_id,
                &record.revision,
                protrus_runtime_worker::WorkerHttpRequest {
                    method: "GET".into(),
                    path: "/oci".into(),
                    query: None,
                    headers: BTreeMap::new(),
                    body: vec![],
                },
            ),
            Err(WorkerHttpError::Target(_))
        ));
        runtime.drain_and_stop(&record).unwrap();
        assert_eq!(
            data_plane.forward(
                &record.module_id,
                &record.revision,
                protrus_runtime_worker::WorkerHttpRequest {
                    method: "GET".into(),
                    path: "/oci".into(),
                    query: None,
                    headers: BTreeMap::new(),
                    body: vec![],
                },
            ),
            Err(WorkerHttpError::Unavailable)
        );
        drop(runtime);
        server.join().unwrap();
        std::fs::remove_file(socket).unwrap();
    }

    #[test]
    fn launch_rejects_ambiguous_or_relative_host_paths() {
        let mut invalid = launch();
        invalid.control_socket = "relative.sock".into();
        assert_eq!(invalid.validate(), Err(OciLaunchError::InvalidHostPaths));
        let mut shared_path = launch();
        shared_path.artifact_directory = shared_path.control_socket.clone();
        assert_eq!(
            shared_path.validate(),
            Err(OciLaunchError::InvalidHostPaths)
        );
        let mut relative_libs = launch();
        relative_libs.shared_lib_directory = Some("libs".into());
        assert_eq!(
            relative_libs.validate(),
            Err(OciLaunchError::InvalidHostPaths)
        );
    }

    #[test]
    fn libraries_are_mounted_read_only_and_named_to_the_worker() {
        let engine = DockerCliEngine::default();
        let args = engine.run_args(&launch(), "protrus-oci-worker-6", true, None);
        assert!(!args.iter().any(|arg| arg.contains(protrus_runtime_worker::WORKER_LIBRARIES_ENV)));
        let mut with_libraries = launch();
        with_libraries.libraries = vec![protrus_runtime_worker::WorkerLibrary {
            name: "pricing-lib".into(),
            directory: "/private/artifacts/sha256-ab".into(),
            component_digest: "sha256:cd".into(),
        }];
        let args = engine.run_args(&with_libraries, "protrus-oci-worker-6", true, None);
        assert!(args.windows(2).any(|args| args
            == ["-v", "/private/artifacts/sha256-ab:/private/artifacts/sha256-ab:ro"]));
        let named = args
            .iter()
            .find_map(|arg| arg.strip_prefix("PROTRUS_WORKER_LIBRARIES="))
            .expect("libraries are named to the worker");
        let named: Vec<protrus_runtime_worker::WorkerLibrary> = serde_json::from_str(named).unwrap();
        assert_eq!(named, with_libraries.libraries);
    }

    #[test]
    fn shared_libs_are_mounted_read_only_and_named_to_the_worker() {
        let engine = DockerCliEngine::default();
        let args = engine.run_args(&launch(), "protrus-oci-worker-5", true, None);
        assert!(!args.iter().any(|arg| arg.contains("PROTRUS_WORKER_SHARED_LIB_DIRECTORY")));
        let mut with_libs = launch();
        with_libs.shared_lib_directory = Some("/private/shared-libs/blobs".into());
        let args = engine.run_args(&with_libs, "protrus-oci-worker-5", true, None);
        assert!(args.windows(2).any(|args| args
            == ["-v", "/private/shared-libs/blobs:/private/shared-libs/blobs:ro"]));
        assert!(args.windows(2).any(|args| args
            == ["-e", "PROTRUS_WORKER_SHARED_LIB_DIRECTORY=/private/shared-libs/blobs"]));
    }
}
