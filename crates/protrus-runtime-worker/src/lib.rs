//! Private `protrus-worker/v1` control-protocol model.
//!
//! This crate deliberately contains no public route listener. A host-owned
//! proxy dispatches bounded HTTP values to registered worker targets, while a
//! process supervisor transports control messages over a local authenticated
//! channel; the same protocol is reused by a future OCI adapter.
use arc_swap::ArcSwap;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use protrus_core::{
    GenerationId, ModuleId, ModuleRecord, ObservedBinding, ObservedState, Revision, RuntimeBackend,
    RuntimeInfo, RuntimeState,
    RuntimeError,
};
use protrus_observe::{GuestFrame, GuestTrap, TrapStore};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::{BufRead, BufReader, Read, Write},
    net::{IpAddr, SocketAddr, TcpStream},
    path::PathBuf,
    process::{Child, Command, ExitStatus},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

pub mod transport {
    //! Length-prefixed JSON frames for the private worker control channel.
    use serde::{Serialize, de::DeserializeOwned};
    use std::io::{self, Read, Write};

    pub const MAX_FRAME_BYTES: usize = 1024 * 1024;

    pub fn write_frame<W: Write, T: Serialize>(
        writer: &mut W,
        message: &T,
    ) -> Result<(), TransportError> {
        let bytes = serde_json::to_vec(message)?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(TransportError::FrameTooLarge(bytes.len()));
        }
        writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
        writer.write_all(&bytes)?;
        writer.flush()?;
        Ok(())
    }

    pub fn read_frame<R: Read, T: DeserializeOwned>(reader: &mut R) -> Result<T, TransportError> {
        let mut length = [0; 4];
        reader.read_exact(&mut length)?;
        let length = u32::from_be_bytes(length) as usize;
        if length > MAX_FRAME_BYTES {
            return Err(TransportError::FrameTooLarge(length));
        }
        let mut bytes = vec![0; length];
        reader.read_exact(&mut bytes)?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    #[derive(Debug, thiserror::Error)]
    pub enum TransportError {
        #[error("control frame exceeds {MAX_FRAME_BYTES} bytes: {0}")]
        FrameTooLarge(usize),
        #[error("control transport I/O: {0}")]
        Io(#[from] io::Error),
        #[error("control frame JSON: {0}")]
        Json(#[from] serde_json::Error),
    }
}

pub const PROTOCOL_VERSION: u16 = 2;
pub const MAX_BRIDGE_INPUT_BYTES: usize = 64 * 1024;
pub const MAX_BRIDGE_OUTPUT_BYTES: usize = 64 * 1024;
pub const MAX_PROXY_BODY_BYTES: usize = 1024 * 1024;

/// Bounded host-to-worker data-plane request. This is deliberately separate
/// from the authenticated lifecycle socket: a public client never speaks a
/// control frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerHttpRequest {
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    pub headers: BTreeMap<String, Vec<String>>,
    pub body: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerHttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, Vec<String>>,
    pub body: Vec<u8>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkerHttpError {
    #[error("invalid worker HTTP request")]
    InvalidRequest,
    #[error("worker HTTP body exceeds {MAX_PROXY_BODY_BYTES} bytes")]
    BodyTooLarge,
    #[error("worker target unavailable")]
    Unavailable,
    #[error("worker target failed: {0}")]
    Target(String),
}

pub trait WorkerHttpTarget: Send + Sync {
    fn call(&self, request: WorkerHttpRequest) -> Result<WorkerHttpResponse, WorkerHttpError>;

    /// [`call`](Self::call) waiting `read_timeout` for the reply; `None` waits as long as the
    /// worker takes (a request a debug session holds at a breakpoint).
    fn call_with_read_timeout(
        &self,
        request: WorkerHttpRequest,
        read_timeout: Option<std::time::Duration>,
    ) -> Result<WorkerHttpResponse, WorkerHttpError> {
        let _ = read_timeout;
        self.call(request)
    }

    /// Sends a debug command to the worker's `/__admin/debug` (design 17 §5.4) and returns its
    /// JSON reply. A target without a control secret has no debug channel.
    fn debug(
        &self,
        command: &serde_json::Value,
        read_timeout: std::time::Duration,
    ) -> Result<serde_json::Value, WorkerHttpError> {
        let _ = (command, read_timeout);
        Err(WorkerHttpError::Unavailable)
    }
}

/// The worker's debug endpoint, signed like `/__admin/mutation` (design 17 §5.4).
pub const WORKER_DEBUG_PATH: &str = "/__admin/debug";

/// The largest debug reply the host reads: a stop's frames and locals.
pub const MAX_DEBUG_REPLY_BYTES: usize = 1024 * 1024;

/// The `X-Protean-Bridge-Sig` of an admin request: HMAC-SHA256 over `"<ts>\n<nonce>\n"` and the
/// body, standard base64, as Protean signs its bridge calls.
pub fn admin_signature(secret: &[u8], timestamp: u64, nonce: &str, body: &[u8]) -> String {
    use hmac::{Mac, digest::KeyInit};
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret)
        .expect("HMAC accepts arbitrary key sizes");
    mac.update(format!("{timestamp}\n{nonce}\n").as_bytes());
    mac.update(body);
    base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
}

/// A fresh random secret for a worker's admin channel.
pub fn new_control_secret() -> Result<Vec<u8>, String> {
    let mut secret = vec![0_u8; 32];
    getrandom::fill(&mut secret).map_err(|error| error.to_string())?;
    Ok(secret)
}

/// How long the proxy waits for a worker's reply, as the worker's own request deadline.
pub const WORKER_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// A worker-local HTTP/1.1 target. Construction rejects non-loopback peers so
/// a deployment artifact cannot turn the host proxy into an arbitrary egress
/// client. It deliberately accepts only bounded, content-length responses;
/// streaming/chunked transport remains a P7 capability.
#[derive(Clone, Debug)]
pub struct LoopbackHttpWorkerTarget {
    address: SocketAddr,
    max_response_body: usize,
    control_secret: Option<Arc<[u8]>>,
}

impl LoopbackHttpWorkerTarget {
    pub fn new(address: SocketAddr, max_response_body: usize) -> Result<Self, WorkerHttpError> {
        if !is_loopback(address.ip()) || max_response_body == 0 {
            return Err(WorkerHttpError::InvalidRequest);
        }
        Ok(Self {
            address,
            max_response_body,
            control_secret: None,
        })
    }

    /// Signs debug commands with the worker's control secret, which opens its debug channel.
    pub fn with_control_secret(mut self, secret: impl AsRef<[u8]>) -> Self {
        self.control_secret = Some(secret.as_ref().into());
        self
    }
}

impl WorkerHttpTarget for LoopbackHttpWorkerTarget {
    fn call(&self, request: WorkerHttpRequest) -> Result<WorkerHttpResponse, WorkerHttpError> {
        self.call_with_read_timeout(request, Some(WORKER_READ_TIMEOUT))
    }

    fn call_with_read_timeout(
        &self,
        mut request: WorkerHttpRequest,
        read_timeout: Option<std::time::Duration>,
    ) -> Result<WorkerHttpResponse, WorkerHttpError> {
        validate_and_sanitize_request(&mut request)?;
        let mut stream =
            TcpStream::connect_timeout(&self.address, std::time::Duration::from_secs(5))
                .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        stream
            .set_read_timeout(read_timeout)
            .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        stream
            .set_write_timeout(Some(std::time::Duration::from_secs(30)))
            .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        let query = request.query.as_deref().unwrap_or("");
        let target = if query.is_empty() {
            request.path.clone()
        } else {
            format!("{}?{query}", request.path)
        };
        write!(stream, "{} {target} HTTP/1.1\r\n", request.method)
            .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        write!(stream, "Host: {}\r\n", self.address)
            .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        for (name, values) in &request.headers {
            for value in values {
                write!(stream, "{name}: {value}\r\n")
                    .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
            }
        }
        write!(
            stream,
            "Content-Length: {}\r\nConnection: close\r\n\r\n",
            request.body.len()
        )
        .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        stream
            .write_all(&request.body)
            .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        stream
            .flush()
            .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        let mut response = read_http_response(stream, self.max_response_body)?;
        validate_and_sanitize_response(&mut response, self.max_response_body)?;
        Ok(response)
    }

    fn debug(
        &self,
        command: &serde_json::Value,
        read_timeout: std::time::Duration,
    ) -> Result<serde_json::Value, WorkerHttpError> {
        let secret = self
            .control_secret
            .as_ref()
            .ok_or(WorkerHttpError::Unavailable)?;
        let body = serde_json::to_vec(command).map_err(|_| WorkerHttpError::InvalidRequest)?;
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| WorkerHttpError::Target(error.to_string()))?
            .as_millis() as u64;
        let mut nonce = [0_u8; 16];
        getrandom::fill(&mut nonce).map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        let nonce = URL_SAFE_NO_PAD.encode(nonce);
        let target = |error: std::io::Error| WorkerHttpError::Target(error.to_string());
        let mut stream =
            TcpStream::connect_timeout(&self.address, std::time::Duration::from_secs(5))
                .map_err(target)?;
        stream.set_read_timeout(Some(read_timeout)).map_err(target)?;
        stream
            .set_write_timeout(Some(std::time::Duration::from_secs(5)))
            .map_err(target)?;
        write!(
            stream,
            "POST {WORKER_DEBUG_PATH} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nX-Protean-Bridge-Ts: {timestamp}\r\n\
             X-Protean-Bridge-Nonce: {nonce}\r\nX-Protean-Bridge-Sig: {}\r\n\
             Connection: close\r\n\r\n",
            self.address,
            body.len(),
            admin_signature(secret, timestamp, &nonce, &body),
        )
        .map_err(target)?;
        stream.write_all(&body).map_err(target)?;
        stream.flush().map_err(target)?;
        let response = read_http_response(stream, MAX_DEBUG_REPLY_BYTES)?;
        if response.status != 200 {
            return Err(WorkerHttpError::Target(format!(
                "worker debug channel answered {}",
                response.status
            )));
        }
        serde_json::from_slice(&response.body)
            .map_err(|error| WorkerHttpError::Target(error.to_string()))
    }
}

fn is_loopback(ip: IpAddr) -> bool {
    ip.is_loopback()
}

fn read_http_response(
    stream: TcpStream,
    max_response_body: usize,
) -> Result<WorkerHttpResponse, WorkerHttpError> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
    let status = line
        .split_whitespace()
        .nth(1)
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or_else(|| WorkerHttpError::Target("invalid HTTP status line".into()))?;
    if !(100..=599).contains(&status) {
        return Err(WorkerHttpError::Target("invalid HTTP status".into()));
    }
    let mut headers = BTreeMap::<String, Vec<String>>::new();
    let mut content_length = None;
    loop {
        line.clear();
        reader
            .read_line(&mut line)
            .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
        if line == "\r\n" || line == "\n" {
            break;
        }
        let (name, value) = line
            .trim_end_matches(['\r', '\n'])
            .split_once(':')
            .ok_or_else(|| WorkerHttpError::Target("invalid HTTP header".into()))?;
        let value = value.trim().to_owned();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = Some(
                value
                    .parse::<usize>()
                    .map_err(|_| WorkerHttpError::Target("invalid content length".into()))?,
            );
        }
        if name.eq_ignore_ascii_case("transfer-encoding") {
            return Err(WorkerHttpError::Target(
                "chunked worker response is not supported before P7".into(),
            ));
        }
        headers
            .entry(name.to_ascii_lowercase())
            .or_default()
            .push(value);
    }
    let length = content_length.ok_or_else(|| {
        WorkerHttpError::Target("worker response requires content-length before P7".into())
    })?;
    if length > max_response_body {
        return Err(WorkerHttpError::BodyTooLarge);
    }
    let mut body = vec![0; length];
    reader
        .read_exact(&mut body)
        .map_err(|error| WorkerHttpError::Target(error.to_string()))?;
    Ok(WorkerHttpResponse {
        status,
        headers,
        body,
    })
}

/// Immutable target snapshots make a replacement visible in one step: an old
/// in-flight call retains its target while new calls resolve the new revision.
pub struct WorkerHttpProxy {
    targets: ArcSwap<BTreeMap<(ModuleId, Revision), Arc<dyn WorkerHttpTarget>>>,
    traps: OnceLock<Arc<TrapStore>>,
    /// Protean's `module.request-timeout-ms` on the main leg (`ModuleTimeoutFilter` around the
    /// reverse proxy); zero is off. Read on every request (LIVE).
    request_timeout_millis: AtomicU64,
    /// Modules under a debug session: Protean's `DebugRouteRegistry`.
    debugging: ArcSwap<BTreeSet<ModuleId>>,
}

impl Default for WorkerHttpProxy {
    fn default() -> Self {
        Self {
            targets: ArcSwap::from_pointee(BTreeMap::new()),
            traps: OnceLock::new(),
            request_timeout_millis: AtomicU64::new(0),
            debugging: ArcSwap::from_pointee(BTreeSet::new()),
        }
    }
}

/// Private response header that carries a guest trap from the worker binary to the host proxy
/// (design 17 §5.1): URL-safe base64 of JSON `{trap, frames}`. The worker drops a guest-set
/// header of this name and the proxy always removes it, so it never reaches a client.
pub const GUEST_TRAP_HEADER: &str = "x-protrus-guest-trap";

/// Bound of the encoded header. Outer frames are dropped to fit, so a gateway's header limit
/// (Node's default is 16 KiB) never turns a trap into a failed response.
pub const MAX_GUEST_TRAP_HEADER_BYTES: usize = 4096;

#[derive(Serialize, Deserialize)]
struct GuestTrapReport {
    trap: String,
    frames: Vec<GuestFrame>,
}

/// The [`GUEST_TRAP_HEADER`] value for a trap, innermost frames kept.
pub fn encode_guest_trap(trap: &str, frames: &[GuestFrame]) -> String {
    let mut report = GuestTrapReport {
        trap: trap.chars().take(256).collect(),
        frames: frames.to_vec(),
    };
    loop {
        let json = serde_json::to_vec(&report).expect("a trap report serializes");
        let encoded = URL_SAFE_NO_PAD.encode(json);
        if encoded.len() <= MAX_GUEST_TRAP_HEADER_BYTES || report.frames.is_empty() {
            return encoded;
        }
        report.frames.pop();
    }
}

/// The trap and frames of a [`GUEST_TRAP_HEADER`] value; `None` when it is malformed.
pub fn decode_guest_trap(value: &str) -> Option<(String, Vec<GuestFrame>)> {
    let json = URL_SAFE_NO_PAD.decode(value).ok()?;
    let report: GuestTrapReport = serde_json::from_slice(&json).ok()?;
    Some((report.trap, report.frames))
}

impl WorkerHttpProxy {
    pub fn register(
        &self,
        module_id: ModuleId,
        revision: Revision,
        target: Arc<dyn WorkerHttpTarget>,
    ) {
        let current = self.targets.load_full();
        let mut next = current.as_ref().clone();
        next.insert((module_id, revision), target);
        self.targets.store(Arc::new(next));
    }

    pub fn remove(&self, module_id: &ModuleId, revision: &Revision) {
        let current = self.targets.load_full();
        let mut next = current.as_ref().clone();
        next.remove(&(module_id.clone(), revision.clone()));
        self.targets.store(Arc::new(next));
    }

    /// Records the guest traps workers report into `traps`, so the host's debug surface reads
    /// them as it reads in-process traps (design 17 §5.1). Set once, before serving.
    pub fn record_traps_into(&self, traps: Arc<TrapStore>) {
        let _ = self.traps.set(traps);
    }

    pub fn request_timeout_millis(&self) -> u64 {
        self.request_timeout_millis.load(Ordering::Acquire)
    }

    pub fn set_request_timeout_millis(&self, millis: u64) {
        self.request_timeout_millis.store(millis, Ordering::Release);
    }

    /// Marks `module_id` as under a debug session (Protean `DebugRouteRegistry.add`/`remove`):
    /// its requests skip the watchdog and wait for the worker however long a breakpoint holds them.
    pub fn set_debugging(&self, module_id: &ModuleId, debugging: bool) {
        self.debugging.rcu(|current| {
            let mut next = current.as_ref().clone();
            if debugging {
                next.insert(module_id.clone());
            } else {
                next.remove(module_id);
            }
            next
        });
    }

    pub fn is_debugging(&self, module_id: &ModuleId) -> bool {
        self.debugging.load().contains(module_id)
    }

    /// The main-leg watchdog for a request to `module_id`, if one applies: Protean's
    /// `ModuleTimeoutFilter` skips it when the timeout is zero or the path is under a debug session.
    pub fn watchdog(&self, module_id: &ModuleId) -> Option<std::time::Duration> {
        Some(self.request_timeout_millis())
            .filter(|millis| *millis > 0 && !self.is_debugging(module_id))
            .map(std::time::Duration::from_millis)
    }

    /// Sends a debug command to the worker serving `module_id` at `revision`.
    pub fn debug(
        &self,
        module_id: &ModuleId,
        revision: &Revision,
        command: &serde_json::Value,
        read_timeout: std::time::Duration,
    ) -> Result<serde_json::Value, WorkerHttpError> {
        let target = self
            .targets
            .load()
            .get(&(module_id.clone(), revision.clone()))
            .cloned()
            .ok_or(WorkerHttpError::Unavailable)?;
        target.debug(command, read_timeout)
    }

    pub fn forward(
        &self,
        module_id: &ModuleId,
        revision: &Revision,
        mut request: WorkerHttpRequest,
    ) -> Result<WorkerHttpResponse, WorkerHttpError> {
        validate_and_sanitize_request(&mut request)?;
        let target = self
            .targets
            .load()
            .get(&(module_id.clone(), revision.clone()))
            .cloned()
            .ok_or(WorkerHttpError::Unavailable)?;
        let read_timeout = (!self.is_debugging(module_id)).then_some(WORKER_READ_TIMEOUT);
        let mut response = target.call_with_read_timeout(request, read_timeout)?;
        let report = response.headers.remove(GUEST_TRAP_HEADER);
        if let (Some(traps), Some((trap, frames))) = (
            self.traps.get(),
            report
                .as_ref()
                .and_then(|values| values.first())
                .and_then(|value| decode_guest_trap(value)),
        ) {
            traps.record(GuestTrap {
                seq: 0,
                module_id: module_id.to_string(),
                revision: revision.0,
                epoch_millis: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |elapsed| elapsed.as_millis() as u64),
                trap,
                frames,
            });
        }
        validate_and_sanitize_response(&mut response, MAX_PROXY_BODY_BYTES)?;
        Ok(response)
    }
}

fn validate_and_sanitize_request(request: &mut WorkerHttpRequest) -> Result<(), WorkerHttpError> {
    if request.method.is_empty()
        || !request
            .method
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte == b'-')
        || !request.path.starts_with('/')
        || request.path.contains(['\r', '\n'])
        || request
            .query
            .as_deref()
            .is_some_and(|query| query.contains(['\r', '\n']))
    {
        return Err(WorkerHttpError::InvalidRequest);
    }
    if request.body.len() > MAX_PROXY_BODY_BYTES {
        return Err(WorkerHttpError::BodyTooLarge);
    }
    if request.headers.iter().any(|(name, values)| {
        !is_http_token(name) || values.iter().any(|value| value.contains(['\r', '\n']))
    }) {
        return Err(WorkerHttpError::InvalidRequest);
    }
    request
        .headers
        .retain(|name, _| forward_request_header(name));
    Ok(())
}

fn validate_and_sanitize_response(
    response: &mut WorkerHttpResponse,
    max_response_body: usize,
) -> Result<(), WorkerHttpError> {
    if !(100..=599).contains(&response.status) {
        return Err(WorkerHttpError::Target("invalid HTTP status".into()));
    }
    if response.body.len() > max_response_body {
        return Err(WorkerHttpError::BodyTooLarge);
    }
    if response.headers.iter().any(|(name, values)| {
        !is_http_token(name) || values.iter().any(|value| value.contains(['\r', '\n']))
    }) {
        return Err(WorkerHttpError::Target(
            "invalid HTTP response header".into(),
        ));
    }
    response
        .headers
        .retain(|name, _| forward_response_header(name));
    Ok(())
}

fn is_http_token(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn forward_request_header(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    !matches!(
        name.as_str(),
        "host"
            | "content-length"
            | "connection"
            | "transfer-encoding"
            | "upgrade"
            | "keep-alive"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "expect"
            | "via"
    ) && !name.starts_with("sec-")
        && !name.starts_with("proxy-")
}

fn forward_response_header(name: &str) -> bool {
    !matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "transfer-encoding"
            | "keep-alive"
            | "content-length"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "upgrade"
    )
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    pub protocol_version: u16,
    pub worker_build_digest: String,
    pub runtime_id: String,
    pub supported_component_abi_versions: BTreeSet<u32>,
    pub supported_capabilities: BTreeSet<String>,
    pub artifact_digest: String,
    pub resolved_dependency_generations: Vec<GenerationId>,
    pub nonce: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerExpectation {
    pub protocol_version: u16,
    pub artifact_digest: String,
    pub required_component_abi_version: u32,
    pub granted_capabilities: BTreeSet<String>,
    pub resolved_dependency_generations: Vec<GenerationId>,
    pub revision: Revision,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostAccept {
    pub protocol_version: u16,
    pub session_id: String,
    pub revision: Revision,
    pub granted_capabilities: BTreeSet<String>,
    pub nonce: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ready {
    pub session_id: String,
    pub runtime_id: String,
    pub listening_endpoint: String,
    pub observed_binding: ObservedBinding,
}

/// Worker-side handshake identity. The worker only reports bindings that it
/// actually loaded; the host validates them before exposing a route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerIdentity {
    pub hello: Hello,
    pub observed_binding: ObservedBinding,
    pub listening_endpoint: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MutationKind {
    Prepare,
    Verify,
    Activate,
    Drain,
    Stop,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationCommand {
    pub operation_id: String,
    pub module_id: ModuleId,
    pub revision: Revision,
    pub kind: MutationKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationReply {
    pub operation_id: String,
    pub observed_state: ObservedState,
    pub retryable: bool,
    pub outcome: String,
}

/// Private worker-to-host bridge request. This is the Rust capability contract, not the Java
/// `/__bridge/invoke` reflection payload; service/version and canonical bytes are explicit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BridgeCall {
    pub operation_id: String,
    pub service: String,
    pub version: String,
    pub input: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BridgeReply {
    pub operation_id: String,
    pub output: Option<Vec<u8>>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
}

/// Private stream read request. This message is carried only after the worker control handshake;
/// it is not the public HTTP request-body protocol.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStreamReadFrame {
    pub stream_id: String,
    pub credit: u32,
}

/// Worker-to-host request opening one host-produced stream. Identity fields bind the side-channel
/// call to the exact signed deployment that owns the worker process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStreamOpenFrame {
    pub stream_id: String,
    pub module_id: ModuleId,
    pub revision: Revision,
    pub artifact_digest: String,
    pub service: String,
    pub version: String,
    pub input: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStreamOpenReply {
    pub stream_id: String,
    pub accepted: bool,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStreamCloseFrame {
    pub stream_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStreamCloseReply {
    pub stream_id: String,
    pub closed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStreamSessionHello {
    pub module_id: ModuleId,
    pub revision: Revision,
    pub artifact_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStreamSessionAccept {
    pub accepted: bool,
    pub error_message: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStreamReadReply {
    pub stream_id: String,
    pub sequence: u64,
    pub bytes: Vec<u8>,
    pub eof: bool,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
}

impl WorkerStreamReadFrame {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.stream_id.is_empty()
            || self.stream_id.len() > 128
            || self.credit == 0
            || self.credit as usize > MAX_WORKER_STREAM_CHUNK_BYTES
        {
            return Err(ProtocolError::StreamFrame(
                "invalid stream id or read credit",
            ));
        }
        Ok(())
    }
}

/// One bounded response to a stream read. EOF is represented by an empty final frame so the
/// receiver can distinguish exhaustion from a final payload chunk without guessing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStreamChunkFrame {
    pub stream_id: String,
    pub sequence: u64,
    pub bytes: Vec<u8>,
    pub eof: bool,
}

pub const MAX_WORKER_STREAM_CHUNK_BYTES: usize = 16 * 1024;

/// Validates order and bounds across frames for one invocation-bound stream.
pub struct WorkerStreamFrameReceiver {
    stream_id: String,
    next_sequence: u64,
    max_total_bytes: usize,
    total_bytes: usize,
    closed: bool,
}

impl WorkerStreamFrameReceiver {
    pub fn new(
        stream_id: impl Into<String>,
        max_total_bytes: usize,
    ) -> Result<Self, ProtocolError> {
        let stream_id = stream_id.into();
        if stream_id.is_empty() || stream_id.len() > 128 || max_total_bytes == 0 {
            return Err(ProtocolError::StreamFrame(
                "invalid stream identity or byte limit",
            ));
        }
        Ok(Self {
            stream_id,
            next_sequence: 0,
            max_total_bytes,
            total_bytes: 0,
            closed: false,
        })
    }

    pub fn accept(
        &mut self,
        credit: u32,
        frame: WorkerStreamChunkFrame,
    ) -> Result<bool, ProtocolError> {
        if self.closed
            || frame.stream_id != self.stream_id
            || credit == 0
            || credit as usize > MAX_WORKER_STREAM_CHUNK_BYTES
            || frame.sequence != self.next_sequence
            || frame.bytes.len() > credit as usize
            || frame.bytes.len() > MAX_WORKER_STREAM_CHUNK_BYTES
            || self.total_bytes.saturating_add(frame.bytes.len()) > self.max_total_bytes
            || (frame.eof && !frame.bytes.is_empty())
        {
            return Err(ProtocolError::StreamFrame(
                "stream chunk violates credit, order, identity, or total byte limit",
            ));
        }
        if frame.eof {
            self.closed = true;
            return Ok(true);
        }
        self.total_bytes += frame.bytes.len();
        self.next_sequence = self
            .next_sequence
            .checked_add(1)
            .ok_or(ProtocolError::StreamFrame("stream sequence exhausted"))?;
        Ok(false)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeServiceFailure {
    pub code: String,
    pub message: String,
}

pub trait WorkerBridgeService: Send + Sync {
    fn call(&self, input: &[u8]) -> Result<Vec<u8>, BridgeServiceFailure>;
}

#[derive(Default, Clone)]
pub struct WorkerBridgeRegistry {
    services: Arc<BTreeMap<(String, String), Arc<dyn WorkerBridgeService>>>,
}

impl WorkerBridgeRegistry {
    pub fn register(
        &mut self,
        service: impl Into<String>,
        version: impl Into<String>,
        handler: Arc<dyn WorkerBridgeService>,
    ) -> Result<(), ProtocolError> {
        let service = service.into();
        let version = version.into();
        if service.is_empty() || version.is_empty() {
            return Err(ProtocolError::BridgeShape);
        }
        let mut services = self.services.as_ref().clone();
        services.insert((service, version), handler);
        self.services = Arc::new(services);
        Ok(())
    }

    pub fn dispatch(&self, call: BridgeCall) -> Result<BridgeReply, ProtocolError> {
        call.validate()?;
        let Some(handler) = self
            .services
            .get(&(call.service.clone(), call.version.clone()))
        else {
            return Ok(BridgeReply {
                operation_id: call.operation_id,
                output: None,
                error_code: Some("not_found".into()),
                error_message: Some("bridge service/version is not registered".into()),
            });
        };
        let reply = match handler.call(&call.input) {
            Ok(output) if output.len() <= MAX_BRIDGE_OUTPUT_BYTES => BridgeReply {
                operation_id: call.operation_id,
                output: Some(output),
                error_code: None,
                error_message: None,
            },
            Ok(output) => BridgeReply {
                operation_id: call.operation_id,
                output: None,
                error_code: Some("quota_exceeded".into()),
                error_message: Some(format!("bridge output exceeds limit: {}", output.len())),
            },
            Err(error) => BridgeReply {
                operation_id: call.operation_id,
                output: None,
                error_code: Some(error.code),
                error_message: Some(error.message),
            },
        };
        reply.validate()?;
        Ok(reply)
    }
}

impl BridgeCall {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.operation_id.is_empty() || self.service.is_empty() || self.version.is_empty() {
            return Err(ProtocolError::BridgeShape);
        }
        if self.input.len() > MAX_BRIDGE_INPUT_BYTES {
            return Err(ProtocolError::BridgeInputTooLarge(self.input.len()));
        }
        Ok(())
    }
}

impl BridgeReply {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.operation_id.is_empty() {
            return Err(ProtocolError::BridgeShape);
        }
        if let Some(output) = &self.output
            && output.len() > MAX_BRIDGE_OUTPUT_BYTES
        {
            return Err(ProtocolError::BridgeOutputTooLarge(output.len()));
        }
        if self.output.is_some() == self.error_code.is_some() {
            return Err(ProtocolError::BridgeShape);
        }
        if self.error_code.is_some() != self.error_message.is_some() {
            return Err(ProtocolError::BridgeShape);
        }
        if self.error_code.as_deref().is_some_and(str::is_empty)
            || self.error_message.as_deref().is_some_and(str::is_empty)
        {
            return Err(ProtocolError::BridgeShape);
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("protocol version mismatch: expected {expected}, got {actual}")]
    ProtocolVersion { expected: u16, actual: u16 },
    #[error("artifact digest mismatch")]
    ArtifactDigest,
    #[error("worker session id mismatch")]
    SessionId,
    #[error("worker dependency binding mismatch")]
    DependencyBinding,
    #[error("worker handshake nonce mismatch")]
    Nonce,
    #[error("worker does not support component ABI {0}")]
    ComponentAbi(u32),
    #[error("worker lacks granted capability {0}")]
    Capability(String),
    #[error("stale worker revision: expected {expected}, got {actual}")]
    StaleRevision { expected: u64, actual: u64 },
    #[error("worker session is not ready")]
    NotReady,
    #[error("worker control transport: {0}")]
    Transport(String),
    #[error("operation id {0} was reused for another mutation")]
    OperationConflict(String),
    #[error("invalid bridge call/reply shape")]
    BridgeShape,
    #[error("bridge input exceeds limit: {0}")]
    BridgeInputTooLarge(usize),
    #[error("bridge output exceeds limit: {0}")]
    BridgeOutputTooLarge(usize),
    #[error("bridge reply operation id does not match request")]
    BridgeOperationMismatch,
    #[error("invalid worker stream frame: {0}")]
    StreamFrame(&'static str),
}

#[derive(Debug, thiserror::Error)]
pub enum WorkerAgentError {
    #[error("worker protocol error: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("worker transport error: {0}")]
    Transport(#[from] transport::TransportError),
}

/// Minimal worker-side peer for a single accepted control connection. A
/// supervisor owns listener lifetime; this type owns protocol correctness.
pub struct WorkerAgent {
    identity: WorkerIdentity,
    journal: Mutex<WorkerJournal>,
}

const WORKER_JOURNAL_LIMIT: usize = 256;

#[derive(Default)]
struct WorkerJournal {
    entries: BTreeMap<String, (MutationCommand, MutationReply)>,
    order: VecDeque<String>,
}

impl WorkerAgent {
    pub fn new(identity: WorkerIdentity) -> Self {
        Self {
            identity,
            journal: Mutex::new(WorkerJournal::default()),
        }
    }

    pub fn serve_one<S: std::io::Read + std::io::Write>(
        &self,
        stream: &mut S,
        execute: impl FnOnce(MutationCommand) -> MutationReply,
    ) -> Result<(), WorkerAgentError> {
        let accept = self.handshake(stream)?;
        let command: MutationCommand = transport::read_frame(stream)?;
        self.reply(stream, &accept, command, execute)
    }

    pub fn serve_bridge_one<S: std::io::Read + std::io::Write>(
        &self,
        stream: &mut S,
        execute: impl FnOnce(BridgeCall) -> BridgeReply,
    ) -> Result<(), WorkerAgentError> {
        self.handshake(stream)?;
        let call: BridgeCall = transport::read_frame(stream)?;
        call.validate()?;
        let operation_id = call.operation_id.clone();
        let reply = execute(call);
        reply.validate()?;
        if reply.operation_id != operation_id {
            return Err(ProtocolError::BridgeOperationMismatch.into());
        }
        transport::write_frame(stream, &reply)?;
        Ok(())
    }

    /// Serves one invocation-bound pull stream over an already authenticated worker session.
    /// The callback is called once per validated credit request; the agent enforces stable stream
    /// identity, sequence, frame size, and total bytes before writing each response.
    pub fn serve_stream<S: std::io::Read + std::io::Write>(
        &self,
        stream: &mut S,
        stream_id: impl Into<String>,
        max_total_bytes: usize,
        mut read: impl FnMut(u32, u64) -> Result<WorkerStreamChunkFrame, ProtocolError>,
    ) -> Result<(), WorkerAgentError> {
        self.handshake(stream)?;
        let stream_id = stream_id.into();
        let mut receiver = WorkerStreamFrameReceiver::new(stream_id.clone(), max_total_bytes)?;
        let mut sequence = 0_u64;
        loop {
            let request: WorkerStreamReadFrame = transport::read_frame(stream)?;
            request.validate()?;
            if request.stream_id != stream_id {
                return Err(ProtocolError::StreamFrame("read request names another stream").into());
            }
            let frame = read(request.credit, sequence)?;
            let eof = receiver.accept(request.credit, frame.clone())?;
            transport::write_frame(stream, &frame)?;
            if eof {
                return Ok(());
            }
            sequence = sequence
                .checked_add(1)
                .ok_or(ProtocolError::StreamFrame("stream sequence exhausted"))?;
        }
    }

    pub fn serve_bridge_one_with_registry<S: std::io::Read + std::io::Write>(
        &self,
        stream: &mut S,
        registry: &WorkerBridgeRegistry,
    ) -> Result<(), WorkerAgentError> {
        self.serve_bridge_one(stream, |call| {
            let operation_id = call.operation_id.clone();
            match registry.dispatch(call) {
                Ok(reply) => reply,
                Err(error) => BridgeReply {
                    operation_id,
                    output: None,
                    error_code: Some("protocol_error".into()),
                    error_message: Some(error.to_string()),
                },
            }
        })
    }

    pub fn serve<S: std::io::Read + std::io::Write>(
        &self,
        stream: &mut S,
        mut execute: impl FnMut(MutationCommand) -> MutationReply,
    ) -> Result<(), WorkerAgentError> {
        let accept = self.handshake(stream)?;
        loop {
            let command = match transport::read_frame(stream) {
                Ok(command) => command,
                Err(transport::TransportError::Io(error))
                    if error.kind() == std::io::ErrorKind::UnexpectedEof =>
                {
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            };
            self.reply(stream, &accept, command, &mut execute)?;
        }
    }

    fn handshake<S: std::io::Read + std::io::Write>(
        &self,
        stream: &mut S,
    ) -> Result<HostAccept, WorkerAgentError> {
        transport::write_frame(stream, &self.identity.hello)?;
        let accept: HostAccept = transport::read_frame(stream)?;
        if accept.protocol_version != self.identity.hello.protocol_version {
            return Err(ProtocolError::ProtocolVersion {
                expected: self.identity.hello.protocol_version,
                actual: accept.protocol_version,
            }
            .into());
        }
        if accept.nonce != self.identity.hello.nonce {
            return Err(ProtocolError::Nonce.into());
        }
        if let Some(capability) = accept.granted_capabilities.iter().find(|capability| {
            !self
                .identity
                .hello
                .supported_capabilities
                .contains(*capability)
        }) {
            return Err(ProtocolError::Capability(capability.clone()).into());
        }
        transport::write_frame(
            stream,
            &Ready {
                session_id: accept.session_id.clone(),
                runtime_id: self.identity.hello.runtime_id.clone(),
                listening_endpoint: self.identity.listening_endpoint.clone(),
                observed_binding: self.identity.observed_binding.clone(),
            },
        )?;
        Ok(accept)
    }

    fn reply<S: std::io::Write>(
        &self,
        stream: &mut S,
        accept: &HostAccept,
        command: MutationCommand,
        execute: impl FnOnce(MutationCommand) -> MutationReply,
    ) -> Result<(), WorkerAgentError> {
        if command.revision != accept.revision {
            return Err(ProtocolError::StaleRevision {
                expected: accept.revision.0,
                actual: command.revision.0,
            }
            .into());
        }
        let reply = self.execute_once(command, execute)?;
        transport::write_frame(stream, &reply)?;
        Ok(())
    }

    fn execute_once(
        &self,
        command: MutationCommand,
        execute: impl FnOnce(MutationCommand) -> MutationReply,
    ) -> Result<MutationReply, ProtocolError> {
        let mut journal = self
            .journal
            .lock()
            .expect("worker journal lock is not poisoned");
        if let Some((previous, reply)) = journal.entries.get(&command.operation_id) {
            if previous != &command {
                return Err(ProtocolError::OperationConflict(command.operation_id));
            }
            return Ok(reply.clone());
        }
        let reply = execute(command.clone());
        journal.entries.insert(
            command.operation_id.clone(),
            (command.clone(), reply.clone()),
        );
        journal.order.push_back(command.operation_id);
        while journal.order.len() > WORKER_JOURNAL_LIMIT {
            if let Some(operation_id) = journal.order.pop_front() {
                journal.entries.remove(&operation_id);
            }
        }
        Ok(reply)
    }
}

/// Session state on the host side. The bounded result journal makes mutation
/// retries idempotent without allowing a stale revision to execute.
pub struct WorkerSession {
    expectation: WorkerExpectation,
    session_id: String,
    ready: Option<Ready>,
    journal: BTreeMap<String, (MutationCommand, MutationReply)>,
    journal_order: VecDeque<String>,
    journal_limit: usize,
}

/// Explicit process inputs for a local worker. Secret material intentionally
/// has no field here: authenticated control credentials are supplied by a
/// future inherited file-descriptor transport, never argv or environment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerLaunch {
    pub module_id: ModuleId,
    pub revision: Revision,
    pub program: PathBuf,
    pub args: Vec<String>,
    pub control_socket: PathBuf,
    pub artifact_directory: PathBuf,
    pub artifact_digest: String,
    pub component_digest: String,
    pub component_abi_version: u32,
    pub granted_capabilities: BTreeSet<String>,
    pub dependency_generations: Vec<GenerationId>,
    pub database_scope: Option<String>,
    /// Host-owned credential document path; secret values never enter argv or environment.
    pub database_credential_file: Option<PathBuf>,
    /// The host's shared-lib blob directory, from which the worker reads the bytes of each
    /// `shared-lib:` generation in `dependency_generations` (design 17 §4.4).
    pub shared_lib_directory: Option<PathBuf>,
    /// Owner-only file holding the secret that signs the worker's debug channel (design 17
    /// §5.4). The process factory writes a fresh one for every spawn.
    pub control_secret_file: Option<PathBuf>,
    /// The LIBRARY modules this module `uses`, linked before its shared libs (design 01 §6).
    pub libraries: Vec<WorkerLibrary>,
    /// The host's private socket for this module's `bridge.call`s (Protean's RPC bridge), when it
    /// declares bridged services and `worker.rpc-bridge` is on.
    pub bridge_socket: Option<PathBuf>,
}

/// One LIBRARY a worker module links (Protean pushes a library's sources to the worker of each
/// dependent). `directory` is the host's read-only materialization of the library's signed
/// artifact; the worker checks its `component.wasm` against `component_digest`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerLibrary {
    /// The library's module id, the name it links under.
    pub name: String,
    pub directory: PathBuf,
    pub component_digest: String,
}

/// The environment variable a single-module worker reads its bridge socket from.
pub const WORKER_BRIDGE_SOCKET_ENV: &str = "PROTRUS_WORKER_BRIDGE_SOCKET";

/// The environment variable a single-module worker reads its libraries from (JSON).
pub const WORKER_LIBRARIES_ENV: &str = "PROTRUS_WORKER_LIBRARIES";

/// One module as a pooled worker process loads it (Protean packing, `worker.modules-per-worker`):
/// what `WorkerLaunch` passes a single-module worker in its environment. The worker brings the
/// module up on its own control socket, handshake and loopback listener, so the host drives each
/// module exactly as it drives a single-module worker; only the process is shared.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerModuleSpec {
    pub module_id: ModuleId,
    pub revision: Revision,
    pub control_socket: PathBuf,
    pub stream_socket: PathBuf,
    pub artifact_directory: PathBuf,
    pub artifact_digest: String,
    pub component_digest: String,
    pub component_abi_version: u32,
    pub granted_capabilities: BTreeSet<String>,
    pub dependency_generations: Vec<GenerationId>,
    #[serde(default)]
    pub database_scope: Option<String>,
    #[serde(default)]
    pub database_credential_file: Option<PathBuf>,
    #[serde(default)]
    pub shared_lib_directory: Option<PathBuf>,
    #[serde(default)]
    pub control_secret_file: Option<PathBuf>,
    #[serde(default)]
    pub libraries: Vec<WorkerLibrary>,
    #[serde(default)]
    pub bridge_socket: Option<PathBuf>,
}

impl WorkerLaunch {
    /// The module part of this launch, as a pooled worker loads it.
    pub fn module_spec(&self) -> WorkerModuleSpec {
        WorkerModuleSpec {
            module_id: self.module_id.clone(),
            revision: self.revision.clone(),
            control_socket: self.control_socket.clone(),
            stream_socket: self.control_socket.with_extension("streams.sock"),
            artifact_directory: self.artifact_directory.clone(),
            artifact_digest: self.artifact_digest.clone(),
            component_digest: self.component_digest.clone(),
            component_abi_version: self.component_abi_version,
            granted_capabilities: self.granted_capabilities.clone(),
            dependency_generations: self.dependency_generations.clone(),
            database_scope: self.database_scope.clone(),
            database_credential_file: self.database_credential_file.clone(),
            shared_lib_directory: self.shared_lib_directory.clone(),
            control_secret_file: self.control_secret_file.clone(),
            libraries: self.libraries.clone(),
            bridge_socket: self.bridge_socket.clone(),
        }
    }
}

/// A command on a pooled worker's private pool channel. Unloading needs no command: a module
/// leaves its worker when the host ends that module's control session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkerPoolCommand {
    Load { spec: WorkerModuleSpec },
}

/// `None` once the module's control socket is bound and the host may connect to it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerPoolReply {
    #[serde(default)]
    pub error: Option<String>,
}

/// The environment variable that starts the worker binary as an empty pooled worker.
pub const WORKER_POOL_SOCKET_ENV: &str = "PROTRUS_WORKER_POOL_SOCKET";

struct PoolProcess {
    pool_socket: PathBuf,
    child: Child,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerStatus {
    pub module_id: ModuleId,
    pub revision: Revision,
    pub runtime_id: String,
}

struct ManagedWorker {
    status: WorkerStatus,
    control_socket: PathBuf,
    child: Child,
}

#[derive(Default)]
pub struct WorkerSupervisor {
    workers: Mutex<BTreeMap<(ModuleId, Revision), ManagedWorker>>,
    /// Pooled worker processes, by the factory's key for each.
    pool: Mutex<BTreeMap<String, PoolProcess>>,
}

#[derive(Debug, thiserror::Error)]
pub enum SupervisorError {
    #[error("stale worker revision for {module_id}: active {active}, requested {requested}")]
    StaleRevision {
        module_id: ModuleId,
        active: u64,
        requested: u64,
    },
    #[error("worker process I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("worker {0} is not supervised")]
    NotFound(ModuleId),
    #[error("worker restart budget exhausted after {failures} consecutive failures")]
    CrashLoop { failures: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestartPolicy {
    pub max_consecutive_failures: u32,
    pub base_delay: std::time::Duration,
    pub max_delay: std::time::Duration,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        Self {
            max_consecutive_failures: 5,
            base_delay: std::time::Duration::from_secs(1),
            max_delay: std::time::Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestartBackoff {
    policy: RestartPolicy,
    consecutive_failures: u32,
}

impl RestartBackoff {
    pub fn new(policy: RestartPolicy) -> Self {
        Self {
            policy,
            consecutive_failures: 0,
        }
    }

    pub fn record_failure(&mut self) -> Result<std::time::Duration, SupervisorError> {
        if self.consecutive_failures >= self.policy.max_consecutive_failures {
            return Err(SupervisorError::CrashLoop {
                failures: self.consecutive_failures,
            });
        }
        let exponent = self.consecutive_failures.min(31);
        self.consecutive_failures += 1;
        let multiplier = 1_u32.checked_shl(exponent).unwrap_or(u32::MAX);
        Ok(self
            .policy
            .base_delay
            .checked_mul(multiplier)
            .unwrap_or(self.policy.max_delay)
            .min(self.policy.max_delay))
    }

    pub fn record_success(&mut self) {
        self.consecutive_failures = 0;
    }
}

/// Transport-facing worker command boundary. Implementations must perform the
/// session handshake before accepting mutations.
pub trait WorkerControl: Send + Sync {
    fn mutate(&self, command: MutationCommand) -> Result<MutationReply, ProtocolError>;
}

pub trait WorkerBridgeControl: Send + Sync {
    fn bridge(&self, call: BridgeCall) -> Result<BridgeReply, ProtocolError>;
}

impl<T: WorkerControl + ?Sized> WorkerControl for &T {
    fn mutate(&self, command: MutationCommand) -> Result<MutationReply, ProtocolError> {
        (*self).mutate(command)
    }
}

impl<T: WorkerControl + ?Sized> WorkerControl for Arc<T> {
    fn mutate(&self, command: MutationCommand) -> Result<MutationReply, ProtocolError> {
        (**self).mutate(command)
    }
}

impl<T: WorkerBridgeControl + ?Sized> WorkerBridgeControl for &T {
    fn bridge(&self, call: BridgeCall) -> Result<BridgeReply, ProtocolError> {
        (*self).bridge(call)
    }
}

impl<T: WorkerBridgeControl + ?Sized> WorkerBridgeControl for Arc<T> {
    fn bridge(&self, call: BridgeCall) -> Result<BridgeReply, ProtocolError> {
        (**self).bridge(call)
    }
}

/// Unix-domain-socket control client. It is private to the host and worker;
/// it must never be attached to a public route listener.
#[cfg(unix)]
struct UnixWorkerControl {
    stream: Mutex<std::os::unix::net::UnixStream>,
}

#[cfg(unix)]
impl WorkerControl for UnixWorkerControl {
    fn mutate(&self, command: MutationCommand) -> Result<MutationReply, ProtocolError> {
        let mut stream = self
            .stream
            .lock()
            .expect("worker stream lock is not poisoned");
        transport::write_frame(&mut *stream, &command)
            .map_err(|error| ProtocolError::Transport(error.to_string()))?;
        transport::read_frame(&mut *stream)
            .map_err(|error| ProtocolError::Transport(error.to_string()))
    }
}

#[cfg(unix)]
impl WorkerBridgeControl for UnixWorkerControl {
    fn bridge(&self, call: BridgeCall) -> Result<BridgeReply, ProtocolError> {
        call.validate()?;
        let mut stream = self
            .stream
            .lock()
            .expect("worker stream lock is not poisoned");
        transport::write_frame(&mut *stream, &call)
            .map_err(|error| ProtocolError::Transport(error.to_string()))?;
        let reply: BridgeReply = transport::read_frame(&mut *stream)
            .map_err(|error| ProtocolError::Transport(error.to_string()))?;
        reply.validate()?;
        if reply.operation_id != call.operation_id {
            return Err(ProtocolError::BridgeOperationMismatch);
        }
        Ok(reply)
    }
}

/// A Unix worker client that completed the required handshake. Mutations are
/// rejected locally until the worker's observed binding has been validated.
#[cfg(unix)]
pub struct VerifiedUnixWorkerControl {
    control: UnixWorkerControl,
    session: Mutex<WorkerSession>,
}

#[cfg(unix)]
impl VerifiedUnixWorkerControl {
    pub fn connect(
        path: impl AsRef<std::path::Path>,
        expectation: WorkerExpectation,
        session_id: impl Into<String>,
        journal_limit: usize,
    ) -> Result<Self, ProtocolError> {
        Self::connect_with_ready(path, expectation, session_id, journal_limit)
            .map(|(control, _)| control)
    }

    pub fn connect_with_ready(
        path: impl AsRef<std::path::Path>,
        expectation: WorkerExpectation,
        session_id: impl Into<String>,
        journal_limit: usize,
    ) -> Result<(Self, Ready), ProtocolError> {
        let mut stream = std::os::unix::net::UnixStream::connect(path)
            .map_err(|error| ProtocolError::Transport(error.to_string()))?;
        let hello: Hello = transport::read_frame(&mut stream)
            .map_err(|error| ProtocolError::Transport(error.to_string()))?;
        let (mut session, accept) =
            WorkerSession::accept(hello, expectation, session_id, journal_limit)?;
        transport::write_frame(&mut stream, &accept)
            .map_err(|error| ProtocolError::Transport(error.to_string()))?;
        let ready: Ready = transport::read_frame(&mut stream)
            .map_err(|error| ProtocolError::Transport(error.to_string()))?;
        session.mark_ready(ready.clone())?;
        Ok((
            Self {
                control: UnixWorkerControl {
                    stream: Mutex::new(stream),
                },
                session: Mutex::new(session),
            },
            ready,
        ))
    }

    pub fn bridge(&self, call: BridgeCall) -> Result<BridgeReply, ProtocolError> {
        self.control.bridge(call)
    }
}

#[cfg(unix)]
impl WorkerControl for VerifiedUnixWorkerControl {
    fn mutate(&self, command: MutationCommand) -> Result<MutationReply, ProtocolError> {
        self.session
            .lock()
            .expect("worker session lock is not poisoned")
            .execute(command, |command| self.control.mutate(command.clone()))
    }
}

#[cfg(unix)]
impl WorkerBridgeControl for VerifiedUnixWorkerControl {
    fn bridge(&self, call: BridgeCall) -> Result<BridgeReply, ProtocolError> {
        self.control.bridge(call)
    }
}

/// Runtime adapter that keeps public route ownership in the host while sending
/// lifecycle mutations to one already-authenticated private worker session.
pub struct WorkerRuntimeBackend<C: WorkerControl> {
    control: C,
}

impl<C: WorkerControl> WorkerRuntimeBackend<C> {
    pub fn new(control: C) -> Self {
        Self { control }
    }

    fn mutate(
        &self,
        record: &ModuleRecord,
        kind: MutationKind,
        expected: ObservedState,
    ) -> Result<(), RuntimeError> {
        let operation_id = format!(
            "{}:{}:{kind:?}",
            record.module_id.as_str(),
            record.revision.0
        )
        .to_ascii_lowercase();
        let reply = self
            .control
            .mutate(MutationCommand {
                operation_id,
                module_id: record.module_id.clone(),
                revision: record.revision.clone(),
                kind,
            })
            .map_err(|error| RuntimeError {
                phase: "worker_control",
                message: error.to_string(),
            })?;
        if reply.observed_state != expected {
            return Err(RuntimeError {
                phase: "worker_control",
                message: format!(
                    "worker reported {:?} after {kind:?}, expected {:?}",
                    reply.observed_state, expected
                ),
            });
        }
        Ok(())
    }
}

impl<C: WorkerControl + WorkerBridgeControl> WorkerRuntimeBackend<C> {
    pub fn bridge(&self, call: BridgeCall) -> Result<BridgeReply, RuntimeError> {
        self.control.bridge(call).map_err(|error| RuntimeError {
            phase: "worker_bridge",
            message: error.to_string(),
        })
    }
}

impl<C: WorkerControl> RuntimeBackend for WorkerRuntimeBackend<C> {
    fn isolation_mode(&self) -> &'static str {
        WORKER_MODE
    }

    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.mutate(record, MutationKind::Prepare, ObservedState::Preparing)
    }

    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.mutate(record, MutationKind::Verify, ObservedState::Preparing)
    }

    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.mutate(record, MutationKind::Activate, ObservedState::Active)
    }

    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.mutate(record, MutationKind::Stop, ObservedState::Absent)
    }
}

impl WorkerSupervisor {
    pub fn spawn(
        &self,
        launch: WorkerLaunch,
        runtime_id: impl Into<String>,
    ) -> Result<WorkerStatus, SupervisorError> {
        let mut workers = self.workers.lock().expect("worker lock is not poisoned");
        if let Some(active) = workers
            .iter()
            .filter(|((module_id, _), _)| module_id == &launch.module_id)
            .map(|(_, worker)| &worker.status)
            .max_by_key(|status| status.revision.clone())
            && active.revision >= launch.revision
        {
            return Err(SupervisorError::StaleRevision {
                module_id: launch.module_id,
                active: active.revision.0,
                requested: launch.revision.0,
            });
        }
        let mut command = Command::new(&launch.program);
        command
            .args(&launch.args)
            .env_clear()
            .env("PROTRUS_WORKER_CONTROL_SOCKET", &launch.control_socket)
            .env(
                "PROTRUS_WORKER_STREAM_SOCKET",
                launch.control_socket.with_extension("streams.sock"),
            )
            .env("PROTRUS_WORKER_MODULE_ID", launch.module_id.as_str())
            .env("PROTRUS_WORKER_REVISION", launch.revision.0.to_string())
            .env("PROTRUS_WORKER_ARTIFACT_DIGEST", &launch.artifact_digest)
            .env("PROTRUS_WORKER_COMPONENT_DIGEST", &launch.component_digest)
            .env(
                "PROTRUS_WORKER_COMPONENT_ABI_VERSION",
                launch.component_abi_version.to_string(),
            )
            .env(
                "PROTRUS_WORKER_GRANTED_CAPABILITIES",
                serde_json::to_string(&launch.granted_capabilities)
                    .expect("capability set is serializable"),
            )
            .env(
                "PROTRUS_WORKER_DEPENDENCY_GENERATIONS",
                serde_json::to_string(&launch.dependency_generations)
                    .expect("dependency generations are serializable"),
            )
            .env(
                "PROTRUS_WORKER_ARTIFACT_DIRECTORY",
                &launch.artifact_directory,
            );
        if let Some(path) = &launch.database_credential_file {
            command.env("PROTRUS_WORKER_DATABASE_CREDENTIAL_FILE", path);
        }
        if let Some(scope) = &launch.database_scope {
            command.env("PROTRUS_WORKER_DATABASE_SCOPE", scope);
        }
        if let Some(directory) = &launch.shared_lib_directory {
            command.env("PROTRUS_WORKER_SHARED_LIB_DIRECTORY", directory);
        }
        if let Some(path) = &launch.control_secret_file {
            command.env("PROTRUS_WORKER_CONTROL_SECRET_FILE", path);
        }
        if let Some(path) = &launch.bridge_socket {
            command.env(WORKER_BRIDGE_SOCKET_ENV, path);
        }
        if !launch.libraries.is_empty() {
            command.env(
                WORKER_LIBRARIES_ENV,
                serde_json::to_string(&launch.libraries).expect("libraries are serializable"),
            );
        }
        let child = command.spawn()?;
        let status = WorkerStatus {
            module_id: launch.module_id.clone(),
            revision: launch.revision.clone(),
            runtime_id: runtime_id.into(),
        };
        workers.insert(
            (launch.module_id, launch.revision),
            ManagedWorker {
                status: status.clone(),
                control_socket: launch.control_socket,
                child,
            },
        );
        Ok(status)
    }

    pub fn stop(&self, module_id: &ModuleId) -> Result<ExitStatus, SupervisorError> {
        let mut workers = self.workers.lock().expect("worker lock is not poisoned");
        let key = workers
            .iter()
            .filter(|((id, _), _)| id == module_id)
            .map(|(key, _)| key.clone())
            .max_by_key(|(_, revision)| revision.clone())
            .ok_or_else(|| SupervisorError::NotFound(module_id.clone()))?;
        let mut worker = workers
            .remove(&key)
            .ok_or_else(|| SupervisorError::NotFound(module_id.clone()))?;
        let _ = worker.child.kill();
        let status = worker.child.wait()?;
        remove_control_socket(&worker.control_socket);
        Ok(status)
    }

    pub fn stop_revision(
        &self,
        module_id: &ModuleId,
        revision: &Revision,
    ) -> Result<ExitStatus, SupervisorError> {
        let mut worker = self
            .workers
            .lock()
            .expect("worker lock is not poisoned")
            .remove(&(module_id.clone(), revision.clone()))
            .ok_or_else(|| SupervisorError::NotFound(module_id.clone()))?;
        let _ = worker.child.kill();
        let status = worker.child.wait()?;
        remove_control_socket(&worker.control_socket);
        Ok(status)
    }

    /// Starts an empty pooled worker that listens on `pool_socket` for modules to load.
    pub fn spawn_pool(
        &self,
        key: impl Into<String>,
        program: &std::path::Path,
        args: &[String],
        pool_socket: PathBuf,
    ) -> Result<(), SupervisorError> {
        let child = Command::new(program)
            .args(args)
            .env_clear()
            .env(WORKER_POOL_SOCKET_ENV, &pool_socket)
            .spawn()?;
        self.pool
            .lock()
            .expect("worker pool lock is not poisoned")
            .insert(key.into(), PoolProcess { pool_socket, child });
        Ok(())
    }

    /// Stops a pooled worker and every module it still holds.
    pub fn stop_pool(&self, key: &str) -> Result<ExitStatus, SupervisorError> {
        let mut process = self
            .pool
            .lock()
            .expect("worker pool lock is not poisoned")
            .remove(key)
            .ok_or_else(|| SupervisorError::Io(std::io::Error::other(format!("no pooled worker {key}"))))?;
        let _ = process.child.kill();
        let status = process.child.wait()?;
        remove_control_socket(&process.pool_socket);
        Ok(status)
    }

    /// `shutdown_all` for the pooled workers: each gets SIGTERM, then SIGKILL after `grace`, in
    /// parallel. Returns how many were stopped.
    pub fn shutdown_pool(&self, grace: std::time::Duration) -> usize {
        let pool = std::mem::take(&mut *self.pool.lock().expect("worker pool lock is not poisoned"));
        let count = pool.len();
        std::thread::scope(|scope| {
            for (_, mut process) in pool {
                scope.spawn(move || {
                    let _ = terminate_gracefully(&mut process.child, grace);
                    remove_control_socket(&process.pool_socket);
                });
            }
        });
        count
    }

    /// Whether a pooled worker exited on its own; an unknown key counts as exited.
    pub fn pool_exited(&self, key: &str) -> bool {
        self.pool
            .lock()
            .expect("worker pool lock is not poisoned")
            .get_mut(key)
            .is_none_or(|process| matches!(process.child.try_wait(), Ok(Some(_))))
    }

    /// Protean `WorkerProcessIsolation.shutdown`: on host shutdown, stops every worker this
    /// supervisor spawned. Each gets SIGTERM, then SIGKILL if it has not exited within `grace`
    /// (zero kills at once), and is always reaped so no orphan outlives the host. Workers stop in
    /// parallel so a slow one does not hold up the others. The workers leave the supervisor
    /// first, so a crash watch does not take them for crashes.
    pub fn shutdown_all(&self, grace: std::time::Duration) -> Vec<(WorkerStatus, ExitStatus)> {
        let workers = std::mem::take(&mut *self.workers.lock().expect("worker lock is not poisoned"));
        std::thread::scope(|scope| {
            let stops: Vec<_> = workers
                .into_values()
                .map(|mut worker| {
                    scope.spawn(move || {
                        let status = terminate_gracefully(&mut worker.child, grace);
                        remove_control_socket(&worker.control_socket);
                        status.map(|status| (worker.status, status))
                    })
                })
                .collect();
            stops
                .into_iter()
                .filter_map(|stop| stop.join().ok().and_then(Result::ok))
                .collect()
        })
    }

    /// Whether the worker of this revision has exited on its own (crashed or killed). An unknown
    /// revision counts as not exited.
    pub fn has_exited(&self, module_id: &ModuleId, revision: &Revision) -> bool {
        self.workers
            .lock()
            .expect("worker lock is not poisoned")
            .get_mut(&(module_id.clone(), revision.clone()))
            .is_some_and(|worker| matches!(worker.child.try_wait(), Ok(Some(_))))
    }

    pub fn status(&self, module_id: &ModuleId) -> Option<WorkerStatus> {
        self.workers
            .lock()
            .expect("worker lock is not poisoned")
            .iter()
            .filter(|((id, _), _)| id == module_id)
            .map(|(_, worker)| worker.status.clone())
            .max_by_key(|status| status.revision.clone())
    }

    /// Reap workers that exited without a control-plane stop request. The
    /// returned statuses are inputs to a later restart/backoff policy.
    pub fn reap_exited(&self) -> Result<Vec<WorkerStatus>, SupervisorError> {
        let mut workers = self.workers.lock().expect("worker lock is not poisoned");
        let exited: Vec<_> = workers
            .iter_mut()
            .filter_map(|(key, worker)| match worker.child.try_wait() {
                Ok(Some(_)) => Some(Ok(key.clone())),
                Ok(None) => None,
                Err(error) => Some(Err(error)),
            })
            .collect::<Result<_, _>>()?;
        Ok(exited
            .into_iter()
            .filter_map(|key| workers.remove(&key))
            .map(|worker| {
                remove_control_socket(&worker.control_socket);
                worker.status
            })
            .collect())
    }
}

/// SIGTERM for a graceful exit, then SIGKILL once `grace` passes, and always reap
/// (Protean `terminateGracefully`).
fn terminate_gracefully(
    child: &mut Child,
    grace: std::time::Duration,
) -> std::io::Result<ExitStatus> {
    if let Some(status) = child.try_wait()? {
        return Ok(status);
    }
    if !grace.is_zero() {
        #[cfg(unix)]
        // SAFETY: kill has no memory preconditions. The child is unreaped, so its pid still names it.
        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
        }
        let deadline = std::time::Instant::now() + grace;
        while std::time::Instant::now() < deadline {
            if let Some(status) = child.try_wait()? {
                return Ok(status);
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
    let _ = child.kill();
    child.wait()
}

#[cfg(unix)]
fn remove_control_socket(path: &std::path::Path) {
    // The debug secret the process factory wrote beside the socket goes with it.
    for path in [path.to_path_buf(), control_secret_path(path)] {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {}
        }
    }
}

/// Where the process factory keeps a worker's debug secret: beside its control socket, in the
/// host's private socket directory.
pub fn control_secret_path(control_socket: &std::path::Path) -> PathBuf {
    control_socket.with_extension("debug-secret")
}

/// Writes `secret` to a new owner-only file.
#[cfg(unix)]
fn write_secret_file(path: &std::path::Path, secret: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(secret)
}

/// Host-owned process launch configuration resolved from a signed module record.
/// The program and arguments are host policy; artifacts cannot select them.
#[derive(Clone, Debug)]
pub struct WorkerProcessConfig {
    pub launch: WorkerLaunch,
    pub expectation: WorkerExpectation,
    pub session_id: String,
    pub journal_limit: usize,
    pub max_response_body: usize,
}

pub trait WorkerProcessResolver: Send + Sync {
    fn resolve(&self, record: &ModuleRecord) -> Result<WorkerProcessConfig, String>;

    fn retire(&self, _record: &ModuleRecord) -> Result<(), String> {
        Ok(())
    }
}

impl<F> WorkerProcessResolver for F
where
    F: Fn(&ModuleRecord) -> Result<WorkerProcessConfig, String> + Send + Sync,
{
    fn resolve(&self, record: &ModuleRecord) -> Result<WorkerProcessConfig, String> {
        self(record)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ProcessRuntimeKey(ModuleId, Revision);

struct ActiveProcessRuntime {
    backend: WorkerRuntimeBackend<Arc<VerifiedUnixWorkerControl>>,
    target: Arc<dyn WorkerHttpTarget>,
    record: ModuleRecord,
    runtime_id: String,
    /// The pooled worker that holds this module.
    worker: String,
    control_socket: PathBuf,
}

/// Protean's mode name for a worker-process runtime.
pub const WORKER_MODE: &str = "worker";

/// Protean's `worker.modules-per-worker` default.
pub const DEFAULT_MODULES_PER_WORKER: usize = 128;

fn process_runtime_info(
    runtime_id: &str,
    scope: Option<String>,
    since_epoch_ms: u64,
    state: RuntimeState,
) -> RuntimeInfo {
    RuntimeInfo {
        runtime_id: runtime_id.to_owned(),
        mode: WORKER_MODE.into(),
        scope,
        state,
        since_epoch_ms,
        module_ids: vec![],
    }
}

/// Protean `acquireWorker`'s choice: the first worker, in spawn order, that is alive, has room
/// under `capacity`, does not already hold `module_id` (a hot swap lands on another worker) and,
/// under the auto-provisioning scope `boundary`, serves `scope`. `None` means spawn a new one.
fn choose_worker<'a>(
    workers: impl IntoIterator<Item = (&'a BTreeSet<ProcessRuntimeKey>, &'a Option<String>, bool)>,
    module_id: &ModuleId,
    scope: &Option<String>,
    capacity: usize,
    boundary: bool,
) -> Option<usize> {
    workers.into_iter().position(|(modules, worker_scope, alive)| {
        alive
            && modules.len() < capacity.max(1)
            && !modules.iter().any(|key| &key.0 == module_id)
            && (!boundary || worker_scope == scope)
    })
}

/// One worker process of the pool (Protean `WorkerProcessIsolation`'s pool entry).
struct PooledWorker {
    key: String,
    channel: Arc<Mutex<std::os::unix::net::UnixStream>>,
    /// The scope the worker was spawned for; it is the packing boundary while databases are
    /// auto-provisioned.
    scope: Option<String>,
    /// The modules loaded or loading here.
    modules: BTreeSet<ProcessRuntimeKey>,
    /// The process's runtime id, learned from the first module's handshake.
    runtime_id: Option<String>,
    since_epoch_ms: u64,
}

impl PooledWorker {
    fn runtime_id(&self) -> String {
        self.runtime_id.clone().unwrap_or_else(|| self.key.clone())
    }
}

/// Production process-backed `RuntimeBackend`. Modules are packed into pooled worker processes
/// as Protean packs them (`worker.modules-per-worker`, `worker.min-warm`): prepare picks the first
/// live worker with room that does not already hold the module (a hot swap lands elsewhere), or
/// spawns one, and loads the module there. Each module keeps its own control socket, handshake
/// (validated against the signed deployment record) and loopback listener; modules in one worker
/// share its process, and so its fate. Public requests remain host routed through
/// `WorkerHttpProxy`; a worker never owns the public listener.
#[cfg(unix)]
pub struct WorkerProcessRuntimeFactory<R: WorkerProcessResolver> {
    resolver: R,
    supervisor: Arc<WorkerSupervisor>,
    proxy: Arc<WorkerHttpProxy>,
    runtimes: Mutex<BTreeMap<ProcessRuntimeKey, ActiveProcessRuntime>>,
    workers: Mutex<Vec<PooledWorker>>,
    /// Workers being retired, reported as `RETIRING` until stopped.
    retiring: Mutex<BTreeMap<String, RuntimeInfo>>,
    next_worker: AtomicU64,
    /// `worker.modules-per-worker` (FUTURE): read at every placement.
    modules_per_worker: AtomicUsize,
    /// `worker.min-warm` (FUTURE): how many empty workers are kept instead of retired.
    min_warm: AtomicUsize,
    /// Under auto-provisioning a worker holds one scope's modules only.
    scope_boundary: AtomicBool,
}

#[cfg(unix)]
impl<R: WorkerProcessResolver> WorkerProcessRuntimeFactory<R> {
    pub fn new(resolver: R, proxy: Arc<WorkerHttpProxy>) -> Self {
        Self {
            resolver,
            supervisor: Arc::new(WorkerSupervisor::default()),
            proxy,
            runtimes: Mutex::new(BTreeMap::new()),
            workers: Mutex::new(Vec::new()),
            retiring: Mutex::new(BTreeMap::new()),
            next_worker: AtomicU64::new(1),
            modules_per_worker: AtomicUsize::new(DEFAULT_MODULES_PER_WORKER),
            min_warm: AtomicUsize::new(0),
            scope_boundary: AtomicBool::new(false),
        }
    }

    pub fn modules_per_worker(&self) -> usize {
        self.modules_per_worker.load(Ordering::SeqCst)
    }

    /// `worker.modules-per-worker`; values below 1 are taken as 1.
    pub fn set_modules_per_worker(&self, capacity: usize) {
        self.modules_per_worker.store(capacity.max(1), Ordering::SeqCst);
    }

    /// The effective `worker.min-warm`: always 0 under auto-provisioning, as in Protean.
    pub fn min_warm(&self) -> usize {
        if self.scope_boundary.load(Ordering::SeqCst) {
            0
        } else {
            self.min_warm.load(Ordering::SeqCst)
        }
    }

    pub fn configured_min_warm(&self) -> usize {
        self.min_warm.load(Ordering::SeqCst)
    }

    pub fn set_min_warm(&self, warm: usize) {
        self.min_warm.store(warm, Ordering::SeqCst);
    }

    /// Auto-provisioning: a worker only packs modules of the scope it was spawned for.
    pub fn set_scope_boundary(&self, on: bool) {
        self.scope_boundary.store(on, Ordering::SeqCst);
    }

    /// Stops every worker on host shutdown and returns how many were stopped.
    pub fn shutdown_workers(&self, grace: std::time::Duration) -> usize {
        if let Ok(mut workers) = self.workers.lock() {
            workers.clear();
        }
        let stopped = self.supervisor.shutdown_all(grace).len() + self.supervisor.shutdown_pool(grace);
        // The workers are gone; their modules' sockets and debug secrets go with them.
        if let Ok(runtimes) = self.runtimes.lock() {
            for runtime in runtimes.values() {
                remove_control_socket(&runtime.control_socket);
            }
        }
        stopped
    }

    pub fn proxy(&self) -> Arc<WorkerHttpProxy> {
        self.proxy.clone()
    }

    /// The runtimes still in service whose worker process exited on its own (Protean's worker exit
    /// callback for a worker that was not retiring), as their record and runtime id. Every module
    /// of a dead worker is listed: they share its fate.
    pub fn exited_runtimes(&self) -> Vec<(ModuleRecord, String)> {
        let Ok(runtimes) = self.runtimes.lock() else {
            return Vec::new();
        };
        runtimes
            .values()
            .filter(|runtime| self.supervisor.pool_exited(&runtime.worker))
            .map(|runtime| (runtime.record.clone(), runtime.runtime_id.clone()))
            .collect()
    }

    fn key(record: &ModuleRecord) -> ProcessRuntimeKey {
        ProcessRuntimeKey(record.module_id.clone(), record.revision.clone())
    }

    fn runtime_error(phase: &'static str, error: impl ToString) -> RuntimeError {
        RuntimeError {
            phase,
            message: error.to_string(),
        }
    }

    /// Protean `acquireWorker`: first fit in spawn order among live workers with room that do not
    /// hold this module (and, under auto-provisioning, serve its scope); otherwise a new worker.
    /// The module is reserved on the chosen worker. Returns the worker and whether it was spawned.
    fn acquire(
        &self,
        record: &ModuleRecord,
        launch: &WorkerLaunch,
    ) -> Result<(String, Arc<Mutex<std::os::unix::net::UnixStream>>, bool), String> {
        let capacity = self.modules_per_worker().max(1);
        let boundary = self.scope_boundary.load(Ordering::SeqCst);
        {
            let mut workers = self.workers.lock().map_err(|_| "worker pool lock poisoned")?;
            let alive: Vec<bool> = workers
                .iter()
                .map(|worker| !self.supervisor.pool_exited(&worker.key))
                .collect();
            if let Some(index) = choose_worker(
                workers
                    .iter()
                    .zip(&alive)
                    .map(|(worker, alive)| (&worker.modules, &worker.scope, *alive)),
                &record.module_id,
                &record.scope,
                capacity,
                boundary,
            ) {
                let worker = &mut workers[index];
                worker.modules.insert(Self::key(record));
                return Ok((worker.key.clone(), worker.channel.clone(), false));
            }
        }
        let number = self.next_worker.fetch_add(1, Ordering::SeqCst);
        let key = format!("pool-{}-{number}", std::process::id());
        let directory = launch
            .control_socket
            .parent()
            .ok_or("worker control socket has no directory")?;
        // Kept short: a Unix socket path has a small length limit.
        let pool_socket = directory.join(format!("w{number}.sock"));
        remove_control_socket(&pool_socket);
        self.supervisor
            .spawn_pool(&key, &launch.program, &launch.args, pool_socket.clone())
            .map_err(|error| error.to_string())?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let channel = loop {
            match std::os::unix::net::UnixStream::connect(&pool_socket) {
                Ok(channel) => break channel,
                Err(error) => {
                    if std::time::Instant::now() >= deadline || self.supervisor.pool_exited(&key) {
                        let _ = self.supervisor.stop_pool(&key);
                        return Err(format!("pooled worker did not open its channel: {error}"));
                    }
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
        };
        let _ = channel.set_read_timeout(Some(std::time::Duration::from_secs(120)));
        let channel = Arc::new(Mutex::new(channel));
        self.workers
            .lock()
            .map_err(|_| "worker pool lock poisoned")?
            .push(PooledWorker {
                key: key.clone(),
                channel: channel.clone(),
                scope: record.scope.clone(),
                modules: BTreeSet::from([Self::key(record)]),
                runtime_id: None,
                since_epoch_ms: protrus_core::epoch_millis_now(),
            });
        Ok((key, channel, true))
    }

    fn load(
        channel: &Mutex<std::os::unix::net::UnixStream>,
        spec: WorkerModuleSpec,
    ) -> Result<(), String> {
        let mut channel = channel.lock().map_err(|_| "worker pool channel poisoned")?;
        transport::write_frame(&mut *channel, &WorkerPoolCommand::Load { spec })
            .map_err(|error| format!("pooled worker load: {error}"))?;
        let reply: WorkerPoolReply = transport::read_frame(&mut *channel)
            .map_err(|error| format!("pooled worker load: {error}"))?;
        match reply.error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Takes a module off its worker and settles the worker: one left empty is retired when the
    /// module moved to another worker (a hot swap, regardless of `worker.min-warm`), when the
    /// prepare that spawned it failed, when it died, or when more empty workers than
    /// `worker.min-warm` would remain; otherwise it stays warm (Protean `retireOrKeepWarm`).
    fn release(&self, worker: &str, key: &ProcessRuntimeKey, force_retire: bool) -> Result<(), String> {
        let retire = {
            let Ok(mut workers) = self.workers.lock() else {
                return Err("worker pool lock poisoned".into());
            };
            let Some(index) = workers.iter().position(|candidate| candidate.key == worker) else {
                return Ok(());
            };
            workers[index].modules.remove(key);
            if !workers[index].modules.is_empty() {
                return Ok(());
            }
            let empty = workers.iter().filter(|candidate| candidate.modules.is_empty()).count();
            if force_retire || self.supervisor.pool_exited(worker) || empty > self.min_warm() {
                let retired = workers.remove(index);
                if let Ok(mut retiring) = self.retiring.lock() {
                    retiring.insert(
                        retired.key.clone(),
                        process_runtime_info(
                            &retired.runtime_id(),
                            retired.scope.clone(),
                            retired.since_epoch_ms,
                            RuntimeState::Retiring,
                        ),
                    );
                }
                true
            } else {
                false
            }
        };
        if !retire {
            return Ok(());
        }
        let stopped = if self.supervisor.pool_exited(worker) {
            let _ = self.supervisor.stop_pool(worker);
            Ok(())
        } else {
            self.supervisor
                .stop_pool(worker)
                .map(|_| ())
                .map_err(|error| error.to_string())
        };
        if let Ok(mut retiring) = self.retiring.lock() {
            retiring.remove(worker);
        }
        stopped
    }

    fn connect_worker(
        &self,
        config: &WorkerProcessConfig,
    ) -> Result<(Arc<VerifiedUnixWorkerControl>, SocketAddr, String), String> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut last_error;
        loop {
            match VerifiedUnixWorkerControl::connect_with_ready(
                &config.launch.control_socket,
                config.expectation.clone(),
                config.session_id.clone(),
                config.journal_limit,
            ) {
                Ok((control, ready)) => {
                    let address: SocketAddr = ready
                        .listening_endpoint
                        .parse()
                        .map_err(|error| format!("invalid worker listening endpoint: {error}"))?;
                    if !address.ip().is_loopback() {
                        return Err("worker listening endpoint must be loopback".into());
                    }
                    return Ok((Arc::new(control), address, ready.runtime_id));
                }
                Err(error) => last_error = error.to_string(),
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!("worker control handshake timed out: {last_error}"));
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
}

#[cfg(unix)]
impl<R: WorkerProcessResolver> RuntimeBackend for WorkerProcessRuntimeFactory<R> {
    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let config = self
            .resolver
            .resolve(record)
            .map_err(|error| Self::runtime_error("worker_resolve", error))?;
        let valid = config.launch.module_id == record.module_id
            && config.launch.revision == record.revision
            && config.launch.artifact_digest == record.artifact_digest
            && config.launch.component_digest.starts_with("sha256:")
            && config.launch.component_abi_version
                == config.expectation.required_component_abi_version
            && config.launch.granted_capabilities == config.expectation.granted_capabilities
            && config.launch.dependency_generations
                == config.expectation.resolved_dependency_generations
            && config.expectation.revision == record.revision
            && config.expectation.artifact_digest == record.artifact_digest
            && config.max_response_body > 0
            && config.journal_limit > 0;
        if !valid {
            return Err(Self::runtime_error(
                "worker_resolve",
                "worker launch does not match the requested module revision and artifact",
            ));
        }
        let key = Self::key(record);
        // Every load gets a fresh debug secret, so a module's channel dies with it.
        let secret = new_control_secret()
            .map_err(|error| Self::runtime_error("worker_spawn", error))?;
        let mut launch = config.launch.clone();
        let secret_file = control_secret_path(&launch.control_socket);
        let _ = std::fs::remove_file(&secret_file);
        write_secret_file(&secret_file, &secret)
            .map_err(|error| Self::runtime_error("worker_spawn", error))?;
        launch.control_secret_file = Some(secret_file);
        let (worker, channel, spawned) = self
            .acquire(record, &launch)
            .map_err(|error| Self::runtime_error("worker_spawn", error))?;
        let fail = |phase: &'static str, error: String| {
            let _ = self.release(&worker, &key, spawned);
            remove_control_socket(&launch.control_socket);
            Self::runtime_error(phase, error)
        };
        if let Err(error) = Self::load(&channel, launch.module_spec()) {
            return Err(fail("worker_load", error));
        }
        let (control, data_plane_address, runtime_id) = match self.connect_worker(&config) {
            Ok(control) => control,
            Err(error) => return Err(fail("worker_handshake", error)),
        };
        if let Ok(mut workers) = self.workers.lock()
            && let Some(pooled) = workers.iter_mut().find(|candidate| candidate.key == worker)
        {
            pooled.runtime_id.get_or_insert_with(|| runtime_id.clone());
        }
        let target =
            match LoopbackHttpWorkerTarget::new(data_plane_address, config.max_response_body) {
                Ok(target) => Arc::new(target.with_control_secret(&secret)) as Arc<dyn WorkerHttpTarget>,
                Err(error) => return Err(fail("worker_http_target", error.to_string())),
            };
        let backend = WorkerRuntimeBackend::new(control);
        if let Err(error) = backend.prepare(record) {
            drop(backend);
            let _ = self.release(&worker, &key, spawned);
            remove_control_socket(&launch.control_socket);
            return Err(error);
        }
        let mut runtimes = match self.runtimes.lock() {
            Ok(runtimes) => runtimes,
            Err(_) => return Err(fail("worker_runtime", "runtime map lock poisoned".into())),
        };
        runtimes.insert(
            key,
            ActiveProcessRuntime {
                backend,
                target,
                record: record.clone(),
                runtime_id,
                worker,
                control_socket: launch.control_socket,
            },
        );
        Ok(())
    }

    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let runtimes = self
            .runtimes
            .lock()
            .map_err(|_| Self::runtime_error("worker_runtime", "runtime map lock poisoned"))?;
        let runtime = runtimes.get(&Self::key(record)).ok_or_else(|| {
            Self::runtime_error("worker_verify", "worker runtime was not prepared")
        })?;
        runtime.backend.verify(record)
    }

    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let runtimes = self
            .runtimes
            .lock()
            .map_err(|_| Self::runtime_error("worker_runtime", "runtime map lock poisoned"))?;
        let runtime = runtimes.get(&Self::key(record)).ok_or_else(|| {
            Self::runtime_error("worker_activate", "worker runtime was not prepared")
        })?;
        runtime.backend.activate(record)?;
        self.proxy.register(
            record.module_id.clone(),
            record.revision.clone(),
            runtime.target.clone(),
        );
        Ok(())
    }

    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let key = Self::key(record);
        let (runtime, moved) = {
            let mut runtimes = self
                .runtimes
                .lock()
                .map_err(|_| Self::runtime_error("worker_runtime", "runtime map lock poisoned"))?;
            let runtime = runtimes.remove(&key);
            // Another revision of the module is serving: this stop ends a hot swap.
            let moved = runtimes.keys().any(|other| other.0 == record.module_id);
            (runtime, moved)
        };
        self.proxy.remove(&record.module_id, &record.revision);
        let Some(runtime) = runtime else {
            return self
                .resolver
                .retire(record)
                .map_err(|error| Self::runtime_error("worker_retire", error));
        };
        // A worker that already exited has nothing left to drain, as Protean's undeploy drops a
        // module whatever its worker's state; only a live worker's refusal fails the stop.
        let worker = runtime.worker.clone();
        let control_result = runtime.backend.drain_and_stop(record).or_else(|error| {
            if self.supervisor.pool_exited(&worker) {
                Ok(())
            } else {
                Err(error)
            }
        });
        // Ending the module's control session unloads it from the worker.
        let control_socket = runtime.control_socket.clone();
        drop(runtime);
        remove_control_socket(&control_socket);
        let process_result = self
            .release(&worker, &key, moved)
            .map_err(|error| Self::runtime_error("worker_stop", error));
        let retire_result = self
            .resolver
            .retire(record)
            .map_err(|error| Self::runtime_error("worker_retire", error));
        control_result.and(process_result).and(retire_result)
    }

    fn runtime_id(&self, record: &ModuleRecord) -> Option<String> {
        self.runtimes
            .lock()
            .ok()?
            .get(&Self::key(record))
            .map(|runtime| runtime.runtime_id.clone())
    }

    fn isolation_mode(&self) -> &'static str {
        WORKER_MODE
    }

    /// Every pooled worker, warm ones (holding nothing) included, and those being retired.
    fn runtimes(&self) -> Vec<RuntimeInfo> {
        let mut runtimes: Vec<_> = self
            .workers
            .lock()
            .map(|workers| {
                workers
                    .iter()
                    .map(|worker| {
                        process_runtime_info(
                            &worker.runtime_id(),
                            worker.scope.clone(),
                            worker.since_epoch_ms,
                            RuntimeState::Live,
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        if let Ok(retiring) = self.retiring.lock() {
            runtimes.extend(retiring.values().cloned());
        }
        runtimes
    }
}

#[cfg(unix)]
impl<R: WorkerProcessResolver> Drop for WorkerProcessRuntimeFactory<R> {
    fn drop(&mut self) {
        if let Ok(runtimes) = self.runtimes.get_mut() {
            for (key, runtime) in std::mem::take(runtimes) {
                self.proxy.remove(&key.0, &key.1);
                let _ = runtime.backend.drain_and_stop(&runtime.record);
                remove_control_socket(&runtime.control_socket);
            }
        }
        if let Ok(workers) = self.workers.get_mut() {
            for worker in std::mem::take(workers) {
                let _ = self.supervisor.stop_pool(&worker.key);
            }
        }
    }
}

impl WorkerSession {
    pub fn accept(
        hello: Hello,
        expectation: WorkerExpectation,
        session_id: impl Into<String>,
        journal_limit: usize,
    ) -> Result<(Self, HostAccept), ProtocolError> {
        if hello.protocol_version != expectation.protocol_version {
            return Err(ProtocolError::ProtocolVersion {
                expected: expectation.protocol_version,
                actual: hello.protocol_version,
            });
        }
        if hello.artifact_digest != expectation.artifact_digest {
            return Err(ProtocolError::ArtifactDigest);
        }
        if !hello
            .supported_component_abi_versions
            .contains(&expectation.required_component_abi_version)
        {
            return Err(ProtocolError::ComponentAbi(
                expectation.required_component_abi_version,
            ));
        }
        if let Some(capability) = expectation
            .granted_capabilities
            .iter()
            .find(|capability| !hello.supported_capabilities.contains(*capability))
        {
            return Err(ProtocolError::Capability(capability.clone()));
        }
        let session_id = session_id.into();
        let accept = HostAccept {
            protocol_version: expectation.protocol_version,
            session_id: session_id.clone(),
            revision: expectation.revision.clone(),
            granted_capabilities: expectation.granted_capabilities.clone(),
            nonce: hello.nonce,
        };
        Ok((
            Self {
                expectation,
                session_id,
                ready: None,
                journal: BTreeMap::new(),
                journal_order: VecDeque::new(),
                journal_limit,
            },
            accept,
        ))
    }

    pub fn mark_ready(&mut self, ready: Ready) -> Result<(), ProtocolError> {
        if ready.session_id != self.session_id {
            return Err(ProtocolError::SessionId);
        }
        if ready.observed_binding.artifact_digest != self.expectation.artifact_digest {
            return Err(ProtocolError::ArtifactDigest);
        }
        if ready.observed_binding.dependency_generations
            != self.expectation.resolved_dependency_generations
        {
            return Err(ProtocolError::DependencyBinding);
        }
        self.ready = Some(ready);
        Ok(())
    }

    pub fn ready(&self) -> Option<&Ready> {
        self.ready.as_ref()
    }

    pub fn execute(
        &mut self,
        command: MutationCommand,
        run: impl FnOnce(&MutationCommand) -> Result<MutationReply, ProtocolError>,
    ) -> Result<MutationReply, ProtocolError> {
        if self.ready.is_none() {
            return Err(ProtocolError::NotReady);
        }
        if command.revision != self.expectation.revision {
            return Err(ProtocolError::StaleRevision {
                expected: self.expectation.revision.0,
                actual: command.revision.0,
            });
        }
        if let Some((previous, reply)) = self.journal.get(&command.operation_id) {
            if previous != &command {
                return Err(ProtocolError::OperationConflict(command.operation_id));
            }
            return Ok(reply.clone());
        }
        let reply = run(&command)?;
        self.journal.insert(
            command.operation_id.clone(),
            (command.clone(), reply.clone()),
        );
        self.journal_order.push_back(command.operation_id);
        while self.journal_order.len() > self.journal_limit {
            if let Some(operation_id) = self.journal_order.pop_front() {
                self.journal.remove(&operation_id);
            }
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn packing_takes_the_first_worker_with_room_that_does_not_hold_the_module() {
        let key = |id: &str, revision: u64| {
            ProcessRuntimeKey(ModuleId::parse(id).unwrap(), Revision(revision))
        };
        let calc = BTreeSet::from([key("calc", 1)]);
        let full = BTreeSet::from([key("a", 1), key("b", 1)]);
        let empty = BTreeSet::new();
        let none: Option<String> = None;
        let tenant_a = Some("tenant-a".to_owned());
        let tenant_b = Some("tenant-b".to_owned());
        let echo = ModuleId::parse("echo").unwrap();
        let calc_id = ModuleId::parse("calc").unwrap();
        // First fit in spawn order.
        assert_eq!(
            choose_worker([(&calc, &none, true), (&empty, &none, true)], &echo, &none, 128, false),
            Some(0)
        );
        // A full worker (capacity 2) and a dead one are skipped; nothing fits: spawn.
        assert_eq!(
            choose_worker([(&full, &none, true), (&empty, &none, false)], &echo, &none, 2, false),
            None
        );
        // Capacity 1 is one module per worker.
        assert_eq!(choose_worker([(&calc, &none, true)], &echo, &none, 1, false), None);
        // A new revision never lands beside the old one (hot swap).
        assert_eq!(
            choose_worker([(&calc, &none, true), (&empty, &none, true)], &calc_id, &none, 128, false),
            Some(1)
        );
        // Under auto-provisioning the scope is the boundary.
        assert_eq!(
            choose_worker([(&calc, &tenant_a, true), (&empty, &tenant_b, true)], &echo, &tenant_b, 128, true),
            Some(1)
        );
        assert_eq!(
            choose_worker([(&calc, &tenant_a, true)], &echo, &tenant_b, 128, true),
            None
        );
        // Without it, scopes do not split the pool.
        assert_eq!(
            choose_worker([(&calc, &tenant_a, true)], &echo, &tenant_b, 128, false),
            Some(0)
        );
    }

    use super::*;

    #[test]
    fn worker_stream_frames_enforce_credit_sequence_eof_and_total_bytes() {
        let mut receiver = WorkerStreamFrameReceiver::new("invoke-1", 6).unwrap();
        assert!(
            !receiver
                .accept(
                    4,
                    WorkerStreamChunkFrame {
                        stream_id: "invoke-1".into(),
                        sequence: 0,
                        bytes: b"abcd".to_vec(),
                        eof: false,
                    }
                )
                .unwrap()
        );
        assert!(
            !receiver
                .accept(
                    4,
                    WorkerStreamChunkFrame {
                        stream_id: "invoke-1".into(),
                        sequence: 1,
                        bytes: b"ef".to_vec(),
                        eof: false,
                    }
                )
                .unwrap()
        );
        assert!(
            receiver
                .accept(
                    4,
                    WorkerStreamChunkFrame {
                        stream_id: "invoke-1".into(),
                        sequence: 2,
                        bytes: Vec::new(),
                        eof: true,
                    }
                )
                .unwrap()
        );
        assert!(
            receiver
                .accept(
                    4,
                    WorkerStreamChunkFrame {
                        stream_id: "invoke-1".into(),
                        sequence: 3,
                        bytes: Vec::new(),
                        eof: true,
                    }
                )
                .is_err()
        );
    }

    #[test]
    fn worker_stream_frames_reject_oversize_out_of_order_and_wrong_stream() {
        let mut receiver = WorkerStreamFrameReceiver::new("invoke-1", 32 * 1024).unwrap();
        assert!(
            receiver
                .accept(
                    1,
                    WorkerStreamChunkFrame {
                        stream_id: "invoke-1".into(),
                        sequence: 0,
                        bytes: vec![0; MAX_WORKER_STREAM_CHUNK_BYTES + 1],
                        eof: false,
                    }
                )
                .is_err()
        );
        assert!(
            receiver
                .accept(
                    4,
                    WorkerStreamChunkFrame {
                        stream_id: "other".into(),
                        sequence: 0,
                        bytes: vec![],
                        eof: false,
                    }
                )
                .is_err()
        );
        assert!(
            receiver
                .accept(
                    4,
                    WorkerStreamChunkFrame {
                        stream_id: "invoke-1".into(),
                        sequence: 1,
                        bytes: vec![],
                        eof: false,
                    }
                )
                .is_err()
        );
    }

    #[test]
    fn proxy_forwards_method_body_and_safe_headers_to_the_exact_revision() {
        struct Echo;
        impl WorkerHttpTarget for Echo {
            fn call(
                &self,
                request: WorkerHttpRequest,
            ) -> Result<WorkerHttpResponse, WorkerHttpError> {
                assert_eq!(request.method, "POST");
                assert_eq!(request.path, "/worker/echo");
                assert_eq!(request.query.as_deref(), Some("mode=full"));
                assert_eq!(request.headers.get("x-demo"), Some(&vec!["abc".into()]));
                assert!(!request.headers.contains_key("connection"));
                assert_eq!(request.body, b"hello");
                Ok(WorkerHttpResponse {
                    status: 200,
                    headers: BTreeMap::from([
                        ("content-type".into(), vec!["text/plain".into()]),
                        ("connection".into(), vec!["close".into()]),
                    ]),
                    body: b"echo:hello".to_vec(),
                })
            }
        }

        let proxy = WorkerHttpProxy::default();
        let id = ModuleId::parse("worker-module").unwrap();
        proxy.register(id.clone(), Revision(7), Arc::new(Echo));
        let response = proxy
            .forward(
                &id,
                &Revision(7),
                WorkerHttpRequest {
                    method: "POST".into(),
                    path: "/worker/echo".into(),
                    query: Some("mode=full".into()),
                    headers: BTreeMap::from([
                        ("x-demo".into(), vec!["abc".into()]),
                        ("connection".into(), vec!["keep-alive".into()]),
                    ]),
                    body: b"hello".to_vec(),
                },
            )
            .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"echo:hello");
        assert!(!response.headers.contains_key("connection"));
        assert_eq!(
            proxy.forward(
                &id,
                &Revision(8),
                WorkerHttpRequest {
                    method: "GET".into(),
                    path: "/worker/echo".into(),
                    query: None,
                    headers: BTreeMap::new(),
                    body: vec![],
                },
            ),
            Err(WorkerHttpError::Unavailable)
        );
    }

    #[test]
    fn proxy_records_a_reported_guest_trap_and_never_forwards_the_header() {
        struct Trapped(String);
        impl WorkerHttpTarget for Trapped {
            fn call(&self, _: WorkerHttpRequest) -> Result<WorkerHttpResponse, WorkerHttpError> {
                Ok(WorkerHttpResponse {
                    status: 500,
                    headers: BTreeMap::from([(GUEST_TRAP_HEADER.into(), vec![self.0.clone()])]),
                    body: vec![],
                })
            }
        }
        let frame = |index: usize| GuestFrame {
            index,
            module: Some("guest".into()),
            function: format!("f{index}"),
            offset: Some(index * 4),
            file: Some("lib.rs".into()),
            line: Some(index as u32),
        };
        let request = || WorkerHttpRequest {
            method: "GET".into(),
            path: "/worker/boom".into(),
            query: None,
            headers: BTreeMap::new(),
            body: vec![],
        };
        let id = ModuleId::parse("worker-module").unwrap();
        let report = encode_guest_trap(
            "wasm trap: wasm `unreachable` instruction executed",
            &[frame(0), frame(1)],
        );

        // Without a trap store the header is still removed.
        let proxy = WorkerHttpProxy::default();
        proxy.register(id.clone(), Revision(3), Arc::new(Trapped(report.clone())));
        let response = proxy.forward(&id, &Revision(3), request()).unwrap();
        assert_eq!(response.status, 500);
        assert!(!response.headers.contains_key(GUEST_TRAP_HEADER));

        let traps = Arc::new(TrapStore::new(8));
        proxy.record_traps_into(traps.clone());
        let response = proxy.forward(&id, &Revision(3), request()).unwrap();
        assert!(!response.headers.contains_key(GUEST_TRAP_HEADER));
        let recorded = traps.recent(Some("worker-module"), 0, 10);
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].revision, 3);
        assert_eq!(
            recorded[0].trap,
            "wasm trap: wasm `unreachable` instruction executed"
        );
        assert_eq!(recorded[0].frames, vec![frame(0), frame(1)]);

        // A malformed report is dropped, not recorded.
        proxy.register(
            id.clone(),
            Revision(4),
            Arc::new(Trapped("not base64!".into())),
        );
        let response = proxy.forward(&id, &Revision(4), request()).unwrap();
        assert!(!response.headers.contains_key(GUEST_TRAP_HEADER));
        assert_eq!(traps.recent(None, 0, 10).len(), 1);
    }

    #[test]
    fn a_guest_trap_report_fits_the_header_bound_keeping_inner_frames() {
        let frames: Vec<GuestFrame> = (0..500)
            .map(|index| GuestFrame {
                index,
                module: Some("guest".into()),
                function: format!("a_long_function_name_{index}"),
                offset: Some(index),
                file: Some("lib.rs".into()),
                line: Some(index as u32),
            })
            .collect();
        let encoded = encode_guest_trap("wasm trap: out of bounds memory access", &frames);
        assert!(encoded.len() <= MAX_GUEST_TRAP_HEADER_BYTES);
        let (trap, kept) = decode_guest_trap(&encoded).unwrap();
        assert_eq!(trap, "wasm trap: out of bounds memory access");
        assert!(!kept.is_empty() && kept.len() < frames.len());
        assert_eq!(kept[..], frames[..kept.len()]);
    }

    #[test]
    fn proxy_rejects_unbounded_or_injected_requests_before_target_lookup() {
        let proxy = WorkerHttpProxy::default();
        let id = ModuleId::parse("worker-module").unwrap();
        let request = WorkerHttpRequest {
            method: "GET".into(),
            path: "/worker\n/injected".into(),
            query: None,
            headers: BTreeMap::new(),
            body: vec![],
        };
        assert_eq!(
            proxy.forward(&id, &Revision(1), request),
            Err(WorkerHttpError::InvalidRequest)
        );
        let request = WorkerHttpRequest {
            method: "POST".into(),
            path: "/worker/upload".into(),
            query: None,
            headers: BTreeMap::new(),
            body: vec![0; MAX_PROXY_BODY_BYTES + 1],
        };
        assert_eq!(
            proxy.forward(&id, &Revision(1), request),
            Err(WorkerHttpError::BodyTooLarge)
        );
        let request = WorkerHttpRequest {
            method: "GET".into(),
            path: "/worker".into(),
            query: Some("safe=1\r\ninjected=true".into()),
            headers: BTreeMap::new(),
            body: vec![],
        };
        assert_eq!(
            proxy.forward(&id, &Revision(1), request),
            Err(WorkerHttpError::InvalidRequest)
        );
        let request = WorkerHttpRequest {
            method: "GET".into(),
            path: "/worker".into(),
            query: None,
            headers: BTreeMap::from([("x-demo".into(), vec!["ok\r\ninjected: yes".into()])]),
            body: vec![],
        };
        assert_eq!(
            proxy.forward(&id, &Revision(1), request),
            Err(WorkerHttpError::InvalidRequest)
        );
    }

    #[test]
    fn proxy_enforces_bounded_and_well_formed_target_responses() {
        struct InvalidResponse;
        impl WorkerHttpTarget for InvalidResponse {
            fn call(&self, _: WorkerHttpRequest) -> Result<WorkerHttpResponse, WorkerHttpError> {
                Ok(WorkerHttpResponse {
                    status: 200,
                    headers: BTreeMap::from([(
                        "x-demo".into(),
                        vec!["ok\r\ninjected: yes".into()],
                    )]),
                    body: vec![],
                })
            }
        }
        struct OversizedResponse;
        impl WorkerHttpTarget for OversizedResponse {
            fn call(&self, _: WorkerHttpRequest) -> Result<WorkerHttpResponse, WorkerHttpError> {
                Ok(WorkerHttpResponse {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: vec![0; MAX_PROXY_BODY_BYTES + 1],
                })
            }
        }

        let proxy = WorkerHttpProxy::default();
        let id = ModuleId::parse("worker-module").unwrap();
        let request = || WorkerHttpRequest {
            method: "GET".into(),
            path: "/worker".into(),
            query: None,
            headers: BTreeMap::new(),
            body: vec![],
        };
        proxy.register(id.clone(), Revision(1), Arc::new(InvalidResponse));
        assert!(matches!(
            proxy.forward(&id, &Revision(1), request()),
            Err(WorkerHttpError::Target(_))
        ));
        proxy.register(id.clone(), Revision(2), Arc::new(OversizedResponse));
        assert_eq!(
            proxy.forward(&id, &Revision(2), request()),
            Err(WorkerHttpError::BodyTooLarge)
        );
    }

    #[test]
    fn a_debug_command_is_signed_with_the_control_secret_and_needs_one() {
        use std::{net::TcpListener, thread};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let unsigned = LoopbackHttpWorkerTarget::new(address, 1024).unwrap();
        assert_eq!(
            unsigned.debug(&serde_json::json!({}), std::time::Duration::from_secs(1)),
            Err(WorkerHttpError::Unavailable),
            "a target without a control secret has no debug channel"
        );
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut bytes = [0; 512];
            while !request.ends_with(b"}") {
                let count = stream.read(&mut bytes).unwrap();
                request.extend_from_slice(&bytes[..count]);
            }
            let request = String::from_utf8(request).unwrap();
            let (head, body) = request.split_once("\r\n\r\n").unwrap();
            let header = |name: &str| {
                head.lines()
                    .find_map(|line| line.strip_prefix(&format!("{name}: ")))
                    .unwrap()
                    .to_owned()
            };
            assert!(head.starts_with("POST /__admin/debug HTTP/1.1\r\n"));
            let timestamp: u64 = header("X-Protean-Bridge-Ts").parse().unwrap();
            let nonce = header("X-Protean-Bridge-Nonce");
            assert_eq!(
                header("X-Protean-Bridge-Sig"),
                admin_signature(b"secret", timestamp, &nonce, body.as_bytes())
            );
            assert_eq!(body, r#"{"op":"current","sessionId":"wasm-1"}"#);
            let reply = br#"{"missing":true}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                reply.len()
            )
            .unwrap();
            stream.write_all(reply).unwrap();
        });
        let signed = unsigned.with_control_secret(b"secret");
        assert_eq!(
            signed.debug(
                &serde_json::json!({"op": "current", "sessionId": "wasm-1"}),
                std::time::Duration::from_secs(5)
            ),
            Ok(serde_json::json!({"missing": true}))
        );
        server.join().unwrap();
    }

    #[test]
    fn loopback_target_uses_real_http_without_becoming_an_egress_client() {
        use std::{net::TcpListener, thread};

        assert!(LoopbackHttpWorkerTarget::new("192.0.2.10:8080".parse().unwrap(), 1024).is_err());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut bytes = [0; 512];
            loop {
                let count = stream.read(&mut bytes).unwrap();
                request.extend_from_slice(&bytes[..count]);
                if request.windows(4).any(|window| window == b"\r\n\r\n")
                    && request.ends_with(b"hello")
                {
                    break;
                }
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("POST /echo?via=host HTTP/1.1\r\n"));
            assert!(request.contains("x-demo: yes\r\n"));
            assert!(request.ends_with("\r\n\r\nhello"));
            stream
                .write_all(
                    b"HTTP/1.1 201 Created\r\nContent-Length: 10\r\nX-Worker: ready\r\n\r\nworker:ok!",
                )
                .unwrap();
        });
        let target = LoopbackHttpWorkerTarget::new(address, 1024).unwrap();
        let response = target
            .call(WorkerHttpRequest {
                method: "POST".into(),
                path: "/echo".into(),
                query: Some("via=host".into()),
                headers: BTreeMap::from([("x-demo".into(), vec!["yes".into()])]),
                body: b"hello".to_vec(),
            })
            .unwrap();
        assert_eq!(response.status, 201);
        assert_eq!(response.headers["x-worker"], ["ready"]);
        assert_eq!(response.body, b"worker:ok!");
        server.join().unwrap();
    }

    #[test]
    fn bridge_frames_enforce_named_service_and_bounded_bytes() {
        let call = BridgeCall {
            operation_id: "op-1".into(),
            service: "echo".into(),
            version: "1".into(),
            input: b"hello".to_vec(),
        };
        call.validate().unwrap();
        let reply = BridgeReply {
            operation_id: call.operation_id.clone(),
            output: Some(b"hello".to_vec()),
            error_code: None,
            error_message: None,
        };
        reply.validate().unwrap();
        assert_eq!(
            BridgeCall {
                input: vec![0; MAX_BRIDGE_INPUT_BYTES + 1],
                ..call
            }
            .validate(),
            Err(ProtocolError::BridgeInputTooLarge(
                MAX_BRIDGE_INPUT_BYTES + 1
            ))
        );
    }

    #[test]
    fn bridge_reply_cannot_mix_success_and_error() {
        let reply = BridgeReply {
            operation_id: "op-1".into(),
            output: Some(vec![]),
            error_code: Some("failed".into()),
            error_message: Some("failure".into()),
        };
        assert_eq!(reply.validate(), Err(ProtocolError::BridgeShape));
        assert_eq!(
            (BridgeReply {
                operation_id: "op-1".into(),
                output: None,
                error_code: Some(String::new()),
                error_message: Some("failure".into()),
            })
            .validate(),
            Err(ProtocolError::BridgeShape)
        );
    }

    #[test]
    fn bridge_registry_routes_exact_service_and_returns_stable_failures() {
        struct Echo;
        impl WorkerBridgeService for Echo {
            fn call(&self, input: &[u8]) -> Result<Vec<u8>, BridgeServiceFailure> {
                Ok(input.to_vec())
            }
        }

        let mut registry = WorkerBridgeRegistry::default();
        registry.register("echo", "1", Arc::new(Echo)).unwrap();
        let reply = registry
            .dispatch(BridgeCall {
                operation_id: "op-1".into(),
                service: "echo".into(),
                version: "1".into(),
                input: b"hello".to_vec(),
            })
            .unwrap();
        assert_eq!(reply.output, Some(b"hello".to_vec()));

        let missing = registry
            .dispatch(BridgeCall {
                operation_id: "op-2".into(),
                service: "echo".into(),
                version: "2".into(),
                input: vec![],
            })
            .unwrap();
        assert_eq!(missing.error_code.as_deref(), Some("not_found"));

        struct Failing;
        impl WorkerBridgeService for Failing {
            fn call(&self, _input: &[u8]) -> Result<Vec<u8>, BridgeServiceFailure> {
                Err(BridgeServiceFailure {
                    code: "backend_failed".into(),
                    message: "backend unavailable".into(),
                })
            }
        }
        registry.register("fail", "1", Arc::new(Failing)).unwrap();
        let failed = registry
            .dispatch(BridgeCall {
                operation_id: "op-3".into(),
                service: "fail".into(),
                version: "1".into(),
                input: vec![],
            })
            .unwrap();
        assert_eq!(failed.error_code.as_deref(), Some("backend_failed"));

        struct Large;
        impl WorkerBridgeService for Large {
            fn call(&self, _input: &[u8]) -> Result<Vec<u8>, BridgeServiceFailure> {
                Ok(vec![0; MAX_BRIDGE_OUTPUT_BYTES + 1])
            }
        }
        registry.register("large", "1", Arc::new(Large)).unwrap();
        let oversized = registry
            .dispatch(BridgeCall {
                operation_id: "op-4".into(),
                service: "large".into(),
                version: "1".into(),
                input: vec![],
            })
            .unwrap();
        assert_eq!(oversized.error_code.as_deref(), Some("quota_exceeded"));
        oversized.validate().unwrap();
    }

    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    static SOCKET_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

    fn hello() -> Hello {
        Hello {
            protocol_version: PROTOCOL_VERSION,
            worker_build_digest: "sha256:worker".into(),
            runtime_id: "runtime-1".into(),
            supported_component_abi_versions: BTreeSet::from([1]),
            supported_capabilities: BTreeSet::from(["net.read".into()]),
            artifact_digest: "sha256:artifact".into(),
            resolved_dependency_generations: vec![GenerationId("sha256:library".into())],
            nonce: vec![1, 2, 3],
        }
    }

    fn expectation() -> WorkerExpectation {
        WorkerExpectation {
            protocol_version: PROTOCOL_VERSION,
            artifact_digest: "sha256:artifact".into(),
            required_component_abi_version: 1,
            granted_capabilities: BTreeSet::from(["net.read".into()]),
            resolved_dependency_generations: vec![GenerationId("sha256:library".into())],
            revision: Revision(7),
        }
    }

    fn ready(session_id: &str) -> Ready {
        Ready {
            session_id: session_id.into(),
            runtime_id: "runtime-1".into(),
            listening_endpoint: "127.0.0.1:8080".into(),
            observed_binding: ObservedBinding {
                artifact_digest: "sha256:artifact".into(),
                dependency_generations: vec![GenerationId("sha256:library".into())],
            },
        }
    }

    fn command(operation_id: &str, revision: u64) -> MutationCommand {
        MutationCommand {
            operation_id: operation_id.into(),
            module_id: ModuleId::parse("worker-module").unwrap(),
            revision: Revision(revision),
            kind: MutationKind::Prepare,
        }
    }

    fn record() -> ModuleRecord {
        ModuleRecord {
            module_id: ModuleId::parse("worker-module").unwrap(),
            revision: Revision(7),
            scope: None,
            artifact_digest: "sha256:artifact".into(),
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: protrus_core::DesiredState::Active,
            observed_state: ObservedState::Absent,
        }
    }

    #[derive(Default)]
    struct RecordingControl(Mutex<Vec<MutationKind>>);

    impl WorkerControl for RecordingControl {
        fn mutate(&self, command: MutationCommand) -> Result<MutationReply, ProtocolError> {
            self.0.lock().unwrap().push(command.kind);
            Ok(MutationReply {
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
        }
    }

    #[cfg(unix)]
    fn launch(revision: u64, output: PathBuf) -> WorkerLaunch {
        WorkerLaunch {
            module_id: ModuleId::parse("worker-module").unwrap(),
            revision: Revision(revision),
            program: "/bin/sh".into(),
            args: vec![
                "-c".into(),
                "printf '%s|%s|%s' \"$PROTRUS_TEST_SECRET\" \"$PROTRUS_WORKER_CONTROL_SOCKET\" \"$PROTRUS_WORKER_ARTIFACT_DIRECTORY\" > \"$1\"".into(),
                "protrus-worker-test".into(),
                output.to_string_lossy().into_owned(),
            ],
            control_socket: "/private/protrus.sock".into(),
            artifact_directory: "/private/artifacts".into(),
            artifact_digest: "sha256:fixture".into(),
            component_digest: "sha256:fixture".into(),
            component_abi_version: 1,
            granted_capabilities: BTreeSet::new(),
            dependency_generations: Vec::new(),
            database_scope: None,
            database_credential_file: None,
            shared_lib_directory: None,
            control_secret_file: None,
            libraries: Vec::new(),
            bridge_socket: None,
        }
    }

    #[test]
    fn handshake_rejects_mismatched_artifact_before_ready() {
        let mut hello = hello();
        hello.artifact_digest = "sha256:wrong".into();
        assert!(matches!(
            WorkerSession::accept(hello, expectation(), "session-1", 8),
            Err(ProtocolError::ArtifactDigest)
        ));
    }

    #[test]
    fn runtime_backend_dispatches_only_private_lifecycle_commands() {
        let control = RecordingControl::default();
        let backend = WorkerRuntimeBackend::new(&control);
        let record = record();
        backend.prepare(&record).unwrap();
        backend.verify(&record).unwrap();
        backend.activate(&record).unwrap();
        backend.drain_and_stop(&record).unwrap();
        assert_eq!(
            *control.0.lock().unwrap(),
            [
                MutationKind::Prepare,
                MutationKind::Verify,
                MutationKind::Activate,
                MutationKind::Stop,
            ]
        );
    }

    #[test]
    fn runtime_backend_forwards_bridge_calls_to_the_authenticated_control() {
        #[derive(Default)]
        struct BridgeControl;
        impl WorkerControl for BridgeControl {
            fn mutate(&self, command: MutationCommand) -> Result<MutationReply, ProtocolError> {
                Ok(MutationReply {
                    operation_id: command.operation_id,
                    observed_state: ObservedState::Active,
                    retryable: false,
                    outcome: "ok".into(),
                })
            }
        }
        impl WorkerBridgeControl for BridgeControl {
            fn bridge(&self, call: BridgeCall) -> Result<BridgeReply, ProtocolError> {
                Ok(BridgeReply {
                    operation_id: call.operation_id,
                    output: Some(call.input),
                    error_code: None,
                    error_message: None,
                })
            }
        }

        let backend = WorkerRuntimeBackend::new(BridgeControl);
        let reply = backend
            .bridge(BridgeCall {
                operation_id: "backend-bridge-1".into(),
                service: "echo".into(),
                version: "1".into(),
                input: b"hello".to_vec(),
            })
            .unwrap();
        assert_eq!(reply.output, Some(b"hello".to_vec()));
    }

    #[test]
    fn mutation_retry_executes_once_after_ready() {
        let (mut session, accept) =
            WorkerSession::accept(hello(), expectation(), "session-1", 8).unwrap();
        session.mark_ready(ready(&accept.session_id)).unwrap();
        let calls = AtomicUsize::new(0);
        let first = session
            .execute(command("prepare-1", 7), |_| {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(MutationReply {
                    operation_id: "prepare-1".into(),
                    observed_state: ObservedState::Preparing,
                    retryable: false,
                    outcome: "prepared".into(),
                })
            })
            .unwrap();
        let retry = session
            .execute(command("prepare-1", 7), |_| {
                panic!("cached reply must be used")
            })
            .unwrap();
        assert_eq!(first, retry);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn operation_id_cannot_be_reused_for_another_mutation() {
        let (mut session, accept) =
            WorkerSession::accept(hello(), expectation(), "session-1", 8).unwrap();
        session.mark_ready(ready(&accept.session_id)).unwrap();
        session
            .execute(command("operation-1", 7), |_| {
                Ok(MutationReply {
                    operation_id: "operation-1".into(),
                    observed_state: ObservedState::Preparing,
                    retryable: false,
                    outcome: "prepared".into(),
                })
            })
            .unwrap();
        let mut conflicting = command("operation-1", 7);
        conflicting.kind = MutationKind::Activate;
        assert_eq!(
            session.execute(conflicting, |_| unreachable!()),
            Err(ProtocolError::OperationConflict("operation-1".into()))
        );
    }

    #[test]
    fn worker_agent_executes_a_mutation_id_only_once() {
        let agent = WorkerAgent::new(WorkerIdentity {
            hello: hello(),
            observed_binding: ObservedBinding {
                artifact_digest: "sha256:artifact".into(),
                dependency_generations: vec![GenerationId("sha256:library".into())],
            },
            listening_endpoint: "127.0.0.1:8080".into(),
        });
        let calls = AtomicUsize::new(0);
        let first = agent
            .execute_once(command("agent-operation", 7), |_| {
                calls.fetch_add(1, Ordering::Relaxed);
                MutationReply {
                    operation_id: "agent-operation".into(),
                    observed_state: ObservedState::Preparing,
                    retryable: false,
                    outcome: "prepared".into(),
                }
            })
            .unwrap();
        assert_eq!(
            agent
                .execute_once(command("agent-operation", 7), |_| {
                    panic!("cached worker reply must be used")
                })
                .unwrap(),
            first
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn restart_backoff_caps_delay_and_stops_crash_loops() {
        let mut backoff = RestartBackoff::new(RestartPolicy {
            max_consecutive_failures: 3,
            base_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(25),
        });
        assert_eq!(backoff.record_failure().unwrap(), Duration::from_millis(10));
        assert_eq!(backoff.record_failure().unwrap(), Duration::from_millis(20));
        assert_eq!(backoff.record_failure().unwrap(), Duration::from_millis(25));
        assert!(matches!(
            backoff.record_failure(),
            Err(SupervisorError::CrashLoop { failures: 3 })
        ));
        backoff.record_success();
        assert_eq!(backoff.record_failure().unwrap(), Duration::from_millis(10));
    }

    #[test]
    fn worker_agent_rejects_a_forged_accept_nonce() {
        use std::io::{Cursor, Read, Write};

        struct ScriptedStream {
            input: Cursor<Vec<u8>>,
            output: Vec<u8>,
        }
        impl Read for ScriptedStream {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                self.input.read(buffer)
            }
        }
        impl Write for ScriptedStream {
            fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
                self.output.extend_from_slice(buffer);
                Ok(buffer.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let mut input = vec![];
        transport::write_frame(
            &mut input,
            &HostAccept {
                protocol_version: PROTOCOL_VERSION,
                session_id: "session-1".into(),
                revision: Revision(7),
                granted_capabilities: BTreeSet::from(["net.read".into()]),
                nonce: vec![9],
            },
        )
        .unwrap();
        let mut stream = ScriptedStream {
            input: Cursor::new(input),
            output: vec![],
        };
        let agent = WorkerAgent::new(WorkerIdentity {
            hello: hello(),
            observed_binding: ObservedBinding {
                artifact_digest: "sha256:artifact".into(),
                dependency_generations: vec![GenerationId("sha256:library".into())],
            },
            listening_endpoint: "127.0.0.1:8080".into(),
        });
        assert!(matches!(
            agent.serve_one(&mut stream, |_| unreachable!()),
            Err(WorkerAgentError::Protocol(ProtocolError::Nonce))
        ));
    }

    #[test]
    fn worker_agent_round_trips_a_validated_bridge_call() {
        use std::io::{Cursor, Read, Write};
        struct ScriptedStream {
            input: Cursor<Vec<u8>>,
            output: Vec<u8>,
        }
        impl Read for ScriptedStream {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                self.input.read(buffer)
            }
        }
        impl Write for ScriptedStream {
            fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
                self.output.extend_from_slice(buffer);
                Ok(buffer.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut input = vec![];
        transport::write_frame(
            &mut input,
            &HostAccept {
                protocol_version: PROTOCOL_VERSION,
                session_id: "session-1".into(),
                revision: Revision(7),
                granted_capabilities: BTreeSet::new(),
                nonce: vec![1, 2, 3],
            },
        )
        .unwrap();
        transport::write_frame(
            &mut input,
            &BridgeCall {
                operation_id: "bridge-1".into(),
                service: "echo".into(),
                version: "1".into(),
                input: b"hello".to_vec(),
            },
        )
        .unwrap();
        let mut stream = ScriptedStream {
            input: Cursor::new(input),
            output: vec![],
        };
        WorkerAgent::new(WorkerIdentity {
            hello: hello(),
            observed_binding: ObservedBinding {
                artifact_digest: "sha256:artifact".into(),
                dependency_generations: vec![],
            },
            listening_endpoint: "127.0.0.1:8080".into(),
        })
        .serve_bridge_one(&mut stream, |call| BridgeReply {
            operation_id: call.operation_id,
            output: Some(call.input),
            error_code: None,
            error_message: None,
        })
        .unwrap();
        let mut output = Cursor::new(stream.output);
        let _: Hello = transport::read_frame(&mut output).unwrap();
        let _: Ready = transport::read_frame(&mut output).unwrap();
        let reply: BridgeReply = transport::read_frame(&mut output).unwrap();
        assert_eq!(reply.output, Some(b"hello".to_vec()));
    }

    #[test]
    fn ready_requires_the_issued_session_and_dependency_binding() {
        let (mut session, accept) =
            WorkerSession::accept(hello(), expectation(), "session-1", 8).unwrap();
        let mut wrong_session = ready("other-session");
        assert_eq!(
            session.mark_ready(wrong_session.clone()),
            Err(ProtocolError::SessionId)
        );
        wrong_session.session_id = accept.session_id;
        wrong_session.observed_binding.dependency_generations = vec![];
        assert_eq!(
            session.mark_ready(wrong_session),
            Err(ProtocolError::DependencyBinding)
        );
        session.mark_ready(ready("session-1")).unwrap();
    }

    #[test]
    fn stale_revision_is_fenced_after_ready() {
        let (mut session, accept) =
            WorkerSession::accept(hello(), expectation(), "session-1", 8).unwrap();
        session.mark_ready(ready(&accept.session_id)).unwrap();
        assert_eq!(
            session.execute(command("stale", 6), |_| unreachable!()),
            Err(ProtocolError::StaleRevision {
                expected: 7,
                actual: 6,
            })
        );
    }

    #[cfg(unix)]
    #[test]
    fn unix_socket_round_trips_a_private_control_frame() {
        use std::{
            os::unix::net::{UnixListener, UnixStream},
            thread,
        };

        let sequence = SOCKET_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "protrus-worker-control-{}-{sequence}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let received: Hello = transport::read_frame(&mut stream).unwrap();
            transport::write_frame(
                &mut stream,
                &HostAccept {
                    protocol_version: received.protocol_version,
                    session_id: "private-session".into(),
                    revision: Revision(7),
                    granted_capabilities: BTreeSet::from(["net.read".into()]),
                    nonce: received.nonce,
                },
            )
            .unwrap();
        });
        let mut client = UnixStream::connect(&path).unwrap();
        transport::write_frame(&mut client, &hello()).unwrap();
        let accepted: HostAccept = transport::read_frame(&mut client).unwrap();
        assert_eq!(accepted.session_id, "private-session");
        server.join().unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn unix_worker_control_returns_the_worker_lifecycle_reply() {
        use std::{os::unix::net::UnixListener, thread};

        let sequence = SOCKET_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "protrus-worker-client-{}-{sequence}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let command: MutationCommand = transport::read_frame(&mut stream).unwrap();
            assert_eq!(command.kind, MutationKind::Activate);
            transport::write_frame(
                &mut stream,
                &MutationReply {
                    operation_id: command.operation_id,
                    observed_state: ObservedState::Active,
                    retryable: false,
                    outcome: "active".into(),
                },
            )
            .unwrap();
        });
        let control = UnixWorkerControl {
            stream: Mutex::new(std::os::unix::net::UnixStream::connect(&path).unwrap()),
        };
        let reply = control
            .mutate(MutationCommand {
                operation_id: "activate-7".into(),
                module_id: ModuleId::parse("worker-module").unwrap(),
                revision: Revision(7),
                kind: MutationKind::Activate,
            })
            .unwrap();
        assert_eq!(reply.observed_state, ObservedState::Active);
        server.join().unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn verified_unix_control_handshakes_before_mutation() {
        use std::{os::unix::net::UnixListener, thread};

        let sequence = SOCKET_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "protrus-worker-verified-{}-{sequence}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            transport::write_frame(&mut stream, &hello()).unwrap();
            let accept: HostAccept = transport::read_frame(&mut stream).unwrap();
            transport::write_frame(&mut stream, &ready(&accept.session_id)).unwrap();
            let command: MutationCommand = transport::read_frame(&mut stream).unwrap();
            transport::write_frame(
                &mut stream,
                &MutationReply {
                    operation_id: command.operation_id,
                    observed_state: ObservedState::Preparing,
                    retryable: false,
                    outcome: "prepared".into(),
                },
            )
            .unwrap();
        });
        let control =
            VerifiedUnixWorkerControl::connect(&path, expectation(), "session-1", 8).unwrap();
        let reply = control.mutate(command("prepare-7", 7)).unwrap();
        assert_eq!(reply.observed_state, ObservedState::Preparing);
        server.join().unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn worker_agent_serves_a_verified_control_client() {
        use std::{os::unix::net::UnixListener, thread};

        let sequence = SOCKET_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "protrus-worker-agent-{}-{sequence}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            WorkerAgent::new(WorkerIdentity {
                hello: hello(),
                observed_binding: ObservedBinding {
                    artifact_digest: "sha256:artifact".into(),
                    dependency_generations: vec![GenerationId("sha256:library".into())],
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
        {
            let control =
                VerifiedUnixWorkerControl::connect(&path, expectation(), "session-1", 8).unwrap();
            let backend = WorkerRuntimeBackend::new(&control);
            let record = record();
            backend.prepare(&record).unwrap();
            backend.verify(&record).unwrap();
            backend.activate(&record).unwrap();
            backend.drain_and_stop(&record).unwrap();
        }
        server.join().unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn supervisor_reaps_an_unexpected_worker_exit() {
        let supervisor = WorkerSupervisor::default();
        let module_id = ModuleId::parse("worker-module").unwrap();
        supervisor
            .spawn(
                WorkerLaunch {
                    module_id: module_id.clone(),
                    revision: Revision(1),
                    program: "/bin/sh".into(),
                    args: vec!["-c".into(), "exit 0".into()],
                    control_socket: "/private/protrus.sock".into(),
                    artifact_directory: "/private/artifacts".into(),
                    artifact_digest: "sha256:fixture".into(),
                    component_digest: "sha256:fixture".into(),
                    component_abi_version: 1,
                    granted_capabilities: BTreeSet::new(),
                    dependency_generations: Vec::new(),
                    database_scope: None,
                    database_credential_file: None,
                    shared_lib_directory: None,
                    control_secret_file: None,
                    libraries: Vec::new(),
                    bridge_socket: None,
                },
                "runtime-exited",
            )
            .unwrap();
        let mut reaped = vec![];
        for _ in 0..100 {
            reaped = supervisor.reap_exited().unwrap();
            if !reaped.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(reaped.len(), 1);
        assert_eq!(reaped[0].runtime_id, "runtime-exited");
        assert!(supervisor.status(&module_id).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn supervisor_clears_inherited_environment_and_fences_stale_revisions() {
        let sequence = SOCKET_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let output = std::env::temp_dir().join(format!(
            "protrus-worker-supervisor-{}-{sequence}.txt",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&output);
        let supervisor = WorkerSupervisor::default();
        let status = supervisor
            .spawn(launch(2, output.clone()), "runtime-2")
            .unwrap();
        assert_eq!(status.revision, Revision(2));
        assert!(matches!(
            supervisor.spawn(launch(1, output.clone()), "runtime-1"),
            Err(SupervisorError::StaleRevision { .. })
        ));
        let expected_environment = "|/private/protrus.sock|/private/artifacts";
        for _ in 0..100 {
            if std::fs::read_to_string(&output).ok().as_deref() == Some(expected_environment) {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            std::fs::read_to_string(&output).unwrap(),
            expected_environment
        );
        let _exit = supervisor
            .stop(&ModuleId::parse("worker-module").unwrap())
            .unwrap();
        std::fs::remove_file(output).unwrap();
    }

    #[cfg(unix)]
    #[cfg(unix)]
    #[test]
    fn shutdown_terms_each_worker_and_kills_one_that_outlives_the_grace() {
        use std::os::unix::process::ExitStatusExt;
        let supervisor = WorkerSupervisor::default();
        let script = |revision: u64, module: &str, body: &str| {
            let mut launch = launch(revision, PathBuf::from("/dev/null"));
            launch.module_id = ModuleId::parse(module).unwrap();
            launch.args = vec!["-c".into(), body.into()];
            launch.control_socket = std::env::temp_dir().join(format!(
                "protrus-shutdown-{}-{module}.sock",
                std::process::id()
            ));
            launch
        };
        supervisor
            .spawn(script(1, "polite", "exec sleep 30"), "runtime-polite")
            .unwrap();
        supervisor
            .spawn(
                script(1, "stubborn", "trap '' TERM; while :; do sleep 1; done"),
                "runtime-stubborn",
            )
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));

        let started = std::time::Instant::now();
        let mut stopped = supervisor.shutdown_all(std::time::Duration::from_millis(300));
        let elapsed = started.elapsed();
        stopped.sort_by(|a, b| a.0.module_id.as_str().cmp(b.0.module_id.as_str()));

        let signals: Vec<_> = stopped
            .iter()
            .map(|(status, exit)| (status.module_id.as_str().to_owned(), exit.signal()))
            .collect();
        assert_eq!(
            signals,
            [
                ("polite".to_owned(), Some(libc::SIGTERM)),
                ("stubborn".to_owned(), Some(libc::SIGKILL)),
            ]
        );
        assert!(elapsed >= std::time::Duration::from_millis(300), "{elapsed:?}");
        assert!(elapsed < std::time::Duration::from_secs(5), "{elapsed:?}");
        assert!(supervisor.status(&ModuleId::parse("polite").unwrap()).is_none());

        // Zero grace kills at once.
        supervisor
            .spawn(script(2, "polite", "exec sleep 30"), "runtime-polite")
            .unwrap();
        let stopped = supervisor.shutdown_all(std::time::Duration::ZERO);
        assert_eq!(stopped[0].1.signal(), Some(libc::SIGKILL));
    }

    #[test]
    fn supervisor_tells_a_worker_that_exited_on_its_own_from_a_running_one() {
        let sequence = SOCKET_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let output = std::env::temp_dir().join(format!(
            "protrus-worker-exited-{}-{sequence}.txt",
            std::process::id()
        ));
        let module = ModuleId::parse("worker-module").unwrap();
        let supervisor = WorkerSupervisor::default();
        // This worker writes its output and exits at once, as a crashed worker is gone.
        supervisor
            .spawn(launch(1, output.clone()), "runtime-1")
            .unwrap();
        let mut running = launch(2, output.clone());
        running.args = vec!["-c".into(), "sleep 30".into()];
        supervisor.spawn(running, "runtime-2").unwrap();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !supervisor.has_exited(&module, &Revision(1)) {
            assert!(
                std::time::Instant::now() < deadline,
                "the worker did not exit"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(!supervisor.has_exited(&module, &Revision(2)));
        assert!(
            !supervisor.has_exited(&module, &Revision(3)),
            "unknown revision"
        );
        supervisor.stop(&module).unwrap();
        let _ = supervisor.stop_revision(&module, &Revision(1));
        let _ = std::fs::remove_file(output);
    }

    #[test]
    fn supervisor_keeps_previous_revision_alive_until_candidate_is_stopped() {
        let sequence = SOCKET_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let first = std::env::temp_dir().join(format!(
            "protrus-worker-revision-1-{}-{sequence}.txt",
            std::process::id()
        ));
        let second = std::env::temp_dir().join(format!(
            "protrus-worker-revision-2-{}-{sequence}.txt",
            std::process::id()
        ));
        let supervisor = WorkerSupervisor::default();
        supervisor
            .spawn(launch(1, first.clone()), "runtime-1")
            .unwrap();
        supervisor
            .spawn(launch(2, second.clone()), "runtime-2")
            .unwrap();
        assert_eq!(
            supervisor
                .status(&ModuleId::parse("worker-module").unwrap())
                .unwrap()
                .revision,
            Revision(2)
        );

        supervisor
            .stop_revision(&ModuleId::parse("worker-module").unwrap(), &Revision(2))
            .unwrap();
        assert_eq!(
            supervisor
                .status(&ModuleId::parse("worker-module").unwrap())
                .unwrap()
                .revision,
            Revision(1)
        );
        supervisor
            .stop(&ModuleId::parse("worker-module").unwrap())
            .unwrap();
        let _ = std::fs::remove_file(first);
        let _ = std::fs::remove_file(second);
    }
}
