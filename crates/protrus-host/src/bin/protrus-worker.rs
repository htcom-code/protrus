use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    http::{
        HeaderMap, Request, StatusCode,
        header::{HeaderName, HeaderValue},
    },
    response::Response,
    routing::{any, get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac, digest::KeyInit};
use protrus_core::{GenerationId, ModuleId, ObservedBinding, ObservedState, Revision};
use protrus_runtime_wasm::{
    async_component_host::{
        AsyncBridgeCapability, AsyncBridgeService, AsyncDatabaseCapability, AsyncStreamBridgeRegistry,
        AsyncStreamBridgeService, BRIDGE_ROUTER, BridgeFuture,
        DebugAttach, StreamProducerFuture, invoke_component_http_async_reporting,
        invoke_component_http_stream_async_reporting,
    },
    debug_session::{DebugSessions, WorkerDebugCommand, serve_worker_debug},
    shared_lib::LinkedSharedLib,
    component_host::{BridgeFailure, BridgeLimits, HttpLimits, HttpRequest},
    request_db::DbPolicy,
    stream::{DEFAULT_STREAM_TOTAL_BYTES, StreamFailure, StreamProducer},
};
use protrus_runtime_worker::{
    GUEST_TRAP_HEADER, Hello, MutationCommand, MutationKind, MutationReply, PROTOCOL_VERSION,
    BridgeCall, BridgeReply, WORKER_BRIDGE_SOCKET_ENV, WORKER_LIBRARIES_ENV, WORKER_POOL_SOCKET_ENV, WorkerAgent, WorkerIdentity, WorkerLibrary,
    WorkerModuleSpec, WorkerPoolCommand, WorkerPoolReply, WorkerStreamChunkFrame, WorkerStreamCloseFrame,
    WorkerStreamCloseReply, WorkerStreamFrameReceiver, WorkerStreamOpenFrame,
    WorkerStreamOpenReply, WorkerStreamReadFrame, WorkerStreamReadReply, WorkerStreamSessionAccept,
    WorkerStreamSessionHello, encode_guest_trap, transport,
};
use protrus_store_sqlx::PostgresExecutor;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    net::TcpListener,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, Ordering},
        mpsc,
    },
    time::Duration,
};

struct RemoteStreamBridge {
    socket: Arc<Mutex<std::os::unix::net::UnixStream>>,
    module_id: ModuleId,
    revision: Revision,
    artifact_digest: String,
}

impl AsyncStreamBridgeService for RemoteStreamBridge {
    fn open(&self, service: &str, version: &str, input: &[u8]) -> StreamProducerFuture<'_> {
        let socket = self.socket.clone();
        let module_id = self.module_id.clone();
        let revision = self.revision.clone();
        let artifact_digest = self.artifact_digest.clone();
        let service = service.to_owned();
        let version = version.to_owned();
        let input = input.to_vec();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut random = [0_u8; 16];
                getrandom::fill(&mut random).map_err(|error| BridgeFailure {
                    code: "random_failed".into(),
                    message: error.to_string(),
                })?;
                let stream_id = hex(&random);
                let mut guard = socket.lock().map_err(|_| BridgeFailure {
                    code: "stream_lock".into(),
                    message: "stream socket lock poisoned".into(),
                })?;
                transport::write_frame(
                    &mut *guard,
                    &WorkerStreamOpenFrame {
                        stream_id: stream_id.clone(),
                        module_id,
                        revision,
                        artifact_digest,
                        service,
                        version,
                        input,
                    },
                )
                .map_err(|error| BridgeFailure {
                    code: "stream_transport".into(),
                    message: error.to_string(),
                })?;
                let reply: WorkerStreamOpenReply =
                    transport::read_frame(&mut *guard).map_err(|error| BridgeFailure {
                        code: "stream_transport".into(),
                        message: error.to_string(),
                    })?;
                if reply.stream_id != stream_id || !reply.accepted {
                    return Err(BridgeFailure {
                        code: reply.error_code.unwrap_or_else(|| "stream_rejected".into()),
                        message: reply
                            .error_message
                            .unwrap_or_else(|| "host rejected stream".into()),
                    });
                }
                let receiver =
                    WorkerStreamFrameReceiver::new(stream_id.clone(), DEFAULT_STREAM_TOTAL_BYTES)
                        .map_err(|error| BridgeFailure {
                        code: "stream_protocol".into(),
                        message: error.to_string(),
                    })?;
                drop(guard);
                Ok(Box::new(RemoteStreamProducer {
                    socket,
                    stream_id,
                    receiver,
                    closed: false,
                }) as Box<dyn StreamProducer>)
            })
            .await
            .map_err(|error| BridgeFailure {
                code: "stream_task".into(),
                message: error.to_string(),
            })?
        })
    }
}

struct RemoteStreamProducer {
    socket: Arc<Mutex<std::os::unix::net::UnixStream>>,
    stream_id: String,
    receiver: WorkerStreamFrameReceiver,
    closed: bool,
}

impl StreamProducer for RemoteStreamProducer {
    fn read(&mut self, credit: usize) -> Result<Option<Vec<u8>>, StreamFailure> {
        let credit = u32::try_from(credit).map_err(|_| StreamFailure {
            code: "invalid_credit",
            message: "stream credit exceeds protocol limit".into(),
        })?;
        let mut socket = self.socket.lock().map_err(|_| StreamFailure {
            code: "stream_lock",
            message: "stream socket lock poisoned".into(),
        })?;
        transport::write_frame(
            &mut *socket,
            &WorkerStreamReadFrame {
                stream_id: self.stream_id.clone(),
                credit,
            },
        )
        .map_err(|error| StreamFailure {
            code: "stream_transport",
            message: error.to_string(),
        })?;
        let reply: WorkerStreamReadReply =
            transport::read_frame(&mut *socket).map_err(|error| StreamFailure {
                code: "stream_transport",
                message: error.to_string(),
            })?;
        if reply.stream_id != self.stream_id {
            return Err(StreamFailure {
                code: "stream_protocol",
                message: "stream identity mismatch".into(),
            });
        }
        if reply.error_code.is_some() || reply.error_message.is_some() {
            return Err(StreamFailure {
                code: "remote_error",
                message: reply
                    .error_message
                    .unwrap_or_else(|| "host reported a stream error".into()),
            });
        }
        let frame = WorkerStreamChunkFrame {
            stream_id: reply.stream_id,
            sequence: reply.sequence,
            bytes: reply.bytes,
            eof: reply.eof,
        };
        let eof = self
            .receiver
            .accept(credit, frame.clone())
            .map_err(|error| StreamFailure {
                code: "stream_protocol",
                message: error.to_string(),
            })?;
        if eof { Ok(None) } else { Ok(Some(frame.bytes)) }
    }

    fn close(&mut self) -> Result<(), StreamFailure> {
        if self.closed {
            return Ok(());
        }
        let mut socket = self.socket.lock().map_err(|_| StreamFailure {
            code: "stream_lock",
            message: "stream socket lock poisoned".into(),
        })?;
        transport::write_frame(
            &mut *socket,
            &WorkerStreamCloseFrame {
                stream_id: self.stream_id.clone(),
            },
        )
        .map_err(|error| StreamFailure {
            code: "stream_transport",
            message: error.to_string(),
        })?;
        let reply: WorkerStreamCloseReply =
            transport::read_frame(&mut *socket).map_err(|error| StreamFailure {
                code: "stream_transport",
                message: error.to_string(),
            })?;
        if reply.stream_id != self.stream_id || !reply.closed {
            return Err(StreamFailure {
                code: "stream_protocol",
                message: "host did not close stream".into(),
            });
        }
        self.closed = true;
        Ok(())
    }
}

/// Forwards the module's `bridge.call`s to the host's bridge socket, one at a time.
struct RemoteBridge {
    socket: Arc<Mutex<std::os::unix::net::UnixStream>>,
    next: std::sync::atomic::AtomicU64,
}

impl AsyncBridgeService for RemoteBridge {
    fn call(&self, _input: &[u8]) -> BridgeFuture<'_> {
        Box::pin(async {
            Err(BridgeFailure {
                code: "not_found".into(),
                message: "bridge service/version is not registered".into(),
            })
        })
    }

    fn call_named<'a>(&'a self, service: &'a str, version: &'a str, input: &'a [u8]) -> BridgeFuture<'a> {
        let call = BridgeCall {
            operation_id: format!("bridge-{}", self.next.fetch_add(1, Ordering::Relaxed)),
            service: service.to_owned(),
            version: version.to_owned(),
            input: input.to_vec(),
        };
        let socket = self.socket.clone();
        Box::pin(async move {
            let unavailable = |message: String| BridgeFailure {
                code: "unavailable".into(),
                message,
            };
            let reply = tokio::task::spawn_blocking(move || -> Result<BridgeReply, String> {
                let mut socket = socket.lock().map_err(|_| "bridge socket poisoned".to_owned())?;
                transport::write_frame(&mut *socket, &call).map_err(|error| error.to_string())?;
                let reply: BridgeReply =
                    transport::read_frame(&mut *socket).map_err(|error| error.to_string())?;
                if reply.operation_id != call.operation_id {
                    return Err("bridge reply names another call".into());
                }
                Ok(reply)
            })
            .await
            .map_err(|error| unavailable(error.to_string()))?
            .map_err(unavailable)?;
            match (reply.output, reply.error_code) {
                (Some(output), None) => Ok(output),
                (_, Some(code)) => Err(BridgeFailure {
                    code,
                    message: reply.error_message.unwrap_or_default(),
                }),
                (None, None) => Err(unavailable("empty bridge reply".into())),
            }
        })
    }
}

const MAX_HTTP_BODY: usize = 1024 * 1024;
const MAX_ADMIN_BODY: usize = 64 * 1024;
const STATE_ABSENT: u8 = 0;
const STATE_PREPARING: u8 = 1;
const STATE_ACTIVE: u8 = 2;

#[derive(Deserialize)]
struct WorkerDatabaseCredentials {
    scope: String,
    url: String,
    username: String,
    password: String,
}

#[derive(Clone)]
struct WorkerHttpState {
    module_id: ModuleId,
    revision: Revision,
    component: Arc<[u8]>,
    shared_libs: Arc<[LinkedSharedLib]>,
    component_abi_version: u32,
    active: Arc<AtomicBool>,
    database: Option<AsyncDatabaseCapability>,
    /// The host services the module reaches over the RPC bridge.
    bridge: Option<AsyncBridgeCapability>,
    stream_bridges: AsyncStreamBridgeRegistry,
    admin: Option<Arc<WorkerAdminState>>,
    /// The debug channel's signer; set whenever the host gave the worker a control secret.
    admin_auth: Option<Arc<AdminAuth>>,
    /// This worker's interactive debug sessions (design 17 §5.4).
    debug: Arc<DebugSessions>,
}

/// Verifies an admin request's `X-Protean-Bridge-*` signature with the control secret.
struct AdminAuth {
    secret: Vec<u8>,
    nonces: std::sync::Mutex<BTreeMap<String, u64>>,
}

struct WorkerAdminState {
    auth: Arc<AdminAuth>,
    module_id: ModuleId,
    revision: Revision,
    lifecycle: Arc<AtomicU8>,
    active: Arc<AtomicBool>,
}

impl AdminAuth {
    fn verify(&self, headers: &HeaderMap, body: &[u8]) -> bool {
        let Some(timestamp) = headers
            .get("X-Protean-Bridge-Ts")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
        else {
            return false;
        };
        let Some(nonce) = headers
            .get("X-Protean-Bridge-Nonce")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty() && value.len() <= 128)
        else {
            return false;
        };
        let Some(signature) = headers
            .get("X-Protean-Bridge-Sig")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| STANDARD.decode(value).ok())
        else {
            return false;
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |duration| duration.as_millis() as u64);
        if now.abs_diff(timestamp) > 30_000 {
            return false;
        }
        let mut mac = match Hmac::<sha2::Sha256>::new_from_slice(&self.secret) {
            Ok(mac) => mac,
            Err(_) => return false,
        };
        mac.update(format!("{timestamp}\n{nonce}\n").as_bytes());
        mac.update(body);
        if mac.verify_slice(&signature).is_err() {
            return false;
        }
        let Ok(mut nonces) = self.nonces.lock() else {
            return false;
        };
        nonces.retain(|_, expiry| *expiry >= now);
        if nonces.contains_key(nonce) {
            return false;
        }
        nonces.insert(nonce.to_owned(), now.saturating_add(30_000));
        true
    }
}

impl WorkerAdminState {
    fn mutate(&self, command: MutationCommand) -> MutationReply {
        let (observed_state, outcome) =
            if command.module_id != self.module_id || command.revision != self.revision {
                (ObservedState::Degraded, "worker identity mismatch")
            } else {
                match command.kind {
                    MutationKind::Prepare => {
                        self.lifecycle.store(STATE_PREPARING, Ordering::Release);
                        self.active.store(false, Ordering::Release);
                        (ObservedState::Preparing, "prepared")
                    }
                    MutationKind::Verify
                        if self.lifecycle.load(Ordering::Acquire) == STATE_PREPARING =>
                    {
                        (ObservedState::Preparing, "verified")
                    }
                    MutationKind::Activate
                        if self.lifecycle.load(Ordering::Acquire) == STATE_PREPARING =>
                    {
                        self.lifecycle.store(STATE_ACTIVE, Ordering::Release);
                        self.active.store(true, Ordering::Release);
                        (ObservedState::Active, "active")
                    }
                    MutationKind::Drain => {
                        self.lifecycle.store(STATE_PREPARING, Ordering::Release);
                        self.active.store(false, Ordering::Release);
                        (ObservedState::Draining, "draining")
                    }
                    MutationKind::Stop => {
                        self.lifecycle.store(STATE_ABSENT, Ordering::Release);
                        self.active.store(false, Ordering::Release);
                        (ObservedState::Absent, "stopped")
                    }
                    _ => (ObservedState::Degraded, "invalid lifecycle order"),
                }
            };
        MutationReply {
            operation_id: command.operation_id,
            observed_state,
            retryable: false,
            outcome: outcome.into(),
        }
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    // An empty pooled worker loads the modules the host sends it (Protean packing).
    if let Some(pool_socket) = env::var_os(WORKER_POOL_SOCKET_ENV) {
        return serve_pool(PathBuf::from(pool_socket)).await;
    }
    let spec = spec_from_env()?;
    let http_port = env::var("PROTRUS_WORKER_HTTP_PORT")
        .ok()
        .map(|value| value.parse::<u16>())
        .transpose()?;
    let module = prepare_module(spec, http_port, new_runtime_id()?, false)?;
    tokio::select! {
        result = module.serve() => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}

/// The single module a worker started with no pool socket serves, from its environment.
fn spec_from_env() -> Result<WorkerModuleSpec, BoxError> {
    let control_socket = env_path("PROTRUS_WORKER_CONTROL_SOCKET")?;
    Ok(WorkerModuleSpec {
        module_id: ModuleId::parse(env_required("PROTRUS_WORKER_MODULE_ID")?)?,
        revision: Revision(env_required("PROTRUS_WORKER_REVISION")?.parse()?),
        stream_socket: env::var_os("PROTRUS_WORKER_STREAM_SOCKET")
            .map(PathBuf::from)
            .unwrap_or_else(|| control_socket.with_extension("streams.sock")),
        control_socket,
        artifact_directory: env_path("PROTRUS_WORKER_ARTIFACT_DIRECTORY")?,
        artifact_digest: env_required("PROTRUS_WORKER_ARTIFACT_DIGEST")?,
        component_digest: env_required("PROTRUS_WORKER_COMPONENT_DIGEST")?,
        component_abi_version: env_required("PROTRUS_WORKER_COMPONENT_ABI_VERSION")?.parse()?,
        granted_capabilities: serde_json::from_str(&env_required(
            "PROTRUS_WORKER_GRANTED_CAPABILITIES",
        )?)?,
        dependency_generations: serde_json::from_str(&env_required(
            "PROTRUS_WORKER_DEPENDENCY_GENERATIONS",
        )?)?,
        database_scope: env::var("PROTRUS_WORKER_DATABASE_SCOPE").ok(),
        database_credential_file: env::var_os("PROTRUS_WORKER_DATABASE_CREDENTIAL_FILE")
            .map(PathBuf::from),
        shared_lib_directory: env::var_os("PROTRUS_WORKER_SHARED_LIB_DIRECTORY").map(PathBuf::from),
        control_secret_file: env::var_os("PROTRUS_WORKER_CONTROL_SECRET_FILE").map(PathBuf::from),
        bridge_socket: env::var_os(WORKER_BRIDGE_SOCKET_ENV).map(PathBuf::from),
        libraries: match env::var(WORKER_LIBRARIES_ENV) {
            Ok(libraries) => serde_json::from_str(&libraries)?,
            Err(_) => Vec::new(),
        },
    })
}

/// This process's runtime id; every module a pooled worker loads reports it.
fn new_runtime_id() -> Result<String, BoxError> {
    let mut nonce = [0_u8; 8];
    getrandom::fill(&mut nonce)?;
    Ok(format!("worker-{}-{}", std::process::id(), hex(&nonce)))
}

/// A pooled worker: listens on `pool_socket` for the host's one connection and loads each module
/// it sends, then runs until the host closes the channel (retire or host exit).
async fn serve_pool(pool_socket: PathBuf) -> Result<(), BoxError> {
    let listener = bind_control_socket(&pool_socket)?;
    let runtime_id = new_runtime_id()?;
    let handle = tokio::runtime::Handle::current();
    let channel = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let _entered = handle.enter();
        let (mut stream, _) = listener.accept().map_err(|error| error.to_string())?;
        loop {
            let command: WorkerPoolCommand = match transport::read_frame(&mut stream) {
                Ok(command) => command,
                Err(transport::TransportError::Io(error))
                    if error.kind() == std::io::ErrorKind::UnexpectedEof =>
                {
                    return Ok(());
                }
                Err(error) => return Err(error.to_string()),
            };
            let reply = match command {
                WorkerPoolCommand::Load { spec } => {
                    match prepare_module(spec, None, runtime_id.clone(), true) {
                        Ok(module) => {
                            handle.spawn(async move {
                                let _ = module.serve().await;
                            });
                            WorkerPoolReply { error: None }
                        }
                        Err(error) => WorkerPoolReply {
                            error: Some(error.to_string()),
                        },
                    }
                }
            };
            transport::write_frame(&mut stream, &reply).map_err(|error| error.to_string())?;
        }
    });
    let result = tokio::select! {
        result = channel => result.map_err(|error| error.to_string()).and_then(|result| result),
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    let _ = std::fs::remove_file(&pool_socket);
    result.map_err(Into::into)
}

/// One module brought up and ready for the host's control connection.
struct PreparedModule {
    app: Router,
    http_listener: TcpListener,
    /// The control session's end, for a module controlled over its socket.
    control_done: Option<mpsc::Receiver<Result<(), String>>>,
    /// A pooled module removes its control socket when it ends.
    pooled_socket: Option<PathBuf>,
}

impl PreparedModule {
    /// Serves the module's requests until its control session ends (a container serves until
    /// the process stops).
    async fn serve(self) -> Result<(), BoxError> {
        let bound = tokio::net::TcpListener::from_std(self.http_listener)?;
        let server = axum::serve(bound, self.app);
        let result = match self.control_done {
            None => server.await.map_err(Into::into),
            Some(done) => tokio::select! {
                result = server => result.map_err(Into::into),
                result = tokio::task::spawn_blocking(move || done.recv()) => match result? {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(error)) => Err(error.into()),
                    Err(_) => Err("worker control session ended unexpectedly".into()),
                },
            },
        };
        if let Some(socket) = self.pooled_socket {
            let _ = std::fs::remove_file(socket);
        }
        result
    }
}

/// Validates and loads one module and binds its control socket and loopback listener; the
/// returned module is served by `PreparedModule::serve`.
fn prepare_module(
    spec: WorkerModuleSpec,
    http_port: Option<u16>,
    runtime_id: String,
    pooled: bool,
) -> Result<PreparedModule, BoxError> {
    let WorkerModuleSpec {
        module_id,
        revision,
        control_socket,
        stream_socket,
        artifact_directory,
        artifact_digest,
        component_digest: expected_component_digest,
        component_abi_version,
        granted_capabilities,
        dependency_generations,
        database_scope,
        database_credential_file,
        shared_lib_directory,
        control_secret_file,
        libraries,
        bridge_socket,
    } = spec;
    // A container reads the mounted control secret; a process worker, the debug secret file the
    // host wrote for this module (design 17 §5.4).
    let secret_file = control_secret_file
        .unwrap_or_else(|| PathBuf::from("/etc/protrus/control-secret"));
    let admin_secret = match std::fs::read(&secret_file) {
        Ok(secret) if !secret.is_empty() => Some(secret),
        Ok(_) => return Err("worker control secret file is empty".into()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && http_port.is_none() => None,
        Err(error) => return Err(error.into()),
    };
    let database_credentials = match database_credential_file {
        Some(path) => {
            let credentials: WorkerDatabaseCredentials =
                serde_json::from_slice(&std::fs::read(path)?)?;
            if Some(credentials.scope.as_str()) != database_scope.as_deref()
                || credentials.url.is_empty()
                || credentials.username.is_empty()
                || credentials.username != credentials.scope
                || credentials.password.is_empty()
            {
                return Err("worker database credential scope or fields are invalid".into());
            }
            Some(credentials)
        }
        None => None,
    };
    let has_db_capability = granted_capabilities.contains("db");
    if has_db_capability && database_credentials.is_none() {
        return Err("worker db capability requires a scoped credential document".into());
    }
    let database = if has_db_capability {
        let credentials =
            database_credentials.expect("db capability credential presence was checked above");
        let mut options: PgConnectOptions = credentials.url.parse()?;
        options = options
            .username(&credentials.username)
            .password(&credentials.password);
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_lazy_with(options);
        let executor = Arc::new(PostgresExecutor::new(BTreeMap::from([(
            credentials.scope.clone(),
            pool,
        )])));
        Some(AsyncDatabaseCapability::new(
            executor,
            DbPolicy {
                allowed_scopes: BTreeSet::from([credentials.scope]),
                ..DbPolicy::default()
            },
        ))
    } else {
        None
    };
    let component_bytes = std::fs::read(artifact_directory.join("component.wasm"))?;
    let actual_component_digest = format!("sha256:{}", hex(&Sha256::digest(&component_bytes)));
    if actual_component_digest != expected_component_digest {
        return Err("materialized component digest does not match the signed artifact".into());
    }
    let component: Arc<[u8]> = component_bytes.into();
    // Protean's RPC bridge: the module's `bridge.call`s go to the host over a private socket.
    let bridge = match bridge_socket {
        Some(path) => {
            let socket = std::os::unix::net::UnixStream::connect(path)?;
            socket.set_read_timeout(Some(Duration::from_secs(30)))?;
            socket.set_write_timeout(Some(Duration::from_secs(5)))?;
            Some(AsyncBridgeCapability {
                service: BRIDGE_ROUTER.into(),
                version: BRIDGE_ROUTER.into(),
                handler: Arc::new(RemoteBridge {
                    socket: Arc::new(Mutex::new(socket)),
                    next: std::sync::atomic::AtomicU64::new(1),
                }),
                limits: BridgeLimits::default(),
            })
        }
        None => None,
    };
    // LIBRARY modules link first, then shared libs, as on the host (design 01 §6).
    let mut linked = linked_libraries(&libraries, &dependency_generations)?;
    linked.extend(shared_libs(shared_lib_directory, &dependency_generations)?);
    let shared_libs: Arc<[LinkedSharedLib]> = linked.into();
    match component_abi_version {
        1 => protrus_runtime_wasm::async_component_host::preflight_async_component_linked(
            &component,
            &shared_libs,
        ),
        2 => protrus_runtime_wasm::async_component_host::preflight_http_stream_component_linked(
            &component,
            &shared_libs,
        ),
        other => Err(format!("unsupported component ABI version {other}")),
    }
    .map_err(|error| format!("worker component preflight failed: {error}"))?;
    let stream_bridges = if component_abi_version == 2 {
        let mut socket = std::os::unix::net::UnixStream::connect(&stream_socket)?;
        socket.set_read_timeout(Some(Duration::from_secs(32)))?;
        socket.set_write_timeout(Some(Duration::from_secs(5)))?;
        transport::write_frame(
            &mut socket,
            &WorkerStreamSessionHello {
                module_id: module_id.clone(),
                revision: revision.clone(),
                artifact_digest: artifact_digest.clone(),
            },
        )?;
        let accepted: WorkerStreamSessionAccept = transport::read_frame(&mut socket)?;
        if !accepted.accepted {
            return Err(accepted
                .error_message
                .unwrap_or_else(|| "host rejected stream session".into())
                .into());
        }
        let registry = AsyncStreamBridgeRegistry::default();
        registry
            .register_forwarder(Arc::new(RemoteStreamBridge {
                socket: Arc::new(Mutex::new(socket)),
                module_id: module_id.clone(),
                revision: revision.clone(),
                artifact_digest: artifact_digest.clone(),
            }))
            .map_err(|error| error.to_string())?;
        registry
    } else {
        AsyncStreamBridgeRegistry::default()
    };

    let bind_address = match http_port {
        Some(port) => std::net::SocketAddr::from(([0, 0, 0, 0], port)),
        None => std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
    };
    let http_listener = TcpListener::bind(bind_address)?;
    http_listener.set_nonblocking(true)?;
    let endpoint = http_listener.local_addr()?;
    let endpoint_text = endpoint.to_string();
    let control_listener = if http_port.is_none() {
        Some(bind_control_socket(&control_socket)?)
    } else {
        None
    };
    let mut nonce = [0_u8; 32];
    getrandom::fill(&mut nonce)?;
    let identity = WorkerIdentity {
        hello: Hello {
            protocol_version: PROTOCOL_VERSION,
            worker_build_digest: format!("protrus-runtime-worker/{}", env!("CARGO_PKG_VERSION")),
            runtime_id,
            supported_component_abi_versions: BTreeSet::from([component_abi_version]),
            supported_capabilities: granted_capabilities,
            artifact_digest: artifact_digest.clone(),
            resolved_dependency_generations: dependency_generations.clone(),
            nonce: nonce.to_vec(),
        },
        observed_binding: ObservedBinding {
            artifact_digest: artifact_digest.clone(),
            dependency_generations,
        },
        listening_endpoint: endpoint_text,
    };
    let agent = WorkerAgent::new(identity);
    let lifecycle = Arc::new(AtomicU8::new(STATE_ABSENT));
    let worker_lifecycle = lifecycle.clone();
    let worker_active = Arc::new(AtomicBool::new(false));
    let control_active = worker_active.clone();
    let admin_auth = admin_secret.map(|secret| {
        Arc::new(AdminAuth {
            secret,
            nonces: std::sync::Mutex::new(BTreeMap::new()),
        })
    });
    // HTTP mutation is a container's control channel only; a process worker is controlled over
    // its socket and opens just the debug channel.
    let admin = admin_auth.as_ref().filter(|_| http_port.is_some()).map(|auth| {
        Arc::new(WorkerAdminState {
            auth: auth.clone(),
            module_id: module_id.clone(),
            revision: revision.clone(),
            lifecycle: lifecycle.clone(),
            active: worker_active.clone(),
        })
    });
    let worker_module_id = module_id.clone();
    let worker_revision = revision.clone();
    let (control_done_tx, control_done_rx) = mpsc::channel();
    if let Some(control_listener) = control_listener {
        std::thread::spawn(move || {
            let result = control_listener
                .accept()
                .map_err(|error| error.to_string())
                .and_then(|(mut stream, _)| {
                    let execute = move |command: MutationCommand| {
                        let (state, outcome) = if command.module_id != worker_module_id
                            || command.revision != worker_revision
                        {
                            (ObservedState::Degraded, "worker identity mismatch")
                        } else {
                            match command.kind {
                                MutationKind::Prepare => {
                                    worker_lifecycle.store(STATE_PREPARING, Ordering::Release);
                                    (ObservedState::Preparing, "prepared")
                                }
                                MutationKind::Verify
                                    if worker_lifecycle.load(Ordering::Acquire)
                                        == STATE_PREPARING =>
                                {
                                    (ObservedState::Preparing, "verified")
                                }
                                MutationKind::Activate
                                    if worker_lifecycle.load(Ordering::Acquire)
                                        == STATE_PREPARING =>
                                {
                                    worker_lifecycle.store(STATE_ACTIVE, Ordering::Release);
                                    control_active.store(true, Ordering::Release);
                                    (ObservedState::Active, "active")
                                }
                                MutationKind::Drain => {
                                    worker_lifecycle.store(STATE_PREPARING, Ordering::Release);
                                    control_active.store(false, Ordering::Release);
                                    (ObservedState::Draining, "draining")
                                }
                                MutationKind::Stop => {
                                    worker_lifecycle.store(STATE_ABSENT, Ordering::Release);
                                    control_active.store(false, Ordering::Release);
                                    (ObservedState::Absent, "stopped")
                                }
                                _ => (ObservedState::Degraded, "invalid lifecycle order"),
                            }
                        };
                        MutationReply {
                            operation_id: command.operation_id,
                            observed_state: state,
                            retryable: false,
                            outcome: outcome.into(),
                        }
                    };
                    agent
                        .serve(&mut stream, execute)
                        .map_err(|error| error.to_string())
                });
            let _ = control_done_tx.send(result);
        });
    }

    let app = Router::new()
        .route("/__admin/health", get(handle_admin_health))
        .route("/__admin/mutation", post(handle_admin_mutation))
        .route(protrus_runtime_worker::WORKER_DEBUG_PATH, post(handle_admin_debug))
        .fallback(any(handle_http))
        .with_state(WorkerHttpState {
            module_id: module_id.clone(),
            revision: revision.clone(),
            component,
            shared_libs,
            component_abi_version,
            active: worker_active.clone(),
            database,
            bridge,
            stream_bridges,
            admin,
            admin_auth,
            debug: Arc::new(DebugSessions::default()),
        });
    Ok(PreparedModule {
        app,
        http_listener,
        control_done: (http_port.is_none()).then_some(control_done_rx),
        pooled_socket: pooled.then_some(control_socket),
    })
}

async fn handle_http(State(state): State<WorkerHttpState>, request: Request<Body>) -> Response {
    if !state.active.load(Ordering::Acquire) {
        return response(StatusCode::SERVICE_UNAVAILABLE, Vec::new(), Vec::new());
    }
    let method = request.method().as_str().to_owned();
    let (parts, body) = request.into_parts();
    let body = match to_bytes(body, MAX_HTTP_BODY).await {
        Ok(body) => body.to_vec(),
        Err(_) => return response(StatusCode::PAYLOAD_TOO_LARGE, Vec::new(), Vec::new()),
    };
    let headers = header_pairs(&parts.headers);
    let http_request = HttpRequest {
        method,
        path: parts.uri.path().to_owned(),
        headers,
        body,
    };
    // A guest trap goes back to the host proxy in a private header (design 17 §5.1).
    let trapped = std::sync::Mutex::new(None);
    let on_trap = |trap: String, frames: Vec<protrus_observe::GuestFrame>| {
        *trapped
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Some(encode_guest_trap(&trap, &frames));
    };
    let debug = DebugAttach::for_request(&state.debug, &state.module_id, &state.revision);
    let result = if state.component_abi_version == 2 {
        let host = match state.stream_bridges.invocation_host(
            protrus_runtime_wasm::component_host::CancellationToken::default(),
            std::time::Instant::now() + Duration::from_secs(30),
            DEFAULT_STREAM_TOTAL_BYTES,
        ) {
            Ok(host) => host,
            Err(_) => return response(StatusCode::INTERNAL_SERVER_ERROR, Vec::new(), Vec::new()),
        };
        invoke_component_http_stream_async_reporting(
            &state.component,
            &state.shared_libs,
            http_request,
            HttpLimits {
                max_request_body: MAX_HTTP_BODY,
                max_response_body: MAX_HTTP_BODY,
            },
            10_000_000,
            host,
            &on_trap,
            debug,
        )
        .await
    } else {
        invoke_component_http_async_reporting(
            &state.component,
            &state.shared_libs,
            http_request,
            HttpLimits {
                max_request_body: MAX_HTTP_BODY,
                max_response_body: MAX_HTTP_BODY,
            },
            10_000_000,
            Some(Duration::from_secs(30)),
            protrus_runtime_wasm::component_host::CancellationToken::default(),
            state.database.as_ref(),
            state.bridge.as_ref(),
            &on_trap,
            debug,
        )
        .await
    };
    match result {
        // The guest cannot forge a trap report.
        Ok(output) => response(
            StatusCode::from_u16(output.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            output
                .headers
                .into_iter()
                .filter(|(name, _)| !name.eq_ignore_ascii_case(GUEST_TRAP_HEADER))
                .collect(),
            output.body,
        ),
        Err(_) => {
            let report = trapped
                .into_inner()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let headers = report
                .map(|report| vec![(GUEST_TRAP_HEADER.to_owned(), report)])
                .unwrap_or_default();
            response(StatusCode::INTERNAL_SERVER_ERROR, headers, Vec::new())
        }
    }
}

async fn handle_admin_health() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/plain; charset=utf-8")
        .header("content-length", "2")
        .body(Body::from("ok"))
        .expect("static health response is valid")
}

async fn handle_admin_mutation(
    State(state): State<WorkerHttpState>,
    request: Request<Body>,
) -> Response {
    let Some(admin) = state.admin else {
        return response(StatusCode::NOT_FOUND, Vec::new(), Vec::new());
    };
    let (parts, body) = request.into_parts();
    let body = match to_bytes(body, MAX_ADMIN_BODY).await {
        Ok(body) => body,
        Err(_) => return response(StatusCode::PAYLOAD_TOO_LARGE, Vec::new(), Vec::new()),
    };
    if !admin.auth.verify(&parts.headers, &body) {
        return response(StatusCode::UNAUTHORIZED, Vec::new(), Vec::new());
    }
    let command: MutationCommand = match serde_json::from_slice(&body) {
        Ok(command) => command,
        Err(_) => return response(StatusCode::BAD_REQUEST, Vec::new(), Vec::new()),
    };
    let reply = admin.mutate(command);
    let encoded = match serde_json::to_vec(&reply) {
        Ok(encoded) => encoded,
        Err(_) => return response(StatusCode::INTERNAL_SERVER_ERROR, Vec::new(), Vec::new()),
    };
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .header("content-length", encoded.len())
        .body(Body::from(encoded))
        .expect("serialized mutation response is valid")
}

/// The host's debug commands for this worker's sessions (design 17 §5.4), signed with the
/// control secret like a mutation.
async fn handle_admin_debug(State(state): State<WorkerHttpState>, request: Request<Body>) -> Response {
    let Some(auth) = state.admin_auth else {
        return response(StatusCode::NOT_FOUND, Vec::new(), Vec::new());
    };
    let (parts, body) = request.into_parts();
    let body = match to_bytes(body, MAX_ADMIN_BODY).await {
        Ok(body) => body,
        Err(_) => return response(StatusCode::PAYLOAD_TOO_LARGE, Vec::new(), Vec::new()),
    };
    if !auth.verify(&parts.headers, &body) {
        return response(StatusCode::UNAUTHORIZED, Vec::new(), Vec::new());
    }
    let command: WorkerDebugCommand = match serde_json::from_slice(&body) {
        Ok(command) => command,
        Err(_) => return response(StatusCode::BAD_REQUEST, Vec::new(), Vec::new()),
    };
    // A session belongs to the one module this worker serves.
    if let WorkerDebugCommand::Launch { module_id, .. } = &command
        && module_id != state.module_id.as_str()
    {
        return response(StatusCode::BAD_REQUEST, Vec::new(), Vec::new());
    }
    let reply = serve_worker_debug(&state.debug, command).await;
    match serde_json::to_vec(&reply) {
        Ok(encoded) => response(
            StatusCode::OK,
            vec![("content-type".into(), "application/json".into())],
            encoded,
        ),
        Err(_) => response(StatusCode::INTERNAL_SERVER_ERROR, Vec::new(), Vec::new()),
    }
}

fn response(status: StatusCode, headers: Vec<(String, String)>, body: Vec<u8>) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    for (name, value) in headers {
        if let (Ok(name), Ok(value)) = (HeaderName::try_from(name), HeaderValue::try_from(value)) {
            response.headers_mut().append(name, value);
        }
    }
    response
}

fn header_pairs(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_owned(), value.to_owned()))
        })
        .collect()
}

fn bind_control_socket(
    path: &PathBuf,
) -> Result<std::os::unix::net::UnixListener, BoxError> {
    if path.exists() {
        return Err(format!(
            "worker control socket path already exists: {}",
            path.display()
        )
        .into());
    }
    let listener = std::os::unix::net::UnixListener::bind(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(listener)
}

fn env_required(name: &str) -> Result<String, BoxError> {
    env::var(name).map_err(|_| format!("required worker setting {name} is missing").into())
}

fn env_path(name: &str) -> Result<PathBuf, BoxError> {
    let path = PathBuf::from(env_required(name)?);
    if !path.is_absolute() {
        return Err(format!("worker path {name} must be absolute").into());
    }
    Ok(path)
}

/// The bytes of each `shared-lib:` generation the worker was launched with, read from the host's
/// blob directory and checked against the generation's digest (design 17 §4.4).
fn shared_libs(
    directory: Option<PathBuf>,
    generations: &[GenerationId],
) -> Result<Vec<LinkedSharedLib>, String> {
    let wanted: Vec<_> = generations.iter().filter_map(GenerationId::as_shared_lib).collect();
    if wanted.is_empty() {
        return Ok(Vec::new());
    }
    let directory = directory
        .ok_or_else(|| "worker shared libs need PROTRUS_WORKER_SHARED_LIB_DIRECTORY".to_owned())?;
    wanted
        .into_iter()
        .map(|(name, sha256)| {
            if !sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(format!("shared lib {name} has an invalid digest"));
            }
            let bytes = std::fs::read(directory.join(sha256))
                .map_err(|error| format!("shared lib {name}@{sha256} is not readable: {error}"))?;
            if hex(&Sha256::digest(&bytes)) != sha256 {
                return Err(format!("shared lib {name}@{sha256} does not match its digest"));
            }
            Ok(LinkedSharedLib {
                name: name.to_owned(),
                bytes: bytes.into(),
            })
        })
        .collect()
}

/// The component of each LIBRARY the module is bound to, read from the host's read-only
/// materialization and checked against its digest; every `library:` generation must be supplied.
fn linked_libraries(
    libraries: &[WorkerLibrary],
    generations: &[GenerationId],
) -> Result<Vec<LinkedSharedLib>, String> {
    generations
        .iter()
        .filter_map(GenerationId::as_library)
        .map(|(module_id, _, _)| {
            let library = libraries
                .iter()
                .find(|library| library.name == module_id)
                .ok_or_else(|| format!("library {module_id} was not supplied to the worker"))?;
            let bytes = std::fs::read(library.directory.join("component.wasm"))
                .map_err(|error| format!("library {module_id} is not readable: {error}"))?;
            if format!("sha256:{}", hex(&Sha256::digest(&bytes))) != library.component_digest {
                return Err(format!("library {module_id} does not match its digest"));
            }
            Ok(LinkedSharedLib {
                name: module_id.to_owned(),
                bytes: bytes.into(),
            })
        })
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
