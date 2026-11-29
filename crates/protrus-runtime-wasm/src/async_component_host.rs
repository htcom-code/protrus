//! Async binding and invocation path for I/O-backed component capabilities.
//!
//! Keeping async bindings separate from `component_host` lets existing sync artifacts and
//! lifecycle tests remain valid while the host selects async targets through their exact
//! `(module, revision)` registry entries.

use crate::component_host::{
    BridgeFailure, BridgeLimits, CancellationToken, HttpLimits, HttpRequest, HttpResponse,
    filter_response_headers, valid_header,
};
use crate::debug_session::{DebugSession, DebugSessions, PauseClock, SessionHandler};
use crate::record_invocation_trace;
use crate::shared_lib::{LinkedSharedLib, link_shared_libs_async, preflight_shared_libs};
use crate::request_db::{
    AsyncDbExecutor, AsyncRequestDbSession, DbFailure, DbPolicy, TransactionId,
};
use arc_swap::ArcSwap;
use protrus_core::{ModuleId, ModuleRecord, Revision, RuntimeError};
use protrus_observe::{GuestFrame, TraceStore};
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use wasmtime::component::{Component, HasSelf, Linker, Resource};
use wasmtime::{AsContextMut, Config, Engine, Store};

pub(crate) mod bindings {
    wasmtime::component::bindgen!({
        path: "../../poc/module-component/wit",
        world: "module",
        imports: { default: async | trappable },
        exports: { default: async },
    });
}

/// Versioned v0.2 bindings include the pull-stream resource ABI. The existing
/// v0.1 world above remains available for already signed components.
pub(crate) mod stream_bindings {
    wasmtime::component::bindgen!({
        path: "../../poc/module-component/wit-v02",
        world: "stream-module",
        imports: { default: async | trappable },
        exports: { default: async },
    });
}

pub(crate) mod http_stream_bindings {
    wasmtime::component::bindgen!({
        path: "../../poc/module-component/wit-v02",
        world: "http-stream-module",
        imports: { default: async | trappable },
        exports: { default: async },
    });
}

pub type BridgeFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<Vec<u8>, BridgeFailure>> + Send + 'a>,
>;

pub type StreamProducerFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<Box<dyn crate::stream::StreamProducer>, BridgeFailure>,
            > + Send
            + 'a,
    >,
>;

pub trait AsyncBridgeService: Send + Sync {
    fn call(&self, input: &[u8]) -> BridgeFuture<'_>;

    /// The call with the guest-selected names. A handler registered for one exact service and
    /// version ignores them; a router registered under [`BRIDGE_ROUTER`] dispatches on them.
    fn call_named<'a>(
        &'a self,
        _service: &'a str,
        _version: &'a str,
        input: &'a [u8],
    ) -> BridgeFuture<'a> {
        self.call(input)
    }
}

/// The service and version a bridge router is registered under: it receives every call no exact
/// registration answers (as the stream registry's forwarder does).
pub const BRIDGE_ROUTER: &str = "*";

pub trait AsyncStreamBridgeService: Send + Sync {
    fn open(&self, service: &str, version: &str, input: &[u8]) -> StreamProducerFuture<'_>;
}

#[derive(Clone, Default)]
pub struct AsyncStreamBridgeRegistry {
    services: Arc<Mutex<BTreeMap<(String, String), Arc<dyn AsyncStreamBridgeService>>>>,
}

impl AsyncStreamBridgeRegistry {
    pub fn register(
        &self,
        service: impl Into<String>,
        version: impl Into<String>,
        handler: Arc<dyn AsyncStreamBridgeService>,
    ) -> Result<(), String> {
        let service = service.into();
        let version = version.into();
        if service.is_empty() || version.is_empty() {
            return Err("stream bridge service and version must not be empty".into());
        }
        self.services
            .lock()
            .map_err(|_| "stream bridge registry lock poisoned")?
            .insert((service, version), handler);
        Ok(())
    }

    /// Registers a worker-side forwarder for any service/version. The caller receives the exact
    /// guest-selected names in `AsyncStreamBridgeService::open`; host-side registries should
    /// continue to use exact service/version entries.
    pub fn register_forwarder(
        &self,
        handler: Arc<dyn AsyncStreamBridgeService>,
    ) -> Result<(), String> {
        self.register("*", "*", handler)
    }

    pub async fn open_registered(
        &self,
        service: &str,
        version: &str,
        input: &[u8],
    ) -> Result<Box<dyn crate::stream::StreamProducer>, BridgeFailure> {
        let handler = {
            let services = self.services.lock().map_err(|_| BridgeFailure {
                code: "registry".into(),
                message: "stream registry lock poisoned".into(),
            })?;
            services
                .get(&(service.to_owned(), version.to_owned()))
                .or_else(|| services.get(&("*".into(), "*".into())))
                .cloned()
        }
        .ok_or_else(|| BridgeFailure {
            code: "not_found".into(),
            message: "stream bridge is not registered".into(),
        })?;
        handler.open(service, version, input).await
    }

    pub fn invocation_host(
        &self,
        cancellation: CancellationToken,
        deadline: std::time::Instant,
        max_total_bytes: usize,
    ) -> Result<AsyncStreamingHost, String> {
        let services = self
            .services
            .lock()
            .map_err(|_| "stream bridge registry lock poisoned")?
            .clone();
        let mut host = AsyncStreamingHost::new(
            cancellation,
            deadline,
            crate::stream::MAX_STREAM_CHUNK_BYTES,
            max_total_bytes,
            BridgeLimits::default(),
        );
        for ((service, version), handler) in services {
            host.register(service, version, handler);
        }
        Ok(host)
    }
}

#[derive(Clone)]
pub struct AsyncBridgeCapability {
    pub service: String,
    pub version: String,
    pub handler: Arc<dyn AsyncBridgeService>,
    pub limits: BridgeLimits,
}

/// Creates an engine suitable for an async component linker/store. Callers must use the generated
/// async instantiate/export APIs; a synchronous invocation against this engine is intentionally
/// not provided by this migration slice.
pub fn async_component_engine() -> Result<Engine, String> {
    async_component_engine_with(false)
}

/// [`async_component_engine`], with wasmtime guest debugging on for a module under a debug
/// session (design 17 §5.3).
fn async_component_engine_with(guest_debug: bool) -> Result<Engine, String> {
    let mut config = Config::new();
    config.guest_debug(guest_debug);
    config.wasm_component_model(true);
    // A guest trap's frames carry file:line when the module has DWARF (design 17 §5).
    config.wasm_backtrace_details(wasmtime::WasmBacktraceDetails::Enable);
    // Wasmtime 50 turns component-model concurrency on by default, which runs `call_async` on the
    // store's event loop and rejects the nested call a shared-lib forward makes. Protrus uses no
    // component-model-async feature, so it keeps the fiber-based calls it had on wasmtime 38.
    config.concurrency_support(false);
    config.consume_fuel(true);
    config.epoch_interruption(true);
    Engine::new(&config).map_err(|error| error.to_string())
}

/// Compiles a component and checks its full import names and types against the production async
/// linker without creating an instance. Runtime start failures may still surface on first invoke.
pub fn preflight_async_component(bytes: &[u8]) -> Result<(), String> {
    preflight_async_component_linked(bytes, &[])
}

/// [`preflight_async_component`] with `shared_libs` linked, in order, into the module's imports.
pub fn preflight_async_component_linked(bytes: &[u8], shared_libs: &[LinkedSharedLib]) -> Result<(), String> {
    let engine = async_component_engine()?;
    let component = Component::new(&engine, bytes)
        .map_err(|error| format!("component validation failed: {error}"))?;
    let mut linker = async_component_linker(&engine)?;
    preflight_shared_libs(&engine, &mut linker, &component, shared_libs)?;
    linker
        .instantiate_pre(&component)
        .map_err(|error| format!("component linker validation failed: {error}"))?;
    if component
        .component_type()
        .get_export(&engine, "handle")
        .is_none()
    {
        return Err("component validation failed: required `handle` export is missing".into());
    }
    Ok(())
}

pub fn preflight_http_stream_component(bytes: &[u8]) -> Result<(), String> {
    preflight_http_stream_component_linked(bytes, &[])
}

/// [`preflight_http_stream_component`] with `shared_libs` linked into the module's imports.
pub fn preflight_http_stream_component_linked(
    bytes: &[u8],
    shared_libs: &[LinkedSharedLib],
) -> Result<(), String> {
    let engine = async_component_engine()?;
    let component = Component::new(&engine, bytes)
        .map_err(|error| format!("ABI 2 component validation failed: {error}"))?;
    let mut linker = async_http_stream_component_linker(&engine)?;
    preflight_shared_libs(&engine, &mut linker, &component, shared_libs)?;
    linker
        .instantiate_pre(&component)
        .map_err(|error| format!("ABI 2 linker validation failed: {error}"))?;
    if component
        .component_type()
        .get_export(&engine, "handle")
        .is_none()
    {
        return Err(
            "ABI 2 component validation failed: required `handle` export is missing".into(),
        );
    }
    Ok(())
}

#[derive(Default)]
pub struct AsyncComponentHost {
    config: BTreeMap<String, String>,
    cancellation: CancellationToken,
    db_session: Option<AsyncRequestDbSession>,
    bridge_services: BTreeMap<(String, String), Arc<dyn AsyncBridgeService>>,
    bridge_limits: BridgeLimits,
    bridge_calls: usize,
}

impl AsyncComponentHost {
    fn with_cancellation(cancellation: CancellationToken) -> Self {
        Self {
            config: BTreeMap::new(),
            cancellation,
            db_session: None,
            bridge_services: BTreeMap::new(),
            bridge_limits: BridgeLimits::default(),
            bridge_calls: 0,
        }
    }

    /// Attaches a host-granted database capability to this one invocation. The guest sees only
    /// transaction resources; driver, pool, credential, and scope registration remain host-side.
    pub fn with_database(
        executor: Arc<dyn AsyncDbExecutor>,
        policy: DbPolicy,
        cancellation: CancellationToken,
    ) -> Self {
        Self {
            config: BTreeMap::new(),
            cancellation: cancellation.clone(),
            db_session: Some(AsyncRequestDbSession::new(executor, policy, cancellation)),
            bridge_services: BTreeMap::new(),
            bridge_limits: BridgeLimits::default(),
            bridge_calls: 0,
        }
    }

    pub fn with_bridge_service(
        mut self,
        service: impl Into<String>,
        version: impl Into<String>,
        handler: Arc<dyn AsyncBridgeService>,
        limits: BridgeLimits,
    ) -> Self {
        self.bridge_services
            .insert((service.into(), version.into()), handler);
        self.bridge_limits = limits;
        self
    }

    pub fn with_bridge_capability(mut self, capability: AsyncBridgeCapability) -> Self {
        self = self.with_bridge_service(
            capability.service.clone(),
            capability.version.clone(),
            capability.handler.clone(),
            capability.limits,
        );
        self
    }

    /// Invocation owners must await this after an export returns or traps. It makes request-end
    /// rollback explicit because async I/O cannot safely be performed from `Drop`.
    pub async fn finish(&mut self) -> Vec<DbFailure> {
        match self.db_session.as_mut() {
            Some(session) => session.finish().await,
            None => Vec::new(),
        }
    }

    fn db_failure(error: DbFailure) -> bindings::protrus::module::db::Failure {
        bindings::protrus::module::db::Failure {
            code: error.code,
            message: error.message,
        }
    }
}

/// Deployment-owned async database capability. It is deliberately distinct from the synchronous
/// capability so an async target cannot accidentally run a blocking driver adapter.
#[derive(Clone)]
pub struct AsyncDatabaseCapability {
    executor: Arc<dyn AsyncDbExecutor>,
    policy: DbPolicy,
}

/// The error an invocation reports when Protean's request watchdog (`module.request-timeout-ms`)
/// fires; the web adapter answers it as Protean's `ModuleTimeoutFilter` does.
pub const MODULE_EXECUTION_TIMEOUT: &str = "module execution timeout";

/// Protean's `module.request-timeout-ms`, read on every request so a change applies to the next
/// one (LIVE). Zero means no watchdog; the invocation's own deadline still applies (design 30 D2).
#[derive(Debug, Default)]
pub struct RequestTimeout(std::sync::atomic::AtomicU64);

impl RequestTimeout {
    pub fn millis(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    pub fn set_millis(&self, millis: u64) {
        self.0.store(millis, Ordering::Release);
    }

    /// The watchdog deadline for a request, if one applies. Like Protean's `DebugRouteRegistry`
    /// exemption, a request under a debug session gets none: a breakpoint holds it indefinitely.
    fn watchdog(&self, debugging: bool) -> Option<Duration> {
        Some(self.millis())
            .filter(|millis| *millis > 0 && !debugging)
            .map(Duration::from_millis)
    }
}

/// Immutable async target pinned to one deployment revision. It has a separate registry from
/// synchronous targets so a host chooses the execution model at composition time, never through
/// an artifact field or a request parameter.
pub struct AsyncComponentInvocation {
    pub record: ModuleRecord,
    bytes: Arc<[u8]>,
    pub limits: HttpLimits,
    fuel: u64,
    deadline: Duration,
    database: Option<AsyncDatabaseCapability>,
    component_abi_version: u32,
    stream_bridges: AsyncStreamBridgeRegistry,
    shared_libs: Vec<LinkedSharedLib>,
    traces: Arc<TraceStore>,
    debug: Option<Arc<DebugSessions>>,
    request_timeout: Option<Arc<RequestTimeout>>,
    bridge: Option<AsyncBridgeCapability>,
}

impl AsyncComponentInvocation {
    pub fn new(
        record: ModuleRecord,
        bytes: impl Into<Arc<[u8]>>,
        limits: HttpLimits,
        fuel: u64,
        deadline: Duration,
        traces: Arc<TraceStore>,
    ) -> Self {
        Self {
            record,
            bytes: bytes.into(),
            limits,
            fuel,
            deadline,
            database: None,
            component_abi_version: 1,
            stream_bridges: AsyncStreamBridgeRegistry::default(),
            shared_libs: Vec::new(),
            traces,
            debug: None,
            request_timeout: None,
            bridge: None,
        }
    }

    /// The host services this module's `bridge.call` reaches (Protean's shared beans).
    pub fn with_bridge(mut self, bridge: AsyncBridgeCapability) -> Self {
        self.bridge = Some(bridge);
        self
    }

    /// Requests run under `timeout`'s watchdog when it is set (Protean `ModuleTimeoutFilter`).
    pub fn with_request_timeout(mut self, timeout: Arc<RequestTimeout>) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// A debug session opened on this module applies to its requests from then on.
    pub fn with_debug_sessions(mut self, sessions: Arc<DebugSessions>) -> Self {
        self.debug = Some(sessions);
        self
    }

    /// Links `shared_libs`, in order, into every invocation of this revision.
    pub fn with_shared_libs(mut self, shared_libs: Vec<LinkedSharedLib>) -> Self {
        self.shared_libs = shared_libs;
        self
    }

    pub fn with_database(mut self, database: AsyncDatabaseCapability) -> Self {
        self.database = Some(database);
        self
    }

    pub fn with_component_abi(
        mut self,
        component_abi_version: u32,
        stream_bridges: AsyncStreamBridgeRegistry,
    ) -> Self {
        self.component_abi_version = component_abi_version;
        self.stream_bridges = stream_bridges;
        self
    }

    pub async fn invoke(
        &self,
        request: HttpRequest,
        epoch_millis: u64,
        trace_id: Option<String>,
    ) -> Result<HttpResponse, String> {
        self.invoke_with_cancellation(
            request,
            epoch_millis,
            trace_id,
            CancellationToken::default(),
        )
        .await
    }

    pub async fn invoke_with_cancellation(
        &self,
        request: HttpRequest,
        epoch_millis: u64,
        trace_id: Option<String>,
        cancellation: CancellationToken,
    ) -> Result<HttpResponse, String> {
        let method = request.method.clone();
        let path = request.path.clone();
        let started = std::time::Instant::now();
        let on_trap = |error: &wasmtime::Error| {
            crate::trap::record_trap(&self.traces, &self.record, epoch_millis, error)
        };
        let debug = self
            .debug
            .as_ref()
            .and_then(|sessions| {
                DebugAttach::for_request(sessions, &self.record.module_id, &self.record.revision)
            });
        let watchdog = self
            .request_timeout
            .as_ref()
            .and_then(|timeout| timeout.watchdog(debug.is_some()));
        let deadline = watchdog.unwrap_or(self.deadline);
        let result = match self.component_abi_version {
            1 => {
                invoke_component_http_async_observed(
                    &self.bytes,
                    &self.shared_libs,
                    request,
                    self.limits,
                    self.fuel,
                    Some(deadline),
                    cancellation,
                    self.database.as_ref(),
                    self.bridge.as_ref(),
                    Some(&on_trap),
                    debug,
                )
                .await
            }
            2 => {
                let host = self.stream_bridges.invocation_host(
                    cancellation,
                    std::time::Instant::now() + deadline,
                    crate::stream::DEFAULT_STREAM_TOTAL_BYTES,
                )?;
                invoke_component_http_stream_async_observed(
                    &self.bytes,
                    &self.shared_libs,
                    request,
                    self.limits,
                    self.fuel,
                    host,
                    Some(&on_trap),
                    debug,
                )
                .await
            }
            _ => Err("unsupported component ABI version".into()),
        };
        let result = result.map_err(|error| watchdog_error(error, watchdog.is_some()));
        let trace_result = result
            .as_ref()
            .map(|response| response.status)
            .map_err(|message| RuntimeError {
                phase: match message.as_str() {
                    "deadline exceeded" => "deadline",
                    MODULE_EXECUTION_TIMEOUT => "timeout",
                    "invocation cancelled" => "cancelled",
                    "request body exceeds host limit"
                    | "response body exceeds host limit"
                    | "invalid request header" => "http",
                    _ => "invoke",
                },
                message: message.clone(),
            });
        record_invocation_trace(
            &self.traces,
            &self.record,
            method,
            path,
            epoch_millis,
            started.elapsed().as_millis().try_into().unwrap_or(u64::MAX),
            &trace_result,
            trace_id,
        );
        result
    }
}

#[derive(Default)]
pub struct AsyncComponentInvocationRegistry {
    entries: ArcSwap<BTreeMap<(ModuleId, Revision), Arc<AsyncComponentInvocation>>>,
    debug: Arc<DebugSessions>,
    request_timeout: Arc<RequestTimeout>,
}

/// The deadline the watchdog set is reported as Protean's timeout, not as the internal deadline.
fn watchdog_error(error: String, watchdog: bool) -> String {
    if watchdog && error == "deadline exceeded" {
        MODULE_EXECUTION_TIMEOUT.to_owned()
    } else {
        error
    }
}

impl AsyncComponentInvocationRegistry {
    /// The `module.request-timeout-ms` watchdog every invocation installed here reads.
    pub fn request_timeout(&self) -> &Arc<RequestTimeout> {
        &self.request_timeout
    }

    /// The debug sessions every invocation installed here consults (design 17 §5.3).
    pub fn debug_sessions(&self) -> &Arc<DebugSessions> {
        &self.debug
    }

    /// Installs only the exact signed artifact selected by the deployment record. This mirrors
    /// the sync registry's digest/module/revision fence before the route can be published.
    pub fn install_verified_artifact(
        &self,
        record: ModuleRecord,
        signed: &protrus_artifact::SignedArtifact,
        limits: HttpLimits,
        fuel: u64,
        deadline: Duration,
        traces: Arc<TraceStore>,
    ) -> Result<Arc<AsyncComponentInvocation>, String> {
        self.install_verified_artifact_with_database(
            record, signed, limits, fuel, deadline, traces, None,
        )
    }

    pub fn install_verified_artifact_with_database(
        &self,
        record: ModuleRecord,
        signed: &protrus_artifact::SignedArtifact,
        limits: HttpLimits,
        fuel: u64,
        deadline: Duration,
        traces: Arc<TraceStore>,
        database: Option<AsyncDatabaseCapability>,
    ) -> Result<Arc<AsyncComponentInvocation>, String> {
        self.install_verified_artifact_with_capabilities(
            record,
            signed,
            limits,
            fuel,
            deadline,
            traces,
            database,
            AsyncStreamBridgeRegistry::default(),
            Vec::new(),
            None,
        )
    }

    pub fn install_verified_artifact_with_capabilities(
        &self,
        record: ModuleRecord,
        signed: &protrus_artifact::SignedArtifact,
        limits: HttpLimits,
        fuel: u64,
        deadline: Duration,
        traces: Arc<TraceStore>,
        database: Option<AsyncDatabaseCapability>,
        stream_bridges: AsyncStreamBridgeRegistry,
        shared_libs: Vec<LinkedSharedLib>,
        bridge: Option<AsyncBridgeCapability>,
    ) -> Result<Arc<AsyncComponentInvocation>, String> {
        let digest = signed.bundle.digest().map_err(|error| error.to_string())?;
        if digest.0 != record.artifact_digest {
            return Err("artifact digest does not match deployment record".into());
        }
        if signed.bundle.manifest.id != record.module_id {
            return Err("artifact manifest module id does not match deployment record".into());
        }
        let bytes = signed
            .bundle
            .files
            .get("component.wasm")
            .cloned()
            .ok_or_else(|| "signed artifact is missing component.wasm".to_owned())?;
        let abi = signed.bundle.manifest.component_abi_version;
        match abi {
            1 => preflight_async_component_linked(&bytes, &shared_libs)?,
            2 => {
                if !signed
                    .bundle
                    .manifest
                    .capabilities
                    .iter()
                    .any(|value| value == "stream")
                {
                    return Err("component ABI 2 requires the stream capability".into());
                }
                preflight_http_stream_component_linked(&bytes, &shared_libs)?;
            }
            _ => return Err(format!("unsupported component ABI version {abi}")),
        }
        let mut invocation =
            AsyncComponentInvocation::new(record, bytes, limits, fuel, deadline, traces)
                .with_component_abi(abi, stream_bridges)
                .with_shared_libs(shared_libs)
                .with_debug_sessions(self.debug.clone())
                .with_request_timeout(self.request_timeout.clone());
        if let Some(database) = database {
            invocation = invocation.with_database(database);
        }
        if let Some(bridge) = bridge {
            invocation = invocation.with_bridge(bridge);
        }
        let invocation = Arc::new(invocation);
        self.install(invocation.clone());
        Ok(invocation)
    }

    pub fn resolve(
        &self,
        module_id: &ModuleId,
        revision: &Revision,
    ) -> Option<Arc<AsyncComponentInvocation>> {
        self.entries
            .load()
            .get(&(module_id.clone(), revision.clone()))
            .cloned()
    }

    pub fn install(&self, invocation: Arc<AsyncComponentInvocation>) {
        let current = self.entries.load_full();
        let mut next = current.as_ref().clone();
        next.insert(
            (
                invocation.record.module_id.clone(),
                invocation.record.revision.clone(),
            ),
            invocation,
        );
        self.entries.store(Arc::new(next));
    }

    pub fn remove(&self, module_id: &ModuleId, revision: &Revision) {
        let current = self.entries.load_full();
        let mut next = current.as_ref().clone();
        next.remove(&(module_id.clone(), revision.clone()));
        self.entries.store(Arc::new(next));
    }
}

impl AsyncDatabaseCapability {
    pub fn new(executor: Arc<dyn AsyncDbExecutor>, policy: DbPolicy) -> Self {
        Self { executor, policy }
    }
}

/// Invokes one async component request and always awaits the request DB finalizer after component
/// instantiation, export success, guest error, cancellation, or trap. Cancellation interrupts the
/// component epoch so the invocation owner can reach that finalizer.
#[allow(clippy::too_many_arguments)] // Keeps the explicit capability/deadline boundary visible.
pub async fn invoke_component_http_async(
    bytes: &[u8],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    deadline: Option<Duration>,
    cancellation: CancellationToken,
    database: Option<&AsyncDatabaseCapability>,
    bridge: Option<&AsyncBridgeCapability>,
) -> Result<HttpResponse, String> {
    invoke_component_http_async_linked(
        bytes,
        &[],
        request,
        limits,
        fuel,
        deadline,
        cancellation,
        database,
        bridge,
    )
    .await
}

/// [`invoke_component_http_async`] with `shared_libs` instantiated in the request's store first,
/// in order, and linked into the module's imports.
#[allow(clippy::too_many_arguments)] // Keeps the explicit capability/deadline boundary visible.
pub async fn invoke_component_http_async_linked(
    bytes: &[u8],
    shared_libs: &[LinkedSharedLib],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    deadline: Option<Duration>,
    cancellation: CancellationToken,
    database: Option<&AsyncDatabaseCapability>,
    bridge: Option<&AsyncBridgeCapability>,
) -> Result<HttpResponse, String> {
    invoke_component_http_async_observed(
        bytes,
        shared_libs,
        request,
        limits,
        fuel,
        deadline,
        cancellation,
        database,
        bridge,
        None,
        None,
    )
    .await
}

/// A request of a module under a debug session.
pub struct DebugAttach {
    session: Arc<DebugSession>,
    module_id: ModuleId,
    revision: Revision,
    idle_timeout: Duration,
}

impl DebugAttach {
    /// The attachment of a request of `module_id` at `revision`, if `sessions` has a session open
    /// on the module: a worker serving one module consults its own sessions as the host does.
    pub fn for_request(
        sessions: &DebugSessions,
        module_id: &ModuleId,
        revision: &Revision,
    ) -> Option<Self> {
        sessions.for_module(module_id.as_str()).map(|session| Self {
            session,
            module_id: module_id.clone(),
            revision: revision.clone(),
            idle_timeout: sessions.idle_timeout(),
        })
    }
}

/// Told the error of a failed instantiation or call before it is flattened to text, so a guest
/// trap keeps its backtrace (design 17 §5).
pub(crate) type TrapObserver<'a> = Option<&'a (dyn Fn(&wasmtime::Error) + Sync)>;

/// Told a failed call's guest trap and backtrace, as the worker binary reports it to the host
/// (design 17 §5.1). Host errors and epoch interrupts are not traps and are not reported.
pub type GuestTrapObserver<'a> = &'a (dyn Fn(String, Vec<GuestFrame>) + Sync);

fn guest_trap_observer<'a>(
    on_trap: GuestTrapObserver<'a>,
) -> impl Fn(&wasmtime::Error) + Sync + 'a {
    move |error: &wasmtime::Error| {
        if let Some((trap, frames)) = crate::trap::guest_trap(error) {
            on_trap(trap, frames);
        }
    }
}

/// [`invoke_component_http_async_linked`] that tells `on_trap` a guest trap and runs under
/// `debug`'s session when one is given.
#[allow(clippy::too_many_arguments)] // Keeps the explicit capability/deadline boundary visible.
pub async fn invoke_component_http_async_reporting(
    bytes: &[u8],
    shared_libs: &[LinkedSharedLib],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    deadline: Option<Duration>,
    cancellation: CancellationToken,
    database: Option<&AsyncDatabaseCapability>,
    bridge: Option<&AsyncBridgeCapability>,
    on_trap: GuestTrapObserver<'_>,
    debug: Option<DebugAttach>,
) -> Result<HttpResponse, String> {
    let observe = guest_trap_observer(on_trap);
    invoke_component_http_async_observed(
        bytes,
        shared_libs,
        request,
        limits,
        fuel,
        deadline,
        cancellation,
        database,
        bridge,
        Some(&observe),
        debug,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Keeps the explicit capability/deadline boundary visible.
async fn invoke_component_http_async_observed(
    bytes: &[u8],
    shared_libs: &[LinkedSharedLib],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    deadline: Option<Duration>,
    cancellation: CancellationToken,
    database: Option<&AsyncDatabaseCapability>,
    bridge: Option<&AsyncBridgeCapability>,
    on_trap: TrapObserver<'_>,
    debug: Option<DebugAttach>,
) -> Result<HttpResponse, String> {
    if cancellation.is_cancelled() {
        return Err("invocation cancelled".into());
    }
    if request.body.len() > limits.max_request_body {
        return Err("request body exceeds host limit".into());
    }
    if request
        .headers
        .iter()
        .any(|(name, value)| !valid_header(name, value))
    {
        return Err("invalid request header".into());
    }
    let engine = async_component_engine_with(debug.is_some())?;
    let component = Component::new(&engine, bytes).map_err(|error| error.to_string())?;
    let mut linker = async_component_linker(&engine)?;
    let deadline_cancellation = cancellation.clone();
    // Time stopped at a breakpoint does not count against the deadline.
    let clock = PauseClock::default();
    let mut host = match database {
        Some(database) => AsyncComponentHost::with_database(
            database.executor.clone(),
            database.policy.clone(),
            cancellation.clone(),
        ),
        None => AsyncComponentHost::with_cancellation(cancellation.clone()),
    };
    if let Some(bridge) = bridge {
        host = host.with_bridge_capability(bridge.clone());
    }
    let mut store = Store::new(&engine, host);
    store.set_fuel(fuel).map_err(|error| error.to_string())?;
    store.set_epoch_deadline(u64::MAX);
    let completed = Arc::new(AtomicBool::new(false));
    let deadline_fired = Arc::new(AtomicBool::new(false));
    let interrupt_engine = engine.clone();
    let interrupt_completed = completed.clone();
    cancellation.on_cancel(move || {
        if !interrupt_completed.load(Ordering::Acquire) {
            interrupt_engine.increment_epoch();
        }
    });
    if let Some(deadline) = deadline {
        store.set_epoch_deadline(1);
        let cancellation = deadline_cancellation;
        let completed = completed.clone();
        let deadline_fired = deadline_fired.clone();
        let clock = clock.clone();
        let started = std::time::Instant::now();
        std::thread::spawn(move || {
            clock.sleep_past(started, deadline, &completed);
            if !completed.load(Ordering::Acquire) {
                deadline_fired.store(true, Ordering::Release);
                cancellation.cancel();
            }
        });
    }

    let instantiated = match link_shared_libs_async(&engine, &mut linker, &mut store, shared_libs).await {
        Ok(()) => bindings::Module::instantiate_async(&mut store, &component, &linker)
            .await
            .map_err(|error| {
                if let Some(observe) = on_trap {
                    observe(&error);
                }
                error.to_string()
            }),
        Err(error) => Err(error),
    };
    let instance = match instantiated {
        Ok(instance) => instance,
        Err(error) => {
            let cleanup = store.data_mut().finish().await;
            if deadline_fired.load(Ordering::Acquire) {
                return Err("deadline exceeded".into());
            }
            if cancellation.is_cancelled() {
                return Err("invocation cancelled".into());
            }
            return match cleanup.first() {
                Some(cleanup_error) => Err(format!(
                    "component instantiation failed: {error}; database cleanup failed: {}",
                    cleanup_error.message
                )),
                None => Err(error.to_string()),
            };
        }
    };
    if let Some(debug) = debug {
        let handler = SessionHandler::new(
            debug.session,
            &debug.module_id,
            &debug.revision,
            debug.idle_timeout,
            clock.clone(),
        );
        // A breakpoint that fails to patch only does not stop; the request still runs.
        let _ = handler.apply_breakpoints(store.as_context_mut());
        store.set_debug_handler(handler);
    }
    let response = instance
        .call_handle(
            &mut store,
            &bindings::protrus::module::types::Request {
                method: request.method,
                path: request.path,
                headers: request.headers,
                body: request.body,
            },
        )
        .await;
    completed.store(true, Ordering::Release);
    // Observed before the finalizer, whose own failure would otherwise hide the trap.
    if let (Err(error), Some(observe)) = (&response, on_trap) {
        observe(error);
    }
    let cleanup = store.data_mut().finish().await;
    if let Some(cleanup_error) = cleanup.first() {
        return Err(format!(
            "database cleanup failed: {}",
            cleanup_error.message
        ));
    }
    if deadline_fired.load(Ordering::Acquire) {
        return Err("deadline exceeded".into());
    }
    if cancellation.is_cancelled() {
        return Err("invocation cancelled".into());
    }
    let response = response
        .map_err(|error| error.to_string())?
        .map_err(|error| format!("guest error: {error:?}"))?;
    if response.body.len() > limits.max_response_body {
        return Err("response body exceeds host limit".into());
    }
    Ok(HttpResponse {
        status: response.status,
        headers: filter_response_headers(response.headers),
        body: response.body,
    })
}

/// Invokes an ABI 2 HTTP component whose bridge stream imports are implemented by the same
/// bounded pull-reader host used by the conformance world. Public HTTP bodies remain bounded.
pub async fn invoke_component_http_stream_async(
    bytes: &[u8],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    host: AsyncStreamingHost,
) -> Result<HttpResponse, String> {
    invoke_component_http_stream_async_linked(bytes, &[], request, limits, fuel, host).await
}

/// [`invoke_component_http_stream_async_linked`] telling `on_trap` a failed call's error.
#[allow(clippy::too_many_arguments)] // Keeps the explicit capability/debug boundary visible.
async fn invoke_component_http_stream_async_observed(
    bytes: &[u8],
    shared_libs: &[LinkedSharedLib],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    host: AsyncStreamingHost,
    on_trap: TrapObserver<'_>,
    debug: Option<DebugAttach>,
) -> Result<HttpResponse, String> {
    invoke_component_http_stream_async_inner(
        bytes,
        shared_libs,
        request,
        limits,
        fuel,
        host,
        on_trap,
        debug,
    )
    .await
}

/// [`invoke_component_http_stream_async`] with `shared_libs` linked into the module's imports.
pub async fn invoke_component_http_stream_async_linked(
    bytes: &[u8],
    shared_libs: &[LinkedSharedLib],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    host: AsyncStreamingHost,
) -> Result<HttpResponse, String> {
    invoke_component_http_stream_async_inner(
        bytes,
        shared_libs,
        request,
        limits,
        fuel,
        host,
        None,
        None,
    )
    .await
}

/// [`invoke_component_http_stream_async_linked`] that tells `on_trap` a guest trap and runs
/// under `debug`'s session when one is given.
#[allow(clippy::too_many_arguments)] // Keeps the explicit capability/debug boundary visible.
pub async fn invoke_component_http_stream_async_reporting(
    bytes: &[u8],
    shared_libs: &[LinkedSharedLib],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    host: AsyncStreamingHost,
    on_trap: GuestTrapObserver<'_>,
    debug: Option<DebugAttach>,
) -> Result<HttpResponse, String> {
    let observe = guest_trap_observer(on_trap);
    invoke_component_http_stream_async_inner(
        bytes,
        shared_libs,
        request,
        limits,
        fuel,
        host,
        Some(&observe),
        debug,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Keeps the explicit capability/debug boundary visible.
async fn invoke_component_http_stream_async_inner(
    bytes: &[u8],
    shared_libs: &[LinkedSharedLib],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    mut host: AsyncStreamingHost,
    on_trap: TrapObserver<'_>,
    debug: Option<DebugAttach>,
) -> Result<HttpResponse, String> {
    if request.body.len() > limits.max_request_body {
        return Err("request body exceeds host limit".into());
    }
    if request
        .headers
        .iter()
        .any(|(name, value)| !valid_header(name, value))
    {
        return Err("invalid request header".into());
    }
    let preparing = std::time::Instant::now();
    let engine = async_component_engine_with(debug.is_some())?;
    let component = Component::new(&engine, bytes).map_err(|error| error.to_string())?;
    let mut linker = async_http_stream_component_linker(&engine)?;
    // Like the ABI 1 deadline, the stream deadline starts once the component is compiled.
    host.defer_deadline(preparing.elapsed());
    // Time stopped at a breakpoint does not count against the stream deadline.
    let clock = PauseClock::default();
    if debug.is_some() {
        host.set_pause_clock(clock.clone());
    }
    let mut store = Store::new(&engine, host);
    store.set_fuel(fuel).map_err(|error| error.to_string())?;
    store.set_epoch_deadline(u64::MAX);
    link_shared_libs_async(&engine, &mut linker, &mut store, shared_libs).await?;
    let instance =
        http_stream_bindings::HttpStreamModule::instantiate_async(&mut store, &component, &linker)
            .await
            .map_err(|error| {
                if let Some(observe) = on_trap {
                    observe(&error);
                }
                error.to_string()
            })?;
    if let Some(debug) = debug {
        let handler = SessionHandler::new(
            debug.session,
            &debug.module_id,
            &debug.revision,
            debug.idle_timeout,
            clock,
        );
        // A breakpoint that fails to patch only does not stop; the request still runs.
        let _ = handler.apply_breakpoints(store.as_context_mut());
        store.set_debug_handler(handler);
    }
    let response = instance
        .call_handle(
            &mut store,
            &http_stream_bindings::protrus::module::types::Request {
                method: request.method,
                path: request.path,
                headers: request.headers,
                body: request.body,
            },
        )
        .await
        .map_err(|error| {
            if let Some(observe) = on_trap {
                observe(&error);
            }
            error.to_string()
        })?
        .map_err(|error| format!("guest error: {error:?}"))?;
    if response.body.len() > limits.max_response_body {
        return Err("response body exceeds host limit".into());
    }
    Ok(HttpResponse {
        status: response.status,
        headers: filter_response_headers(response.headers),
        body: response.body,
    })
}

impl bindings::protrus::module::config::Host for AsyncComponentHost {
    async fn get(&mut self, key: String) -> wasmtime::Result<Option<String>> {
        Ok(self.config.get(&key).cloned())
    }
}

impl bindings::protrus::module::observe::Host for AsyncComponentHost {
    async fn log(
        &mut self,
        _level: bindings::protrus::module::observe::Level,
        _message: String,
    ) -> wasmtime::Result<()> {
        Ok(())
    }

    async fn event(
        &mut self,
        _name: String,
        _attributes: Vec<(String, String)>,
    ) -> wasmtime::Result<()> {
        Ok(())
    }
}

impl bindings::protrus::module::control::Host for AsyncComponentHost {
    async fn cancelled(&mut self) -> wasmtime::Result<bool> {
        Ok(self.cancellation.is_cancelled())
    }
}

impl bindings::protrus::module::bridge::Host for AsyncComponentHost {
    async fn call(
        &mut self,
        service: String,
        version: String,
        input: Vec<u8>,
    ) -> wasmtime::Result<Result<Vec<u8>, bindings::protrus::module::bridge::Failure>> {
        let failure = |code: &str, message: &str| bindings::protrus::module::bridge::Failure {
            code: code.into(),
            message: message.into(),
        };
        if self.cancellation.is_cancelled() {
            return Ok(Err(failure(
                "cancelled",
                "invocation cancellation is active",
            )));
        }
        if self.bridge_calls >= self.bridge_limits.max_calls {
            return Ok(Err(failure("quota_exceeded", "bridge call quota exceeded")));
        }
        if input.len() > self.bridge_limits.max_input_bytes {
            return Ok(Err(failure(
                "input_too_large",
                "bridge input exceeds host limit",
            )));
        }
        let Some(handler) = self
            .bridge_services
            .get(&(service.clone(), version.clone()))
            .or_else(|| {
                self.bridge_services
                    .get(&(BRIDGE_ROUTER.to_owned(), BRIDGE_ROUTER.to_owned()))
            })
            .cloned()
        else {
            return Ok(Err(failure(
                "not_found",
                "bridge service/version is not registered",
            )));
        };
        self.bridge_calls += 1;
        let result =
            self.cancellation
                .await_or_cancel(async move {
                    handler
                        .call_named(&service, &version, &input)
                        .await
                        .map_err(|error| {
                            crate::request_db::DbFailure::new(&error.code, &error.message)
                        })
                })
                .await;
        match result {
            Ok(output) if output.len() > self.bridge_limits.max_output_bytes => Ok(Err(failure(
                "output_too_large",
                "bridge output exceeds host limit",
            ))),
            Ok(output) => Ok(Ok(output)),
            Err(error) => Ok(Err(failure(&error.code, &error.message))),
        }
    }
}

impl bindings::protrus::module::db::Host for AsyncComponentHost {
    async fn begin(
        &mut self,
        scope: String,
    ) -> wasmtime::Result<
        Result<
            Resource<bindings::protrus::module::db::Transaction>,
            bindings::protrus::module::db::Failure,
        >,
    > {
        let Some(session) = self.db_session.as_mut() else {
            return Ok(Err(bindings::protrus::module::db::Failure {
                code: "not_configured".into(),
                message: "async database capability is not configured".into(),
            }));
        };
        let id = session.begin(&scope).await.map_err(Self::db_failure)?;
        let rep = u32::try_from(id.get()).map_err(|_| bindings::protrus::module::db::Failure {
            code: "transaction_quota_exceeded".into(),
            message: "transaction identifier space exhausted".into(),
        })?;
        Ok(Ok(Resource::new_own(rep)))
    }
}

impl bindings::protrus::module::db::HostTransaction for AsyncComponentHost {
    async fn query(
        &mut self,
        self_: Resource<bindings::protrus::module::db::Transaction>,
        statement: String,
        parameters: Vec<u8>,
    ) -> wasmtime::Result<Result<Vec<u8>, bindings::protrus::module::db::Failure>> {
        let Some(session) = self.db_session.as_mut() else {
            return Ok(Err(bindings::protrus::module::db::Failure {
                code: "not_configured".into(),
                message: "async database capability is not configured".into(),
            }));
        };
        Ok(session
            .query(
                TransactionId::from_rep(self_.rep()),
                &statement,
                &parameters,
            )
            .await
            .map_err(Self::db_failure))
    }

    async fn commit(
        &mut self,
        self_: Resource<bindings::protrus::module::db::Transaction>,
    ) -> wasmtime::Result<Result<(), bindings::protrus::module::db::Failure>> {
        let Some(session) = self.db_session.as_mut() else {
            return Ok(Err(bindings::protrus::module::db::Failure {
                code: "not_configured".into(),
                message: "async database capability is not configured".into(),
            }));
        };
        Ok(session
            .commit(TransactionId::from_rep(self_.rep()))
            .await
            .map_err(Self::db_failure))
    }

    async fn rollback(
        &mut self,
        self_: Resource<bindings::protrus::module::db::Transaction>,
    ) -> wasmtime::Result<Result<(), bindings::protrus::module::db::Failure>> {
        let Some(session) = self.db_session.as_mut() else {
            return Ok(Err(bindings::protrus::module::db::Failure {
                code: "not_configured".into(),
                message: "async database capability is not configured".into(),
            }));
        };
        Ok(session
            .rollback(TransactionId::from_rep(self_.rep()))
            .await
            .map_err(Self::db_failure))
    }

    async fn drop(
        &mut self,
        rep: Resource<bindings::protrus::module::db::Transaction>,
    ) -> wasmtime::Result<()> {
        if let Some(session) = self.db_session.as_mut() {
            let _ = session.rollback(TransactionId::from_rep(rep.rep())).await;
        }
        Ok(())
    }
}

/// Host state for the separately versioned pull-stream WIT world. It is a narrow
/// adapter that can be shared by in-process components and authenticated worker frames.
pub struct AsyncStreamingHost {
    cancellation: CancellationToken,
    services: BTreeMap<(String, String), Arc<dyn AsyncStreamBridgeService>>,
    readers: BTreeMap<u32, crate::stream::PullStreamReader>,
    next_reader: u32,
    deadline: std::time::Instant,
    /// Set while the request is under a debug session; stopped time extends `deadline`.
    pause_clock: Option<PauseClock>,
    max_chunk_bytes: usize,
    max_total_bytes: usize,
    limits: BridgeLimits,
    calls: usize,
}

impl AsyncStreamingHost {
    pub fn new(
        cancellation: CancellationToken,
        deadline: std::time::Instant,
        max_chunk_bytes: usize,
        max_total_bytes: usize,
        limits: BridgeLimits,
    ) -> Self {
        Self {
            cancellation,
            services: BTreeMap::new(),
            readers: BTreeMap::new(),
            next_reader: 1,
            deadline,
            pause_clock: None,
            max_chunk_bytes,
            max_total_bytes,
            limits,
            calls: 0,
        }
    }

    fn set_pause_clock(&mut self, clock: PauseClock) {
        self.pause_clock = Some(clock);
    }

    /// Moves the stream deadline back by time spent before the request could run.
    fn defer_deadline(&mut self, by: Duration) {
        self.deadline += by;
    }

    pub fn register(
        &mut self,
        service: String,
        version: String,
        handler: Arc<dyn AsyncStreamBridgeService>,
    ) {
        self.services.insert((service, version), handler);
    }
}

impl stream_bindings::protrus::module::bridge::Host for AsyncStreamingHost {
    async fn call(
        &mut self,
        _service: String,
        _version: String,
        _input: Vec<u8>,
    ) -> wasmtime::Result<Result<Vec<u8>, stream_bindings::protrus::module::bridge::Failure>> {
        Ok(Err(stream_bindings::protrus::module::bridge::Failure {
            code: "unsupported".into(),
            message: "buffered bridge calls are not available in the stream-only world".into(),
        }))
    }

    async fn call_stream(
        &mut self,
        service: String,
        version: String,
        input: Vec<u8>,
    ) -> wasmtime::Result<
        Result<
            Resource<stream_bindings::protrus::module::streams::Reader>,
            stream_bindings::protrus::module::bridge::Failure,
        >,
    > {
        use stream_bindings::protrus::module::bridge::Failure;
        let failure = |code: &str, message: &str| Failure {
            code: code.into(),
            message: message.into(),
        };
        if self.cancellation.is_cancelled() {
            return Ok(Err(failure(
                "cancelled",
                "invocation cancellation is active",
            )));
        }
        if input.len() > self.limits.max_input_bytes {
            return Ok(Err(failure(
                "input_too_large",
                "stream bridge input exceeds host limit",
            )));
        }
        if self.calls >= self.limits.max_calls {
            return Ok(Err(failure(
                "quota_exceeded",
                "stream bridge call quota exceeded",
            )));
        }
        let Some(handler) = self
            .services
            .get(&(service.clone(), version.clone()))
            .or_else(|| self.services.get(&("*".into(), "*".into())))
            .cloned()
        else {
            return Ok(Err(failure("not_found", "stream bridge is not registered")));
        };
        self.calls += 1;
        let producer = match handler.open(&service, &version, &input).await {
            Ok(producer) => producer,
            Err(error) => return Ok(Err(failure(&error.code, &error.message))),
        };
        let reader = match crate::stream::PullStreamReader::new(
            producer,
            self.cancellation.clone(),
            self.deadline,
            self.max_chunk_bytes,
            self.max_total_bytes,
        ) {
            Ok(reader) => reader.with_pause_clock(self.pause_clock.clone()),
            Err(error) => return Ok(Err(failure(error.code, &error.message))),
        };
        let rep = self.next_reader;
        self.next_reader = self
            .next_reader
            .checked_add(1)
            .ok_or_else(|| wasmtime::Error::msg("stream reader resource ids exhausted"))?;
        self.readers.insert(rep, reader);
        Ok(Ok(Resource::new_own(rep)))
    }
}

impl stream_bindings::protrus::module::streams::Host for AsyncStreamingHost {}

impl stream_bindings::protrus::module::streams::HostReader for AsyncStreamingHost {
    async fn read(
        &mut self,
        self_: Resource<stream_bindings::protrus::module::streams::Reader>,
        credit: u32,
    ) -> wasmtime::Result<
        Result<
            stream_bindings::protrus::module::streams::Chunk,
            stream_bindings::protrus::module::streams::Failure,
        >,
    > {
        let Some(reader) = self.readers.get_mut(&self_.rep()) else {
            return Ok(Err(stream_bindings::protrus::module::streams::Failure {
                code: "closed".into(),
                message: "unknown stream reader".into(),
            }));
        };
        Ok(reader
            .read(credit as usize)
            .map(|chunk| stream_bindings::protrus::module::streams::Chunk {
                sequence: chunk.sequence,
                bytes: chunk.bytes,
                eof: chunk.eof,
            })
            .map_err(|error| stream_bindings::protrus::module::streams::Failure {
                code: error.code.into(),
                message: error.message,
            }))
    }

    async fn close(
        &mut self,
        self_: Resource<stream_bindings::protrus::module::streams::Reader>,
    ) -> wasmtime::Result<Result<(), stream_bindings::protrus::module::streams::Failure>> {
        let Some(mut reader) = self.readers.remove(&self_.rep()) else {
            return Ok(Ok(()));
        };
        Ok(reader
            .close()
            .map_err(|error| stream_bindings::protrus::module::streams::Failure {
                code: error.code.into(),
                message: error.message,
            }))
    }

    async fn drop(
        &mut self,
        rep: Resource<stream_bindings::protrus::module::streams::Reader>,
    ) -> wasmtime::Result<()> {
        self.readers.remove(&rep.rep());
        Ok(())
    }
}

impl http_stream_bindings::protrus::module::bridge::Host for AsyncStreamingHost {
    async fn call(
        &mut self,
        _service: String,
        _version: String,
        _input: Vec<u8>,
    ) -> wasmtime::Result<Result<Vec<u8>, http_stream_bindings::protrus::module::bridge::Failure>>
    {
        Ok(Err(
            http_stream_bindings::protrus::module::bridge::Failure {
                code: "unsupported".into(),
                message: "ABI 2 HTTP streaming host only exposes call-stream".into(),
            },
        ))
    }

    async fn call_stream(
        &mut self,
        service: String,
        version: String,
        input: Vec<u8>,
    ) -> wasmtime::Result<
        Result<
            Resource<http_stream_bindings::protrus::module::streams::Reader>,
            http_stream_bindings::protrus::module::bridge::Failure,
        >,
    > {
        use http_stream_bindings::protrus::module::bridge::Failure;
        let failure = |code: &str, message: &str| Failure {
            code: code.into(),
            message: message.into(),
        };
        if self.cancellation.is_cancelled() {
            return Ok(Err(failure(
                "cancelled",
                "invocation cancellation is active",
            )));
        }
        if input.len() > self.limits.max_input_bytes {
            return Ok(Err(failure(
                "input_too_large",
                "stream bridge input exceeds host limit",
            )));
        }
        if self.calls >= self.limits.max_calls {
            return Ok(Err(failure(
                "quota_exceeded",
                "stream bridge call quota exceeded",
            )));
        }
        let Some(handler) = self
            .services
            .get(&(service.clone(), version.clone()))
            .or_else(|| self.services.get(&("*".into(), "*".into())))
            .cloned()
        else {
            return Ok(Err(failure("not_found", "stream bridge is not registered")));
        };
        self.calls += 1;
        let producer = match handler.open(&service, &version, &input).await {
            Ok(producer) => producer,
            Err(error) => return Ok(Err(failure(&error.code, &error.message))),
        };
        let reader = match crate::stream::PullStreamReader::new(
            producer,
            self.cancellation.clone(),
            self.deadline,
            self.max_chunk_bytes,
            self.max_total_bytes,
        ) {
            Ok(reader) => reader.with_pause_clock(self.pause_clock.clone()),
            Err(error) => return Ok(Err(failure(error.code, &error.message))),
        };
        let rep = self.next_reader;
        self.next_reader = self
            .next_reader
            .checked_add(1)
            .ok_or_else(|| wasmtime::Error::msg("stream reader resource ids exhausted"))?;
        self.readers.insert(rep, reader);
        Ok(Ok(Resource::new_own(rep)))
    }
}

impl http_stream_bindings::protrus::module::streams::Host for AsyncStreamingHost {}

impl http_stream_bindings::protrus::module::streams::HostReader for AsyncStreamingHost {
    async fn read(
        &mut self,
        self_: Resource<http_stream_bindings::protrus::module::streams::Reader>,
        credit: u32,
    ) -> wasmtime::Result<
        Result<
            http_stream_bindings::protrus::module::streams::Chunk,
            http_stream_bindings::protrus::module::streams::Failure,
        >,
    > {
        let Some(reader) = self.readers.get_mut(&self_.rep()) else {
            return Ok(Err(
                http_stream_bindings::protrus::module::streams::Failure {
                    code: "closed".into(),
                    message: "unknown stream reader".into(),
                },
            ));
        };
        Ok(reader
            .read(credit as usize)
            .map(
                |chunk| http_stream_bindings::protrus::module::streams::Chunk {
                    sequence: chunk.sequence,
                    bytes: chunk.bytes,
                    eof: chunk.eof,
                },
            )
            .map_err(
                |error| http_stream_bindings::protrus::module::streams::Failure {
                    code: error.code.into(),
                    message: error.message,
                },
            ))
    }

    async fn close(
        &mut self,
        self_: Resource<http_stream_bindings::protrus::module::streams::Reader>,
    ) -> wasmtime::Result<Result<(), http_stream_bindings::protrus::module::streams::Failure>> {
        let Some(mut reader) = self.readers.remove(&self_.rep()) else {
            return Ok(Ok(()));
        };
        Ok(reader.close().map_err(|error| {
            http_stream_bindings::protrus::module::streams::Failure {
                code: error.code.into(),
                message: error.message,
            }
        }))
    }

    async fn drop(
        &mut self,
        rep: Resource<http_stream_bindings::protrus::module::streams::Reader>,
    ) -> wasmtime::Result<()> {
        self.readers.remove(&rep.rep());
        Ok(())
    }
}

pub fn async_http_stream_component_linker(
    engine: &Engine,
) -> Result<Linker<AsyncStreamingHost>, String> {
    let mut linker = Linker::new(engine);
    http_stream_bindings::protrus::module::bridge::add_to_linker::<
        AsyncStreamingHost,
        HasSelf<AsyncStreamingHost>,
    >(&mut linker, |host| host)
    .map_err(|error| error.to_string())?;
    http_stream_bindings::protrus::module::streams::add_to_linker::<
        AsyncStreamingHost,
        HasSelf<AsyncStreamingHost>,
    >(&mut linker, |host| host)
    .map_err(|error| error.to_string())?;
    Ok(linker)
}

pub fn async_stream_component_linker(
    engine: &Engine,
) -> Result<Linker<AsyncStreamingHost>, String> {
    let mut linker = Linker::new(engine);
    stream_bindings::protrus::module::bridge::add_to_linker::<
        AsyncStreamingHost,
        HasSelf<AsyncStreamingHost>,
    >(&mut linker, |host| host)
    .map_err(|error| error.to_string())?;
    stream_bindings::protrus::module::streams::add_to_linker::<
        AsyncStreamingHost,
        HasSelf<AsyncStreamingHost>,
    >(&mut linker, |host| host)
    .map_err(|error| error.to_string())?;
    Ok(linker)
}

/// Runs the v0.2 stream conformance world through its generated bindings and linker.
/// Production HTTP modules still need to adopt this versioned world before deployment.
pub async fn invoke_stream_component(
    bytes: &[u8],
    service: &str,
    version: &str,
    input: Vec<u8>,
    host: AsyncStreamingHost,
    fuel: u64,
) -> Result<Vec<u8>, String> {
    let engine = async_component_engine()?;
    let component = Component::new(&engine, bytes).map_err(|error| error.to_string())?;
    let linker = async_stream_component_linker(&engine)?;
    let mut store = Store::new(&engine, host);
    store.set_fuel(fuel).map_err(|error| error.to_string())?;
    let instance =
        stream_bindings::StreamModule::instantiate_async(&mut store, &component, &linker)
            .await
            .map_err(|error| error.to_string())?;
    let response = instance
        .call_consume(&mut store, service, version, &input)
        .await
        .map_err(|error| error.to_string())?
        .map_err(|failure| format!("stream bridge {}: {}", failure.code, failure.message))?;
    Ok(response)
}

pub fn async_component_linker(engine: &Engine) -> Result<Linker<AsyncComponentHost>, String> {
    let mut linker = Linker::new(engine);
    bindings::protrus::module::config::add_to_linker::<
        AsyncComponentHost,
        HasSelf<AsyncComponentHost>,
    >(&mut linker, |host: &mut AsyncComponentHost| host)
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::observe::add_to_linker::<
        AsyncComponentHost,
        HasSelf<AsyncComponentHost>,
    >(&mut linker, |host: &mut AsyncComponentHost| host)
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::control::add_to_linker::<
        AsyncComponentHost,
        HasSelf<AsyncComponentHost>,
    >(&mut linker, |host: &mut AsyncComponentHost| host)
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::bridge::add_to_linker::<
        AsyncComponentHost,
        HasSelf<AsyncComponentHost>,
    >(&mut linker, |host: &mut AsyncComponentHost| host)
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::db::add_to_linker::<AsyncComponentHost, HasSelf<AsyncComponentHost>>(
        &mut linker,
        |host: &mut AsyncComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    Ok(linker)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::component_host::BridgeLimits;
    use crate::request_db::{AsyncDbTransaction, DbFuture};
    use std::collections::BTreeSet;
    use std::sync::Mutex;
    use wasmtime::Store;
    use wasmtime::component::Component;

    #[test]
    fn request_timeout_is_off_at_zero_and_under_a_debug_session() {
        let timeout = RequestTimeout::default();
        assert_eq!(timeout.watchdog(false), None);
        timeout.set_millis(2000);
        assert_eq!(timeout.watchdog(false), Some(Duration::from_millis(2000)));
        assert_eq!(timeout.watchdog(true), None);
    }

    #[test]
    fn only_a_watchdog_deadline_is_reported_as_module_execution_timeout() {
        assert_eq!(watchdog_error("deadline exceeded".into(), true), MODULE_EXECUTION_TIMEOUT);
        assert_eq!(watchdog_error("deadline exceeded".into(), false), "deadline exceeded");
        assert_eq!(watchdog_error("fuel exhausted".into(), true), "fuel exhausted");
    }

    #[test]
    fn async_component_engine_enables_component_execution() {
        let engine = async_component_engine().expect("async component engine must initialize");
        async_component_linker(&engine).expect("async component linker must initialize");
        async_stream_component_linker(&engine).expect("stream ABI linker must initialize");
    }

    struct TestStreamProducer {
        bytes: Vec<u8>,
        offset: usize,
        closes: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl crate::stream::StreamProducer for TestStreamProducer {
        fn read(&mut self, credit: usize) -> Result<Option<Vec<u8>>, crate::stream::StreamFailure> {
            if self.offset == self.bytes.len() {
                return Ok(None);
            }
            let end = (self.offset + credit).min(self.bytes.len());
            let chunk = self.bytes[self.offset..end].to_vec();
            self.offset = end;
            Ok(Some(chunk))
        }
        fn close(&mut self) -> Result<(), crate::stream::StreamFailure> {
            self.closes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }
    struct TestStreamBridge(Arc<std::sync::atomic::AtomicUsize>);
    impl AsyncStreamBridgeService for TestStreamBridge {
        fn open(&self, _service: &str, _version: &str, input: &[u8]) -> StreamProducerFuture<'_> {
            let bytes = input.to_vec();
            let closes = self.0.clone();
            Box::pin(async move {
                Ok(Box::new(TestStreamProducer {
                    bytes,
                    offset: 0,
                    closes,
                }) as Box<dyn crate::stream::StreamProducer>)
            })
        }
    }

    #[tokio::test]
    async fn generated_stream_hostcalls_open_read_and_close_one_reader() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let closes = Arc::new(AtomicUsize::new(0));
        let mut host = AsyncStreamingHost::new(
            CancellationToken::default(),
            std::time::Instant::now() + Duration::from_secs(2),
            4,
            8,
            BridgeLimits::default(),
        );
        host.register(
            "blob".into(),
            "1".into(),
            Arc::new(TestStreamBridge(closes.clone())),
        );
        let resource = stream_bindings::protrus::module::bridge::Host::call_stream(
            &mut host,
            "blob".into(),
            "1".into(),
            b"abcdef".to_vec(),
        )
        .await
        .unwrap()
        .unwrap();
        let first = stream_bindings::protrus::module::streams::HostReader::read(
            &mut host,
            Resource::new_borrow(resource.rep()),
            4,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(first.sequence, 0);
        assert_eq!(first.bytes, b"abcd");
        let second = stream_bindings::protrus::module::streams::HostReader::read(
            &mut host,
            Resource::new_borrow(resource.rep()),
            4,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(second.sequence, 1);
        assert_eq!(second.bytes, b"ef");
        let eof = stream_bindings::protrus::module::streams::HostReader::read(
            &mut host,
            Resource::new_borrow(resource.rep()),
            4,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(eof.eof);
        stream_bindings::protrus::module::streams::HostReader::close(
            &mut host,
            Resource::new_borrow(resource.rep()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn wasi_free_rust_fixture_instantiates_on_async_linker() {
        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("WASI-free fixture is built before this test");
        let engine = async_component_engine().unwrap();
        let component = Component::new(&engine, bytes).unwrap();
        let linker = async_component_linker(&engine).unwrap();
        let mut store = Store::new(&engine, AsyncComponentHost::default());
        store.set_fuel(100_000).unwrap();
        store.set_epoch_deadline(u64::MAX);
        let instance = bindings::Module::instantiate_async(&mut store, &component, &linker)
            .await
            .expect("WASI-free fixture must instantiate on async linker");
        let response = instance
            .call_handle(
                &mut store,
                &bindings::protrus::module::types::Request {
                    method: "GET".into(),
                    path: "/async".into(),
                    headers: vec![],
                    body: vec![],
                },
            )
            .await
            .expect("async handle call must not trap")
            .expect("fixture handle must return a response");
        assert_eq!(response.status, 200);
    }

    #[tokio::test]
    async fn async_invocation_boundary_returns_fixture_response() {
        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("WASI-free fixture is built before this test");
        let response = invoke_component_http_async(
            &bytes,
            HttpRequest {
                method: "GET".into(),
                path: "/async".into(),
                headers: vec![],
                body: vec![],
            },
            HttpLimits::default(),
            100_000,
            None,
            CancellationToken::default(),
            None,
            None,
        )
        .await
        .expect("async invocation boundary must return the fixture response");
        assert_eq!(response.status, 200);
    }

    #[tokio::test]
    async fn async_invocation_boundary_reaches_guest_bridge_capability() {
        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("WASI-free fixture is built before this test");
        let capability = AsyncBridgeCapability {
            service: "echo".into(),
            version: "1".into(),
            handler: Arc::new(EchoBridge),
            limits: BridgeLimits::default(),
        };
        let response = invoke_component_http_async(
            &bytes,
            HttpRequest {
                method: "GET".into(),
                path: "/bridge".into(),
                headers: vec![],
                body: vec![],
            },
            HttpLimits::default(),
            100_000,
            None,
            CancellationToken::default(),
            None,
            Some(&capability),
        )
        .await
        .unwrap();
        assert_eq!(response.body, b"guest-bridge");
    }

    #[tokio::test]
    async fn async_invocation_boundary_rejects_cancelled_request_before_loading() {
        let cancellation = CancellationToken::default();
        cancellation.cancel();
        assert_eq!(
            invoke_component_http_async(
                b"not a component",
                HttpRequest {
                    method: "GET".into(),
                    path: "/async".into(),
                    headers: vec![],
                    body: vec![],
                },
                HttpLimits::default(),
                100_000,
                None,
                cancellation,
                None,
                None,
            )
            .await
            .unwrap_err(),
            "invocation cancelled"
        );
    }

    #[derive(Default)]
    struct Recorder(Arc<Mutex<Vec<String>>>);

    struct EchoBridge;
    impl AsyncBridgeService for EchoBridge {
        fn call(&self, input: &[u8]) -> BridgeFuture<'_> {
            let input = input.to_vec();
            Box::pin(async move { Ok(input) })
        }
    }

    #[tokio::test]
    async fn async_bridge_enforces_registration_and_bounded_echo() {
        let mut host = AsyncComponentHost::default().with_bridge_service(
            "echo",
            "1",
            Arc::new(EchoBridge),
            BridgeLimits {
                max_calls: 1,
                max_input_bytes: 8,
                max_output_bytes: 8,
            },
        );
        let output = <AsyncComponentHost as bindings::protrus::module::bridge::Host>::call(
            &mut host,
            "echo".into(),
            "1".into(),
            b"hello".to_vec(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(output, b"hello");
        let error = <AsyncComponentHost as bindings::protrus::module::bridge::Host>::call(
            &mut host,
            "echo".into(),
            "1".into(),
            b"again".to_vec(),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.code, "quota_exceeded");
    }

    #[tokio::test]
    async fn async_bridge_cancellation_interrupts_pending_handler() {
        struct PendingBridge;
        impl AsyncBridgeService for PendingBridge {
            fn call(&self, _input: &[u8]) -> BridgeFuture<'_> {
                Box::pin(async { std::future::pending::<Result<Vec<u8>, BridgeFailure>>().await })
            }
        }

        let cancellation = CancellationToken::default();
        let mut host = AsyncComponentHost::with_cancellation(cancellation.clone())
            .with_bridge_service(
                "pending",
                "1",
                Arc::new(PendingBridge),
                BridgeLimits::default(),
            );
        let task = tokio::spawn(async move {
            <AsyncComponentHost as bindings::protrus::module::bridge::Host>::call(
                &mut host,
                "pending".into(),
                "1".into(),
                vec![],
            )
            .await
            .unwrap()
            .unwrap_err()
        });
        tokio::task::yield_now().await;
        cancellation.cancel();
        let error = task.await.unwrap();
        assert_eq!(error.code, "cancelled");
    }

    #[tokio::test]
    async fn async_invocation_deadline_interrupts_pending_bridge() {
        struct PendingBridge;
        impl AsyncBridgeService for PendingBridge {
            fn call(&self, _input: &[u8]) -> BridgeFuture<'_> {
                Box::pin(async { std::future::pending::<Result<Vec<u8>, BridgeFailure>>().await })
            }
        }

        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("WASI-free fixture is built before this test");
        let capability = AsyncBridgeCapability {
            service: "echo".into(),
            version: "1".into(),
            handler: Arc::new(PendingBridge),
            limits: BridgeLimits::default(),
        };
        let error = invoke_component_http_async(
            &bytes,
            HttpRequest {
                method: "GET".into(),
                path: "/bridge".into(),
                headers: vec![],
                body: vec![],
            },
            HttpLimits::default(),
            100_000,
            Some(Duration::from_millis(25)),
            CancellationToken::default(),
            None,
            Some(&capability),
        )
        .await
        .unwrap_err();
        assert_eq!(error, "deadline exceeded");
    }

    impl AsyncDbExecutor for Recorder {
        fn begin(&self, scope: &str) -> DbFuture<'_, Box<dyn AsyncDbTransaction>> {
            let events = self.0.clone();
            let scope = scope.to_owned();
            Box::pin(async move {
                events.lock().unwrap().push(format!("begin:{scope}"));
                Ok(Box::new(RecordedTransaction { events }) as Box<dyn AsyncDbTransaction>)
            })
        }
    }

    struct RecordedTransaction {
        events: Arc<Mutex<Vec<String>>>,
    }

    impl AsyncDbTransaction for RecordedTransaction {
        fn query(&mut self, _statement: &str, _parameters: &[u8]) -> DbFuture<'_, Vec<u8>> {
            let events = self.events.clone();
            Box::pin(async move {
                events.lock().unwrap().push("query".into());
                Ok(b"[]".to_vec())
            })
        }

        fn commit(&mut self) -> DbFuture<'_, ()> {
            let events = self.events.clone();
            Box::pin(async move {
                events.lock().unwrap().push("commit".into());
                Ok(())
            })
        }

        fn rollback(&mut self) -> DbFuture<'_, ()> {
            let events = self.events.clone();
            Box::pin(async move {
                events.lock().unwrap().push("rollback".into());
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn database_hostcalls_use_request_session_and_finish_rolls_back() {
        let recorder = Arc::new(Recorder::default());
        let events = recorder.0.clone();
        let policy = DbPolicy {
            allowed_scopes: BTreeSet::from(["orders".into()]),
            ..DbPolicy::default()
        };
        let mut host =
            AsyncComponentHost::with_database(recorder, policy, CancellationToken::default());
        let transaction = <AsyncComponentHost as bindings::protrus::module::db::Host>::begin(
            &mut host,
            "orders".into(),
        )
        .await
        .unwrap()
        .unwrap();
        let result = <AsyncComponentHost as bindings::protrus::module::db::HostTransaction>::query(
            &mut host,
            transaction,
            "select 1".into(),
            vec![],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result, b"[]");
        assert!(host.finish().await.is_empty());
        assert_eq!(
            *events.lock().unwrap(),
            vec!["begin:orders", "query", "rollback"]
        );
    }
}
