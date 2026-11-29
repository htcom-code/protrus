use crate::record_invocation_trace;
use crate::request_db::{DbExecutor, DbPolicy, RequestDbSession, TransactionId};
use arc_swap::ArcSwap;
use protrus_core::{ModuleId, ModuleRecord, RuntimeError};
use protrus_observe::TraceStore;
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use std::time::Instant;
use crate::shared_lib::{LinkedSharedLib, link_shared_libs};
use wasmtime::component::{Component, HasSelf, Linker, Resource};
use wasmtime::{Config, Engine, Store};

mod bindings {
    wasmtime::component::bindgen!({
        path: "../../poc/module-component/wit",
        world: "module",
    });
}

/// Request-owned cancellation state shared by hostcalls and the guest-visible control import.
#[derive(Default)]
struct CancellationState {
    cancelled: AtomicBool,
    waiter: Mutex<Option<Waker>>,
    callbacks: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
}

#[derive(Clone, Default)]
pub struct CancellationToken(Arc<CancellationState>);

impl CancellationToken {
    pub fn cancel(&self) {
        if self.0.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(waiter) = self
            .0
            .waiter
            .lock()
            .expect("cancellation waiter lock")
            .take()
        {
            waiter.wake();
        }
        let callbacks = std::mem::take(
            &mut *self
                .0
                .callbacks
                .lock()
                .expect("cancellation callbacks lock"),
        );
        for callback in callbacks {
            callback();
        }
    }

    /// Registers a one-shot action that runs when this request is cancelled. If cancellation
    /// already happened, the action runs immediately.
    pub fn on_cancel(&self, callback: impl FnOnce() + Send + 'static) {
        let mut callback = Some(Box::new(callback) as Box<dyn FnOnce() + Send>);
        let mut callbacks = self
            .0
            .callbacks
            .lock()
            .expect("cancellation callbacks lock");
        if self.is_cancelled() {
            drop(callbacks);
            callback.take().expect("callback present")();
        } else {
            callbacks.push(callback.take().expect("callback present"));
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(Ordering::Acquire)
    }

    /// Awaits a driver future while making cancellation observable without a Tokio dependency.
    /// Dropping the driver future on cancellation is intentional: adapter implementations own the
    /// driver-specific close/rollback escalation, while the request finalizer rolls back any
    /// transaction that was already admitted.
    pub(crate) async fn await_or_cancel<T>(
        &self,
        future: impl std::future::Future<Output = Result<T, crate::request_db::DbFailure>>,
    ) -> Result<T, crate::request_db::DbFailure> {
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|context: &mut Context<'_>| {
            if self.is_cancelled() {
                return Poll::Ready(Err(crate::request_db::DbFailure {
                    code: "cancelled".into(),
                    message: "invocation cancellation is active".into(),
                }));
            }
            *self.0.waiter.lock().expect("cancellation waiter lock") =
                Some(context.waker().clone());
            if self.is_cancelled() {
                return Poll::Ready(Err(crate::request_db::DbFailure {
                    code: "cancelled".into(),
                    message: "invocation cancellation is active".into(),
                }));
            }
            future.as_mut().poll(context)
        })
        .await
    }
}

/// Bounded use of the P2 config and observe capabilities for one invocation.
#[derive(Clone, Copy, Debug)]
pub struct HostcallLimits {
    pub max_config_reads: usize,
    pub max_observe_events: usize,
    pub max_observe_attributes: usize,
}

impl Default for HostcallLimits {
    fn default() -> Self {
        Self {
            max_config_reads: 32,
            max_observe_events: 64,
            max_observe_attributes: 16,
        }
    }
}

/// Bounds bridge traffic independently of HTTP body limits.
#[derive(Clone, Copy, Debug)]
pub struct BridgeLimits {
    pub max_calls: usize,
    pub max_input_bytes: usize,
    pub max_output_bytes: usize,
}

impl Default for BridgeLimits {
    fn default() -> Self {
        Self {
            max_calls: 16,
            max_input_bytes: 64 * 1024,
            max_output_bytes: 64 * 1024,
        }
    }
}

/// Sanitized metadata retained for audit/trace correlation; raw payloads are never retained.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeCall {
    pub service: String,
    pub version: String,
    pub input_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeFailure {
    pub code: String,
    pub message: String,
}

/// An exact name/version host integration, not a Java interface or bean proxy.
pub trait BridgeService: Send + Sync {
    fn call(&self, input: &[u8]) -> Result<Vec<u8>, BridgeFailure>;
}

/// Deployment-owned database capability configuration. Each invocation makes a fresh
/// `RequestDbSession` from this immutable adapter/policy pair; transactions never survive a
/// route revision, request, or component Store.
#[derive(Clone)]
pub struct DatabaseCapability {
    executor: Arc<dyn DbExecutor>,
    policy: DbPolicy,
}

/// Immutable module-to-database policy snapshot. The host application owns registration; module
/// artifacts cannot select a DSN, credential, or another module's scope at deploy time.
pub struct DatabaseCapabilityRegistry {
    entries: ArcSwap<BTreeMap<ModuleId, DatabaseCapability>>,
}

impl Default for DatabaseCapabilityRegistry {
    fn default() -> Self {
        Self {
            entries: ArcSwap::from_pointee(BTreeMap::new()),
        }
    }
}

impl DatabaseCapabilityRegistry {
    pub fn resolve(&self, module_id: &ModuleId) -> Option<DatabaseCapability> {
        self.entries.load().get(module_id).cloned()
    }

    pub fn grant(&self, module_id: ModuleId, capability: DatabaseCapability) {
        let current = self.entries.load_full();
        let mut next = current.as_ref().clone();
        next.insert(module_id, capability);
        self.entries.store(Arc::new(next));
    }

    pub fn revoke(&self, module_id: &ModuleId) {
        let current = self.entries.load_full();
        let mut next = current.as_ref().clone();
        next.remove(module_id);
        self.entries.store(Arc::new(next));
    }
}

impl DatabaseCapability {
    pub fn new(executor: Arc<dyn DbExecutor>, policy: DbPolicy) -> Self {
        Self { executor, policy }
    }
}

#[derive(Default)]
pub struct ComponentHost {
    pub config: std::collections::BTreeMap<String, String>,
    pub events: Vec<(String, Vec<(String, String)>)>,
    pub cancellation: CancellationToken,
    pub hostcall_limits: HostcallLimits,
    pub bridge_limits: BridgeLimits,
    pub bridge_services: BTreeMap<(String, String), Arc<dyn BridgeService>>,
    pub bridge_calls: Vec<BridgeCall>,
    db_session: Option<RequestDbSession>,
    config_reads: usize,
}

impl ComponentHost {
    pub fn with_database(mut self, executor: Arc<dyn DbExecutor>, policy: DbPolicy) -> Self {
        self.db_session = Some(RequestDbSession::new(
            executor,
            policy,
            self.cancellation.clone(),
        ));
        self
    }
}

impl bindings::protrus::module::control::Host for ComponentHost {
    fn cancelled(&mut self) -> bool {
        self.cancellation.is_cancelled()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}
#[derive(Clone, Copy, Debug)]
pub struct HttpLimits {
    pub max_request_body: usize,
    pub max_response_body: usize,
}

/// Immutable component target selected by a route snapshot. It pins bytes and deployment revision
/// together, while each `invoke` creates its own cancellation group and TraceStore record.
#[derive(Clone)]
pub struct ComponentInvocation {
    pub record: ModuleRecord,
    bytes: Arc<[u8]>,
    pub limits: HttpLimits,
    pub fuel: u64,
    pub deadline: Duration,
    traces: Arc<TraceStore>,
    database: Option<DatabaseCapability>,
    shared_libs: Vec<LinkedSharedLib>,
}

/// Immutable lookup table shared with a route snapshot. Keys include revision so an old request
/// cannot silently switch to a newer component after it has resolved its RouteTarget.
pub struct ComponentInvocationRegistry {
    entries: ArcSwap<BTreeMap<(ModuleId, protrus_core::Revision), Arc<ComponentInvocation>>>,
    database_capabilities: Arc<DatabaseCapabilityRegistry>,
}

impl Default for ComponentInvocationRegistry {
    fn default() -> Self {
        Self {
            entries: ArcSwap::from_pointee(BTreeMap::new()),
            database_capabilities: Arc::new(DatabaseCapabilityRegistry::default()),
        }
    }
}

impl ComponentInvocationRegistry {
    pub fn with_database_capabilities(
        database_capabilities: Arc<DatabaseCapabilityRegistry>,
    ) -> Self {
        Self {
            entries: ArcSwap::from_pointee(BTreeMap::new()),
            database_capabilities,
        }
    }

    pub fn database_capabilities(&self) -> Arc<DatabaseCapabilityRegistry> {
        self.database_capabilities.clone()
    }

    pub fn resolve(
        &self,
        module_id: &ModuleId,
        revision: &protrus_core::Revision,
    ) -> Option<Arc<ComponentInvocation>> {
        self.entries
            .load()
            .get(&(module_id.clone(), revision.clone()))
            .cloned()
    }

    pub fn install(&self, invocation: Arc<ComponentInvocation>) {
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

    /// Installs a component invocation only from the artifact selected by the deployment record.
    /// Signature trust remains the deployment gate's responsibility; this adapter binds the
    /// already verified artifact bytes, digest, module identity, and revision as one target.
    pub fn install_verified_artifact(
        &self,
        record: ModuleRecord,
        signed: &protrus_artifact::SignedArtifact,
        limits: HttpLimits,
        fuel: u64,
        deadline: Duration,
        traces: Arc<TraceStore>,
    ) -> Result<Arc<ComponentInvocation>, String> {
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
        let invocation = ComponentInvocation::new(record, bytes, limits, fuel, deadline, traces);
        let invocation = match self
            .database_capabilities
            .resolve(&invocation.record.module_id)
        {
            Some(database) => invocation.with_database(database),
            None => invocation,
        };
        let invocation = Arc::new(invocation);
        self.install(invocation.clone());
        Ok(invocation)
    }

    pub fn remove(&self, module_id: &ModuleId, revision: &protrus_core::Revision) {
        let current = self.entries.load_full();
        let mut next = current.as_ref().clone();
        next.remove(&(module_id.clone(), revision.clone()));
        self.entries.store(Arc::new(next));
    }
}

impl ComponentInvocation {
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
            traces,
            database: None,
            shared_libs: Vec::new(),
        }
    }

    pub fn with_database(mut self, database: DatabaseCapability) -> Self {
        self.database = Some(database);
        self
    }

    /// Links `shared_libs`, in order, into every invocation of this revision.
    pub fn with_shared_libs(mut self, shared_libs: Vec<LinkedSharedLib>) -> Self {
        self.shared_libs = shared_libs;
        self
    }

    pub fn invoke(
        &self,
        request: HttpRequest,
        epoch_millis: u64,
        trace_id: Option<String>,
    ) -> Result<HttpResponse, String> {
        invoke_component_http_traced_with_database(
            &self.bytes,
            request,
            self.limits,
            self.fuel,
            CancellationToken::default(),
            Some(self.deadline),
            self.database.as_ref(),
            &self.shared_libs,
            ComponentTraceContext {
                store: &self.traces,
                record: &self.record,
                epoch_millis,
                trace_id,
            },
        )
    }
}

/// Metadata owned by the host adapter that records a completed component request to TraceStore.
pub struct ComponentTraceContext<'a> {
    pub store: &'a TraceStore,
    pub record: &'a ModuleRecord,
    pub epoch_millis: u64,
    pub trace_id: Option<String>,
}
impl Default for HttpLimits {
    fn default() -> Self {
        Self {
            max_request_body: 1024 * 1024,
            max_response_body: 1024 * 1024,
        }
    }
}

pub(crate) fn valid_header(name: &str, value: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
        && !value.contains(['\r', '\n'])
}
pub(crate) fn filter_response_headers(headers: Vec<(String, String)>) -> Vec<(String, String)> {
    headers
        .into_iter()
        .filter(|(name, value)| {
            valid_header(name, value)
                && !matches!(
                    name.to_ascii_lowercase().as_str(),
                    "connection"
                        | "keep-alive"
                        | "proxy-authenticate"
                        | "proxy-authorization"
                        | "te"
                        | "trailer"
                        | "transfer-encoding"
                        | "upgrade"
                        | "content-length"
                )
        })
        .collect()
}

impl bindings::protrus::module::config::Host for ComponentHost {
    fn get(&mut self, key: String) -> Option<String> {
        if self.cancellation.is_cancelled()
            || self.config_reads >= self.hostcall_limits.max_config_reads
        {
            return None;
        }
        self.config_reads += 1;
        self.config.get(&key).cloned()
    }
}

impl bindings::protrus::module::observe::Host for ComponentHost {
    fn log(&mut self, _level: bindings::protrus::module::observe::Level, _message: String) {}
    fn event(&mut self, name: String, attributes: Vec<(String, String)>) {
        if self.cancellation.is_cancelled()
            || self.events.len() >= self.hostcall_limits.max_observe_events
            || attributes.len() > self.hostcall_limits.max_observe_attributes
        {
            return;
        }
        self.events.push((name, attributes));
    }
}

impl bindings::protrus::module::bridge::Host for ComponentHost {
    fn call(
        &mut self,
        service: String,
        version: String,
        input: Vec<u8>,
    ) -> Result<Vec<u8>, bindings::protrus::module::bridge::Failure> {
        let failure = |code: &str, message: &str| bindings::protrus::module::bridge::Failure {
            code: code.into(),
            message: message.into(),
        };
        if self.cancellation.is_cancelled() {
            return Err(failure("cancelled", "invocation cancellation is active"));
        }
        if self.bridge_calls.len() >= self.bridge_limits.max_calls {
            return Err(failure("quota_exceeded", "bridge call quota exceeded"));
        }
        if input.len() > self.bridge_limits.max_input_bytes {
            return Err(failure(
                "input_too_large",
                "bridge input exceeds host limit",
            ));
        }
        let Some(handler) = self
            .bridge_services
            .get(&(service.clone(), version.clone()))
            .cloned()
        else {
            return Err(failure(
                "not_found",
                "bridge service/version is not registered",
            ));
        };
        self.bridge_calls.push(BridgeCall {
            service,
            version,
            input_bytes: input.len(),
        });
        let output =
            handler
                .call(&input)
                .map_err(|error| bindings::protrus::module::bridge::Failure {
                    code: error.code,
                    message: error.message,
                })?;
        if output.len() > self.bridge_limits.max_output_bytes {
            return Err(failure(
                "output_too_large",
                "bridge output exceeds host limit",
            ));
        }
        if self.cancellation.is_cancelled() {
            return Err(failure("cancelled", "invocation cancellation is active"));
        }
        Ok(output)
    }
}

impl bindings::protrus::module::db::Host for ComponentHost {
    fn begin(
        &mut self,
        scope: String,
    ) -> Result<
        Resource<bindings::protrus::module::db::Transaction>,
        bindings::protrus::module::db::Failure,
    > {
        let session =
            self.db_session
                .as_mut()
                .ok_or_else(|| bindings::protrus::module::db::Failure {
                    code: "not_configured".into(),
                    message: "database capability is not configured for this invocation".into(),
                })?;
        let id = session
            .begin(&scope)
            .map_err(|error| bindings::protrus::module::db::Failure {
                code: error.code,
                message: error.message,
            })?;
        let rep = u32::try_from(id.get()).map_err(|_| bindings::protrus::module::db::Failure {
            code: "transaction_quota_exceeded".into(),
            message: "transaction identifier space exhausted".into(),
        })?;
        Ok(Resource::new_own(rep))
    }
}

impl bindings::protrus::module::db::HostTransaction for ComponentHost {
    fn query(
        &mut self,
        self_: Resource<bindings::protrus::module::db::Transaction>,
        statement: String,
        parameters: Vec<u8>,
    ) -> Result<Vec<u8>, bindings::protrus::module::db::Failure> {
        let session =
            self.db_session
                .as_mut()
                .ok_or_else(|| bindings::protrus::module::db::Failure {
                    code: "not_configured".into(),
                    message: "database capability is not configured for this invocation".into(),
                })?;
        session
            .query(
                TransactionId::from_rep(self_.rep()),
                &statement,
                &parameters,
            )
            .map_err(|error| bindings::protrus::module::db::Failure {
                code: error.code,
                message: error.message,
            })
    }

    fn commit(
        &mut self,
        self_: Resource<bindings::protrus::module::db::Transaction>,
    ) -> Result<(), bindings::protrus::module::db::Failure> {
        let session =
            self.db_session
                .as_mut()
                .ok_or_else(|| bindings::protrus::module::db::Failure {
                    code: "not_configured".into(),
                    message: "database capability is not configured for this invocation".into(),
                })?;
        session
            .commit(TransactionId::from_rep(self_.rep()))
            .map_err(|error| bindings::protrus::module::db::Failure {
                code: error.code,
                message: error.message,
            })
    }

    fn rollback(
        &mut self,
        self_: Resource<bindings::protrus::module::db::Transaction>,
    ) -> Result<(), bindings::protrus::module::db::Failure> {
        let session =
            self.db_session
                .as_mut()
                .ok_or_else(|| bindings::protrus::module::db::Failure {
                    code: "not_configured".into(),
                    message: "database capability is not configured for this invocation".into(),
                })?;
        session
            .rollback(TransactionId::from_rep(self_.rep()))
            .map_err(|error| bindings::protrus::module::db::Failure {
                code: error.code,
                message: error.message,
            })
    }

    fn drop(
        &mut self,
        rep: Resource<bindings::protrus::module::db::Transaction>,
    ) -> wasmtime::Result<()> {
        if let Some(session) = self.db_session.as_mut() {
            let _ = session.rollback(TransactionId::from_rep(rep.rep()));
        }
        Ok(())
    }
}

pub fn load_component(bytes: &[u8]) -> Result<(), String> {
    let mut config = Config::new();
    config.wasm_component_model(true);
    let engine = Engine::new(&config).map_err(|error| error.to_string())?;
    let component = Component::new(&engine, bytes).map_err(|error| error.to_string())?;
    let mut linker = Linker::new(&engine);
    bindings::protrus::module::config::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::observe::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::control::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::bridge::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::db::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    let mut store = Store::new(&engine, ComponentHost::default());
    let _ = bindings::Module::instantiate(&mut store, &component, &linker)
        .map_err(|error| error.to_string())?;
    Ok(())
}

pub fn invoke_component(
    bytes: &[u8],
    method: String,
    path: String,
) -> Result<(u16, Vec<u8>), String> {
    invoke_component_with_fuel(bytes, method, path, 100_000)
}

pub fn invoke_component_http(
    bytes: &[u8],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
) -> Result<HttpResponse, String> {
    invoke_component_http_with_cancellation(
        bytes,
        request,
        limits,
        fuel,
        CancellationToken::default(),
    )
}

/// Invokes a component with a request-owned cancellation group. Cancellation is observable to
/// the guest through `control.cancelled`; hostcalls stop returning config or recording events once
/// the group has been cancelled.
pub fn invoke_component_http_with_cancellation(
    bytes: &[u8],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    cancellation: CancellationToken,
) -> Result<HttpResponse, String> {
    invoke_component_http_with_cancellation_and_deadline(
        bytes,
        request,
        limits,
        fuel,
        cancellation,
        None,
        None,
        &[],
    )
}

/// Adds a wall-clock deadline to a component HTTP invocation. Expiry cancels the request group
/// and advances the Wasmtime epoch, so both guest execution and later hostcalls see cancellation.
pub fn invoke_component_http_with_deadline(
    bytes: &[u8],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    cancellation: CancellationToken,
    deadline: Duration,
) -> Result<HttpResponse, String> {
    invoke_component_http_with_cancellation_and_deadline(
        bytes,
        request,
        limits,
        fuel,
        cancellation,
        Some(deadline),
        None,
        &[],
    )
}

/// HTTP adapter used by a module-serving router. It records the response or a stable runtime
/// reason immediately after component completion; the router supplies wall-clock epoch time and
/// correlation id from its request context.
pub fn invoke_component_http_traced(
    bytes: &[u8],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    cancellation: CancellationToken,
    deadline: Option<Duration>,
    trace: ComponentTraceContext<'_>,
) -> Result<HttpResponse, String> {
    invoke_component_http_traced_with_database(
        bytes,
        request,
        limits,
        fuel,
        cancellation,
        deadline,
        None,
        &[],
        trace,
    )
}

#[allow(clippy::too_many_arguments)] // Preserves the public HTTP/trace boundary while adding an optional host capability.
fn invoke_component_http_traced_with_database(
    bytes: &[u8],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    cancellation: CancellationToken,
    deadline: Option<Duration>,
    database: Option<&DatabaseCapability>,
    shared_libs: &[LinkedSharedLib],
    trace: ComponentTraceContext<'_>,
) -> Result<HttpResponse, String> {
    let method = request.method.clone();
    let path = request.path.clone();
    let started = Instant::now();
    let on_trap = |error: &wasmtime::Error| {
        crate::trap::record_trap(trace.store, trace.record, trace.epoch_millis, error)
    };
    let result = invoke_component_http_observed(
        bytes,
        request,
        limits,
        fuel,
        cancellation,
        deadline,
        database,
        shared_libs,
        Some(&on_trap),
    );
    let trace_result = match &result {
        Ok(response) => Ok(response.status),
        Err(message) => Err(component_runtime_error(message)),
    };
    record_invocation_trace(
        trace.store,
        trace.record,
        method,
        path,
        trace.epoch_millis,
        started.elapsed().as_millis().try_into().unwrap_or(u64::MAX),
        &trace_result,
        trace.trace_id,
    );
    result
}

fn component_runtime_error(message: &str) -> RuntimeError {
    let phase = match message {
        "deadline exceeded" => "deadline",
        "invocation cancelled" => "cancelled",
        "request body exceeds host limit"
        | "response body exceeds host limit"
        | "invalid request header" => "http",
        _ => "invoke",
    };
    RuntimeError {
        phase,
        message: message.into(),
    }
}

#[allow(clippy::too_many_arguments)] // The request, its limits, and each optional host capability.
fn invoke_component_http_with_cancellation_and_deadline(
    bytes: &[u8],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    cancellation: CancellationToken,
    deadline: Option<Duration>,
    database: Option<&DatabaseCapability>,
    shared_libs: &[LinkedSharedLib],
) -> Result<HttpResponse, String> {
    invoke_component_http_observed(
        bytes,
        request,
        limits,
        fuel,
        cancellation,
        deadline,
        database,
        shared_libs,
        None,
    )
}

/// [`invoke_component_http_with_cancellation_and_deadline`] telling `on_trap` the error of a
/// failed instantiation or call before it becomes text (design 17 §5).
#[allow(clippy::too_many_arguments)] // The request, its limits, and each optional host capability.
fn invoke_component_http_observed(
    bytes: &[u8],
    request: HttpRequest,
    limits: HttpLimits,
    fuel: u64,
    cancellation: CancellationToken,
    deadline: Option<Duration>,
    database: Option<&DatabaseCapability>,
    shared_libs: &[LinkedSharedLib],
    on_trap: Option<&dyn Fn(&wasmtime::Error)>,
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
    let mut config = Config::new();
    config.wasm_component_model(true);
    config.wasm_backtrace_details(wasmtime::WasmBacktraceDetails::Enable);
    config.consume_fuel(true);
    config.epoch_interruption(true);
    let engine = Engine::new(&config).map_err(|error| error.to_string())?;
    let component = Component::new(&engine, bytes).map_err(|error| error.to_string())?;
    let mut linker = Linker::new(&engine);
    bindings::protrus::module::config::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::observe::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::control::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::bridge::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::db::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    let host = ComponentHost {
        cancellation: cancellation.clone(),
        ..ComponentHost::default()
    };
    let host = match database {
        Some(database) => host.with_database(database.executor.clone(), database.policy.clone()),
        None => host,
    };
    let mut store = Store::new(&engine, host);
    store.set_fuel(fuel).map_err(|error| error.to_string())?;
    store.set_epoch_deadline(u64::MAX);
    link_shared_libs(&engine, &mut linker, &mut store, shared_libs)?;
    let observe = |error: wasmtime::Error| {
        if let Some(on_trap) = on_trap {
            on_trap(&error);
        }
        error.to_string()
    };
    let instance =
        bindings::Module::instantiate(&mut store, &component, &linker).map_err(observe)?;
    let completed = Arc::new(AtomicBool::new(false));
    let deadline_fired = Arc::new(AtomicBool::new(false));
    if let Some(deadline) = deadline {
        store.set_epoch_deadline(1);
        let engine = engine.clone();
        let cancellation = cancellation.clone();
        let completed = completed.clone();
        let deadline_fired = deadline_fired.clone();
        std::thread::spawn(move || {
            std::thread::sleep(deadline);
            if !completed.load(Ordering::Acquire) {
                cancellation.cancel();
                deadline_fired.store(true, Ordering::Release);
                engine.increment_epoch();
            }
        });
    }
    let response = instance.call_handle(
        &mut store,
        &bindings::protrus::module::types::Request {
            method: request.method,
            path: request.path,
            headers: request.headers,
            body: request.body,
        },
    );
    completed.store(true, Ordering::Release);
    if deadline_fired.load(Ordering::Acquire) {
        return Err("deadline exceeded".into());
    }
    let response = response
        .map_err(observe)?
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

pub fn invoke_component_with_fuel(
    bytes: &[u8],
    method: String,
    path: String,
    fuel: u64,
) -> Result<(u16, Vec<u8>), String> {
    let mut config = Config::new();
    config.wasm_component_model(true);
    config.consume_fuel(true);
    let engine = Engine::new(&config).map_err(|error| error.to_string())?;
    let component = Component::new(&engine, bytes).map_err(|error| error.to_string())?;
    let mut linker = Linker::new(&engine);
    bindings::protrus::module::config::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::observe::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::control::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::bridge::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::db::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    let mut store = Store::new(&engine, ComponentHost::default());
    store.set_fuel(fuel).map_err(|error| error.to_string())?;
    let instance = bindings::Module::instantiate(&mut store, &component, &linker)
        .map_err(|error| error.to_string())?;
    let request = bindings::protrus::module::types::Request {
        method,
        path,
        headers: vec![],
        body: vec![],
    };
    let response = instance
        .call_handle(&mut store, &request)
        .map_err(|error| error.to_string())?;
    response
        .map(|response| (response.status, response.body))
        .map_err(|error| format!("guest error: {error:?}"))
}

/// Exercises the epoch-interruption primitive used by the future wall-clock
/// deadline scheduler. The caller advances the engine epoch after arming the
/// Store deadline, so the guest call must be cancelled before it returns.
pub fn invoke_component_after_epoch_deadline(bytes: &[u8]) -> Result<(), String> {
    let mut config = Config::new();
    config.wasm_component_model(true);
    config.epoch_interruption(true);
    let engine = Engine::new(&config).map_err(|error| error.to_string())?;
    let component = Component::new(&engine, bytes).map_err(|error| error.to_string())?;
    let mut linker = Linker::new(&engine);
    bindings::protrus::module::config::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::observe::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::control::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::bridge::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    bindings::protrus::module::db::add_to_linker::<ComponentHost, HasSelf<ComponentHost>>(
        &mut linker,
        |host: &mut ComponentHost| host,
    )
    .map_err(|error| error.to_string())?;
    let mut store = Store::new(&engine, ComponentHost::default());
    let instance = bindings::Module::instantiate(&mut store, &component, &linker)
        .map_err(|error| error.to_string())?;
    store.set_epoch_deadline(1);
    engine.increment_epoch();
    let request = bindings::protrus::module::types::Request {
        method: "GET".into(),
        path: "/deadline".into(),
        headers: vec![],
        body: vec![],
    };
    instance
        .call_handle(&mut store, &request)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request_db::{DbFailure, DbTransaction};
    #[test]
    fn response_filter_removes_hop_by_hop_and_injection_headers() {
        assert_eq!(
            filter_response_headers(vec![
                ("content-type".into(), "text/plain".into()),
                ("connection".into(), "close".into()),
                ("x-bad".into(), "one\r\ntwo".into()),
            ]),
            vec![("content-type".into(), "text/plain".into())]
        );
    }

    #[test]
    fn cancellation_group_is_visible_to_guest_and_hostcalls() {
        let token = CancellationToken::default();
        let mut host = ComponentHost {
            config: [("enabled".into(), "yes".into())].into(),
            cancellation: token.clone(),
            ..ComponentHost::default()
        };
        assert_eq!(
            bindings::protrus::module::config::Host::get(&mut host, "enabled".into()),
            Some("yes".into())
        );
        token.cancel();
        assert!(bindings::protrus::module::control::Host::cancelled(
            &mut host
        ));
        assert_eq!(
            bindings::protrus::module::config::Host::get(&mut host, "enabled".into()),
            None
        );
        bindings::protrus::module::observe::Host::event(&mut host, "ignored".into(), vec![]);
        assert!(host.events.is_empty());
    }

    #[test]
    fn hostcall_quotas_bound_config_and_observe_capabilities() {
        let mut host = ComponentHost {
            config: [("enabled".into(), "yes".into())].into(),
            hostcall_limits: HostcallLimits {
                max_config_reads: 1,
                max_observe_events: 1,
                max_observe_attributes: 1,
            },
            ..ComponentHost::default()
        };
        assert_eq!(
            bindings::protrus::module::config::Host::get(&mut host, "enabled".into()),
            Some("yes".into())
        );
        assert_eq!(
            bindings::protrus::module::config::Host::get(&mut host, "enabled".into()),
            None
        );
        bindings::protrus::module::observe::Host::event(
            &mut host,
            "first".into(),
            vec![("key".into(), "value".into())],
        );
        bindings::protrus::module::observe::Host::event(
            &mut host,
            "second".into(),
            vec![("key".into(), "value".into())],
        );
        bindings::protrus::module::observe::Host::event(
            &mut host,
            "too-many-attributes".into(),
            vec![("a".into(), "1".into()), ("b".into(), "2".into())],
        );
        assert_eq!(
            host.events,
            vec![("first".into(), vec![("key".into(), "value".into())])]
        );
    }

    #[test]
    fn cancelled_http_invocation_is_rejected_before_component_loading() {
        let token = CancellationToken::default();
        token.cancel();
        let error = invoke_component_http_with_deadline(
            &[],
            HttpRequest {
                method: "GET".into(),
                path: "/".into(),
                headers: vec![],
                body: vec![],
            },
            HttpLimits::default(),
            1,
            token,
            Duration::from_millis(1),
        )
        .unwrap_err();
        assert_eq!(error, "invocation cancelled");
    }

    #[test]
    fn traced_component_http_keeps_the_cancellation_reason() {
        let token = CancellationToken::default();
        token.cancel();
        let store = TraceStore::new(2);
        let record = crate::tests::record(1, "trace-component");
        let error = invoke_component_http_traced(
            &[],
            HttpRequest {
                method: "GET".into(),
                path: "/cancelled".into(),
                headers: vec![],
                body: vec![],
            },
            HttpLimits::default(),
            1,
            token,
            None,
            ComponentTraceContext {
                store: &store,
                record: &record,
                epoch_millis: 7,
                trace_id: Some("trace-1".into()),
            },
        )
        .unwrap_err();
        assert_eq!(error, "invocation cancelled");
        let trace = store.after(0).pop().unwrap();
        assert_eq!(trace.status, 503);
        assert_eq!(trace.error.as_deref(), Some("cancelled"));
        assert_eq!(trace.trace_id.as_deref(), Some("trace-1"));
    }

    #[test]
    fn revision_pinned_invocation_records_http_policy_rejections() {
        let traces = Arc::new(TraceStore::new(2));
        let invocation = ComponentInvocation::new(
            crate::tests::record(3, "component-digest"),
            Vec::<u8>::new(),
            HttpLimits::default(),
            1,
            Duration::from_millis(1),
            traces.clone(),
        );
        let error = invocation
            .invoke(
                HttpRequest {
                    method: "GET".into(),
                    path: "/bad-header".into(),
                    headers: vec![("x-test".into(), "bad\r\nvalue".into())],
                    body: vec![],
                },
                9,
                None,
            )
            .unwrap_err();
        assert_eq!(error, "invalid request header");
        let trace = traces.after(0).pop().unwrap();
        assert_eq!(trace.module_id.as_deref(), Some("hello"));
        assert_eq!(trace.status, 400);
        assert_eq!(trace.error.as_deref(), Some("http"));
    }

    #[test]
    fn invocation_registry_resolves_exactly_one_revision() {
        let traces = Arc::new(TraceStore::new(2));
        let first = Arc::new(ComponentInvocation::new(
            crate::tests::record(1, "first"),
            Vec::<u8>::new(),
            HttpLimits::default(),
            1,
            Duration::from_millis(1),
            traces.clone(),
        ));
        let second = Arc::new(ComponentInvocation::new(
            crate::tests::record(2, "second"),
            Vec::<u8>::new(),
            HttpLimits::default(),
            1,
            Duration::from_millis(1),
            traces,
        ));
        let registry = ComponentInvocationRegistry::default();
        registry.install(first.clone());
        registry.install(second.clone());
        assert!(Arc::ptr_eq(
            &registry
                .resolve(&first.record.module_id, &first.record.revision)
                .unwrap(),
            &first
        ));
        assert!(Arc::ptr_eq(
            &registry
                .resolve(&second.record.module_id, &second.record.revision)
                .unwrap(),
            &second
        ));
        registry.remove(&first.record.module_id, &first.record.revision);
        assert!(
            registry
                .resolve(&first.record.module_id, &first.record.revision)
                .is_none()
        );
        assert!(
            registry
                .resolve(&second.record.module_id, &second.record.revision)
                .is_some()
        );
    }

    #[test]
    fn verified_artifact_registration_binds_digest_module_and_revision() {
        let bundle = protrus_artifact::ArtifactBundle {
            manifest: protrus_artifact::ManifestV1 {
                verification: None,
                tests: Vec::new(),
                module_kind: None,
                exports: Vec::new(),
                uses: Vec::new(),
                isolation_mode: None,
                bridged_services: Vec::new(),
                api_version: "v1".into(),
                kind: "wasm".into(),
                id: ModuleId::parse("hello").unwrap(),
                version: "7".into(),
                component_abi_version: 1,
                scope: None,
                routes: vec![],
                capabilities: vec![],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), vec![0, 97, 115, 109])]),
        };
        let digest = bundle.digest().unwrap().0;
        let signed = protrus_artifact::SignedArtifact {
            bundle,
            signer_key_id: "verified-by-gate".into(),
            signature: vec![],
        };
        let record = crate::tests::record(7, &digest);
        let registry = ComponentInvocationRegistry::default();
        let invocation = registry
            .install_verified_artifact(
                record.clone(),
                &signed,
                HttpLimits::default(),
                1,
                Duration::from_millis(1),
                Arc::new(TraceStore::new(2)),
            )
            .unwrap();
        assert_eq!(invocation.record, record);
        assert!(Arc::ptr_eq(
            &invocation,
            &registry
                .resolve(&record.module_id, &record.revision)
                .unwrap()
        ));
        let mut wrong_record = record;
        wrong_record.artifact_digest = "sha256:wrong".into();
        let error = registry
            .install_verified_artifact(
                wrong_record,
                &signed,
                HttpLimits::default(),
                1,
                Duration::from_millis(1),
                Arc::new(TraceStore::new(2)),
            )
            .err()
            .expect("mismatched artifact digest must fail");
        assert_eq!(error, "artifact digest does not match deployment record");
    }

    struct EchoBridge;

    impl BridgeService for EchoBridge {
        fn call(&self, input: &[u8]) -> Result<Vec<u8>, BridgeFailure> {
            Ok(input.to_vec())
        }
    }

    struct FailingBridge;

    impl BridgeService for FailingBridge {
        fn call(&self, _input: &[u8]) -> Result<Vec<u8>, BridgeFailure> {
            Err(BridgeFailure {
                code: "business_rejected".into(),
                message: "request is not accepted".into(),
            })
        }
    }

    #[test]
    fn bridge_is_exactly_versioned_bounded_and_auditable() {
        let mut host = ComponentHost {
            bridge_limits: BridgeLimits {
                max_calls: 1,
                max_input_bytes: 3,
                max_output_bytes: 3,
            },
            bridge_services: BTreeMap::from([(
                ("greeting".into(), "1.0.0".into()),
                Arc::new(EchoBridge) as Arc<dyn BridgeService>,
            )]),
            ..ComponentHost::default()
        };
        let output = bindings::protrus::module::bridge::Host::call(
            &mut host,
            "greeting".into(),
            "1.0.0".into(),
            b"hey".to_vec(),
        )
        .expect("registered bridge call succeeds");
        assert_eq!(output, b"hey");
        assert_eq!(
            host.bridge_calls,
            vec![BridgeCall {
                service: "greeting".into(),
                version: "1.0.0".into(),
                input_bytes: 3,
            }]
        );
        let error = bindings::protrus::module::bridge::Host::call(
            &mut host,
            "greeting".into(),
            "1.0.0".into(),
            vec![],
        )
        .expect_err("call quota must be enforced");
        assert_eq!(error.code, "quota_exceeded");
    }

    #[test]
    fn bridge_rejects_unregistered_cancelled_and_handler_failures() {
        let mut host = ComponentHost::default();
        let error = bindings::protrus::module::bridge::Host::call(
            &mut host,
            "missing".into(),
            "1.0.0".into(),
            vec![],
        )
        .expect_err("unknown bridge must not be dynamically resolved");
        assert_eq!(error.code, "not_found");

        host.bridge_services
            .insert(("failing".into(), "1.0.0".into()), Arc::new(FailingBridge));
        let error = bindings::protrus::module::bridge::Host::call(
            &mut host,
            "failing".into(),
            "1.0.0".into(),
            vec![],
        )
        .expect_err("host failures are a bounded guest-visible envelope");
        assert_eq!(error.code, "business_rejected");
        assert_eq!(error.message, "request is not accepted");

        host.cancellation.cancel();
        let error = bindings::protrus::module::bridge::Host::call(
            &mut host,
            "failing".into(),
            "1.0.0".into(),
            vec![],
        )
        .expect_err("cancelled calls must not enter the handler");
        assert_eq!(error.code, "cancelled");
    }

    struct ComponentDb;

    impl DbExecutor for ComponentDb {
        fn begin(&self, _scope: &str) -> Result<Box<dyn DbTransaction>, DbFailure> {
            Ok(Box::new(ComponentTransaction))
        }
    }

    struct ComponentTransaction;

    impl DbTransaction for ComponentTransaction {
        fn query(&mut self, statement: &str, parameters: &[u8]) -> Result<Vec<u8>, DbFailure> {
            Ok(format!("{statement}:{}", parameters.len()).into_bytes())
        }

        fn commit(&mut self) -> Result<(), DbFailure> {
            Ok(())
        }

        fn rollback(&mut self) -> Result<(), DbFailure> {
            Ok(())
        }
    }

    #[test]
    fn db_wit_resource_is_scope_bound_and_consumed_by_commit() {
        let mut host = ComponentHost::default().with_database(
            Arc::new(ComponentDb),
            DbPolicy {
                allowed_scopes: ["orders".into()].into(),
                ..DbPolicy::default()
            },
        );
        let transaction = bindings::protrus::module::db::Host::begin(&mut host, "orders".into())
            .expect("allowed scope opens a host transaction");
        let transaction_rep = transaction.rep();
        let result = bindings::protrus::module::db::HostTransaction::query(
            &mut host,
            transaction,
            "select count(*)".into(),
            b"[]".to_vec(),
        )
        .expect("resource query reaches the host transaction");
        assert_eq!(result, b"select count(*):2");
        bindings::protrus::module::db::HostTransaction::commit(
            &mut host,
            Resource::new_own(transaction_rep),
        )
        .expect("commit consumes the resource handle");
        let error = bindings::protrus::module::db::HostTransaction::query(
            &mut host,
            Resource::new_own(transaction_rep),
            "select 1".into(),
            vec![],
        )
        .expect_err("committed transaction is no longer usable");
        assert_eq!(error.code, "transaction_not_found");
        let forbidden = bindings::protrus::module::db::Host::begin(&mut host, "other".into())
            .expect_err("ungranted scope must not reach the host driver");
        assert_eq!(forbidden.code, "scope_forbidden");
    }

    #[test]
    fn verified_target_receives_only_its_registered_database_capability() {
        let capabilities = Arc::new(DatabaseCapabilityRegistry::default());
        let module_id = ModuleId::parse("hello").unwrap();
        capabilities.grant(
            module_id.clone(),
            DatabaseCapability::new(
                Arc::new(ComponentDb),
                DbPolicy {
                    allowed_scopes: ["orders".into()].into(),
                    ..DbPolicy::default()
                },
            ),
        );
        let registry =
            ComponentInvocationRegistry::with_database_capabilities(capabilities.clone());
        let bundle = protrus_artifact::ArtifactBundle {
            manifest: protrus_artifact::ManifestV1 {
                verification: None,
                tests: Vec::new(),
                module_kind: None,
                exports: Vec::new(),
                uses: Vec::new(),
                isolation_mode: None,
                bridged_services: Vec::new(),
                api_version: "v1".into(),
                kind: "wasm".into(),
                id: module_id,
                version: "1".into(),
                component_abi_version: 1,
                scope: None,
                routes: vec![],
                capabilities: vec![],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), vec![0, 97, 115, 109])]),
        };
        let digest = bundle.digest().unwrap().0;
        let record = crate::tests::record(1, &digest);
        let invocation = registry
            .install_verified_artifact(
                record,
                &protrus_artifact::SignedArtifact {
                    bundle,
                    signer_key_id: "verified-by-gate".into(),
                    signature: vec![],
                },
                HttpLimits::default(),
                1,
                Duration::from_millis(1),
                Arc::new(TraceStore::new(2)),
            )
            .unwrap();
        assert!(invocation.database.is_some());
        capabilities.revoke(&ModuleId::parse("hello").unwrap());
        assert!(
            capabilities
                .resolve(&ModuleId::parse("hello").unwrap())
                .is_none()
        );
    }
}
