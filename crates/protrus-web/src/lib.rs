//! Axum control-plane adapters. Runtime and store access stay behind services.
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Path, Query, Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header::LOCATION},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{any, get, post},
};
use protrus_core::{ModuleId, ModuleRecord};
use protrus_gate::DeploymentService;
use protrus_observe::{
    ModuleMetricsSnapshot, RequestTrace, TraceMetrics, TraceQuery, TraceStore, TraceSummary,
};
use protrus_runtime_wasm::async_component_host::AsyncComponentInvocationRegistry;
use protrus_runtime_wasm::component_host::{
    CancellationToken, ComponentInvocationRegistry, HttpLimits, HttpRequest,
};
use protrus_runtime_worker::{
    MAX_PROXY_BODY_BYTES, WorkerHttpError, WorkerHttpProxy, WorkerHttpRequest,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{Mutex, broadcast};

mod debug;
mod mcp_features;
mod protected_resource;
mod scope;
mod shared_lib;
pub use mcp_features::{
    MCP_DEFAULT_PAGE_SIZE, McpCallContext, McpLogLevel, McpTool, McpToolOutcome,
};
pub use protected_resource::{
    ProtectedResourceList, ProtectedResourceMetadata, with_protected_resource_metadata,
};
pub use debug::{
    DebugBackend, DebugFuture, DebugSessionSummary, DebugSurface, debug_session_already_open,
    no_debug_session, with_debug_surface,
};
pub use scope::{ScopeAdminSource, ScopeError, ScopeState, ScopeView, scope_router, with_scopes};
pub use shared_lib::{
    IncomingLib, SharedLibError, SharedLibSource, SharedLibsView, StoredLib, java_base64_decode,
    shared_lib_router, with_shared_libs,
};

#[derive(Serialize, Deserialize)]
pub struct RouteInput {
    pub method: String,
    pub path: String,
}
#[derive(Serialize, Deserialize)]
pub struct DeployInput {
    pub idempotency_key: String,
    pub expected_revision: Option<protrus_core::Revision>,
    pub record: ModuleRecord,
    pub routes: Vec<RouteInput>,
    pub signed_artifact: Option<protrus_artifact::SignedArtifact>,
}

/// The JSON deploy envelope of `POST /platform/modules` and `PUT /platform/modules/{id}`. A body
/// serde refuses, such as one whose `record.module_id` is not a valid module id, is a bad deploy
/// envelope: 400 `INVALID_ARGUMENT`, as Java's `IllegalArgumentException` (design 24). A missing
/// or wrong content type keeps axum's own rejection.
pub struct DeployBody(pub DeployInput);

impl<S: Send + Sync> axum::extract::FromRequest<S> for DeployBody {
    type Rejection = Response;
    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        use axum::extract::rejection::JsonRejection;
        match Json::<DeployInput>::from_request(request, state).await {
            Ok(Json(input)) => Ok(Self(input)),
            Err(rejection @ (JsonRejection::JsonDataError(_) | JsonRejection::JsonSyntaxError(_))) => {
                Err(RestProblem::invalid_argument(rejection.body_text()).into_response())
            }
            Err(rejection) => Err(rejection.into_response()),
        }
    }
}

impl TryFrom<DeployInput> for protrus_gate::DeployRequest {
    type Error = String;
    fn try_from(input: DeployInput) -> Result<Self, Self::Error> {
        Ok(Self {
            idempotency_key: input.idempotency_key,
            expected_revision: input.expected_revision,
            record: input.record,
            routes: input
                .routes
                .into_iter()
                .map(|route| {
                    protrus_router::RouteKey::parse(route.method, route.path)
                        .map_err(|e| e.to_string())
                })
                .collect::<Result<_, _>>()?,
            signed_artifact: input.signed_artifact,
        })
    }
}

pub trait ModuleStatusSource: Send + Sync {
    fn module(&self, id: &ModuleId) -> Result<Option<ModuleRecord>, String>;
    fn runtime_id(&self, _record: &ModuleRecord) -> Option<String> { None }
    /// Protean `ModuleStatus.boundGeneration`: the shared-lib generation the serving revision is
    /// bound to, or `None` when it is not serving or nothing links shared libs.
    fn bound_generation(&self, _record: &ModuleRecord) -> Option<u64> { None }
    /// Protean's isolation mode for these modules, reported as `ModuleStatus.mode`.
    fn isolation_mode(&self) -> &'static str { protrus_core::IN_PROCESS_MODE }
    /// Protean `effectiveMode`: the mode this module runs (or would run) under. A host that
    /// mixes modes answers per module; otherwise every module has the host's mode.
    fn isolation_mode_of(&self, _record: &ModuleRecord) -> String {
        self.isolation_mode().to_owned()
    }
    /// Protean `ModulePlatform.runtimes()`, behind `GET /platform/runtimes` and `list_runtimes`.
    fn runtimes(&self) -> Result<Vec<protrus_core::RuntimeInfo>, String> { Ok(vec![]) }
    /// Protean `ModuleStatus.exports`: the WIT interfaces a LIBRARY's signed manifest lends.
    fn library_exports(&self, _record: &ModuleRecord) -> Vec<String> { vec![] }
    /// Protean `ModuleStatus.bridgedInterfaces`: the host services the module reaches.
    fn bridged_services(&self, _record: &ModuleRecord) -> Vec<String> { vec![] }
}
pub trait ModuleListSource: Send + Sync {
    fn active_modules(&self) -> Result<Vec<ModuleRecord>, String>;
}
pub trait ModuleRouteSource: Send + Sync {
    fn routes(&self, id: &ModuleId) -> Result<Vec<RouteInfo>, String>;
}
pub trait ModuleHistorySource: Send + Sync {
    fn history(&self, id: &ModuleId) -> Result<Vec<ModuleRecord>, String>;
}
pub trait ApprovalSource: Send + Sync {
    /// Promotes a pending module. A gate rejection is Protean's `GateFailedException`, so it comes
    /// back as [`ControlError::gate_failed`] (`GATE_FAILED`) rather than a codeless conflict.
    fn approve_pending(&self, id: &ModuleId, approver: &str)
    -> Result<ModuleRecord, ControlError>;
    fn reject_pending(&self, id: &ModuleId, approver: &str) -> Result<(), String>;
}
pub trait RollbackSource: Send + Sync {
    fn rollback_stored(
        &self,
        id: &ModuleId,
        revision: protrus_core::Revision,
    ) -> Result<ModuleRecord, String>;
}

/// A control-plane failure. Like Protean's `ProteanException` it may carry a stable code and its
/// problem extensions; a failure without one is a plain message, as Java's not-yet-migrated
/// domain failures are (`McpDispatcher`).
#[derive(Clone, Debug, PartialEq)]
pub enum ControlError {
    Problem {
        code: &'static str,
        detail: String,
        extensions: serde_json::Map<String, Value>,
    },
    Message(String),
}

impl ControlError {
    /// Protean's `GateFailedException`: `GATE_FAILED`, "promotion gate {gate} failed: {reason}",
    /// and the gate in the `gate` extension.
    pub fn gate_failed(gate: &str, reason: &str) -> Self {
        let mut extensions = serde_json::Map::new();
        extensions.insert("gate".into(), json!(gate));
        Self::Problem {
            code: "GATE_FAILED",
            detail: format!("promotion gate {gate} failed: {reason}"),
            extensions,
        }
    }
}

impl std::fmt::Display for ControlError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Problem { detail, .. } => formatter.write_str(detail),
            Self::Message(message) => formatter.write_str(message),
        }
    }
}

impl From<String> for ControlError {
    fn from(message: String) -> Self {
        Self::Message(message)
    }
}

impl From<protrus_gate::DeploymentError> for ControlError {
    fn from(error: protrus_gate::DeploymentError) -> Self {
        match error {
            protrus_gate::DeploymentError::Gate(rejection) => {
                Self::gate_failed(rejection.gate, &rejection.reason)
            }
            other => Self::Message(other.to_string()),
        }
    }
}

pub trait DeploySource: Send + Sync {
    fn deploy(&self, request: protrus_gate::DeployRequest) -> Result<ModuleRecord, ControlError>;
    /// `deploy` with stage progress and safe-point cancellation (design 17 §4.6). A source that
    /// cannot report stages deploys without them.
    fn deploy_with_progress(
        &self,
        request: protrus_gate::DeployRequest,
        progress: &dyn protrus_gate::DeployProgress,
    ) -> Result<ModuleRecord, ControlError> {
        let _ = progress;
        self.deploy(request)
    }
}
pub trait ArtifactSource: Send + Sync {
    fn artifact(
        &self,
        digest: &protrus_artifact::ArtifactDigest,
    ) -> Result<Option<protrus_artifact::SignedArtifact>, String>;
}
pub trait UninstallSource: Send + Sync {
    fn uninstall(&self, id: &ModuleId) -> Result<(), String>;
}
pub trait ControlPlaneSource:
    ModuleStatusSource
    + ModuleListSource
    + ModuleRouteSource
    + ModuleHistorySource
    + ApprovalSource
    + RollbackSource
    + DeploySource
    + ArtifactSource
    + UninstallSource
{
}
impl<
    T: ModuleStatusSource
        + ModuleListSource
        + ModuleRouteSource
        + ModuleHistorySource
        + ApprovalSource
        + RollbackSource
        + DeploySource
        + ArtifactSource
        + UninstallSource,
> ControlPlaneSource for T
{
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthenticatedPrincipal(pub String);

/// What a control-plane call does, so the embedding host can decide who may do it. Protean's
/// `ModuleAction` has the same axis; Rust keeps rollback and reject as their own actions, and MCP
/// reports each under Java's name (`UPDATE`, `APPROVE`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlAction {
    /// Reading module, trace, or configuration state over MCP (Protean's `READ`).
    Read,
    Deploy,
    /// Replacing an existing module: `PUT`, `PATCH`, reload-resources (Protean's `UPDATE`).
    Update,
    Uninstall,
    Approve,
    Reject,
    Rollback,
    /// Changing runtime configuration (Protean's `config.set`, a CUSTOM action).
    Configure,
    /// Creating, opening, or closing a DB scope (Protean's `scope_create/open/close`, CUSTOM).
    ManageScope,
    /// Undeploying a scope's modules and dropping its login, data kept (`scope_detach`, DELETE).
    DetachScope,
    /// Irreversibly dropping a scope's schema (`scope_destroy`, DELETE).
    DestroyScope,
    /// Storing shared libs as a new generation (Protean's `deploy_shared_lib`, CUSTOM).
    DeploySharedLib,
    /// Dropping a shared lib from future generations (`remove_shared_lib`, CUSTOM).
    RemoveSharedLib,
    /// Reading a module's guest traps through the debug tools (Protean's `DEBUG`).
    Debug,
    /// A tool the embedder registered at runtime, unless it says otherwise (Java's default
    /// `CUSTOM`).
    Custom,
}

impl ControlAction {
    /// The Java `ModuleAction` name MCP reports for this action.
    pub fn java_name(self) -> &'static str {
        match self {
            Self::Read => "READ",
            Self::Deploy => "DEPLOY",
            Self::Update | Self::Rollback => "UPDATE",
            Self::Uninstall | Self::DetachScope | Self::DestroyScope => "DELETE",
            Self::Approve | Self::Reject => "APPROVE",
            Self::Debug => "DEBUG",
            Self::Configure
            | Self::ManageScope
            | Self::DeploySharedLib
            | Self::RemoveSharedLib
            | Self::Custom => "CUSTOM",
        }
    }
}

/// Protean's `ModuleActionAuthorizer`: the host's policy, asked before every control command and
/// every MCP tool call. `module_id` is the target as the caller named it (MCP's `id` argument, as
/// Java's `McpTool.targetModuleId`), or `None` when the call names no module.
pub trait ControlAuthorizer: Send + Sync {
    fn authorize(
        &self,
        principal: Option<&AuthenticatedPrincipal>,
        action: ControlAction,
        module_id: Option<&str>,
    ) -> Result<(), String>;
}

struct PermissiveControlAuthorizer;
impl ControlAuthorizer for PermissiveControlAuthorizer {
    fn authorize(
        &self,
        _principal: Option<&AuthenticatedPrincipal>,
        _action: ControlAction,
        _module_id: Option<&str>,
    ) -> Result<(), String> {
        Ok(())
    }
}

enum ControlCommand {
    Deploy(protrus_gate::DeployRequest),
    /// A deploy that replaces an existing module, authorized as `Update`.
    Update(protrus_gate::DeployRequest),
    Uninstall(ModuleId),
    Approve { id: ModuleId, approver: String },
    Reject { id: ModuleId, approver: String },
    Rollback { id: ModuleId, revision: protrus_core::Revision },
}

enum ControlCommandResult {
    Module(ModuleRecord),
    Uninstalled,
    Rejected,
}

impl ControlCommand {
    fn action(&self) -> ControlAction {
        match self {
            Self::Deploy(_) => ControlAction::Deploy,
            Self::Update(_) => ControlAction::Update,
            Self::Uninstall(_) => ControlAction::Uninstall,
            Self::Approve { .. } => ControlAction::Approve,
            Self::Reject { .. } => ControlAction::Reject,
            Self::Rollback { .. } => ControlAction::Rollback,
        }
    }
    fn module_id(&self) -> &ModuleId {
        match self {
            Self::Deploy(request) | Self::Update(request) => &request.record.module_id,
            Self::Uninstall(id)
            | Self::Approve { id, .. }
            | Self::Reject { id, .. }
            | Self::Rollback { id, .. } => id,
        }
    }
}

/// REST's command entry: a denial is a 403 `FORBIDDEN` problem and a domain failure keeps its
/// code (design 24 §Module error bodies).
fn dispatch_rest_command(
    source: &dyn ControlPlaneSource,
    authorizer: &dyn ControlAuthorizer,
    principal: Option<&AuthenticatedPrincipal>,
    command: ControlCommand,
) -> Result<ControlCommandResult, RestProblem> {
    authorizer
        .authorize(principal, command.action(), Some(command.module_id().as_str()))
        .map_err(RestProblem::forbidden)?;
    execute_control_command(source, command).map_err(RestProblem::from)
}

/// The command half of `dispatch_rest_command`, for callers (MCP) that must report an
/// authorization denial differently from a domain failure.
fn execute_control_command(
    source: &dyn ControlPlaneSource,
    command: ControlCommand,
) -> Result<ControlCommandResult, ControlError> {
    execute_control_command_with_progress(source, command, &protrus_gate::NoDeployProgress)
}

/// `execute_control_command` whose deploys report stages to `progress` (design 17 §4.6).
fn execute_control_command_with_progress(
    source: &dyn ControlPlaneSource,
    command: ControlCommand,
    progress: &dyn protrus_gate::DeployProgress,
) -> Result<ControlCommandResult, ControlError> {
    match command {
        ControlCommand::Deploy(request) | ControlCommand::Update(request) => source
            .deploy_with_progress(request, progress)
            .map(ControlCommandResult::Module),
        ControlCommand::Uninstall(id) => {
            source.uninstall(&id)?;
            Ok(ControlCommandResult::Uninstalled)
        }
        ControlCommand::Approve { id, approver } => source
            .approve_pending(&id, &approver)
            .map(ControlCommandResult::Module),
        ControlCommand::Reject { id, approver } => {
            source.reject_pending(&id, &approver)?;
            Ok(ControlCommandResult::Rejected)
        }
        ControlCommand::Rollback { id, revision } => source
            .rollback_stored(&id, revision)
            .map(ControlCommandResult::Module)
            .map_err(ControlError::from),
    }
}

pub struct ControlPlane<S: ModuleStatusSource> {
    pub status: S,
}
impl<S: ModuleStatusSource> ModuleStatusSource for ControlPlane<S> {
    fn module(&self, id: &ModuleId) -> Result<Option<ModuleRecord>, String> {
        self.status.module(id)
    }
    fn runtime_id(&self, record: &ModuleRecord) -> Option<String> {
        self.status.runtime_id(record)
    }
    fn bound_generation(&self, record: &ModuleRecord) -> Option<u64> {
        self.status.bound_generation(record)
    }
    fn isolation_mode(&self) -> &'static str {
        self.status.isolation_mode()
    }
    fn isolation_mode_of(&self, record: &ModuleRecord) -> String {
        self.status.isolation_mode_of(record)
    }
    fn runtimes(&self) -> Result<Vec<protrus_core::RuntimeInfo>, String> {
        self.status.runtimes()
    }
    fn library_exports(&self, record: &ModuleRecord) -> Vec<String> {
        self.status.library_exports(record)
    }
    fn bridged_services(&self, record: &ModuleRecord) -> Vec<String> {
        self.status.bridged_services(record)
    }
}

impl<S, B> ModuleStatusSource for DeploymentService<S, B>
where
    S: protrus_core::ModuleStore,
    B: protrus_core::RuntimeBackend,
{
    fn module(&self, id: &ModuleId) -> Result<Option<ModuleRecord>, String> {
        self.module_record(id).map_err(|error| error.to_string())
    }
    fn runtime_id(&self, record: &ModuleRecord) -> Option<String> {
        DeploymentService::runtime_id(self, record)
    }
    fn bound_generation(&self, record: &ModuleRecord) -> Option<u64> {
        self.bound_shared_lib_generation(record)
    }
    fn isolation_mode(&self) -> &'static str {
        DeploymentService::isolation_mode(self)
    }
    fn isolation_mode_of(&self, record: &ModuleRecord) -> String {
        DeploymentService::isolation_mode_of(self, record)
    }
    fn runtimes(&self) -> Result<Vec<protrus_core::RuntimeInfo>, String> {
        DeploymentService::runtimes(self).map_err(|error| error.to_string())
    }
    fn library_exports(&self, record: &ModuleRecord) -> Vec<String> {
        DeploymentService::library_exports(self, record)
    }
    fn bridged_services(&self, record: &ModuleRecord) -> Vec<String> {
        DeploymentService::bridged_services(self, record)
    }
}
impl<S, B> ModuleListSource for DeploymentService<S, B>
where
    S: protrus_core::ModuleStore,
    B: protrus_core::RuntimeBackend,
{
    fn active_modules(&self) -> Result<Vec<ModuleRecord>, String> {
        self.active_module_records()
            .map_err(|error| error.to_string())
    }
}
impl<S, B> ModuleRouteSource for DeploymentService<S, B>
where
    S: protrus_core::ModuleStore,
    B: protrus_core::RuntimeBackend,
{
    fn routes(&self, id: &ModuleId) -> Result<Vec<RouteInfo>, String> {
        Ok(self
            .router()
            .snapshot()
            .iter()
            .filter(|(_, target)| &target.module_id == id)
            .map(|(key, _)| RouteInfo {
                methods: vec![key.method.clone()],
                patterns: vec![key.path.clone()],
            })
            .collect())
    }
}
impl<S, B> ModuleHistorySource for DeploymentService<S, B>
where
    S: protrus_core::ModuleStore,
    B: protrus_core::RuntimeBackend,
{
    fn history(&self, id: &ModuleId) -> Result<Vec<ModuleRecord>, String> {
        self.module_history(id).map_err(|error| error.to_string())
    }
}
impl<S, B> ApprovalSource for DeploymentService<S, B>
where
    S: protrus_core::ModuleStore,
    B: protrus_core::RuntimeBackend,
{
    fn approve_pending(
        &self,
        id: &ModuleId,
        approver: &str,
    ) -> Result<ModuleRecord, ControlError> {
        self.approve_pending(id, approver)
            .map(|outcome| outcome.record)
            .map_err(ControlError::from)
    }
    fn reject_pending(&self, id: &ModuleId, approver: &str) -> Result<(), String> {
        self.reject_pending(id, approver)
            .map_err(|error| error.to_string())
    }
}
impl<S, B> RollbackSource for DeploymentService<S, B>
where
    S: protrus_core::ModuleStore,
    B: protrus_core::RuntimeBackend,
{
    fn rollback_stored(
        &self,
        id: &ModuleId,
        revision: protrus_core::Revision,
    ) -> Result<ModuleRecord, String> {
        self.rollback_stored(id, revision)
            .map(|outcome| outcome.record)
            .map_err(|error| error.to_string())
    }
}
impl<S, B> DeploySource for DeploymentService<S, B>
where
    S: protrus_core::ModuleStore,
    B: protrus_core::RuntimeBackend,
{
    fn deploy(&self, request: protrus_gate::DeployRequest) -> Result<ModuleRecord, ControlError> {
        self.deploy(request)
            .map(|outcome| outcome.record)
            .map_err(ControlError::from)
    }
    fn deploy_with_progress(
        &self,
        request: protrus_gate::DeployRequest,
        progress: &dyn protrus_gate::DeployProgress,
    ) -> Result<ModuleRecord, ControlError> {
        self.deploy_with_progress(request, progress)
            .map(|outcome| outcome.record)
            .map_err(ControlError::from)
    }
}
impl<S, B> ArtifactSource for DeploymentService<S, B>
where
    S: protrus_core::ModuleStore,
    B: protrus_core::RuntimeBackend,
{
    fn artifact(
        &self,
        digest: &protrus_artifact::ArtifactDigest,
    ) -> Result<Option<protrus_artifact::SignedArtifact>, String> {
        self.artifacts()
            .load(digest)
            .map_err(|error| error.to_string())
    }
}
impl<S, B> UninstallSource for DeploymentService<S, B>
where
    S: protrus_core::ModuleStore,
    B: protrus_core::RuntimeBackend,
{
    fn uninstall(&self, id: &ModuleId) -> Result<(), String> {
        self.uninstall(id).map_err(|e| e.to_string())
    }
}

#[derive(Clone)]
pub struct WebState {
    pub source: Arc<dyn ControlPlaneSource>,
    pub mcp: Arc<McpSessionStore>,
    pub authorizer: Arc<dyn ControlAuthorizer>,
}

impl WebState {
    fn new(source: Arc<dyn ControlPlaneSource>) -> Self {
        Self {
            source,
            mcp: Arc::new(McpSessionStore::default()),
            authorizer: Arc::new(PermissiveControlAuthorizer),
        }
    }

    fn with_authorizer(mut self, authorizer: Arc<dyn ControlAuthorizer>) -> Self {
        self.authorizer = authorizer;
        self
    }
}

struct McpSession {
    events: VecDeque<(u64, Value)>,
    next_event_id: u64,
    sender: broadcast::Sender<(u64, Value)>,
    /// Java's `McpSession.owner`: the principal that initialized the session (`None` when
    /// unauthenticated). Only requests from the same principal may use it.
    owner: Option<String>,
    /// Java's `lastActivityNanos`: reset by every successful owner lookup.
    last_activity: std::time::Instant,
}

/// Java's `protean.mcp.session.timeout` default (`30m`).
pub const MCP_SESSION_IDLE_TIMEOUT: Duration = Duration::from_secs(30 * 60);
/// Java's `protean.mcp.session.replay-buffer` default: events kept per session for
/// `Last-Event-ID` replay.
pub const MCP_SESSION_REPLAY_BUFFER: usize = 256;
/// Java's `McpSessionRegistry.HEARTBEAT_MS`: the sweep cadence while a stream is open.
const MCP_SESSION_SWEEP_INTERVAL: Duration = Duration::from_secs(15);

/// The MCP server's state: sessions with their replay buffers, and Protean `McpDispatcher`'s
/// server-global log threshold, resource subscriptions, and list page size.
pub struct McpSessionStore {
    sessions: Mutex<BTreeMap<String, McpSession>>,
    log_level: std::sync::atomic::AtomicU8,
    subscriptions: std::sync::Mutex<std::collections::BTreeSet<String>>,
    page_size: std::sync::atomic::AtomicUsize,
    tools: std::sync::RwLock<Vec<Arc<dyn McpTool>>>,
    inflight: std::sync::Mutex<BTreeMap<String, Arc<mcp_features::McpCancellation>>>,
    strict_schema: std::sync::atomic::AtomicBool,
    /// Protean's `mcp.session.enabled`: when off there is no session registry, so `initialize`
    /// issues no `Mcp-Session-Id`, a session id is not checked, and GET has no stream (405).
    sessions_enabled: bool,
    /// Java's idle timeout in milliseconds; 0 disables idle reclaim.
    idle_timeout_ms: AtomicU64,
    /// Java's replay buffer capacity: the newest events each session keeps for replay.
    replay_buffer: AtomicUsize,
}

impl Default for McpSessionStore {
    fn default() -> Self {
        Self {
            sessions: Mutex::default(),
            log_level: std::sync::atomic::AtomicU8::new(McpLogLevel::Info as u8),
            subscriptions: std::sync::Mutex::default(),
            page_size: std::sync::atomic::AtomicUsize::new(MCP_DEFAULT_PAGE_SIZE),
            tools: std::sync::RwLock::default(),
            inflight: std::sync::Mutex::default(),
            strict_schema: std::sync::atomic::AtomicBool::new(false),
            sessions_enabled: true,
            idle_timeout_ms: AtomicU64::new(MCP_SESSION_IDLE_TIMEOUT.as_millis() as u64),
            replay_buffer: AtomicUsize::new(MCP_SESSION_REPLAY_BUFFER),
        }
    }
}

impl McpSessionStore {
    /// A purely stateless store, Protean's transport with `mcp.session.enabled=false`.
    pub fn without_sessions() -> Self {
        Self {
            sessions_enabled: false,
            ..Self::default()
        }
    }

    pub fn sessions_enabled(&self) -> bool {
        self.sessions_enabled
    }

    /// Java's `protean.mcp.session.timeout`: sessions with no owner lookup for longer than this
    /// are reclaimed. `Duration::ZERO` disables idle reclaim, as a non-positive value does in Java.
    pub fn set_session_idle_timeout(&self, timeout: Duration) {
        self.idle_timeout_ms.store(
            u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    pub fn session_idle_timeout(&self) -> Duration {
        Duration::from_millis(self.idle_timeout_ms.load(Ordering::Relaxed))
    }

    /// Java's `protean.mcp.session.replay-buffer`: how many of the newest events each session
    /// keeps for `Last-Event-ID` replay. Older events are dropped first; 0 keeps none.
    pub fn set_session_replay_buffer(&self, events: usize) {
        self.replay_buffer.store(events, Ordering::Relaxed);
    }

    pub fn session_replay_buffer(&self) -> usize {
        self.replay_buffer.load(Ordering::Relaxed)
    }

    /// Java answers 404 to a session id it does not know or that another principal owns, and
    /// checks nothing when sessions are off.
    async fn rejects_session(&self, id: &str, principal: Option<&str>) -> bool {
        self.sessions_enabled && !self.lookup(id, principal).await
    }

    /// Java's `McpSessionRegistry.get(id, principalName)`: true only when the session exists and
    /// belongs to `principal`; another principal's session is indistinguishable from an unknown
    /// one. Only a successful lookup counts as activity.
    async fn lookup(&self, id: &str, principal: Option<&str>) -> bool {
        let mut sessions = self.sessions.lock().await;
        self.reclaim_idle(&mut sessions);
        match sessions.get_mut(id) {
            Some(session) if session.owner.as_deref() == principal => {
                session.last_activity = std::time::Instant::now();
                true
            }
            _ => false,
        }
    }

    /// Java's `sweep`: removes every session idle longer than the timeout. Dropping a session
    /// drops its sender, which ends its open GET stream as Java's `terminate` completes it.
    fn reclaim_idle(&self, sessions: &mut BTreeMap<String, McpSession>) {
        let timeout = self.session_idle_timeout();
        if timeout.is_zero() {
            return;
        }
        sessions.retain(|_, session| session.last_activity.elapsed() <= timeout);
    }

    async fn sweep(&self) {
        let mut sessions = self.sessions.lock().await;
        self.reclaim_idle(&mut sessions);
    }

    /// Java's `McpSessionRegistry.broadcast`: the notification goes to every session's stream.
    pub async fn broadcast(&self, payload: Value) {
        let ids: Vec<String> = {
            let mut sessions = self.sessions.lock().await;
            self.reclaim_idle(&mut sessions);
            sessions.keys().cloned().collect()
        };
        for id in ids {
            self.publish(&id, payload.clone()).await;
        }
    }

    /// Java's `create()`: an unowned session, usable by unauthenticated requests only.
    #[cfg(test)]
    async fn create(&self) -> String {
        self.create_for(None).await
    }

    /// Java's `create(owner)`: a session with a random UUID id, bound to the principal that
    /// initialized it.
    async fn create_for(&self, owner: Option<&str>) -> String {
        let id = uuid::Uuid::new_v4().to_string();
        let (sender, _) = broadcast::channel(64);
        let mut sessions = self.sessions.lock().await;
        self.reclaim_idle(&mut sessions);
        sessions.insert(
            id.clone(),
            McpSession {
                events: VecDeque::new(),
                next_event_id: 0,
                sender,
                owner: owner.map(str::to_owned),
                last_activity: std::time::Instant::now(),
            },
        );
        id
    }

    /// Java's DELETE: terminates the session only when `principal` owns it.
    async fn terminate(&self, id: &str, principal: Option<&str>) {
        if self.lookup(id, principal).await {
            self.sessions.lock().await.remove(id);
        }
    }

    async fn open(
        &self,
        id: &str,
        principal: Option<&str>,
        after: u64,
    ) -> Option<(Vec<(u64, Value)>, broadcast::Receiver<(u64, Value)>)> {
        let mut sessions = self.sessions.lock().await;
        self.reclaim_idle(&mut sessions);
        let session = sessions
            .get_mut(id)
            .filter(|session| session.owner.as_deref() == principal)?;
        session.last_activity = std::time::Instant::now();
        let replay = session
            .events
            .iter()
            .filter(|(event_id, _)| *event_id > after)
            .cloned()
            .collect();
        Some((replay, session.sender.subscribe()))
    }

    pub async fn publish(&self, id: &str, payload: Value) -> bool {
        let cap = self.session_replay_buffer();
        let mut sessions = self.sessions.lock().await;
        let Some(session) = sessions.get_mut(id) else {
            return false;
        };
        session.next_event_id += 1;
        let event = (session.next_event_id, payload);
        session.events.push_back(event.clone());
        while session.events.len() > cap {
            session.events.pop_front();
        }
        let _ = session.sender.send(event);
        true
    }
}

/// Deployment companion for the component-serving data plane. It deliberately creates targets
/// before `DeploymentService` publishes the route revision, and retains an old target until that
/// service reports a successful generation drain.
#[derive(Clone)]
pub struct ComponentDataPlaneActivation {
    invocations: Arc<ComponentInvocationRegistry>,
    traces: Arc<TraceStore>,
    limits: HttpLimits,
    fuel: u64,
    deadline: Duration,
}

/// Async counterpart of `ComponentDataPlaneActivation`. It preserves the same deployment order:
/// verify and install the revision target before route publication; remove it only when the gate
/// service finishes draining that revision.
#[derive(Clone)]
pub struct AsyncComponentDataPlaneActivation {
    invocations: Arc<AsyncComponentInvocationRegistry>,
    traces: Arc<TraceStore>,
    limits: HttpLimits,
    fuel: u64,
    deadline: Duration,
}

impl AsyncComponentDataPlaneActivation {
    pub fn new(
        invocations: Arc<AsyncComponentInvocationRegistry>,
        traces: Arc<TraceStore>,
        limits: HttpLimits,
        fuel: u64,
        deadline: Duration,
    ) -> Self {
        Self {
            invocations,
            traces,
            limits,
            fuel,
            deadline,
        }
    }

    pub fn invocations(&self) -> &Arc<AsyncComponentInvocationRegistry> {
        &self.invocations
    }
}

impl protrus_gate::DataPlaneActivation for AsyncComponentDataPlaneActivation {
    fn activate(
        &self,
        record: &ModuleRecord,
        artifact: &protrus_artifact::SignedArtifact,
    ) -> Result<(), String> {
        self.invocations
            .install_verified_artifact(
                record.clone(),
                artifact,
                self.limits,
                self.fuel,
                self.deadline,
                self.traces.clone(),
            )
            .map(|_| ())
    }

    fn deactivate(&self, record: &ModuleRecord) {
        self.invocations.remove(&record.module_id, &record.revision);
    }
}

impl ComponentDataPlaneActivation {
    pub fn new(
        invocations: Arc<ComponentInvocationRegistry>,
        traces: Arc<TraceStore>,
        limits: HttpLimits,
        fuel: u64,
        deadline: Duration,
    ) -> Self {
        Self {
            invocations,
            traces,
            limits,
            fuel,
            deadline,
        }
    }
    pub fn invocations(&self) -> &Arc<ComponentInvocationRegistry> {
        &self.invocations
    }
}

impl protrus_gate::DataPlaneActivation for ComponentDataPlaneActivation {
    fn activate(
        &self,
        record: &ModuleRecord,
        artifact: &protrus_artifact::SignedArtifact,
    ) -> Result<(), String> {
        self.invocations
            .install_verified_artifact(
                record.clone(),
                artifact,
                self.limits,
                self.fuel,
                self.deadline,
                self.traces.clone(),
            )
            .map(|_| ())
    }
    fn deactivate(&self, record: &ModuleRecord) {
        self.invocations.remove(&record.module_id, &record.revision);
    }
}

/// Owns the one invocation registry shared by deployment activation and the module HTTP router.
/// Hosts attach `activation()` while constructing `DeploymentService`, then obtain the serving
/// router through `router_for_service()` so those two boundaries cannot receive different
/// component registries by accident.
#[derive(Clone)]
pub struct ComponentDispatch {
    activation: Arc<ComponentDataPlaneActivation>,
}

impl ComponentDispatch {
    pub fn new(traces: Arc<TraceStore>, limits: HttpLimits, fuel: u64, deadline: Duration) -> Self {
        Self {
            activation: Arc::new(ComponentDataPlaneActivation::new(
                Arc::new(ComponentInvocationRegistry::default()),
                traces,
                limits,
                fuel,
                deadline,
            )),
        }
    }
    pub fn activation(&self) -> Arc<ComponentDataPlaneActivation> {
        self.activation.clone()
    }
    pub fn router_for_service<S, B>(&self, service: Arc<DeploymentService<S, B>>) -> Router
    where
        S: protrus_core::ModuleStore + 'static,
        B: protrus_core::RuntimeBackend + 'static,
    {
        let routes = service.router().clone();
        let source: Arc<dyn ControlPlaneSource> = service;
        router_with_component_dispatch(source, routes, self.activation.invocations().clone())
    }

    pub fn router_for_service_with_mcp<S, B>(
        &self,
        service: Arc<DeploymentService<S, B>>,
        mcp: impl Into<McpMount>,
    ) -> Router
    where
        S: protrus_core::ModuleStore + 'static,
        B: protrus_core::RuntimeBackend + 'static,
    {
        let routes = service.router().clone();
        let source: Arc<dyn ControlPlaneSource> = service;
        router_with_component_dispatch_and_mcp(
            source,
            routes,
            self.activation.invocations().clone(),
            mcp,
        )
    }
}

pub fn router(source: Arc<dyn ControlPlaneSource>) -> Router {
    router_with_mcp(source, false)
}

/// Adds the evidence-backed first MCP slice only when explicitly enabled. The default `router`
/// keeps the `/platform/mcp` surface absent, matching Protean's fail-safe configuration.
pub fn router_with_mcp(source: Arc<dyn ControlPlaneSource>, mcp: impl Into<McpMount>) -> Router {
    router_with_mcp_and_authorizer(source, mcp, Arc::new(PermissiveControlAuthorizer))
}

/// Whether a router serves `/platform/mcp`, and over which session store. `true` mounts MCP over
/// a store of its own; a shared store lets the embedder register tools and push notifications.
#[derive(Clone)]
pub enum McpMount {
    Off,
    On(Arc<McpSessionStore>),
}

impl From<bool> for McpMount {
    fn from(enabled: bool) -> Self {
        if enabled {
            Self::On(Arc::new(McpSessionStore::default()))
        } else {
            Self::Off
        }
    }
}

impl From<Arc<McpSessionStore>> for McpMount {
    fn from(store: Arc<McpSessionStore>) -> Self {
        Self::On(store)
    }
}

pub fn router_with_mcp_and_authorizer(
    source: Arc<dyn ControlPlaneSource>,
    mcp: impl Into<McpMount>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    let mcp = match mcp.into() {
        McpMount::Off => None,
        McpMount::On(store) => Some(store),
    };
    control_router(source, mcp, authorizer)
}

/// The control plane with MCP mounted over a store the embedder keeps, so it can push
/// `notifications/message` and `notifications/resources/updated` (Java's `emitLog` and
/// `notifyResourceUpdated` library primitives).
pub fn router_with_mcp_session_store(
    source: Arc<dyn ControlPlaneSource>,
    mcp: Arc<McpSessionStore>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    control_router(source, Some(mcp), authorizer)
}

fn control_router(
    source: Arc<dyn ControlPlaneSource>,
    mcp: Option<Arc<McpSessionStore>>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    let router = Router::new()
        .route("/platform/modules", get(modules).post(deploy))
        .route("/platform/runtimes", get(runtimes))
        .route(
            "/platform/modules/from-manifest",
            post(deploy_from_manifest),
        )
        .route(
            "/platform/modules/{module_id}",
            get(module)
                .put(replace_module)
                .patch(patch_module)
                .delete(uninstall),
        )
        .route("/platform/modules/{module_id}/routes", get(module_routes))
        .route(
            "/platform/modules/{module_id}/versions",
            get(module_versions),
        )
        .route(
            "/platform/modules/{module_id}/approve",
            post(approve_module),
        )
        .route("/platform/modules/{module_id}/reject", post(reject_module))
        .route(
            "/platform/modules/{module_id}/reload-resources",
            post(reload_resources),
        )
        .route(
            "/platform/modules/{module_id}/rollback",
            post(rollback_module),
        );
    let mut state = WebState::new(source).with_authorizer(authorizer);
    let router = match mcp {
        Some(mcp) => {
            state.mcp = mcp;
            router.route(
                "/platform/mcp",
                post(mcp_post).get(mcp_get).delete(mcp_delete),
            )
        }
        None => router,
    };
    router.with_state(state)
}

const MCP_PROTOCOL_VERSION: &str = "2025-11-25";

/// The optional surfaces a control-plane router may carry, as `mcp_post` extracts them.
#[derive(Clone)]
struct McpSurfaces {
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    config: Option<axum::Extension<Arc<protrus_config::ConfigService>>>,
    traces: Option<axum::Extension<Arc<ConsoleStreamHub>>>,
    scopes: Option<axum::Extension<Arc<dyn ScopeAdminSource>>>,
    shared_libs: Option<axum::Extension<Arc<dyn SharedLibSource>>>,
    debug: Option<axum::Extension<Arc<DebugSurface>>>,
}

/// Java's `McpHttpController.post`: every request with an id is registered for
/// `notifications/cancelled`, and a `tools/call` carrying `_meta.progressToken` is answered as an
/// SSE stream of `notifications/progress` ending with the response.
// Each argument is an axum extractor: one per optional surface the router may carry.
#[allow(clippy::too_many_arguments)]
async fn mcp_post(
    State(state): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    config: Option<axum::Extension<Arc<protrus_config::ConfigService>>>,
    traces: Option<axum::Extension<Arc<ConsoleStreamHub>>>,
    scopes: Option<axum::Extension<Arc<dyn ScopeAdminSource>>>,
    shared_libs: Option<axum::Extension<Arc<dyn SharedLibSource>>>,
    debug: Option<axum::Extension<Arc<DebugSurface>>>,
    headers: HeaderMap,
    Json(message): Json<Value>,
) -> Response {
    let surfaces = McpSurfaces { principal, config, traces, scopes, shared_libs, debug };
    let session_id = headers
        .get("Mcp-Session-Id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let method = message.get("method").and_then(jackson_text);
    let token = message
        .pointer("/params/_meta/progressToken")
        .filter(|token| !token.is_null())
        .cloned();
    let streams = token.is_some() && method.as_deref() == Some("tools/call");
    // Java validates the protocol version, then the session (which must be known and belong to
    // the calling principal), before it dispatches or opens a progress stream.
    if let Some(version) = headers
        .get("MCP-Protocol-Version")
        .and_then(|value| value.to_str().ok())
        && version != MCP_PROTOCOL_VERSION
    {
        return mcp_problem(version);
    }
    if let Some(session_id) = session_id.as_deref().filter(|id| !id.trim().is_empty())
        && method.as_deref() != Some("initialize")
        && state
            .mcp
            .rejects_session(session_id, surfaces.principal.as_ref().map(|p| p.0.0.as_str()))
            .await
    {
        return mcp_session_problem(session_id, StatusCode::NOT_FOUND).into_response();
    }
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    let progress = Arc::new(mcp_features::McpProgress::new(
        token.filter(|_| streams).map(|token| (token, sender.clone())),
    ));
    let key = message.get("id").filter(|id| !id.is_null()).and_then(|id| {
        state
            .mcp
            .begin_request(session_id.as_deref(), id, progress.cancellation.clone())
    });
    if !streams {
        drop(sender);
        let response = mcp_respond(state.clone(), surfaces, headers, message, progress).await;
        state.mcp.end_request(key);
        return response;
    }
    tokio::spawn(in_current_trace(async move {
        let response = mcp_respond(state.clone(), surfaces, headers, message, progress).await;
        state.mcp.end_request(key);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
        if let Some(body) = body {
            let _ = sender.send(body);
        }
    }));
    let mut receiver = receiver;
    let stream = async_stream::stream! {
        while let Some(payload) = receiver.recv().await {
            if let Ok(event) = Event::default().json_data(payload) {
                yield Ok::<Event, Infallible>(event);
            }
        }
    };
    Sse::new(stream).into_response()
}

async fn mcp_respond(
    WebState {
        source,
        mcp,
        authorizer,
    }: WebState,
    McpSurfaces {
        principal,
        config,
        traces,
        scopes,
        shared_libs,
        debug,
    }: McpSurfaces,
    headers: HeaderMap,
    message: Value,
    progress: Arc<mcp_features::McpProgress>,
) -> Response {
    let session_id = headers
        .get("Mcp-Session-Id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    if let Some(version) = headers
        .get("MCP-Protocol-Version")
        .and_then(|value| value.to_str().ok())
        && version != MCP_PROTOCOL_VERSION
    {
        return mcp_problem(version);
    }
    // Java's dispatcher reads `id` and `method` only; it does not check the `jsonrpc` member.
    let id = message.get("id").cloned().unwrap_or(Value::Null);
    let notification = message.get("id").is_none() || message["id"].is_null();
    let protocol_error = |code: &str, detail: &str| {
        if notification {
            StatusCode::ACCEPTED.into_response()
        } else {
            Json(mcp_protocol_problem(id.clone(), code, detail)).into_response()
        }
    };
    let method = message.get("method").and_then(jackson_text);
    let Some(method) = method.as_deref() else {
        return protocol_error("MALFORMED_REQUEST", "malformed request: missing method");
    };
    // Every tool the server lists, in Java's registration order, with registered tools laid over.
    let tool_list = || {
        let mut tools = mcp_module_tools();
        if traces.is_some() {
            tools.extend(mcp_trace_tools());
        }
        if config.is_some() {
            tools.extend(mcp_config_tools());
        }
        // Java registers the shared-lib and scope tools whenever MCP is on and gates each call.
        tools.extend(shared_lib::mcp_shared_lib_tools());
        tools.extend(scope::mcp_scope_tools());
        // Java's `DebugMcpConfiguration` registers the debug tools with MCP and gates each call.
        tools.extend(debug::mcp_debug_tools());
        mcp.overlay_registered_tools(&mut tools);
        tools
    };
    let called_tool = (method == "tools/call")
        .then(|| message.pointer("/params/name").and_then(Value::as_str))
        .flatten()
        .and_then(|name| tool_list().into_iter().find(|tool| tool["name"] == name));
    let mut result = match method {
        "initialize" => json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            // Java advertises only what it implements (design 17 §4.6).
            "capabilities": {
                "tools": {"listChanged": true},
                "resources": {"subscribe": true},
                "prompts": {},
                "logging": {},
                "completions": {}
            },
            "serverInfo": {"name": "protean", "version": env!("CARGO_PKG_VERSION")}
        }),
        "ping" => json!({}),
        "resources/list" => json!({"resources": [
            {
                "uri": "protean://modules",
                "name": "modules",
                "description": "List of deployed module states",
                "mimeType": "application/json"
            }
        ]}),
        "resources/templates/list" => json!({"resourceTemplates": [
            {
                "uriTemplate": "protean://modules/{id}/versions",
                "name": "module-versions",
                "description": "Durable module revision history",
                "mimeType": "application/json"
            },
            {
                "uriTemplate": "protean://modules/{id}/routes",
                "name": "module-routes",
                "description": "Routes registered for the module",
                "mimeType": "application/json"
            }
        ]}),
        "resources/read" => match mcp_read_resource(
            &*source,
            traces.as_deref().map(Arc::as_ref),
            message.get("params"),
        ) {
            Ok(resource) => resource,
            Err((code, detail)) => return protocol_error(code, &detail),
        },
        "prompts/list" => json!({"prompts": [{
            "name": "create-module",
            "description": "Guides authoring a signed Protrus module artifact",
            "arguments": [{
                "name": "purpose",
                "description": "Description of the functionality the module should provide",
                "required": true
            }]
        }]}),
        "prompts/get" => match mcp_create_module_prompt(message.get("params")) {
            Ok(prompt) => prompt,
            Err(detail) => return protocol_error("INVALID_ARGUMENT", &detail),
        },
        "logging/setLevel" => match mcp.set_log_level(message.get("params")) {
            Ok(result) => result,
            Err(detail) => return protocol_error("INVALID_ARGUMENT", &detail),
        },
        "completion/complete" => match mcp_features::complete(&*source, message.get("params")) {
            Ok(result) => result,
            Err((code, detail)) => return protocol_error(code, &detail),
        },
        "resources/subscribe" | "resources/unsubscribe" => {
            match mcp.set_subscription(message.get("params"), method == "resources/subscribe") {
                Ok(result) => result,
                Err(detail) => return protocol_error("INVALID_ARGUMENT", &detail),
            }
        }
        "tools/list" => json!({"tools": tool_list()}),
        // Java's debug execution gate runs first, before strict-schema checks and authorization.
        "tools/call"
            if message
                .pointer("/params/name")
                .and_then(Value::as_str)
                .is_some_and(|name| debug::MCP_DEBUG_TOOLS.contains(&name))
                && !debug.as_ref().is_some_and(|surface| surface.enabled()) =>
        {
            mcp_tool_problem("DEBUG_DISABLED", debug::DEBUG_DISABLED_DETAIL, json!({}))
        }
        // Java's strict mode validates the arguments before authorization.
        "tools/call"
            if let Some(violations) = called_tool.as_ref().filter(|_| mcp.strict_schema()).and_then(|tool| {
                mcp_features::input_schema_violations(tool, message.pointer("/params/arguments"))
            }) =>
        {
            mcp_tool_problem(
                "INVALID_ARGUMENT",
                &format!("arguments violate inputSchema: {violations}"),
                json!({}),
            )
        }
        "tools/call"
            if message
                .pointer("/params/name")
                .and_then(Value::as_str)
                .is_some_and(|name| mcp.registered_tool(name).is_some()) =>
        {
            let name = message["params"]["name"].as_str().unwrap_or_default();
            let tool = mcp.registered_tool(name).expect("guarded by the match arm");
            let arguments = message.pointer("/params/arguments").filter(|arguments| !arguments.is_null());
            let context = McpCallContext {
                principal: principal.as_ref().map(|principal| principal.0.clone()),
                session_id: session_id.clone(),
                meta: message.pointer("/params/_meta").cloned(),
                progress: Some(progress.clone()),
            };
            match mcp_features::call_registered_tool(&*tool, &*authorizer, &context, arguments) {
                Ok(result) => result,
                Err(detail) => return protocol_error("INVALID_ARGUMENT", &detail),
            }
        }
        "tools/call"
            if traces.is_some()
                && message
                    .pointer("/params/name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| MCP_TRACE_TOOLS.contains(&name)) =>
        {
            let arguments = message.pointer("/params/arguments").filter(|arguments| !arguments.is_null());
            let name = message["params"]["name"].as_str().unwrap_or_default();
            mcp_authorize(&*authorizer, principal.as_ref().map(|principal| &principal.0), name, arguments)
                .unwrap_or_else(|| {
                    mcp_trace_call(traces.as_ref().expect("guarded by the match arm"), name, arguments)
                })
        }
        "tools/call"
            if config.is_some()
                && matches!(
                    message.pointer("/params/name").and_then(Value::as_str),
                    Some("config.list" | "config.get" | "config.set")
                ) =>
        {
            let arguments = message.pointer("/params/arguments").filter(|arguments| !arguments.is_null());
            mcp_config_call(
                config.as_ref().expect("guarded by the match arm"),
                &*authorizer,
                principal.as_ref().map(|principal| &principal.0),
                message["params"]["name"].as_str().unwrap_or_default(),
                arguments,
            )
        }
        "tools/call"
            if message
                .pointer("/params/name")
                .and_then(Value::as_str)
                .is_some_and(|name| scope::MCP_SCOPE_TOOLS.contains(&name)) =>
        {
            let arguments = message.pointer("/params/arguments").filter(|arguments| !arguments.is_null());
            scope::mcp_scope_call(
                scopes.as_ref().map(|scopes| scopes.0.as_ref()),
                &*authorizer,
                principal.as_ref().map(|principal| &principal.0),
                message["params"]["name"].as_str().unwrap_or_default(),
                arguments,
            )
        }
        "tools/call"
            if message
                .pointer("/params/name")
                .and_then(Value::as_str)
                .is_some_and(|name| shared_lib::MCP_SHARED_LIB_TOOLS.contains(&name)) =>
        {
            let arguments = message.pointer("/params/arguments").filter(|arguments| !arguments.is_null());
            match shared_lib::mcp_shared_lib_call(
                shared_libs.as_ref().map(|store| store.0.as_ref()),
                &*authorizer,
                principal.as_ref().map(|principal| &principal.0),
                message["params"]["name"].as_str().unwrap_or_default(),
                arguments,
            ) {
                Ok(result) => result,
                Err(detail) => return protocol_error("INVALID_ARGUMENT", &detail),
            }
        }
        "tools/call"
            if let Some(surface) = debug.as_ref().filter(|_| {
                message
                    .pointer("/params/name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| debug::MCP_DEBUG_TOOLS.contains(&name))
            }) =>
        {
            let arguments = message.pointer("/params/arguments").filter(|arguments| !arguments.is_null());
            match debug::mcp_debug_call(
                surface,
                &*authorizer,
                principal.as_ref().map(|principal| &principal.0),
                message["params"]["name"].as_str().unwrap_or_default(),
                arguments,
            )
            .await
            {
                Ok(result) => result,
                Err(detail) => return protocol_error("INVALID_ARGUMENT", &detail),
            }
        }
        "tools/call" => {
            let protocol_problem = protocol_error;
            let Some(name) = message.pointer("/params/name").and_then(Value::as_str) else {
                return protocol_problem("INVALID_ARGUMENT", "tools/call: name required");
            };
            if !MCP_MODULE_TOOLS.contains(&name) {
                return protocol_problem("UNKNOWN_TOOL", &format!("unknown tool: {name}"));
            }
            // Java substitutes `{}` for absent or null arguments and reads fields from whatever
            // else arrives, so a non-object simply has none of them.
            let arguments = message.pointer("/params/arguments").filter(|arguments| !arguments.is_null());
            match mcp_module_call(
                &*source,
                &*authorizer,
                principal.as_ref().map(|principal| &principal.0),
                name,
                arguments,
                &*progress,
            ) {
                Ok(result) => result,
                Err(detail) => return protocol_problem("INVALID_ARGUMENT", &detail),
            }
        }
        "notifications/cancelled" => {
            mcp.cancel_request(session_id.as_deref(), message.get("params"));
            Value::Null
        }
        method if method.starts_with("notifications/") => {
            return StatusCode::ACCEPTED.into_response();
        }
        _ => return protocol_error("METHOD_NOT_FOUND", &format!("method not found: {method}")),
    };
    // Java lists the trace resource right after the module list.
    if method == "resources/list"
        && traces.is_some()
        && let Some(resources) = result["resources"].as_array_mut()
    {
        resources.insert(
            1,
            json!({
                "uri": "protean://traces",
                "name": "traces",
                "description": "Recent runtime request traces",
                "mimeType": "application/json"
            }),
        );
    }
    // Java's `callTool` checks a declared output schema on every successful result.
    if let Some(tool) = &called_tool
        && result["isError"] == false
        && let Some(violation) =
            mcp_features::output_schema_violation(tool, result.get("structuredContent"), mcp.strict_schema())
    {
        result = mcp_tool_problem(
            "OUTPUT_SCHEMA_VIOLATION",
            &format!("output schema violation: {violation}"),
            json!({}),
        );
    }
    // Java pages each list over the complete result.
    let list_field = match method {
        "tools/list" => Some("tools"),
        "resources/list" => Some("resources"),
        "resources/templates/list" => Some("resourceTemplates"),
        "prompts/list" => Some("prompts"),
        _ => None,
    };
    if let Some(field) = list_field
        && let Err(detail) = mcp.paginate(&mut result, field, message.get("params"))
    {
        return protocol_error("INVALID_ARGUMENT", &detail);
    }
    if notification {
        return StatusCode::ACCEPTED.into_response();
    }
    let mut response = Json(json!({"jsonrpc": "2.0", "id": id, "result": result})).into_response();
    if method == "initialize" && mcp.sessions_enabled() {
        let session_id = mcp
            .create_for(principal.as_ref().map(|p| p.0.0.as_str()))
            .await;
        response.headers_mut().insert(
            "Mcp-Session-Id",
            HeaderValue::from_str(&session_id).expect("generated session id is valid"),
        );
    }
    response
}

async fn mcp_get(
    State(WebState { mcp, .. }): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    headers: HeaderMap,
) -> Response {
    // Java answers GET errors with a bare status: 405 without sessions, then 400 and 404.
    if !mcp.sessions_enabled() {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let Some(session_id) = headers
        .get("Mcp-Session-Id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let after = headers
        .get("Last-Event-ID")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let principal = principal.map(|p| p.0.0);
    let Some((replay, mut receiver)) = mcp.open(&session_id, principal.as_deref(), after).await
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let stream = async_stream::stream! {
        for (id, payload) in replay {
            if let Ok(event) = Event::default().id(id.to_string()).json_data(payload) {
                yield Ok::<Event, Infallible>(event);
            }
        }
        // Java's sweeper reclaims idle sessions on its heartbeat; an open stream sweeps on the
        // same cadence, and ends once its session is reclaimed or terminated.
        let mut sweep = tokio::time::interval(MCP_SESSION_SWEEP_INTERVAL);
        sweep.tick().await;
        loop {
            tokio::select! {
                received = receiver.recv() => match received {
                    Ok((id, payload)) => {
                        if let Ok(event) = Event::default().id(id.to_string()).json_data(payload) {
                            yield Ok::<Event, Infallible>(event);
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                _ = sweep.tick() => mcp.sweep().await,
            }
        }
    };
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// Java's DELETE: always 204; only the principal that created the session ends it.
async fn mcp_delete(
    State(WebState { mcp, .. }): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    headers: HeaderMap,
) -> Response {
    if mcp.sessions_enabled()
        && let Some(session_id) = headers
            .get("Mcp-Session-Id")
            .and_then(|value| value.to_str().ok())
    {
        mcp.terminate(session_id, principal.as_ref().map(|p| p.0.0.as_str()))
            .await;
    }
    StatusCode::NO_CONTENT.into_response()
}

fn mcp_session_problem(session_id: &str, status: StatusCode) -> Response {
    let body = json!({
        "type": "urn:protean:error:unknown-session",
        "title": "Unknown MCP session",
        "status": status.as_u16(),
        "code": "UNKNOWN_SESSION",
        "detail": format!("unknown MCP session: {session_id}")
    });
    problem_response(status, body)
}

fn mcp_problem(version: &str) -> Response {
    let body = json!({
        "type": "urn:protean:error:unsupported-protocol-version",
        "title": "Unsupported MCP protocol version",
        "status": 400,
        "code": "UNSUPPORTED_PROTOCOL_VERSION",
        "detail": format!("unsupported MCP-Protocol-Version: {version}")
    });
    problem_response(StatusCode::BAD_REQUEST, body)
}

fn mcp_config_tools() -> [Value; 3] {
    let entry = json!({
        "type": "object",
        "properties": {
            "key": {"type": "string"},
            "value": {"description": "current value (type depends on the key)"},
            "tier": {"type": "string", "enum": ["LIVE", "FUTURE", "RESTART_CONDITIONAL", "RESTART_ARTIFACT"]},
            "liveApplicable": {"type": "boolean"}
        },
        "required": ["key", "tier", "liveApplicable"]
    });
    [
        json!({
            "name": "config.list",
            "title": "List Config",
            "description": "Lists every known protean.* configuration key with its current value, mutability tier (LIVE/FUTURE/RESTART_CONDITIONAL/RESTART_ARTIFACT), and liveApplicable (whether a change takes effect at runtime now). Read-only.",
            "inputSchema": {"type": "object", "properties": {}},
            "outputSchema": {
                "type": "object",
                "properties": {"configs": {"type": "array", "items": entry}},
                "required": ["configs"]
            },
            "annotations": mcp_read_only_annotations()
        }),
        json!({
            "name": "config.get",
            "title": "Get Config",
            "description": "Returns a single protean.* configuration key's current value, mutability tier, and liveApplicable. Accepts the key with or without the 'protean.' prefix. Read-only. Call config.list to discover the available keys.",
            "inputSchema": {
                "type": "object",
                "properties": {"key": {"type": "string", "description": "config key, e.g. trace.capacity (the 'protean.' prefix is optional)"}},
                "required": ["key"]
            },
            "outputSchema": entry,
            "annotations": mcp_read_only_annotations()
        }),
        json!({
            "name": "config.set",
            "title": "Set Config",
            "description": "Applies a batch of protean.* config changes given as {changes: {key: value}}. Atomic on validation: an unknown or invalid value aborts the whole batch (nothing applied). LIVE keys take effect immediately, FUTURE keys for instances created afterward, and restart-tier keys are reported REQUIRES_RESTART without being applied. Returns a per-key outcome. Call config.list first to discover the available keys and which are runtime-settable (tier LIVE/FUTURE).",
            "inputSchema": {
                "type": "object",
                "properties": {"changes": {"type": "object", "description": "map of config key → new value (the 'protean.' prefix is optional). See config.list for the available keys and their mutability tiers."}},
                "required": ["changes"]
            },
            "outputSchema": {
                "type": "object",
                "properties": {
                    "applied": {"type": "boolean"},
                    "outcomes": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "key": {"type": "string"},
                                // Java declares both as strings but sends null for an applied or
                                // unknown key, which its own strict mode rejects (design 17 §4.6).
                                "tier": {"type": ["string", "null"]},
                                "outcome": {"type": "string"},
                                "reason": {"type": ["string", "null"]}
                            },
                            "required": ["key", "outcome"]
                        }
                    }
                },
                "required": ["applied", "outcomes"]
            }
        }),
    ]
}

fn mcp_config_call(
    service: &protrus_config::ConfigService,
    authorizer: &dyn ControlAuthorizer,
    principal: Option<&AuthenticatedPrincipal>,
    name: &str,
    arguments: Option<&Value>,
) -> Value {
    if let Some(denied) = mcp_authorize(authorizer, principal, name, arguments) {
        return denied;
    }
    match name {
        "config.list" => {
            let configs = service.list();
            mcp_tool_ok(
                format!("{} config key(s)", configs.len()),
                json!({"configs": configs}),
            )
        }
        "config.get" => {
            let key = mcp_optional(arguments, "key");
            let Some(key) = key.as_deref() else {
                return mcp_tool_problem("INVALID_ARGUMENT", "'key' is required", json!({}));
            };
            match service.get(key) {
                Some(entry) => {
                    mcp_tool_ok(format!("{} = {}", entry.key, entry.value), json!(entry))
                }
                None => mcp_tool_problem(
                    "INVALID_ARGUMENT",
                    &format!("unknown config key: {key}"),
                    json!({}),
                ),
            }
        }
        _ => {
            let Some(changes) = arguments
                .and_then(|arguments| arguments.get("changes"))
                .and_then(Value::as_object)
                .filter(|changes| !changes.is_empty())
            else {
                return mcp_tool_problem(
                    "INVALID_ARGUMENT",
                    "'changes' must be a non-empty object of key->value",
                    json!({}),
                );
            };
            // Java audits MCP changes as `mcp:<principal|anonymous>`.
            let actor = format!(
                "mcp:{}",
                principal.map_or("anonymous", |principal| principal.0.as_str())
            );
            let result = service.apply(changes, &actor);
            if !result.applied {
                return mcp_tool_problem(
                    "INVALID_ARGUMENT",
                    "config change rejected (unknown/invalid key); nothing applied",
                    json!({"outcomes": result.outcomes}),
                );
            }
            let count = |wanted: &[protrus_config::Outcome]| {
                result
                    .outcomes
                    .iter()
                    .filter(|outcome| wanted.contains(&outcome.outcome))
                    .count()
            };
            let applied = count(&[
                protrus_config::Outcome::AppliedLive,
                protrus_config::Outcome::AppliedFuture,
            ]);
            let restart = count(&[protrus_config::Outcome::RequiresRestart]);
            let mut summary = format!("applied {applied} key(s)");
            if restart > 0 {
                summary.push_str(&format!(", {restart} require restart"));
            }
            mcp_tool_ok(summary, json!(result))
        }
    }
}

/// Java's `McpToolAnnotations.readOnly()`, shared by every read-only tool.
fn mcp_read_only_annotations() -> Value {
    json!({"readOnlyHint": true, "idempotentHint": true, "openWorldHint": false})
}

fn mcp_tool_ok(text: String, structured: Value) -> Value {
    json!({
        "content": [{"type": "text", "text": text}],
        "structuredContent": structured,
        "isError": false
    })
}

/// Java's `ErrorCode` table for the codes this adapter raises: the JSON-RPC code a protocol error
/// carries (`None` when the code only appears in tool results) and the fixed problem title.
fn mcp_error_code(code: &str) -> (Option<i32>, &'static str) {
    match code {
        "MALFORMED_REQUEST" => (Some(-32600), "Malformed JSON-RPC request"),
        "INVALID_ARGUMENT" => (Some(-32602), "Invalid argument"),
        "UNKNOWN_TOOL" => (Some(-32602), "Unknown tool"),
        "METHOD_NOT_FOUND" => (Some(-32601), "Method not found"),
        "MODULE_NOT_FOUND" => (None, "Module not found"),
        "PERMISSION_DENIED" => (None, "Permission denied"),
        "STATE_CONFLICT" => (None, "State conflict"),
        "SHARED_LIB_NOT_FOUND" => (None, "Shared lib not found"),
        "GATE_FAILED" => (None, "Promotion gate failed"),
        "OUTPUT_SCHEMA_VIOLATION" => (None, "Output schema violation"),
        "DEBUG_DISABLED" => (None, "Debug surface disabled"),
        _ => (Some(-32603), "Internal error"),
    }
}

/// Jackson's `asText(null)`: a scalar's text, `""` for an object or array, `None` for null.
fn jackson_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
        Value::Array(_) | Value::Object(_) => Some(String::new()),
    }
}

/// The result `_meta` key that carries a stable-code tool error's problem: Java's
/// `McpToolResult.PROBLEM_META_KEY`.
pub const MCP_PROBLEM_META_KEY: &str = "org.htcom.protean/problem";

/// A stable-code tool error: Java's `McpToolResult.error(code, detail)`, whose RFC 9457 problem
/// goes in `_meta` under [`MCP_PROBLEM_META_KEY`] and whose text carries the `[CODE]` prefix. It
/// carries no `structuredContent`: a declared `outputSchema` describes the success payload, and
/// clients that validate error results too would replace the error with a schema violation.
fn mcp_tool_problem(code: &str, detail: &str, extensions: Value) -> Value {
    let (_, title) = mcp_error_code(code);
    let mut problem = json!({
        "type": format!("urn:protean:error:{}", code.to_ascii_lowercase().replace('_', "-")),
        "title": title,
        "detail": detail,
        "code": code
    });
    if let (Some(problem), Some(extensions)) = (problem.as_object_mut(), extensions.as_object()) {
        problem.extend(extensions.clone());
    }
    json!({
        "content": [{"type": "text", "text": format!("[{code}] {detail}")}],
        "isError": true,
        "_meta": {MCP_PROBLEM_META_KEY: with_trace_id(problem)}
    })
}

/// A tool result without structured content: Java's `McpToolResult.ok(text)`.
fn mcp_tool_text(text: String) -> Value {
    json!({"content": [{"type": "text", "text": text}], "isError": false})
}

/// A control-plane failure as Java's dispatcher reports a `ProteanException` (stable code and its
/// extensions in the problem) or any other domain failure (plain text).
fn mcp_control_error(error: &ControlError) -> Value {
    match error {
        ControlError::Problem {
            code,
            detail,
            extensions,
        } => mcp_tool_problem(code, detail, Value::Object(extensions.clone())),
        ControlError::Message(message) => mcp_tool_error(message),
    }
}

/// A domain failure without a stable code: Java's `McpToolResult.error(text)`.
fn mcp_tool_error(text: &str) -> Value {
    json!({"content": [{"type": "text", "text": text}], "isError": true})
}

/// A protocol-level failure: Java's `McpDispatcher.error` for an `McpException` with a stable
/// code, whose problem becomes `error.data` and whose message carries the `[CODE]` prefix.
fn mcp_protocol_problem(id: Value, code: &str, detail: &str) -> Value {
    let (rpc_code, title) = mcp_error_code(code);
    json!({"jsonrpc": "2.0", "id": id, "error": {
        "code": rpc_code.unwrap_or(-32603),
        "message": format!("[{code}] {detail}"),
        "data": with_trace_id(json!({
            "type": format!("urn:protean:error:{}", code.to_ascii_lowercase().replace('_', "-")),
            "title": title,
            "detail": detail,
            "code": code
        }))
    }})
}

const MCP_MODULE_TOOLS: [&str; 12] = [
    "protean.list_modules",
    "protean.get_module",
    "protean.list_runtimes",
    "protean.module_versions",
    "protean.deploy_module",
    "protean.update_module",
    "protean.patch_module",
    "protean.reload_module_resources",
    "protean.rollback_module",
    "protean.uninstall_module",
    "protean.approve_module",
    "protean.reject_module",
];

/// Protean's `ModuleToolSchemas.moduleStatus`, over the fields Protrus's `ModuleStatus` carries.
fn mcp_module_status_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "version": {"type": "string"},
            "trustTier": {"type": "string"},
            "desiredState": {"type": "string"},
            "controllerFqcn": {"type": ["string", "null"]},
            "mode": {"type": "string"},
            "needsSharedBeans": {"type": "boolean"},
            "bridgedInterfaces": {"type": "array", "items": {"type": "string"}},
            "boundGeneration": {"type": ["integer", "null"]},
            "kind": {"type": "string", "description": "NORMAL | LIBRARY"},
            "exports": {"type": ["array"], "items": {"type": "string"}},
            "uses": {"type": ["array"], "items": {"type": "string"}},
            "boundLibraryGenerations": {"type": ["array"], "items": {"type": "integer"}},
            "libraryGeneration": {"type": ["integer", "null"]},
            "runtimeId": {"type": ["string", "null"]},
            "observedState": {"type": "string"},
            "artifactDigest": {"type": "string"},
            "dependencyGenerations": {"type": "array"},
            "stickyReason": {"type": ["string", "null"]}
        },
        "required": ["id", "version", "desiredState"]
    })
}

fn mcp_module_tools() -> Vec<Value> {
    let status = mcp_module_status_schema();
    let id = |description: Option<&str>| {
        let mut schema = json!({"type": "string", "minLength": 1});
        if let Some(description) = description {
            schema["description"] = json!(description);
        }
        schema
    };
    let id_only = json!({
        "type": "object",
        "properties": {"id": id(Some("Module id"))},
        "required": ["id"]
    });
    let approval = |who: &str| {
        json!({
            "type": "object",
            "properties": {
                "id": id(None),
                "approver": {"type": "string", "minLength": 1, "description": who}
            },
            "required": ["id", "approver"]
        })
    };
    let envelope = json!({
        "type": "object",
        "properties": {
            "idempotency_key": {"type": "string"},
            "expected_revision": {"type": ["integer", "null"]},
            "record": {"type": "object"},
            "routes": {"type": "array"},
            "signed_artifact": {"type": ["object", "null"]}
        },
        "required": ["idempotency_key", "record", "routes"]
    });
    let patch = |description: &str| {
        json!({
            "type": "object",
            "properties": {
                "id": id(Some(description)),
                "idempotency_key": {"type": "string"},
                "expected_revision": {"type": ["integer", "null"]},
                "record": {"type": "object"},
                "routes": {"type": "array"},
                "base_digest": {"type": "string", "description": "Digest of the stored artifact the delta applies to"},
                "add_or_replace": {
                    "type": "object",
                    "description": "Artifact path → file bytes to add or replace (optional)",
                    "additionalProperties": {"type": "array", "items": {"type": "integer"}}
                },
                "remove": {"type": "array", "items": {"type": "string"}, "description": "Artifact paths to remove (optional)"},
                "version": {"type": ["string", "null"], "description": "New version (optional; keeps the current version if omitted)"},
                "signed_artifact": {"type": "object", "description": "The complete signed artifact the delta produces"}
            },
            "required": ["id", "idempotency_key", "record", "routes", "base_digest", "signed_artifact"]
        })
    };
    let annotations = |destructive: bool, idempotent: bool| {
        json!({"readOnlyHint": false, "destructiveHint": destructive, "idempotentHint": idempotent, "openWorldHint": false})
    };
    vec![
        json!({
            "name": "protean.list_modules",
            "title": "List Modules",
            "description": "Retrieves the status list of deployed (ACTIVE) modules (id, version, status, isolation mode). Filter with query/mode/trustTier and page with limit/cursor (all optional).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Partial match on id or controllerFqcn (case-insensitive). All if omitted"},
                    "mode": {"type": "string", "description": "Exact match on isolation mode (in-process|worker|container). All if omitted"},
                    "trustTier": {
                        "type": "string",
                        "description": "Trust tier to keep (case-insensitive). An unrecognized value is rejected, not answered with an empty list. All if omitted",
                        "enum": ["TRUSTED", "UNTRUSTED"]
                    },
                    "limit": {"type": "integer", "description": format!("Maximum number to return (default {MCP_LIST_DEFAULT_LIMIT}, max {MCP_LIST_MAX_LIMIT}, 0 = all/unbounded)")},
                    "cursor": {"type": "string", "description": "nextCursor from the previous response (continuation). From the start if omitted"}
                }
            },
            "outputSchema": {
                "type": "object",
                "properties": {
                    "modules": {"type": "array", "items": status},
                    "nextCursor": {"type": "string", "description": "Cursor for the next page (absent on the last page)"}
                },
                "required": ["modules"]
            },
            "annotations": mcp_read_only_annotations()
        }),
        json!({
            "name": "protean.get_module",
            "title": "Get Module",
            "description": "Retrieves the status of a single module by id.",
            "inputSchema": id_only,
            "outputSchema": status,
            "annotations": mcp_read_only_annotations()
        }),
        json!({
            "name": "protean.list_runtimes",
            "title": "List Runtimes",
            "description": "Lists the runtimes that host modules (main JVM / worker JVMs / worker containers) with their scope, state (LIVE|RETIRING), uptime, and hosted module ids — including runtimes hosting nothing, which list_modules cannot reveal. Group modules by runtimeId to see how they were packed.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "mode": {"type": "string", "description": "Exact match on isolation mode (in-process|worker|container). All if omitted"},
                    "scope": {"type": "string", "description": "Exact match on the DB scope a runtime is bound to. All if omitted"}
                },
                "additionalProperties": false
            },
            "outputSchema": {
                "type": "object",
                "properties": {
                    "runtimes": {
                        "type": "array",
                        "description": "One entry per live runtime",
                        "items": {
                            "type": "object",
                            "properties": {
                                "runtimeId": {"type": "string", "description": "Opaque host id, joins to a module's runtimeId (main | worker:<uuid> | container:<name>)"},
                                "mode": {"type": "string", "description": "in-process | worker | container"},
                                "scope": {"type": ["string", "null"], "description": "DB scope this runtime is bound to; null when auto-provision is off"},
                                "state": {"type": "string", "description": "LIVE | RETIRING"},
                                "sinceEpochMs": {"type": "integer", "description": "Start time (epoch ms) for uptime"},
                                "moduleIds": {"type": "array", "description": "Modules hosted here; empty when warm/retiring", "items": {"type": "string"}}
                            },
                            "required": ["runtimeId", "mode", "state", "sinceEpochMs", "moduleIds"]
                        }
                    }
                },
                "required": ["runtimes"]
            },
            "annotations": mcp_read_only_annotations()
        }),
        json!({
            "name": "protean.module_versions",
            "title": "Module Versions",
            "description": "Retrieves a module's version history, newest first (for identifying rollback targets). Each entry's version is the revision rollback_module takes.",
            "inputSchema": id_only,
            "outputSchema": {"type": "object", "properties": {"versions": {"type": "array", "items": status}}, "required": ["versions"]},
            "annotations": mcp_read_only_annotations()
        }),
        json!({
            "name": "protean.deploy_module",
            "title": "Deploy Module",
            "description": "Deploys a signed artifact using the same request accepted by POST /platform/modules. Must pass the gates to become ACTIVE.",
            "inputSchema": envelope,
            "outputSchema": status,
            "annotations": annotations(false, false)
        }),
        json!({
            "name": "protean.update_module",
            "title": "Update Module",
            "description": "Updates an existing module to a new signed artifact (input is identical to deploy_module, as PUT /platform/modules/{id}).",
            "inputSchema": envelope,
            "outputSchema": status,
            "annotations": annotations(false, false)
        }),
        json!({
            "name": "protean.patch_module",
            "title": "Patch Module",
            "description": "Updates an existing module via a delta — add_or_replace and remove over the stored base artifact, plus the complete signed artifact that delta produces (as PATCH /platform/modules/{id}). The host verifies the relation; it does not sign.",
            "inputSchema": patch("id of the module to patch"),
            "outputSchema": status,
            "annotations": annotations(false, false)
        }),
        json!({
            "name": "protean.reload_module_resources",
            "title": "Reload Module Resources",
            "description": "Replaces module resources (paths under resources/) via a signed delta, as POST /platform/modules/{id}/reload-resources. The module is activated as a new revision, not reloaded in place.",
            "inputSchema": patch("Module id whose resources are replaced"),
            "outputSchema": status,
            "annotations": annotations(false, false)
        }),
        json!({
            "name": "protean.rollback_module",
            "title": "Rollback Module",
            "description": "Rolls a module back to a specific version from history (use module_versions to identify the target).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": id(None),
                    "version": {"type": "string", "minLength": 1, "description": "Target version to revert to"}
                },
                "required": ["id", "version"]
            },
            "outputSchema": status,
            "annotations": annotations(false, false)
        }),
        json!({
            "name": "protean.uninstall_module",
            "title": "Uninstall Module",
            "description": "Uninstalls a module (removes its endpoints and context).",
            "inputSchema": {"type": "object", "properties": {"id": id(None)}, "required": ["id"]},
            "annotations": annotations(true, true)
        }),
        json!({
            "name": "protean.approve_module",
            "title": "Approve Module",
            "description": "Approves a module awaiting approval (PENDING_APPROVAL), promoting it to ACTIVE via the final validation gate and deploy.",
            "inputSchema": approval("Approver identity (audit log)"),
            "outputSchema": status,
            "annotations": annotations(false, true)
        }),
        json!({
            "name": "protean.reject_module",
            "title": "Reject Module",
            "description": "Rejects and removes a module awaiting approval (PENDING_APPROVAL).",
            "inputSchema": approval("Identity of the rejector (audit log)"),
            "annotations": annotations(true, true)
        }),
    ]
}

/// Java's `ToolArgs.require`: absent, null, and blank are one case. Scalars read as their text,
/// as Jackson's `asText` does.
fn mcp_required(arguments: Option<&Value>, tool: &str, field: &str) -> Result<String, String> {
    let text = arguments.and_then(|arguments| arguments.get(field)).and_then(jackson_text);
    text.filter(|text| !text.trim().is_empty())
        .ok_or_else(|| format!("{tool}: {field} is required"))
}

/// Java's `ToolArgs.optional`: absent, null, and blank all leave the filter unset.
fn mcp_optional(arguments: Option<&Value>, field: &str) -> Option<String> {
    mcp_required(arguments, "", field).ok()
}

fn mcp_module_not_found(id: &str) -> Value {
    mcp_tool_problem(
        "MODULE_NOT_FOUND",
        &format!("module not found: {id}"),
        json!({"moduleId": id}),
    )
}

/// The existing module named by `id`, or the tool result Java returns when it is absent.
fn mcp_existing_module(
    source: &dyn ControlPlaneSource,
    id: &str,
) -> Result<(ModuleId, ModuleRecord), Value> {
    let module_id = ModuleId::parse(id).map_err(|_| mcp_module_not_found(id))?;
    match source.module(&module_id) {
        Ok(Some(record)) => Ok((module_id, record)),
        Ok(None) => Err(mcp_module_not_found(id)),
        Err(error) => Err(mcp_tool_error(&error)),
    }
}

/// A patch envelope that does not stand for its candidate. Java reports a failed overlay as a
/// tool error without a code, so only an absent module keeps its stable code.
fn mcp_patch_failure(tool: &str, id: &str, failure: PatchFailure) -> Value {
    match failure {
        PatchFailure::ModuleNotFound => mcp_module_not_found(id),
        PatchFailure::NotResources => {
            mcp_tool_error(&format!("{tool}: only paths under resources/ can be reloaded"))
        }
        PatchFailure::IdMismatch => mcp_tool_error(&format!(
            "{tool}: id must match the record and signed artifact manifest"
        )),
        PatchFailure::BaseNotFound(digest) => {
            mcp_tool_error(&format!("{tool}: base artifact not found: {digest}"))
        }
        PatchFailure::CandidateMismatch => mcp_tool_error(&format!(
            "{tool}: signed artifact does not equal the requested patch result"
        )),
        PatchFailure::InvalidPatch(error)
        | PatchFailure::InvalidRoute(error)
        | PatchFailure::Unavailable(error) => mcp_tool_error(&format!("{tool}: {error}")),
    }
}

const MCP_TRACE_TOOLS: [&str; 2] = ["protean.query_traces", "protean.module_metrics"];
const MCP_TRACE_DEFAULT_LIMIT: i32 = 50;
const MCP_TRACE_MAX_LIMIT: i32 = 500;

/// Protean's `QueryTracesTool` and `ModuleMetricsTool`, listed only where the trace surface is
/// mounted (Java always has a `TraceStore`; a Rust router without one has nothing to read).
fn mcp_trace_tools() -> [Value; 2] {
    let nullable = |description: &str| json!({"type": ["string", "null"], "description": description});
    let trace = json!({
        "type": "object",
        "properties": {
            "seq": {"type": "integer"},
            "epochMillis": {"type": "integer"},
            "method": {"type": "string"},
            "uri": {"type": "string"},
            "pattern": nullable("matched handler pattern (null if unmatched)"),
            "moduleId": nullable("module that registered the pattern (null if platform/static)"),
            "status": {"type": "integer"},
            "latencyMs": {"type": "integer"},
            "error": nullable("thrown exception FQCN (null if none)"),
            "traceId": nullable("correlation id shared with logs (null if unavailable)")
        },
        "required": ["seq", "epochMillis", "method", "uri", "status", "latencyMs"]
    });
    let metric = json!({
        "type": "object",
        "properties": {
            "moduleId": {"type": "string"},
            "count": {"type": "integer"},
            "errorCount": {"type": "integer"},
            "errorRate": {"type": "number"},
            "p50LatencyMs": {"type": "integer"},
            "p95LatencyMs": {"type": "integer"},
            "p99LatencyMs": {"type": "integer"},
            "maxLatencyMs": {"type": "integer"},
            "lastSeenEpochMillis": {"type": "integer"}
        },
        "required": ["moduleId", "count", "errorCount", "errorRate", "p50LatencyMs",
            "p95LatencyMs", "p99LatencyMs", "maxLatencyMs", "lastSeenEpochMillis"]
    });
    [
        json!({
            "name": "protean.query_traces",
            "title": "Query Traces",
            "description": "Queries recent request traces (newest-first) for incident triage. Optional filters: moduleId, errorsOnly, status, minLatencyMs, since (epoch ms), beforeSeq (page into the past), and limit. All filters combine with AND. The result carries enabled (protean.trace.enabled) so an empty traces[] is distinguishable from capture being off.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "moduleId": {"type": "string", "description": "Only traces attributed to this module. All if omitted"},
                    "errorsOnly": {"type": "boolean", "description": "Only failed requests (thrown exception or status >= 500). Default false"},
                    "status": {"type": "integer", "description": "Only traces with this exact HTTP status code"},
                    "minLatencyMs": {"type": "integer", "description": "Only traces at least this many ms (slow-request hunting)"},
                    "since": {"type": "integer", "description": "Only traces recorded at/after this epoch-millis lower bound"},
                    "beforeSeq": {"type": "integer", "description": "Only traces older than this seq (cursor for paging into the past)"},
                    "limit": {"type": "integer", "description": format!("Maximum number to return (default {MCP_TRACE_DEFAULT_LIMIT}, max {MCP_TRACE_MAX_LIMIT})")}
                }
            },
            "outputSchema": {
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "description": "false when protean.trace.enabled is off — an empty traces[] then means \"capture is off\", not \"nothing matched\""},
                    "traces": {"type": "array", "items": trace}
                },
                "required": ["enabled", "traces"]
            },
            "annotations": mcp_read_only_annotations()
        }),
        json!({
            "name": "protean.module_metrics",
            "title": "Module Metrics",
            "description": "Returns per-module aggregated request metrics (count, error count/rate, latency p50/p95/p99, max, last-seen). With moduleId, one module; without it, all tracked modules. Requires protean.trace.metrics.enabled.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "moduleId": {"type": "string", "description": "Metrics for this module only. All tracked modules if omitted"}
                }
            },
            "outputSchema": {
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "description": "Whether protean.trace.metrics.enabled is on (metrics is empty when false)"},
                    "metrics": {"type": "array", "items": metric}
                },
                "required": ["enabled", "metrics"]
            },
            "annotations": mcp_read_only_annotations()
        }),
    ]
}

/// Jackson's `asLong` for a field Java reads only when `isNumber()`: an integer converts as Java's
/// `(long)` cast does (wrapping past 64 bits), a fraction truncates toward zero, anything else is
/// unset.
fn jackson_long(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().map(|value| value as i64))
        .or_else(|| value.as_f64().map(|value| value as i64))
}

/// Jackson's `asInt` for a number: an integer wraps as Java's `(int)` cast does, while a fraction
/// saturates, as `(int)` on a double does.
fn jackson_int(value: &Value) -> Option<i32> {
    match value {
        Value::Number(number) if number.is_f64() => number.as_f64().map(|value| value as i32),
        _ => jackson_long(value).map(|value| value as i32),
    }
}

/// Runs a trace tool once it is authorized. Neither has a required argument, so every outcome is
/// a tool result.
fn mcp_trace_call(hub: &ConsoleStreamHub, name: &str, arguments: Option<&Value>) -> Value {
    let argument = |field: &str| arguments.and_then(|arguments| arguments.get(field));
    let long = |field: &str| argument(field).and_then(jackson_long);
    let int = |field: &str| argument(field).and_then(jackson_int);
    let module_id = mcp_optional(arguments, "moduleId");
    if name == "protean.module_metrics" {
        let metrics = hub.metrics();
        // Java's `TraceMetrics.enabled()` is the effective switch: metrics need trace capture.
        if !(hub.traces().enabled() && metrics.enabled()) {
            return mcp_tool_ok(
                "metrics disabled (set protean.trace.metrics.enabled=true)".into(),
                json!({"enabled": false, "metrics": []}),
            );
        }
        let snapshots = match module_id {
            Some(module_id) => metrics.snapshot(Some(&module_id)).into_iter().collect(),
            None => metrics.snapshots(),
        };
        return mcp_tool_ok(
            format!("{} module metric(s)", snapshots.len()),
            json!({"enabled": true, "metrics": snapshots}),
        );
    }
    let limit = match int("limit") {
        Some(limit) if limit > 0 => limit.min(MCP_TRACE_MAX_LIMIT),
        _ => MCP_TRACE_DEFAULT_LIMIT,
    };
    // Jackson's `asBoolean(false)`: true, a non-zero integer, or the text "true" once trimmed. A
    // fractional number is false.
    let errors_only = match argument("errorsOnly") {
        Some(Value::Bool(flag)) => *flag,
        Some(Value::Number(number)) if !number.is_f64() => long("errorsOnly") != Some(0),
        Some(Value::String(text)) => text.trim() == "true",
        _ => false,
    };
    // A negative bound excludes nothing, as it does over Java's signed longs; a negative cursor
    // and a status no response can carry exclude everything.
    let lower_bound = |field: &str| long(field).map(|value| value.max(0) as u64);
    let status = int("status").map(u16::try_from);
    let traces = hub.traces();
    let matched = if matches!(status, Some(Err(_))) {
        Vec::new()
    } else {
        traces.recent(TraceQuery {
            limit: limit as usize,
            module_id,
            errors_only,
            status: status.and_then(Result::ok),
            min_latency_ms: lower_bound("minLatencyMs"),
            since: lower_bound("since"),
            before_seq: lower_bound("beforeSeq"),
        })
    };
    let enabled = traces.enabled();
    let summary = if enabled {
        format!("{} trace(s)", matched.len())
    } else {
        "trace capture disabled (set protean.trace.enabled=true)".to_owned()
    };
    mcp_tool_ok(summary, json!({"enabled": enabled, "traces": matched}))
}

/// Each built-in tool's `McpTool.action()`: the Rust action the host authorizes and the Java
/// action name a denial reports.
fn mcp_tool_action(name: &str) -> Option<ControlAction> {
    Some(match name {
        "protean.list_modules"
        | "protean.get_module"
        | "protean.list_runtimes"
        | "protean.module_versions"
        | "protean.query_traces"
        | "protean.module_metrics"
        | "config.list"
        | "config.get"
        | "protean.scope_list"
        | "protean.scope_get"
        | "protean.list_shared_libs"
        | "protean.get_shared_lib" => ControlAction::Read,
        "protean.deploy_module" => ControlAction::Deploy,
        "protean.update_module" | "protean.patch_module" | "protean.reload_module_resources" => {
            ControlAction::Update
        }
        "protean.rollback_module" => ControlAction::Rollback,
        "protean.uninstall_module" => ControlAction::Uninstall,
        "protean.approve_module" => ControlAction::Approve,
        "protean.reject_module" => ControlAction::Reject,
        "config.set" => ControlAction::Configure,
        name if debug::MCP_DEBUG_TOOLS.contains(&name) => ControlAction::Debug,
        "protean.scope_create" | "protean.scope_open" | "protean.scope_close" => {
            ControlAction::ManageScope
        }
        "protean.scope_detach" => ControlAction::DetachScope,
        "protean.scope_destroy" => ControlAction::DestroyScope,
        "protean.deploy_shared_lib" => ControlAction::DeploySharedLib,
        "protean.remove_shared_lib" => ControlAction::RemoveSharedLib,
        _ => return None,
    })
}

/// Java's dispatcher choke point: every tool, reads included, is authorized before it reads its
/// arguments. The target module is the `id` argument read as Jackson's `asText`, as
/// `McpTool.targetModuleId` does, so it may name no module or one that does not exist. Scope
/// tools have no target module.
fn mcp_authorize(
    authorizer: &dyn ControlAuthorizer,
    principal: Option<&AuthenticatedPrincipal>,
    name: &str,
    arguments: Option<&Value>,
) -> Option<Value> {
    let action = mcp_tool_action(name)?;
    let java_action = action.java_name();
    // `ScopeTools.targetModuleId` is null: scope tools name a scope, not a module.
    let module_id = if scope::MCP_SCOPE_TOOLS.contains(&name) {
        None
    } else {
        arguments.and_then(|arguments| arguments.get("id")).and_then(jackson_text)
    };
    let reason = authorizer.authorize(principal, action, module_id.as_deref()).err()?;
    let reason = if reason.is_empty() { "authorizer denied" } else { &reason };
    Some(mcp_tool_problem(
        "PERMISSION_DENIED",
        reason,
        json!({"action": java_action, "tool": name}),
    ))
}

/// Java's `ListRuntimesTool`: runtimes filtered by exact `mode`/`scope`, sorted by mode then
/// runtime id, wrapped under `runtimes` because structured content must be an object.
fn mcp_list_runtimes(source: &dyn ControlPlaneSource, arguments: Option<&Value>) -> Result<Value, Value> {
    let mode = mcp_optional(arguments, "mode");
    let scope = mcp_optional(arguments, "scope");
    let mut matched: Vec<_> = source
        .runtimes()
        .map_err(|error| mcp_tool_error(&error))?
        .into_iter()
        .filter(|runtime| mode.as_ref().is_none_or(|mode| *mode == runtime.mode))
        .filter(|runtime| scope.is_none() || scope == runtime.scope)
        .collect();
    matched.sort_by(|a, b| a.mode.cmp(&b.mode).then_with(|| a.runtime_id.cmp(&b.runtime_id)));
    let hosting_nothing = matched.iter().filter(|runtime| runtime.module_ids.is_empty()).count();
    let summary = if hosting_nothing == 0 {
        format!("{} runtime(s)", matched.len())
    } else {
        format!("{} runtime(s), {hosting_nothing} hosting no modules", matched.len())
    };
    Ok(mcp_tool_ok(summary, json!({"runtimes": matched})))
}

/// Runs one module tool. `Err` is the `INVALID_ARGUMENT` detail Java raises as a protocol error;
/// every other outcome, failures included, is a tool result.
fn mcp_module_call(
    source: &dyn ControlPlaneSource,
    authorizer: &dyn ControlAuthorizer,
    principal: Option<&AuthenticatedPrincipal>,
    name: &str,
    arguments: Option<&Value>,
    progress: &dyn protrus_gate::DeployProgress,
) -> Result<Value, String> {
    let tool = name.trim_start_matches("protean.");
    if let Some(denied) = mcp_authorize(authorizer, principal, name, arguments) {
        return Ok(denied);
    }
    let required = |field| mcp_required(arguments, tool, field);
    let status = |record| module_status(source, record);
    let module_result = |result: Result<ControlCommandResult, ControlError>| match result {
        Ok(ControlCommandResult::Module(record)) => Ok(status(record)),
        Ok(_) => Err(mcp_tool_error("unexpected control command result")),
        Err(error) => Err(mcp_control_error(&error)),
    };
    let result: Result<Value, Value> = match name {
        "protean.list_modules" => mcp_list_modules(source)
            .map_err(|error| mcp_tool_error(&error))
            .and_then(|modules| mcp_list_modules_page(modules, arguments)),
        "protean.get_module" => {
            let id = required("id")?;
            mcp_existing_module(source, &id)
                .map(|(_, record)| mcp_tool_ok(format!("Module {id}"), json!(status(record))))
        }
        "protean.list_runtimes" => mcp_list_runtimes(source, arguments),
        "protean.module_versions" => {
            let id = required("id")?;
            mcp_existing_module(source, &id)
                .and_then(|(module_id, _)| {
                    source
                        .history(&module_id)
                        .map_err(|error| mcp_tool_error(&error))
                })
                .map(|records| {
                    let versions: Vec<_> = records.into_iter().map(status).collect();
                    mcp_tool_ok(
                        format!("{} version(s)", versions.len()),
                        json!({"versions": versions}),
                    )
                })
        }
        "protean.deploy_module" | "protean.update_module" => {
            let input = serde_json::from_value::<DeployInput>(
                arguments.cloned().unwrap_or_else(|| json!({})),
            )
            .map_err(|error| format!("{tool}: {error}"))?;
            let request = protrus_gate::DeployRequest::try_from(input)
                .map_err(|error| format!("{tool}: {error}"))?;
            let id = request.record.module_id.to_string();
            let update = name == "protean.update_module";
            let existing = if update {
                mcp_existing_module(source, &id).map(|_| ())
            } else {
                Ok(())
            };
            existing
                .and_then(|()| {
                    module_result(execute_control_command_with_progress(
                        source,
                        if update { ControlCommand::Update(request) } else { ControlCommand::Deploy(request) },
                        progress,
                    ))
                })
                .map(|saved| {
                    let text = if update {
                        format!("Module {} updated (v{})", saved.id, saved.version)
                    } else if saved.desired_state == "PENDING_APPROVAL" {
                        format!(
                            "Module {} passed automatic gates → awaiting approval (PENDING_APPROVAL). Approve via protean.approve_module.",
                            saved.id
                        )
                    } else {
                        format!("Module {} deployed (ACTIVE)", saved.id)
                    };
                    mcp_tool_ok(text, json!(saved))
                })
        }
        "protean.patch_module" | "protean.reload_module_resources" => {
            let id = required("id")?;
            match mcp_existing_module(source, &id) {
                Err(absent) => Err(absent),
                Ok((module_id, _)) => {
                    let input = serde_json::from_value::<ArtifactPatchInput>(
                        arguments.cloned().unwrap_or_else(|| json!({})),
                    )
                    .map_err(|error| format!("{tool}: {error}"))?;
                    let reload = name == "protean.reload_module_resources";
                    match prepare_patch(source, &module_id, input, reload) {
                        Err(PatchFailure::InvalidRoute(error)) => {
                            return Err(format!("{tool}: {error}"));
                        }
                        Err(failure) => Err(mcp_patch_failure(tool, &id, failure)),
                        Ok(request) => {
                            module_result(execute_control_command_with_progress(
                                source,
                                ControlCommand::Update(request),
                                progress,
                            ))
                                .map(|saved| {
                                    let text = if reload {
                                        format!("Resources reloaded for module {}", saved.id)
                                    } else {
                                        format!("Module {} patched (v{})", saved.id, saved.version)
                                    };
                                    mcp_tool_ok(text, json!(saved))
                                })
                        }
                    }
                }
            }
        }
        "protean.rollback_module" => {
            let id = required("id")?;
            let version = required("version")?;
            match (ModuleId::parse(&id), version.trim().parse::<u64>()) {
                (Err(_), _) => Err(mcp_module_not_found(&id)),
                (_, Err(_)) => Err(mcp_tool_problem(
                    "INVALID_ARGUMENT",
                    &format!("rollback_module: version must be a revision number: {version}"),
                    json!({}),
                )),
                (Ok(module_id), Ok(revision)) => module_result(execute_control_command(
                    source,
                    ControlCommand::Rollback {
                        id: module_id,
                        revision: protrus_core::Revision(revision),
                    },
                ))
                .map(|saved| {
                    mcp_tool_ok(
                        format!("Module {id} rolled back → v{}", saved.version),
                        json!(saved),
                    )
                }),
            }
        }
        "protean.uninstall_module" => {
            let id = required("id")?;
            mcp_existing_module(source, &id).and_then(|(module_id, _)| {
                execute_control_command(source, ControlCommand::Uninstall(module_id))
                    .map(|_| mcp_tool_text(format!("Module {id} uninstalled")))
                    .map_err(|error| mcp_control_error(&error))
            })
        }
        "protean.approve_module" => {
            let id = required("id")?;
            let approver = required("approver")?;
            ModuleId::parse(&id)
                .map_err(|_| mcp_module_not_found(&id))
                .and_then(|module_id| {
                    module_result(execute_control_command(
                        source,
                        ControlCommand::Approve { id: module_id, approver },
                    ))
                })
                .map(|saved| mcp_tool_ok(format!("Module {id} approved (ACTIVE)"), json!(saved)))
        }
        "protean.reject_module" => {
            let id = required("id")?;
            let approver = required("approver")?;
            ModuleId::parse(&id)
                .map_err(|_| mcp_module_not_found(&id))
                .and_then(|module_id| {
                    execute_control_command(
                        source,
                        ControlCommand::Reject { id: module_id, approver },
                    )
                    .map(|_| mcp_tool_text(format!("Module {id} rejected and removed")))
                    .map_err(|error| mcp_control_error(&error))
                })
        }
        _ => Err(mcp_tool_error(&format!("unknown tool: {name}"))),
    };
    Ok(result.unwrap_or_else(|failure| failure))
}

const MCP_LIST_DEFAULT_LIMIT: i32 = 50;
const MCP_LIST_MAX_LIMIT: i32 = 200;

/// Java's `ListModulesTool`: active modules filtered by `query`/`mode`/`trustTier`, sorted by id,
/// and paged by an opaque offset cursor. Every argument is optional, so every outcome is a tool
/// result.
fn mcp_list_modules_page(
    modules: Vec<ModuleStatus>,
    arguments: Option<&Value>,
) -> Result<Value, Value> {
    use base64::Engine as _;
    let cursor_engine = base64::engine::GeneralPurpose::new(
        &base64::alphabet::URL_SAFE,
        base64::engine::GeneralPurposeConfig::new()
            .with_encode_padding(false)
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent),
    );
    let query = mcp_optional(arguments, "query").map(|query| query.to_lowercase());
    let mode = mcp_optional(arguments, "mode");
    let trust = match mcp_optional(arguments, "trustTier") {
        None => None,
        Some(text) => match text.trim().to_uppercase().as_str() {
            tier @ ("TRUSTED" | "UNTRUSTED") => Some(tier.to_owned()),
            _ => {
                return Err(mcp_tool_problem(
                    "INVALID_ARGUMENT",
                    &format!("trustTier must be one of TRUSTED, UNTRUSTED (got: {text})"),
                    json!({}),
                ));
            }
        },
    };
    // 0 is unbounded, a negative or non-numeric limit is the default.
    let limit = match arguments.and_then(|arguments| arguments.get("limit")).and_then(jackson_int) {
        Some(0) => usize::MAX,
        Some(limit) if limit > 0 => limit.min(MCP_LIST_MAX_LIMIT) as usize,
        _ => MCP_LIST_DEFAULT_LIMIT as usize,
    };
    // A corrupt or missing cursor starts from the beginning.
    let offset = mcp_optional(arguments, "cursor")
        .and_then(|cursor| cursor_engine.decode(cursor).ok())
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|text| text.parse::<i32>().ok())
        .map_or(0, |offset| offset.max(0) as usize);

    let mut matched: Vec<ModuleStatus> = modules
        .into_iter()
        .filter(|status| {
            query.as_ref().is_none_or(|query| {
                status.id.to_lowercase().contains(query)
                    || status
                        .controller_fqcn
                        .as_ref()
                        .is_some_and(|fqcn| fqcn.to_lowercase().contains(query))
            }) && mode.as_ref().is_none_or(|mode| *mode == status.mode)
                && trust.as_ref().is_none_or(|trust| trust == status.trust_tier)
        })
        .collect();
    matched.sort_by(|left, right| left.id.cmp(&right.id));
    let total = matched.len();
    let from = offset.min(total);
    let to = if limit >= total { total } else { from.saturating_add(limit).min(total) };
    let page: Vec<_> = matched.drain(from..to).collect();
    let count = page.len();
    let mut structured = json!({"modules": page});
    let summary = if to < total {
        structured["nextCursor"] = json!(cursor_engine.encode(to.to_string()));
        format!("{count} module(s) (of {total}, more available)")
    } else {
        format!("{count} module(s)")
    };
    Ok(mcp_tool_ok(summary, structured))
}

fn mcp_list_modules(source: &dyn ControlPlaneSource) -> Result<Vec<ModuleStatus>, String> {
    source
        .active_modules()
        .map(|records| records.into_iter().map(|record| module_status(source, record)).collect())
}

/// Java's `McpResources.read`. `protean://traces` is the trace surface's newest 50 traces, as
/// Java's `traceStore.recent(50, null)`; it exists only where that surface is mounted.
const MCP_TRACE_RESOURCE_LIMIT: usize = 50;

fn mcp_read_resource(
    source: &dyn ControlPlaneSource,
    traces: Option<&ConsoleStreamHub>,
    params: Option<&Value>,
) -> Result<Value, (&'static str, String)> {
    let invalid = |detail: String| ("INVALID_ARGUMENT", detail);
    // A failing store is Java's uncaught RuntimeException: an INTERNAL_ERROR protocol error.
    let internal = |detail: String| ("INTERNAL_ERROR", detail);
    let uri = params
        .and_then(|params| params.get("uri"))
        .and_then(jackson_text)
        .ok_or_else(|| invalid("resources/read: uri required".to_owned()))?;
    let unknown = || invalid(format!("unknown resource uri: {uri}"));
    let to_value = |payload: Result<Value, serde_json::Error>| payload.map_err(|error| internal(error.to_string()));
    let payload = if uri == "protean://modules" {
        to_value(serde_json::to_value(mcp_list_modules(source).map_err(internal)?))?
    } else if let (true, Some(hub)) = (uri == "protean://traces", traces) {
        to_value(serde_json::to_value(hub.traces().recent(TraceQuery {
            limit: MCP_TRACE_RESOURCE_LIMIT,
            ..TraceQuery::default()
        })))?
    } else if let Some((id, kind)) = uri
        .strip_prefix("protean://modules/")
        .and_then(|rest| rest.split_once('/'))
        .filter(|(id, _)| !id.is_empty())
    {
        // Java splits at the first slash: `{id}/{kind}`, with `kind` matched exactly.
        let module_id = ModuleId::parse(id).ok();
        match kind {
            // Java answers an id it never stored with an empty history.
            "versions" => match module_id {
                Some(module_id) => to_value(serde_json::to_value(source.history(&module_id).map_err(internal)?))?,
                None => json!([]),
            },
            "routes" => {
                let not_found = || invalid(format!("module not found: {id}"));
                let module_id = module_id.ok_or_else(not_found)?;
                if source.module(&module_id).map_err(internal)?.is_none() {
                    return Err(not_found());
                }
                to_value(serde_json::to_value(source.routes(&module_id).map_err(internal)?))?
            }
            _ => return Err(unknown()),
        }
    } else {
        return Err(unknown());
    };
    Ok(json!({"contents": [{
        "uri": uri,
        "mimeType": "application/json",
        "text": serde_json::to_string(&payload).map_err(|error| internal(error.to_string()))?
    }]}))
}

fn mcp_create_module_prompt(params: Option<&Value>) -> Result<Value, String> {
    let name = params.and_then(|params| params.get("name")).and_then(jackson_text);
    if name.as_deref() != Some("create-module") {
        return Err(format!("unknown prompt: {}", name.as_deref().unwrap_or("null")));
    }
    let purpose = params
        .and_then(|params| params.pointer("/arguments/purpose"))
        .and_then(jackson_text)
        .unwrap_or_else(|| "(purpose unspecified)".to_owned());
    Ok(json!({
        "description": "Guidance for authoring a signed Protrus module artifact",
        "messages": [{
            "role": "user",
            "content": {
                "type": "text",
                "text": format!(
                    "Write a Protrus module for the following purpose: {purpose}\n\nPrepare a complete signed artifact deployment envelope. Include the module id, routes, manifest capabilities, component payload, and tests. The host does not compile or sign source for you."
                )
            }
        }]
    }))
}


#[derive(Clone)]
struct ComponentDispatchState {
    routes: Arc<protrus_router::RouteRegistry>,
    invocations: Arc<ComponentInvocationRegistry>,
    async_invocations: Option<Arc<AsyncComponentInvocationRegistry>>,
    worker_proxy: Option<Arc<WorkerHttpProxy>>,
}

/// Promotion gate 3's way to a candidate (design 04 §3.1): the data plane's own dispatch, aimed at
/// the candidate's `(module, revision)` rather than at whatever the route registry serves, so a
/// revision is checked while it is reachable but not yet routed.
pub struct DispatchCandidateProbe {
    state: ComponentDispatchState,
    runtime: Option<tokio::runtime::Handle>,
}

/// The largest candidate response body gate 3 reads.
const CANDIDATE_PROBE_BODY_LIMIT: usize = 16 * 1024 * 1024;

impl DispatchCandidateProbe {
    /// Probes async components through the host's invocation registry.
    pub fn for_async_components(invocations: Arc<AsyncComponentInvocationRegistry>) -> Self {
        Self::new(ComponentDispatchState {
            routes: Arc::default(),
            invocations: Arc::default(),
            async_invocations: Some(invocations),
            worker_proxy: None,
        })
    }

    /// Probes worker and OCI targets through the host's worker proxy.
    pub fn for_workers(worker_proxy: Arc<WorkerHttpProxy>) -> Self {
        Self::new(ComponentDispatchState {
            routes: Arc::default(),
            invocations: Arc::default(),
            async_invocations: None,
            worker_proxy: Some(worker_proxy),
        })
    }

    /// Probes a host that mixes isolation modes: an in-process candidate through the async
    /// invocation registry, any other through the worker proxy.
    pub fn for_mixed(
        invocations: Arc<AsyncComponentInvocationRegistry>,
        worker_proxy: Arc<WorkerHttpProxy>,
    ) -> Self {
        Self::new(ComponentDispatchState {
            routes: Arc::default(),
            invocations: Arc::default(),
            async_invocations: Some(invocations),
            worker_proxy: Some(worker_proxy),
        })
    }

    fn new(state: ComponentDispatchState) -> Self {
        Self {
            state,
            runtime: tokio::runtime::Handle::try_current().ok(),
        }
    }
}

impl protrus_gate::CandidateProbe for DispatchCandidateProbe {
    fn send(
        &self,
        record: &ModuleRecord,
        method: &str,
        path: &str,
    ) -> Result<protrus_gate::ProbeResponse, String> {
        let request = axum::http::Request::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .map_err(|error| error.to_string())?;
        let (parts, body) = request.into_parts();
        let target = protrus_router::RouteTarget {
            module_id: record.module_id.clone(),
            revision: record.revision.clone(),
        };
        let state = self.state.clone();
        let exchange = async move {
            let response = dispatch_to_target(state, parts, body, target).await;
            let status = response.status().as_u16();
            let body = to_bytes(response.into_body(), CANDIDATE_PROBE_BODY_LIMIT)
                .await
                .map_err(|error| error.to_string())?;
            Ok(protrus_gate::ProbeResponse {
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            })
        };
        // The deploy runs synchronously, possibly on a runtime worker, so the exchange runs on its
        // own thread: on the host's runtime when it is multi-threaded (its drivers keep running),
        // otherwise on a private runtime.
        let runtime = self.runtime.clone();
        std::thread::scope(|scope| {
            scope
                .spawn(move || match runtime {
                    Some(handle)
                        if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread =>
                    {
                        handle.block_on(exchange)
                    }
                    _ => tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|error| error.to_string())?
                        .block_on(exchange),
                })
                .join()
                .map_err(|_| "candidate probe panicked".to_owned())?
        })
    }
}

struct CancelAsyncInvocationOnDrop(CancellationToken);

impl Drop for CancelAsyncInvocationOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Exact-path module fallback. The host must give this router the invocation registry attached to
/// its deployment service through `ComponentDataPlaneActivation`.
pub fn component_dispatch_router(
    routes: Arc<protrus_router::RouteRegistry>,
    invocations: Arc<ComponentInvocationRegistry>,
) -> Router {
    Router::new()
        .fallback(any(dispatch_component))
        .with_state(ComponentDispatchState {
            routes,
            invocations,
            async_invocations: None,
            worker_proxy: None,
        })
}

/// Adds explicitly host-selected async component targets to the existing exact-route dispatcher.
/// A target is keyed by the same immutable `(module, revision)` snapshot as sync dispatch; no
/// request input or artifact manifest can select the execution profile.
pub fn component_dispatch_router_with_async(
    routes: Arc<protrus_router::RouteRegistry>,
    invocations: Arc<ComponentInvocationRegistry>,
    async_invocations: Arc<AsyncComponentInvocationRegistry>,
) -> Router {
    Router::new()
        .fallback(any(dispatch_component))
        .with_state(ComponentDispatchState {
            routes,
            invocations,
            async_invocations: Some(async_invocations),
            worker_proxy: None,
        })
}

/// Adds a host-owned worker/container data-plane target registry to the exact-route dispatcher.
/// Worker targets are keyed by the route snapshot's `(module, revision)`; request input cannot
/// select a target or reach the private lifecycle control socket.
pub fn component_dispatch_router_with_worker(
    routes: Arc<protrus_router::RouteRegistry>,
    invocations: Arc<ComponentInvocationRegistry>,
    worker_proxy: Arc<WorkerHttpProxy>,
) -> Router {
    Router::new()
        .fallback(any(dispatch_component))
        .with_state(ComponentDispatchState {
            routes,
            invocations,
            async_invocations: None,
            worker_proxy: Some(worker_proxy),
        })
}

pub fn router_with_component_dispatch(
    source: Arc<dyn ControlPlaneSource>,
    routes: Arc<protrus_router::RouteRegistry>,
    invocations: Arc<ComponentInvocationRegistry>,
) -> Router {
    router_with_component_dispatch_and_mcp(source, routes, invocations, false)
}

/// Composes the existing control plane with the host-owned OCI worker proxy.
/// This adds no control-plane route or alternate namespace: `/platform`
/// remains served by `router`, while only signed route-registry snapshots can
/// reach a worker target through the fallback.
pub fn router_with_worker_dispatch(
    source: Arc<dyn ControlPlaneSource>,
    routes: Arc<protrus_router::RouteRegistry>,
    worker_proxy: Arc<WorkerHttpProxy>,
) -> Router {
    router_with_worker_dispatch_and_authorizer(
        source,
        routes,
        worker_proxy,
        Arc::new(PermissiveControlAuthorizer),
    )
}

pub fn router_with_worker_dispatch_and_authorizer(
    source: Arc<dyn ControlPlaneSource>,
    routes: Arc<protrus_router::RouteRegistry>,
    worker_proxy: Arc<WorkerHttpProxy>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    router_with_worker_dispatch_and_mcp(
        source,
        routes,
        worker_proxy,
        false,
        authorizer,
    )
}

/// `router_with_worker_dispatch` for a host that also runs modules in-process.
pub fn router_with_mixed_dispatch(
    source: Arc<dyn ControlPlaneSource>,
    routes: Arc<protrus_router::RouteRegistry>,
    worker_proxy: Arc<WorkerHttpProxy>,
    async_invocations: Arc<AsyncComponentInvocationRegistry>,
) -> Router {
    router_with_mixed_dispatch_and_mcp(
        source,
        routes,
        worker_proxy,
        async_invocations,
        false,
        Arc::new(PermissiveControlAuthorizer),
    )
}

/// `router_with_worker_dispatch_and_mcp` for a host that also runs modules in-process
/// (Protean's per-module isolation mode): a route whose target the host activated in-process
/// is served by `async_invocations`, every other through `worker_proxy`.
pub fn router_with_mixed_dispatch_and_mcp(
    source: Arc<dyn ControlPlaneSource>,
    routes: Arc<protrus_router::RouteRegistry>,
    worker_proxy: Arc<WorkerHttpProxy>,
    async_invocations: Arc<AsyncComponentInvocationRegistry>,
    mcp: impl Into<McpMount>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    router_with_mcp_and_authorizer(source, mcp, authorizer).merge(
        Router::new()
            .fallback(any(dispatch_component))
            .with_state(ComponentDispatchState {
                routes,
                invocations: Arc::new(ComponentInvocationRegistry::default()),
                async_invocations: Some(async_invocations),
                worker_proxy: Some(worker_proxy),
            }),
    )
}

pub fn router_with_worker_dispatch_and_mcp(
    source: Arc<dyn ControlPlaneSource>,
    routes: Arc<protrus_router::RouteRegistry>,
    worker_proxy: Arc<WorkerHttpProxy>,
    mcp: impl Into<McpMount>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    router_with_mcp_and_authorizer(source, mcp, authorizer).merge(component_dispatch_router_with_worker(
        routes,
        Arc::new(ComponentInvocationRegistry::default()),
        worker_proxy,
    ))
}

/// Composes the component data plane with the explicitly enabled first MCP slice. The default
/// composition above remains MCP-disabled to preserve the fail-safe control-plane surface.
pub fn router_with_component_dispatch_and_mcp(
    source: Arc<dyn ControlPlaneSource>,
    routes: Arc<protrus_router::RouteRegistry>,
    invocations: Arc<ComponentInvocationRegistry>,
    mcp: impl Into<McpMount>,
) -> Router {
    router_with_component_dispatch_and_mcp_and_authorizer(
        source,
        routes,
        invocations,
        mcp,
        Arc::new(PermissiveControlAuthorizer),
    )
}

pub fn router_with_component_dispatch_and_mcp_and_authorizer(
    source: Arc<dyn ControlPlaneSource>,
    routes: Arc<protrus_router::RouteRegistry>,
    invocations: Arc<ComponentInvocationRegistry>,
    mcp: impl Into<McpMount>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    router_with_mcp_and_authorizer(source, mcp, authorizer)
        .merge(component_dispatch_router(routes, invocations))
}

async fn dispatch_component(
    State(state): State<ComponentDispatchState>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let key = match protrus_router::RouteKey::parse(parts.method.as_str(), parts.uri.path()) {
        Ok(key) => key,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let Some(target) = state.routes.resolve(&key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let attribution = ModuleTraceAttribution {
        module_id: target.module_id.to_string(),
        pattern: parts.uri.path().to_owned(),
    };
    let mut response = dispatch_to_target(state, parts, body, target).await;
    response.extensions_mut().insert(attribution);
    response
}

async fn dispatch_to_target(
    state: ComponentDispatchState,
    parts: axum::http::request::Parts,
    body: Body,
    target: protrus_router::RouteTarget,
) -> Response {
    // On a host that mixes modes, a target activated in-process has an async invocation.
    let in_process = state
        .async_invocations
        .as_ref()
        .is_some_and(|registry| registry.resolve(&target.module_id, &target.revision).is_some());
    if let Some(worker_proxy) = state.worker_proxy.as_ref().filter(|_| !in_process) {
        let body = match to_bytes(body, MAX_PROXY_BODY_BYTES).await {
            Ok(body) => body.to_vec(),
            Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        };
        let headers = parts
            .headers
            .iter()
            .fold(BTreeMap::new(), |mut headers, (name, value)| {
                headers
                    .entry(name.to_string())
                    .or_insert_with(Vec::new)
                    .push(value.to_str().unwrap_or("\r\n").to_owned());
                headers
            });
        let request = WorkerHttpRequest {
            method: parts.method.to_string(),
            path: parts.uri.path().to_owned(),
            query: parts.uri.query().map(str::to_owned),
            headers,
            body,
        };
        // The private worker target may be a blocking loopback HTTP/1.1
        // connection. Keep it off Axum's async executor so a slow or failed
        // isolated module cannot stall unrelated control-plane requests.
        let watchdog = worker_proxy.watchdog(&target.module_id);
        let worker_proxy = worker_proxy.clone();
        let module_id = target.module_id.clone();
        let revision = target.revision.clone();
        let forward = tokio::task::spawn_blocking(move || {
            worker_proxy.forward(&module_id, &revision, request)
        });
        // Protean's `ModuleTimeoutFilter` wraps the reverse proxy on the main leg: past the
        // deadline the client gets the timeout answer while the worker finishes on its own.
        let result = match watchdog {
            Some(deadline) => match tokio::time::timeout(deadline, forward).await {
                Ok(result) => result,
                Err(_) => return module_execution_timeout(),
            },
            None => forward.await,
        };
        return match result {
            Ok(Ok(worker)) => worker_http_response(worker.status, worker.headers, worker.body),
            Ok(Err(WorkerHttpError::Unavailable | WorkerHttpError::Target(_))) | Err(_) => {
                StatusCode::BAD_GATEWAY.into_response()
            }
            Ok(Err(WorkerHttpError::BodyTooLarge)) => StatusCode::PAYLOAD_TOO_LARGE.into_response(),
            Ok(Err(WorkerHttpError::InvalidRequest)) => StatusCode::BAD_REQUEST.into_response(),
        };
    }
    let headers = parts
        .headers
        .iter()
        .map(|(name, value)| {
            (
                name.to_string(),
                value.to_str().unwrap_or("\r\n").to_owned(),
            )
        })
        .collect();
    let max_request_body = state
        .async_invocations
        .as_ref()
        .and_then(|registry| registry.resolve(&target.module_id, &target.revision))
        .map(|invocation| invocation.limits.max_request_body)
        .or_else(|| {
            state
                .invocations
                .resolve(&target.module_id, &target.revision)
                .map(|invocation| invocation.limits.max_request_body)
        });
    let Some(max_request_body) = max_request_body else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let body = match to_bytes(body, max_request_body).await {
        Ok(body) => body.to_vec(),
        Err(_) => vec![0; max_request_body.saturating_add(1)],
    };
    let trace_id = parts
        .headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let epoch_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let request = HttpRequest {
        method: parts.method.to_string(),
        path: parts.uri.path().to_owned(),
        headers,
        body,
    };
    let result = if let Some(invocation) = state
        .async_invocations
        .as_ref()
        .and_then(|registry| registry.resolve(&target.module_id, &target.revision))
    {
        let cancellation = CancellationToken::default();
        let cancellation_on_drop = CancelAsyncInvocationOnDrop(cancellation.clone());
        let task = tokio::spawn(async move {
            invocation
                .invoke_with_cancellation(request, epoch_millis, trace_id, cancellation)
                .await
        });
        let result = match task.await {
            Ok(result) => result,
            Err(error) => Err(format!("async component task failed: {error}")),
        };
        drop(cancellation_on_drop);
        result
    } else if let Some(invocation) = state
        .invocations
        .resolve(&target.module_id, &target.revision)
    {
        invocation.invoke(request, epoch_millis, trace_id)
    } else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    // The invocation recorded this request with its runtime phase (design 25 §3).
    let mut response = match result {
        Ok(component) => {
            let status = StatusCode::from_u16(component.status).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut response = (status, Body::from(component.body)).into_response();
            for (name, value) in component.headers {
                if let (Ok(name), Ok(value)) = (
                    HeaderName::from_bytes(name.as_bytes()),
                    HeaderValue::from_str(&value),
                ) {
                    response.headers_mut().append(name, value);
                }
            }
            response
        }
        Err(error) if error == "deadline exceeded" => StatusCode::GATEWAY_TIMEOUT.into_response(),
        Err(error) if error == protrus_runtime_wasm::async_component_host::MODULE_EXECUTION_TIMEOUT => {
            module_execution_timeout()
        }
        Err(error)
            if matches!(
                error.as_str(),
                "invocation cancelled" | "fuel exhausted" | "generation is draining"
            ) =>
        {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        Err(error)
            if matches!(
                error.as_str(),
                "request body exceeds host limit" | "invalid request header"
            ) =>
        {
            StatusCode::BAD_REQUEST.into_response()
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    response.extensions_mut().insert(InvocationTraced);
    response
}

/// Protean `ModuleTimeoutFilter.handleTimeout`.
fn module_execution_timeout() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(axum::http::header::CONTENT_TYPE, "text/plain;charset=UTF-8")],
        protrus_runtime_wasm::async_component_host::MODULE_EXECUTION_TIMEOUT,
    )
        .into_response()
}

/// Response marker: the component invocation already recorded this request's trace.
#[derive(Clone, Copy)]
struct InvocationTraced;

/// The module a data-plane request was routed to, as Java's `RequestTraceFilter` attributes a
/// request through the registrar or the reverse proxy's path map.
#[derive(Clone)]
struct ModuleTraceAttribution {
    module_id: String,
    pattern: String,
}

/// The correlation header: Java's `CorrelationIdFilter.HEADER`.
pub const REQUEST_ID_HEADER: &str = "x-request-id";

tokio::task_local! {
    /// The request's correlation id while its handler runs: Java's MDC `traceId`.
    static TRACE_ID: String;
}

/// The correlation id of the request being handled, if [`with_correlation_id`] wraps it.
pub fn current_trace_id() -> Option<String> {
    TRACE_ID.try_with(String::clone).ok()
}

/// Runs `future` under the current request's correlation id, for work a handler moves to
/// another task.
fn in_current_trace<F: std::future::Future>(
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    let trace_id = current_trace_id();
    async move {
        match trace_id {
            Some(trace_id) => TRACE_ID.scope(trace_id, future).await,
            None => future.await,
        }
    }
}

/// The `/platform` REST controllers Protean mounts only while `protean.admin.enabled` is true
/// (`@ConditionalOnProperty`): modules, config, traces (with the Console stream), scopes and
/// shared libs. `RuntimeAdminController` carries no such condition, so `/platform/runtimes`
/// stays, as do `/platform/mcp` and the protected-resource metadata.
const ADMIN_REST_PREFIXES: [&str; 5] = [
    "/platform/modules",
    "/platform/config",
    "/platform/traces",
    "/platform/scopes",
    "/platform/shared-libs",
];

/// Protean `protean.admin.enabled` (RESTART_CONDITIONAL, default true): when false, the admin
/// REST paths answer 404 as if unmounted. MCP keeps working, since its tools reach the same
/// services the REST surface does.
pub fn with_admin_rest(router: Router, enabled: bool) -> Router {
    if enabled {
        return router;
    }
    router.layer(axum::middleware::from_fn(
        |request: Request, next: axum::middleware::Next| async move {
            let path = request.uri().path();
            let admin = ADMIN_REST_PREFIXES.iter().any(|prefix| {
                path.strip_prefix(prefix)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            });
            if admin {
                return StatusCode::NOT_FOUND.into_response();
            }
            next.run(request).await
        },
    ))
}

/// Java's `CorrelationIdFilter`: a non-blank `X-Request-Id` is carried through trimmed, otherwise a
/// UUID is generated. The id is echoed on the response, put back on the request for the layers
/// and handlers inside (request traces, module dispatch), and added as `traceId` to every
/// RFC 9457 problem the request produces. Wrap the whole HTTP application with it, outermost.
pub fn with_correlation_id(router: Router) -> Router {
    router.layer(axum::middleware::from_fn(
        |mut request: Request, next: axum::middleware::Next| async move {
            let trace_id = request
                .headers()
                .get(REQUEST_ID_HEADER)
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let value = axum::http::HeaderValue::from_str(&trace_id)
                .expect("a trimmed header value or a UUID is a valid header value");
            request.headers_mut().insert(REQUEST_ID_HEADER, value.clone());
            let mut response = TRACE_ID.scope(trace_id, next.run(request)).await;
            response.headers_mut().insert(REQUEST_ID_HEADER, value);
            response
        },
    ))
}

/// Adds the request's correlation id to a problem unless it already names one, as Java's
/// `ProblemDetail.toJson` does.
fn with_trace_id(mut problem: Value) -> Value {
    if let (Some(object), Some(trace_id)) = (problem.as_object_mut(), current_trace_id()) {
        object.entry("traceId").or_insert(Value::String(trace_id));
    }
    problem
}

/// Records every request into `traces` and `metrics` as Java's `RequestTraceFilter` does, except
/// the trace surface itself (`/platform/traces*`) so the Console does not observe its own polling.
/// Recording follows the live `trace.enabled` switch; aggregation follows `trace.metrics.enabled`.
pub fn with_request_traces(
    router: Router,
    traces: Arc<TraceStore>,
    metrics: Arc<TraceMetrics>,
) -> Router {
    router.layer(axum::middleware::from_fn(
        move |request: Request, next: axum::middleware::Next| {
            let (traces, metrics) = (traces.clone(), metrics.clone());
            async move {
                if !traces.enabled() || request.uri().path().starts_with("/platform/traces") {
                    return next.run(request).await;
                }
                let method = request.method().to_string();
                let uri = request.uri().path().to_owned();
                let matched = request
                    .extensions()
                    .get::<axum::extract::MatchedPath>()
                    .map(|path| path.as_str().to_owned());
                let trace_id = request
                    .headers()
                    .get("x-request-id")
                    .and_then(|value| value.to_str().ok())
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned);
                let started = std::time::Instant::now();
                let response = next.run(request).await;
                let latency_ms = started.elapsed().as_millis().try_into().unwrap_or(u64::MAX);
                let epoch_millis = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let status = response.status().as_u16();
                let attribution = response.extensions().get::<ModuleTraceAttribution>();
                let module_id = attribution.map(|module| module.module_id.clone());
                let pattern = attribution.map(|module| module.pattern.clone()).or(matched);
                metrics.observe(module_id.as_deref(), status, latency_ms, None, epoch_millis);
                if response.extensions().get::<InvocationTraced>().is_none() {
                    traces.record(protrus_observe::TraceInput {
                        epoch_millis,
                        method,
                        uri,
                        pattern,
                        module_id,
                        status,
                        latency_ms,
                        error: None,
                        trace_id,
                    });
                }
                response
            }
        },
    ))
}

/// Mounts Protean's `TraceAdminController` surface (`/platform/traces`, `/metrics`, `/stream`)
/// over the hub's store and metrics, and records the application's requests into them. When
/// the router serves MCP, `query_traces` and `module_metrics` read the same store and metrics.
pub fn with_trace_surface(router: Router, hub: Arc<ConsoleStreamHub>) -> Router {
    let (traces, metrics) = (hub.traces().clone(), hub.metrics().clone());
    with_request_traces(
        router
            .merge(trace_router(traces.clone()))
            .merge(trace_metrics_router(metrics.clone()))
            .merge(trace_stream_router(hub.clone()))
            .layer(axum::Extension(hub)),
        traces,
        metrics,
    )
}

fn worker_http_response(
    status: u16,
    headers: BTreeMap<String, Vec<String>>,
    body: Vec<u8>,
) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut response = (status, Body::from(body)).into_response();
    for (name, values) in headers {
        for value in values {
            if let (Ok(name), Ok(value)) = (
                HeaderName::from_bytes(name.as_bytes()),
                HeaderValue::from_str(&value),
            ) {
                response.headers_mut().append(name, value);
            }
        }
    }
    response
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModuleStatus {
    pub id: String,
    pub version: String,
    pub trust_tier: &'static str,
    pub desired_state: &'static str,
    pub controller_fqcn: Option<String>,
    pub mode: String,
    pub needs_shared_beans: bool,
    pub bridged_interfaces: Vec<String>,
    /// Protean's shared-lib parent-tier generation; here the shared-lib store generation.
    pub bound_generation: Option<u64>,
    /// Protean `ModuleKind`: `LIBRARY` for a module that publishes a library generation, else
    /// `NORMAL` (design 01 §6).
    pub kind: &'static str,
    pub exports: Vec<String>,
    pub uses: Vec<String>,
    pub bound_library_generations: Vec<u64>,
    pub library_generation: Option<u64>,
    pub scope: Option<String>,
    pub runtime_id: Option<String>,
    pub observed_state: protrus_core::ObservedState,
    pub artifact_digest: String,
    pub dependency_generations: Vec<protrus_core::GenerationId>,
    pub sticky_reason: Option<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct RouteInfo {
    pub methods: Vec<String>,
    pub patterns: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ConsoleEvent {
    pub name: &'static str,
    pub data: Value,
}

/// Push interval of the Console ticker when the embedder does not choose one. Matches Java's
/// `TraceStreamService.TICK_MS`; the Console's silence watchdog is sized against this cadence.
pub const CONSOLE_STREAM_DEFAULT_TICK: Duration = Duration::from_secs(1);
/// Shortest tick the hub will run, whatever the embedder asks for.
pub const CONSOLE_STREAM_MIN_TICK: Duration = Duration::from_millis(250);
/// Trace backlog replayed to a new connection, as Java's `INITIAL_TRACES`.
const CONSOLE_INITIAL_TRACES: usize = 200;
const CONSOLE_SUMMARY_WINDOW_MILLIS: u64 = 60_000;

/// Facts the embedder owns and the hub cannot observe for itself. Whether traces and metrics are
/// recorded is not one of them: the hub reads those live switches from `TraceStore` and
/// `TraceMetrics` at connect time, as Java's `ready` frame reads `trace.*` per connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConsoleStreamSettings {
    /// Requested push interval; the hub runs `max(tick, CONSOLE_STREAM_MIN_TICK)`.
    pub tick: Duration,
}

impl Default for ConsoleStreamSettings {
    fn default() -> Self {
        Self {
            tick: CONSOLE_STREAM_DEFAULT_TICK,
        }
    }
}

impl ConsoleStreamSettings {
    /// The interval the ticker actually runs, which is what `ready.tickMs` must report.
    pub fn effective_tick(&self) -> Duration {
        self.tick.max(CONSOLE_STREAM_MIN_TICK)
    }
}

/// Connection ack sent as the first `ready` frame, mirroring Java's `StreamReady`. Every value is
/// read at connect time; a reconnect gets a fresh one.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamReady {
    /// Implementation identifier for display and diagnostics; clients must not branch on it.
    pub platform: &'static str,
    pub platform_version: Option<&'static str>,
    pub traces_enabled: bool,
    /// Effective value: `traces_enabled AND metrics_enabled`, never the raw metrics switch.
    pub metrics_enabled: bool,
    /// Rows carried by the `trace` frame that follows, not the ring size.
    pub buffered: usize,
    /// Push interval as a floor, not a guarantee.
    pub tick_ms: u64,
    /// Trace ring capacity as of this connection.
    pub capacity: usize,
}

impl StreamReady {
    fn new(
        settings: &ConsoleStreamSettings,
        traces: &TraceStore,
        metrics: &TraceMetrics,
        buffered: usize,
    ) -> Self {
        Self {
            platform: "protrus",
            platform_version: Some(env!("CARGO_PKG_VERSION")),
            traces_enabled: traces.enabled(),
            // Recording is gated before aggregation, so metrics are on only while traces are.
            metrics_enabled: traces.enabled() && metrics.enabled(),
            buffered,
            tick_ms: settings.effective_tick().as_millis() as u64,
            capacity: traces.capacity(),
        }
    }
}

#[derive(Clone)]
pub struct ConsoleStreamHub {
    traces: Arc<TraceStore>,
    metrics: Arc<TraceMetrics>,
    source: Arc<dyn ControlPlaneSource>,
    now_millis: Arc<dyn Fn() -> u64 + Send + Sync>,
    settings: ConsoleStreamSettings,
    /// Live `trace.summary-window-ms`, read on every tick and connection.
    summary_window_ms: Arc<AtomicU64>,
    events: broadcast::Sender<ConsoleEvent>,
}

impl ConsoleStreamHub {
    /// Starts one host-wide ticker. Its broadcast channel is deliberately bounded so a stalled
    /// browser never blocks trace collection or healthy Console clients.
    pub fn start(
        traces: Arc<TraceStore>,
        metrics: Arc<TraceMetrics>,
        source: Arc<dyn ControlPlaneSource>,
        now_millis: impl Fn() -> u64 + Send + Sync + 'static,
        settings: ConsoleStreamSettings,
    ) -> Self {
        let (events, _) = broadcast::channel(16);
        let now_millis: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(now_millis);
        let summary_window_ms = Arc::new(AtomicU64::new(CONSOLE_SUMMARY_WINDOW_MILLIS));
        let hub = Self {
            traces: traces.clone(),
            metrics: metrics.clone(),
            source: source.clone(),
            now_millis: now_millis.clone(),
            settings,
            summary_window_ms: summary_window_ms.clone(),
            events: events.clone(),
        };
        let sender = events;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(settings.effective_tick());
            interval.tick().await;
            let mut last_seq = traces.after(0).last().map(|trace| trace.seq).unwrap_or(0);
            loop {
                interval.tick().await;
                let modules: Vec<_> = match source.active_modules() {
                    Ok(records) => records.into_iter().map(|record| module_status(source.as_ref(), record)).collect(),
                    Err(_) => continue,
                };
                let delta = traces.after(last_seq);
                if let Some(last) = delta.last() {
                    last_seq = last.seq;
                }
                if !delta.is_empty() {
                    let _ = sender.send(ConsoleEvent {
                        name: "trace",
                        data: serde_json::to_value(delta).expect("trace delta serializes"),
                    });
                }
                let _ = sender.send(ConsoleEvent {
                    name: "metrics",
                    data: serde_json::to_value(metrics.snapshots()).expect("metrics serialize"),
                });
                let _ = sender.send(ConsoleEvent {
                    name: "modules",
                    data: serde_json::to_value(&modules).expect("module statuses serialize"),
                });
                let summary = TraceSummary::from_traces(
                    traces.after(0),
                    now_millis(),
                    summary_window_ms.load(Ordering::Relaxed),
                    modules
                        .iter()
                        .filter(|module| module.desired_state == "ACTIVE")
                        .count() as u64,
                    modules
                        .iter()
                        .filter(|module| module.desired_state == "ACTIVE")
                        .fold(BTreeMap::new(), |mut modes, module| {
                            *modes.entry(module.mode.to_owned()).or_insert(0) += 1;
                            modes
                        }),
                );
                let _ = sender.send(ConsoleEvent {
                    name: "summary",
                    data: serde_json::to_value(summary).expect("summary serializes"),
                });
            }
        });
        hub
    }
    /// Subscribes before reading the snapshot so no tick falls between the two, then reads the
    /// snapshot and the `ready` ack for this connection, as Java's `open()` does per emitter.
    fn subscribe(&self) -> (Vec<ConsoleEvent>, broadcast::Receiver<ConsoleEvent>) {
        let receiver = self.events.subscribe();
        let modules = self
            .source
            .active_modules()
            .unwrap_or_default()
            .into_iter()
            .map(|record| module_status(self.source.as_ref(), record))
            .collect();
        let initial = console_initial_events(
            &self.traces,
            &self.metrics,
            modules,
            (self.now_millis)(),
            self.summary_window_ms(),
            &self.settings,
        );
        (initial, receiver)
    }

    pub fn traces(&self) -> &Arc<TraceStore> {
        &self.traces
    }
    pub fn metrics(&self) -> &Arc<TraceMetrics> {
        &self.metrics
    }
    pub fn summary_window_ms(&self) -> u64 {
        self.summary_window_ms.load(Ordering::Relaxed)
    }
    /// Applies `trace.summary-window-ms`; `TraceSummary` floors the window to one second.
    pub fn set_summary_window_ms(&self, window_ms: u64) {
        self.summary_window_ms.store(window_ms, Ordering::Relaxed);
    }
}

pub fn trace_stream_router(hub: Arc<ConsoleStreamHub>) -> Router {
    Router::new()
        .route("/platform/traces/stream", get(trace_stream))
        .with_state(hub)
}

async fn trace_stream(
    State(hub): State<Arc<ConsoleStreamHub>>,
) -> Sse<impl futures_core::Stream<Item = Result<Event, std::convert::Infallible>>> {
    let (initial, mut receiver) = hub.subscribe();
    let stream = async_stream::stream! {
        for event in initial {
            yield Ok(Event::default().event(event.name).data(event.data.to_string()));
        }
        loop {
            match receiver.recv().await {
                Ok(event) => yield Ok(Event::default().event(event.name).data(event.data.to_string())),
                // A slow Console client may miss best-effort live events. Keep the SSE connection
                // alive and wait for the next ticker event; reconnects receive a fresh snapshot.
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    };
    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(1))
            .text("heartbeat"),
    )
}

/// Builds the exact initial event order required by `TraceStreamService.open()`.
pub fn console_initial_events(
    traces: &TraceStore,
    metrics: &TraceMetrics,
    modules: Vec<ModuleStatus>,
    now_millis: u64,
    summary_window_millis: u64,
    settings: &ConsoleStreamSettings,
) -> Vec<ConsoleEvent> {
    let active_modules = modules
        .iter()
        .filter(|module| module.desired_state == "ACTIVE")
        .count() as u64;
    let modules_by_mode = modules
        .iter()
        .filter(|module| module.desired_state == "ACTIVE")
        .fold(BTreeMap::new(), |mut modes, module| {
            *modes.entry(module.mode.to_owned()).or_insert(0) += 1;
            modes
        });
    // Read the backlog before the ack so `buffered` reports the rows actually replayed below.
    let trace_snapshot = traces.recent(TraceQuery {
        limit: CONSOLE_INITIAL_TRACES,
        ..Default::default()
    });
    let ready = StreamReady::new(settings, traces, metrics, trace_snapshot.len());
    let summary = TraceSummary::from_traces(
        traces.after(0),
        now_millis,
        summary_window_millis,
        active_modules,
        modules_by_mode,
    );
    vec![
        ConsoleEvent {
            name: "ready",
            data: serde_json::to_value(ready).expect("stream ready ack serializes"),
        },
        ConsoleEvent {
            name: "trace",
            data: serde_json::to_value(trace_snapshot).expect("request traces serialize"),
        },
        ConsoleEvent {
            name: "metrics",
            data: serde_json::to_value(metrics.snapshots()).expect("metrics serialize"),
        },
        ConsoleEvent {
            name: "modules",
            data: serde_json::to_value(modules).expect("module statuses serialize"),
        },
        ConsoleEvent {
            name: "summary",
            data: serde_json::to_value(summary).expect("trace summary serializes"),
        },
    ]
}
impl ModuleStatus {
    fn from_record(
        record: ModuleRecord,
        runtime_id: Option<String>,
        bound_generation: Option<u64>,
        mode: String,
        exports: Vec<String>,
    ) -> Self {
        // Protean's LIBRARY fields come from the generations the record publishes and binds
        // (design 01 §6): a library's generation number is the revision that published it.
        let library_generation = record
            .provided_generation
            .as_ref()
            .and_then(|generation| generation.as_library())
            .map(|(_, revision, _)| revision);
        let libraries: Vec<(String, u64)> = record
            .dependency_generations
            .iter()
            .filter_map(|generation| generation.as_library())
            .map(|(id, revision, _)| (id.to_owned(), revision))
            .collect();
        let desired_state = match record.desired_state {
            protrus_core::DesiredState::Inactive => "INACTIVE",
            protrus_core::DesiredState::PendingApproval => "PENDING_APPROVAL",
            protrus_core::DesiredState::Active => "ACTIVE",
        };
        Self {
            id: record.module_id.to_string(),
            version: record.revision.0.to_string(),
            trust_tier: "TRUSTED",
            desired_state,
            controller_fqcn: None,
            mode,
            needs_shared_beans: false,
            bridged_interfaces: vec![],
            bound_generation,
            kind: if library_generation.is_some() { "LIBRARY" } else { "NORMAL" },
            exports: if library_generation.is_some() { exports } else { vec![] },
            uses: libraries.iter().map(|(id, _)| id.clone()).collect(),
            bound_library_generations: libraries.iter().map(|(_, revision)| *revision).collect(),
            library_generation,
            scope: record.scope.clone(),
            runtime_id: if record.observed_state == protrus_core::ObservedState::Active {
                runtime_id
            } else {
                None
            },
            observed_state: record.observed_state,
            artifact_digest: record.artifact_digest,
            dependency_generations: record.dependency_generations,
            sticky_reason: record.sticky_reason,
        }
    }
}

fn module_status(source: &dyn ModuleStatusSource, record: ModuleRecord) -> ModuleStatus {
    let runtime_id = source.runtime_id(&record);
    let bound_generation = source.bound_generation(&record);
    let exports = source.library_exports(&record);
    let mode = source.isolation_mode_of(&record);
    let bridged = source.bridged_services(&record);
    let mut status = ModuleStatus::from_record(record, runtime_id, bound_generation, mode, exports);
    // Protean `needsSharedBeans`/`bridgedInterfaces`: the host services the module reaches.
    status.needs_shared_beans = !bridged.is_empty();
    status.bridged_interfaces = bridged;
    status
}

async fn modules(
    State(WebState { source, .. }): State<WebState>,
) -> Result<Json<Vec<ModuleStatus>>, RestProblem> {
    source
        .active_modules()
        .map(|records| Json(records.into_iter().map(|record| module_status(source.as_ref(), record)).collect()))
        .map_err(RestProblem::internal)
}

/// Protean `RuntimeAdminController.list`: every live runtime, warm and retiring ones included, in
/// the order the platform reports them. Read-only and, like the other reads, not authorized.
async fn runtimes(
    State(WebState { source, .. }): State<WebState>,
) -> Result<Json<Vec<protrus_core::RuntimeInfo>>, RestProblem> {
    source.runtimes().map(Json).map_err(RestProblem::internal)
}

/// Protean-compatible REST fallback for the Console live trace view.
pub fn trace_router(store: Arc<TraceStore>) -> Router {
    Router::new()
        .route("/platform/traces", get(recent_traces))
        .with_state(store)
}

/// Protean-compatible point-in-time per-module metric snapshots.
pub fn trace_metrics_router(metrics: Arc<TraceMetrics>) -> Router {
    Router::new()
        .route("/platform/traces/metrics", get(trace_metrics))
        .with_state(metrics)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MetricsParams {
    module_id: Option<String>,
}

async fn trace_metrics(
    State(metrics): State<Arc<TraceMetrics>>,
    Query(params): Query<MetricsParams>,
) -> Json<Vec<ModuleMetricsSnapshot>> {
    Json(match params.module_id {
        Some(module_id) => metrics.snapshot(Some(&module_id)).into_iter().collect(),
        None => metrics.snapshots(),
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceParams {
    limit: Option<usize>,
    module_id: Option<String>,
    errors_only: Option<bool>,
    status: Option<u16>,
    min_latency_ms: Option<u64>,
    since: Option<u64>,
    before_seq: Option<u64>,
}

async fn recent_traces(
    State(store): State<Arc<TraceStore>>,
    Query(params): Query<TraceParams>,
) -> Json<Vec<RequestTrace>> {
    Json(store.recent(TraceQuery {
        limit: params.limit.unwrap_or(50).max(1),
        module_id: params.module_id,
        errors_only: params.errors_only.unwrap_or(false),
        status: params.status,
        min_latency_ms: params.min_latency_ms,
        since: params.since,
        before_seq: params.before_seq,
    }))
}
async fn deploy(
    State(WebState {
        source, authorizer, ..
    }): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    DeployBody(input): DeployBody,
) -> Result<(StatusCode, HeaderMap, Json<ModuleStatus>), RestProblem> {
    let request = input.try_into().map_err(RestProblem::invalid_argument)?;
    dispatch_rest_command(
        &*source,
        &*authorizer,
        principal.as_ref().map(|principal| &principal.0),
        ControlCommand::Deploy(request),
    )
    .and_then(|result| match result {
        ControlCommandResult::Module(record) => Ok(record),
        ControlCommandResult::Uninstalled => Err(RestProblem::internal("unexpected uninstall result")),
        ControlCommandResult::Rejected => Err(RestProblem::internal("unexpected rejection result")),
    })
    .map(|record| {
        let mut headers = HeaderMap::new();
        let location = format!("/platform/modules/{}", record.module_id);
        headers.insert(
            LOCATION,
            HeaderValue::from_str(&location).expect("module id is a safe path segment"),
        );
        (
            StatusCode::CREATED,
            headers,
            Json(module_status(source.as_ref(), record)),
        )
    })
}

/// Rust's manifest endpoint accepts a YAML representation of the same complete signed deployment
/// envelope accepted by `POST /platform/modules`. It never compiles Java sources or signs bytes.
async fn deploy_from_manifest(
    State(state): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    body: String,
) -> Result<(StatusCode, HeaderMap, Json<ModuleStatus>), RestProblem> {
    let input = serde_norway::from_str::<DeployInput>(&body).map_err(|error| {
        RestProblem::invalid_argument(error.to_string())
    })?;
    deploy(State(state), principal, DeployBody(input)).await
}
/// Replaces a deployed module with a complete, newly signed artifact. Unlike the Java descriptor
/// endpoint, this boundary never constructs executable content or a signature from a partial body.
async fn replace_module(
    State(state): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(raw): Path<String>,
    DeployBody(input): DeployBody,
) -> Result<Json<ModuleStatus>, RestProblem> {
    let id = ModuleId::parse(raw).map_err(invalid_module_id)?;
    if input.record.module_id != id {
        return Err(RestProblem::invalid_argument(format!(
                    "path module id ({id}) does not match body module id ({})",
                    input.record.module_id
                )));
    }
    let exists = state.source.module(&id).map_err(status_unavailable)?;
    if exists.is_none() {
        return Err(module_not_found(&id));
    }
    let request = input.try_into().map_err(invalid_deploy)?;
    dispatch_rest_command(
        &*state.source,
        &*state.authorizer,
        principal.as_ref().map(|principal| &principal.0),
        ControlCommand::Update(request),
    )
    .and_then(|result| match result {
        ControlCommandResult::Module(record) => Ok(record),
        ControlCommandResult::Uninstalled => Err(RestProblem::internal("unexpected uninstall result")),
        ControlCommandResult::Rejected => Err(RestProblem::internal("unexpected rejection result")),
    })
    .map(|record| module_status(state.source.as_ref(), record))
    .map(Json)
}

/// A file delta plus the complete signed artifact produced from that delta. The server verifies
/// the relation, but does not possess a signing key and cannot manufacture a deployable artifact.
#[derive(Deserialize)]
pub struct ArtifactPatchInput {
    pub idempotency_key: String,
    pub expected_revision: Option<protrus_core::Revision>,
    pub record: ModuleRecord,
    pub routes: Vec<RouteInput>,
    pub base_digest: protrus_artifact::ArtifactDigest,
    #[serde(default)]
    pub add_or_replace: BTreeMap<String, Vec<u8>>,
    #[serde(default)]
    pub remove: Vec<String>,
    pub version: Option<String>,
    pub signed_artifact: protrus_artifact::SignedArtifact,
}

/// Why a patch envelope does not stand for a deploy request. REST and MCP report these
/// differently, so the checks are shared and the rendering is not.
enum PatchFailure {
    /// A `reload-resources` delta touches a path outside `resources/`.
    NotResources,
    /// The target id differs from the record or the signed manifest.
    IdMismatch,
    ModuleNotFound,
    BaseNotFound(String),
    InvalidPatch(String),
    CandidateMismatch,
    InvalidRoute(String),
    Unavailable(String),
}

/// Checks that the signed candidate is exactly the stored base artifact with the delta applied,
/// and returns the deploy request it stands for. `resources_only` is the reload-resources rule.
fn prepare_patch(
    source: &dyn ControlPlaneSource,
    id: &ModuleId,
    input: ArtifactPatchInput,
    resources_only: bool,
) -> Result<protrus_gate::DeployRequest, PatchFailure> {
    let resource_path = |path: &str| path.starts_with("resources/");
    if resources_only
        && (input.add_or_replace.keys().any(|path| !resource_path(path))
            || input.remove.iter().any(|path| !resource_path(path)))
    {
        return Err(PatchFailure::NotResources);
    }
    if &input.record.module_id != id || &input.signed_artifact.bundle.manifest.id != id {
        return Err(PatchFailure::IdMismatch);
    }
    if source.module(id).map_err(PatchFailure::Unavailable)?.is_none() {
        return Err(PatchFailure::ModuleNotFound);
    }
    let base = source
        .artifact(&input.base_digest)
        .map_err(PatchFailure::Unavailable)?
        .ok_or_else(|| PatchFailure::BaseNotFound(input.base_digest.0.clone()))?;
    let expected = base
        .bundle
        .apply_patch(&protrus_artifact::ArtifactPatch {
            base_digest: input.base_digest,
            add_or_replace: input.add_or_replace,
            remove: input.remove,
            version: input.version,
        })
        .map_err(|error| PatchFailure::InvalidPatch(error.to_string()))?;
    if expected != input.signed_artifact.bundle {
        return Err(PatchFailure::CandidateMismatch);
    }
    Ok(protrus_gate::DeployRequest {
        idempotency_key: input.idempotency_key,
        expected_revision: input.expected_revision,
        record: input.record,
        routes: input
            .routes
            .into_iter()
            .map(|route| protrus_router::RouteKey::parse(route.method, route.path))
            .collect::<Result<_, _>>()
            .map_err(|error| PatchFailure::InvalidRoute(error.to_string()))?,
        signed_artifact: Some(input.signed_artifact),
    })
}

async fn patch_module(
    State(state): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(raw): Path<String>,
    Json(input): Json<ArtifactPatchInput>,
) -> Result<Json<ModuleStatus>, RestProblem> {
    apply_patch(state, principal, raw, input, false)
}

/// Resource updates retain artifact immutability: the caller supplies a delta and the complete
/// newly signed candidate, but only paths under `resources/` may change. Component guests are
/// activated as a new revision; this is intentionally not Java's in-place classpath reload.
async fn reload_resources(
    State(state): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(raw): Path<String>,
    Json(input): Json<ArtifactPatchInput>,
) -> Result<Json<ModuleStatus>, RestProblem> {
    apply_patch(state, principal, raw, input, true)
}

/// A patch deploys a new revision, so it is authorized as `PUT` is.
fn apply_patch(
    state: WebState,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    raw: String,
    input: ArtifactPatchInput,
    resources_only: bool,
) -> Result<Json<ModuleStatus>, RestProblem> {
    let id = ModuleId::parse(raw).map_err(invalid_module_id)?;
    let request = prepare_patch(&*state.source, &id, input, resources_only).map_err(|failure| {
        match failure {
            PatchFailure::NotResources => RestProblem::invalid_argument(
                "reload-resources only accepts paths under resources/",
            ),
            PatchFailure::IdMismatch => RestProblem::invalid_argument(
                "path module id must match the record and signed artifact manifest",
            ),
            PatchFailure::ModuleNotFound => module_not_found(&id),
            PatchFailure::BaseNotFound(digest) => {
                RestProblem::new("STATE_CONFLICT", format!("patch base not found: {digest}"))
            }
            PatchFailure::InvalidPatch(message) => RestProblem::invalid_argument(message),
            PatchFailure::CandidateMismatch => RestProblem::invalid_argument(
                "signed artifact does not equal the requested patch result",
            ),
            PatchFailure::InvalidRoute(message) => invalid_deploy(message),
            PatchFailure::Unavailable(message) => status_unavailable(message),
        }
    })?;
    dispatch_rest_command(
        &*state.source,
        &*state.authorizer,
        principal.as_ref().map(|principal| &principal.0),
        ControlCommand::Update(request),
    )
    .and_then(|result| match result {
        ControlCommandResult::Module(record) => Ok(record),
        _ => Err(RestProblem::internal("unexpected control command result")),
    })
    .map(|record| module_status(state.source.as_ref(), record))
    .map(Json)
}
#[derive(Deserialize)]
struct ApproverParams {
    approver: String,
}
async fn approve_module(
    State(WebState { source, authorizer, .. }): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(raw): Path<String>,
    Query(params): Query<ApproverParams>,
) -> Result<Json<ModuleStatus>, RestProblem> {
    let id = ModuleId::parse(raw).map_err(invalid_module_id)?;
    if params.approver.trim().is_empty() {
        return Err(RestProblem::invalid_argument("approver is required"));
    }
    dispatch_rest_command(
        &*source,
        &*authorizer,
        principal.as_ref().map(|principal| &principal.0),
        ControlCommand::Approve { id, approver: params.approver },
    )
        .and_then(|result| match result {
            ControlCommandResult::Module(record) => Ok(record),
            _ => Err(RestProblem::internal("unexpected control command result")),
        })
        .map(|record| module_status(source.as_ref(), record))
        .map(Json)
}
async fn reject_module(
    State(WebState { source, authorizer, .. }): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(raw): Path<String>,
    Query(params): Query<ApproverParams>,
) -> Result<StatusCode, RestProblem> {
    let id = ModuleId::parse(raw).map_err(invalid_module_id)?;
    if params.approver.trim().is_empty() {
        return Err(RestProblem::invalid_argument("approver is required"));
    }
    dispatch_rest_command(
        &*source,
        &*authorizer,
        principal.as_ref().map(|principal| &principal.0),
        ControlCommand::Reject { id, approver: params.approver },
    )
        .and_then(|result| match result {
            ControlCommandResult::Rejected => Ok(()),
            _ => Err(RestProblem::internal("unexpected control command result")),
        })
        .map(|_| StatusCode::NO_CONTENT)
}
#[derive(Deserialize)]
struct RollbackParams {
    version: u64,
}
async fn rollback_module(
    State(WebState { source, authorizer, .. }): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(raw): Path<String>,
    Query(params): Query<RollbackParams>,
) -> Result<Json<ModuleStatus>, RestProblem> {
    let id = ModuleId::parse(raw).map_err(invalid_module_id)?;
    dispatch_rest_command(
        &*source,
        &*authorizer,
        principal.as_ref().map(|principal| &principal.0),
        ControlCommand::Rollback { id, revision: protrus_core::Revision(params.version) },
    )
        .and_then(|result| match result {
            ControlCommandResult::Module(record) => Ok(record),
            _ => Err(RestProblem::internal("unexpected control command result")),
        })
        .map(|record| module_status(source.as_ref(), record))
        .map(Json)
}
async fn module_routes(
    State(WebState { source, .. }): State<WebState>,
    Path(raw): Path<String>,
) -> Result<Json<Vec<RouteInfo>>, RestProblem> {
    let id = ModuleId::parse(raw).map_err(invalid_module_id)?;
    if source
        .module(&id)
        .map_err(RestProblem::internal)?
        .is_none()
    {
        return Err(module_not_found(&id));
    }
    source.routes(&id).map(Json).map_err(RestProblem::internal)
}
async fn module_versions(
    State(WebState { source, .. }): State<WebState>,
    Path(raw): Path<String>,
) -> Result<Json<Vec<ModuleStatus>>, RestProblem> {
    let id = ModuleId::parse(raw).map_err(invalid_module_id)?;
    if source
        .module(&id)
        .map_err(RestProblem::internal)?
        .is_none()
    {
        return Err(module_not_found(&id));
    }
    source
        .history(&id)
        .map(|records| Json(records.into_iter().map(|record| module_status(source.as_ref(), record)).collect()))
        .map_err(RestProblem::internal)
}
async fn uninstall(
    State(state): State<WebState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(raw): Path<String>,
) -> Result<StatusCode, RestProblem> {
    let id = ModuleId::parse(raw).map_err(invalid_module_id)?;
    // Java's controller answers an unknown module before the platform call.
    if state.source.module(&id).map_err(status_unavailable)?.is_none() {
        return Err(module_not_found(&id));
    }
    dispatch_rest_command(
        &*state.source,
        &*state.authorizer,
        principal.as_ref().map(|principal| &principal.0),
        ControlCommand::Uninstall(id),
    )
    .map(|_| StatusCode::NO_CONTENT)
}

#[derive(Clone)]
struct ConfigState {
    service: Arc<protrus_config::ConfigService>,
    authorizer: Arc<dyn ControlAuthorizer>,
}

/// Protean's `ConfigAdminController`: list, get, and atomic batch patch of runtime config.
pub fn config_router(
    service: Arc<protrus_config::ConfigService>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    Router::new()
        .route("/platform/config", get(config_list).patch(config_patch))
        .route("/platform/config/{key}", get(config_get))
        .with_state(ConfigState {
            service,
            authorizer,
        })
}

/// Mounts the config surface on a control-plane router: `/platform/config` and, when that router
/// serves MCP, the `config.*` tools (Java registers both whenever the registry exists).
pub fn with_config(
    router: Router,
    service: Arc<protrus_config::ConfigService>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    router
        .merge(config_router(service.clone(), authorizer))
        .layer(axum::Extension(service))
}

async fn config_list(State(state): State<ConfigState>) -> Json<Vec<protrus_config::ConfigEntry>> {
    Json(state.service.list())
}

async fn config_get(State(state): State<ConfigState>, Path(key): Path<String>) -> Response {
    match state.service.get(&key) {
        Some(entry) => Json(entry).into_response(),
        None => invalid_argument_problem(&format!("unknown config key: {key}"), json!({"key": key})),
    }
}

async fn config_patch(
    State(state): State<ConfigState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Json(patch): Json<Value>,
) -> Response {
    let Some(patch) = patch.as_object() else {
        return invalid_argument_problem("config patch must be an object of key -> value", json!({}));
    };
    if let Err(detail) = state.authorizer.authorize(
        principal.as_ref().map(|principal| &principal.0),
        ControlAction::Configure,
        None,
    ) {
        return forbidden_problem(&detail);
    }
    // Java audits REST changes under the fixed actor "rest".
    let result = state.service.apply(patch, "rest");
    let status = if result.applied {
        StatusCode::OK
    } else {
        StatusCode::BAD_REQUEST
    };
    (status, Json(result)).into_response()
}

fn invalid_argument_problem(detail: &str, extra: Value) -> Response {
    let mut body = json!({
        "type": "urn:protean:error:invalid-argument",
        "title": "Invalid argument",
        "status": 400,
        "code": "INVALID_ARGUMENT",
        "detail": detail
    });
    if let (Some(body), Some(extra)) = (body.as_object_mut(), extra.as_object()) {
        body.extend(extra.clone());
    }
    problem_response(StatusCode::BAD_REQUEST, body)
}

fn forbidden_problem(detail: &str) -> Response {
    problem_response(
        StatusCode::FORBIDDEN,
        json!({
            "type": "urn:protean:error:forbidden",
            "title": "Forbidden",
            "status": 403,
            "code": "FORBIDDEN",
            "detail": detail
        }),
    )
}

fn problem_response(status: StatusCode, body: Value) -> Response {
    Response::builder()
        .status(status)
        .header("content-type", "application/problem+json")
        .body(Body::from(with_trace_id(body).to_string()))
        .expect("problem response is valid")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use protrus_core::{
        DesiredState, ModuleStore, ObservedState, Revision, RuntimeBackend, RuntimeError,
    };
    use protrus_runtime_wasm::async_component_host::AsyncDatabaseCapability;
    use protrus_runtime_wasm::request_db::{
        AsyncDbExecutor, AsyncDbTransaction, DbFailure, DbFuture, DbPolicy,
    };
    use std::sync::Mutex as StdMutex;
    use tokio::sync::Notify;
    use tower::ServiceExt;
    struct Source;
    #[derive(Default)]
    struct DeploymentStore(std::sync::Mutex<BTreeMap<ModuleId, ModuleRecord>>);
    impl ModuleStore for DeploymentStore {
        type Error = std::convert::Infallible;
        fn save(&self, record: &ModuleRecord) -> Result<(), Self::Error> {
            self.0
                .lock()
                .unwrap()
                .insert(record.module_id.clone(), record.clone());
            Ok(())
        }
        fn load(&self, id: &ModuleId) -> Result<Option<ModuleRecord>, Self::Error> {
            Ok(self.0.lock().unwrap().get(id).cloned())
        }
        fn list_active(&self) -> Result<Vec<ModuleRecord>, Self::Error> {
            Ok(self.0.lock().unwrap().values().cloned().collect())
        }
        fn history(&self, id: &ModuleId) -> Result<Vec<ModuleRecord>, Self::Error> {
            Ok(self
                .0
                .lock()
                .unwrap()
                .get(id)
                .cloned()
                .into_iter()
                .collect())
        }
    }
    struct DrainDeadlineOnceBackend(std::sync::Mutex<bool>);
    impl RuntimeBackend for DrainDeadlineOnceBackend {
        fn prepare(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn verify(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn activate(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn drain_and_stop(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            let mut drained = self.0.lock().unwrap();
            if !*drained {
                *drained = true;
                Err(RuntimeError {
                    phase: "drain",
                    message: "drain deadline exceeded".into(),
                })
            } else {
                Ok(())
            }
        }
    }
    impl Source {
        fn base_artifact() -> protrus_artifact::SignedArtifact {
            protrus_artifact::SignedArtifact {
                bundle: protrus_artifact::ArtifactBundle {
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
                        version: "1".into(),
                        component_abi_version: 1,
                        scope: None,
                        routes: vec![],
                        capabilities: vec![],
                        dependencies: Vec::new(),
                    },
                    files: BTreeMap::from([("component.wasm".into(), vec![0])]),
                },
                signer_key_id: "fixture".into(),
                signature: vec![],
            }
        }
    }
    impl ModuleStatusSource for Source {
        fn module(&self, id: &ModuleId) -> Result<Option<ModuleRecord>, String> {
            if id.as_str() != "hello" {
                return Ok(None);
            }
            Ok(Some(ModuleRecord {
                module_id: ModuleId::parse("hello").unwrap(),
                revision: Revision(1),
                scope: None,
                artifact_digest: "sha256:test".into(),
                dependency_generations: vec![],
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Active,
            }))
        }
        fn runtimes(&self) -> Result<Vec<protrus_core::RuntimeInfo>, String> {
            let runtime = |id: &str, mode: &str, scope: Option<&str>, state, modules: &[&str]| {
                protrus_core::RuntimeInfo {
                    runtime_id: id.into(),
                    mode: mode.into(),
                    scope: scope.map(Into::into),
                    state,
                    since_epoch_ms: 1_000,
                    module_ids: modules.iter().map(|id| id.to_string()).collect(),
                }
            };
            Ok(vec![
                runtime("main", "in-process", None, protrus_core::RuntimeState::Live, &[]),
                runtime("worker-b", "worker", Some("orders"), protrus_core::RuntimeState::Live, &["hello"]),
                runtime("worker-a", "worker", Some("billing"), protrus_core::RuntimeState::Retiring, &[]),
            ])
        }
    }
    impl ModuleListSource for Source {
        fn active_modules(&self) -> Result<Vec<ModuleRecord>, String> {
            self.module(&ModuleId::parse("hello").unwrap())
                .map(|record| record.into_iter().collect())
        }
    }
    impl ModuleRouteSource for Source {
        fn routes(&self, _: &ModuleId) -> Result<Vec<RouteInfo>, String> {
            Ok(vec![RouteInfo {
                methods: vec!["GET".into()],
                patterns: vec!["/hello".into()],
            }])
        }
    }
    impl ModuleHistorySource for Source {
        fn history(&self, id: &ModuleId) -> Result<Vec<ModuleRecord>, String> {
            self.module(id).map(|record| record.into_iter().collect())
        }
    }
    impl ApprovalSource for Source {
        fn approve_pending(&self, id: &ModuleId, _: &str) -> Result<ModuleRecord, ControlError> {
            if id.as_str() == "gated" {
                return Err(protrus_gate::DeploymentError::Gate(protrus_gate::GateRejection {
                    gate: "signature",
                    reason: "artifact signature is required".into(),
                })
                .into());
            }
            Ok(self.module(id)?.ok_or_else(|| "missing".to_string())?)
        }
        fn reject_pending(&self, _: &ModuleId, _: &str) -> Result<(), String> {
            Ok(())
        }
    }
    impl RollbackSource for Source {
        fn rollback_stored(&self, id: &ModuleId, _: Revision) -> Result<ModuleRecord, String> {
            self.module(id)?.ok_or_else(|| "missing".into())
        }
    }
    impl DeploySource for Source {
        fn deploy(
            &self,
            request: protrus_gate::DeployRequest,
        ) -> Result<ModuleRecord, ControlError> {
            Ok(request.record)
        }
        fn deploy_with_progress(
            &self,
            request: protrus_gate::DeployRequest,
            progress: &dyn protrus_gate::DeployProgress,
        ) -> Result<ModuleRecord, ControlError> {
            progress.checkpoint("gates (signature/capability)")?;
            progress.checkpoint("prepare")?;
            progress.report("active (ACTIVE)");
            Ok(request.record)
        }
    }
    impl ArtifactSource for Source {
        fn artifact(
            &self,
            _: &protrus_artifact::ArtifactDigest,
        ) -> Result<Option<protrus_artifact::SignedArtifact>, String> {
            Ok(Some(Self::base_artifact()))
        }
    }
    impl UninstallSource for Source {
        fn uninstall(&self, _: &ModuleId) -> Result<(), String> {
            Ok(())
        }
    }
    #[tokio::test]
    async fn status_route_returns_the_protean_status_projection() {
        let response = router(Arc::new(Source))
            .oneshot(
                Request::get("/platform/modules/hello")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["id"], "hello");
        assert_eq!(json["version"], "1");
        assert_eq!(json["moduleId"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn mcp_is_absent_by_default_and_opt_in_initialize_is_protocol_pinned() {
        let disabled = router(Arc::new(Source))
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(disabled.status(), StatusCode::NOT_FOUND);

        let enabled = router_with_mcp(Arc::new(Source), true)
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(enabled.status(), StatusCode::OK);
        assert!(enabled.headers().get("Mcp-Session-Id").is_some());
        let body = http_body_util::BodyExt::collect(enabled.into_body())
            .await
            .unwrap()
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["result"]["protocolVersion"], "2025-11-25");
        assert_eq!(json["result"]["serverInfo"]["name"], "protean");
    }

    #[tokio::test]
    async fn mcp_session_get_delete_and_unknown_session_contracts() {
        let app = router_with_mcp(Arc::new(Source), true);
        let initialize = app
            .clone()
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let session = initialize
            .headers()
            .get("Mcp-Session-Id")
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();

        let stream = app
            .clone()
            .oneshot(
                Request::get("/platform/mcp")
                    .header("Mcp-Session-Id", &session)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stream.status(), StatusCode::OK);
        assert!(
            stream
                .headers()
                .get("content-type")
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("text/event-stream")
        );

        let deleted = app
            .clone()
            .oneshot(
                Request::delete("/platform/mcp")
                    .header("Mcp-Session-Id", &session)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);

        let unknown = app
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .header("Mcp-Session-Id", &session)
                    .body(Body::from(r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    }

    /// Sends an MCP request as `principal` (unauthenticated when `None`).
    fn mcp_as(
        builder: axum::http::request::Builder,
        principal: Option<&str>,
        session: Option<&str>,
        body: Body,
    ) -> Request<Body> {
        let builder = match session {
            Some(session) => builder.header("Mcp-Session-Id", session),
            None => builder,
        };
        let mut request = builder
            .header("content-type", "application/json")
            .body(body)
            .unwrap();
        if let Some(principal) = principal {
            request
                .extensions_mut()
                .insert(AuthenticatedPrincipal(principal.into()));
        }
        request
    }

    async fn mcp_initialize_as(app: &Router, principal: Option<&str>) -> String {
        let response = app
            .clone()
            .oneshot(mcp_as(
                Request::post("/platform/mcp"),
                principal,
                None,
                Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response.headers()["Mcp-Session-Id"].to_str().unwrap().to_owned()
    }

    #[tokio::test]
    async fn mcp_session_ids_are_random_uuids() {
        let app = router_with_mcp(Arc::new(Source), true);
        let first = mcp_initialize_as(&app, None).await;
        let second = mcp_initialize_as(&app, None).await;
        assert_ne!(first, second);
        for id in [&first, &second] {
            let parsed = uuid::Uuid::parse_str(id).expect("session id is a UUID");
            assert_eq!(parsed.get_version(), Some(uuid::Version::Random), "{id}");
        }
    }

    #[tokio::test]
    async fn mcp_another_principal_cannot_use_stream_or_end_the_session() {
        let store = Arc::new(McpSessionStore::default());
        let app = router_with_mcp(Arc::new(Source), store.clone());
        let session = mcp_initialize_as(&app, Some("alice")).await;
        let ping = || Body::from(r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#);
        let status = |request: Request<Body>| {
            let app = app.clone();
            async move { app.oneshot(request).await.unwrap().status() }
        };

        for principal in [Some("bob"), None] {
            let post = status(mcp_as(Request::post("/platform/mcp"), principal, Some(&session), ping())).await;
            assert_eq!(post, StatusCode::NOT_FOUND, "{principal:?}");
            let get = status(mcp_as(Request::get("/platform/mcp"), principal, Some(&session), Body::empty())).await;
            assert_eq!(get, StatusCode::NOT_FOUND, "{principal:?}");
            let delete = status(mcp_as(Request::delete("/platform/mcp"), principal, Some(&session), Body::empty())).await;
            assert_eq!(delete, StatusCode::NO_CONTENT, "{principal:?}");
        }
        // Another principal's DELETE does not end the session.
        assert!(store.lookup(&session, Some("alice")).await);
        let post = status(mcp_as(Request::post("/platform/mcp"), Some("alice"), Some(&session), ping())).await;
        assert_eq!(post, StatusCode::OK);
        let get = status(mcp_as(Request::get("/platform/mcp"), Some("alice"), Some(&session), Body::empty())).await;
        assert_eq!(get, StatusCode::OK);

        // An unauthenticated session is not usable by an authenticated principal either.
        let anonymous = mcp_initialize_as(&app, None).await;
        let post = status(mcp_as(Request::post("/platform/mcp"), Some("alice"), Some(&anonymous), ping())).await;
        assert_eq!(post, StatusCode::NOT_FOUND);

        let delete = status(mcp_as(Request::delete("/platform/mcp"), Some("alice"), Some(&session), Body::empty())).await;
        assert_eq!(delete, StatusCode::NO_CONTENT);
        assert!(!store.lookup(&session, Some("alice")).await, "the owner ends the session");
    }

    #[tokio::test]
    async fn mcp_sessions_are_reclaimed_after_the_idle_timeout() {
        let store = Arc::new(McpSessionStore::default());
        assert_eq!(store.session_idle_timeout(), Duration::from_secs(30 * 60));
        let app = router_with_mcp(Arc::new(Source), store.clone());
        store.set_session_idle_timeout(Duration::from_millis(200));
        let session = mcp_initialize_as(&app, None).await;
        let (_, mut receiver) = store.open(&session, None, 0).await.unwrap();

        // Each owner lookup is activity and keeps the session alive.
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(store.lookup(&session, None).await);
        }
        // Another principal's lookup is not activity.
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!store.lookup(&session, Some("bob")).await);
        }
        store.sweep().await;
        assert!(matches!(
            receiver.recv().await,
            Err(broadcast::error::RecvError::Closed)
        ), "reclaim ends the open stream");
        let ping = app
            .clone()
            .oneshot(mcp_as(
                Request::post("/platform/mcp"),
                None,
                Some(&session),
                Body::from(r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#),
            ))
            .await
            .unwrap();
        assert_eq!(ping.status(), StatusCode::NOT_FOUND);

        // A zero timeout disables idle reclaim.
        store.set_session_idle_timeout(Duration::ZERO);
        let kept = mcp_initialize_as(&app, None).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        store.sweep().await;
        assert!(store.lookup(&kept, None).await);
    }

    #[tokio::test]
    async fn mcp_sessions_replay_the_newest_events_up_to_the_buffer_cap() {
        let store = Arc::new(McpSessionStore::default());
        assert_eq!(store.session_replay_buffer(), 256, "Protean's default");
        let app = router_with_mcp(Arc::new(Source), store.clone());
        let session = mcp_initialize_as(&app, None).await;
        let replayed = |store: Arc<McpSessionStore>, session: String| async move {
            let (replay, _) = store.open(&session, None, 0).await.unwrap();
            replay.into_iter().map(|(id, _)| id).collect::<Vec<_>>()
        };

        let before = replayed(store.clone(), session.clone()).await.len();
        for n in 0..300 {
            assert!(store.publish(&session, json!({ "n": n })).await);
        }
        let ids = replayed(store.clone(), session.clone()).await;
        assert_eq!(ids.len(), 256, "the buffer keeps 256 events");
        let last = before as u64 + 300;
        assert_eq!(ids.first(), Some(&(last - 255)), "the oldest are dropped first");
        assert_eq!(ids.last(), Some(&last));

        store.set_session_replay_buffer(3);
        assert!(store.publish(&session, json!({ "n": "next" })).await);
        assert_eq!(
            replayed(store.clone(), session.clone()).await,
            vec![last - 1, last, last + 1]
        );
        store.set_session_replay_buffer(0);
        assert!(store.publish(&session, json!({ "n": "none" })).await);
        assert!(replayed(store, session).await.is_empty(), "0 keeps none");
    }

    #[tokio::test]
    async fn mcp_without_sessions_issues_none_checks_none_and_has_no_stream() {
        let app = router_with_mcp(
            Arc::new(Source),
            McpMount::On(Arc::new(McpSessionStore::without_sessions())),
        );
        let initialize = app
            .clone()
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(initialize.status(), StatusCode::OK);
        assert!(initialize.headers().get("Mcp-Session-Id").is_none());

        let stream = app
            .clone()
            .oneshot(
                Request::get("/platform/mcp")
                    .header("Mcp-Session-Id", "mcp-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stream.status(), StatusCode::METHOD_NOT_ALLOWED);

        let stateless = app
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .header("Mcp-Session-Id", "mcp-unknown")
                    .body(Body::from(r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stateless.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn mcp_read_only_module_tool_returns_structured_content() {
        let response = router_with_mcp(Arc::new(Source), true)
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"protean.list_modules","arguments":{}}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["result"]["isError"], false);
        assert_eq!(
            json["result"]["structuredContent"]["modules"][0]["id"],
            "hello"
        );
    }

    #[tokio::test]
    async fn mcp_tools_list_exposes_read_only_output_schema() {
        let response = router_with_mcp(Arc::new(Source), true)
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":6,"method":"tools/list"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let tools = json["result"]["tools"].as_array().unwrap();
        assert!(
            tools
                .iter()
                .any(|tool| tool["name"] == "protean.list_modules")
        );
        assert!(
            tools
                .iter()
                .any(|tool| tool["name"] == "protean.deploy_module")
        );
        assert!(
            tools
                .iter()
                .any(|tool| tool["name"] == "protean.uninstall_module")
        );
        assert_eq!(
            tools
                .iter()
                .find(|tool| tool["name"] == "protean.list_modules")
                .unwrap()["outputSchema"]["properties"]["modules"]["type"],
            "array"
        );
    }

    type AuthorizerCall = (Option<String>, ControlAction, Option<String>);
    struct DenyAndRecordAuthorizer(std::sync::Mutex<Vec<AuthorizerCall>>);
    impl ControlAuthorizer for DenyAndRecordAuthorizer {
        fn authorize(
            &self,
            principal: Option<&AuthenticatedPrincipal>,
            action: ControlAction,
            module_id: Option<&str>,
        ) -> Result<(), String> {
            self.0.lock().unwrap().push((
                principal.map(|p| p.0.clone()),
                action,
                module_id.map(str::to_owned),
            ));
            Err("denied by fixture".into())
        }
    }

    #[tokio::test]
    async fn rest_and_mcp_uninstall_use_the_same_principal_and_authorizer() {
        let authorizer = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let principal = AuthenticatedPrincipal("operator-7".into());
        let rest = router_with_mcp_and_authorizer(Arc::new(Source), false, authorizer.clone())
            .layer(axum::Extension(principal.clone()))
            .oneshot(
                Request::delete("/platform/modules/hello")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rest.status(), StatusCode::FORBIDDEN);

        let mcp = router_with_mcp_and_authorizer(Arc::new(Source), true, authorizer.clone())
            .layer(axum::Extension(principal))
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"protean.uninstall_module","arguments":{"id":"hello"}}}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(mcp.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(mcp.into_body())
            .await
            .unwrap()
            .to_bytes();
        let result: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(result["result"]["isError"], true);
        assert_eq!(result["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "PERMISSION_DENIED");
        assert_eq!(result["result"]["_meta"][MCP_PROBLEM_META_KEY]["action"], "DELETE");
        assert_eq!(
            *authorizer.0.lock().unwrap(),
            vec![
                (Some("operator-7".into()), ControlAction::Uninstall, Some("hello".into())),
                (Some("operator-7".into()), ControlAction::Uninstall, Some("hello".into())),
            ]
        );
    }

    #[tokio::test]
    async fn remaining_rest_admin_commands_use_the_injected_authorizer() {
        let authorizer = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let principal = AuthenticatedPrincipal("operator-7".into());
        for (path, expected) in [
            ("/platform/modules/hello/approve?approver=reviewer", ControlAction::Approve),
            ("/platform/modules/hello/reject?approver=reviewer", ControlAction::Reject),
            ("/platform/modules/hello/rollback?version=1", ControlAction::Rollback),
        ] {
            let response = router_with_mcp_and_authorizer(Arc::new(Source), false, authorizer.clone())
                .layer(axum::Extension(principal.clone()))
                .oneshot(Request::post(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert_eq!(
                authorizer.0.lock().unwrap().last(),
                Some(&(Some("operator-7".into()), expected, Some("hello".into())))
            );
        }
    }

    #[tokio::test]
    async fn mcp_resources_and_prompt_follow_the_signed_artifact_contract() {
        let app = router_with_mcp(Arc::new(Source), true);
        let call = |body: &'static str| {
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap()
        };

        let listed = app
            .clone()
            .oneshot(call(
                r#"{"jsonrpc":"2.0","id":7,"method":"resources/list"}"#,
            ))
            .await
            .unwrap();
        let listed = http_body_util::BodyExt::collect(listed.into_body())
            .await
            .unwrap()
            .to_bytes();
        let listed: Value = serde_json::from_slice(&listed).unwrap();
        assert_eq!(listed["result"]["resources"][0]["uri"], "protean://modules");

        let versions = app
            .clone()
            .oneshot(call(r#"{"jsonrpc":"2.0","id":8,"method":"resources/read","params":{"uri":"protean://modules/hello/versions"}}"#))
            .await
            .unwrap();
        let versions = http_body_util::BodyExt::collect(versions.into_body())
            .await
            .unwrap()
            .to_bytes();
        let versions: Value = serde_json::from_slice(&versions).unwrap();
        assert_eq!(
            versions["result"]["contents"][0]["mimeType"],
            "application/json"
        );
        assert!(
            versions["result"]["contents"][0]["text"]
                .as_str()
                .unwrap()
                .contains("hello")
        );

        let prompt = app
            .oneshot(call(r#"{"jsonrpc":"2.0","id":9,"method":"prompts/get","params":{"name":"create-module","arguments":{"purpose":"Greeting API"}}}"#))
            .await
            .unwrap();
        let prompt = http_body_util::BodyExt::collect(prompt.into_body())
            .await
            .unwrap()
            .to_bytes();
        let prompt: Value = serde_json::from_slice(&prompt).unwrap();
        let text = prompt["result"]["messages"][0]["content"]["text"]
            .as_str()
            .unwrap();
        assert!(text.contains("Greeting API"));
        assert!(text.contains("signed artifact"));
    }

    #[tokio::test]
    async fn mcp_rejects_an_explicitly_unsupported_protocol_header() {
        let response = router_with_mcp(Arc::new(Source), true)
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .header("MCP-Protocol-Version", "1999-01-01")
                    .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response.headers().get("content-type").unwrap(),
            "application/problem+json"
        );
    }

    #[tokio::test]
    async fn mcp_rejects_unknown_tools_with_invalid_params() {
        let response = router_with_mcp(Arc::new(Source), true)
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"other.tool"}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"]["code"], -32602);
    }

    #[tokio::test]
    async fn mcp_envelopes_and_protocol_errors_follow_the_java_dispatcher() {
        let rpc = |body: &str| {
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(body.to_owned()))
                .unwrap()
        };
        let app = || router_with_mcp(Arc::new(Source), true);
        // Java reads only `id` and `method`; a message without `jsonrpc` is still dispatched.
        let (_, pong) = send(app(), rpc(r#"{"id":4,"method":"ping"}"#)).await;
        assert_eq!(pong["result"], json!({}));
        let (_, missing) = send(app(), rpc(r#"{"jsonrpc":"2.0","id":4}"#)).await;
        assert_eq!(missing["error"]["code"], -32600);
        assert_eq!(missing["error"]["message"], "[MALFORMED_REQUEST] malformed request: missing method");
        assert_eq!(missing["error"]["data"]["title"], "Malformed JSON-RPC request");
        let (_, unknown) = send(app(), rpc(r#"{"jsonrpc":"2.0","id":4,"method":"nope"}"#)).await;
        assert_eq!(unknown["error"]["code"], -32601);
        assert_eq!(unknown["error"]["message"], "[METHOD_NOT_FOUND] method not found: nope");
        assert_eq!(unknown["error"]["data"]["code"], "METHOD_NOT_FOUND");
        assert!(unknown["error"]["data"].get("status").is_none(), "JSON-RPC problems carry no status");

        // Non-object arguments simply have no fields, as Jackson's `path` reads them.
        let (_, listed) = send(
            app(),
            rpc(r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"protean.list_modules","arguments":[]}}"#),
        )
        .await;
        assert_eq!(listed["result"]["content"][0]["text"], "1 module(s)");
        let (_, required) = send(
            app(),
            rpc(r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"protean.get_module","arguments":"hello"}}"#),
        )
        .await;
        assert_eq!(required["error"]["message"], "[INVALID_ARGUMENT] get_module: id is required");

        let read = |uri: &str| {
            rpc(&json!({"jsonrpc": "2.0", "id": 6, "method": "resources/read", "params": {"uri": uri}}).to_string())
        };
        let (_, unknown_uri) = send(app(), read("protean://nope")).await;
        assert_eq!(unknown_uri["error"]["code"], -32602);
        assert_eq!(unknown_uri["error"]["message"], "[INVALID_ARGUMENT] unknown resource uri: protean://nope");
        let (_, kind) = send(app(), read("protean://modules/hello/versions/extra")).await;
        assert_eq!(kind["error"]["data"]["detail"], "unknown resource uri: protean://modules/hello/versions/extra");
        let (_, ghost_routes) = send(app(), read("protean://modules/ghost/routes")).await;
        assert_eq!(ghost_routes["error"]["message"], "[INVALID_ARGUMENT] module not found: ghost");
        let (_, ghost_versions) = send(app(), read("protean://modules/no such/versions")).await;
        assert_eq!(ghost_versions["result"]["contents"][0]["text"], "[]");
        let (_, no_uri) = send(app(), rpc(r#"{"jsonrpc":"2.0","id":6,"method":"resources/read","params":{}}"#)).await;
        assert_eq!(no_uri["error"]["message"], "[INVALID_ARGUMENT] resources/read: uri required");

        let (_, prompt) = send(
            app(),
            rpc(r#"{"jsonrpc":"2.0","id":7,"method":"prompts/get","params":{"name":"create-module","arguments":{"purpose":"Greeting API"}}}"#),
        )
        .await;
        let text = prompt["result"]["messages"][0]["content"]["text"].as_str().unwrap();
        assert!(text.contains("Greeting API\n\nPrepare"), "{text}");
        let (_, no_prompt) = send(app(), rpc(r#"{"jsonrpc":"2.0","id":7,"method":"prompts/get","params":{}}"#)).await;
        assert_eq!(no_prompt["error"]["message"], "[INVALID_ARGUMENT] unknown prompt: null");
    }

    #[tokio::test]
    async fn mcp_suppresses_response_for_valid_notifications() {
        let response = router_with_mcp(Arc::new(Source), true)
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"jsonrpc":"2.0","method":"ping"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }

    #[tokio::test]
    async fn missing_module_status_uses_the_protean_not_found_contract() {
        let response = router(Arc::new(Source))
            .oneshot(
                Request::get("/platform/modules/missing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(response.headers()["content-type"], "application/problem+json");
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json,
            json!({
                "type": "urn:protean:error:module-not-found",
                "title": "Module not found",
                "status": 404,
                "detail": "module not found: missing",
                "code": "MODULE_NOT_FOUND",
                "moduleId": "missing"
            })
        );
    }
    #[tokio::test]
    async fn rest_module_errors_are_java_problems() {
        let body = |problem: RestProblem| (problem.status(), problem.body());
        // GateFailedException: 422 with the failed gate.
        let (status, gate) = body(RestProblem::from(ControlError::gate_failed(
            "policy",
            "capability net is not allowed",
        )));
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            gate,
            json!({
                "type": "urn:protean:error:gate-failed",
                "title": "Promotion gate failed",
                "status": 422,
                "detail": "promotion gate policy failed: capability net is not allowed",
                "code": "GATE_FAILED",
                "gate": "policy"
            })
        );
        // A failure without a stable code is Java's IllegalStateException.
        let (status, conflict) = body(RestProblem::from(ControlError::Message(
            "no version to roll back to".into(),
        )));
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(conflict["code"], "STATE_CONFLICT");
        assert_eq!(conflict["title"], "State conflict");
        assert_eq!(conflict["type"], "urn:protean:error:state-conflict");
        // Invalid input, a denial, and a store failure.
        assert_eq!(body(RestProblem::invalid_argument("x")).1["status"], 400);
        assert_eq!(body(RestProblem::forbidden("x")).1["title"], "Forbidden");
        assert_eq!(body(RestProblem::internal("x")).1["status"], 500);
        assert_eq!(body(RestProblem::internal("x")).1["title"], "Internal error");

        // Java's controller answers DELETE of an unknown module with 404, not a conflict.
        let response = router(Arc::new(Source))
            .oneshot(
                Request::delete("/platform/modules/missing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let json: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap(),
        )
        .unwrap();
        assert_eq!(json["code"], "MODULE_NOT_FOUND");
        assert_eq!(json["moduleId"], "missing");

        // A malformed id is rejected before any lookup.
        let response = router(Arc::new(Source))
            .oneshot(
                Request::get("/platform/modules/Not%20An%20Id")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response.headers()["content-type"], "application/problem+json");
    }
    #[tokio::test]
    async fn modules_route_returns_console_status_projection() {
        let response = router(Arc::new(Source))
            .oneshot(
                Request::get("/platform/modules")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json[0]["id"], "hello");
        assert_eq!(json[0]["desiredState"], "ACTIVE");
        assert_eq!(json[0]["mode"], "in-process");
    }
    #[tokio::test]
    async fn deploy_returns_the_protean_created_location() {
        let source = Arc::new(Source);
        let input = DeployInput {
            idempotency_key: "create-hello".into(),
            expected_revision: None,
            record: source
                .module(&ModuleId::parse("hello").unwrap())
                .unwrap()
                .unwrap(),
            routes: vec![],
            signed_artifact: None,
        };
        let (status, headers, Json(module)) =
            match deploy(State(WebState::new(source)), None, DeployBody(input)).await {
                Ok(response) => response,
                Err(_) => panic!("fixture deploy must succeed"),
            };
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(headers.get(LOCATION).unwrap(), "/platform/modules/hello");
        assert_eq!(module.id, "hello");
        assert_eq!(module.version, "1");
    }
    #[tokio::test]
    async fn manifest_route_rejects_invalid_yaml_before_deployment() {
        let error = deploy_from_manifest(
            State(WebState::new(Arc::new(Source))),
            None,
            "id: [not-a-deployment-envelope".into(),
        )
        .await
        .expect_err("invalid YAML must fail");
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
        assert_eq!(error.code, "INVALID_ARGUMENT");
    }
    #[tokio::test]
    async fn deploy_rejects_a_body_module_id_that_is_not_a_path_segment() {
        let source = Arc::new(Source);
        let input = DeployInput {
            idempotency_key: "escape".into(),
            expected_revision: None,
            record: source
                .module(&ModuleId::parse("hello").unwrap())
                .unwrap()
                .unwrap(),
            routes: vec![],
            signed_artifact: None,
        };
        let mut body = serde_json::to_value(&input).unwrap();
        body["record"]["module_id"] = "../../escaped".into();
        for (method, uri) in [("POST", "/platform/modules"), ("PUT", "/platform/modules/hello")] {
            let response = router(source.clone())
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{method} {uri}");
            assert_eq!(response.headers()["content-type"], "application/problem+json");
            let json: Value = serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            )
            .unwrap();
            assert_eq!(json["code"], "INVALID_ARGUMENT");
            assert!(json["detail"].as_str().unwrap().contains("invalid module id"), "{json}");
        }
        let yaml = serde_norway::to_string(&body).unwrap();
        let error = deploy_from_manifest(State(WebState::new(source)), None, yaml)
            .await
            .expect_err("a traversal id in the manifest envelope must fail");
        assert_eq!(error.code, "INVALID_ARGUMENT");
    }
    #[tokio::test]
    async fn manifest_route_deploys_the_signed_envelope_yaml() {
        let source = Arc::new(Source);
        let input = DeployInput {
            idempotency_key: "manifest-hello".into(),
            expected_revision: None,
            record: source
                .module(&ModuleId::parse("hello").unwrap())
                .unwrap()
                .unwrap(),
            routes: vec![],
            signed_artifact: None,
        };
        let yaml = serde_norway::to_string(&input).unwrap();
        let (status, headers, Json(module)) =
            deploy_from_manifest(State(WebState::new(source)), None, yaml)
                .await
                .expect("serialized deployment envelope must parse");
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(headers.get(LOCATION).unwrap(), "/platform/modules/hello");
        assert_eq!(module.id, "hello");
    }
    #[tokio::test]
    async fn manifest_static_route_wins_over_the_module_id_route() {
        let source = Arc::new(Source);
        let input = DeployInput {
            idempotency_key: "manifest-route".into(),
            expected_revision: None,
            record: source
                .module(&ModuleId::parse("hello").unwrap())
                .unwrap()
                .unwrap(),
            routes: vec![],
            signed_artifact: None,
        };
        let response = router(source)
            .oneshot(
                Request::post("/platform/modules/from-manifest")
                    .header("content-type", "application/yaml")
                    .body(Body::from(serde_norway::to_string(&input).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        assert_eq!(
            response.headers().get(LOCATION).unwrap(),
            "/platform/modules/hello"
        );
    }
    #[tokio::test]
    async fn replace_requires_the_path_module_and_returns_status() {
        let source = Arc::new(Source);
        let record = source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        let response = replace_module(
            State(WebState::new(source)),
            None,
            Path("hello".into()),
            DeployBody(DeployInput {
                idempotency_key: "replace-hello".into(),
                expected_revision: Some(Revision(1)),
                record,
                routes: vec![RouteInput {
                    method: "GET".into(),
                    path: "/hello".into(),
                }],
                signed_artifact: None,
            }),
        )
        .await
        .expect("fixture replacement must succeed");
        assert_eq!(response.0.id, "hello");
        assert_eq!(response.0.version, "1");
    }
    #[tokio::test]
    async fn replace_rejects_mismatched_path_and_body_module_ids() {
        let source = Arc::new(Source);
        let record = source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        let error = replace_module(
            State(WebState::new(source)),
            None,
            Path("different".into()),
            DeployBody(DeployInput {
                idempotency_key: "replace-wrong-id".into(),
                expected_revision: Some(Revision(1)),
                record,
                routes: vec![],
                signed_artifact: None,
            }),
        )
        .await
        .expect_err("mismatched path and body IDs must fail");
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
        assert_eq!(error.code, "INVALID_ARGUMENT");
    }
    #[tokio::test]
    async fn patch_requires_a_signed_candidate_matching_the_delta() {
        let source = Arc::new(Source);
        let base = Source::base_artifact();
        let base_digest = base.bundle.digest().unwrap();
        let patch = protrus_artifact::ArtifactPatch {
            base_digest: base_digest.clone(),
            add_or_replace: BTreeMap::from([("resources/message.txt".into(), b"next".to_vec())]),
            remove: vec![],
            version: Some("2".into()),
        };
        let candidate = protrus_artifact::SignedArtifact {
            bundle: base.bundle.apply_patch(&patch).unwrap(),
            signer_key_id: "fixture".into(),
            signature: vec![7; 64],
        };
        let mut record = source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        record.artifact_digest = candidate.bundle.digest().unwrap().0;
        let response = patch_module(
            State(WebState::new(source)),
            None,
            Path("hello".into()),
            Json(ArtifactPatchInput {
                idempotency_key: "patch-hello".into(),
                expected_revision: Some(Revision(1)),
                record,
                routes: vec![],
                base_digest,
                add_or_replace: patch.add_or_replace,
                remove: patch.remove,
                version: patch.version,
                signed_artifact: candidate,
            }),
        )
        .await
        .expect("matching signed fixture candidate must deploy");
        assert_eq!(response.0.id, "hello");
    }
    #[tokio::test]
    async fn reload_resources_rejects_non_resource_paths_before_deployment() {
        let source = Arc::new(Source);
        let base = Source::base_artifact();
        let base_digest = base.bundle.digest().unwrap();
        let record = source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        let error = reload_resources(
            State(WebState::new(source)),
            None,
            Path("hello".into()),
            Json(ArtifactPatchInput {
                idempotency_key: "resource-wrong-path".into(),
                expected_revision: Some(Revision(1)),
                record,
                routes: vec![],
                base_digest,
                add_or_replace: BTreeMap::from([("component.wasm".into(), vec![1])]),
                remove: vec![],
                version: None,
                signed_artifact: base,
            }),
        )
        .await
        .expect_err("non-resource delta must fail");
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
        assert_eq!(error.code, "INVALID_ARGUMENT");
    }
    #[tokio::test]
    async fn reload_resources_accepts_a_matching_signed_resource_candidate() {
        let source = Arc::new(Source);
        let base = Source::base_artifact();
        let base_digest = base.bundle.digest().unwrap();
        let patch = protrus_artifact::ArtifactPatch {
            base_digest: base_digest.clone(),
            add_or_replace: BTreeMap::from([("resources/message.txt".into(), b"updated".to_vec())]),
            remove: vec![],
            version: Some("2".into()),
        };
        let candidate = protrus_artifact::SignedArtifact {
            bundle: base.bundle.apply_patch(&patch).unwrap(),
            signer_key_id: "fixture".into(),
            signature: vec![9; 64],
        };
        let mut record = source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        record.artifact_digest = candidate.bundle.digest().unwrap().0;
        let status = reload_resources(
            State(WebState::new(source)),
            None,
            Path("hello".into()),
            Json(ArtifactPatchInput {
                idempotency_key: "resource-good".into(),
                expected_revision: Some(Revision(1)),
                record,
                routes: vec![],
                base_digest,
                add_or_replace: patch.add_or_replace,
                remove: patch.remove,
                version: patch.version,
                signed_artifact: candidate,
            }),
        )
        .await
        .expect("matching resource candidate must deploy");
        assert_eq!(status.0.id, "hello");
    }
    #[test]
    fn component_data_plane_keeps_a_revision_pinned_until_drain() {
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
        let signed = protrus_artifact::SignedArtifact {
            bundle,
            signer_key_id: "fixture".into(),
            signature: vec![],
        };
        let mut record = Source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        record.artifact_digest = digest;
        let activation = ComponentDataPlaneActivation::new(
            Arc::new(ComponentInvocationRegistry::default()),
            Arc::new(TraceStore::new(2)),
            HttpLimits::default(),
            1,
            Duration::from_millis(1),
        );
        protrus_gate::DataPlaneActivation::activate(&activation, &record, &signed).unwrap();
        assert!(
            activation
                .invocations()
                .resolve(&record.module_id, &record.revision)
                .is_some()
        );
        protrus_gate::DataPlaneActivation::deactivate(&activation, &record);
        assert!(
            activation
                .invocations()
                .resolve(&record.module_id, &record.revision)
                .is_none()
        );
    }
    #[test]
    fn async_component_data_plane_installs_and_removes_the_pinned_revision() {
        // Activation preflights the component against the async linker, so a bare magic header
        // no longer reaches the registry.
        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("WASI-free async fixture is built before this test");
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
                version: "1".into(),
                component_abi_version: 1,
                scope: None,
                routes: vec![],
                capabilities: vec![],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), bytes)]),
        };
        let mut record = Source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        record.artifact_digest = bundle.digest().unwrap().0;
        let signed = protrus_artifact::SignedArtifact {
            bundle,
            signer_key_id: "fixture".into(),
            signature: vec![],
        };
        let activation = AsyncComponentDataPlaneActivation::new(
            Arc::new(AsyncComponentInvocationRegistry::default()),
            Arc::new(TraceStore::new(2)),
            HttpLimits::default(),
            1,
            Duration::from_secs(30),
        );
        protrus_gate::DataPlaneActivation::activate(&activation, &record, &signed).unwrap();
        assert!(
            activation
                .invocations()
                .resolve(&record.module_id, &record.revision)
                .is_some()
        );
        protrus_gate::DataPlaneActivation::deactivate(&activation, &record);
        assert!(
            activation
                .invocations()
                .resolve(&record.module_id, &record.revision)
                .is_none()
        );
    }
    #[test]
    fn component_dispatch_reuses_one_activation_registry() {
        let dispatch = ComponentDispatch::new(
            Arc::new(TraceStore::new(2)),
            HttpLimits::default(),
            1,
            Duration::from_millis(1),
        );
        let first = dispatch.activation();
        let second = dispatch.activation();
        assert!(Arc::ptr_eq(first.invocations(), second.invocations()));
    }
    #[tokio::test]
    async fn component_fallback_misses_without_creating_a_module_request() {
        let response = component_dispatch_router(
            Arc::new(protrus_router::RouteRegistry::default()),
            Arc::new(ComponentInvocationRegistry::default()),
        )
        .oneshot(Request::get("/unmapped").body(Body::empty()).unwrap())
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    #[tokio::test]
    async fn component_fallback_forwards_route_snapshot_to_worker_target() {
        struct WorkerEcho;
        impl protrus_runtime_worker::WorkerHttpTarget for WorkerEcho {
            fn call(
                &self,
                request: WorkerHttpRequest,
            ) -> Result<protrus_runtime_worker::WorkerHttpResponse, WorkerHttpError> {
                assert_eq!(request.method, "POST");
                assert_eq!(request.path, "/worker/echo");
                assert_eq!(request.query.as_deref(), Some("via=host"));
                assert_eq!(request.headers.get("x-demo"), Some(&vec!["yes".into()]));
                assert_eq!(request.body, b"hello");
                Ok(protrus_runtime_worker::WorkerHttpResponse {
                    status: 201,
                    headers: BTreeMap::from([("x-worker".into(), vec!["ready".into()])]),
                    body: b"worker:hello".to_vec(),
                })
            }
        }
        let routes = Arc::new(protrus_router::RouteRegistry::default());
        let record = Source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        routes
            .install_or_replace(
                record.module_id.clone(),
                record.revision.clone(),
                [protrus_router::RouteKey::parse("POST", "/worker/echo").unwrap()],
            )
            .unwrap();
        let workers = Arc::new(WorkerHttpProxy::default());
        workers.register(record.module_id, record.revision, Arc::new(WorkerEcho));
        let traces = Arc::new(TraceStore::new(4));
        let response = with_request_traces(
            component_dispatch_router_with_worker(
                routes,
                Arc::new(ComponentInvocationRegistry::default()),
                workers,
            ),
            traces.clone(),
            Arc::new(TraceMetrics::new(4, 8)),
        )
        .oneshot(
            Request::post("/worker/echo?via=host")
                .header("x-demo", "yes")
                .body(Body::from("hello"))
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        assert_eq!(response.headers()["x-worker"], "ready");
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(body.as_ref(), b"worker:hello");
        let trace = traces.after(0).pop().unwrap();
        assert_eq!(trace.module_id.as_deref(), Some("hello"), "proxied routes are attributed");
        assert_eq!(trace.pattern.as_deref(), Some("/worker/echo"));
        assert_eq!((trace.uri.as_str(), trace.status), ("/worker/echo", 201));
    }
    #[tokio::test]
    async fn the_request_timeout_wraps_the_worker_proxy_except_under_a_debug_session() {
        struct SlowWorker(Arc<std::sync::Mutex<Vec<Option<Duration>>>>);
        impl protrus_runtime_worker::WorkerHttpTarget for SlowWorker {
            fn call(
                &self,
                request: WorkerHttpRequest,
            ) -> Result<protrus_runtime_worker::WorkerHttpResponse, WorkerHttpError> {
                self.call_with_read_timeout(request, Some(Duration::from_secs(30)))
            }
            fn call_with_read_timeout(
                &self,
                _request: WorkerHttpRequest,
                read_timeout: Option<Duration>,
            ) -> Result<protrus_runtime_worker::WorkerHttpResponse, WorkerHttpError> {
                self.0.lock().unwrap().push(read_timeout);
                std::thread::sleep(Duration::from_millis(300));
                Ok(protrus_runtime_worker::WorkerHttpResponse {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: b"late".to_vec(),
                })
            }
        }
        let routes = Arc::new(protrus_router::RouteRegistry::default());
        let record = Source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        routes
            .install_or_replace(
                record.module_id.clone(),
                record.revision.clone(),
                [protrus_router::RouteKey::parse("GET", "/worker/slow").unwrap()],
            )
            .unwrap();
        let read_timeouts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let workers = Arc::new(WorkerHttpProxy::default());
        workers.register(
            record.module_id.clone(),
            record.revision.clone(),
            Arc::new(SlowWorker(read_timeouts.clone())),
        );
        let router = component_dispatch_router_with_worker(
            routes,
            Arc::new(ComponentInvocationRegistry::default()),
            workers.clone(),
        );
        let call = || async {
            let response = router
                .clone()
                .oneshot(Request::get("/worker/slow").body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = response.status();
            let content_type = response
                .headers()
                .get("content-type")
                .map(|value| value.to_str().unwrap().to_owned());
            let body = http_body_util::BodyExt::collect(response.into_body())
                .await
                .unwrap()
                .to_bytes();
            (status, content_type, String::from_utf8(body.to_vec()).unwrap())
        };

        assert_eq!(call().await.0, StatusCode::OK, "zero is no watchdog");
        workers.set_request_timeout_millis(50);
        assert_eq!(
            call().await,
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Some("text/plain;charset=UTF-8".into()),
                "module execution timeout".into()
            ),
            "Protean ModuleTimeoutFilter.handleTimeout"
        );
        workers.set_debugging(&record.module_id, true);
        assert_eq!(call().await.0, StatusCode::OK, "a debug session's paths skip the watchdog");
        workers.set_debugging(&record.module_id, false);
        assert_eq!(call().await.0, StatusCode::SERVICE_UNAVAILABLE);
        let read_timeouts = read_timeouts.lock().unwrap().clone();
        assert_eq!(read_timeouts[2], None, "a breakpoint may hold the worker's reply");
        assert!(
            read_timeouts
                .iter()
                .enumerate()
                .all(|(index, timeout)| index == 2 || timeout.is_some())
        );
    }
    #[tokio::test]
    async fn component_fallback_selects_host_registered_async_target() {
        let routes = Arc::new(protrus_router::RouteRegistry::default());
        let sync_invocations = Arc::new(ComponentInvocationRegistry::default());
        let async_invocations = Arc::new(AsyncComponentInvocationRegistry::default());
        let record = Source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("WASI-free async fixture is built before this test");
        async_invocations.install(Arc::new(
            protrus_runtime_wasm::async_component_host::AsyncComponentInvocation::new(
                record.clone(),
                bytes,
                HttpLimits::default(),
                100_000,
                Duration::from_millis(50),
                Arc::new(TraceStore::new(2)),
            ),
        ));
        routes
            .install_or_replace(
                record.module_id.clone(),
                record.revision.clone(),
                [protrus_router::RouteKey::parse("GET", "/async").unwrap()],
            )
            .unwrap();
        let response =
            component_dispatch_router_with_async(routes, sync_invocations, async_invocations)
                .oneshot(Request::get("/async").body(Body::empty()).unwrap())
                .await
                .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn client_disconnect_cancels_async_invocation_and_rolls_back_its_db_lease() {
        struct PendingQueryDb {
            events: Arc<StdMutex<Vec<&'static str>>>,
            query_started: Arc<Notify>,
            rollback_done: Arc<Notify>,
        }

        struct PendingTransaction {
            events: Arc<StdMutex<Vec<&'static str>>>,
            query_started: Arc<Notify>,
            rollback_done: Arc<Notify>,
        }

        impl AsyncDbExecutor for PendingQueryDb {
            fn begin(&self, _scope: &str) -> DbFuture<'_, Box<dyn AsyncDbTransaction>> {
                let events = self.events.clone();
                let query_started = self.query_started.clone();
                let rollback_done = self.rollback_done.clone();
                Box::pin(async move {
                    events.lock().unwrap().push("begin");
                    Ok(Box::new(PendingTransaction {
                        events,
                        query_started,
                        rollback_done,
                    }) as Box<dyn AsyncDbTransaction>)
                })
            }
        }

        impl AsyncDbTransaction for PendingTransaction {
            fn query(&mut self, _statement: &str, _parameters: &[u8]) -> DbFuture<'_, Vec<u8>> {
                let events = self.events.clone();
                let started = self.query_started.clone();
                Box::pin(async move {
                    events.lock().unwrap().push("query");
                    started.notify_one();
                    std::future::pending::<Result<Vec<u8>, DbFailure>>().await
                })
            }

            fn commit(&mut self) -> DbFuture<'_, ()> {
                Box::pin(async { Ok(()) })
            }

            fn rollback(&mut self) -> DbFuture<'_, ()> {
                let events = self.events.clone();
                let done = self.rollback_done.clone();
                Box::pin(async move {
                    events.lock().unwrap().push("rollback");
                    done.notify_one();
                    Ok(())
                })
            }
        }

        let traces = Arc::new(TraceStore::new(4));
        let async_invocations = Arc::new(AsyncComponentInvocationRegistry::default());
        let activation = Arc::new(AsyncComponentDataPlaneActivation::new(
            async_invocations.clone(),
            traces.clone(),
            HttpLimits::default(),
            100_000,
            Duration::from_secs(30),
        ));
        let service = Arc::new(
            DeploymentService::new(
                DeploymentStore::default(),
                DrainDeadlineOnceBackend(std::sync::Mutex::new(false)),
                Arc::new(protrus_router::RouteRegistry::default()),
                protrus_gate::GatePipeline::default(),
            )
            .with_data_plane_activation(activation),
        );

        let events = Arc::new(StdMutex::new(Vec::new()));
        let query_started = Arc::new(Notify::new());
        let rollback_done = Arc::new(Notify::new());
        let executor = Arc::new(PendingQueryDb {
            events: events.clone(),
            query_started: query_started.clone(),
            rollback_done: rollback_done.clone(),
        });
        let database = AsyncDatabaseCapability::new(
            executor,
            DbPolicy {
                allowed_scopes: std::collections::BTreeSet::from(["test".into()]),
                ..DbPolicy::default()
            },
        );
        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("WASI-free async fixture is built before this test");
        let artifact = |version: &str, path: &str| protrus_artifact::SignedArtifact {
            bundle: protrus_artifact::ArtifactBundle {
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
                    version: version.into(),
                    component_abi_version: 1,
                    scope: None,
                    routes: vec![protrus_artifact::Route { method: "GET".into(), path: path.into() }],
                    capabilities: vec![],
                    dependencies: Vec::new(),
                },
                files: BTreeMap::from([("component.wasm".into(), bytes.clone())]),
            },
            signer_key_id: "test".into(),
            signature: vec![],
        };
        let initial_artifact = artifact("1", "/db");
        let record = ModuleRecord {
            module_id: ModuleId::parse("hello").unwrap(),
            revision: Revision(1),
            scope: None,
            artifact_digest: initial_artifact.bundle.digest().unwrap().0,
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Absent,
        };
        service
            .deploy(protrus_gate::DeployRequest {
                idempotency_key: "async-drain-initial".into(),
                expected_revision: None,
                record: record.clone(),
                routes: vec![protrus_router::RouteKey::parse("GET", "/db").unwrap()],
                signed_artifact: Some(initial_artifact),
            })
            .unwrap();
        let invocation = protrus_runtime_wasm::async_component_host::AsyncComponentInvocation::new(
            record.clone(),
            bytes.clone(),
            HttpLimits::default(),
            100_000,
            Duration::from_secs(30),
            traces.clone(),
        )
        .with_database(database);
        async_invocations.install(Arc::new(invocation));
        let app = component_dispatch_router_with_async(
            service.router().clone(),
            Arc::new(ComponentInvocationRegistry::default()),
            async_invocations.clone(),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        use tokio::io::AsyncWriteExt;
        client
            .write_all(b"GET /db HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), query_started.notified())
            .await
            .expect("guest should hold an open transaction while its query is pending");

        let replacement_artifact = artifact("2", "/async");
        let mut next_record = record.clone();
        next_record.revision = Revision(2);
        next_record.artifact_digest = replacement_artifact.bundle.digest().unwrap().0;
        service
            .deploy(protrus_gate::DeployRequest {
                idempotency_key: "async-drain-replacement".into(),
                expected_revision: Some(Revision(1)),
                record: next_record,
                routes: vec![protrus_router::RouteKey::parse("GET", "/async").unwrap()],
                signed_artifact: Some(replacement_artifact),
            })
            .unwrap();
        assert!(
            async_invocations
                .resolve(&record.module_id, &Revision(1))
                .is_some()
        );
        assert!(
            async_invocations
                .resolve(&record.module_id, &Revision(2))
                .is_some()
        );
        let mut replacement_client = tokio::net::TcpStream::connect(address).await.unwrap();
        replacement_client
            .write_all(b"GET /async HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut replacement_response = Vec::new();
        use tokio::io::AsyncReadExt;
        replacement_client
            .read_to_end(&mut replacement_response)
            .await
            .unwrap();
        assert!(replacement_response.starts_with(b"HTTP/1.1 200"));

        drop(client);
        tokio::time::timeout(Duration::from_secs(10), rollback_done.notified())
            .await
            .expect("client disconnect should finish rollback");
        assert_eq!(service.retry_draining(&record.module_id).unwrap(), 1);
        assert!(
            async_invocations
                .resolve(&record.module_id, &Revision(1))
                .is_none()
        );
        server.abort();
        let _ = server.await;
        assert_eq!(*events.lock().unwrap(), vec!["begin", "query", "rollback"]);
        assert!(
            traces.after(0).iter().any(|trace| {
                trace.status == 503 && trace.error.as_deref() == Some("cancelled")
            })
        );
    }
    #[tokio::test]
    async fn component_fallback_traces_bounded_body_rejection() {
        let routes = Arc::new(protrus_router::RouteRegistry::default());
        let invocations = Arc::new(ComponentInvocationRegistry::default());
        let record = Source
            .module(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        let traces = Arc::new(TraceStore::new(2));
        invocations.install(Arc::new(
            protrus_runtime_wasm::component_host::ComponentInvocation::new(
                record.clone(),
                Vec::<u8>::new(),
                HttpLimits {
                    max_request_body: 0,
                    max_response_body: 1024,
                },
                1,
                Duration::from_millis(1),
                traces.clone(),
            ),
        ));
        routes
            .install_or_replace(
                record.module_id.clone(),
                record.revision.clone(),
                [protrus_router::RouteKey::parse("POST", "/bounded").unwrap()],
            )
            .unwrap();
        let metrics = Arc::new(TraceMetrics::new(4, 8));
        metrics.set_enabled(true);
        let response = with_request_traces(
            component_dispatch_router(routes, invocations),
            traces.clone(),
            metrics.clone(),
        )
        .oneshot(Request::post("/bounded").body(Body::from("x")).unwrap())
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let recorded = traces.after(0);
        assert_eq!(recorded.len(), 1, "the request layer does not record it twice");
        assert_eq!(recorded[0].status, 400);
        assert_eq!(recorded[0].error.as_deref(), Some("http"));
        let module = metrics.snapshot(Some("hello")).unwrap();
        assert_eq!((module.count, module.error_count), (1, 0));
    }
    #[tokio::test]
    async fn component_dispatch_composes_deployment_and_serving() {
        let traces = Arc::new(TraceStore::new(2));
        let dispatch = ComponentDispatch::new(
            traces.clone(),
            HttpLimits {
                max_request_body: 0,
                max_response_body: 1024,
            },
            1,
            Duration::from_millis(1),
        );
        let service = Arc::new(
            DeploymentService::new(
                DeploymentStore::default(),
                DrainDeadlineOnceBackend(std::sync::Mutex::new(false)),
                Arc::new(protrus_router::RouteRegistry::default()),
                protrus_gate::GatePipeline::default(),
            )
            .with_data_plane_activation(dispatch.activation()),
        );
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
                version: "1".into(),
                component_abi_version: 1,
                scope: None,
                routes: vec![protrus_artifact::Route { method: "POST".into(), path: "/component".into() }],
                capabilities: vec![],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), vec![0, 97, 115, 109])]),
        };
        let digest = bundle.digest().unwrap().0;
        let artifact = protrus_artifact::SignedArtifact {
            bundle,
            signer_key_id: "fixture".into(),
            signature: vec![],
        };
        let record = ModuleRecord {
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
        };
        service
            .deploy(protrus_gate::DeployRequest {
                idempotency_key: "component-compose".into(),
                expected_revision: None,
                record,
                routes: vec![protrus_router::RouteKey::parse("POST", "/component").unwrap()],
                signed_artifact: Some(artifact),
            })
            .unwrap();
        let replacement_bundle = protrus_artifact::ArtifactBundle {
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
                version: "2".into(),
                component_abi_version: 1,
                scope: None,
                routes: vec![protrus_artifact::Route { method: "POST".into(), path: "/component".into() }],
                capabilities: vec![],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), vec![0, 97, 115, 110])]),
        };
        let replacement_digest = replacement_bundle.digest().unwrap().0;
        service
            .deploy(protrus_gate::DeployRequest {
                idempotency_key: "component-compose-replacement".into(),
                expected_revision: None,
                record: ModuleRecord {
                    module_id: ModuleId::parse("hello").unwrap(),
                    revision: Revision(2),
                    scope: None,
                    artifact_digest: replacement_digest,
                    dependency_generations: vec![],
                    provided_generation: None,
                    observed_binding: None,
                    sticky_reason: None,
                    routes: vec![],
                    pending_cleanup: vec![],
                    desired_state: DesiredState::Active,
                    observed_state: ObservedState::Absent,
                },
                routes: vec![protrus_router::RouteKey::parse("POST", "/component").unwrap()],
                signed_artifact: Some(protrus_artifact::SignedArtifact {
                    bundle: replacement_bundle,
                    signer_key_id: "fixture".into(),
                    signature: vec![],
                }),
            })
            .unwrap();
        let route = service
            .router()
            .resolve(&protrus_router::RouteKey::parse("POST", "/component").unwrap())
            .unwrap();
        assert_eq!(route.revision, Revision(2));
        assert!(
            dispatch
                .activation()
                .invocations()
                .resolve(&route.module_id, &Revision(1))
                .is_some(),
            "old target must remain available until drain retry succeeds"
        );
        assert!(
            dispatch
                .activation()
                .invocations()
                .resolve(&route.module_id, &Revision(2))
                .is_some()
        );
        assert_eq!(service.retry_draining(&route.module_id).unwrap(), 1);
        assert!(
            dispatch
                .activation()
                .invocations()
                .resolve(&route.module_id, &Revision(1))
                .is_none(),
            "old target is removed after successful drain"
        );
        let response = dispatch
            .router_for_service(service)
            .oneshot(Request::post("/component").body(Body::from("x")).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            traces.after(0).pop().unwrap().error.as_deref(),
            Some("http")
        );
    }
    #[tokio::test]
    async fn component_fallback_preserves_platform_control_routes() {
        let response = router_with_component_dispatch(
            Arc::new(Source),
            Arc::new(protrus_router::RouteRegistry::default()),
            Arc::new(ComponentInvocationRegistry::default()),
        )
        .oneshot(
            Request::get("/platform/modules")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    #[tokio::test]
    async fn worker_fallback_preserves_platform_control_routes() {
        let response = router_with_worker_dispatch(
            Arc::new(Source),
            Arc::new(protrus_router::RouteRegistry::default()),
            Arc::new(WorkerHttpProxy::default()),
        )
        .oneshot(
            Request::get("/platform/modules")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    #[tokio::test]
    async fn provisional_v1_route_is_not_exposed() {
        let response = router(Arc::new(Source))
            .oneshot(
                Request::get("/v1/modules/hello")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    #[tokio::test]
    async fn traces_route_uses_protean_query_names_and_filters() {
        let store = Arc::new(TraceStore::new(4));
        store.record(protrus_observe::TraceInput {
            epoch_millis: 100,
            method: "GET".into(),
            uri: "/slow".into(),
            pattern: None,
            module_id: Some("hello".into()),
            status: 500,
            latency_ms: 20,
            error: Some("failure".into()),
            trace_id: None,
        });
        store.record(protrus_observe::TraceInput {
            epoch_millis: 101,
            method: "GET".into(),
            uri: "/fast".into(),
            pattern: None,
            module_id: Some("other".into()),
            status: 200,
            latency_ms: 1,
            error: None,
            trace_id: None,
        });
        let response = trace_router(store)
            .oneshot(
                Request::get("/platform/traces?moduleId=hello&errorsOnly=true&minLatencyMs=10")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let traces: Vec<RequestTrace> = serde_json::from_slice(&body).unwrap();
        assert_eq!(traces.len(), 1);
        assert_eq!(traces[0].uri, "/slow");
    }
    #[tokio::test]
    async fn metrics_route_returns_an_array_for_a_single_module() {
        let metrics = Arc::new(TraceMetrics::new(4, 8));
        metrics.set_enabled(true);
        metrics.observe(Some("hello"), 200, 4, None, 100);
        let response = trace_metrics_router(metrics)
            .oneshot(
                Request::get("/platform/traces/metrics?moduleId=hello")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let snapshots: Vec<ModuleMetricsSnapshot> = serde_json::from_slice(&body).unwrap();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].module_id, "hello");
    }
    #[test]
    fn console_initial_events_follow_the_protean_stream_order() {
        let traces = TraceStore::new(4);
        let metrics = TraceMetrics::new(4, 8);
        let modules = vec![ModuleStatus::from_record(
            Source
                .module(&ModuleId::parse("hello").unwrap())
                .unwrap()
                .unwrap(),
            None,
            None,
            protrus_core::IN_PROCESS_MODE.into(),
            vec![],
        )];
        let events = console_initial_events(
            &traces,
            &metrics,
            modules,
            10_000,
            1_000,
            &ConsoleStreamSettings::default(),
        );
        assert_eq!(
            events.iter().map(|event| event.name).collect::<Vec<_>>(),
            ["ready", "trace", "metrics", "modules", "summary"]
        );
        assert_eq!(
            events[0].data,
            serde_json::json!({
                "platform": "protrus",
                "platformVersion": env!("CARGO_PKG_VERSION"),
                "tracesEnabled": true,
                "metricsEnabled": false,
                "buffered": 0,
                "tickMs": 1000,
                "capacity": 4,
            })
        );
        assert_eq!(events[3].data[0]["id"], "hello");
        assert_eq!(events[4].data["activeModules"], 1);
    }
    fn record_console_trace(store: &TraceStore, epoch_millis: u64) {
        store.record(protrus_observe::TraceInput {
            epoch_millis,
            method: "GET".into(),
            uri: "/hello".into(),
            pattern: None,
            module_id: Some("hello".into()),
            status: 200,
            latency_ms: 1,
            error: None,
            trace_id: None,
        });
    }
    #[test]
    fn console_ready_counts_replayed_rows_not_the_ring() {
        let traces = TraceStore::new(300);
        for epoch in 0..250 {
            record_console_trace(&traces, epoch);
        }
        let events = console_initial_events(
            &traces,
            &TraceMetrics::new(4, 8),
            vec![],
            10_000,
            1_000,
            &ConsoleStreamSettings::default(),
        );
        assert_eq!(events[0].data["buffered"], 200);
        assert_eq!(events[1].data.as_array().unwrap().len(), 200);
        assert_eq!(events[0].data["capacity"], 300);
    }
    #[test]
    fn console_ready_reports_the_effective_tick_and_metrics_flag() {
        let settings = ConsoleStreamSettings {
            tick: Duration::from_millis(100),
        };
        let (traces, metrics) = (TraceStore::new(4), TraceMetrics::new(4, 8));
        traces.set_enabled(false);
        metrics.set_enabled(true);
        let events = console_initial_events(&traces, &metrics, vec![], 10_000, 1_000, &settings);
        assert_eq!(events[0].data["tickMs"], 250);
        assert_eq!(events[0].data["tracesEnabled"], false);
        assert_eq!(events[0].data["metricsEnabled"], false, "effective, not the raw switch");
        traces.set_enabled(true);
        let events = console_initial_events(&traces, &metrics, vec![], 10_000, 1_000, &settings);
        assert_eq!(events[0].data["metricsEnabled"], true);
    }
    #[tokio::test]
    async fn console_stream_reads_a_fresh_snapshot_per_connection() {
        let traces = Arc::new(TraceStore::new(8));
        let hub = ConsoleStreamHub::start(
            traces.clone(),
            Arc::new(TraceMetrics::new(4, 8)),
            Arc::new(Source),
            || 10_000,
            ConsoleStreamSettings::default(),
        );
        let (first, _) = hub.subscribe();
        assert_eq!(first[0].data["buffered"], 0);
        record_console_trace(&traces, 9_000);
        traces.set_capacity(6);
        let (second, _) = hub.subscribe();
        assert_eq!(second[0].data["buffered"], 1);
        assert_eq!(second[0].data["capacity"], 6);
        assert_eq!(second[1].data[0]["uri"], "/hello");
        assert_eq!(second[4].data["windowMs"], 60_000);
        hub.set_summary_window_ms(5_000);
        let (third, _) = hub.subscribe();
        assert_eq!(third[4].data["windowMs"], 5_000);
    }
    #[tokio::test]
    async fn the_correlation_id_reaches_the_response_problems_and_traces() {
        let hub = Arc::new(ConsoleStreamHub::start(
            Arc::new(TraceStore::new(8)),
            Arc::new(TraceMetrics::new(4, 8)),
            Arc::new(Source),
            || 10_000,
            ConsoleStreamSettings::default(),
        ));
        let app = with_correlation_id(with_trace_surface(
            router_with_mcp(Arc::new(Source), true),
            hub.clone(),
        ));
        let read = |response: Response| async move {
            let id = response.headers()[REQUEST_ID_HEADER].to_str().unwrap().to_owned();
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            (id, serde_json::from_slice::<Value>(&body).unwrap())
        };

        // A supplied id is carried through trimmed, echoed, and added to the REST problem.
        let response = app
            .clone()
            .oneshot(
                Request::get("/platform/modules/missing")
                    .header(REQUEST_ID_HEADER, " req-9 ")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let (id, problem) = read(response).await;
        assert_eq!((id.as_str(), &problem["traceId"]), ("req-9", &json!("req-9")));

        // Without one (or with a blank one) a UUID is generated and used the same way everywhere.
        let response = app
            .clone()
            .oneshot(
                Request::post("/platform/modules/gated/approve?approver=reviewer")
                    .header(REQUEST_ID_HEADER, "  ")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let (generated, problem) = read(response).await;
        assert!(uuid::Uuid::parse_str(&generated).is_ok(), "{generated}");
        assert_eq!(problem["traceId"], json!(generated));
        let traces = hub.traces().after(0);
        assert_eq!(
            traces.iter().map(|trace| trace.trace_id.as_deref()).collect::<Vec<_>>(),
            [Some("req-9"), Some(generated.as_str())]
        );

        // MCP problems carry it too: a tool error's `_meta` problem and a protocol error's data.
        let mcp = |body: Value| {
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .header(REQUEST_ID_HEADER, "mcp-1")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        let call = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "protean.approve_module", "arguments": {"id": "gated", "approver": "reviewer"}
        }});
        let (_, tool) = read(app.clone().oneshot(mcp(call)).await.unwrap()).await;
        assert_eq!(tool["result"]["_meta"][MCP_PROBLEM_META_KEY]["traceId"], "mcp-1");
        let call = json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
            "name": "protean.get_module", "arguments": {}
        }});
        let (_, protocol) = read(app.clone().oneshot(mcp(call)).await.unwrap()).await;
        assert_eq!(protocol["error"]["data"]["code"], "INVALID_ARGUMENT");
        assert_eq!(protocol["error"]["data"]["traceId"], "mcp-1");

        // A problem built outside a correlated request names no trace.
        assert!(with_trace_id(json!({"code": "X"})).get("traceId").is_none());
    }
    #[tokio::test]
    async fn trace_surface_records_requests_but_not_itself() {
        let hub = Arc::new(ConsoleStreamHub::start(
            Arc::new(TraceStore::new(8)),
            Arc::new(TraceMetrics::new(4, 8)),
            Arc::new(Source),
            || 10_000,
            ConsoleStreamSettings::default(),
        ));
        hub.metrics().set_enabled(true);
        let app = with_trace_surface(router(Arc::new(Source)), hub.clone());
        let get = |uri: &str| Request::get(uri).body(Body::empty()).unwrap();
        let response = app
            .clone()
            .oneshot(
                Request::get("/platform/modules/hello")
                    .header("x-request-id", " req-1 ")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        app.clone().oneshot(get("/platform/traces")).await.unwrap();
        app.clone().oneshot(get("/platform/traces/metrics")).await.unwrap();

        let traces = hub.traces().after(0);
        assert_eq!(traces.len(), 1, "the trace surface is not recorded: {traces:?}");
        assert_eq!(traces[0].uri, "/platform/modules/hello");
        assert_eq!(traces[0].pattern.as_deref(), Some("/platform/modules/{module_id}"));
        assert_eq!(traces[0].module_id, None);
        assert_eq!(traces[0].trace_id.as_deref(), Some("req-1"));
        assert_eq!(hub.metrics().snapshots()[0].module_id, "(platform)");

        let (status, body) = send(app.clone(), get("/platform/traces?limit=5")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body[0]["uri"], "/platform/modules/hello");

        hub.traces().set_enabled(false);
        app.clone().oneshot(get("/platform/modules")).await.unwrap();
        assert_eq!(hub.traces().after(0).len(), 1, "trace.enabled off records nothing");
    }
    fn config_service_with_bound_approval() -> (
        Arc<protrus_config::ConfigService>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        use std::sync::atomic::{AtomicBool, Ordering};
        let mut registry = protrus_config::ConfigRegistry::protean();
        let flag = Arc::new(AtomicBool::new(false));
        let (get, set) = (flag.clone(), flag.clone());
        registry
            .bind(
                "gate.approval.required",
                Arc::new(protrus_config::FnCell {
                    get: move || json!(get.load(Ordering::SeqCst)),
                    set: move |value: &Value| {
                        set.store(value.as_bool().unwrap(), Ordering::SeqCst)
                    },
                }),
            )
            .unwrap();
        (Arc::new(protrus_config::ConfigService::new(registry)), flag)
    }
    async fn send(router: Router, request: Request<Body>) -> (StatusCode, Value) {
        let response = router.oneshot(request).await.unwrap();
        let status = response.status();
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        (status, serde_json::from_slice(&body).unwrap())
    }
    fn patch(body: &str) -> Request<Body> {
        Request::patch("/platform/config")
            .header("content-type", "application/json")
            .body(Body::from(body.to_owned()))
            .unwrap()
    }
    #[tokio::test]
    async fn config_routes_list_get_and_reject_unknown_keys_like_protean() {
        let (service, _) = config_service_with_bound_approval();
        let router = config_router(service, Arc::new(PermissiveControlAuthorizer));
        let (status, list) = send(
            router.clone(),
            Request::get("/platform/config").body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list.as_array().unwrap().len(), 64);

        let (status, entry) = send(
            router.clone(),
            Request::get("/platform/config/protean.gate.approval.required")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            entry,
            json!({"key": "gate.approval.required", "value": false, "tier": "LIVE", "liveApplicable": true})
        );

        let (status, problem) = send(
            router,
            Request::get("/platform/config/trace.nope").body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(problem["code"], "INVALID_ARGUMENT");
        assert_eq!(problem["key"], "trace.nope");
    }
    #[tokio::test]
    async fn config_patch_applies_atomically_and_requires_authorization() {
        struct DenyConfigure;
        impl ControlAuthorizer for DenyConfigure {
            fn authorize(
                &self,
                _: Option<&AuthenticatedPrincipal>,
                action: ControlAction,
                _: Option<&str>,
            ) -> Result<(), String> {
                if action == ControlAction::Configure {
                    Err("config changes need an operator".into())
                } else {
                    Ok(())
                }
            }
        }
        let (service, flag) = config_service_with_bound_approval();
        let (status, problem) = send(
            config_router(service.clone(), Arc::new(DenyConfigure)),
            patch(r#"{"gate.approval.required": true}"#),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(problem["code"], "FORBIDDEN");
        assert!(!flag.load(std::sync::atomic::Ordering::SeqCst));

        let router = config_router(service, Arc::new(PermissiveControlAuthorizer));
        let (status, result) = send(
            router.clone(),
            patch(r#"{"gate.approval.required": true, "trace.nope": 0}"#),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(result["applied"], false);
        assert_eq!(result["outcomes"][0]["outcome"], "NOT_APPLIED_BATCH_ABORTED");
        assert!(!flag.load(std::sync::atomic::Ordering::SeqCst));

        let (status, result) = send(router, patch(r#"{"gate.approval.required": true}"#)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["outcomes"][0]["outcome"], "APPLIED_LIVE");
        assert!(flag.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// A scope service with fixed answers: `tenant-a` is known, `boom` fails inside the provisioner.
    struct Scopes;
    impl ScopeAdminSource for Scopes {
        fn list(&self) -> Result<Vec<ScopeView>, ScopeError> {
            Ok(vec![self.get("tenant-a")?.unwrap()])
        }
        fn get(&self, name: &str) -> Result<Option<ScopeView>, ScopeError> {
            Ok((name == "tenant-a").then(|| ScopeView {
                name: name.into(),
                state: ScopeState::Active,
                dialect_id: Some("postgresql".into()),
                modules: 2,
            }))
        }
        fn create(&self, name: &str) -> Result<ScopeView, ScopeError> {
            if name.trim().is_empty() {
                return Err(ScopeError::InvalidArgument("scope name must not be blank".into()));
            }
            Ok(ScopeView {
                name: name.into(),
                state: ScopeState::Active,
                dialect_id: Some("postgresql".into()),
                modules: 0,
            })
        }
        fn close(&self, name: &str) -> Result<ScopeView, ScopeError> {
            let mut view = self
                .get(name)?
                .ok_or_else(|| ScopeError::InvalidArgument(format!("unknown scope '{name}'")))?;
            view.state = ScopeState::Closed;
            Ok(view)
        }
        fn open(&self, name: &str) -> Result<ScopeView, ScopeError> {
            self.get(name)?
                .ok_or_else(|| ScopeError::InvalidArgument(format!("unknown scope '{name}'")))
        }
        fn detach(&self, name: &str) -> Result<ScopeView, ScopeError> {
            if name == "boom" {
                return Err(ScopeError::Internal("admin DB connection refused".into()));
            }
            let mut view = self.open(name)?;
            view.state = ScopeState::Detached;
            view.modules = 0;
            Ok(view)
        }
        fn destroy(&self, name: &str, confirm: Option<&str>) -> Result<(), ScopeError> {
            self.open(name)?;
            if confirm != Some(name) {
                return Err(ScopeError::StateConflict(format!(
                    "destroy confirmation mismatch: pass confirm='{name}' to acknowledge irreversible deletion of scope '{name}'"
                )));
            }
            Ok(())
        }
    }
    fn post_scope(path: &str, body: &str) -> Request<Body> {
        Request::post(path)
            .header("content-type", "application/json")
            .body(Body::from(body.to_owned()))
            .unwrap()
    }
    #[tokio::test]
    async fn scope_rest_contract() {
        let app = || scope_router(Arc::new(Scopes), Arc::new(PermissiveControlAuthorizer));
        let tenant = json!({"name": "tenant-a", "state": "ACTIVE", "dialectId": "postgresql", "modules": 2});

        let (status, list) = send(app(), Request::get("/platform/scopes").body(Body::empty()).unwrap()).await;
        assert_eq!((status, list), (StatusCode::OK, json!([tenant])));
        let (status, found) = send(app(), Request::get("/platform/scopes/tenant-a").body(Body::empty()).unwrap()).await;
        assert_eq!((status, found), (StatusCode::OK, tenant));
        let missing = app()
            .oneshot(Request::get("/platform/scopes/missing").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        let body = http_body_util::BodyExt::collect(missing.into_body()).await.unwrap().to_bytes();
        assert!(body.is_empty());

        let created = app().oneshot(post_scope("/platform/scopes", r#"{"name":"tenant-b"}"#)).await.unwrap();
        assert_eq!(created.status(), StatusCode::CREATED);
        assert_eq!(created.headers()[LOCATION], "/platform/scopes/tenant-b");
        let (status, blank) = send(app(), post_scope("/platform/scopes", r#"{"name":null}"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            blank,
            json!({"type": "urn:protean:error:invalid-argument", "title": "Invalid argument", "status": 400,
                   "code": "INVALID_ARGUMENT", "detail": "scope name must not be blank"})
        );

        let (status, closed) = send(app(), post_scope("/platform/scopes/tenant-a/close", "")).await;
        assert_eq!((status, &closed["state"]), (StatusCode::OK, &json!("CLOSED")));
        let (status, unknown) = send(app(), post_scope("/platform/scopes/ghost/open", "")).await;
        assert_eq!((status, &unknown["detail"]), (StatusCode::BAD_REQUEST, &json!("unknown scope 'ghost'")));
        let (status, failed) = send(app(), post_scope("/platform/scopes/boom/detach", "")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!((&failed["code"], &failed["status"]), (&json!("INTERNAL_ERROR"), &json!(500)));

        let (status, unconfirmed) = send(app(), post_scope("/platform/scopes/tenant-a/destroy", "")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            unconfirmed["detail"],
            "Required request parameter 'confirm' for method parameter type String is not present"
        );
        let (status, mismatch) =
            send(app(), post_scope("/platform/scopes/tenant-a/destroy?confirm=tenant-b", "")).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            (&mismatch["code"], &mismatch["title"]),
            (&json!("STATE_CONFLICT"), &json!("State conflict"))
        );
        let (status, destroyed) =
            send(app(), post_scope("/platform/scopes/tenant-a/destroy?confirm=tenant-a", "")).await;
        assert_eq!((status, destroyed), (StatusCode::OK, json!({"name": "tenant-a", "destroyed": true})));
    }
    #[tokio::test]
    async fn scope_rest_changes_are_authorized_and_reads_are_not() {
        let authorizer = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let app = || scope_router(Arc::new(Scopes), authorizer.clone());
        let (status, _) = send(app(), Request::get("/platform/scopes").body(Body::empty()).unwrap()).await;
        assert_eq!(status, StatusCode::OK);
        for (request, action) in [
            (post_scope("/platform/scopes", r#"{"name":"tenant-b"}"#), ControlAction::ManageScope),
            (post_scope("/platform/scopes/tenant-a/close", ""), ControlAction::ManageScope),
            (post_scope("/platform/scopes/tenant-a/open", ""), ControlAction::ManageScope),
            (post_scope("/platform/scopes/tenant-a/detach", ""), ControlAction::DetachScope),
            (post_scope("/platform/scopes/tenant-a/destroy?confirm=tenant-a", ""), ControlAction::DestroyScope),
        ] {
            let (status, problem) = send(app(), request).await;
            assert_eq!((status, &problem["code"]), (StatusCode::FORBIDDEN, &json!("FORBIDDEN")));
            assert_eq!(authorizer.0.lock().unwrap().pop(), Some((None, action, None)));
        }
        assert!(authorizer.0.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn mcp_scope_tools_follow_protean_scope_tools() {
        let without = || router_with_mcp(Arc::new(Source), true);
        let with = || {
            with_scopes(
                router_with_mcp(Arc::new(Source), true),
                Arc::new(Scopes),
                Arc::new(PermissiveControlAuthorizer),
            )
        };
        let (_, listed) = send(
            without(),
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#))
                .unwrap(),
        )
        .await;
        let tools = listed["result"]["tools"].as_array().unwrap();
        let tool = |name: &str| tools.iter().find(|tool| tool["name"] == name).unwrap().clone();
        assert_eq!(
            tool("protean.scope_list")["annotations"],
            json!({"readOnlyHint": true, "idempotentHint": true, "openWorldHint": false})
        );
        assert_eq!(tool("protean.scope_destroy")["inputSchema"]["required"], json!(["name", "confirm"]));
        assert_eq!(tool("protean.scope_destroy")["annotations"]["destructiveHint"], true);
        assert_eq!(tool("protean.scope_detach")["annotations"]["destructiveHint"], false);

        // The argument contract comes before the auto-provision gate.
        for arguments in [json!({}), json!({"name": null}), json!({"name": "  "})] {
            let (_, missing) = send(without(), mcp_call("protean.scope_get", arguments)).await;
            assert_eq!(missing["result"]["isError"], true);
            assert_eq!(missing["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "INVALID_ARGUMENT");
            assert_eq!(missing["result"]["content"][0]["text"], "[INVALID_ARGUMENT] 'name' is required");
        }
        let (_, off) = send(without(), mcp_call("protean.scope_list", json!({}))).await;
        assert_eq!(off["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "STATE_CONFLICT");
        assert_eq!(
            off["result"]["content"][0]["text"],
            "[STATE_CONFLICT] scope tools require worker.db.auto-provision=true — auto-provision is disabled, so there are no scopes to manage"
        );

        let (_, list) = send(with(), mcp_call("protean.scope_list", json!({}))).await;
        assert_eq!(list["result"]["content"][0]["text"], "Known scopes: 1");
        assert_eq!(list["result"]["structuredContent"]["scopes"][0]["dialectId"], "postgresql");
        let (_, found) = send(with(), mcp_call("protean.scope_get", json!({"name": "tenant-a"}))).await;
        assert_eq!(found["result"]["content"][0]["text"], "Scope tenant-a (ACTIVE)");
        assert_eq!(found["result"]["structuredContent"]["modules"], 2);
        // Service failures are code-less isError text.
        let (_, unknown) = send(with(), mcp_call("protean.scope_get", json!({"name": "ghost"}))).await;
        assert_eq!(
            unknown["result"],
            json!({"content": [{"type": "text", "text": "unknown scope 'ghost'"}], "isError": true})
        );
        // A non-text name passes the field check but reads as blank text.
        let (_, object) = send(with(), mcp_call("protean.scope_get", json!({"name": {}}))).await;
        assert_eq!(object["result"]["content"][0]["text"], "'name' is required");
        assert!(object["result"].get("structuredContent").is_none());

        let (_, created) = send(with(), mcp_call("protean.scope_create", json!({"name": "tenant-b"}))).await;
        assert_eq!(created["result"]["content"][0]["text"], "Scope tenant-b created/opened (ACTIVE)");
        let (_, closed) = send(with(), mcp_call("protean.scope_close", json!({"name": "tenant-a"}))).await;
        assert_eq!(closed["result"]["content"][0]["text"], "Scope tenant-a closed (new deploys rejected)");
        let (_, detached) = send(with(), mcp_call("protean.scope_detach", json!({"name": "tenant-a"}))).await;
        assert_eq!(detached["result"]["content"][0]["text"], "Scope tenant-a detached (data retained)");
        let (_, unconfirmed) = send(with(), mcp_call("protean.scope_destroy", json!({"name": "tenant-a"}))).await;
        assert_eq!(unconfirmed["result"]["content"][0]["text"], "[INVALID_ARGUMENT] 'confirm' is required");
        let (_, mismatch) = send(
            with(),
            mcp_call("protean.scope_destroy", json!({"name": "tenant-a", "confirm": "tenant-b"})),
        )
        .await;
        assert_eq!(mismatch["result"]["isError"], true);
        assert!(mismatch["result"].get("structuredContent").is_none());
        let (_, destroyed) = send(
            with(),
            mcp_call("protean.scope_destroy", json!({"name": "tenant-a", "confirm": "tenant-a"})),
        )
        .await;
        assert_eq!(
            destroyed["result"]["content"][0]["text"],
            "Scope tenant-a destroyed (database dropped, irreversible)"
        );
        assert_eq!(destroyed["result"]["structuredContent"], json!({"name": "tenant-a", "destroyed": true}));
    }
    #[tokio::test]
    async fn scope_tools_authorize_with_java_action_names() {
        let authorizer = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let app = || router_with_mcp_and_authorizer(Arc::new(Source), true, authorizer.clone());
        for (tool, action, java_action) in [
            ("protean.scope_list", ControlAction::Read, "READ"),
            ("protean.scope_get", ControlAction::Read, "READ"),
            ("protean.scope_create", ControlAction::ManageScope, "CUSTOM"),
            ("protean.scope_open", ControlAction::ManageScope, "CUSTOM"),
            ("protean.scope_close", ControlAction::ManageScope, "CUSTOM"),
            ("protean.scope_detach", ControlAction::DetachScope, "DELETE"),
            ("protean.scope_destroy", ControlAction::DestroyScope, "DELETE"),
        ] {
            // Authorization precedes the argument check, and an `id` is not a target module.
            let (_, denied) = send(app(), mcp_call(tool, json!({"id": "hello"}))).await;
            assert_eq!(denied["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "PERMISSION_DENIED", "{tool}");
            assert_eq!(denied["result"]["_meta"][MCP_PROBLEM_META_KEY]["action"], java_action, "{tool}");
            assert_eq!(authorizer.0.lock().unwrap().pop(), Some((None, action, None)), "{tool}");
        }
    }
    /// An in-memory shared-lib store: `conflict` collides, `boom` fails on I/O.
    struct Libs(std::sync::Mutex<SharedLibsView>);
    impl Libs {
        fn new() -> Self {
            Self(std::sync::Mutex::new(SharedLibsView {
                generation: 1,
                libs: vec![StoredLib {
                    name: "acme".into(),
                    version: "1.0.0".into(),
                    sha256: "aa".into(),
                    size: 3,
                    signer_key_id: None,
                    signature: None,
                }],
            }))
        }
    }
    impl SharedLibSource for Libs {
        fn view(&self) -> Result<SharedLibsView, SharedLibError> {
            Ok(self.0.lock().unwrap().clone())
        }
        fn get(&self, name: &str) -> Result<Option<StoredLib>, SharedLibError> {
            Ok(self.0.lock().unwrap().libs.iter().find(|lib| lib.name == name).cloned())
        }
        fn deploy(&self, bundle: Vec<IncomingLib>) -> Result<u64, SharedLibError> {
            let mut view = self.0.lock().unwrap();
            for lib in bundle {
                match lib.name.as_str() {
                    "conflict" => return Err(SharedLibError::coordinate_conflict(&lib.name, &lib.version)),
                    "boom" => return Err(SharedLibError::Internal("failed to persist shared lib: boom".into())),
                    _ => {}
                }
                view.libs.retain(|stored| stored.name != lib.name);
                view.libs.push(StoredLib {
                    sha256: format!("{}-bytes", lib.bytes.len()),
                    size: lib.bytes.len() as u64,
                    name: lib.name,
                    version: lib.version,
                    signer_key_id: lib.signer_key_id,
                    signature: lib.signature,
                });
            }
            view.generation += 1;
            Ok(view.generation)
        }
        fn remove(&self, name: &str) -> Result<u64, SharedLibError> {
            let mut view = self.0.lock().unwrap();
            let before = view.libs.len();
            view.libs.retain(|lib| lib.name != name);
            if view.libs.len() == before {
                return Err(SharedLibError::not_found(name));
            }
            view.generation += 1;
            Ok(view.generation)
        }
    }
    /// A multipart upload with the given `(field, value)` text fields and `file` parts.
    fn upload(fields: &[(&str, &str)], files: &[&[u8]]) -> Request<Body> {
        let mut body = Vec::new();
        for (field, value) in fields {
            body.extend(format!("--X\r\nContent-Disposition: form-data; name=\"{field}\"\r\n\r\n{value}\r\n").bytes());
        }
        for file in files {
            body.extend(b"--X\r\nContent-Disposition: form-data; name=\"file\"; filename=\"lib.wasm\"\r\nContent-Type: application/octet-stream\r\n\r\n");
            body.extend(*file);
            body.extend(b"\r\n");
        }
        body.extend(b"--X--\r\n");
        Request::post("/platform/shared-libs")
            .header("content-type", "multipart/form-data; boundary=X")
            .body(Body::from(body))
            .unwrap()
    }
    #[tokio::test]
    async fn shared_lib_rest_follows_protean_shared_lib_admin() {
        let store = Arc::new(Libs::new());
        let app = || shared_lib_router(store.clone(), Arc::new(PermissiveControlAuthorizer));
        let (status, listed) = send(app(), Request::get("/platform/shared-libs").body(Body::empty()).unwrap()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed,
            json!({"generation": 1, "libs": [{"name": "acme", "version": "1.0.0", "sha256": "aa", "size": 3, "signerKeyId": null, "signature": null}]})
        );
        let (status, found) = send(app(), Request::get("/platform/shared-libs/acme").body(Body::empty()).unwrap()).await;
        assert_eq!((status, &found["version"]), (StatusCode::OK, &json!("1.0.0")));
        let (status, missing) = send(app(), Request::get("/platform/shared-libs/nope").body(Body::empty()).unwrap()).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            missing,
            json!({"type": "urn:protean:error:shared-lib-not-found", "title": "Shared lib not found", "status": 404,
                   "code": "SHARED_LIB_NOT_FOUND", "detail": "shared lib not found: nope", "name": "nope"})
        );

        // A bundle with parallel fields; the optional signature fields ride along per lib.
        let (status, deployed) = send(
            app(),
            upload(
                &[("name", "widget"), ("name", "gizmo"), ("version", "1"), ("version", "2"),
                  ("signerKeyId", "k1"), ("signerKeyId", "k2"), ("signature", "s1"), ("signature", "s2")],
                &[b"wasm", b"lib"],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(deployed["generation"], 2);
        assert_eq!(deployed["libs"][1], json!({"name": "widget", "version": "1", "sha256": "4-bytes", "size": 4, "signerKeyId": "k1", "signature": "s1"}));
        assert_eq!(deployed["libs"][2]["signerKeyId"], "k2");

        for (request, detail) in [
            (upload(&[("version", "1")], &[b"a"]), "Required request parameter 'name' for method parameter type List is not present"),
            (upload(&[("name", "a"), ("version", "1")], &[]), "Required part 'file' is not present."),
            (upload(&[("name", "a"), ("name", "b"), ("version", "1")], &[b"a"]), "shared-lib deploy: name (2), version (1) and file (1) counts must match"),
            (upload(&[("name", "a"), ("version", "1"), ("signature", "s"), ("signature", "t")], &[b"a"]), "shared-lib deploy: signature (2) must be parallel to file (1)"),
        ] {
            let (status, problem) = send(app(), request).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{detail}");
            assert_eq!((&problem["code"], &problem["detail"]), (&json!("INVALID_ARGUMENT"), &json!(detail)));
        }
        let (status, conflict) = send(app(), upload(&[("name", "conflict"), ("version", "1")], &[b"a"])).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!((&conflict["name"], &conflict["version"]), (&json!("conflict"), &json!("1")));
        let (status, failed) = send(app(), upload(&[("name", "boom"), ("version", "1")], &[b"a"])).await;
        assert_eq!((status, &failed["code"]), (StatusCode::INTERNAL_SERVER_ERROR, &json!("INTERNAL_ERROR")));

        let removed = app()
            .oneshot(Request::delete("/platform/shared-libs/acme").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(removed.status(), StatusCode::NO_CONTENT);
        let (status, gone) = send(app(), Request::delete("/platform/shared-libs/acme").body(Body::empty()).unwrap()).await;
        assert_eq!((status, &gone["code"]), (StatusCode::NOT_FOUND, &json!("SHARED_LIB_NOT_FOUND")));
    }
    #[tokio::test]
    async fn shared_lib_rest_changes_are_authorized_and_reads_are_not() {
        let authorizer = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let app = || shared_lib_router(Arc::new(Libs::new()), authorizer.clone());
        for path in ["/platform/shared-libs", "/platform/shared-libs/acme"] {
            let (status, _) = send(app(), Request::get(path).body(Body::empty()).unwrap()).await;
            assert_eq!(status, StatusCode::OK);
        }
        for (request, action) in [
            (upload(&[("name", "a"), ("version", "1")], &[b"a"]), ControlAction::DeploySharedLib),
            (Request::delete("/platform/shared-libs/acme").body(Body::empty()).unwrap(), ControlAction::RemoveSharedLib),
        ] {
            let (status, problem) = send(app(), request).await;
            assert_eq!((status, &problem["code"]), (StatusCode::FORBIDDEN, &json!("FORBIDDEN")));
            assert_eq!(authorizer.0.lock().unwrap().pop(), Some((None, action, None)));
        }
        assert!(authorizer.0.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn mcp_shared_lib_tools_follow_protean_shared_lib_tools() {
        let store = Arc::new(Libs::new());
        let without = || router_with_mcp(Arc::new(Source), true);
        let with = || {
            with_shared_libs(
                router_with_mcp(Arc::new(Source), true),
                store.clone(),
                Arc::new(PermissiveControlAuthorizer),
            )
        };
        let (_, listed) = send(
            without(),
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#))
                .unwrap(),
        )
        .await;
        let tools = listed["result"]["tools"].as_array().unwrap();
        let tool = |name: &str| tools.iter().find(|tool| tool["name"] == name).unwrap().clone();
        assert_eq!(tool("protean.deploy_shared_lib")["inputSchema"]["required"], json!(["name", "version", "bytesBase64"]));
        assert_eq!(
            tool("protean.deploy_shared_lib")["annotations"],
            json!({"readOnlyHint": false, "destructiveHint": false, "idempotentHint": false, "openWorldHint": false})
        );
        assert_eq!(tool("protean.remove_shared_lib")["annotations"]["destructiveHint"], true);
        assert_eq!(tool("protean.get_shared_lib")["outputSchema"]["required"], json!(["name", "version", "sha256", "size"]));
        assert_eq!(tool("protean.list_shared_libs")["outputSchema"]["required"], json!(["generation", "libs"]));
        let (_, off) = send(without(), mcp_call("protean.list_shared_libs", json!({}))).await;
        assert_eq!(off["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "STATE_CONFLICT");

        let (_, list) = send(with(), mcp_call("protean.list_shared_libs", json!({}))).await;
        assert_eq!(list["result"]["content"][0]["text"], "Shared libs: 1 (generation 1)");
        assert_eq!(list["result"]["structuredContent"]["libs"][0]["name"], "acme");
        let (_, found) = send(with(), mcp_call("protean.get_shared_lib", json!({"name": "acme"}))).await;
        assert_eq!(found["result"]["content"][0]["text"], "Shared lib acme");
        assert_eq!(found["result"]["structuredContent"]["sha256"], "aa");
        let (_, absent) = send(with(), mcp_call("protean.get_shared_lib", json!({"name": "nope"}))).await;
        assert_eq!(
            absent["result"],
            json!({"content": [{"type": "text", "text": "[SHARED_LIB_NOT_FOUND] shared lib not found: nope"}],
                   "isError": true,
                   "_meta": {MCP_PROBLEM_META_KEY: {"type": "urn:protean:error:shared-lib-not-found",
                       "title": "Shared lib not found", "detail": "shared lib not found: nope",
                       "code": "SHARED_LIB_NOT_FOUND", "name": "nope"}}})
        );
        // `ToolArgs.require` and the Base64 check are protocol errors.
        for (tool, arguments, message) in [
            ("protean.get_shared_lib", json!({"name": " "}), "get_shared_lib: name is required"),
            ("protean.remove_shared_lib", json!({}), "remove_shared_lib: name is required"),
            ("protean.deploy_shared_lib", json!({"name": "gizmo", "bytesBase64": "AA"}), "deploy_shared_lib: version is required"),
            ("protean.deploy_shared_lib", json!({"name": "gizmo", "version": "1", "bytesBase64": "not base64!"}), "deploy_shared_lib: bytesBase64 is not valid Base64"),
        ] {
            let (_, error) = send(with(), mcp_call(tool, arguments)).await;
            assert_eq!(error["error"]["code"], -32602, "{message}");
            assert_eq!(error["error"]["message"], format!("[INVALID_ARGUMENT] {message}"));
        }

        // Unpadded Base64 decodes as Java's decoder does; numbers read as text.
        let (_, deployed) = send(
            with(),
            mcp_call("protean.deploy_shared_lib", json!({"name": "gizmo", "version": "2.1.0", "bytesBase64": "d2FzbQ", "signerKeyId": 7, "signature": null})),
        )
        .await;
        assert_eq!(deployed["result"]["content"][0]["text"], "Shared lib gizmo 2.1.0 stored → generation 2");
        assert_eq!(deployed["result"]["structuredContent"]["libs"][1]["size"], 4);
        assert_eq!(deployed["result"]["structuredContent"]["libs"][1]["signerKeyId"], "7");
        assert_eq!(deployed["result"]["structuredContent"]["libs"][1]["signature"], Value::Null);
        let (_, conflict) = send(
            with(),
            mcp_call("protean.deploy_shared_lib", json!({"name": "conflict", "version": "1", "bytesBase64": "AA=="})),
        )
        .await;
        assert_eq!(conflict["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "STATE_CONFLICT");
        assert_eq!(conflict["result"]["_meta"][MCP_PROBLEM_META_KEY]["version"], "1");
        let (_, failed) = send(
            with(),
            mcp_call("protean.deploy_shared_lib", json!({"name": "boom", "version": "1", "bytesBase64": "AA=="})),
        )
        .await;
        assert_eq!(
            failed["result"],
            json!({"content": [{"type": "text", "text": "failed to persist shared lib: boom"}], "isError": true})
        );
        let (_, removed) = send(with(), mcp_call("protean.remove_shared_lib", json!({"name": "acme"}))).await;
        assert_eq!(removed["result"]["content"][0]["text"], "Shared lib acme removed → generation 3");
        assert_eq!(removed["result"]["structuredContent"]["libs"].as_array().unwrap().len(), 1);
        let (_, again) = send(with(), mcp_call("protean.remove_shared_lib", json!({"name": "acme"}))).await;
        assert_eq!(again["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "SHARED_LIB_NOT_FOUND");
    }
    #[tokio::test]
    async fn shared_lib_tools_authorize_with_java_action_names() {
        let authorizer = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let app = || router_with_mcp_and_authorizer(Arc::new(Source), true, authorizer.clone());
        for (tool, action, java_action) in [
            ("protean.list_shared_libs", ControlAction::Read, "READ"),
            ("protean.get_shared_lib", ControlAction::Read, "READ"),
            ("protean.deploy_shared_lib", ControlAction::DeploySharedLib, "CUSTOM"),
            ("protean.remove_shared_lib", ControlAction::RemoveSharedLib, "CUSTOM"),
        ] {
            // Authorization precedes the argument check; the tools keep `McpTool`'s default
            // target, the `id` argument.
            let (_, denied) = send(app(), mcp_call(tool, json!({"id": "hello"}))).await;
            assert_eq!(denied["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "PERMISSION_DENIED", "{tool}");
            assert_eq!(denied["result"]["_meta"][MCP_PROBLEM_META_KEY]["action"], java_action, "{tool}");
            assert_eq!(
                authorizer.0.lock().unwrap().pop(),
                Some((None, action, Some("hello".into()))),
                "{tool}"
            );
        }
    }
    fn rpc(method: &str, params: Value) -> Request<Body> {
        Request::post("/platform/mcp")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string(),
            ))
            .unwrap()
    }
    #[tokio::test]
    async fn mcp_initialize_advertises_protean_dispatcher_capabilities() {
        let (_, initialized) = send(router_with_mcp(Arc::new(Source), true), rpc("initialize", json!({}))).await;
        assert_eq!(
            initialized["result"]["capabilities"],
            json!({"tools": {"listChanged": true}, "resources": {"subscribe": true}, "prompts": {}, "logging": {}, "completions": {}})
        );
    }
    #[tokio::test]
    async fn mcp_lists_page_with_an_opaque_offset_cursor() {
        let store = Arc::new(McpSessionStore::default());
        let app = || router_with_mcp_session_store(Arc::new(Source), store.clone(), Arc::new(PermissiveControlAuthorizer));
        let names = |result: &Value| -> Vec<String> {
            result["tools"].as_array().unwrap().iter().map(|tool| tool["name"].as_str().unwrap().to_owned()).collect()
        };
        let (_, everything) = send(app(), rpc("tools/list", json!({}))).await;
        let all = names(&everything["result"]);
        assert!(everything["result"].get("nextCursor").is_none(), "one page under the default size");

        store.set_page_size(0);
        store.set_page_size(5);
        let (mut seen, mut cursor, mut pages) = (Vec::new(), None::<String>, 0);
        loop {
            let params = cursor.as_ref().map_or_else(|| json!({}), |cursor| json!({"cursor": cursor}));
            let (_, page) = send(app(), rpc("tools/list", params)).await;
            assert!(names(&page["result"]).len() <= 5);
            seen.extend(names(&page["result"]));
            pages += 1;
            match page["result"]["nextCursor"].as_str() {
                Some(next) => cursor = Some(next.to_owned()),
                None => break,
            }
        }
        assert_eq!(seen, all);
        assert_eq!(pages, all.len().div_ceil(5));
        // Java's cursor is the URL-safe, unpadded Base64 of the decimal offset.
        let (_, second) = send(app(), rpc("tools/list", json!({}))).await;
        assert_eq!(second["result"]["nextCursor"], "NQ");
        // An offset past the end is an empty last page.
        let (_, past) = send(app(), rpc("tools/list", json!({"cursor": "OTk5"}))).await;
        assert_eq!(past["result"], json!({"tools": []}));
        for cursor in [json!("!!!not-base64!!!"), json!("LTE"), json!("YWJj"), json!(5)] {
            let (_, invalid) = send(app(), rpc("tools/list", json!({"cursor": cursor}))).await;
            assert_eq!(invalid["error"]["code"], -32602, "{cursor}");
            assert_eq!(invalid["error"]["message"], "[INVALID_ARGUMENT] invalid cursor");
        }
        // Every list is paged, resources and prompts included.
        store.set_page_size(1);
        let (_, templates) = send(app(), rpc("resources/templates/list", json!({}))).await;
        assert_eq!(templates["result"]["resourceTemplates"].as_array().unwrap().len(), 1);
        assert_eq!(templates["result"]["nextCursor"], "MQ");
        let (_, prompts) = send(app(), rpc("prompts/list", json!({}))).await;
        assert!(prompts["result"].get("nextCursor").is_none());
    }
    #[tokio::test]
    async fn mcp_logging_threshold_filters_broadcast_messages() {
        let store = Arc::new(McpSessionStore::default());
        let app = || router_with_mcp_session_store(Arc::new(Source), store.clone(), Arc::new(PermissiveControlAuthorizer));
        let session = store.create().await;
        let delivered = || async { store.open(&session, None, 0).await.unwrap().0 };
        assert_eq!(store.log_level(), McpLogLevel::Info);
        store.emit_log(McpLogLevel::Debug, Some("test"), json!({"m": "debug"})).await;
        store.emit_log(McpLogLevel::Warning, Some("test"), json!({"m": "warn"})).await;
        let events = delivered().await;
        assert_eq!(events.len(), 1, "INFO suppresses DEBUG");
        assert_eq!(
            events[0].1,
            json!({"jsonrpc": "2.0", "method": "notifications/message",
                   "params": {"level": "warning", "logger": "test", "data": {"m": "warn"}}})
        );

        let (_, set) = send(app(), rpc("logging/setLevel", json!({"level": "DEBUG"}))).await;
        assert_eq!(set["result"], json!({}));
        assert_eq!(store.log_level(), McpLogLevel::Debug);
        store.emit_log(McpLogLevel::Debug, None, Value::Null).await;
        let events = delivered().await;
        assert_eq!(events[1].1["params"], json!({"level": "debug", "data": null}));
        for (params, detail) in [(json!({"level": "verbose"}), "unknown log level: verbose"), (json!({}), "unknown log level: null")] {
            let (_, unknown) = send(app(), rpc("logging/setLevel", params)).await;
            assert_eq!(unknown["error"]["code"], -32602);
            assert_eq!(unknown["error"]["message"], format!("[INVALID_ARGUMENT] {detail}"));
        }
        assert_eq!(store.log_level(), McpLogLevel::Debug, "a rejected level keeps the threshold");
    }
    #[tokio::test]
    async fn mcp_resource_updates_reach_sessions_only_for_subscribed_uris() {
        let store = Arc::new(McpSessionStore::default());
        let app = || router_with_mcp_session_store(Arc::new(Source), store.clone(), Arc::new(PermissiveControlAuthorizer));
        let (first, second) = (store.create().await, store.create().await);
        store.notify_resource_updated("protean://modules").await;
        assert!(store.open(&first, None, 0).await.unwrap().0.is_empty(), "nothing before subscribing");

        let (_, subscribed) = send(app(), rpc("resources/subscribe", json!({"uri": "protean://modules"}))).await;
        assert_eq!(subscribed["result"], json!({}));
        store.notify_resource_updated("protean://modules").await;
        store.notify_resource_updated("protean://modules/other/versions").await;
        // Subscriptions are server-global: every session receives the update.
        for session in [&first, &second] {
            let events = store.open(session, None, 0).await.unwrap().0;
            assert_eq!(events.len(), 1);
            assert_eq!(
                events[0].1,
                json!({"jsonrpc": "2.0", "method": "notifications/resources/updated", "params": {"uri": "protean://modules"}})
            );
        }
        send(app(), rpc("resources/unsubscribe", json!({"uri": "protean://modules"}))).await;
        store.notify_resource_updated("protean://modules").await;
        assert_eq!(store.open(&first, None, 0).await.unwrap().0.len(), 1, "nothing after unsubscribing");
        for method in ["resources/subscribe", "resources/unsubscribe"] {
            let (_, missing) = send(app(), rpc(method, json!({"uri": null}))).await;
            assert_eq!(missing["error"]["message"], format!("[INVALID_ARGUMENT] {method}: uri required"));
        }
    }
    /// A consumer tool, as Java's `McpExtensionPointsTest` registers one.
    struct Echo(&'static str);
    impl McpTool for Echo {
        fn name(&self) -> String {
            self.0.into()
        }
        fn description(&self) -> String {
            "echoes its text".into()
        }
        fn input_schema(&self) -> Value {
            json!({"type": "object", "properties": {"text": {"type": "string"}}})
        }
        fn title(&self) -> Option<String> {
            Some("Echo".into())
        }
        fn call(&self, arguments: &Value, context: &McpCallContext) -> McpToolOutcome {
            match arguments.get("text").and_then(Value::as_str) {
                Some("boom") => McpToolOutcome::Failure("echo failed".into()),
                Some("bad") => McpToolOutcome::InvalidParams("echo: text is invalid".into()),
                Some("gate") => McpToolOutcome::Problem {
                    code: "STATE_CONFLICT".into(),
                    detail: "echo refused".into(),
                    extensions: json!({"text": "gate"}),
                },
                Some(text) => McpToolOutcome::structured(
                    format!("echo: {text}"),
                    json!({"text": text, "session": context.session_id}),
                ),
                None => McpToolOutcome::text("echo: nothing"),
            }
        }
    }
    #[tokio::test]
    async fn runtime_registered_tools_are_listed_called_and_announce_list_changes() {
        let store = Arc::new(McpSessionStore::default());
        let authorizer = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let app = || router_with_mcp_session_store(Arc::new(Source), store.clone(), Arc::new(PermissiveControlAuthorizer));
        let names = |listed: &Value| -> Vec<String> {
            listed["result"]["tools"].as_array().unwrap().iter().map(|tool| tool["name"].as_str().unwrap().to_owned()).collect()
        };
        let session = store.create().await;
        let (_, before) = send(app(), rpc("tools/list", json!({}))).await;

        store.register_tool(Arc::new(Echo("consumer.echo"))).await;
        let events = store.open(&session, None, 0).await.unwrap().0;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].1, json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}));
        let (_, listed) = send(app(), rpc("tools/list", json!({}))).await;
        assert_eq!(names(&listed).len(), names(&before).len() + 1);
        assert_eq!(
            listed["result"]["tools"].as_array().unwrap().last().unwrap(),
            &json!({"name": "consumer.echo", "title": "Echo", "description": "echoes its text",
                    "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}}})
        );

        let (_, echoed) = send(app(), mcp_call("consumer.echo", json!({"text": "hello"}))).await;
        assert_eq!(echoed["result"]["content"][0]["text"], "echo: hello");
        assert_eq!(echoed["result"]["structuredContent"], json!({"text": "hello", "session": null}));
        let (_, nothing) = send(app(), rpc("tools/call", json!({"name": "consumer.echo"}))).await;
        assert_eq!(nothing["result"], json!({"content": [{"type": "text", "text": "echo: nothing"}], "isError": false}));
        let (_, failed) = send(app(), mcp_call("consumer.echo", json!({"text": "boom"}))).await;
        assert_eq!(failed["result"], json!({"content": [{"type": "text", "text": "echo failed"}], "isError": true}));
        let (_, refused) = send(app(), mcp_call("consumer.echo", json!({"text": "gate"}))).await;
        assert_eq!(refused["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "STATE_CONFLICT");
        assert_eq!(refused["result"]["_meta"][MCP_PROBLEM_META_KEY]["text"], "gate");
        let (_, invalid) = send(app(), mcp_call("consumer.echo", json!({"text": "bad"}))).await;
        assert_eq!(invalid["error"]["message"], "[INVALID_ARGUMENT] echo: text is invalid");

        // A consumer tool is authorized as CUSTOM against the `id` argument, as Java's defaults.
        let denied_app = router_with_mcp_session_store(Arc::new(Source), store.clone(), authorizer.clone());
        let (_, denied) = send(denied_app, mcp_call("consumer.echo", json!({"id": "hello"}))).await;
        assert_eq!(denied["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "PERMISSION_DENIED");
        assert_eq!(denied["result"]["_meta"][MCP_PROBLEM_META_KEY]["action"], "CUSTOM");
        assert_eq!(denied["result"]["_meta"][MCP_PROBLEM_META_KEY]["tool"], "consumer.echo");
        assert_eq!(authorizer.0.lock().unwrap().pop(), Some((None, ControlAction::Custom, Some("hello".into()))));

        // A registered name replaces a built-in tool in place, as Java's name-keyed map does.
        store.register_tool(Arc::new(Echo("protean.get_module"))).await;
        let (_, replaced) = send(app(), rpc("tools/list", json!({}))).await;
        assert_eq!(names(&replaced), names(&listed));
        let (_, called) = send(app(), mcp_call("protean.get_module", json!({"text": "mine"}))).await;
        assert_eq!(called["result"]["content"][0]["text"], "echo: mine");

        store.unregister_tool("consumer.echo").await;
        store.unregister_tool("protean.get_module").await;
        store.unregister_tool("consumer.echo").await;
        assert_eq!(store.open(&session, None, 0).await.unwrap().0.len(), 4, "an absent name announces nothing");
        let (_, after) = send(app(), rpc("tools/list", json!({}))).await;
        assert_eq!(names(&after), names(&before));
        let (_, gone) = send(app(), mcp_call("consumer.echo", json!({}))).await;
        assert_eq!(gone["error"]["data"]["code"], "UNKNOWN_TOOL");
    }
    /// The `data:` payloads of an SSE body, in order.
    async fn sse_events(response: Response) -> (String, Vec<Value>) {
        let content_type = response.headers()["content-type"].to_str().unwrap().to_owned();
        let body = http_body_util::BodyExt::collect(response.into_body()).await.unwrap().to_bytes();
        let events = String::from_utf8(body.to_vec())
            .unwrap()
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .map(|data| serde_json::from_str(data).unwrap())
            .collect();
        (content_type, events)
    }
    fn deploy_envelope() -> Value {
        let mut record = Source.module(&ModuleId::parse("hello").unwrap()).unwrap().unwrap();
        record.revision = protrus_core::Revision(2);
        json!({
            "idempotency_key": "progress",
            "record": record,
            "routes": [{"method": "GET", "path": "/hello"}]
        })
    }
    #[test]
    fn a_gate_rejection_becomes_protean_gate_failed_and_other_failures_stay_codeless() {
        let rejected = ControlError::from(protrus_gate::DeploymentError::Gate(
            protrus_gate::GateRejection {
                gate: "policy",
                reason: "capability net is not allowed".into(),
            },
        ));
        let result = mcp_control_error(&rejected);
        assert_eq!(
            result["content"][0]["text"],
            "[GATE_FAILED] promotion gate policy failed: capability net is not allowed"
        );
        let problem = &result["_meta"][MCP_PROBLEM_META_KEY];
        assert_eq!(
            (&problem["code"], &problem["gate"], &problem["title"]),
            (
                &json!("GATE_FAILED"),
                &json!("policy"),
                &json!("Promotion gate failed")
            )
        );
        assert!(result.get("structuredContent").is_none());

        let other = ControlError::from(protrus_gate::DeploymentError::Superseded);
        assert_eq!(
            mcp_control_error(&other),
            json!({"content": [{"type": "text", "text": "deployment was superseded by a newer module record"}],
                   "isError": true})
        );
    }

    #[tokio::test]
    async fn an_approval_rejected_by_a_gate_is_gate_failed_over_rest_and_mcp() {
        // Protean's approve propagates GateFailedException: REST 422 and MCP GATE_FAILED with the gate.
        let response = router(Arc::new(Source))
            .oneshot(
                Request::post("/platform/modules/gated/approve?approver=reviewer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let problem: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (&problem["code"], &problem["gate"], &problem["detail"]),
            (
                &json!("GATE_FAILED"),
                &json!("signature"),
                &json!("promotion gate signature failed: artifact signature is required")
            )
        );

        let call = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "protean.approve_module", "arguments": {"id": "gated", "approver": "reviewer"}
        }});
        let response = router_with_mcp(Arc::new(Source), true)
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(call.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let result = &serde_json::from_slice::<Value>(&body).unwrap()["result"];
        assert_eq!(result["isError"], true);
        let problem = &result["_meta"][MCP_PROBLEM_META_KEY];
        assert_eq!((&problem["code"], &problem["gate"]), (&json!("GATE_FAILED"), &json!("signature")));
    }

    #[tokio::test]
    async fn a_progress_token_streams_stage_progress_then_the_response() {
        let app = || router_with_mcp(Arc::new(Source), true);
        let call = json!({"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {
            "name": "protean.deploy_module", "arguments": deploy_envelope(), "_meta": {"progressToken": "tok"}
        }});
        let response = app()
            .oneshot(
                Request::post("/platform/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(call.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let (content_type, events) = sse_events(response).await;
        assert!(content_type.starts_with("text/event-stream"), "{content_type}");
        let progress = |step: u64, message: &str| {
            json!({"jsonrpc": "2.0", "method": "notifications/progress",
                   "params": {"progressToken": "tok", "progress": step, "message": message}})
        };
        assert_eq!(
            events[..3],
            [progress(1, "gates (signature/capability)"), progress(2, "prepare"), progress(3, "active (ACTIVE)")]
        );
        assert_eq!(events[3]["id"], 5);
        assert_eq!(events[3]["result"]["content"][0]["text"], "Module hello deployed (ACTIVE)");
        assert_eq!(events.len(), 4);

        // Without a token, or on another method, the answer stays plain JSON.
        let (_, plain) = send(app(), mcp_call("protean.deploy_module", deploy_envelope())).await;
        assert_eq!(plain["result"]["content"][0]["text"], "Module hello deployed (ACTIVE)");
        let (status, listed) = send(app(), rpc("tools/list", json!({"_meta": {"progressToken": 1}}))).await;
        assert_eq!(status, StatusCode::OK);
        assert!(listed["result"]["tools"].is_array());
    }
    #[tokio::test]
    async fn notifications_cancelled_cancels_the_sessions_in_flight_request() {
        use protrus_gate::DeployProgress as _;
        let store = Arc::new(McpSessionStore::default());
        let app = || router_with_mcp_session_store(Arc::new(Source), store.clone(), Arc::new(PermissiveControlAuthorizer));
        let session = store.create().await;
        let cancel = |params: Value, session: &str| {
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .header("Mcp-Session-Id", session)
                .body(Body::from(json!({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": params}).to_string()))
                .unwrap()
        };
        let in_flight = |id: Value| {
            let progress = mcp_features::McpProgress::new(None);
            let key = store.begin_request(Some(&session), &id, progress.cancellation.clone());
            (progress, key)
        };
        let (seven, seven_key) = in_flight(json!(7));
        let (other, other_key) = in_flight(json!("other"));
        let response = app().oneshot(cancel(json!({"requestId": 7, "reason": "stop"}), &session)).await.unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert_eq!(seven.checkpoint("prepare"), Err("Request cancelled: stop".into()));
        assert_eq!(other.checkpoint("prepare"), Ok(()));
        // Another session's id, an unknown id, and a missing id are ignored.
        let stranger = store.create().await;
        app().oneshot(cancel(json!({"requestId": "other"}), &stranger)).await.unwrap();
        app().oneshot(cancel(json!({"requestId": 99}), &session)).await.unwrap();
        app().oneshot(cancel(json!({}), &session)).await.unwrap();
        assert_eq!(other.checkpoint("prepare"), Ok(()));
        app().oneshot(cancel(json!({"requestId": "other"}), &session)).await.unwrap();
        assert_eq!(other.checkpoint("prepare"), Err("Request cancelled: client cancelled".into()));
        store.end_request(seven_key);
        store.end_request(other_key);
        assert!(store.inflight.lock().unwrap().is_empty());
    }
    /// A registered tool that reports progress and stops once cancelled.
    struct Steps;
    impl McpTool for Steps {
        fn name(&self) -> String {
            "consumer.steps".into()
        }
        fn description(&self) -> String {
            "reports two steps".into()
        }
        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }
        fn call(&self, _: &Value, context: &McpCallContext) -> McpToolOutcome {
            let reported = context
                .report_progress(1, 2, Some("half"))
                .and_then(|()| context.report_progress(2, 2, None));
            match reported {
                Ok(()) => McpToolOutcome::text(format!("done, meta {}", context.meta.as_ref().unwrap())),
                Err(cancelled) => McpToolOutcome::Failure(cancelled),
            }
        }
    }
    #[tokio::test]
    async fn registered_tools_report_progress_with_a_total() {
        let store = Arc::new(McpSessionStore::default());
        store.register_tool(Arc::new(Steps)).await;
        let app = router_with_mcp_session_store(Arc::new(Source), store.clone(), Arc::new(PermissiveControlAuthorizer));
        let call = json!({"jsonrpc": "2.0", "id": "c1", "method": "tools/call", "params": {
            "name": "consumer.steps", "_meta": {"progressToken": 9}
        }});
        let response = app
            .oneshot(Request::post("/platform/mcp").header("content-type", "application/json").body(Body::from(call.to_string())).unwrap())
            .await
            .unwrap();
        let (_, events) = sse_events(response).await;
        assert_eq!(events[0]["params"], json!({"progressToken": 9, "progress": 1, "total": 2, "message": "half"}));
        assert_eq!(events[1]["params"], json!({"progressToken": 9, "progress": 2, "total": 2}));
        assert_eq!(events[2]["result"]["content"][0]["text"], r#"done, meta {"progressToken":9}"#);
    }
    #[tokio::test]
    async fn debug_session_tools_follow_protean_debug_tools() {
        use protrus_observe::TrapStore;
        use protrus_runtime_wasm::debug_session::DebugSessions;
        let store = Arc::new(McpSessionStore::default());
        let sessions = Arc::new(DebugSessions::default());
        let surface = |sessions: Option<Arc<DebugSessions>>| {
            let surface = DebugSurface::new(Arc::new(TrapStore::new(8)), true);
            Arc::new(match sessions {
                Some(sessions) => surface.with_sessions(sessions),
                None => surface,
            })
        };
        let deny = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let app = |authorizer: Arc<dyn ControlAuthorizer>, surface: Arc<DebugSurface>| {
            with_debug_surface(
                router_with_mcp_session_store(Arc::new(Source), store.clone(), authorizer),
                surface,
            )
        };
        let open = || {
            app(
                Arc::new(PermissiveControlAuthorizer),
                surface(Some(sessions.clone())),
            )
        };
        let call = |name: &'static str, arguments: Value| {
            let app = open();
            async move { send(app, mcp_call(name, arguments)).await.1 }
        };
        let text = |result: &Value| {
            result["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        };

        // Listed as Java's tools, without evaluate, redefine, or attach.
        let (_, listed) = send(open(), rpc("tools/list", json!({}))).await;
        let names: Vec<_> = listed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned())
            .collect();
        for name in [
            "debug.list_sessions",
            "debug.launch",
            "debug.set_breakpoint",
            "debug.continue",
            "debug.step",
            "debug.get_variables",
            "debug.terminate",
        ] {
            assert!(names.iter().any(|listed| listed == name), "{name}");
        }
        for name in ["debug.evaluate", "debug.redefine", "debug.attach"] {
            assert!(!names.iter().any(|listed| listed == name), "{name}");
        }

        // Java asks the authorizer for DEBUG on launch's id and on nothing for a session tool.
        send(
            app(deny.clone(), surface(Some(sessions.clone()))),
            mcp_call("debug.launch", json!({"id": "hello"})),
        )
        .await;
        send(
            app(deny.clone(), surface(Some(sessions.clone()))),
            mcp_call("debug.continue", json!({"sessionId": "wasm-9"})),
        )
        .await;
        assert_eq!(
            *deny.0.lock().unwrap(),
            vec![
                (None, ControlAction::Debug, Some("hello".into())),
                (None, ControlAction::Debug, None)
            ]
        );

        let launched = call("debug.launch", json!({"id": "hello"})).await;
        let id = launched["result"]["structuredContent"]["sessionId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(launched["result"]["structuredContent"]["vmName"], "hello");
        assert_eq!(
            text(&launched),
            format!("debug-launch: hello → session {id}")
        );
        let again = call("debug.launch", json!({"id": "hello"})).await;
        assert_eq!(again["result"]["isError"], true);
        assert_eq!(
            text(&again),
            format!("module hello already has debug session {id}")
        );

        let listed = call("debug.list_sessions", json!({})).await;
        assert_eq!(text(&listed), "1 debug session(s)");
        assert_eq!(
            listed["result"]["structuredContent"]["sessions"][0]["sessionId"],
            id.as_str()
        );
        assert_eq!(
            listed["result"]["structuredContent"]["sessions"][0]["paused"],
            false
        );

        let set = call(
            "debug.set_breakpoint",
            json!({"sessionId": id, "function": "handle"}),
        )
        .await;
        assert_eq!(text(&set), "Breakpoint set");
        assert!(set["result"].get("structuredContent").is_none());
        let missing = call("debug.set_breakpoint", json!({"sessionId": id})).await;
        // Java checks `line` before the location, so a call naming none misses `line`.
        assert_eq!(
            missing["error"]["message"],
            "[INVALID_ARGUMENT] missing required argument: line"
        );
        let no_file = call("debug.set_breakpoint", json!({"sessionId": id, "line": 12})).await;
        assert_eq!(
            no_file["error"]["message"],
            "[INVALID_ARGUMENT] missing required argument: file"
        );
        let by_line = call(
            "debug.set_breakpoint",
            json!({"sessionId": id, "file": "lib.rs", "line": 12}),
        )
        .await;
        assert_eq!(text(&by_line), "Breakpoint set");
        let bad_depth = call("debug.step", json!({"sessionId": id, "depth": "sideways"})).await;
        assert_eq!(
            bad_depth["error"]["message"],
            "[INVALID_ARGUMENT] depth must be over|into|out: sideways"
        );

        // Nothing is stopped: Java's IllegalStateException is a plain tool error.
        for (name, arguments) in [
            ("debug.continue", json!({"sessionId": id})),
            ("debug.step", json!({"sessionId": id})),
            ("debug.frames", json!({"sessionId": id})),
            ("debug.get_variables", json!({"sessionId": id})),
        ] {
            let result = call(name, arguments).await;
            assert_eq!(
                (result["result"]["isError"].clone(), text(&result)),
                (json!(true), "thread is not in a stopped state".into()),
                "{name}"
            );
        }
        let waited = call(
            "debug.await_stop",
            json!({"sessionId": id, "timeoutMs": 10}),
        )
        .await;
        assert_eq!(
            waited["result"]["structuredContent"],
            json!({"stopped": false})
        );
        let unknown = call("debug.continue", json!({"sessionId": "wasm-404"})).await;
        assert_eq!(text(&unknown), "no debug session: wasm-404");
        let no_id = call("debug.continue", json!({})).await;
        assert_eq!(
            no_id["error"]["message"],
            "[INVALID_ARGUMENT] missing required argument: sessionId"
        );

        let ended = call("debug.terminate", json!({"sessionId": id})).await;
        assert_eq!(text(&ended), "Session terminated");
        assert!(sessions.get(&id).is_none());

        // A topology without sessions (worker, OCI) says so.
        let (_, absent) = send(
            app(Arc::new(PermissiveControlAuthorizer), surface(None)),
            mcp_call("debug.launch", json!({"id": "hello"})),
        )
        .await;
        assert_eq!(
            text(&absent),
            "interactive debug sessions are not available in this execution mode"
        );
    }

    #[tokio::test]
    async fn debug_tools_are_gated_first_then_read_the_guest_traps() {
        use protrus_observe::{GuestFrame, GuestTrap, TrapStore};
        let traps = Arc::new(TrapStore::new(8));
        let trap = |module_id: &str, revision: u64| GuestTrap {
            seq: 0,
            module_id: module_id.into(),
            revision,
            epoch_millis: 5,
            trap: "wasm trap: wasm `unreachable` instruction executed".into(),
            frames: vec![GuestFrame {
                index: 0,
                module: None,
                function: "inner".into(),
                offset: Some(42),
                file: Some("lib.rs".into()),
                line: Some(7),
            }],
        };
        let store = Arc::new(McpSessionStore::default());
        store.set_strict_schema(true);
        let deny = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let surface = Arc::new(DebugSurface::new(traps.clone(), false));
        let app = |authorizer: Arc<dyn ControlAuthorizer>, surface: Option<Arc<DebugSurface>>| {
            let router = router_with_mcp_session_store(Arc::new(Source), store.clone(), authorizer);
            match surface {
                Some(surface) => with_debug_surface(router, surface),
                None => router,
            }
        };

        // Off (or no surface at all, as Java's null state): DEBUG_DISABLED before strict-schema
        // checks and before the authorizer is asked.
        for surface in [Some(surface.clone()), None] {
            let (_, off) = send(app(deny.clone(), surface), mcp_call("debug.frames", json!({"id": 7}))).await;
            assert_eq!(off["result"]["isError"], true);
            assert_eq!(
                off["result"]["content"][0]["text"],
                "[DEBUG_DISABLED] debug surface disabled (protean.mcp.debug.enabled=false)"
            );
            let problem = &off["result"]["_meta"][MCP_PROBLEM_META_KEY];
            assert_eq!(problem["type"], "urn:protean:error:debug-disabled");
            assert_eq!(problem["title"], "Debug surface disabled");
        }
        assert!(deny.0.lock().unwrap().is_empty());

        // On: the authorizer is asked for DEBUG on the named module.
        surface.set_enabled(true);
        let (_, denied) = send(app(deny.clone(), Some(surface.clone())), mcp_call("debug.frames", json!({"id": "hello"}))).await;
        let problem = &denied["result"]["_meta"][MCP_PROBLEM_META_KEY];
        assert_eq!((&problem["code"], &problem["action"]), (&json!("PERMISSION_DENIED"), &json!("DEBUG")));
        assert_eq!(deny.0.lock().unwrap().pop(), Some((None, ControlAction::Debug, Some("hello".into()))));

        // Past the gate, strict mode checks the arguments; without it the tool reads them.
        let open = || app(Arc::new(PermissiveControlAuthorizer), Some(surface.clone()));
        let (_, strict) = send(open(), mcp_call("debug.frames", json!({"id": 5}))).await;
        assert_eq!(strict["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "INVALID_ARGUMENT");
        store.set_strict_schema(false);
        let (_, missing) = send(open(), mcp_call("debug.frames", json!({}))).await;
        assert_eq!(missing["error"]["message"], "[INVALID_ARGUMENT] missing required argument: id");
        let (_, none) = send(open(), mcp_call("debug.frames", json!({"id": "hello"}))).await;
        assert_eq!(none["result"]["structuredContent"], json!({"frames": [], "trap": null, "revision": null}));

        traps.record(trap("hello", 3));
        traps.record(trap("other", 1));
        let (_, frames) = send(open(), mcp_call("debug.frames", json!({"id": "hello"}))).await;
        assert_eq!(frames["result"]["content"][0]["text"], "1 frame(s)");
        assert_eq!(frames["result"]["structuredContent"]["revision"], 3);
        assert_eq!(
            frames["result"]["structuredContent"]["frames"][0],
            json!({"index": 0, "module": null, "function": "inner", "offset": 42, "file": "lib.rs", "line": 7})
        );
        let (_, listed) = send(open(), mcp_call("debug.traps", json!({}))).await;
        let modules: Vec<_> = listed["result"]["structuredContent"]["traps"]
            .as_array()
            .unwrap()
            .iter()
            .map(|trap| trap["moduleId"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(modules, ["other", "hello"]);
        let (_, one) = send(open(), mcp_call("debug.traps", json!({"id": "hello", "limit": 5}))).await;
        assert_eq!(one["result"]["content"][0]["text"], "1 trap(s)");

        // await_stop waits for the next trap, not one already recorded.
        let (_, idle) = send(open(), mcp_call("debug.await_stop", json!({"id": "hello", "timeoutMs": 50}))).await;
        assert_eq!(idle["result"]["structuredContent"], json!({"stopped": false}));
        assert_eq!(idle["result"]["content"][0]["text"], "No stop (timeout)");
        let recorder = traps.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            recorder.record(trap("other", 2));
            recorder.record(trap("hello", 4));
        });
        let (_, stopped) =
            send(open(), mcp_call("debug.await_stop", json!({"id": "hello", "timeoutMs": 5000}))).await;
        assert_eq!(stopped["result"]["structuredContent"]["stopped"], true);
        assert_eq!(stopped["result"]["structuredContent"]["revision"], 4);
        assert_eq!(
            stopped["result"]["content"][0]["text"],
            "wasm trap: wasm `unreachable` instruction executed at inner"
        );
    }

    #[tokio::test]
    async fn read_only_tools_carry_protean_read_only_annotations() {
        let hub = Arc::new(ConsoleStreamHub::start(
            Arc::new(TraceStore::new(8)),
            Arc::new(TraceMetrics::new(4, 8)),
            Arc::new(Source),
            || 10_000,
            ConsoleStreamSettings::default(),
        ));
        let (config, _) = config_service_with_bound_approval();
        let router = router_with_mcp(Arc::new(Source), true);
        let router = with_trace_surface(router, hub);
        let router = with_config(router, config, Arc::new(PermissiveControlAuthorizer));
        let router = with_shared_libs(router, Arc::new(Libs::new()), Arc::new(PermissiveControlAuthorizer));
        let app = with_scopes(router, Arc::new(Scopes), Arc::new(PermissiveControlAuthorizer));
        let (_, listed) = send(app, rpc("tools/list", json!({}))).await;
        let tools = listed["result"]["tools"].as_array().unwrap();
        let annotations = |name: &str| {
            tools.iter().find(|tool| tool["name"] == name).unwrap_or_else(|| panic!("{name} not listed"))
                ["annotations"]
                .clone()
        };
        // Every Java tool whose `annotations()` is `McpToolAnnotations.readOnly()`.
        for name in [
            "protean.list_modules",
            "protean.get_module",
            "protean.list_runtimes",
            "protean.module_versions",
            "protean.query_traces",
            "protean.module_metrics",
            "config.list",
            "config.get",
            "protean.list_shared_libs",
            "protean.get_shared_lib",
            "protean.scope_list",
            "protean.scope_get",
        ] {
            assert_eq!(
                annotations(name),
                json!({"readOnlyHint": true, "idempotentHint": true, "openWorldHint": false}),
                "{name}"
            );
        }
        // `ConfigSetTool` keeps `McpTool`'s null default, so Java omits the field.
        assert!(annotations("config.set").is_null());
    }

    #[tokio::test]
    async fn strict_schema_checks_input_and_accepts_every_built_in_tools_own_output() {
        let store = Arc::new(McpSessionStore::default());
        store.set_strict_schema(true);
        let hub = Arc::new(ConsoleStreamHub::start(
            Arc::new(TraceStore::new(8)),
            Arc::new(TraceMetrics::new(4, 8)),
            Arc::new(Source),
            || 10_000,
            ConsoleStreamSettings::default(),
        ));
        let (config, _) = config_service_with_bound_approval();
        let app = || {
            let router = router_with_mcp_session_store(Arc::new(Source), store.clone(), Arc::new(PermissiveControlAuthorizer));
            let router = with_trace_surface(router, hub.clone());
            let router = with_config(router, config.clone(), Arc::new(PermissiveControlAuthorizer));
            let router = with_shared_libs(router, Arc::new(Libs::new()), Arc::new(PermissiveControlAuthorizer));
            with_scopes(router, Arc::new(Scopes), Arc::new(PermissiveControlAuthorizer))
        };
        for (tool, arguments) in [
            ("protean.list_modules", json!({})),
            ("protean.get_module", json!({"id": "hello"})),
            ("protean.list_runtimes", json!({})),
            ("protean.module_versions", json!({"id": "hello"})),
            ("protean.deploy_module", deploy_envelope()),
            ("protean.query_traces", json!({})),
            ("protean.module_metrics", json!({})),
            ("config.list", json!({})),
            ("config.get", json!({"key": "gate.approval.required"})),
            ("config.set", json!({"changes": {"gate.approval.required": false}})),
            ("protean.list_shared_libs", json!({})),
            ("protean.get_shared_lib", json!({"name": "acme"})),
            ("protean.deploy_shared_lib", json!({"name": "gizmo", "version": "1", "bytesBase64": "AA=="})),
            ("protean.scope_list", json!({})),
            ("protean.scope_get", json!({"name": "tenant-a"})),
        ] {
            let (_, called) = send(app(), mcp_call(tool, arguments)).await;
            assert_eq!(called["result"]["isError"], false, "{tool}: {}", called["result"]);
        }

        // Strict input validation runs before authorization and the tool, as Java's.
        let (_, wrong) = send(app(), mcp_call("protean.get_module", json!({"id": 5}))).await;
        assert_eq!(wrong["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "INVALID_ARGUMENT");
        let text = wrong["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.starts_with("[INVALID_ARGUMENT] arguments violate inputSchema: "), "{text}");

        // A registered tool's output is held to its schema: fully under strict, only the
        // top-level guard otherwise.
        struct Shaped;
        impl McpTool for Shaped {
            fn name(&self) -> String {
                "consumer.shaped".into()
            }
            fn description(&self) -> String {
                "returns a nested field of the wrong type".into()
            }
            fn input_schema(&self) -> Value {
                json!({"type": "object"})
            }
            fn output_schema(&self) -> Option<Value> {
                Some(json!({"type": "object", "properties": {"n": {"type": "integer"}}, "required": ["n"]}))
            }
            fn call(&self, arguments: &Value, _: &McpCallContext) -> McpToolOutcome {
                match arguments.get("shape").and_then(Value::as_str) {
                    Some("missing") => McpToolOutcome::structured("no n", json!({})),
                    Some("text") => McpToolOutcome::text("no structured content"),
                    _ => McpToolOutcome::structured("n is text", json!({"n": "one"})),
                }
            }
        }
        store.register_tool(Arc::new(Shaped)).await;
        let (_, nested) = send(app(), mcp_call("consumer.shaped", json!({}))).await;
        assert_eq!(nested["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "OUTPUT_SCHEMA_VIOLATION");
        assert_eq!(nested["result"]["_meta"][MCP_PROBLEM_META_KEY]["title"], "Output schema violation");
        store.set_strict_schema(false);
        let (_, slipped) = send(app(), mcp_call("consumer.shaped", json!({}))).await;
        assert_eq!(slipped["result"]["content"][0]["text"], "n is text");
        let (_, missing) = send(app(), mcp_call("consumer.shaped", json!({"shape": "missing"}))).await;
        assert_eq!(
            missing["result"]["content"][0]["text"],
            "[OUTPUT_SCHEMA_VIOLATION] output schema violation: missing required field: n"
        );
        let (_, absent) = send(app(), mcp_call("consumer.shaped", json!({"shape": "text"}))).await;
        assert_eq!(
            absent["result"]["content"][0]["text"],
            "[OUTPUT_SCHEMA_VIOLATION] output schema violation: structuredContent missing or not an object (outputSchema declared)"
        );
        let (_, loose) = send(app(), mcp_call("protean.get_module", json!({"id": 5}))).await;
        assert_ne!(loose["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "INVALID_ARGUMENT", "strict off skips input validation");
    }
    #[tokio::test]
    async fn resource_update_bridge_notifies_the_module_list_and_its_versions() {
        let store = Arc::new(McpSessionStore::default());
        let app = || router_with_mcp_session_store(Arc::new(Source), store.clone(), Arc::new(PermissiveControlAuthorizer));
        let session = store.create().await;
        for uri in ["protean://modules", "protean://modules/hello/versions"] {
            send(app(), rpc("resources/subscribe", json!({"uri": uri}))).await;
        }
        let bridge = store.resource_update_bridge();
        bridge("hello");
        bridge("other");
        let mut events = Vec::new();
        for _ in 0..100 {
            events = store.open(&session, None, 0).await.unwrap().0;
            if events.len() == 3 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let uris: Vec<_> = events.iter().map(|(_, event)| event["params"]["uri"].as_str().unwrap().to_owned()).collect();
        // `other`'s versions are not subscribed; the module list is, for both changes.
        assert_eq!(uris, ["protean://modules", "protean://modules/hello/versions", "protean://modules"]);
    }
    #[tokio::test]
    async fn mcp_completion_suggests_deployed_module_ids() {
        let app = || router_with_mcp(Arc::new(Source), true);
        let complete = |params: Value| send(app(), rpc("completion/complete", params));
        let (_, ids) = complete(json!({
            "ref": {"type": "ref/resource", "uri": "protean://modules/{id}/versions"},
            "argument": {"name": "id", "value": "he"}
        }))
        .await;
        assert_eq!(ids["result"], json!({"completion": {"values": ["hello"], "total": 1, "hasMore": false}}));
        for params in [
            json!({"ref": {"type": "ref/resource", "uri": "protean://modules/{id}/versions"}, "argument": {"name": "id", "value": "x"}}),
            json!({"ref": {"type": "ref/resource", "uri": "protean://traces"}, "argument": {"name": "id", "value": ""}}),
            json!({"ref": {"type": "ref/prompt", "name": "create-module"}, "argument": {"name": "purpose", "value": "a"}}),
        ] {
            let (_, none) = complete(params).await;
            assert_eq!(none["result"]["completion"], json!({"values": [], "total": 0, "hasMore": false}));
        }
        // An absent value completes from the empty prefix.
        let (_, all) = complete(json!({"ref": {"type": "ref/resource", "uri": "protean://modules/{id}/routes"}, "argument": {"name": "id"}})).await;
        assert_eq!(all["result"]["completion"]["values"], json!(["hello"]));
        let (_, unknown) = complete(json!({"ref": {"type": "ref/tool"}})).await;
        assert_eq!(unknown["error"]["message"], "[INVALID_ARGUMENT] unknown completion ref type: ref/tool");
        let missing = Request::post("/platform/mcp")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"completion/complete"}"#))
            .unwrap();
        let (_, missing) = send(app(), missing).await;
        assert_eq!(missing["error"]["message"], "[INVALID_ARGUMENT] completion/complete: params required");
    }
    fn mcp_call(name: &str, arguments: Value) -> Request<Body> {
        Request::post("/platform/mcp")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}})
                    .to_string(),
            ))
            .unwrap()
    }
    #[tokio::test]
    async fn mcp_module_tools_follow_the_protean_contract() {
        let app = || router_with_mcp(Arc::new(Source), true);
        let call = |name: &str, arguments: Value| send(app(), mcp_call(name, arguments));

        let (_, listed) = send(
            app(),
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#))
                .unwrap(),
        )
        .await;
        let tools = listed["result"]["tools"].as_array().unwrap();
        let names: Vec<_> = tools.iter().map(|tool| tool["name"].as_str().unwrap()).collect();
        // Shared-lib and scope tools are listed even without their services, as Java
        // registers them.
        let shared_libs = MCP_MODULE_TOOLS.len() + shared_lib::MCP_SHARED_LIB_TOOLS.len();
        assert_eq!(names[..MCP_MODULE_TOOLS.len()], MCP_MODULE_TOOLS);
        assert_eq!(names[MCP_MODULE_TOOLS.len()..shared_libs], shared_lib::MCP_SHARED_LIB_TOOLS);
        let scopes = shared_libs + scope::MCP_SCOPE_TOOLS.len();
        assert_eq!(names[shared_libs..scopes], scope::MCP_SCOPE_TOOLS);
        assert_eq!(names[scopes..], debug::MCP_DEBUG_TOOLS);
        let uninstall = tools.iter().find(|tool| tool["name"] == "protean.uninstall_module").unwrap();
        assert_eq!(uninstall["inputSchema"]["required"], json!(["id"]));

        let (_, found) = call("protean.get_module", json!({"id": "hello"})).await;
        assert_eq!(found["result"]["structuredContent"]["id"], "hello");
        assert_eq!(found["result"]["content"][0]["text"], "Module hello");
        let (_, missing) = call("protean.get_module", json!({"id": "ghost"})).await;
        assert_eq!(missing["result"]["isError"], true);
        assert_eq!(missing["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "MODULE_NOT_FOUND");
        assert_eq!(missing["result"]["_meta"][MCP_PROBLEM_META_KEY]["moduleId"], "ghost");
        assert_eq!(missing["result"]["content"][0]["text"], "[MODULE_NOT_FOUND] module not found: ghost");
        // Absent, null, and blank are one case, reported as a protocol error.
        for arguments in [json!({}), json!({"id": null}), json!({"id": "  "})] {
            let (_, blank) = call("protean.get_module", arguments).await;
            assert_eq!(blank["error"]["code"], -32602);
            assert_eq!(blank["error"]["message"], "[INVALID_ARGUMENT] get_module: id is required");
            assert_eq!(blank["error"]["data"]["code"], "INVALID_ARGUMENT");
        }

        let (_, versions) = call("protean.module_versions", json!({"id": "hello"})).await;
        assert_eq!(versions["result"]["structuredContent"]["versions"][0]["version"], "1");
        assert_eq!(versions["result"]["content"][0]["text"], "1 version(s)");

        // Jackson reads a numeric version as its text, so both forms name revision 1.
        for version in [json!("1"), json!(1)] {
            let (_, rolled) = call("protean.rollback_module", json!({"id": "hello", "version": version})).await;
            assert_eq!(rolled["result"]["structuredContent"]["version"], "1");
            assert_eq!(rolled["result"]["content"][0]["text"], "Module hello rolled back → v1");
        }
        let (_, label) = call("protean.rollback_module", json!({"id": "hello", "version": "1.0.0"})).await;
        assert_eq!(label["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "INVALID_ARGUMENT");

        let (_, approved) =
            call("protean.approve_module", json!({"id": "hello", "approver": "reviewer"})).await;
        assert_eq!(approved["result"]["content"][0]["text"], "Module hello approved (ACTIVE)");
        let (_, anonymous) = call("protean.approve_module", json!({"id": "hello"})).await;
        assert_eq!(anonymous["error"]["message"], "[INVALID_ARGUMENT] approve_module: approver is required");
        let (_, rejected) =
            call("protean.reject_module", json!({"id": "hello", "approver": "reviewer"})).await;
        assert_eq!(rejected["result"]["content"][0]["text"], "Module hello rejected and removed");
        assert!(rejected["result"].get("structuredContent").is_none());

        let (_, gone) = call("protean.uninstall_module", json!({"id": "ghost"})).await;
        assert_eq!(gone["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "MODULE_NOT_FOUND");
        let (_, uninstalled) = call("protean.uninstall_module", json!({"id": "hello"})).await;
        assert_eq!(uninstalled["result"]["content"][0]["text"], "Module hello uninstalled");
        // The pre-Java argument name is not kept as an alias.
        let (_, renamed) = call("protean.uninstall_module", json!({"module_id": "hello"})).await;
        assert_eq!(renamed["error"]["message"], "[INVALID_ARGUMENT] uninstall_module: id is required");

        let record = Source.module(&ModuleId::parse("hello").unwrap()).unwrap().unwrap();
        let envelope = |id: &str| {
            let mut record = record.clone();
            record.module_id = ModuleId::parse(id).unwrap();
            json!({
                "idempotency_key": format!("update-{id}"),
                "record": record,
                "routes": [{"method": "GET", "path": "/hello"}]
            })
        };
        let (_, updated) = call("protean.update_module", envelope("hello")).await;
        assert_eq!(updated["result"]["content"][0]["text"], "Module hello updated (v1)");
        let (_, absent) = call("protean.update_module", envelope("ghost")).await;
        assert_eq!(absent["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "MODULE_NOT_FOUND");
        let (_, deployed) = call("protean.deploy_module", envelope("ghost")).await;
        assert_eq!(deployed["result"]["content"][0]["text"], "Module ghost deployed (ACTIVE)");
        let (_, malformed) = call("protean.deploy_module", json!({"record": {}})).await;
        assert_eq!(malformed["error"]["data"]["code"], "INVALID_ARGUMENT");

        let (_, unknown) = call("protean.nope", json!({})).await;
        assert_eq!(unknown["error"]["code"], -32602);
        assert_eq!(unknown["error"]["data"]["code"], "UNKNOWN_TOOL");
        assert_eq!(unknown["error"]["message"], "[UNKNOWN_TOOL] unknown tool: protean.nope");
        // The one Java tool with no Rust concept behind it stays unregistered (design 17 §4.5).
        for absent in ["protean.get_module_source"] {
            assert!(!names.contains(&absent), "{absent}");
            let (_, unknown) = call(absent, json!({})).await;
            assert_eq!(unknown["error"]["data"]["code"], "UNKNOWN_TOOL", "{absent}");
        }
    }
    #[tokio::test]
    async fn admin_rest_off_unmounts_the_admin_paths_and_keeps_mcp() {
        let status = |enabled: bool, path: &'static str| async move {
            let app = with_admin_rest(router_with_mcp(Arc::new(Source), true), enabled);
            app.oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status()
        };
        assert_eq!(status(true, "/platform/modules").await, StatusCode::OK);
        for path in ["/platform/modules", "/platform/modules/hello", "/platform/modules/hello/versions"] {
            assert_eq!(status(false, path).await, StatusCode::NOT_FOUND, "{path}");
        }
        // Only whole path segments match, and the runtimes controller has no admin condition.
        assert_eq!(status(false, "/platform/runtimes").await, StatusCode::OK);

        let app = with_admin_rest(router_with_mcp(Arc::new(Source), true), false);
        let (status, listed) = send(app, mcp_call("protean.list_modules", json!({}))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listed["result"]["isError"], json!(false));
    }
    #[tokio::test]
    async fn runtimes_route_and_tool_follow_protean_runtime_admin() {
        // REST returns the platform's list as-is, with Java's field names and a null scope.
        let (status, listed) = send(
            router(Arc::new(Source)),
            Request::get("/platform/runtimes").body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed[0],
            json!({"runtimeId": "main", "mode": "in-process", "scope": null, "state": "LIVE", "sinceEpochMs": 1000, "moduleIds": []})
        );
        assert_eq!(listed[1]["moduleIds"], json!(["hello"]));
        assert_eq!(listed[2]["state"], "RETIRING");

        let app = || router_with_mcp(Arc::new(Source), true);
        let call = |arguments: Value| send(app(), mcp_call("protean.list_runtimes", arguments));
        let ids = |result: &Value| -> Vec<String> {
            result["result"]["structuredContent"]["runtimes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|runtime| runtime["runtimeId"].as_str().unwrap().to_owned())
                .collect()
        };
        // Sorted by mode, then runtime id; runtimes hosting nothing are counted in the summary.
        let (_, all) = call(json!({})).await;
        assert_eq!(ids(&all), ["main", "worker-a", "worker-b"]);
        assert_eq!(all["result"]["content"][0]["text"], "3 runtime(s), 2 hosting no modules");
        let (_, workers) = call(json!({"mode": "worker"})).await;
        assert_eq!(ids(&workers), ["worker-a", "worker-b"]);
        let (_, scoped) = call(json!({"scope": "orders"})).await;
        assert_eq!(ids(&scoped), ["worker-b"]);
        assert_eq!(scoped["result"]["content"][0]["text"], "1 runtime(s)");
        let (_, none) = call(json!({"mode": "container"})).await;
        assert_eq!(ids(&none), Vec::<String>::new());
        assert_eq!(none["result"]["content"][0]["text"], "0 runtime(s)");

        let (_, listed) = send(
            app(),
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#))
                .unwrap(),
        )
        .await;
        let tool = listed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "protean.list_runtimes")
            .unwrap()
            .clone();
        assert_eq!(tool["title"], "List Runtimes");
        assert_eq!(
            tool["annotations"],
            json!({"readOnlyHint": true, "idempotentHint": true, "openWorldHint": false})
        );
        assert_eq!(tool["inputSchema"]["additionalProperties"], false);
        assert_eq!(
            tool["outputSchema"]["properties"]["runtimes"]["items"]["required"],
            json!(["runtimeId", "mode", "state", "sinceEpochMs", "moduleIds"])
        );
    }

    #[test]
    fn mcp_list_modules_filters_and_pages_as_protean() {
        let record = Source.module(&ModuleId::parse("hello").unwrap()).unwrap().unwrap();
        let modules: Vec<_> = ["delta", "alpha", "charlie", "bravo", "echo"]
            .into_iter()
            .map(|id| {
                let mut record = record.clone();
                record.module_id = ModuleId::parse(id).unwrap();
                module_status(&Source, record)
            })
            .collect();
        let page = |arguments: Value| {
            mcp_list_modules_page(modules.clone(), Some(&arguments)).unwrap_or_else(|error| error)
        };
        let ids = |result: &Value| -> Vec<String> {
            result["structuredContent"]["modules"]
                .as_array()
                .map(|modules| {
                    modules.iter().map(|module| module["id"].as_str().unwrap().to_owned()).collect()
                })
                .unwrap_or_default()
        };

        let all = page(json!({}));
        assert_eq!(ids(&all), ["alpha", "bravo", "charlie", "delta", "echo"], "sorted by id");
        assert_eq!(all["content"][0]["text"], "5 module(s)");
        assert!(all["structuredContent"].get("nextCursor").is_none());

        let first = page(json!({"limit": 2}));
        assert_eq!(ids(&first), ["alpha", "bravo"]);
        assert_eq!(first["content"][0]["text"], "2 module(s) (of 5, more available)");
        // Java's cursor: the next offset, URL-safe Base64 without padding.
        assert_eq!(first["structuredContent"]["nextCursor"], "Mg");
        let second = page(json!({"limit": 2, "cursor": "Mg"}));
        assert_eq!(ids(&second), ["charlie", "delta"]);
        let last = page(json!({"limit": 2, "cursor": second["structuredContent"]["nextCursor"]}));
        assert_eq!(ids(&last), ["echo"]);
        assert!(last["structuredContent"].get("nextCursor").is_none());
        assert_eq!(ids(&page(json!({"limit": 2, "cursor": "Mg=="}))), ["charlie", "delta"]);
        assert_eq!(ids(&page(json!({"limit": 2, "cursor": "%%"}))), ["alpha", "bravo"]);
        assert_eq!(ids(&page(json!({"limit": 0}))).len(), 5, "0 is unbounded");
        assert_eq!(ids(&page(json!({"limit": -1}))).len(), 5, "negative is the default 50");

        assert_eq!(ids(&page(json!({"query": "AR"}))), ["charlie"]);
        assert_eq!(ids(&page(json!({"query": " "}))).len(), 5, "blank is unset");
        assert_eq!(ids(&page(json!({"mode": "worker"}))).len(), 0);
        assert_eq!(ids(&page(json!({"trustTier": " trusted "}))).len(), 5);
        let rejected = page(json!({"trustTier": "SOMETIMES"}));
        assert_eq!(rejected["isError"], true);
        assert_eq!(rejected["_meta"][MCP_PROBLEM_META_KEY]["code"], "INVALID_ARGUMENT");
        assert_eq!(
            rejected["content"][0]["text"],
            "[INVALID_ARGUMENT] trustTier must be one of TRUSTED, UNTRUSTED (got: SOMETIMES)"
        );
    }
    #[tokio::test]
    async fn mcp_module_tools_authorize_before_reading_arguments() {
        let authorizer = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        for (tool, rust_action, java_action) in [
            ("protean.list_modules", ControlAction::Read, "READ"),
            ("protean.get_module", ControlAction::Read, "READ"),
            ("protean.module_versions", ControlAction::Read, "READ"),
            ("protean.deploy_module", ControlAction::Deploy, "DEPLOY"),
            ("protean.update_module", ControlAction::Update, "UPDATE"),
            ("protean.patch_module", ControlAction::Update, "UPDATE"),
            ("protean.reload_module_resources", ControlAction::Update, "UPDATE"),
            ("protean.rollback_module", ControlAction::Rollback, "UPDATE"),
            ("protean.uninstall_module", ControlAction::Uninstall, "DELETE"),
            ("protean.approve_module", ControlAction::Approve, "APPROVE"),
            ("protean.reject_module", ControlAction::Reject, "APPROVE"),
        ] {
            let app = router_with_mcp_and_authorizer(Arc::new(Source), true, authorizer.clone());
            let (_, denied) = send(app, mcp_call(tool, json!({}))).await;
            let problem = &denied["result"]["_meta"][MCP_PROBLEM_META_KEY];
            assert_eq!(problem["code"], "PERMISSION_DENIED", "{tool}");
            assert_eq!(problem["action"], java_action, "{tool}");
            assert_eq!(problem["tool"], tool);
            assert_eq!(denied["result"]["content"][0]["text"], "[PERMISSION_DENIED] denied by fixture");
            assert_eq!(authorizer.0.lock().unwrap().last(), Some(&(None, rust_action, None)));
        }
        // The target is the `id` argument as Jackson's asText reads it, checked or not.
        for (id, expected) in [
            (json!("hello"), Some("hello")),
            (json!("no such module"), Some("no such module")),
            (json!(7), Some("7")),
            (json!({"nested": true}), Some("")),
            (json!(null), None),
        ] {
            let app = router_with_mcp_and_authorizer(Arc::new(Source), true, authorizer.clone());
            send(app, mcp_call("protean.get_module", json!({"id": id}))).await;
            let last = authorizer.0.lock().unwrap().last().cloned().unwrap();
            assert_eq!(last.2.as_deref(), expected, "{id}");
        }
        // A denial without a reason reads as Java's "authorizer denied".
        struct Silent;
        impl ControlAuthorizer for Silent {
            fn authorize(
                &self,
                _: Option<&AuthenticatedPrincipal>,
                _: ControlAction,
                _: Option<&str>,
            ) -> Result<(), String> {
                Err(String::new())
            }
        }
        let app = router_with_mcp_and_authorizer(Arc::new(Source), true, Arc::new(Silent));
        let (_, silent) = send(app, mcp_call("protean.list_modules", json!({}))).await;
        assert_eq!(silent["result"]["_meta"][MCP_PROBLEM_META_KEY]["detail"], "authorizer denied");
    }
    /// Java's `McpOutputSchemaConformanceTest.error_results_never_carry_a_nonconforming_structured_content`
    /// and `McpHttpControllerTest.coded_tool_error_over_http_carries_its_problem_in_meta`.
    #[tokio::test]
    async fn coded_tool_errors_carry_their_problem_in_meta() {
        let app = || router_with_mcp(Arc::new(Source), true);
        let (_, listed) = send(app(), rpc("tools/list", json!({}))).await;
        let probes = [
            json!({}),
            json!({"id": "no-such-module"}),
            json!({"name": "no-such-name", "key": "no.such.key"}),
        ];
        let mut exercised = Vec::new();
        for tool in listed["result"]["tools"].as_array().unwrap() {
            let (Some(name), Some(schema)) = (tool["name"].as_str(), tool.get("outputSchema")) else {
                continue;
            };
            for arguments in &probes {
                let (_, response) = send(app(), mcp_call(name, arguments.clone())).await;
                let result = &response["result"];
                if result["isError"] != true {
                    continue;
                }
                if let Some(structured) = result.get("structuredContent") {
                    let violations = mcp_features::schema_violations(schema, structured);
                    assert!(violations.is_empty(), "{name} (error result): {violations:?}");
                }
                let problem = &result["_meta"][MCP_PROBLEM_META_KEY];
                assert!(
                    problem.is_object() && problem["code"].as_str().is_some_and(|code| !code.is_empty()),
                    "{name} coded error carries its problem in _meta: {result}"
                );
                exercised.push(name.to_owned());
                break;
            }
        }
        for name in ["protean.scope_list", "protean.get_module", "protean.module_versions"] {
            assert!(exercised.iter().any(|tool| tool == name), "error paths exercised: {exercised:?}");
        }
        assert!(exercised.len() >= 10, "error paths exercised: {exercised:?}");

        // Over HTTP: scope_list without auto-provision.
        let (status, response) = send(app(), mcp_call("protean.scope_list", json!({}))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response["result"]["isError"], true);
        assert!(response["result"].get("structuredContent").is_none());
        assert_eq!(response["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "STATE_CONFLICT");
        assert!(response["result"]["content"][0]["text"].as_str().unwrap().starts_with("[STATE_CONFLICT] "));
    }
    /// A patch envelope for the `hello` fixture: `delta` over the base artifact, signed as such.
    fn patch_envelope(delta: BTreeMap<String, Vec<u8>>) -> Value {
        let base = Source::base_artifact();
        let base_digest = base.bundle.digest().unwrap();
        let patch = protrus_artifact::ArtifactPatch {
            base_digest: base_digest.clone(),
            add_or_replace: delta,
            remove: vec![],
            version: Some("2".into()),
        };
        let candidate = protrus_artifact::SignedArtifact {
            bundle: base.bundle.apply_patch(&patch).unwrap(),
            signer_key_id: "fixture".into(),
            signature: vec![7; 64],
        };
        let mut record = Source.module(&ModuleId::parse("hello").unwrap()).unwrap().unwrap();
        record.artifact_digest = candidate.bundle.digest().unwrap().0;
        json!({
            "id": "hello",
            "idempotency_key": "patch-hello",
            "expected_revision": 1,
            "record": record,
            "routes": [],
            "base_digest": base_digest,
            "add_or_replace": patch.add_or_replace,
            "version": "2",
            "signed_artifact": candidate
        })
    }
    #[tokio::test]
    async fn mcp_patch_tools_share_the_rest_patch_checks() {
        let app = || router_with_mcp(Arc::new(Source), true);
        let call = |name: &str, arguments: Value| send(app(), mcp_call(name, arguments));
        let resource = || BTreeMap::from([("resources/message.txt".to_owned(), b"next".to_vec())]);

        let (_, patched) = call("protean.patch_module", patch_envelope(resource())).await;
        assert_eq!(patched["result"]["isError"], false, "{patched}");
        assert_eq!(patched["result"]["content"][0]["text"], "Module hello patched (v1)");
        assert_eq!(patched["result"]["structuredContent"]["id"], "hello");
        let (_, reloaded) = call("protean.reload_module_resources", patch_envelope(resource())).await;
        assert_eq!(reloaded["result"]["content"][0]["text"], "Resources reloaded for module hello");

        // reload-resources keeps the REST rule: only resources/ may change.
        let code = BTreeMap::from([("component.wasm".to_owned(), vec![1])]);
        let (_, outside) = call("protean.reload_module_resources", patch_envelope(code.clone())).await;
        assert_eq!(outside["result"]["isError"], true);
        assert_eq!(
            outside["result"]["content"][0]["text"],
            "reload_module_resources: only paths under resources/ can be reloaded"
        );
        let (_, code_patch) = call("protean.patch_module", patch_envelope(code)).await;
        assert_eq!(code_patch["result"]["isError"], false, "patch_module may change any path");

        // The signed candidate must be exactly the delta's result.
        let mut forged = patch_envelope(resource());
        forged["version"] = json!("3");
        let (_, mismatch) = call("protean.patch_module", forged).await;
        assert_eq!(
            mismatch["result"]["content"][0]["text"],
            "patch_module: signed artifact does not equal the requested patch result"
        );
        let mut elsewhere = patch_envelope(resource());
        elsewhere["record"]["module_id"] = json!("other");
        let (_, renamed) = call("protean.patch_module", elsewhere).await;
        assert_eq!(
            renamed["result"]["content"][0]["text"],
            "patch_module: id must match the record and signed artifact manifest"
        );

        let mut ghost = patch_envelope(resource());
        ghost["id"] = json!("ghost");
        let (_, absent) = call("protean.patch_module", ghost).await;
        assert_eq!(absent["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "MODULE_NOT_FOUND");
        assert_eq!(absent["result"]["_meta"][MCP_PROBLEM_META_KEY]["moduleId"], "ghost");
        let (_, blank) = call("protean.reload_module_resources", json!({"id": " "})).await;
        assert_eq!(
            blank["error"]["message"],
            "[INVALID_ARGUMENT] reload_module_resources: id is required"
        );
        let (_, malformed) = call("protean.patch_module", json!({"id": "hello"})).await;
        assert_eq!(malformed["error"]["data"]["code"], "INVALID_ARGUMENT");
    }
    #[tokio::test]
    async fn rest_patch_is_authorized_as_an_update() {
        let authorizer = Arc::new(DenyAndRecordAuthorizer(std::sync::Mutex::new(Vec::new())));
        let resource = BTreeMap::from([("resources/message.txt".to_owned(), b"next".to_vec())]);
        for uri in ["/platform/modules/hello", "/platform/modules/hello/reload-resources"] {
            let app = router_with_mcp_and_authorizer(Arc::new(Source), false, authorizer.clone());
            let method = if uri.ends_with("hello") { "PATCH" } else { "POST" };
            let response = app
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("content-type", "application/json")
                        .body(Body::from(patch_envelope(resource.clone()).to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{uri}");
            let body: Value = serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            )
            .unwrap();
            assert_eq!(body["code"], "FORBIDDEN");
            assert_eq!(body["detail"], "denied by fixture");
            assert_eq!(
                authorizer.0.lock().unwrap().last(),
                Some(&(None, ControlAction::Update, Some("hello".into())))
            );
        }
    }
    #[tokio::test]
    async fn mcp_trace_tools_read_the_mounted_trace_surface() {
        let hub = Arc::new(ConsoleStreamHub::start(
            Arc::new(TraceStore::new(8)),
            Arc::new(TraceMetrics::new(4, 8)),
            Arc::new(Source),
            || 10_000,
            ConsoleStreamSettings::default(),
        ));
        let list = || {
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#))
                .unwrap()
        };
        let names = |listed: &Value| -> Vec<String> {
            listed["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap().to_owned())
                .collect()
        };
        // Without a trace surface there is nothing to read, so the tools are not there.
        let bare = || router_with_mcp(Arc::new(Source), true);
        let (_, listed) = send(bare(), list()).await;
        assert!(!names(&listed).iter().any(|name| MCP_TRACE_TOOLS.contains(&name.as_str())));
        let (_, unknown) = send(bare(), mcp_call("protean.query_traces", json!({}))).await;
        assert_eq!(unknown["error"]["data"]["code"], "UNKNOWN_TOOL");

        // Recording stays off so the MCP calls do not trace themselves into the assertions.
        hub.traces().set_enabled(false);
        let app = || with_trace_surface(router_with_mcp(Arc::new(Source), true), hub.clone());
        let call = |name: &str, arguments: Value| send(app(), mcp_call(name, arguments));
        let (_, listed) = send(app(), list()).await;
        // Java registers the shared-lib tools after the trace tools and the scope tools last.
        let tail: Vec<String> = MCP_TRACE_TOOLS
            .iter()
            .chain(&shared_lib::MCP_SHARED_LIB_TOOLS)
            .chain(&scope::MCP_SCOPE_TOOLS)
            .chain(&debug::MCP_DEBUG_TOOLS)
            .map(|name| (*name).to_owned())
            .collect();
        assert!(names(&listed).ends_with(&tail));
        let (_, off) = call("protean.query_traces", json!({})).await;
        assert_eq!(off["result"]["structuredContent"], json!({"enabled": false, "traces": []}));
        assert_eq!(
            off["result"]["content"][0]["text"],
            "trace capture disabled (set protean.trace.enabled=true)"
        );

        for (epoch, status, latency) in [(1_000, 200, 5), (2_000, 503, 40), (3_000, 200, 90)] {
            hub.traces().record(protrus_observe::TraceInput {
                epoch_millis: epoch,
                method: "GET".into(),
                uri: "/hello".into(),
                pattern: Some("/hello".into()),
                module_id: Some("hello".into()),
                status,
                latency_ms: latency,
                error: None,
                trace_id: None,
            });
        }
        let seqs = |result: &Value| -> Vec<u64> {
            result["result"]["structuredContent"]["traces"]
                .as_array()
                .unwrap()
                .iter()
                .map(|trace| trace["seq"].as_u64().unwrap())
                .collect()
        };
        let (_, all) = call("protean.query_traces", json!({})).await;
        assert_eq!(all["result"]["structuredContent"]["enabled"], false);
        assert_eq!(seqs(&all), [3, 2, 1], "newest first");
        assert_eq!(all["result"]["structuredContent"]["traces"][0]["latencyMs"], 90);
        hub.traces().set_enabled(true);
        for (arguments, expected) in [
            (json!({"errorsOnly": true}), vec![2]),
            (json!({"errorsOnly": "true"}), vec![2]),
            (json!({"status": 200}), vec![3, 1]),
            (json!({"status": 70_000}), vec![]),
            // asInt wraps: 2^32 + 200 is status 200 to Java.
            (json!({"status": 4_294_967_496_u64}), vec![3, 1]),
            (json!({"errorsOnly": 2.5}), vec![3, 2, 1]),
            (json!({"errorsOnly": 2}), vec![2]),
            (json!({"errorsOnly": " true "}), vec![2]),
            (json!({"errorsOnly": "TRUE"}), vec![3, 2, 1]),
            (json!({"limit": 1.9}), vec![3]),
            (json!({"minLatencyMs": 40, "since": 2_500}), vec![3]),
            (json!({"minLatencyMs": -1}), vec![3, 2, 1]),
            (json!({"beforeSeq": 3, "limit": 1}), vec![2]),
            (json!({"beforeSeq": -1}), vec![]),
            (json!({"limit": 0}), vec![3, 2, 1]),
            (json!({"moduleId": "other"}), vec![]),
            (json!({"moduleId": " ", "status": "200"}), vec![3, 2, 1]),
        ] {
            hub.traces().set_enabled(false);
            let (_, result) = call("protean.query_traces", arguments.clone()).await;
            hub.traces().set_enabled(true);
            assert_eq!(seqs(&result), expected, "{arguments}");
        }
        let rpc = |mut body: Value| {
            body["jsonrpc"] = json!("2.0");
            body["id"] = json!(1);
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        hub.traces().set_enabled(false);
        let (_, resources) = send(app(), rpc(json!({"method": "resources/list"}))).await;
        assert_eq!(resources["result"]["resources"][1]["uri"], "protean://traces");
        let read = || rpc(json!({"method": "resources/read", "params": {"uri": "protean://traces"}}));
        let (_, read_back) = send(app(), read()).await;
        let rows: Value =
            serde_json::from_str(read_back["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 3, "a bare array, newest first");
        assert_eq!(rows[0]["seq"], 3);
        let (_, bare_list) = send(bare(), rpc(json!({"method": "resources/list"}))).await;
        assert_eq!(bare_list["result"]["resources"].as_array().unwrap().len(), 1);
        let (_, bare_read) = send(bare(), read()).await;
        assert_eq!(bare_read["error"]["message"], "[INVALID_ARGUMENT] unknown resource uri: protean://traces");
        hub.traces().set_enabled(true);
        let (_, counted) = call("protean.query_traces", json!({"limit": 2})).await;
        assert_eq!(counted["result"]["structuredContent"]["enabled"], true);
        assert_eq!(counted["result"]["content"][0]["text"], "2 trace(s)");
        let (_, array) = call("protean.query_traces", json!([1])).await;
        assert_eq!(array["result"]["isError"], false, "no fields, so no filters");

        // Metrics follow Java's effective switch: aggregation needs capture as well.
        hub.metrics().set_enabled(true);
        hub.metrics().observe(Some("hello"), 200, 7, None, 4_000);
        hub.traces().set_enabled(false);
        let (_, off) = call("protean.module_metrics", json!({})).await;
        assert_eq!(off["result"]["structuredContent"], json!({"enabled": false, "metrics": []}));
        assert_eq!(
            off["result"]["content"][0]["text"],
            "metrics disabled (set protean.trace.metrics.enabled=true)"
        );
        hub.traces().set_enabled(true);
        let (_, one) = call("protean.module_metrics", json!({"moduleId": "hello"})).await;
        assert_eq!(one["result"]["structuredContent"]["enabled"], true);
        assert_eq!(one["result"]["structuredContent"]["metrics"][0]["moduleId"], "hello");
        assert_eq!(one["result"]["structuredContent"]["metrics"][0]["count"], 1);
        assert_eq!(one["result"]["content"][0]["text"], "1 module metric(s)");
        let (_, none) = call("protean.module_metrics", json!({"moduleId": "ghost"})).await;
        assert_eq!(none["result"]["structuredContent"]["metrics"], json!([]));
    }
    #[tokio::test]
    async fn mcp_config_tools_follow_the_protean_contract() {
        let list_tools = || {
            Request::post("/platform/mcp")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#))
                .unwrap()
        };
        let tool_names = |response: &Value| {
            response["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        let (_, bare) = send(router_with_mcp(Arc::new(Source), true), list_tools()).await;
        assert!(!tool_names(&bare).contains(&"config.list".to_owned()));

        let (service, flag) = config_service_with_bound_approval();
        let app = with_config(
            router_with_mcp(Arc::new(Source), true),
            service.clone(),
            Arc::new(PermissiveControlAuthorizer),
        );
        let (_, listed) = send(app.clone(), list_tools()).await;
        let names = tool_names(&listed);
        for name in ["config.list", "config.get", "config.set"] {
            assert!(names.contains(&name.to_owned()), "{name} is listed");
        }

        let (_, response) = send(app.clone(), mcp_call("config.list", json!({}))).await;
        assert_eq!(response["result"]["isError"], false);
        assert_eq!(response["result"]["content"][0]["text"], "64 config key(s)");
        assert_eq!(
            response["result"]["structuredContent"]["configs"].as_array().unwrap().len(),
            64
        );

        let (_, response) =
            send(app.clone(), mcp_call("config.get", json!({"key": "protean.trace.capacity"}))).await;
        assert_eq!(response["result"]["structuredContent"]["key"], "trace.capacity");
        assert_eq!(response["result"]["structuredContent"]["tier"], "LIVE");

        let (_, response) = send(app.clone(), mcp_call("config.get", json!({"key": "no.such.key"}))).await;
        assert_eq!(response["result"]["isError"], true);
        assert_eq!(response["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "INVALID_ARGUMENT");
        assert_eq!(
            response["result"]["content"][0]["text"],
            "[INVALID_ARGUMENT] unknown config key: no.such.key"
        );

        // A restart key alone is reported, not an error, and nothing changes.
        let (_, response) =
            send(app.clone(), mcp_call("config.set", json!({"changes": {"mcp.enabled": true}}))).await;
        assert_eq!(response["result"]["isError"], false);
        assert_eq!(
            response["result"]["structuredContent"]["outcomes"][0]["outcome"],
            "REQUIRES_RESTART"
        );
        assert_eq!(service.get("mcp.enabled").unwrap().value, false);

        // An unknown key aborts the batch atomically.
        let (_, response) = send(
            app.clone(),
            mcp_call(
                "config.set",
                json!({"changes": {"gate.approval.required": true, "bogus.key": 1}}),
            ),
        )
        .await;
        assert_eq!(response["result"]["isError"], true);
        // Outcomes keep the request order, as Java's LinkedHashMap does.
        let outcomes = &response["result"]["_meta"][MCP_PROBLEM_META_KEY]["outcomes"];
        assert_eq!(outcomes[0]["key"], "gate.approval.required");
        assert_eq!(outcomes[0]["outcome"], "NOT_APPLIED_BATCH_ABORTED");
        assert_eq!(outcomes[1]["outcome"], "REJECTED_UNKNOWN");
        assert!(!flag.load(std::sync::atomic::Ordering::SeqCst));

        let (_, response) = send(
            app.clone(),
            mcp_call("config.set", json!({"changes": {"gate.approval.required": true}})),
        )
        .await;
        assert_eq!(response["result"]["content"][0]["text"], "applied 1 key(s)");
        assert_eq!(response["result"]["structuredContent"]["applied"], true);
        assert!(flag.load(std::sync::atomic::Ordering::SeqCst));

        let (_, response) = send(app, mcp_call("config.set", json!({"changes": {}}))).await;
        assert_eq!(response["result"]["isError"], true);
    }
    #[tokio::test]
    async fn mcp_config_set_audits_the_principal_and_uses_the_authorizer() {
        let audit = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = audit.clone();
        let mut registry = protrus_config::ConfigRegistry::protean();
        registry
            .bind(
                "trace.enabled",
                Arc::new(protrus_config::FnCell { get: || json!(true), set: |_: &Value| {} }),
            )
            .unwrap();
        let service = Arc::new(protrus_config::ConfigService::new(registry).with_applied_hook(
            move |actor, keys| recorded.lock().unwrap().push((actor.to_owned(), keys.to_vec())),
        ));
        let authorizer = Arc::new(DenyAndRecordAuthorizer(Default::default()));
        let denied = with_config(
            router_with_mcp_and_authorizer(Arc::new(Source), true, authorizer.clone()),
            service.clone(),
            authorizer.clone(),
        );
        let (_, response) = send(
            denied,
            mcp_call("config.set", json!({"changes": {"trace.enabled": false}})),
        )
        .await;
        assert_eq!(response["result"]["isError"], true);
        assert_eq!(response["result"]["_meta"][MCP_PROBLEM_META_KEY]["code"], "PERMISSION_DENIED");
        assert_eq!(response["result"]["_meta"][MCP_PROBLEM_META_KEY]["tool"], "config.set");
        assert_eq!(authorizer.0.lock().unwrap()[0].1, ControlAction::Configure);
        assert!(audit.lock().unwrap().is_empty());

        let allowed = with_config(
            router_with_mcp(Arc::new(Source), true),
            service,
            Arc::new(PermissiveControlAuthorizer),
        )
        .layer(axum::Extension(AuthenticatedPrincipal("ops".into())));
        send(
            allowed,
            mcp_call("config.set", json!({"changes": {"trace.enabled": false}})),
        )
        .await;
        assert_eq!(
            audit.lock().unwrap().as_slice(),
            [("mcp:ops".to_owned(), vec!["trace.enabled".to_owned()])]
        );
    }
    #[tokio::test]
    async fn trace_stream_route_is_exposed_at_the_protean_path() {
        let hub = Arc::new(ConsoleStreamHub::start(
            Arc::new(TraceStore::new(4)),
            Arc::new(TraceMetrics::new(4, 8)),
            Arc::new(Source),
            || 10_000,
            ConsoleStreamSettings::default(),
        ));
        let response = trace_stream_router(hub)
            .oneshot(
                Request::get("/platform/traces/stream")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
    }
}

/// A `/platform/modules` failure, rendered as Java's `ProteanAdminErrorAdvice` renders a
/// `ProteanException`: an RFC 9457 problem whose status comes from its code (design 24
/// §Module error bodies).
#[derive(Debug)]
struct RestProblem {
    code: &'static str,
    detail: String,
    extensions: serde_json::Map<String, Value>,
}

impl RestProblem {
    fn new(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
            extensions: serde_json::Map::new(),
        }
    }

    /// Java's `IllegalArgumentException` mapping.
    fn invalid_argument(detail: impl Into<String>) -> Self {
        Self::new("INVALID_ARGUMENT", detail)
    }

    /// A failure Spring would answer with its default 500.
    fn internal(detail: impl Into<String>) -> Self {
        Self::new("INTERNAL_ERROR", detail)
    }

    /// `new ProteanException(MODULE_NOT_FOUND, id).with("moduleId", id)`.
    fn module_not_found(id: &ModuleId) -> Self {
        let mut problem = Self::new("MODULE_NOT_FOUND", format!("module not found: {id}"));
        problem
            .extensions
            .insert("moduleId".into(), json!(id.as_str()));
        problem
    }

    /// An authorizer denial, as on the other authorized REST routes (`forbidden_problem`).
    fn forbidden(detail: impl Into<String>) -> Self {
        Self::new("FORBIDDEN", detail)
    }

    /// `ErrorCode.httpStatus()`, with Rust's `FORBIDDEN` and Spring's 500 for the rest.
    fn status(&self) -> StatusCode {
        match self.code {
            "INVALID_ARGUMENT" | "MALFORMED_REQUEST" | "UNSUPPORTED_PROTOCOL_VERSION" => {
                StatusCode::BAD_REQUEST
            }
            "MODULE_NOT_FOUND" | "SHARED_LIB_NOT_FOUND" | "UNKNOWN_SESSION" => {
                StatusCode::NOT_FOUND
            }
            "GATE_FAILED" | "COMPILATION_FAILED" => StatusCode::UNPROCESSABLE_ENTITY,
            "PERMISSION_DENIED" | "DEBUG_DISABLED" | "FORBIDDEN" => StatusCode::FORBIDDEN,
            "STATE_CONFLICT" => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn body(&self) -> Value {
        let title = match self.code {
            "FORBIDDEN" => "Forbidden",
            "COMPILATION_FAILED" => "Compilation failed",
            code => mcp_error_code(code).1,
        };
        let mut body = json!({
            "type": format!("urn:protean:error:{}", self.code.to_ascii_lowercase().replace('_', "-")),
            "title": title,
            "status": self.status().as_u16(),
            "detail": self.detail,
            "code": self.code
        });
        if let Some(body) = body.as_object_mut() {
            body.extend(self.extensions.clone());
        }
        body
    }
}

/// A coded failure keeps its code; one without a code is Java's `IllegalStateException` (409).
impl From<ControlError> for RestProblem {
    fn from(error: ControlError) -> Self {
        match error {
            ControlError::Problem {
                code,
                detail,
                extensions,
            } => Self {
                code,
                detail,
                extensions,
            },
            ControlError::Message(message) => Self::new("STATE_CONFLICT", message),
        }
    }
}

impl IntoResponse for RestProblem {
    fn into_response(self) -> Response {
        problem_response(self.status(), self.body())
    }
}

fn invalid_module_id(error: impl std::fmt::Display) -> RestProblem {
    RestProblem::invalid_argument(error.to_string())
}

fn invalid_deploy(message: String) -> RestProblem {
    RestProblem::invalid_argument(message)
}

fn status_unavailable(message: String) -> RestProblem {
    RestProblem::internal(message)
}

fn module_not_found(id: &ModuleId) -> RestProblem {
    RestProblem::module_not_found(id)
}

async fn module(
    State(WebState { source, .. }): State<WebState>,
    Path(raw): Path<String>,
) -> Result<Json<ModuleStatus>, RestProblem> {
    let id = ModuleId::parse(raw).map_err(invalid_module_id)?;
    source
        .module(&id)
        .map_err(RestProblem::internal)?
        .map(|record| module_status(source.as_ref(), record))
        .map(Json)
        .ok_or_else(|| module_not_found(&id))
}
