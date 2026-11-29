use axum::{
    body::Body,
    http::{Request, StatusCode, request::Parts},
    middleware::{self, Next},
};
use protrus_host::{
    AsyncWasmBootstrapConfig, AsyncWasmDeployment, DockerOciBootstrap, HostBootstrapConfig,
    HostIdentityBootstrapConfig, LiveAutoRestart, OciPairWatchRegistry, OciPairWatchScheduler,
    PairWatchMetrics, PairWatchTelemetry, WorkerProcessBootstrapConfig, WorkerProcessDeployment,
};
use protrus_host::db_scope::{DbScopeAdmin, PostgresDbScopeProvisioner};
use protrus_host::shared_lib::SharedLibStore;
use protrus_observe::TraceStore;
use protrus_web::{AuthenticatedPrincipal, ControlAction, ControlAuthorizer};
use std::{env, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tower::ServiceExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = env::args_os();
    let program = arguments.next().unwrap_or_default();
    let Some(config_path) = arguments.next() else {
        return Err(format!(
            "usage: {} <bootstrap-config.json> <listen-address>",
            program.to_string_lossy()
        )
        .into());
    };
    let Some(listen_address) = arguments.next() else {
        return Err(format!(
            "usage: {} <bootstrap-config.json> <listen-address>",
            program.to_string_lossy()
        )
        .into());
    };
    if arguments.next().is_some() {
        return Err("expected exactly a bootstrap config path and listen address".into());
    }

    let config_path = PathBuf::from(config_path);
    let mode_value: serde_json::Value = serde_json::from_slice(&std::fs::read(&config_path)?)?;
    protrus_host::reject_legacy_setting_fields(&mode_value)?;
    let mode = mode_value
        .get("execution_mode")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("oci");
    let listen_address: SocketAddr = listen_address
        .to_string_lossy()
        .parse()
        .map_err(|error| format!("invalid listen address: {error}"))?;
    match mode {
        "oci" => serve_oci(config_path, listen_address).await?,
        "worker" => serve_worker(config_path, listen_address).await?,
        "async-wasm" => serve_async_wasm(config_path, listen_address).await?,
        _ => return Err(format!("unsupported host execution_mode: {mode}").into()),
    }
    Ok(())
}

async fn serve_worker(
    config_path: PathBuf,
    listen_address: SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let config: WorkerProcessBootstrapConfig =
        serde_json::from_slice(&std::fs::read(config_path)?)?;
    let identity = identity_provider(config.identity.as_ref())?;
    let authorizer = Arc::new(HostControlAuthorizer::new(
        config
            .identity
            .as_ref()
            .map(|identity| identity.principal.clone()),
    ));
    let mut registry = protrus_host::config_registry(&config.config)?;
    // module-store.* report the store the host opens (design 03 §5).
    protrus_host::module_store::ModuleStoreSettings::resolve(
        &config.state_root,
        &config.config,
        config.module_store_url.as_deref(),
    )?
    .report(&registry)?;
    let mcp = McpTransport::from_registry(&registry);
    let admin_enabled = protrus_host::config_flag(&registry, "admin.enabled");
    let metadata = protrus_host::protected_resource_metadata(&mut registry)?;
    let shared_libs =
        SharedLibStore::from_registry(&registry, &config.state_root, config.trusted_signers()?)?;
    shared_libs.bind_config(&mut registry)?;
    let deployment =
        WorkerProcessDeployment::from_config_with_shared_libs(config, Some(shared_libs.clone()))?;
    deployment.bind_config(&mut registry)?;
    let scopes = deployment.scope_admin()?;
    if let Some(scopes) = &scopes {
        scopes.bind_config(&mut registry)?;
    }
    // Workers report guest traps through the proxy (design 17 §5.1), as reconcile may already
    // serve requests; in-process modules record into the same store.
    let trace_store = deployment.traces.clone();
    deployment
        .worker_proxy
        .record_traps_into(trace_store.traps().clone());
    // Interactive sessions run where the module runs: in its worker (design 17 §5.4), or in this
    // process for an in-process module (§5.3, design 30 D10).
    let idle_timeout = session_idle_timeout(&registry)?;
    let relay = protrus_host::worker_debug::WorkerDebugRelay::new(
        deployment.worker_proxy.clone(),
        deployment.service.clone(),
        idle_timeout,
    );
    let in_process_sessions = deployment.invocations.debug_sessions().clone();
    in_process_sessions.set_idle_timeout(idle_timeout);
    let sessions = protrus_host::worker_debug::ModeRoutedDebugBackend::new(
        deployment.modes.clone(),
        in_process_sessions,
        Arc::new(relay),
    );
    let debug = Arc::new(debug_surface(&registry, &trace_store).with_sessions(Arc::new(sessions)));
    deployment.reconcile_stored()?;
    let crash_watch = deployment.start_crash_watch()?;
    let traces =
        protrus_host::trace_surface(&mut registry, trace_store, deployment.service.clone())?;
    let service = deployment.service.clone();
    let mount = mcp.mount(&mut registry, move |listener| service.add_change_listener(listener))?;
    let application = with_scopes(
        protrus_web::with_debug_surface(
            protrus_web::router_with_mixed_dispatch_and_mcp(
                deployment.service.clone(),
                deployment.router.clone(),
                deployment.worker_proxy.clone(),
                deployment.invocations.clone(),
                mount,
                authorizer.clone(),
            ),
            debug,
        ),
        scopes,
        authorizer.clone(),
    );
    let application = protrus_web::with_shared_libs(application, shared_libs, authorizer.clone());
    let application = apply_identity(
        with_metadata(protrus_web::with_trace_surface(
            protrus_web::with_config(
                application,
                protrus_host::config_service(registry),
                authorizer,
            ),
            traces,
        ),
        metadata,
        ),
        identity,
    );
    let application = protrus_web::with_admin_rest(application, admin_enabled);
    let served = serve(application, listen_address, mcp).await;
    // Workers do not exit with the host; stop them as Protean's shutdown hook does.
    drop(crash_watch);
    deployment.shutdown_workers();
    served
}

async fn serve_oci(
    config_path: PathBuf,
    listen_address: SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let config = HostBootstrapConfig::from_json_file(config_path)?;
    let mut registry = protrus_host::config_registry(&config.config)?;
    // module-store.* report the store the host opens (design 03 §5).
    protrus_host::module_store::ModuleStoreSettings::resolve(
        &config.state_root,
        &config.config,
        config.module_store_url.as_deref(),
    )?
    .report(&registry)?;
    let mcp = McpTransport::from_registry(&registry);
    let admin_enabled = protrus_host::config_flag(&registry, "admin.enabled");
    let metadata = protrus_host::protected_resource_metadata(&mut registry)?;
    let shared_libs =
        SharedLibStore::from_registry(&registry, &config.state_root, config.trusted_signers()?)?;
    shared_libs.bind_config(&mut registry)?;
    let secret_path = config.control_secret_file.clone();
    let identity = identity_provider(config.identity.as_ref())?;
    let authorizer = Arc::new(HostControlAuthorizer::new(
        config
            .identity
            .as_ref()
            .map(|identity| identity.principal.clone()),
    ));
    let allowed_capabilities = config.allowed_capabilities.clone();
    let watch_interval = Duration::from_millis(config.pair_watch_interval_ms);
    let mut bootstrap = DockerOciBootstrap::from_config(
        config,
        Arc::new(move || std::fs::read(&secret_path).map_err(|error| error.to_string())),
        allowed_capabilities,
    )?;
    bootstrap.resolver.shared_libs = Some(shared_libs.clone());
    let deployment = bootstrap.into_deployment(protrus_runtime_worker::MAX_PROXY_BODY_BYTES);
    deployment.bind_config(&mut registry)?;
    let service = deployment.service.clone();
    let mount = mcp.mount(&mut registry, move |listener| service.add_change_listener(listener))?;
    let database_credentials = deployment.database_credentials.clone();
    let auto_restart = Arc::new(LiveAutoRestart::default());
    registry.bind("worker.container.auto-restart", auto_restart.clone())?;
    let routes = deployment.router.clone();
    let worker_proxy = deployment.worker_proxy.clone();
    // Containers report traps through the proxy; in-process modules record into the same store.
    let trace_store = deployment.traces.clone();
    worker_proxy.record_traps_into(trace_store.traps().clone());
    let invocations = deployment.invocations.clone();
    let modes = deployment.modes.clone();
    let watches = Arc::new(OciPairWatchRegistry::default());
    let control = Arc::new(deployment.control_plane(watches.clone()));
    // Interactive sessions run where the module runs: in its container worker (design 17 §5.4),
    // or in this process for an in-process module (§5.3, design 30 D10).
    let idle_timeout = session_idle_timeout(&registry)?;
    let relay = protrus_host::worker_debug::WorkerDebugRelay::new(
        worker_proxy.clone(),
        control.clone(),
        idle_timeout,
    );
    let in_process_sessions = invocations.debug_sessions().clone();
    in_process_sessions.set_idle_timeout(idle_timeout);
    let sessions = protrus_host::worker_debug::ModeRoutedDebugBackend::new(
        modes,
        in_process_sessions,
        Arc::new(relay),
    );
    let debug = Arc::new(debug_surface(&registry, &trace_store).with_sessions(Arc::new(sessions)));
    control.reconcile_stored()?;
    // Scope take-down uninstalls through the control plane so each pair is fenced as retiring.
    let scopes = database_credentials
        .map(|credentials| DbScopeAdmin::new(credentials, control.clone()).map(Arc::new))
        .transpose()?;
    if let Some(scopes) = &scopes {
        scopes.bind_config(&mut registry)?;
    }
    let traces = protrus_host::trace_surface(&mut registry, trace_store, control.clone())?;
    let metrics = Arc::new(PairWatchMetrics::default());
    let shutdown_control = control.clone();
    let scheduler = OciPairWatchScheduler::start(
        watches,
        auto_restart,
        watch_interval,
        Arc::new(PairWatchTelemetry::new(metrics)),
    )?;
    let application = with_scopes(
        protrus_web::with_debug_surface(
            protrus_web::router_with_mixed_dispatch_and_mcp(
                control,
                routes,
                worker_proxy,
                invocations,
                mount,
                authorizer.clone(),
            ),
            debug,
        ),
        scopes,
        authorizer.clone(),
    );
    let application = protrus_web::with_shared_libs(application, shared_libs, authorizer.clone());
    let application = apply_identity(
        with_metadata(protrus_web::with_trace_surface(
            protrus_web::with_config(
                application,
                protrus_host::config_service(registry),
                authorizer,
            ),
            traces,
        ),
        metadata,
        ),
        identity,
    );
    let application = protrus_web::with_admin_rest(application, admin_enabled);
    let served = serve(application, listen_address, mcp).await;
    // Containers are detached and outlive the host; retire them as Protean's shutdown hook does.
    drop(scheduler);
    shutdown_control.shutdown_pairs();
    served
}

async fn serve_async_wasm(
    config_path: PathBuf,
    listen_address: SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let config: AsyncWasmBootstrapConfig = serde_json::from_slice(&std::fs::read(config_path)?)?;
    let identity = identity_provider(config.identity.as_ref())?;
    let authorizer = Arc::new(HostControlAuthorizer::new(
        config
            .identity
            .as_ref()
            .map(|identity| identity.principal.clone()),
    ));
    let mut registry = protrus_host::config_registry(&config.config)?;
    // module-store.* report the store the host opens (design 03 §5).
    protrus_host::module_store::ModuleStoreSettings::resolve(
        &config.state_root,
        &config.config,
        config.module_store_url.as_deref(),
    )?
    .report(&registry)?;
    let mcp = McpTransport::from_registry(&registry);
    let admin_enabled = protrus_host::config_flag(&registry, "admin.enabled");
    let metadata = protrus_host::protected_resource_metadata(&mut registry)?;
    let shared_libs =
        SharedLibStore::from_registry(&registry, &config.state_root, config.trusted_signers()?)?;
    shared_libs.bind_config(&mut registry)?;
    let deployment = AsyncWasmDeployment::from_config_with_shared_libs(config, Some(shared_libs.clone()))?;
    deployment.bind_config(&mut registry)?;
    let traces = protrus_host::trace_surface(
        &mut registry,
        deployment.traces.clone(),
        deployment.control_plane_source(),
    )?;
    // Guest traps are captured in this process (design 17 §5).
    // Interactive sessions stop requests in this process too (design 17 §5.3).
    let sessions = deployment.invocations.debug_sessions().clone();
    sessions.set_idle_timeout(session_idle_timeout(&registry)?);
    let debug = Arc::new(debug_surface(&registry, &deployment.traces).with_sessions(sessions));
    let application = apply_identity(
        with_metadata(protrus_web::with_trace_surface(
            protrus_web::with_config(
                protrus_web::with_shared_libs(
                    protrus_web::with_debug_surface(
                        deployment.router_with_authorizer(
                            mcp.mount(&mut registry, |listener| deployment.add_change_listener(listener))?,
                            authorizer.clone(),
                        ),
                        debug,
                    ),
                    shared_libs,
                    authorizer.clone(),
                ),
                protrus_host::config_service(registry),
                authorizer,
            ),
            traces,
        ),
        metadata,
        ),
        identity,
    );
    let application = protrus_web::with_admin_rest(application, admin_enabled);
    serve(application, listen_address, mcp).await
}

/// `mcp.debug.session-idle-timeout` as the host reads it at startup: how long a request may stay
/// stopped before it resumes by itself.
fn session_idle_timeout(registry: &protrus_config::ConfigRegistry) -> Result<Duration, String> {
    match registry
        .get("mcp.debug.session-idle-timeout")
        .and_then(|entry| entry.value().as_str().map(str::to_owned))
    {
        Some(timeout) => protrus_runtime_wasm::debug_session::parse_iso_duration(&timeout)
            .map_err(|error| format!("mcp.debug.session-idle-timeout: {error}")),
        None => Ok(Duration::from_secs(30 * 60)),
    }
}

/// The debug tools over `traces`' guest traps, gated by `mcp.debug.enabled` as the host read
/// it at startup (design 17 §5.1).
fn debug_surface(
    registry: &protrus_config::ConfigRegistry,
    traces: &TraceStore,
) -> protrus_web::DebugSurface {
    let enabled = registry
        .get("mcp.debug.enabled")
        .and_then(|entry| entry.value().as_bool())
        .unwrap_or(false);
    protrus_web::DebugSurface::new(traces.traps().clone(), enabled)
}

/// Protean mounts `/.well-known/oauth-protected-resource` only when
/// `mcp.authorization.resource` is set (design 17 §4.6).
fn with_metadata(
    application: axum::Router,
    metadata: Option<Arc<protrus_web::ProtectedResourceMetadata>>,
) -> axum::Router {
    match metadata {
        Some(metadata) => protrus_web::with_protected_resource_metadata(application, metadata),
        None => application,
    }
}

/// Protean mounts `/platform/scopes` only under auto-provision, which in Protrus is a configured
/// `database_provisioning` (design 29).
fn with_scopes(
    application: axum::Router,
    scopes: Option<Arc<DbScopeAdmin<PostgresDbScopeProvisioner>>>,
    authorizer: Arc<HostControlAuthorizer>,
) -> axum::Router {
    match scopes {
        Some(scopes) => protrus_web::with_scopes(application, scopes, authorizer),
        None => application,
    }
}

/// Protean's `mcp.enabled` mounts `/platform/mcp`; `mcp.stdio` adds stdio only when MCP is
/// enabled, because Protean registers the stdio bean inside the enabled-only MCP configuration.
#[derive(Clone, Copy)]
struct McpTransport {
    http: bool,
    stdio: bool,
}

impl McpTransport {
    /// Mounts MCP over one session store, binds `mcp.strict-schema` (LIVE) to it, and hands its
    /// resource-update bridge to `listen`, the deployment's module-change listener (Protean's
    /// `McpResourceUpdateBridge`). `mcp.session.enabled` (restart tier) is read once here.
    fn mount(
        self,
        registry: &mut protrus_config::ConfigRegistry,
        listen: impl FnOnce(protrus_gate::ModuleChangeListener),
    ) -> Result<protrus_web::McpMount, String> {
        if !self.http {
            return Ok(protrus_web::McpMount::Off);
        }
        let store = Arc::new(if protrus_host::config_flag(registry, "mcp.session.enabled") {
            protrus_web::McpSessionStore::default()
        } else {
            protrus_web::McpSessionStore::without_sessions()
        });
        let (reader, writer) = (store.clone(), store.clone());
        registry.bind(
            "mcp.strict-schema",
            Arc::new(protrus_config::FnCell {
                get: move || serde_json::json!(reader.strict_schema()),
                set: move |value: &serde_json::Value| {
                    writer.set_strict_schema(value.as_bool().unwrap_or(false))
                },
            }),
        )?;
        let bridge = store.resource_update_bridge();
        listen(Arc::new(move |module_id: &protrus_core::ModuleId| {
            bridge(module_id.as_str())
        }));
        Ok(protrus_web::McpMount::On(store))
    }

    fn from_registry(registry: &protrus_config::ConfigRegistry) -> Self {
        let enabled = protrus_host::config_flag(registry, "mcp.enabled");
        Self {
            http: enabled,
            stdio: enabled && protrus_host::config_flag(registry, "mcp.stdio"),
        }
    }
}

async fn serve(
    application: axum::Router,
    listen_address: SocketAddr,
    mcp: McpTransport,
) -> Result<(), Box<dyn std::error::Error>> {
    if mcp.stdio {
        return serve_stdio(application, listen_address).await;
    }
    let listener = bind(listen_address).await?;
    axum::serve(listener, protrus_web::with_correlation_id(application))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

/// Binds the HTTP listener and reports the bound address on stderr (stdout carries MCP stdio),
/// so a host started on port 0 can be found.
async fn bind(listen_address: SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
    let listener = tokio::net::TcpListener::bind(listen_address).await?;
    eprintln!(
        "{}",
        serde_json::json!({
            "event": "protrus_host_listening",
            "address": listener.local_addr()?.to_string(),
        })
    );
    Ok(listener)
}

async fn serve_stdio(
    application: axum::Router,
    listen_address: SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = bind(listen_address).await?;
    // Only HTTP requests carry X-Request-Id: Java's CorrelationIdFilter is a servlet filter, which
    // the stdio transport does not pass through.
    let http_application = protrus_web::with_correlation_id(application.clone());
    let http_server = tokio::spawn(async move { axum::serve(listener, http_application).await });
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<String>(8);
    tokio::task::spawn_blocking(move || {
        use std::io::BufRead;
        let stdin = std::io::stdin();
        let mut input = stdin.lock();
        let mut line = String::new();
        loop {
            line.clear();
            match input.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if sender.blocking_send(line.clone()).is_err() {
                        break;
                    }
                }
            }
        }
    });
    use std::io::Write;
    let mut mcp_session_id: Option<String> = None;
    while let Some(mut line) = receiver.recv().await {
        while line.ends_with(['\r', '\n']) {
            line.pop();
        }
        if line.is_empty() {
            continue;
        }
        let message: serde_json::Value = match serde_json::from_str(&line) {
            Ok(message) => message,
            Err(_) => {
                println!(
                    "{{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{{\"code\":-32700,\"message\":\"Parse error\"}}}}"
                );
                std::io::stdout().flush()?;
                continue;
            }
        };
        if !message
            .get("method")
            .is_some_and(serde_json::Value::is_string)
            && (message.get("result").is_some() || message.get("error").is_some())
        {
            continue;
        }
        let body = serde_json::to_vec(&message)?;
        let mut request = Request::post("/platform/mcp")
            .header("content-type", "application/json")
            .body(Body::from(body))?;
        if let Some(session_id) = &mcp_session_id {
            request.headers_mut().insert(
                "Mcp-Session-Id",
                axum::http::HeaderValue::from_str(session_id)?,
            );
        }
        request
            .extensions_mut()
            .insert(AuthenticatedPrincipal("stdio-local".into()));
        let response = application.clone().oneshot(request).await?;
        if let Some(session_id) = response.headers().get("Mcp-Session-Id") {
            mcp_session_id = Some(session_id.to_str()?.to_owned());
        }
        if response.status() == StatusCode::ACCEPTED {
            continue;
        }
        let streamed = response
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream"));
        let response_body = axum::body::to_bytes(response.into_body(), 2 * 1024 * 1024).await?;
        // A tools/call with a progress token answers as SSE; stdio writes each progress
        // notification, then the response, as its own line, as Protean's stdio server does.
        let lines: Vec<&[u8]> = if streamed {
            response_body
                .split(|byte| *byte == b'\n')
                .filter_map(|line| line.strip_prefix(b"data: ".as_slice()))
                .collect()
        } else {
            vec![&response_body[..]]
        };
        for line in lines.into_iter().filter(|line| !line.is_empty()) {
            std::io::stdout().write_all(line)?;
            std::io::stdout().write_all(b"\n")?;
        }
        std::io::stdout().flush()?;
    }
    if let Some(session_id) = mcp_session_id {
        // The session belongs to the stdio principal, so only that principal can end it.
        let mut request = Request::delete("/platform/mcp")
            .header("Mcp-Session-Id", session_id)
            .body(Body::empty())?;
        request
            .extensions_mut()
            .insert(AuthenticatedPrincipal("stdio-local".into()));
        let _ = application.clone().oneshot(request).await;
    }
    http_server.abort();
    Ok(())
}

type HostIdentityProvider =
    Arc<dyn Fn(&Parts) -> Option<AuthenticatedPrincipal> + Send + Sync + 'static>;

fn identity_provider(
    identity: Option<&HostIdentityBootstrapConfig>,
) -> Result<HostIdentityProvider, Box<dyn std::error::Error>> {
    let Some(identity) = identity else {
        return Ok(Arc::new(|_| None));
    };
    let token = std::fs::read(&identity.bearer_token_file)?;
    let token = trim_newline(token);
    let principal = identity.principal.clone();
    Ok(Arc::new(move |parts: &Parts| {
        let supplied = parts
            .headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .map(str::as_bytes);
        supplied
            .filter(|supplied| constant_time_equal(&token, supplied))
            .map(|_| AuthenticatedPrincipal(principal.clone()))
    }))
}

fn trim_newline(mut token: Vec<u8>) -> Vec<u8> {
    while matches!(token.last(), Some(b'\r' | b'\n')) {
        token.pop();
    }
    token
}

fn constant_time_equal(expected: &[u8], supplied: &[u8]) -> bool {
    let mut difference = expected.len() ^ supplied.len();
    for index in 0..expected.len().max(supplied.len()) {
        difference |=
            usize::from(*expected.get(index).unwrap_or(&0) ^ *supplied.get(index).unwrap_or(&0));
    }
    difference == 0
}

struct HostControlAuthorizer {
    principal: Option<String>,
}

impl HostControlAuthorizer {
    fn new(principal: Option<String>) -> Self {
        Self { principal }
    }
}

/// The host binary's policy: reads are as open over MCP as `GET /platform/*` is over REST, and
/// every change needs the configured identity (or local stdio).
impl ControlAuthorizer for HostControlAuthorizer {
    fn authorize(
        &self,
        principal: Option<&AuthenticatedPrincipal>,
        action: ControlAction,
        _module_id: Option<&str>,
    ) -> Result<(), String> {
        if action == ControlAction::Read
            || principal.is_some_and(|principal| {
            principal.0 == "stdio-local" || self.principal.as_deref() == Some(&principal.0)
        }) {
            Ok(())
        } else {
            Err("authenticated host identity is required".into())
        }
    }
}

fn apply_identity(
    application: axum::Router,
    identity_provider: HostIdentityProvider,
) -> axum::Router {
    application.layer(middleware::from_fn(
        move |request: axum::extract::Request, next: Next| {
            let identity_provider = identity_provider.clone();
            async move {
                let (mut parts, body) = request.into_parts();
                if let Some(principal) = identity_provider(&parts) {
                    parts.extensions.insert(principal);
                }
                next.run(axum::extract::Request::from_parts(parts, body))
                    .await
            }
        },
    ))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl-C handler");
    };
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {},
            _ = terminate.recv() => {},
        }
    }
    #[cfg(not(unix))]
    ctrl_c.await;
}
