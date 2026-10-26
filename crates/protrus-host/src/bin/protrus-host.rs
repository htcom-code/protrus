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
        "oci-stdio" => serve_oci_stdio(config_path, listen_address).await?,
        "worker-stdio" => serve_worker_stdio(config_path, listen_address).await?,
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
    let deployment = WorkerProcessDeployment::from_config(config)?;
    deployment.reconcile_stored()?;
    let listener = tokio::net::TcpListener::bind(listen_address).await?;
    let application = deployment.application_with_identity_provider(authorizer, identity);
    axum::serve(listener, application)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn serve_worker_stdio(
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
    let deployment = WorkerProcessDeployment::from_config(config)?;
    deployment.reconcile_stored()?;
    let application = deployment.application_with_mcp_identity_provider(true, authorizer, identity);
    serve_stdio(application, listen_address).await
}

async fn serve_oci(
    config_path: PathBuf,
    listen_address: SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let config = HostBootstrapConfig::from_json_file(config_path)?;
    serve_oci_config(config, listen_address, false).await
}

async fn serve_oci_stdio(
    config_path: PathBuf,
    listen_address: SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let config = HostBootstrapConfig::from_json_file(config_path)?;
    serve_oci_config(config, listen_address, true).await
}

async fn serve_oci_config(
    config: HostBootstrapConfig,
    listen_address: SocketAddr,
    stdio: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let secret_path = config.control_secret_file.clone();
    let identity = identity_provider(config.identity.as_ref())?;
    let authorizer = Arc::new(HostControlAuthorizer::new(
        config
            .identity
            .as_ref()
            .map(|identity| identity.principal.clone()),
    ));
    let allowed_capabilities = config.allowed_capabilities.clone();
    let auto_restart = config.container_auto_restart;
    let watch_interval = Duration::from_millis(config.pair_watch_interval_ms);
    let bootstrap = DockerOciBootstrap::from_config(
        config,
        Arc::new(move || std::fs::read(&secret_path).map_err(|error| error.to_string())),
        allowed_capabilities,
    )?;
    let deployment = bootstrap.into_deployment(protrus_runtime_worker::MAX_PROXY_BODY_BYTES);
    let routes = deployment.router.clone();
    let worker_proxy = deployment.worker_proxy.clone();
    let watches = Arc::new(OciPairWatchRegistry::default());
    let control = Arc::new(deployment.control_plane(watches.clone()));
    let metrics = Arc::new(PairWatchMetrics::default());
    let _scheduler = OciPairWatchScheduler::start(
        watches,
        Arc::new(LiveAutoRestart::new(auto_restart)),
        watch_interval,
        Arc::new(PairWatchTelemetry::new(metrics)),
    )?;
    let application = apply_identity(
        protrus_web::router_with_worker_dispatch_and_mcp(
            control,
            routes,
            worker_proxy,
            stdio,
            authorizer,
        ),
        identity,
    );
    if stdio {
        return serve_stdio(application, listen_address).await;
    }
    let listener = tokio::net::TcpListener::bind(listen_address).await?;
    axum::serve(listener, application)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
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
    let deployment = AsyncWasmDeployment::from_config(config)?;
    let application = apply_identity(
        deployment.router_with_authorizer(false, authorizer),
        identity,
    );
    let listener = tokio::net::TcpListener::bind(listen_address).await?;
    axum::serve(listener, application)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn serve_stdio(
    application: axum::Router,
    listen_address: SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = tokio::net::TcpListener::bind(listen_address).await?;
    let http_application = application.clone();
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
        let response_body = axum::body::to_bytes(response.into_body(), 2 * 1024 * 1024).await?;
        if !response_body.is_empty() {
            std::io::stdout().write_all(&response_body)?;
            std::io::stdout().write_all(b"\n")?;
            std::io::stdout().flush()?;
        }
    }
    if let Some(session_id) = mcp_session_id {
        let request = Request::delete("/platform/mcp")
            .header("Mcp-Session-Id", session_id)
            .body(Body::empty())?;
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

impl ControlAuthorizer for HostControlAuthorizer {
    fn authorize(
        &self,
        principal: Option<&AuthenticatedPrincipal>,
        _action: ControlAction,
    ) -> Result<(), String> {
        if principal.is_some_and(|principal| {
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
