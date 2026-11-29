//! Host services a module reaches through `protrus:module/bridge` (design 07 §6): Protrus's
//! counterpart of Protean's main-application shared beans. The embedding application registers
//! each service under an exact `(service, version)`; a module declares the ones it reaches in its
//! signed manifest (`bridged_services`, Protean `bridgedInterfaces`). An in-process module calls
//! them directly. A worker module reaches them over a private per-module socket while
//! `worker.rpc-bridge` is on (Protean's RPC bridge); a container module never does.

use protrus_core::ModuleRecord;
use protrus_runtime_wasm::{
    async_component_host::{AsyncBridgeCapability, AsyncBridgeService, BRIDGE_ROUTER, BridgeFuture},
    component_host::{BridgeFailure, BridgeLimits},
};
use protrus_runtime_worker::{BridgeCall, BridgeReply, transport};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::PathBuf,
    sync::{Arc, RwLock},
    thread,
    time::{Duration, Instant},
};

type ServiceKey = (String, String);

/// The host services modules may reach, shared by every module of a deployment.
#[derive(Clone, Default)]
pub struct HostBridgeServices {
    services: Arc<RwLock<BTreeMap<ServiceKey, Arc<dyn AsyncBridgeService>>>>,
}

impl HostBridgeServices {
    /// Registers `handler` as `service@version`; a later registration replaces it.
    pub fn register(
        &self,
        service: impl Into<String>,
        version: impl Into<String>,
        handler: Arc<dyn AsyncBridgeService>,
    ) -> Result<(), String> {
        let (service, version) = (service.into(), version.into());
        if service.is_empty() || version.is_empty() || service.contains('@') {
            return Err("a bridge service needs a name without '@' and a version".into());
        }
        self.services
            .write()
            .map_err(|_| "bridge service registry lock poisoned")?
            .insert((service, version), handler);
        Ok(())
    }

    fn get(&self, service: &str, version: &str) -> Option<Arc<dyn AsyncBridgeService>> {
        self.services
            .read()
            .ok()?
            .get(&(service.to_owned(), version.to_owned()))
            .cloned()
    }

    /// The capability of a module that declares `declared`: it reaches those services only, as
    /// registered at call time.
    pub fn capability_for(&self, declared: Vec<ServiceKey>) -> AsyncBridgeCapability {
        AsyncBridgeCapability {
            service: BRIDGE_ROUTER.into(),
            version: BRIDGE_ROUTER.into(),
            handler: Arc::new(ModuleBridge {
                services: self.clone(),
                declared: declared.into_iter().collect(),
            }),
            limits: BridgeLimits::default(),
        }
    }

    /// One call on behalf of a module that declares `declared`.
    pub async fn call(
        &self,
        declared: &BTreeSet<ServiceKey>,
        service: &str,
        version: &str,
        input: &[u8],
    ) -> Result<Vec<u8>, BridgeFailure> {
        if !declared.contains(&(service.to_owned(), version.to_owned())) {
            return Err(BridgeFailure {
                code: "not_found".into(),
                message: "bridge service/version is not declared by the module".into(),
            });
        }
        let handler = self.get(service, version).ok_or_else(|| BridgeFailure {
            code: "not_found".into(),
            message: "bridge service/version is not registered".into(),
        })?;
        handler.call(input).await
    }
}

struct ModuleBridge {
    services: HostBridgeServices,
    declared: BTreeSet<ServiceKey>,
}

impl AsyncBridgeService for ModuleBridge {
    fn call(&self, _input: &[u8]) -> BridgeFuture<'_> {
        Box::pin(async {
            Err(BridgeFailure {
                code: "not_found".into(),
                message: "bridge service/version is not registered".into(),
            })
        })
    }

    fn call_named<'a>(&'a self, service: &'a str, version: &'a str, input: &'a [u8]) -> BridgeFuture<'a> {
        Box::pin(self.services.call(&self.declared, service, version, input))
    }
}

const BRIDGE_ACCEPT_WINDOW: Duration = Duration::from_secs(10);

/// Serves one worker module's bridge calls on `path` (Protean's main `/__bridge/invoke` for that
/// worker): the worker connects once when it loads the module and sends `BridgeCall` frames; each
/// is answered from `services`, limited to the services the module declares. The socket is
/// owner-only in the host's private control directory.
pub fn start_worker_bridge_server(
    path: PathBuf,
    record: &ModuleRecord,
    declared: Vec<ServiceKey>,
    services: HostBridgeServices,
) -> Result<(), String> {
    if !path.is_absolute() {
        return Err("worker bridge socket path must be absolute".into());
    }
    if path.exists() {
        fs::remove_file(&path).map_err(|error| error.to_string())?;
    }
    let listener = UnixListener::bind(&path).map_err(|error| error.to_string())?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
        .map_err(|error| error.to_string())?;
    listener
        .set_nonblocking(true)
        .map_err(|error| error.to_string())?;
    let declared: BTreeSet<_> = declared.into_iter().collect();
    thread::Builder::new()
        .name(format!("worker-bridge-{}-{}", record.module_id, record.revision.0))
        .spawn(move || {
            let deadline = Instant::now() + BRIDGE_ACCEPT_WINDOW;
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if Instant::now() >= deadline {
                            let _ = fs::remove_file(&path);
                            return;
                        }
                        thread::sleep(Duration::from_millis(20));
                    }
                    Err(_) => return,
                }
            };
            drop(listener);
            let _ = fs::remove_file(&path);
            if stream.set_nonblocking(false).is_err() {
                return;
            }
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            // The session lasts as long as the module: the worker closes it when it unloads.
            while let Ok(call) = transport::read_frame::<_, BridgeCall>(&mut stream) {
                let reply = match call.validate() {
                    Err(error) => BridgeReply {
                        operation_id: call.operation_id.clone(),
                        output: None,
                        error_code: Some("protocol_error".into()),
                        error_message: Some(error.to_string()),
                    },
                    Ok(()) => match runtime.block_on(services.call(
                        &declared,
                        &call.service,
                        &call.version,
                        &call.input,
                    )) {
                        Ok(output) => BridgeReply {
                            operation_id: call.operation_id.clone(),
                            output: Some(output),
                            error_code: None,
                            error_message: None,
                        },
                        Err(failure) => BridgeReply {
                            operation_id: call.operation_id.clone(),
                            output: None,
                            error_code: Some(failure.code),
                            error_message: Some(failure.message),
                        },
                    },
                };
                if transport::write_frame(&mut stream, &reply).is_err() {
                    return;
                }
            }
        })
        .map_err(|error| error.to_string())?;
    Ok(())
}
