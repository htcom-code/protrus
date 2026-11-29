//! Host composition boundaries. This crate owns no public HTTP surface and
//! never recreates OCI runtimes directly; it connects host observation to the
//! deployment owner's persisted, signed-record reconciliation.

use ed25519_dalek::VerifyingKey;
use protrus_artifact::{ArtifactDigest, ArtifactRepository, FsArtifactRepository, SignedArtifact};
use protrus_core::{
    DependencyRegistry, ModuleId, ModuleRecord, ModuleStore, Revision, RuntimeBackend, RuntimeError,
};
pub mod bridge;
pub mod db_scope;
pub mod module_store;
pub mod runtime_config;
pub mod shared_lib;
pub mod worker_debug;
mod worker_stream;

pub use runtime_config::{
    approval_cell, config_flag, config_registry, config_service, protected_resource_metadata,
    reject_legacy_setting_fields, trace_surface,
};
use db_scope::{DbScopeAdmin, DbScopeCredentialLifecycle, PostgresDbScopeProvisioner, ScopeRegistry};

use protrus_gate::{
    CapabilityPolicyGate, DeploymentService, GatePipeline, GateSwitches, SignatureGate,
};
use protrus_observe::TraceStore;
use protrus_router::RouteRegistry;
use protrus_runtime_oci::{
    DockerCliEngine, DockerGateway, OciContainer, OciCrashWatcher, OciEngine, OciHttpWorkerRuntime,
    OciSecurityProfile, OciWorkerLaunch, StoredReconcileTrigger,
};
use protrus_runtime_wasm::component_host::HttpLimits;
use protrus_runtime_wasm::{
    async_component_host::{
        AsyncComponentInvocationRegistry, AsyncDatabaseCapability, AsyncStreamBridgeRegistry,
    },
    request_db::{AsyncDbExecutor, DbPolicy},
};
use protrus_runtime_worker::{PROTOCOL_VERSION, WorkerExpectation, WorkerHttpProxy};
use protrus_runtime_worker::{
    WorkerLaunch, WorkerProcessConfig, WorkerProcessResolver, WorkerProcessRuntimeFactory,
};
use module_store::HostModuleStore;
#[allow(unused_imports)]
use protrus_store_fs::FsModuleStore;
use protrus_store_sqlx::SqliteExecutor;
use protrus_web::{
    ApprovalSource, ArtifactSource, ControlError, ControlPlaneSource, DeploySource,
    ModuleHistorySource, ModuleListSource, ModuleRouteSource, ModuleStatusSource, RollbackSource,
    RouteInfo, UninstallSource,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::str::FromStr;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

/// Private deployment-file shape for the host binary. It creates no public
/// control-plane field and is intentionally distinct from a module manifest.
#[derive(Clone, Debug, Deserialize)]
pub struct HostBootstrapConfig {
    pub state_root: PathBuf,
    /// Protean `module-store.backend=jdbc`: the SQL module store's URL (`sqlite:`, `postgres:` or
    /// `mysql:`), where Protean uses `spring.datasource` (design 03 §5). Absent keeps the file store.
    #[serde(default)]
    pub module_store_url: Option<String>,
    pub artifact_root: PathBuf,
    pub control_socket_root: PathBuf,
    pub control_secret_file: PathBuf,
    pub worker_image_digest: String,
    pub gateway_image_digest: String,
    pub gateway_profile_artifact_digest: String,
    pub worker_network: String,
    #[serde(default)]
    pub worker_command: Vec<String>,
    #[serde(default)]
    pub gateway_command: Vec<String>,
    #[serde(default)]
    pub allowed_capabilities: BTreeSet<String>,
    #[serde(default = "default_pair_watch_interval_ms")]
    pub pair_watch_interval_ms: u64,
    pub trusted_signers_hex: BTreeMap<String, String>,
    #[serde(default)]
    pub database_provisioning: Option<DatabaseProvisioningBootstrapConfig>,
    /// Initial values of Protean config keys, e.g. `{"gate.approval.required": true}`
    /// (design 30 D3). The host seeds the registry from it (`config_registry`) and each
    /// deployment binds its consumers (`bind_config`).
    #[serde(default)]
    pub config: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub identity: Option<HostIdentityBootstrapConfig>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct HostIdentityBootstrapConfig {
    pub principal: String,
    pub bearer_token_file: PathBuf,
}

fn validate_identity(identity: Option<&HostIdentityBootstrapConfig>) -> Result<(), String> {
    if let Some(identity) = identity {
        if identity.principal.trim().is_empty() || !identity.bearer_token_file.is_absolute() {
            return Err("host identity requires a principal and absolute bearer token path".into());
        }
        let metadata = std::fs::metadata(&identity.bearer_token_file)
            .map_err(|_| "host bearer token file is missing".to_owned())?;
        if !metadata.is_file() {
            return Err("host bearer token path must be a regular file".into());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(
                    "host bearer token file must not be accessible by group or others".into(),
                );
            }
        }
        let token = std::fs::read(&identity.bearer_token_file)
            .map_err(|_| "host bearer token file cannot be read".to_owned())?;
        if token.iter().all(u8::is_ascii_whitespace) {
            return Err("host bearer token file is empty".into());
        }
    }
    Ok(())
}

fn default_pair_watch_interval_ms() -> u64 {
    1_000
}

impl HostBootstrapConfig {
    pub fn from_json_file(path: impl AsRef<std::path::Path>) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|error| error.to_string())?;
        let config: Self = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), String> {
        if !self.state_root.is_absolute()
            || !self.artifact_root.is_absolute()
            || !self.control_socket_root.is_absolute()
            || !self.control_secret_file.is_absolute()
        {
            return Err("host bootstrap paths must be absolute".into());
        }
        if !self.worker_image_digest.starts_with("sha256:")
            || !self.gateway_image_digest.starts_with("sha256:")
            || !self.gateway_profile_artifact_digest.starts_with("sha256:")
            || self.worker_network.is_empty()
        {
            return Err(
                "host bootstrap requires pinned images, profile digest, and worker network".into(),
            );
        }
        if let Some(database) = &self.database_provisioning {
            validate_database_provisioning(database)?;
        }
        validate_identity(self.identity.as_ref())?;
        self.trusted_signers().map(|_| ()).and_then(|_| {
            if self.pair_watch_interval_ms == 0 {
                Err("pair watch interval must be non-zero".into())
            } else {
                Ok(())
            }
        })
    }

    pub fn trusted_signers(&self) -> Result<BTreeMap<String, VerifyingKey>, String> {
        self.trusted_signers_hex
            .iter()
            .map(|(id, encoded)| {
                let bytes = hex_decode(encoded)?;
                let bytes: [u8; 32] = bytes
                    .try_into()
                    .map_err(|_| format!("trusted signer {id} must be a 32-byte hex key"))?;
                VerifyingKey::from_bytes(&bytes)
                    .map(|key| (id.clone(), key))
                    .map_err(|error| error.to_string())
            })
            .collect()
    }
}

/// Private configuration for the explicitly selected async Wasm production topology. Database
/// URLs and scope grants are host-owned; neither is read from signed module artifacts.
#[derive(Clone, Debug, Deserialize)]
pub struct AsyncWasmBootstrapConfig {
    pub state_root: PathBuf,
    /// Protean `module-store.backend=jdbc`: the SQL module store's URL (`sqlite:`, `postgres:` or
    /// `mysql:`), where Protean uses `spring.datasource` (design 03 §5). Absent keeps the file store.
    #[serde(default)]
    pub module_store_url: Option<String>,
    pub artifact_root: PathBuf,
    pub trusted_signers_hex: BTreeMap<String, String>,
    #[serde(default)]
    pub allowed_capabilities: BTreeSet<String>,
    /// Scope name to host-owned SQLite connection URL, for example `sqlite:///srv/db/a.sqlite`.
    #[serde(default)]
    pub sqlite_scopes: BTreeMap<String, String>,
    /// Exact module ID to scopes granted to that module's revisions.
    #[serde(default)]
    pub module_db_scopes: BTreeMap<String, BTreeSet<String>>,
    /// Initial values of Protean config keys, e.g. `{"gate.approval.required": true}`
    /// (design 30 D3). The host seeds the registry from it (`config_registry`) and each
    /// deployment binds its consumers (`bind_config`).
    #[serde(default)]
    pub config: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub identity: Option<HostIdentityBootstrapConfig>,
}

impl AsyncWasmBootstrapConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.state_root.is_absolute() || !self.artifact_root.is_absolute() {
            return Err("async Wasm bootstrap paths must be absolute".into());
        }
        validate_identity(self.identity.as_ref())?;
        for (scope, url) in &self.sqlite_scopes {
            if scope.is_empty() {
                return Err("async Wasm database scope names cannot be empty".into());
            }
            let options = SqliteConnectOptions::from_str(url)
                .map_err(|error| format!("invalid SQLite pool URL for scope {scope}: {error}"))?;
            if !options.get_filename().is_absolute() {
                return Err(format!(
                    "SQLite database path for scope {scope} must be absolute"
                ));
            }
        }
        for (module, scopes) in &self.module_db_scopes {
            ModuleId::parse(module).map_err(|error| error.to_string())?;
            if scopes.is_empty()
                || scopes
                    .iter()
                    .any(|scope| !self.sqlite_scopes.contains_key(scope))
            {
                return Err(format!(
                    "module {module} references an unknown or empty database scope grant"
                ));
            }
        }
        self.trusted_signers().map(|_| ())
    }

    pub fn trusted_signers(&self) -> Result<BTreeMap<String, VerifyingKey>, String> {
        self.trusted_signers_hex
            .iter()
            .map(|(id, encoded)| {
                let bytes = hex_decode(encoded)?;
                let bytes: [u8; 32] = bytes
                    .try_into()
                    .map_err(|_| format!("trusted signer {id} must be a 32-byte hex key"))?;
                VerifyingKey::from_bytes(&bytes)
                    .map(|key| (id.clone(), key))
                    .map_err(|error| error.to_string())
            })
            .collect()
    }
}

/// Runs the unit tests a component bundles (Protean promotion gate 1), linking the shared libs
/// its manifest names at their current generation, as the deploy will bind them.
pub struct WasmUnitTestRunner {
    pub shared_libs: Option<Arc<shared_lib::SharedLibStore>>,
}

impl protrus_gate::UnitTestRunner for WasmUnitTestRunner {
    fn run(
        &self,
        _request: &protrus_gate::DeployRequest,
        artifact: &SignedArtifact,
        capture_output: bool,
    ) -> Result<protrus_gate::UnitTestReport, String> {
        use protrus_gate::SharedLibCatalog;
        let manifest = &artifact.bundle.manifest;
        let component = artifact
            .bundle
            .files
            .get("component.wasm")
            .ok_or_else(|| "signed artifact is missing component.wasm".to_owned())?;
        let libs = match (&self.shared_libs, manifest.dependencies.is_empty()) {
            (_, true) => Vec::new(),
            (None, false) => return Err("the module links shared libs but this host has no shared-lib store".into()),
            (Some(store), false) => {
                let generations = manifest
                    .dependencies
                    .iter()
                    .map(|dependency| {
                        store
                            .current(&dependency.name)
                            .ok_or_else(|| format!("shared lib {} is not stored", dependency.name))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                store.linked_libs(&generations)?
            }
        };
        let run = protrus_runtime_wasm::unit_tests::run_component_tests(
            component,
            &libs,
            &manifest.tests,
            capture_output,
        )?;
        Ok(protrus_gate::UnitTestReport {
            succeeded: run.succeeded,
            failed: run.failed,
            failures: run.failures,
            output: run.output,
        })
    }
}

struct AsyncWasmActivation {
    invocations: Arc<AsyncComponentInvocationRegistry>,
    traces: Arc<TraceStore>,
    limits: HttpLimits,
    module_scopes: BTreeMap<String, BTreeSet<String>>,
    executor: Option<Arc<dyn AsyncDbExecutor>>,
    stream_bridges: AsyncStreamBridgeRegistry,
    shared_libs: Option<Arc<shared_lib::SharedLibStore>>,
    /// Where a dependent finds the component of each LIBRARY it `uses` (design 01 §6).
    artifacts: Arc<dyn ArtifactRepository>,
    /// The host services modules reach through `bridge.call` (design 07 §6).
    bridge_services: bridge::HostBridgeServices,
}

impl AsyncWasmActivation {
    /// The components of the LIBRARY generations `record` is bound to, linked like shared libs.
    fn linked_libraries(&self, record: &ModuleRecord) -> Result<Vec<protrus_runtime_wasm::shared_lib::LinkedSharedLib>, String> {
        record
            .dependency_generations
            .iter()
            .filter_map(|generation| generation.as_library())
            .map(|(module_id, _, digest)| {
                let library = self
                    .artifacts
                    .load(&protrus_artifact::ArtifactDigest(digest.to_owned()))
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| format!("library {module_id} artifact {digest} is not stored"))?;
                let bytes = library
                    .bundle
                    .files
                    .get("component.wasm")
                    .ok_or_else(|| format!("library {module_id} is missing component.wasm"))?;
                Ok(protrus_runtime_wasm::shared_lib::LinkedSharedLib {
                    name: module_id.to_owned(),
                    bytes: bytes.clone().into(),
                })
            })
            .collect()
    }
}

impl protrus_gate::DataPlaneActivation for AsyncWasmActivation {
    fn activate(&self, record: &ModuleRecord, artifact: &SignedArtifact) -> Result<(), String> {
        let component = artifact
            .bundle
            .files
            .get("component.wasm")
            .ok_or_else(|| "signed artifact is missing component.wasm".to_owned())?;
        let manifest = &artifact.bundle.manifest;
        if manifest.is_library() {
            // A LIBRARY serves nothing: activating it publishes its generation (Protean). Check
            // now that dependents will be able to link it.
            return protrus_runtime_wasm::shared_lib::preflight_library(
                &protrus_runtime_wasm::shared_lib::LinkedSharedLib {
                    name: record.module_id.as_str().to_owned(),
                    bytes: component.clone().into(),
                },
                &manifest.exports,
            );
        }
        let mut shared_libs = self.linked_libraries(record)?;
        if let Some(store) = &self.shared_libs {
            shared_libs.extend(store.linked_libs(&record.dependency_generations)?);
        }
        match artifact.bundle.manifest.component_abi_version {
            1 => protrus_runtime_wasm::async_component_host::preflight_async_component_linked(
                component,
                &shared_libs,
            )?,
            2 => protrus_runtime_wasm::async_component_host::preflight_http_stream_component_linked(
                component,
                &shared_libs,
            )?,
            version => return Err(format!("unsupported component ABI version {version}")),
        }
        if let Some(scope) = artifact.bundle.manifest.scope.as_deref() {
            // Java `InProcessIsolation.checkScope` rejects a scoped in-process module only under
            // auto-provision. This topology never provisions, so the scope is inert: warn and
            // keep serving, as Java does with auto-provision off.
            eprintln!(
                "{{\"event\":\"protrus_wasm_scope_ignored\",\"module_id\":{},\"scope\":{}}}",
                json_string(record.module_id.as_str()),
                json_string(scope)
            );
        }
        let requests_database = artifact
            .bundle
            .manifest
            .capabilities
            .iter()
            .any(|capability| capability == "db");
        let database = if requests_database {
            let executor = self.executor.as_ref().ok_or_else(|| {
                "artifact requests database capability but no SQLite scopes are configured"
                    .to_owned()
            })?;
            let scopes = self
                .module_scopes
                .get(record.module_id.as_str())
                .ok_or_else(|| {
                    "artifact requests database capability but the module has no host scope grant"
                        .to_owned()
                })?;
            Some(AsyncDatabaseCapability::new(
                executor.clone(),
                DbPolicy {
                    allowed_scopes: scopes.clone(),
                    ..DbPolicy::default()
                },
            ))
        } else {
            None
        };
        self.invocations
            .install_verified_artifact_with_capabilities(
                record.clone(),
                artifact,
                self.limits,
                10_000_000,
                Duration::from_secs(30),
                self.traces.clone(),
                database,
                self.stream_bridges.clone(),
                shared_libs,
                // Protean's in-process module reaches the main's shared beans directly.
                artifact
                    .bundle
                    .manifest
                    .bridged_service_keys()
                    .filter(|keys| !keys.is_empty())
                    .map(|keys| self.bridge_services.capability_for(keys)),
            )
            .map(|_| ())
    }

    fn deactivate(&self, record: &ModuleRecord) {
        self.invocations.remove(&record.module_id, &record.revision);
    }
}

#[derive(Clone)]
struct AsyncWasmRuntimeBackend;

impl RuntimeBackend for AsyncWasmRuntimeBackend {
    fn prepare(&self, _record: &ModuleRecord) -> Result<(), RuntimeError> {
        Ok(())
    }
    fn verify(&self, _record: &ModuleRecord) -> Result<(), RuntimeError> {
        Ok(())
    }
    fn activate(&self, _record: &ModuleRecord) -> Result<(), RuntimeError> {
        Ok(())
    }
    fn drain_and_stop(&self, _record: &ModuleRecord) -> Result<(), RuntimeError> {
        Ok(())
    }
    /// Components run inside the host process, which Java reports as the `main` runtime.
    fn runtime_id(&self, _record: &ModuleRecord) -> Option<String> {
        Some("main".into())
    }
}

type AsyncWasmService = DeploymentService<HostModuleStore, AsyncWasmRuntimeBackend>;

/// Protean's `SharedLibInvalidator` (design 17 §4.4): after a lib is replaced or removed, and
/// while `module.shared-lib.eager-invalidation` is on, each module bound to the previous bytes is
/// redeployed against the store as it is now; then blobs nothing uses are dropped.
fn invalidate_on_shared_lib_change<S, B>(
    service: &Arc<DeploymentService<S, B>>,
    store: &Arc<shared_lib::SharedLibStore>,
) where
    S: protrus_core::ModuleStore + 'static,
    B: RuntimeBackend + 'static,
{
    let (service, weak_store) = (Arc::downgrade(service), Arc::downgrade(store));
    store.add_change_listener(Arc::new(move |previous| {
        let (Some(service), Some(store)) = (service.upgrade(), weak_store.upgrade()) else {
            return;
        };
        if store.eager_invalidation() {
            let names: std::collections::BTreeSet<_> = previous
                .iter()
                .filter_map(protrus_core::GenerationId::as_shared_lib)
                .map(|(name, _)| name)
                .collect();
            for name in names {
                let outcomes = service.rebind_shared_lib(name).unwrap_or_else(|error| {
                    eprintln!(
                        "{}",
                        serde_json::json!({
                            "event": "protrus_shared_lib_rebind_error",
                            "lib": name,
                            "error": error.to_string(),
                        })
                    );
                    Vec::new()
                });
                for (module_id, outcome) in outcomes {
                    eprintln!(
                        "{}",
                        serde_json::json!({
                            "event": "protrus_shared_lib_rebind",
                            "lib": name,
                            "module_id": module_id.as_str(),
                            "outcome": match &outcome {
                                Ok(()) => "rebound".to_owned(),
                                Err(error) => format!("sticky: {error}"),
                            },
                        })
                    );
                }
            }
        }
        collect_shared_lib_garbage(&service, &store);
    }));
}

fn collect_shared_lib_garbage<S, B>(
    service: &DeploymentService<S, B>,
    store: &shared_lib::SharedLibStore,
) where
    S: protrus_core::ModuleStore,
    B: RuntimeBackend,
{
    // Without the bound set nothing is safe to drop.
    if let Ok(bound) = service.bound_generations() {
        store.collect_garbage(&bound);
    }
}

/// Production composition for the opted-in async Wasm topology. It shares the canonical
/// deployment service, signed artifact repository, route registry, and async invocation registry.
pub struct AsyncWasmDeployment {
    service: Arc<AsyncWasmService>,
    /// The host services modules reach through `bridge.call`; the embedding application
    /// registers them (Protean's shared beans, design 07 §6).
    pub bridge_services: bridge::HostBridgeServices,
    /// This host serves `in-process` only; a manifest naming another mode is refused.
    modes: Arc<protrus_core::IsolationModes>,
    isolation_mode_configured: bool,
    pub invocations: Arc<AsyncComponentInvocationRegistry>,
    pub stream_bridges: AsyncStreamBridgeRegistry,
    /// Where component invocations record their requests; the host's trace surface reads it.
    pub traces: Arc<TraceStore>,
    gate_switches: Arc<GateSwitches>,
    trust_stores: Vec<Arc<protrus_gate::TrustStore>>,
}

impl AsyncWasmDeployment {
    pub fn from_config(config: AsyncWasmBootstrapConfig) -> Result<Self, String> {
        Self::from_config_with_shared_libs(config, None)
    }

    /// `from_config` whose modules link the shared libs they declare from `shared_libs`
    /// (design 17 §4.4). Without a store, a module that declares a lib does not deploy.
    pub fn from_config_with_shared_libs(
        config: AsyncWasmBootstrapConfig,
        shared_libs: Option<Arc<shared_lib::SharedLibStore>>,
    ) -> Result<Self, String> {
        config.validate()?;
        let trust = Arc::new(protrus_gate::TrustStore::new(config.trusted_signers()?));
        // `gate.signature.keys` reaches this deployment's signers and the lib store's alike.
        let trust_stores: Vec<_> = std::iter::once(trust.clone())
            .chain(shared_libs.as_ref().map(|store| store.trust()))
            .collect();
        let pools = config
            .sqlite_scopes
            .iter()
            .map(|(scope, url)| {
                SqlitePoolOptions::new()
                    .connect_lazy(url)
                    .map(|pool| (scope.clone(), pool))
                    .map_err(|error| format!("invalid SQLite pool URL for scope {scope}: {error}"))
            })
            .collect::<Result<BTreeMap<String, SqlitePool>, String>>()?;
        let executor: Option<Arc<dyn AsyncDbExecutor>> = if pools.is_empty() {
            None
        } else {
            Some(Arc::new(SqliteExecutor::new(pools)))
        };
        let invocations = Arc::new(AsyncComponentInvocationRegistry::default());
        let stream_bridges = AsyncStreamBridgeRegistry::default();
        let traces = Arc::new(TraceStore::new(10_000));
        let bridge_services = bridge::HostBridgeServices::default();
        let activation = Arc::new(AsyncWasmActivation {
            invocations: invocations.clone(),
            traces: traces.clone(),
            limits: HttpLimits::default(),
            module_scopes: config.module_db_scopes,
            executor,
            stream_bridges: stream_bridges.clone(),
            shared_libs: shared_libs.clone(),
            artifacts: Arc::new(FsArtifactRepository::new(&config.artifact_root)),
            bridge_services: bridge_services.clone(),
        });
        let routes = Arc::new(RouteRegistry::default());
        let (modes, isolation_mode_configured) = host_isolation_modes(
            &[protrus_core::IN_PROCESS_MODE],
            protrus_core::IN_PROCESS_MODE,
            &config.config,
        )?;
        let gate_switches = Arc::new(GateSwitches::default());
        let gates = GatePipeline::new(vec![
            Arc::new(SignatureGate::with_trust(trust.clone(), gate_switches.clone())),
            Arc::new(protrus_gate::UnitTestGate::new(
                Arc::new(WasmUnitTestRunner { shared_libs: shared_libs.clone() }),
                gate_switches.clone(),
            )),
            Arc::new(CapabilityPolicyGate::new(config.allowed_capabilities).following(gate_switches.clone())),
        ]);
        let service = DeploymentService::new_with_dependencies_and_artifacts(
            module_store::ModuleStoreSettings::resolve(&config.state_root, &config.config, config.module_store_url.as_deref())?.open()?,
            AsyncWasmRuntimeBackend,
            routes,
            gates,
            Arc::new(DependencyRegistry::default()),
            Arc::new(FsArtifactRepository::new(config.artifact_root)),
        )
        .with_data_plane_activation(activation)
        .with_isolation_modes(modes.clone())
        .with_libraries()
        .with_candidate_probe(Arc::new(
            protrus_web::DispatchCandidateProbe::for_async_components(invocations.clone()),
        ));
        let service = Arc::new(match &shared_libs {
            Some(catalog) => service.with_shared_lib_catalog(catalog.clone()),
            None => service,
        });
        startup_reconcile(&service)
            .map_err(|error| format!("async Wasm startup reconcile failed: {error}"))?;
        if let Some(store) = &shared_libs {
            invalidate_on_shared_lib_change(&service, store);
            collect_shared_lib_garbage(&service, store);
        }
        Ok(Self {
            service,
            bridge_services,
            modes,
            isolation_mode_configured,
            invocations,
            stream_bridges,
            traces,
            gate_switches,
            trust_stores,
        })
    }

    /// Binds the config keys this deployment consumes (design 30).
    pub fn bind_config(&self, registry: &mut protrus_config::ConfigRegistry) -> Result<(), String> {
        registry.bind("gate.approval.required", approval_cell(self.service.clone()))?;
        bind_isolation_mode(&self.modes, self.isolation_mode_configured, registry)?;
        runtime_config::bind_gate_switches(&self.gate_switches, registry)?;
        runtime_config::bind_signer_keys(&self.trust_stores, registry)?;
        let (get, set) = (
            self.invocations.request_timeout().clone(),
            self.invocations.request_timeout().clone(),
        );
        registry.bind(
            "module.request-timeout-ms",
            Arc::new(protrus_config::FnCell {
                get: move || serde_json::json!(get.millis()),
                set: move |value: &serde_json::Value| set.set_millis(value.as_u64().unwrap_or(0)),
            }),
        )
    }

    /// The status source behind `/platform`, shared by the REST and MCP surfaces.
    pub fn control_plane_source(&self) -> Arc<dyn ControlPlaneSource> {
        self.service.clone()
    }

    /// Protean `ModulePlatform.addChangeListener` on this deployment's service.
    pub fn add_change_listener(&self, listener: protrus_gate::ModuleChangeListener) {
        self.service.add_change_listener(listener);
    }

    pub fn router(&self) -> axum::Router {
        let source = self.control_plane_source();
        protrus_web::router(source).merge(protrus_web::component_dispatch_router_with_async(
            self.service.router().clone(),
            Arc::new(protrus_runtime_wasm::component_host::ComponentInvocationRegistry::default()),
            self.invocations.clone(),
        ))
    }

    pub fn router_with_authorizer(
        &self,
        mcp: impl Into<protrus_web::McpMount>,
        authorizer: Arc<dyn protrus_web::ControlAuthorizer>,
    ) -> axum::Router {
        let source: Arc<dyn ControlPlaneSource> = self.service.clone();
        protrus_web::router_with_mcp_and_authorizer(source, mcp, authorizer).merge(
            protrus_web::component_dispatch_router_with_async(
                self.service.router().clone(),
                Arc::new(
                    protrus_runtime_wasm::component_host::ComponentInvocationRegistry::default(),
                ),
                self.invocations.clone(),
            ),
        )
    }

    /// Submits a deployment through the same signed gate and lifecycle service used by `/platform`.
    pub fn deploy(
        &self,
        request: protrus_gate::DeployRequest,
    ) -> Result<protrus_gate::DeploymentOutcome, protrus_gate::DeploymentError> {
        self.service.deploy(request)
    }
}

fn hex_decode(value: &str) -> Result<Vec<u8>, String> {
    if !value.len().is_multiple_of(2) {
        return Err("hex value has odd length".into());
    }
    (0..value.len())
        .step_by(2)
        .map(|index| {
            u8::from_str_radix(&value[index..index + 2], 16).map_err(|error| error.to_string())
        })
        .collect()
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Adapts the deployment owner to the OCI crash-watcher callback. A host
/// launcher shares this value with every pair watcher; the deployment service
/// reloads signed artifacts and applies its revision fence before activation.
pub struct DeploymentReconcileTrigger<S: ModuleStore, B: RuntimeBackend> {
    service: Arc<DeploymentService<S, B>>,
}

/// Resolves only host-owned launch inputs for a persisted deployment record.
/// The record remains the lifecycle authority; this resolver must not read
/// image, command, network, or secret values from an artifact manifest.
pub trait OciLaunchResolver: Send + Sync {
    fn resolve(&self, record: &ModuleRecord) -> Result<ResolvedOciLaunch, String>;
}

#[derive(Clone, Debug)]
pub struct ResolvedOciLaunch {
    pub launch: OciWorkerLaunch,
    pub control_secret: Vec<u8>,
}

/// Reads the host-owned control secret after its file/OS handle policy has
/// been applied. The secret bytes never enter artifact metadata or Docker
/// command/environment configuration.
pub trait ControlSecretSource: Send + Sync {
    fn read_secret(&self) -> Result<Vec<u8>, String>;
}

/// Makes a verified artifact bundle available to the worker filesystem. This
/// happens only after its signature has been checked by the launch policy.
pub trait ArtifactMaterializer: Send + Sync {
    fn materialize(
        &self,
        digest: &ArtifactDigest,
        artifact: &SignedArtifact,
    ) -> Result<PathBuf, String>;
}

pub struct FsArtifactMaterializer {
    root: PathBuf,
}

impl FsArtifactMaterializer {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn target(&self, digest: &ArtifactDigest) -> Result<PathBuf, String> {
        let name = digest
            .0
            .strip_prefix("sha256:")
            .filter(|value| value.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .ok_or_else(|| "artifact digest must be sha256 hex".to_owned())?;
        Ok(self.root.join(name))
    }
}

impl ArtifactMaterializer for FsArtifactMaterializer {
    fn materialize(
        &self,
        digest: &ArtifactDigest,
        artifact: &SignedArtifact,
    ) -> Result<PathBuf, String> {
        if !self.root.is_absolute() {
            return Err("artifact materializer root must be absolute".into());
        }
        let actual = artifact
            .bundle
            .digest()
            .map_err(|error| error.to_string())?;
        if &actual != digest {
            return Err("materialized artifact digest does not match".into());
        }
        let target = self.target(digest)?;
        if target.exists() {
            return Ok(target);
        }
        let temporary = self
            .root
            .join(format!(".{}.tmp", digest.0.replace(':', "-")));
        std::fs::create_dir_all(&temporary).map_err(|error| error.to_string())?;
        for (relative, bytes) in &artifact.bundle.files {
            let path = temporary.join(relative);
            let parent = path
                .parent()
                .ok_or_else(|| "artifact path has no parent".to_owned())?;
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
            std::fs::write(&path, bytes).map_err(|error| error.to_string())?;
        }
        std::fs::create_dir_all(&self.root).map_err(|error| error.to_string())?;
        match std::fs::rename(&temporary, &target) {
            Ok(()) => Ok(target),
            Err(_) if target.exists() => {
                let _ = std::fs::remove_dir_all(&temporary);
                Ok(target)
            }
            Err(error) => {
                let _ = std::fs::remove_dir_all(&temporary);
                Err(error.to_string())
            }
        }
    }
}

impl<F> ControlSecretSource for F
where
    F: Fn() -> Result<Vec<u8>, String> + Send + Sync,
{
    fn read_secret(&self) -> Result<Vec<u8>, String> {
        self()
    }
}

/// Typed host bootstrap policy for a Docker/OCI worker profile. Artifact
/// signature and manifest capability checks are deliberately repeated here:
/// `RuntimeBackend` receives only a persisted record, not a signed artifact.
pub struct VerifiedOciLaunchPolicy {
    /// The worker image and container DB host, read at each spawn (shared with the engine).
    pub spawn: Arc<protrus_runtime_oci::OciSpawnSettings>,
    pub artifact_root: PathBuf,
    pub materializer: Arc<dyn ArtifactMaterializer>,
    pub control_socket_root: PathBuf,
    pub control_secret_file: PathBuf,
    pub security_profile: OciSecurityProfile,
    pub required_component_abi_version: u32,
    pub allowed_capabilities: BTreeSet<String>,
    pub artifacts: Arc<dyn ArtifactRepository>,
    pub trusted_signers: Arc<protrus_gate::TrustStore>,
    /// `gate.signature.required` and `gate.review-enabled`, shared with the promotion gates.
    pub gate_switches: Arc<GateSwitches>,
    pub control_secret: Arc<dyn ControlSecretSource>,
    pub database_credentials: Option<Arc<DbScopeCredentialLifecycle<PostgresDbScopeProvisioner>>>,
    /// The shared-lib store whose blobs a container reads its declared libs from (design 17
    /// §4.4). Without it, a module that declares a lib does not deploy.
    pub shared_libs: Option<Arc<shared_lib::SharedLibStore>>,
}

impl OciLaunchResolver for VerifiedOciLaunchPolicy {
    fn resolve(&self, record: &ModuleRecord) -> Result<ResolvedOciLaunch, String> {
        if !self.artifact_root.is_absolute()
            || !self.control_socket_root.is_absolute()
            || !self.control_secret_file.is_absolute()
        {
            return Err("OCI host paths must be absolute".into());
        }
        let signed = self
            .artifacts
            .load(&ArtifactDigest(record.artifact_digest.clone()))
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "persisted OCI artifact is unavailable".to_owned())?;
        // Each launch applies the gate switches current at that launch (design 30 D1/D4): an
        // unsigned artifact launches only while `gate.signature.required` is off, and a signature
        // that is present must verify either way (design 03 §4).
        if signed.is_unsigned() {
            if self.gate_switches.signature_required() {
                return Err("unsigned OCI artifact requires gate.signature.required=false".into());
            }
        } else {
            let key = self
                .trusted_signers
                .key(&signed.signer_key_id)
                .ok_or_else(|| format!("untrusted OCI artifact signer {}", signed.signer_key_id))?;
            signed.verify(&key).map_err(|error| error.to_string())?;
        }
        let digest = signed.bundle.digest().map_err(|error| error.to_string())?;
        if digest.0 != record.artifact_digest || signed.bundle.manifest.id != record.module_id {
            return Err("signed OCI artifact does not match deployment record".into());
        }
        if signed.bundle.manifest.component_abi_version != 1 {
            return Err("OCI worker currently supports component ABI version 1 only".into());
        }
        let granted_capabilities = signed
            .bundle
            .manifest
            .capabilities
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        if granted_capabilities.contains("db")
            && (record.scope.is_none() || self.database_credentials.is_none())
        {
            return Err(
                "OCI db capability requires a signed scope and database provisioning".into(),
            );
        }
        if signed.bundle.manifest.scope != record.scope {
            return Err("signed OCI artifact scope does not match deployment record".into());
        }
        if let (Some(scope), Some(credentials)) =
            (record.scope.as_deref(), self.database_credentials.as_ref())
        {
            credentials
                .registry()
                .check_deployable(scope, record.module_id.as_str())?;
        }
        if self.gate_switches.review_enabled()
            && !granted_capabilities.is_subset(&self.allowed_capabilities)
        {
            return Err("signed OCI artifact requests a disallowed capability".into());
        }
        let component = signed
            .bundle
            .files
            .get("component.wasm")
            .ok_or_else(|| "signed OCI artifact is missing component.wasm".to_owned())?;
        let secret = self.control_secret.read_secret()?;
        if secret.is_empty() {
            return Err("OCI control secret is empty".into());
        }
        let shared_lib_directory = shared_lib_directory(self.shared_libs.as_deref(), record)?;
        let artifact_directory = self.materializer.materialize(&digest, &signed)?;
        let (libraries, _) =
            worker_libraries(self.artifacts.as_ref(), self.materializer.as_ref(), record)?;
        let spawn = self.spawn.values();
        let database_credential_file = match &self.database_credentials {
            Some(credentials) => Some(
                credentials
                    .ensure_container_record_scope_with_host(record, &spawn.container_db_host)?
                    .path,
            ),
            None => None,
        };
        Ok(ResolvedOciLaunch {
            launch: OciWorkerLaunch {
                module_id: record.module_id.clone(),
                revision: record.revision.clone(),
                image_digest: spawn.image_digest,
                control_socket: worker_control_socket(&self.control_socket_root, record)?,
                artifact_directory,
                component_digest: format!("sha256:{}", hex_encode(&Sha256::digest(component))),
                control_secret_file: Some(self.control_secret_file.clone()),
                database_scope: record.scope.clone(),
                database_credential_file,
                shared_lib_directory,
                libraries,
                profile: self.security_profile.clone(),
                worker_expectation: WorkerExpectation {
                    protocol_version: PROTOCOL_VERSION,
                    artifact_digest: record.artifact_digest.clone(),
                    required_component_abi_version: self.required_component_abi_version,
                    granted_capabilities,
                    resolved_dependency_generations: record.dependency_generations.clone(),
                    revision: record.revision.clone(),
                },
            },
            control_secret: secret,
        })
    }
}

/// Host-private attestation for the gateway image. The signature artifact
/// carries only the image digest; gateway command and worker network remain
/// host configuration, never artifact-controlled values.
pub struct GatewayImageProvenance {
    pub image_digest: String,
    pub profile_artifact_digest: String,
    pub artifacts: Arc<dyn ArtifactRepository>,
    pub trusted_signers: BTreeMap<String, VerifyingKey>,
}

impl GatewayImageProvenance {
    pub fn verify(
        &self,
        worker_network: String,
        command: Vec<String>,
    ) -> Result<DockerGateway, String> {
        if !self.image_digest.starts_with("sha256:") {
            return Err("gateway image must be digest-pinned".into());
        }
        if worker_network.is_empty() {
            return Err("gateway worker network is required".into());
        }
        let signed = self
            .artifacts
            .load(&ArtifactDigest(self.profile_artifact_digest.clone()))
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "gateway profile artifact is unavailable".to_owned())?;
        let key = self
            .trusted_signers
            .get(&signed.signer_key_id)
            .ok_or_else(|| format!("untrusted gateway profile signer {}", signed.signer_key_id))?;
        signed.verify(key).map_err(|error| error.to_string())?;
        let digest = signed.bundle.digest().map_err(|error| error.to_string())?;
        if digest.0 != self.profile_artifact_digest {
            return Err("gateway profile artifact digest does not match".into());
        }
        if signed.bundle.manifest.kind != "gateway-profile" {
            return Err("gateway profile artifact has an invalid kind".into());
        }
        if signed
            .bundle
            .files
            .get("gateway-image.digest")
            .map(Vec::as_slice)
            != Some(self.image_digest.as_bytes())
        {
            return Err("gateway profile does not attest the configured image digest".into());
        }
        Ok(DockerGateway {
            image_digest: self.image_digest.clone(),
            worker_network,
            command,
        })
    }
}

/// Applies a provenance-verified gateway to a host Docker engine. This is the
/// supported bootstrap path for the egress-deny profile; callers cannot get a
/// gateway from this helper without completing signature verification first.
pub fn docker_engine_with_verified_gateway(
    mut engine: DockerCliEngine,
    provenance: &GatewayImageProvenance,
    worker_network: String,
    command: Vec<String>,
) -> Result<DockerCliEngine, String> {
    engine.gateway = Some(provenance.verify(worker_network, command)?);
    Ok(engine)
}

/// Fully host-owned assembly inputs for the OCI deployment backend. A caller
/// may use its `module_store`, `artifacts`, `engine`, and `resolver` to build
/// `DeploymentService<OciRuntimeFactory<...>>`; this value intentionally does
/// not start a public listener.
pub struct DockerOciBootstrap {
    pub module_store: HostModuleStore,
    pub artifacts: Arc<dyn ArtifactRepository>,
    pub engine: DockerCliEngine,
    pub resolver: VerifiedOciLaunchPolicy,
    trust: Arc<protrus_gate::TrustStore>,
    allowed_capabilities: BTreeSet<String>,
    gate_switches: Arc<GateSwitches>,
    /// This host serves `in-process` and `container`.
    modes: Arc<protrus_core::IsolationModes>,
    isolation_mode_configured: bool,
}

impl DockerOciBootstrap {
    pub fn from_config(
        config: HostBootstrapConfig,
        control_secret: Arc<dyn ControlSecretSource>,
        allowed_capabilities: BTreeSet<String>,
    ) -> Result<Self, String> {
        config.validate()?;
        let trusted_signers = config.trusted_signers()?;
        let trust = Arc::new(protrus_gate::TrustStore::new(trusted_signers.clone()));
        let database_credentials = build_db_scope_credentials(
            config.database_provisioning.as_ref(),
            &config.state_root,
            &config.config,
        )?;
        let artifacts: Arc<dyn ArtifactRepository> = Arc::new(
            protrus_artifact::FsArtifactRepository::new(&config.state_root),
        );
        let provenance = GatewayImageProvenance {
            image_digest: config.gateway_image_digest.clone(),
            profile_artifact_digest: config.gateway_profile_artifact_digest.clone(),
            artifacts: artifacts.clone(),
            trusted_signers: trusted_signers.clone(),
        };
        let spawn = Arc::new(protrus_runtime_oci::OciSpawnSettings::new(
            protrus_runtime_oci::OciSpawnValues {
                image_digest: config.worker_image_digest,
                container_db_host: config
                    .database_provisioning
                    .as_ref()
                    .map(|database| database.container_db_host.clone())
                    .unwrap_or_else(default_container_db_host),
                network: config.worker_network.clone(),
                ..Default::default()
            },
        ));
        let base_engine = DockerCliEngine {
            command: config.worker_command,
            spawn: spawn.clone(),
            ..Default::default()
        };
        let engine = docker_engine_with_verified_gateway(
            base_engine,
            &provenance,
            config.worker_network,
            config.gateway_command,
        )?;
        let resolver = VerifiedOciLaunchPolicy {
            spawn,
            artifact_root: config.artifact_root.clone(),
            materializer: Arc::new(FsArtifactMaterializer::new(config.artifact_root)),
            control_socket_root: config.control_socket_root,
            control_secret_file: config.control_secret_file,
            security_profile: OciSecurityProfile {
                run_as_non_root: true,
                read_only_rootfs: true,
                drop_all_capabilities: true,
                writable_tmpfs: vec!["/tmp".into()],
                private_control_network: true,
            },
            required_component_abi_version: 1,
            allowed_capabilities: allowed_capabilities.clone(),
            artifacts: artifacts.clone(),
            trusted_signers: trust.clone(),
            gate_switches: Arc::default(),
            control_secret,
            database_credentials,
            shared_libs: None,
        };
        // Protean's strategies on this host: `in-process` and `container`, `container` by default.
        let (modes, isolation_mode_configured) = host_isolation_modes(
            &[protrus_core::IN_PROCESS_MODE, protrus_runtime_oci::CONTAINER_MODE],
            protrus_runtime_oci::CONTAINER_MODE,
            &config.config,
        )?;
        Ok(Self {
            modes,
            isolation_mode_configured,
            module_store: module_store::ModuleStoreSettings::resolve(&config.state_root, &config.config, config.module_store_url.as_deref())?.open()?,
            artifacts,
            engine,
            gate_switches: resolver.gate_switches.clone(),
            resolver,
            trust,
            allowed_capabilities,
        })
    }

    /// Creates the single deployment owner used by a production Docker host.
    /// The same factory remains available for exact-pair supervision; public
    /// HTTP transport is deliberately assembled by the web host separately.
    pub fn into_deployment(self, max_response_body: usize) -> DockerOciDeployment {
        let router = Arc::new(RouteRegistry::default());
        let worker_proxy = Arc::new(WorkerHttpProxy::default());
        let engine = self.engine.clone();
        let database_credentials = self.resolver.database_credentials.clone();
        let shared_libs = self.resolver.shared_libs.clone();
        let trust = self.trust;
        // `gate.signature.keys` reaches this deployment's signers and the lib store's alike.
        let trust_stores: Vec<_> = std::iter::once(trust.clone())
            .chain(shared_libs.as_ref().map(|store| store.trust()))
            .collect();
        let factory = Arc::new(
            OciRuntimeFactory::new(self.engine, self.resolver)
                .with_data_plane(worker_proxy.clone(), max_response_body),
        );
        let gate_switches = self.gate_switches;
        let gates = GatePipeline::new(vec![
            Arc::new(SignatureGate::with_trust(trust.clone(), gate_switches.clone())),
            Arc::new(protrus_gate::UnitTestGate::new(
                Arc::new(WasmUnitTestRunner { shared_libs: shared_libs.clone() }),
                gate_switches.clone(),
            )),
            Arc::new(CapabilityPolicyGate::new(self.allowed_capabilities).following(gate_switches.clone())),
        ]);
        // In-process modules run in this process next to the container pairs (design 30 D10).
        let bridge_services = bridge::HostBridgeServices::default();
        let invocations = Arc::new(AsyncComponentInvocationRegistry::default());
        let traces = Arc::new(TraceStore::new(1));
        let in_process = Arc::new(InProcessActivation {
            modes: self.modes.clone(),
            inner: AsyncWasmActivation {
                invocations: invocations.clone(),
                traces: traces.clone(),
                limits: HttpLimits::default(),
                module_scopes: BTreeMap::new(),
                executor: None,
                stream_bridges: AsyncStreamBridgeRegistry::default(),
                shared_libs: shared_libs.clone(),
                artifacts: self.artifacts.clone(),
                bridge_services: bridge_services.clone(),
            },
        });
        let auto_provision = database_credentials.is_some();
        let service = DeploymentService::new_with_dependencies_and_artifacts(
            self.module_store,
            ModeRoutedBackend {
                modes: self.modes.clone(),
                out_of_process: factory.clone(),
            },
            router.clone(),
            gates,
            Arc::new(DependencyRegistry::default()),
            self.artifacts,
        )
        .with_isolation_modes(self.modes.clone())
        .with_auto_provision(Arc::new(move || auto_provision))
        .with_data_plane_activation(in_process)
        .with_libraries()
        .with_candidate_probe(Arc::new(protrus_web::DispatchCandidateProbe::for_mixed(
            invocations.clone(),
            worker_proxy.clone(),
        )));
        let service = Arc::new(match &shared_libs {
            Some(catalog) => service.with_shared_lib_catalog(catalog.clone()),
            None => service,
        });
        if let Some(store) = &shared_libs {
            invalidate_on_shared_lib_change(&service, store);
            collect_shared_lib_garbage(&service, store);
        }
        DockerOciDeployment {
            bridge_services,
            invocations,
            traces,
            modes: self.modes,
            isolation_mode_configured: self.isolation_mode_configured,
            gate_switches,
            trust_stores,
            service,
            factory,
            engine,
            router,
            worker_proxy,
            database_credentials,
        }
    }
}

/// Fully wired private deployment composition. It exposes the exact objects a
/// web host needs, but does not create a second lifecycle API or HTTP route.
/// The production OCI factory.
pub type OciFactory = OciRuntimeFactory<DockerCliEngine, VerifiedOciLaunchPolicy>;
/// The OCI host's deployment service: `in-process` modules in this process, `container`
/// modules in their worker+gateway pair (design 30 D10).
pub type OciService = DeploymentService<HostModuleStore, ModeRoutedBackend<Arc<OciFactory>>>;

pub struct DockerOciDeployment {
    pub service: Arc<
        OciService,
    >,
    /// The in-process data plane for modules routed to `in-process`.
    pub invocations: Arc<AsyncComponentInvocationRegistry>,
    /// Where in-process invocations record their requests; the host's trace surface reads it.
    pub traces: Arc<TraceStore>,
    /// The host services in-process modules reach through `bridge.call` (container modules never
    /// do, as in Protean).
    pub bridge_services: bridge::HostBridgeServices,
    pub factory: Arc<OciRuntimeFactory<DockerCliEngine, VerifiedOciLaunchPolicy>>,
    pub engine: DockerCliEngine,
    pub router: Arc<RouteRegistry>,
    pub worker_proxy: Arc<WorkerHttpProxy>,
    pub database_credentials: Option<Arc<DbScopeCredentialLifecycle<PostgresDbScopeProvisioner>>>,
    gate_switches: Arc<GateSwitches>,
    trust_stores: Vec<Arc<protrus_gate::TrustStore>>,
    /// The modes this host serves and each module's routed mode (`isolation.mode`).
    pub modes: Arc<protrus_core::IsolationModes>,
    isolation_mode_configured: bool,
}

impl DockerOciDeployment {
    /// Binds the config keys this deployment consumes (design 30), before the stored modules
    /// are reconciled so recovery checks scopes against the configured seed.
    pub fn bind_config(&self, registry: &mut protrus_config::ConfigRegistry) -> Result<(), String> {
        registry.bind(
            "gate.approval.required",
            approval_cell(self.service.clone()),
        )?;
        runtime_config::bind_gate_switches(&self.gate_switches, registry)?;
        runtime_config::bind_signer_keys(&self.trust_stores, registry)?;
        bind_isolation_mode(&self.modes, self.isolation_mode_configured, registry)?;
        bind_spawn_settings(&self.engine.spawn, registry)?;
        registry.bind(
            "module.request-timeout-ms",
            runtime_config::worker_request_timeout_cell(self.worker_proxy.clone()),
        )?;
        bind_database_keys(self.database_credentials.as_ref(), registry)
    }
    /// Registers an already-activated pair for crash recovery. Intentional
    /// drain must call `mark_pair_retiring` before the deployment service
    /// stops the pair, matching Protean's retiring fence.
    pub fn register_pair_watch(
        &self,
        watches: &OciPairWatchRegistry,
        record: &ModuleRecord,
    ) -> Result<(), String> {
        let container = self.factory.container(record)?;
        let watcher = watch_oci_factory_pair(
            self.engine.clone(),
            container.clone(),
            record.clone(),
            self.factory.clone(),
            self.service.clone(),
        );
        watches.register(&container, Arc::new(watcher))
    }

    pub fn mark_pair_retiring(
        &self,
        watches: &OciPairWatchRegistry,
        record: &ModuleRecord,
    ) -> Result<(), String> {
        let container = self.factory.container(record)?;
        watches.mark_retiring(&container.runtime_id)
    }
}

/// Private process-worker bootstrap file. This is host configuration rather than a module
/// manifest or public `/platform` contract; the worker executable and its arguments are always
/// selected by the operator.
#[derive(Clone, Debug, Deserialize)]
pub struct WorkerProcessBootstrapConfig {
    pub state_root: PathBuf,
    /// Protean `module-store.backend=jdbc`: the SQL module store's URL (`sqlite:`, `postgres:` or
    /// `mysql:`), where Protean uses `spring.datasource` (design 03 §5). Absent keeps the file store.
    #[serde(default)]
    pub module_store_url: Option<String>,
    pub artifact_root: PathBuf,
    pub control_socket_root: PathBuf,
    pub worker_program: PathBuf,
    #[serde(default)]
    pub worker_args: Vec<String>,
    #[serde(default)]
    pub allowed_capabilities: BTreeSet<String>,
    pub trusted_signers_hex: BTreeMap<String, String>,
    #[serde(default)]
    pub database_provisioning: Option<DatabaseProvisioningBootstrapConfig>,
    /// Initial values of Protean config keys, e.g. `{"gate.approval.required": true}`
    /// (design 30 D3). The host seeds the registry from it (`config_registry`) and each
    /// deployment binds its consumers (`bind_config`).
    #[serde(default)]
    pub config: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub identity: Option<HostIdentityBootstrapConfig>,
}

/// Seed scopes are the `worker.db.scopes` key, not a field here (design 29). The admin URL,
/// user and password may come from the `worker.db.admin-*` keys instead of these fields; a
/// key and a field that are both set must agree, and the password key wins over the file.
#[derive(Clone, Debug, Deserialize)]
pub struct DatabaseProvisioningBootstrapConfig {
    #[serde(default)]
    pub database_url: String,
    #[serde(default)]
    pub admin_user: String,
    #[serde(default)]
    pub admin_password_file: Option<PathBuf>,
    pub secret_directory: PathBuf,
    #[serde(default = "default_container_db_host")]
    pub container_db_host: String,
}

fn default_container_db_host() -> String {
    "host.docker.internal".into()
}

/// Binds Protean's container spawn keys (FUTURE) to the settings each spawn reads. The image
/// and DB host also have bootstrap fields: a key left at its default takes the bootstrap value,
/// and a key set to a different value than an explicit bootstrap field is a startup error.
fn bind_spawn_settings(
    spawn: &Arc<protrus_runtime_oci::OciSpawnSettings>,
    registry: &mut protrus_config::ConfigRegistry,
) -> Result<(), String> {
    use serde_json::{Value, json};
    let current = |registry: &protrus_config::ConfigRegistry, key: &str| {
        registry
            .get(key)
            .and_then(|entry| entry.value().as_str().map(str::to_owned))
            .unwrap_or_default()
    };
    let bootstrap = spawn.values();
    let image = current(registry, "worker.container.image");
    if image.is_empty() {
        registry.initialize("worker.container.image", &json!(bootstrap.image_digest))?;
    } else if image != bootstrap.image_digest {
        return Err(format!(
            "worker.container.image {image} conflicts with bootstrap worker_image_digest {}",
            bootstrap.image_digest
        ));
    }
    let network = current(registry, "worker.container.network");
    if network.is_empty() {
        registry.initialize("worker.container.network", &json!(bootstrap.network))?;
    } else if !bootstrap.network.is_empty() && network != bootstrap.network {
        return Err(format!(
            "worker.container.network {network} conflicts with bootstrap worker_network {}",
            bootstrap.network
        ));
    }
    let db_host = current(registry, "worker.container.db-host");
    if db_host == default_container_db_host() {
        registry.initialize("worker.container.db-host", &json!(bootstrap.container_db_host))?;
    } else if bootstrap.container_db_host != default_container_db_host()
        && db_host != bootstrap.container_db_host
    {
        return Err(format!(
            "worker.container.db-host {db_host} conflicts with bootstrap container_db_host {}",
            bootstrap.container_db_host
        ));
    }
    type Values = protrus_runtime_oci::OciSpawnValues;
    type SpawnCell = (&'static str, fn(&Values) -> Value, fn(&mut Values, &Value));
    let cells: [SpawnCell; 6] = [
        ("worker.container.image", |values| json!(values.image_digest), |values, value| {
            values.image_digest = value.as_str().unwrap_or_default().to_owned()
        }),
        ("worker.container.memory", |values| json!(values.memory), |values, value| {
            values.memory = value.as_str().unwrap_or_default().to_owned()
        }),
        ("worker.container.pids-limit", |values| json!(values.pids_limit), |values, value| {
            values.pids_limit = value.as_u64().unwrap_or(1024)
        }),
        ("worker.container.seccomp", |values| {
            json!(values.seccomp_profile.as_ref().map(|path| path.display().to_string()).unwrap_or_default())
        }, |values, value| {
            values.seccomp_profile = value.as_str().filter(|path| !path.is_empty()).map(Into::into)
        }),
        ("worker.container.db-host", |values| json!(values.container_db_host), |values, value| {
            values.container_db_host = value.as_str().unwrap_or_default().to_owned()
        }),
        ("worker.container.network", |values| json!(values.network), |values, value| {
            values.network = value.as_str().unwrap_or_default().to_owned()
        }),
    ];
    for (key, get, set) in cells {
        let (reader, writer) = (spawn.clone(), spawn.clone());
        registry.bind(
            key,
            Arc::new(protrus_config::FnCell {
                get: move || get(&reader.values()),
                set: move |value: &Value| writer.update(|values| set(values, value)),
            }),
        )?;
    }
    Ok(())
}

fn validate_database_provisioning(
    database: &DatabaseProvisioningBootstrapConfig,
) -> Result<(), String> {
    let password_file = database.admin_password_file.as_deref();
    if !database.secret_directory.is_absolute()
        || password_file.is_some_and(|path| !path.is_absolute())
    {
        return Err("database provisioning paths must be absolute".into());
    }
    if password_file.is_some_and(|path| !path.is_file()) {
        return Err("database admin password file is missing".into());
    }
    Ok(())
}

/// Protean's `worker.db.auto-provision` (RESTART_CONDITIONAL) decides at startup whether scope
/// provisioning exists. Left unset, the bootstrap `database_provisioning` section decides, as
/// it did before the key was read. Set to true, the section is still required: it carries the
/// secret directory the scope credentials are written to, which has no Protean key.
fn provisioning_section<'a>(
    database: Option<&'a DatabaseProvisioningBootstrapConfig>,
    initial: &serde_json::Map<String, serde_json::Value>,
) -> Result<Option<&'a DatabaseProvisioningBootstrapConfig>, String> {
    let configured = ["worker.db.auto-provision", "protean.worker.db.auto-provision"]
        .iter()
        .find_map(|key| initial.get(*key))
        .and_then(serde_json::Value::as_bool);
    match (configured, database) {
        (Some(false), _) => Ok(None),
        (Some(true), None) => Err(
            "worker.db.auto-provision is true but the bootstrap has no database_provisioning \
             section (its secret_directory is required)"
                .into(),
        ),
        (_, database) => Ok(database),
    }
}

/// The admin settings provisioning starts with: each `worker.db.admin-*` key, or the
/// matching bootstrap field when the key is empty.
fn resolve_admin_settings(
    database: &DatabaseProvisioningBootstrapConfig,
    initial: &serde_json::Map<String, serde_json::Value>,
) -> Result<db_scope::AdminSettings, String> {
    let registry = config_registry(initial)?;
    let key = |name: &str| {
        registry
            .get(name)
            .and_then(|entry| entry.value().as_str().map(str::to_owned))
            .unwrap_or_default()
    };
    let pick = |key_name: &str, field_name: &str, field: &str| {
        let configured = key(key_name);
        if configured.is_empty() || configured == field {
            Ok(if configured.is_empty() { field.to_owned() } else { configured })
        } else if field.is_empty() {
            Ok(configured)
        } else {
            Err(format!(
                "{key_name} conflicts with bootstrap database_provisioning.{field_name}"
            ))
        }
    };
    let settings = db_scope::AdminSettings {
        url: pick("worker.db.admin-url", "database_url", &database.database_url)?,
        username: pick("worker.db.admin-username", "admin_user", &database.admin_user)?,
        password: key("worker.db.admin-password"),
    };
    if settings.url.is_empty() || settings.username.is_empty() {
        return Err(
            "database provisioning needs worker.db.admin-url and worker.db.admin-username \
             (or database_provisioning.database_url and admin_user)"
                .into(),
        );
    }
    if settings.password.is_empty() && database.admin_password_file.is_none() {
        return Err(
            "database provisioning needs worker.db.admin-password or \
             database_provisioning.admin_password_file"
                .into(),
        );
    }
    Ok(settings)
}

/// Binds the provisioning keys when the host auto-provisions: `worker.db.scopes` seeds the
/// scope registry and `worker.db.admin-*` reach the provisioner. Without provisioning there
/// is no consumer and those keys stay `pending`. `worker.db.auto-provision` reports what the
/// host decided at startup.
fn bind_database_keys(
    credentials: Option<&Arc<DbScopeCredentialLifecycle<PostgresDbScopeProvisioner>>>,
    registry: &mut protrus_config::ConfigRegistry,
) -> Result<(), String> {
    registry.initialize(
        "worker.db.auto-provision",
        &serde_json::json!(credentials.is_some()),
    )?;
    match credentials {
        Some(credentials) => {
            credentials.registry().bind_seed(registry)?;
            credentials.provisioner().bind_admin_keys(registry)
        }
        None => Ok(()),
    }
}

/// The bootstrap `config` map's `worker.db.scopes`, typed as the registry types it.
fn seed_scopes(
    initial: &serde_json::Map<String, serde_json::Value>,
) -> Result<BTreeSet<String>, String> {
    let registry = config_registry(initial)?;
    Ok(registry
        .get("worker.db.scopes")
        .and_then(|entry| entry.value().as_array().cloned())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|name| name.as_str().map(str::to_owned))
        .collect())
}

fn build_db_scope_credentials(
    database: Option<&DatabaseProvisioningBootstrapConfig>,
    state_root: &std::path::Path,
    initial: &serde_json::Map<String, serde_json::Value>,
) -> Result<Option<Arc<DbScopeCredentialLifecycle<PostgresDbScopeProvisioner>>>, String> {
    provisioning_section(database, initial)?
        .map(|database| {
            validate_database_provisioning(database)?;
            let provisioner = Arc::new(PostgresDbScopeProvisioner::with_password_file(
                resolve_admin_settings(database, initial)?,
                database.admin_password_file.clone(),
            )?);
            // The seed starts from the bootstrap's `worker.db.scopes` and follows the key once
            // the deployment binds its config.
            let registry = Arc::new(ScopeRegistry::new(state_root, seed_scopes(initial)?));
            DbScopeCredentialLifecycle::new(provisioner, &database.secret_directory, registry)
                .map(Arc::new)
        })
        .transpose()
}

impl WorkerProcessBootstrapConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.state_root.is_absolute()
            || !self.artifact_root.is_absolute()
            || !self.control_socket_root.is_absolute()
            || !self.worker_program.is_absolute()
        {
            return Err("worker bootstrap paths must be absolute".into());
        }
        if !self.worker_program.is_file() {
            return Err("worker executable is missing or not a regular file".into());
        }
        if let Some(database) = &self.database_provisioning {
            validate_database_provisioning(database)?;
        }
        validate_identity(self.identity.as_ref())?;
        self.trusted_signers().map(|_| ())
    }

    pub fn trusted_signers(&self) -> Result<BTreeMap<String, VerifyingKey>, String> {
        self.trusted_signers_hex
            .iter()
            .map(|(id, encoded)| {
                let bytes: [u8; 32] = hex_decode(encoded)?
                    .try_into()
                    .map_err(|_| format!("trusted signer {id} must be a 32-byte hex key"))?;
                VerifyingKey::from_bytes(&bytes)
                    .map(|key| (id.clone(), key))
                    .map_err(|e| e.to_string())
            })
            .collect()
    }
}

pub struct VerifiedWorkerLaunchPolicy {
    pub worker_program: PathBuf,
    pub worker_args: Vec<String>,
    pub artifact_root: PathBuf,
    pub materializer: Arc<dyn ArtifactMaterializer>,
    pub control_socket_root: PathBuf,
    pub allowed_capabilities: BTreeSet<String>,
    pub artifacts: Arc<dyn ArtifactRepository>,
    pub trusted_signers: Arc<protrus_gate::TrustStore>,
    /// `gate.signature.required` and `gate.review-enabled`, shared with the promotion gates.
    pub gate_switches: Arc<GateSwitches>,
    pub database_credentials: Option<Arc<DbScopeCredentialLifecycle<PostgresDbScopeProvisioner>>>,
    pub stream_bridges: AsyncStreamBridgeRegistry,
    /// The shared-lib store a worker links its declared libs from (design 17 §4.4).
    pub shared_libs: Option<Arc<shared_lib::SharedLibStore>>,
    /// The host services a worker module reaches over its bridge socket.
    pub bridge_services: bridge::HostBridgeServices,
    /// `worker.rpc-bridge` (startup): whether worker modules may reach host services.
    pub rpc_bridge: bool,
}

/// The blob directory a worker or container reads `record`'s shared libs from, after checking
/// that each is still stored; `None` when the record binds no shared lib.
/// The LIBRARY modules `record` is bound to, for a worker or container dependent (design 01 §6):
/// each library's signed artifact materialized read-only, and its component for the host's own
/// preflight. Protean pushes a library's sources to each dependent's worker; the worker here
/// links the materialized component after checking its digest.
fn worker_libraries(
    artifacts: &dyn ArtifactRepository,
    materializer: &dyn ArtifactMaterializer,
    record: &ModuleRecord,
) -> Result<
    (
        Vec<protrus_runtime_worker::WorkerLibrary>,
        Vec<protrus_runtime_wasm::shared_lib::LinkedSharedLib>,
    ),
    String,
> {
    let mut libraries = Vec::new();
    let mut linked = Vec::new();
    for (module_id, _, digest) in record
        .dependency_generations
        .iter()
        .filter_map(|generation| generation.as_library())
    {
        let digest = ArtifactDigest(digest.to_owned());
        let signed = artifacts
            .load(&digest)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("library {module_id} artifact {} is not stored", digest.0))?;
        if !signed.bundle.manifest.is_library() {
            return Err(format!("{module_id} is not a LIBRARY module"));
        }
        let component = signed
            .bundle
            .files
            .get("component.wasm")
            .ok_or_else(|| format!("library {module_id} is missing component.wasm"))?;
        libraries.push(protrus_runtime_worker::WorkerLibrary {
            name: module_id.to_owned(),
            directory: materializer.materialize(&digest, &signed)?,
            component_digest: format!("sha256:{}", hex_encode(&Sha256::digest(component))),
        });
        linked.push(protrus_runtime_wasm::shared_lib::LinkedSharedLib {
            name: module_id.to_owned(),
            bytes: component.clone().into(),
        });
    }
    Ok((libraries, linked))
}

fn shared_lib_directory(
    store: Option<&shared_lib::SharedLibStore>,
    record: &ModuleRecord,
) -> Result<Option<PathBuf>, String> {
    if !record
        .dependency_generations
        .iter()
        .any(|generation| generation.as_shared_lib().is_some())
    {
        return Ok(None);
    }
    let store = store.ok_or_else(|| "this deployment links no shared libs".to_owned())?;
    store.linked_libs(&record.dependency_generations)?;
    Ok(Some(store.blob_directory()))
}

impl WorkerProcessResolver for VerifiedWorkerLaunchPolicy {
    fn resolve(&self, record: &ModuleRecord) -> Result<WorkerProcessConfig, String> {
        if !self.worker_program.is_absolute()
            || !self.artifact_root.is_absolute()
            || !self.control_socket_root.is_absolute()
        {
            return Err("worker resolver paths must be absolute".into());
        }
        let signed = self
            .artifacts
            .load(&ArtifactDigest(record.artifact_digest.clone()))
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "persisted worker artifact is unavailable".to_owned())?;
        // Each launch applies the gate switches current at that launch (design 30 D1/D4): an
        // unsigned artifact launches only while `gate.signature.required` is off, and a signature
        // that is present must verify either way (design 03 §4).
        if signed.is_unsigned() {
            if self.gate_switches.signature_required() {
                return Err("unsigned worker artifact requires gate.signature.required=false".into());
            }
        } else {
            let key = self
                .trusted_signers
                .key(&signed.signer_key_id)
                .ok_or_else(|| format!("untrusted worker artifact signer {}", signed.signer_key_id))?;
            signed.verify(&key).map_err(|error| error.to_string())?;
        }
        let digest = signed.bundle.digest().map_err(|error| error.to_string())?;
        if digest.0 != record.artifact_digest
            || signed.bundle.manifest.id != record.module_id
            || signed.bundle.manifest.scope != record.scope
        {
            return Err("signed worker artifact does not match deployment record".into());
        }
        if let (Some(scope), Some(credentials)) =
            (record.scope.as_deref(), self.database_credentials.as_ref())
        {
            credentials
                .registry()
                .check_deployable(scope, record.module_id.as_str())?;
        }
        let granted_capabilities: BTreeSet<_> = signed
            .bundle
            .manifest
            .capabilities
            .iter()
            .cloned()
            .collect();
        if granted_capabilities.contains("db")
            && (record.scope.is_none() || self.database_credentials.is_none())
        {
            return Err(
                "worker db capability requires a signed scope and database provisioning".into(),
            );
        }
        if self.gate_switches.review_enabled()
            && !granted_capabilities.is_subset(&self.allowed_capabilities)
        {
            return Err("signed worker artifact requests a disallowed capability".into());
        }
        let component = signed
            .bundle
            .files
            .get("component.wasm")
            .ok_or_else(|| "signed worker artifact is missing component.wasm".to_owned())?;
        let component_abi_version = signed.bundle.manifest.component_abi_version;
        // Libraries link first, then shared libs, as in this process (design 01 §6).
        let (libraries, mut shared_libs) =
            worker_libraries(self.artifacts.as_ref(), self.materializer.as_ref(), record)?;
        if let Some(store) = &self.shared_libs {
            shared_libs.extend(store.linked_libs(&record.dependency_generations)?);
        }
        let shared_lib_directory = shared_lib_directory(self.shared_libs.as_deref(), record)?;
        match component_abi_version {
            1 => protrus_runtime_wasm::async_component_host::preflight_async_component_linked(
                component,
                &shared_libs,
            )?,
            2 => {
                if !granted_capabilities.contains("stream") {
                    return Err(
                        "worker component ABI 2 requires the signed stream capability".into(),
                    );
                }
                if granted_capabilities.contains("db") {
                    return Err(
                        "worker ABI 2 cannot combine stream and database capabilities yet".into(),
                    );
                }
                protrus_runtime_wasm::async_component_host::preflight_http_stream_component_linked(
                    component,
                    &shared_libs,
                )?;
            }
            version => {
                return Err(format!(
                    "unsupported worker component ABI version {version}"
                ));
            }
        }
        let component_digest = format!("sha256:{}", hex_encode(&Sha256::digest(component)));
        secure_private_directory(&self.control_socket_root)?;
        let artifact_directory = self.materializer.materialize(&digest, &signed)?;
        let control_socket = worker_control_socket(&self.control_socket_root, record)?;
        clear_stale_worker_socket(&control_socket)?;
        if component_abi_version == 2 {
            worker_stream::start_worker_stream_server(
                control_socket.with_extension("streams.sock"),
                record.clone(),
                self.stream_bridges.clone(),
            )?;
        }
        // Protean's RPC bridge: a worker module that needs host services reaches them over a
        // private socket while `worker.rpc-bridge` is on.
        let bridged = signed
            .bundle
            .manifest
            .bridged_service_keys()
            .ok_or_else(|| "bridged services must be named service@version".to_owned())?;
        let bridge_socket = if bridged.is_empty() {
            None
        } else {
            if !self.rpc_bridge {
                return Err(format!(
                    "bridgedInterfaces declared but rpc-bridge is not enabled: {}",
                    record.module_id
                ));
            }
            let path = control_socket.with_extension("bridge.sock");
            bridge::start_worker_bridge_server(
                path.clone(),
                record,
                bridged,
                self.bridge_services.clone(),
            )?;
            Some(path)
        };
        let mut entropy = [0_u8; 16];
        getrandom::fill(&mut entropy).map_err(|error| error.to_string())?;
        let session_id = format!("worker-{}", hex_encode(&entropy));
        let launch = WorkerLaunch {
            module_id: record.module_id.clone(),
            revision: record.revision.clone(),
            program: self.worker_program.clone(),
            args: self.worker_args.clone(),
            control_socket,
            artifact_directory,
            artifact_digest: record.artifact_digest.clone(),
            component_digest,
            component_abi_version,
            granted_capabilities: granted_capabilities.clone(),
            dependency_generations: record.dependency_generations.clone(),
            database_scope: record.scope.clone(),
            database_credential_file: match &self.database_credentials {
                Some(credentials) => Some(credentials.ensure_record_scope(record)?.path),
                None if record.scope.is_some() => None,
                None => None,
            },
            shared_lib_directory,
            control_secret_file: None,
            libraries,
            bridge_socket,
        };
        Ok(WorkerProcessConfig {
            launch,
            expectation: WorkerExpectation {
                protocol_version: PROTOCOL_VERSION,
                artifact_digest: record.artifact_digest.clone(),
                required_component_abi_version: component_abi_version,
                granted_capabilities,
                resolved_dependency_generations: record.dependency_generations.clone(),
                revision: record.revision.clone(),
            },
            session_id,
            journal_limit: 256,
            max_response_body: protrus_runtime_worker::MAX_PROXY_BODY_BYTES,
        })
    }
}

type ProcessWorkerFactory = WorkerProcessRuntimeFactory<VerifiedWorkerLaunchPolicy>;
type ProcessWorkerService = DeploymentService<HostModuleStore, ModeRoutedWorkerBackend>;

/// A host's isolation strategies (Protean's `strategies` map): a module routed to `in-process`
/// runs in this process through the async component data plane, every other module on the
/// out-of-process backend (worker processes, or OCI pairs).
#[derive(Clone)]
pub struct ModeRoutedBackend<B> {
    modes: Arc<protrus_core::IsolationModes>,
    out_of_process: B,
}

/// The worker host's backend: `in-process` and `worker`.
pub type ModeRoutedWorkerBackend = ModeRoutedBackend<Arc<ProcessWorkerFactory>>;

impl<B> ModeRoutedBackend<B> {
    fn in_process(&self, record: &ModuleRecord) -> bool {
        self.modes.mode_of(&record.module_id).as_deref() == Some(protrus_core::IN_PROCESS_MODE)
    }
}

impl<B: RuntimeBackend> RuntimeBackend for ModeRoutedBackend<B> {
    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        if self.in_process(record) {
            return Ok(());
        }
        self.out_of_process.prepare(record)
    }
    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        if self.in_process(record) {
            return Ok(());
        }
        self.out_of_process.verify(record)
    }
    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        if self.in_process(record) {
            return Ok(());
        }
        self.out_of_process.activate(record)
    }
    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        if self.in_process(record) {
            return Ok(());
        }
        self.out_of_process.drain_and_stop(record)
    }
    fn runtime_id(&self, record: &ModuleRecord) -> Option<String> {
        if self.in_process(record) {
            return Some(protrus_core::MAIN_RUNTIME_ID.into());
        }
        self.out_of_process.runtime_id(record)
    }
    fn isolation_mode(&self) -> &'static str {
        self.out_of_process.isolation_mode()
    }
    fn runtimes(&self) -> Vec<protrus_core::RuntimeInfo> {
        self.out_of_process.runtimes()
    }
}

/// The in-process data plane of a host that mixes modes: only modules routed to `in-process`
/// are activated here; the others are served by their own runtime.
struct InProcessActivation {
    modes: Arc<protrus_core::IsolationModes>,
    inner: AsyncWasmActivation,
}

impl protrus_gate::DataPlaneActivation for InProcessActivation {
    fn activate(&self, record: &ModuleRecord, artifact: &SignedArtifact) -> Result<(), String> {
        if self.modes.mode_of(&record.module_id).as_deref() != Some(protrus_core::IN_PROCESS_MODE) {
            return Ok(());
        }
        self.inner.activate(record, artifact)
    }
    fn deactivate(&self, record: &ModuleRecord) {
        // Removing a target that is not in the registry is a no-op, so the mode need not be known
        // (uninstall releases it before the data plane is torn down on some paths).
        self.inner.deactivate(record);
    }
}

/// The isolation modes a host serves, with `host_default` as `isolation.mode` unless the
/// bootstrap `config` map names one (Protean's default is `in-process`; a Protrus host defaults to
/// the mode of its topology, design 30). Returns whether the bootstrap named it.
fn host_isolation_modes(
    available: &[&str],
    host_default: &str,
    initial: &serde_json::Map<String, serde_json::Value>,
) -> Result<(Arc<protrus_core::IsolationModes>, bool), String> {
    let configured = ["isolation.mode", "protean.isolation.mode"]
        .iter()
        .find_map(|key| initial.get(*key))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    let named = configured.is_some();
    let modes = protrus_core::IsolationModes::new(
        available.iter().copied(),
        configured.unwrap_or_else(|| host_default.to_owned()),
    )?;
    Ok((Arc::new(modes), named))
}

/// Binds `isolation.mode` to `modes`, seeding the registry with the host's default when the
/// bootstrap named none.
fn bind_isolation_mode(
    modes: &Arc<protrus_core::IsolationModes>,
    named: bool,
    registry: &mut protrus_config::ConfigRegistry,
) -> Result<(), String> {
    if !named {
        registry.initialize("isolation.mode", &serde_json::json!(modes.default_mode()))?;
    }
    registry.bind("isolation.mode", isolation_mode_cell(modes.clone()))?;
    modes.validate_default()
}

/// `isolation.mode` (FUTURE): the default mode for a module whose manifest names none.
fn isolation_mode_cell(modes: Arc<protrus_core::IsolationModes>) -> Arc<dyn protrus_config::ConfigCell> {
    let (get, set) = (modes.clone(), modes);
    Arc::new(protrus_config::FnCell {
        get: move || serde_json::json!(get.default_mode()),
        set: move |value: &serde_json::Value| {
            if let Some(mode) = value.as_str() {
                set.set_default(mode);
            }
        },
    })
}

/// Signed deployment composition for local process workers. Its route registry and proxy are the
/// same objects used by the `/platform` host router.
pub struct WorkerProcessDeployment {
    pub service: Arc<ProcessWorkerService>,
    /// The modes this host serves and each module's routed mode (`isolation.mode`).
    pub modes: Arc<protrus_core::IsolationModes>,
    /// The host services modules reach through `bridge.call`; the embedding application
    /// registers them (Protean's shared beans, design 07 §6).
    pub bridge_services: bridge::HostBridgeServices,
    /// `worker.rpc-bridge` as read at startup.
    rpc_bridge: bool,
    /// The in-process data plane for modules routed to `in-process`.
    pub invocations: Arc<AsyncComponentInvocationRegistry>,
    /// Where in-process invocations record their requests; the host's trace surface reads it.
    pub traces: Arc<TraceStore>,
    /// Whether the bootstrap `config` map names `isolation.mode`.
    isolation_mode_configured: bool,
    pub factory: Arc<ProcessWorkerFactory>,
    pub router: Arc<RouteRegistry>,
    pub worker_proxy: Arc<WorkerHttpProxy>,
    pub database_credentials: Option<Arc<DbScopeCredentialLifecycle<PostgresDbScopeProvisioner>>>,
    pub stream_bridges: AsyncStreamBridgeRegistry,
    shared_libs: Option<Arc<shared_lib::SharedLibStore>>,
    /// `worker.auto-restart`: whether a crashed worker's module is redeployed (read at each crash).
    pub auto_restart: Arc<LiveAutoRestart>,
    gate_switches: Arc<GateSwitches>,
    trust_stores: Vec<Arc<protrus_gate::TrustStore>>,
    /// `worker.shutdown-grace-ms`: how long a worker gets after SIGTERM on host shutdown.
    shutdown_grace_ms: Arc<std::sync::atomic::AtomicU64>,
}

/// How often the worker crash watch looks for workers that exited on their own. Protean reacts to
/// `Process.onExit`; polling the supervisor's children is the Rust equivalent.
const WORKER_CRASH_WATCH_INTERVAL: Duration = Duration::from_millis(200);

/// Background driver of `worker.auto-restart` (Protean's `onWorkerExit`). Dropping it stops the
/// thread.
pub struct WorkerCrashWatch {
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for WorkerCrashWatch {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

impl WorkerProcessDeployment {
    /// Binds the config keys this deployment consumes (design 30), before the stored modules
    /// are reconciled so recovery checks scopes against the configured seed.
    pub fn bind_config(&self, registry: &mut protrus_config::ConfigRegistry) -> Result<(), String> {
        registry.bind(
            "gate.approval.required",
            approval_cell(self.service.clone()),
        )?;
        runtime_config::bind_gate_switches(&self.gate_switches, registry)?;
        runtime_config::bind_signer_keys(&self.trust_stores, registry)?;
        registry.bind("worker.auto-restart", self.auto_restart.clone())?;
        // RESTART_CONDITIONAL: a change is reported, and applies at the next start.
        let rpc_bridge = self.rpc_bridge;
        registry.bind(
            "worker.rpc-bridge",
            Arc::new(protrus_config::FnCell {
                get: move || serde_json::json!(rpc_bridge),
                set: |_: &serde_json::Value| {},
            }),
        )?;
        // Protean packing (FUTURE): read at every placement.
        let (get, set) = (self.factory.clone(), self.factory.clone());
        registry.bind(
            "worker.modules-per-worker",
            Arc::new(protrus_config::FnCell {
                get: move || serde_json::json!(get.modules_per_worker()),
                set: move |value: &serde_json::Value| {
                    if let Some(capacity) = value.as_u64() {
                        set.set_modules_per_worker(usize::try_from(capacity).unwrap_or(usize::MAX));
                    }
                },
            }),
        )?;
        let (get, set) = (self.factory.clone(), self.factory.clone());
        registry.bind(
            "worker.min-warm",
            Arc::new(protrus_config::FnCell {
                get: move || serde_json::json!(get.configured_min_warm()),
                set: move |value: &serde_json::Value| {
                    if let Some(warm) = value.as_u64() {
                        set.set_min_warm(usize::try_from(warm).unwrap_or(usize::MAX));
                    }
                },
            }),
        )?;
        bind_isolation_mode(&self.modes, self.isolation_mode_configured, registry)?;
        let (get, set) = (self.shutdown_grace_ms.clone(), self.shutdown_grace_ms.clone());
        registry.bind(
            "worker.shutdown-grace-ms",
            Arc::new(protrus_config::FnCell {
                get: move || serde_json::json!(get.load(Ordering::SeqCst)),
                set: move |value: &serde_json::Value| {
                    set.store(value.as_u64().unwrap_or(0), Ordering::SeqCst)
                },
            }),
        )?;
        registry.bind(
            "module.request-timeout-ms",
            runtime_config::worker_request_timeout_cell(self.worker_proxy.clone()),
        )?;
        bind_database_keys(self.database_credentials.as_ref(), registry)
    }

    /// Protean `WorkerProcessIsolation.shutdown`: stops every worker when the host shuts down,
    /// reading `worker.shutdown-grace-ms` at that moment. Stop the crash watch first, so these
    /// exits are not taken for crashes. Reports a `protrus_worker_shutdown` event on stderr.
    pub fn shutdown_workers(&self) -> usize {
        let grace_ms = self.shutdown_grace_ms.load(Ordering::SeqCst);
        let stopped = self
            .factory
            .shutdown_workers(Duration::from_millis(grace_ms));
        eprintln!(
            "{}",
            serde_json::json!({"event": "protrus_worker_shutdown", "workers": stopped, "grace_ms": grace_ms})
        );
        stopped
    }

    /// Watches for workers that exit on their own. Each crash is handled once, with the
    /// `worker.auto-restart` value live when it is seen: on, the module is redeployed onto a fresh
    /// worker at the same revision; off, it stays down until an update or a host restart, as in
    /// Protean. Every crash is reported as a `protrus_worker_crash` event on stderr.
    pub fn start_crash_watch(&self) -> Result<WorkerCrashWatch, String> {
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_shutdown = shutdown.clone();
        let factory = self.factory.clone();
        let service = self.service.clone();
        let auto_restart = self.auto_restart.clone();
        let thread = thread::Builder::new()
            .name("protrus-worker-crash-watch".into())
            .spawn(move || {
                // Runtime ids are unique per spawned worker, so a restarted module is watched anew.
                // Every module of a dead worker is handled: they share its fate (packing).
                let mut handled = BTreeSet::new();
                while !thread_shutdown.load(Ordering::Acquire) {
                    for (record, runtime_id) in factory.exited_runtimes() {
                        if !handled.insert((runtime_id.clone(), record.module_id.clone())) {
                            continue;
                        }
                        let outcome = if auto_restart.enabled() {
                            match service.redeploy_after_crash(
                                &record.module_id,
                                &record.revision,
                                &runtime_id,
                            ) {
                                Ok(_) => "restarted".to_owned(),
                                Err(error) => format!("restart failed: {error}"),
                            }
                        } else {
                            "left down (worker.auto-restart is off)".to_owned()
                        };
                        eprintln!(
                            "{{\"event\":\"protrus_worker_crash\",\"module_id\":{},\"revision\":{},\"runtime_id\":{},\"outcome\":{}}}",
                            json_string(record.module_id.as_str()),
                            record.revision.0,
                            json_string(&runtime_id),
                            json_string(&outcome)
                        );
                    }
                    thread::park_timeout(WORKER_CRASH_WATCH_INTERVAL);
                }
            })
            .map_err(|error| error.to_string())?;
        Ok(WorkerCrashWatch {
            shutdown,
            thread: Some(thread),
        })
    }
    pub fn from_config(config: WorkerProcessBootstrapConfig) -> Result<Self, String> {
        Self::from_config_with_shared_libs(config, None)
    }

    /// `from_config` whose workers link the shared libs their modules declare from
    /// `shared_libs`, rebound when a lib changes (design 17 §4.4).
    pub fn from_config_with_shared_libs(
        config: WorkerProcessBootstrapConfig,
        shared_libs: Option<Arc<shared_lib::SharedLibStore>>,
    ) -> Result<Self, String> {
        config.validate()?;
        let trust = Arc::new(protrus_gate::TrustStore::new(config.trusted_signers()?));
        // `gate.signature.keys` reaches this deployment's signers and the lib store's alike.
        let trust_stores: Vec<_> = std::iter::once(trust.clone())
            .chain(shared_libs.as_ref().map(|store| store.trust()))
            .collect();
        let artifacts: Arc<dyn ArtifactRepository> =
            Arc::new(FsArtifactRepository::new(&config.state_root));
        let database_credentials = build_db_scope_credentials(
            config.database_provisioning.as_ref(),
            &config.state_root,
            &config.config,
        )?;
        let stream_bridges = AsyncStreamBridgeRegistry::default();
        let gate_switches = Arc::new(GateSwitches::default());
        let bridge_services = bridge::HostBridgeServices::default();
        // Protean `worker.rpc-bridge` (RESTART_CONDITIONAL, default off), read at startup.
        let rpc_bridge = ["worker.rpc-bridge", "protean.worker.rpc-bridge"]
            .iter()
            .find_map(|key| config.config.get(*key))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let resolver = VerifiedWorkerLaunchPolicy {
            bridge_services: bridge_services.clone(),
            rpc_bridge,
            worker_program: config.worker_program,
            worker_args: config.worker_args,
            artifact_root: config.artifact_root.clone(),
            materializer: Arc::new(FsArtifactMaterializer::new(config.artifact_root)),
            control_socket_root: config.control_socket_root,
            allowed_capabilities: config.allowed_capabilities.clone(),
            artifacts: artifacts.clone(),
            trusted_signers: trust.clone(),
            gate_switches: gate_switches.clone(),
            database_credentials: database_credentials.clone(),
            stream_bridges: stream_bridges.clone(),
            shared_libs: shared_libs.clone(),
        };
        let router = Arc::new(RouteRegistry::default());
        let worker_proxy = Arc::new(WorkerHttpProxy::default());
        let factory = Arc::new(WorkerProcessRuntimeFactory::new(
            resolver,
            worker_proxy.clone(),
        ));
        // Under auto-provisioning a worker packs one scope's modules (Protean's scope boundary).
        factory.set_scope_boundary(database_credentials.is_some());
        // Protean's strategies on this host: `in-process` and `worker`, `worker` by default.
        let (modes, isolation_mode_configured) = host_isolation_modes(
            &[protrus_core::IN_PROCESS_MODE, protrus_runtime_worker::WORKER_MODE],
            protrus_runtime_worker::WORKER_MODE,
            &config.config,
        )?;
        let invocations = Arc::new(AsyncComponentInvocationRegistry::default());
        let traces = Arc::new(TraceStore::new(1));
        let in_process = Arc::new(InProcessActivation {
            modes: modes.clone(),
            inner: AsyncWasmActivation {
                invocations: invocations.clone(),
                traces: traces.clone(),
                limits: HttpLimits::default(),
                module_scopes: BTreeMap::new(),
                executor: None,
                stream_bridges: stream_bridges.clone(),
                shared_libs: shared_libs.clone(),
                artifacts: artifacts.clone(),
                bridge_services: bridge_services.clone(),
            },
        });
        let auto_provision = database_credentials.is_some();
        let gates = GatePipeline::new(vec![
            Arc::new(SignatureGate::with_trust(trust.clone(), gate_switches.clone())),
            Arc::new(protrus_gate::UnitTestGate::new(
                Arc::new(WasmUnitTestRunner { shared_libs: shared_libs.clone() }),
                gate_switches.clone(),
            )),
            Arc::new(CapabilityPolicyGate::new(config.allowed_capabilities).following(gate_switches.clone())),
        ]);
        let service = DeploymentService::new_with_dependencies_and_artifacts(
            module_store::ModuleStoreSettings::resolve(&config.state_root, &config.config, config.module_store_url.as_deref())?.open()?,
            ModeRoutedBackend {
                modes: modes.clone(),
                out_of_process: factory.clone(),
            },
            router.clone(),
            gates,
            Arc::new(DependencyRegistry::default()),
            artifacts,
        )
        .with_isolation_modes(modes.clone())
        .with_auto_provision(Arc::new(move || auto_provision))
        .with_rpc_bridge(rpc_bridge)
        .with_data_plane_activation(in_process)
        .with_libraries()
        .with_candidate_probe(Arc::new(protrus_web::DispatchCandidateProbe::for_mixed(
            invocations.clone(),
            worker_proxy.clone(),
        )));
        let service = Arc::new(match &shared_libs {
            Some(catalog) => service.with_shared_lib_catalog(catalog.clone()),
            None => service,
        });
        if let Some(store) = &shared_libs {
            invalidate_on_shared_lib_change(&service, store);
        }
        Ok(Self {
            service,
            bridge_services,
            rpc_bridge,
            modes,
            invocations,
            traces,
            isolation_mode_configured,
            factory,
            router,
            worker_proxy,
            database_credentials,
            stream_bridges,
            shared_libs,
            auto_restart: Arc::new(LiveAutoRestart::default()),
            gate_switches,
            trust_stores,
            shutdown_grace_ms: Arc::new(std::sync::atomic::AtomicU64::new(5_000)),
        })
    }

    /// Startup recovery: redeploys the stored ACTIVE modules and returns how many came back. As
    /// Protean's `ModulePlatform.reconcile` does, a module that fails is logged and skipped (left
    /// DEGRADED with its reason); only a store failure stops startup.
    pub fn reconcile_stored(&self) -> Result<usize, String> {
        let recovered = startup_reconcile(&self.service)?;
        if let Some(store) = &self.shared_libs {
            collect_shared_lib_garbage(&self.service, store);
        }
        Ok(recovered)
    }

    /// Protean's scope admin service over this deployment, when DB provisioning is configured.
    pub fn scope_admin(
        &self,
    ) -> Result<Option<Arc<DbScopeAdmin<PostgresDbScopeProvisioner>>>, String> {
        self.database_credentials
            .clone()
            .map(|credentials| DbScopeAdmin::new(credentials, self.service.clone()).map(Arc::new))
            .transpose()
    }

    pub fn application(&self) -> axum::Router {
        protrus_web::router_with_mixed_dispatch(
            self.service.clone(),
            self.router.clone(),
            self.worker_proxy.clone(),
            self.invocations.clone(),
        )
    }

    /// The control plane with request dispatch that follows each module's isolation mode.
    pub fn application_with_mcp_and_authorizer(
        &self,
        mcp: impl Into<protrus_web::McpMount>,
        authorizer: Arc<dyn protrus_web::ControlAuthorizer>,
    ) -> axum::Router {
        let source: Arc<dyn ControlPlaneSource> = self.service.clone();
        protrus_web::router_with_mixed_dispatch_and_mcp(
            source,
            self.router.clone(),
            self.worker_proxy.clone(),
            self.invocations.clone(),
            mcp,
            authorizer,
        )
    }

    /// Compose the process-worker host with the embedding application's trusted identity resolver.
    /// The resolver must authenticate its input; this adapter does not trust arbitrary request
    /// headers or infer a principal from deployment payload fields.
    pub fn application_with_identity_provider<F>(
        &self,
        authorizer: Arc<dyn protrus_web::ControlAuthorizer>,
        identity_provider: Arc<F>,
    ) -> axum::Router
    where
        F: Fn(&axum::http::request::Parts) -> Option<protrus_web::AuthenticatedPrincipal>
            + Send
            + Sync
            + 'static
            + ?Sized,
    {
        self.application_with_mcp_identity_provider(false, authorizer, identity_provider)
    }

    pub fn application_with_mcp_identity_provider<F>(
        &self,
        mcp: impl Into<protrus_web::McpMount>,
        authorizer: Arc<dyn protrus_web::ControlAuthorizer>,
        identity_provider: Arc<F>,
    ) -> axum::Router
    where
        F: Fn(&axum::http::request::Parts) -> Option<protrus_web::AuthenticatedPrincipal>
            + Send
            + Sync
            + 'static
            + ?Sized,
    {
        use axum::middleware::{self, Next};
        use axum::{extract::Request, response::Response};

        let app = self.application_with_mcp_and_authorizer(mcp, authorizer);
        app.layer(middleware::from_fn(move |request: Request, next: Next| {
            let identity_provider = identity_provider.clone();
            async move {
                let (mut parts, body) = request.into_parts();
                let principal = identity_provider(&parts);
                if let Some(principal) = principal {
                    parts.extensions.insert(principal);
                }
                let request = Request::from_parts(parts, body);
                let response: Response = next.run(request).await;
                response
            }
        }))
    }
}

/// `<root>/<module>-<revision>.sock`. The OCI runtime bind-mounts the socket's directory, so the
/// name must be one path segment directly under `root`; `ModuleId::parse` guarantees it, and this
/// checks it again where the path is built.
fn worker_control_socket(
    root: &std::path::Path,
    record: &ModuleRecord,
) -> Result<std::path::PathBuf, String> {
    let name = format!("{}-{}.sock", record.module_id, record.revision.0);
    let mut components = std::path::Path::new(&name).components();
    match (components.next(), components.next()) {
        (Some(std::path::Component::Normal(_)), None) => Ok(root.join(name)),
        _ => Err(format!("worker control socket name is not a single path segment: {name}")),
    }
}

fn secure_private_directory(path: &std::path::Path) -> Result<(), String> {
    std::fs::create_dir_all(path).map_err(|error| error.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

#[cfg(unix)]
fn clear_stale_worker_socket(path: &std::path::Path) -> Result<(), String> {
    use std::os::unix::{fs::FileTypeExt, net::UnixStream};
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.to_string()),
    };
    if !metadata.file_type().is_socket() {
        return Err("worker control socket path exists and is not a socket".into());
    }
    match UnixStream::connect(path) {
        Ok(_) => Err("worker control socket is already active".into()),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
            ) =>
        {
            std::fs::remove_file(path).map_err(|error| error.to_string())
        }
        Err(error) => Err(format!("cannot determine worker socket liveness: {error}")),
    }
}

/// Control-plane adapter for the existing `/platform` routes. It does not add
/// a route or alter any response shape: it only brackets lifecycle operations
/// with watcher retirement fencing and registration.
pub struct DockerOciControlPlane {
    service: Arc<
        OciService,
    >,
    modes: Arc<protrus_core::IsolationModes>,
    factory: Arc<OciRuntimeFactory<DockerCliEngine, VerifiedOciLaunchPolicy>>,
    engine: DockerCliEngine,
    watches: Arc<OciPairWatchRegistry>,
}

#[derive(Clone)]
struct RetiringPair {
    runtime_id: String,
    revision: Revision,
}

impl DockerOciDeployment {
    pub fn control_plane(self, watches: Arc<OciPairWatchRegistry>) -> DockerOciControlPlane {
        DockerOciControlPlane {
            service: self.service,
            modes: self.modes,
            factory: self.factory,
            engine: self.engine,
            watches,
        }
    }
}

impl DockerOciControlPlane {
    /// Protean `ContainerWorkerIsolation.shutdown`: on host shutdown, fence every pair as
    /// retiring so its exit is not taken for a crash, then remove each worker+gateway pair.
    /// Stop the pair-watch scheduler first. Reports a `protrus_oci_shutdown` event on stderr.
    pub fn shutdown_pairs(&self) -> usize {
        for container in self.factory.containers() {
            let _ = self.watches.mark_retiring(&container.runtime_id);
        }
        let (retired, failed) = self.factory.retire_all();
        eprintln!(
            "{}",
            serde_json::json!({
                "event": "protrus_oci_shutdown",
                "pairs": retired.len(),
                "failed": failed
                    .iter()
                    .map(|(runtime_id, error)| serde_json::json!({"runtime_id": runtime_id, "error": error}))
                    .collect::<Vec<_>>(),
            })
        );
        retired.len()
    }

    fn fence(&self, module_id: &ModuleId) -> Result<Option<RetiringPair>, String> {
        let Some(record) = self
            .service
            .module_record(module_id)
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        if record.observed_state != protrus_core::ObservedState::Active || !self.in_container(&record)
        {
            return Ok(None);
        }
        let container = self.factory.container(&record)?;
        self.watches.mark_retiring(&container.runtime_id)?;
        Ok(Some(RetiringPair {
            runtime_id: container.runtime_id,
            revision: record.revision,
        }))
    }

    /// Whether `record` runs in a container pair; an in-process module has no pair to watch.
    fn in_container(&self, record: &ModuleRecord) -> bool {
        self.modes.mode_of(&record.module_id).as_deref() != Some(protrus_core::IN_PROCESS_MODE)
    }

    fn restore(&self, retiring: Option<&RetiringPair>) {
        if let Some(retiring) = retiring {
            let _ = self.watches.resume(&retiring.runtime_id);
        }
    }

    fn finish(&self, retiring: Option<RetiringPair>, record: &ModuleRecord) -> Result<(), String> {
        if let Some(retiring) = retiring {
            if retiring.revision == record.revision {
                self.watches.resume(&retiring.runtime_id)?;
                return Ok(());
            }
            self.watches.remove(&retiring.runtime_id)?;
        }
        if record.observed_state == protrus_core::ObservedState::Active && self.in_container(record) {
            let container = self.factory.container(record)?;
            let watcher = RegisteredOciFactoryWatch::new(
                container.clone(),
                record.clone(),
                self.factory.clone(),
                self.service.clone(),
                self.engine.clone(),
                self.watches.clone(),
            );
            self.watches.register(&container, Arc::new(watcher))?;
        }
        Ok(())
    }

    pub fn service(
        &self,
    ) -> &Arc<
        OciService,
    > {
        &self.service
    }

    /// Startup recovery, as Protean's `ModuleReconciler` runs `ModulePlatform.reconcile` in every
    /// isolation mode: redeploys the stored ACTIVE modules (a failing one is logged, skipped and
    /// left DEGRADED), then watches each recovered pair for crashes as a deploy would. The engine
    /// removes a stale same-name container from the previous host before each launch (design 05).
    pub fn reconcile_stored(&self) -> Result<usize, String> {
        let recovered = startup_reconcile(&self.service)?;
        for record in self.service.active_modules()? {
            self.finish(None, &record)?;
        }
        Ok(recovered)
    }
}

macro_rules! delegate_control_read {
    ($trait_name:ident, $method:ident, ($($arg:ident : $type:ty),*) -> $result:ty) => {
        impl $trait_name for DockerOciControlPlane {
            fn $method(&self, $($arg: $type),*) -> $result { self.service.$method($($arg),*) }
        }
    };
}
impl ModuleStatusSource for DockerOciControlPlane {
    fn module(&self, id: &ModuleId) -> Result<Option<ModuleRecord>, String> {
        self.service.module(id)
    }
    fn runtime_id(&self, record: &ModuleRecord) -> Option<String> {
        ModuleStatusSource::runtime_id(self.service.as_ref(), record)
    }
    fn bound_generation(&self, record: &ModuleRecord) -> Option<u64> {
        ModuleStatusSource::bound_generation(self.service.as_ref(), record)
    }
    fn isolation_mode(&self) -> &'static str {
        ModuleStatusSource::isolation_mode(self.service.as_ref())
    }
    fn isolation_mode_of(&self, record: &ModuleRecord) -> String {
        ModuleStatusSource::isolation_mode_of(self.service.as_ref(), record)
    }
    fn library_exports(&self, record: &ModuleRecord) -> Vec<String> {
        ModuleStatusSource::library_exports(self.service.as_ref(), record)
    }
    fn bridged_services(&self, record: &ModuleRecord) -> Vec<String> {
        ModuleStatusSource::bridged_services(self.service.as_ref(), record)
    }
    fn runtimes(&self) -> Result<Vec<protrus_core::RuntimeInfo>, String> {
        ModuleStatusSource::runtimes(self.service.as_ref())
    }
}
delegate_control_read!(ModuleListSource, active_modules, () -> Result<Vec<ModuleRecord>, String>);
delegate_control_read!(ModuleRouteSource, routes, (id: &ModuleId) -> Result<Vec<RouteInfo>, String>);
delegate_control_read!(ModuleHistorySource, history, (id: &ModuleId) -> Result<Vec<ModuleRecord>, String>);
delegate_control_read!(ArtifactSource, artifact, (digest: &ArtifactDigest) -> Result<Option<SignedArtifact>, String>);

impl DeploySource for DockerOciControlPlane {
    fn deploy(&self, request: protrus_gate::DeployRequest) -> Result<ModuleRecord, ControlError> {
        self.deploy_with_progress(request, &protrus_gate::NoDeployProgress)
    }
    fn deploy_with_progress(
        &self,
        request: protrus_gate::DeployRequest,
        progress: &dyn protrus_gate::DeployProgress,
    ) -> Result<ModuleRecord, ControlError> {
        let retiring = self.fence(&request.record.module_id)?;
        match self.service.deploy_with_progress(request, progress) {
            Ok(outcome) => Ok(self
                .finish(retiring, &outcome.record)
                .map(|_| outcome.record)?),
            Err(error) => {
                self.restore(retiring.as_ref());
                Err(error.into())
            }
        }
    }
}
impl ApprovalSource for DockerOciControlPlane {
    fn approve_pending(
        &self,
        id: &ModuleId,
        approver: &str,
    ) -> Result<ModuleRecord, ControlError> {
        let outcome = self.service.approve_pending(id, approver)?;
        self.finish(None, &outcome.record)?;
        Ok(outcome.record)
    }
    fn reject_pending(&self, id: &ModuleId, approver: &str) -> Result<(), String> {
        self.service
            .reject_pending(id, approver)
            .map_err(|error| error.to_string())
    }
}
impl RollbackSource for DockerOciControlPlane {
    fn rollback_stored(&self, id: &ModuleId, revision: Revision) -> Result<ModuleRecord, String> {
        let retiring = self.fence(id)?;
        match self.service.rollback_stored(id, revision) {
            Ok(outcome) => self
                .finish(retiring, &outcome.record)
                .map(|_| outcome.record),
            Err(error) => {
                self.restore(retiring.as_ref());
                Err(error.to_string())
            }
        }
    }
}
impl UninstallSource for DockerOciControlPlane {
    fn uninstall(&self, id: &ModuleId) -> Result<(), String> {
        let retiring = self.fence(id)?;
        match self.service.uninstall(id) {
            Ok(()) => {
                if let Some(retiring) = retiring {
                    self.watches.remove(&retiring.runtime_id)?;
                }
                Ok(())
            }
            Err(error) => {
                self.restore(retiring.as_ref());
                Err(error.to_string())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct RuntimeKey {
    module_id: String,
    revision: u64,
}

impl RuntimeKey {
    fn from_record(record: &ModuleRecord) -> Self {
        Self {
            module_id: record.module_id.as_str().into(),
            revision: record.revision.0,
        }
    }
}

/// `RuntimeBackend` factory for module/revision-specific HTTP OCI runtimes.
/// It creates a pair during Prepare, retains it through Verify/Activate, and
/// retires exactly that pair during Drain/Stop. The resolver supplies all
/// host-owned launch inputs, so a signed module artifact cannot choose an OCI
/// image, gateway, network, or control secret.
pub struct OciRuntimeFactory<E: OciEngine + Clone, R: OciLaunchResolver> {
    engine: E,
    resolver: R,
    data_plane: Option<(Arc<WorkerHttpProxy>, usize)>,
    runtimes: Mutex<BTreeMap<RuntimeKey, OciHttpWorkerRuntime<E>>>,
    /// `/platform/runtimes` view of each pair: LIVE once prepared, RETIRING while it drains.
    listing: Mutex<BTreeMap<RuntimeKey, protrus_core::RuntimeInfo>>,
}

impl<E: OciEngine + Clone, R: OciLaunchResolver> OciRuntimeFactory<E, R> {
    pub fn new(engine: E, resolver: R) -> Self {
        Self {
            engine,
            resolver,
            data_plane: None,
            runtimes: Mutex::new(BTreeMap::new()),
            listing: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn with_data_plane(
        mut self,
        proxy: Arc<WorkerHttpProxy>,
        max_response_body: usize,
    ) -> Self {
        self.data_plane = Some((proxy, max_response_body));
        self
    }

    /// Returns the immutable worker+gateway identity after Prepare so a host
    /// can register its crash watcher. It exposes no lifecycle operation.
    pub fn container(&self, record: &ModuleRecord) -> Result<OciContainer, String> {
        self.runtimes
            .lock()
            .map_err(|_| "runtime factory lock poisoned".to_owned())?
            .get(&RuntimeKey::from_record(record))
            .map(|runtime| runtime.container().clone())
            .ok_or_else(|| "runtime does not exist for module revision".to_owned())
    }

    /// Releases the host-side entry for a pair that the watcher has already
    /// established is dead. A best-effort lifecycle stop removes the exact
    /// proxy target even though its control request is expected to fail after
    /// a crash. Reconciliation must be allowed to create the persisted
    /// revision again, so a dead entry is never retained on that failure.
    pub fn reap_crashed(&self, record: &ModuleRecord) -> Result<(), String> {
        let runtime = self
            .runtimes
            .lock()
            .map_err(|_| "runtime factory lock poisoned".to_owned())?
            .remove(&RuntimeKey::from_record(record));
        if let Some(runtime) = runtime {
            let _ = runtime.drain_and_stop(record);
        }
        self.unlist(record);
        Ok(())
    }

    fn unlist(&self, record: &ModuleRecord) {
        if let Ok(mut listing) = self.listing.lock() {
            listing.remove(&RuntimeKey::from_record(record));
        }
    }

    /// Every pair this factory currently holds, worker and gateway identity together.
    pub fn containers(&self) -> Vec<OciContainer> {
        self.runtimes
            .lock()
            .map(|runtimes| runtimes.values().map(|runtime| runtime.container().clone()).collect())
            .unwrap_or_default()
    }

    /// Protean's `ContainerWorkerIsolation.shutdown` retire: forgets every pair and removes
    /// its containers without a drain, as `docker rm -f` does there. Returns the pairs it
    /// removed; a pair whose removal failed is reported by runtime id in the error list.
    pub fn retire_all(&self) -> (Vec<OciContainer>, Vec<(String, String)>) {
        let runtimes = match self.runtimes.lock() {
            Ok(mut runtimes) => std::mem::take(&mut *runtimes),
            Err(_) => return (Vec::new(), vec![("*".into(), "runtime factory lock poisoned".into())]),
        };
        if let Ok(mut listing) = self.listing.lock() {
            listing.clear();
        }
        let mut retired = Vec::new();
        let mut failed = Vec::new();
        for runtime in runtimes.into_values() {
            let container = runtime.container().clone();
            match self.engine.stop(&container) {
                Ok(()) => retired.push(container),
                Err(error) => failed.push((container.runtime_id.clone(), error.to_string())),
            }
        }
        (retired, failed)
    }

    fn runtime_error(phase: &'static str, error: impl ToString) -> RuntimeError {
        RuntimeError {
            phase,
            message: error.to_string(),
        }
    }
}

impl<E: OciEngine + Clone, R: OciLaunchResolver> RuntimeBackend for OciRuntimeFactory<E, R> {
    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let key = RuntimeKey::from_record(record);
        let mut runtimes = self
            .runtimes
            .lock()
            .map_err(|_| Self::runtime_error("oci_runtime", "runtime factory lock poisoned"))?;
        if runtimes.contains_key(&key) {
            return Err(Self::runtime_error(
                "oci_prepare",
                "runtime already exists for module revision",
            ));
        }
        let resolved = self
            .resolver
            .resolve(record)
            .map_err(|error| Self::runtime_error("oci_resolve", error))?;
        if resolved.launch.module_id != record.module_id
            || resolved.launch.revision != record.revision
        {
            return Err(Self::runtime_error(
                "oci_resolve",
                "resolved OCI launch does not match deployment record",
            ));
        }
        let runtime = OciHttpWorkerRuntime::launch(
            self.engine.clone(),
            resolved.launch,
            resolved.control_secret,
        )
        .map_err(|error| Self::runtime_error("oci_launch", error))?;
        let runtime = match &self.data_plane {
            Some((proxy, max_response_body)) => runtime
                .with_data_plane(proxy.clone(), *max_response_body)
                .map_err(|error| Self::runtime_error("oci_data_plane", error))?,
            None => runtime,
        };
        runtime.prepare(record)?;
        if let (Some(runtime_id), Ok(mut listing)) =
            (runtime.runtime_id(record), self.listing.lock())
        {
            listing.insert(
                key.clone(),
                protrus_core::RuntimeInfo {
                    runtime_id,
                    mode: runtime.isolation_mode().into(),
                    scope: record.scope.clone(),
                    state: protrus_core::RuntimeState::Live,
                    since_epoch_ms: protrus_core::epoch_millis_now(),
                    module_ids: vec![],
                },
            );
        }
        runtimes.insert(key, runtime);
        Ok(())
    }

    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.runtimes
            .lock()
            .map_err(|_| Self::runtime_error("oci_runtime", "runtime factory lock poisoned"))?
            .get(&RuntimeKey::from_record(record))
            .ok_or_else(|| {
                Self::runtime_error("oci_verify", "runtime does not exist for module revision")
            })?
            .verify(record)
    }

    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.runtimes
            .lock()
            .map_err(|_| Self::runtime_error("oci_runtime", "runtime factory lock poisoned"))?
            .get(&RuntimeKey::from_record(record))
            .ok_or_else(|| {
                Self::runtime_error("oci_activate", "runtime does not exist for module revision")
            })?
            .activate(record)
    }

    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let runtime = self
            .runtimes
            .lock()
            .map_err(|_| Self::runtime_error("oci_runtime", "runtime factory lock poisoned"))?
            .remove(&RuntimeKey::from_record(record))
            .ok_or_else(|| {
                Self::runtime_error("oci_stop", "runtime does not exist for module revision")
            })?;
        if let Ok(mut listing) = self.listing.lock()
            && let Some(info) = listing.get_mut(&RuntimeKey::from_record(record))
        {
            info.state = protrus_core::RuntimeState::Retiring;
        }
        let result = runtime.drain_and_stop(record);
        self.unlist(record);
        result
    }

    fn runtime_id(&self, record: &ModuleRecord) -> Option<String> {
        self.runtimes
            .lock()
            .ok()?
            .get(&RuntimeKey::from_record(record))
            .and_then(|runtime| runtime.runtime_id(record))
    }

    fn isolation_mode(&self) -> &'static str {
        protrus_runtime_oci::CONTAINER_MODE
    }

    fn runtimes(&self) -> Vec<protrus_core::RuntimeInfo> {
        self.listing
            .lock()
            .map(|listing| listing.values().cloned().collect())
            .unwrap_or_default()
    }
}

impl<S: ModuleStore, B: RuntimeBackend> DeploymentReconcileTrigger<S, B> {
    pub fn new(service: Arc<DeploymentService<S, B>>) -> Self {
        Self { service }
    }
}

impl<S: ModuleStore, B: RuntimeBackend> StoredReconcileTrigger
    for DeploymentReconcileTrigger<S, B>
{
    fn reconcile_stored(&self) -> Result<(), String> {
        let outcomes = self
            .service
            .reconcile_stored()
            .map_err(|error| error.to_string())?;
        if let Some(error) = outcomes.into_iter().find_map(Result::err) {
            return Err(error.to_string());
        }
        Ok(())
    }
}

/// Constructs the only supported OCI crash-recovery connection: pair liveness
/// may request persisted reconciliation, but cannot launch a replacement on
/// its own. The caller drives `poll_once` from its host event loop.
pub fn watch_oci_pair<S, B, E>(
    engine: E,
    container: OciContainer,
    service: Arc<DeploymentService<S, B>>,
) -> OciCrashWatcher<E, DeploymentReconcileTrigger<S, B>>
where
    S: ModuleStore,
    B: RuntimeBackend,
    E: OciEngine,
{
    OciCrashWatcher::new(engine, container, DeploymentReconcileTrigger::new(service))
}

/// Crash callback for the production OCI runtime factory. It first drops the
/// dead pair's local lifecycle and proxy state, then asks the deployment owner
/// to bring that module back from its persisted signed record. The watcher
/// never launches a replacement directly.
pub struct ReapingDeploymentReconcileTrigger<S, E, R, B = Arc<OciRuntimeFactory<E, R>>>
where
    S: ModuleStore,
    E: OciEngine + Clone,
    R: OciLaunchResolver,
    B: RuntimeBackend,
{
    record: ModuleRecord,
    factory: Arc<OciRuntimeFactory<E, R>>,
    service: Arc<DeploymentService<S, B>>,
}

impl<S, E, R, B> ReapingDeploymentReconcileTrigger<S, E, R, B>
where
    S: ModuleStore,
    E: OciEngine + Clone,
    R: OciLaunchResolver,
    B: RuntimeBackend,
{
    pub fn new(
        record: ModuleRecord,
        factory: Arc<OciRuntimeFactory<E, R>>,
        service: Arc<DeploymentService<S, B>>,
    ) -> Self {
        Self {
            record,
            factory,
            service,
        }
    }
}

impl<S, E, R, B> StoredReconcileTrigger for ReapingDeploymentReconcileTrigger<S, E, R, B>
where
    S: ModuleStore,
    E: OciEngine + Clone,
    R: OciLaunchResolver,
    B: RuntimeBackend,
{
    /// Brings back only the crashed module from its persisted signed record. Reconciling every
    /// stored record here would prepare the live pairs of the other modules again, which fails
    /// with "runtime already exists" and leaves them degraded.
    fn reconcile_stored(&self) -> Result<(), String> {
        static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
        self.factory.reap_crashed(&self.record)?;
        let attempt = format!("pair-{}", ATTEMPTS.fetch_add(1, Ordering::Relaxed));
        self.service
            .redeploy_reaped_after_crash(&self.record.module_id, &self.record.revision, &attempt)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }
}

/// Constructs a crash watcher with factory reaping. Keep the returned watcher
/// in `OciPairWatchRegistry` immediately after successful activation.
pub fn watch_oci_factory_pair<S, E, R, B>(
    engine: E,
    container: OciContainer,
    record: ModuleRecord,
    factory: Arc<OciRuntimeFactory<E, R>>,
    service: Arc<DeploymentService<S, B>>,
) -> OciCrashWatcher<E, ReapingDeploymentReconcileTrigger<S, E, R, B>>
where
    S: ModuleStore,
    E: OciEngine + Clone,
    R: OciLaunchResolver,
    B: RuntimeBackend,
{
    OciCrashWatcher::new(
        engine,
        container,
        ReapingDeploymentReconcileTrigger::new(record, factory, service),
    )
}

/// Registry-aware production watcher. A successful stored reconciliation has
/// created a replacement pair through the deployment owner; this wrapper
/// swaps the consumed one-shot watcher for that replacement identity.
type OciServiceReconcileTrigger = ReapingDeploymentReconcileTrigger<
    HostModuleStore,
    DockerCliEngine,
    VerifiedOciLaunchPolicy,
    ModeRoutedBackend<Arc<OciFactory>>,
>;

struct RegisteredOciFactoryWatch {
    inner: OciCrashWatcher<DockerCliEngine, OciServiceReconcileTrigger>,
    runtime_id: String,
    record: ModuleRecord,
    factory: Arc<OciRuntimeFactory<DockerCliEngine, VerifiedOciLaunchPolicy>>,
    service: Arc<
        OciService,
    >,
    engine: DockerCliEngine,
    registry: Arc<OciPairWatchRegistry>,
}

impl RegisteredOciFactoryWatch {
    fn new(
        container: OciContainer,
        record: ModuleRecord,
        factory: Arc<OciRuntimeFactory<DockerCliEngine, VerifiedOciLaunchPolicy>>,
        service: Arc<
            OciService,
        >,
        engine: DockerCliEngine,
        registry: Arc<OciPairWatchRegistry>,
    ) -> Self {
        Self {
            inner: watch_oci_factory_pair(
                engine.clone(),
                container.clone(),
                record.clone(),
                factory.clone(),
                service.clone(),
            ),
            runtime_id: container.runtime_id,
            record,
            factory,
            service,
            engine,
            registry,
        }
    }

    fn replace_after_reconcile(&self) -> Result<(), String> {
        let container = self.factory.container(&self.record)?;
        self.registry.remove(&self.runtime_id)?;
        let replacement = Self::new(
            container.clone(),
            self.record.clone(),
            self.factory.clone(),
            self.service.clone(),
            self.engine.clone(),
            self.registry.clone(),
        );
        self.registry.register(&container, Arc::new(replacement))
    }

    fn observe(
        &self,
        outcome: protrus_runtime_oci::CrashWatchOutcome,
    ) -> Result<protrus_runtime_oci::CrashWatchOutcome, String> {
        if outcome == protrus_runtime_oci::CrashWatchOutcome::ReconcileTriggered {
            self.replace_after_reconcile()?;
        }
        Ok(outcome)
    }
}

impl HostPairWatch for RegisteredOciFactoryWatch {
    fn poll_once(&self) -> Result<protrus_runtime_oci::CrashWatchOutcome, String> {
        self.inner
            .poll_once()
            .map_err(|error| error.to_string())
            .and_then(|outcome| self.observe(outcome))
    }
    fn poll_once_with_auto_restart(
        &self,
        auto_restart: bool,
    ) -> Result<protrus_runtime_oci::CrashWatchOutcome, String> {
        self.inner
            .poll_once_with_auto_restart(auto_restart)
            .map_err(|error| error.to_string())
            .and_then(|outcome| self.observe(outcome))
    }
    fn mark_retiring(&self) {
        self.inner.mark_retiring();
    }
    fn resume(&self) {
        self.inner.resume();
    }
}

/// Object-safe watcher boundary for a host event loop. It deliberately has no
/// start method: the application owns scheduling and shutdown, while this
/// registry owns only pair identity and retirement fencing.
pub trait HostPairWatch: Send + Sync {
    fn poll_once(&self) -> Result<protrus_runtime_oci::CrashWatchOutcome, String>;
    fn poll_once_with_auto_restart(
        &self,
        auto_restart: bool,
    ) -> Result<protrus_runtime_oci::CrashWatchOutcome, String>;
    fn mark_retiring(&self);
    fn resume(&self);
}

pub type PairWatchPoll = (
    String,
    Result<protrus_runtime_oci::CrashWatchOutcome, String>,
);

/// Host-owned live policy matching Protean's exit-time auto-restart setting.
#[derive(Default)]
pub struct LiveAutoRestart(AtomicBool);

impl LiveAutoRestart {
    pub fn new(enabled: bool) -> Self {
        Self(AtomicBool::new(enabled))
    }

    pub fn enabled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    pub fn set_enabled(&self, enabled: bool) {
        self.0.store(enabled, Ordering::Release);
    }
}

pub trait AutoRestartPolicy: Send + Sync {
    fn enabled(&self) -> bool;
}

impl AutoRestartPolicy for LiveAutoRestart {
    fn enabled(&self) -> bool {
        self.enabled()
    }
}

impl<F> AutoRestartPolicy for F
where
    F: Fn() -> bool + Send + Sync,
{
    fn enabled(&self) -> bool {
        self()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PairWatchEvent {
    Poll(PairWatchPoll),
    RegistryError(String),
}

pub trait PairWatchEventSink: Send + Sync {
    fn record(&self, event: PairWatchEvent);
}

impl<F> PairWatchEventSink for F
where
    F: Fn(PairWatchEvent) + Send + Sync,
{
    fn record(&self, event: PairWatchEvent) {
        self(event)
    }
}

/// Host-private supervision counters. These are intentionally separate from
/// request tracing and `AuditEvent`: a pair crash has no trustworthy module
/// id/revision until stored reconciliation has completed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PairWatchMetricsSnapshot {
    pub polls: u64,
    pub running: u64,
    pub retiring: u64,
    pub restart_suppressed: u64,
    pub reconcile_triggered: u64,
    pub already_triggered: u64,
    pub failures: u64,
}

#[derive(Default)]
pub struct PairWatchMetrics {
    snapshot: Mutex<PairWatchMetricsSnapshot>,
}

impl PairWatchMetrics {
    pub fn snapshot(&self) -> PairWatchMetricsSnapshot {
        self.snapshot
            .lock()
            .expect("pair watch metrics lock is not poisoned")
            .clone()
    }
}

impl PairWatchEventSink for PairWatchMetrics {
    fn record(&self, event: PairWatchEvent) {
        let mut snapshot = self
            .snapshot
            .lock()
            .expect("pair watch metrics lock is not poisoned");
        match event {
            PairWatchEvent::Poll((_, Ok(outcome))) => {
                snapshot.polls += 1;
                match outcome {
                    protrus_runtime_oci::CrashWatchOutcome::Running => snapshot.running += 1,
                    protrus_runtime_oci::CrashWatchOutcome::Retiring => snapshot.retiring += 1,
                    protrus_runtime_oci::CrashWatchOutcome::RestartSuppressed => {
                        snapshot.restart_suppressed += 1
                    }
                    protrus_runtime_oci::CrashWatchOutcome::ReconcileTriggered => {
                        snapshot.reconcile_triggered += 1
                    }
                    protrus_runtime_oci::CrashWatchOutcome::AlreadyTriggered => {
                        snapshot.already_triggered += 1
                    }
                }
            }
            PairWatchEvent::Poll((_, Err(_))) | PairWatchEvent::RegistryError(_) => {
                snapshot.failures += 1
            }
        }
    }
}

/// Default production sink for pair supervision. Counters remain in-process
/// and every non-steady result is emitted as one structured stderr line so a
/// host log collector can alert without creating a public control-plane API.
pub struct PairWatchTelemetry {
    metrics: Arc<PairWatchMetrics>,
}

impl PairWatchTelemetry {
    pub fn new(metrics: Arc<PairWatchMetrics>) -> Self {
        Self { metrics }
    }

    pub fn metrics(&self) -> &Arc<PairWatchMetrics> {
        &self.metrics
    }
}

impl PairWatchEventSink for PairWatchTelemetry {
    fn record(&self, event: PairWatchEvent) {
        self.metrics.record(event.clone());
        match event {
            PairWatchEvent::Poll((
                runtime_id,
                Ok(protrus_runtime_oci::CrashWatchOutcome::Running),
            )) => {
                let _ = runtime_id;
            }
            PairWatchEvent::Poll((runtime_id, outcome)) => {
                eprintln!(
                    "{{\"event\":\"protrus_pair_watch\",\"runtime_id\":{},\"outcome\":{}}}",
                    json_string(&runtime_id),
                    json_string(&format!("{outcome:?}"))
                );
            }
            PairWatchEvent::RegistryError(error) => {
                eprintln!(
                    "{{\"event\":\"protrus_pair_watch_registry_error\",\"error\":{}}}",
                    json_string(&error)
                );
            }
        }
    }
}

/// Protean `ModulePlatform.reconcile`: each module failure is logged and skipped so one bad
/// module (for example one whose scope is CLOSED) cannot keep the host from starting. The
/// deployment service has already recorded the failed module as DEGRADED with its reason.
fn startup_reconcile<S: ModuleStore, B: RuntimeBackend>(
    service: &DeploymentService<S, B>,
) -> Result<usize, String> {
    let outcomes = service
        .reconcile_stored()
        .map_err(|error| error.to_string())?;
    let total = outcomes.len();
    let mut recovered = 0;
    for outcome in outcomes {
        match outcome {
            Ok(_) => recovered += 1,
            Err(error) => eprintln!(
                "{{\"event\":\"protrus_reconcile_skipped\",\"error\":{}}}",
                json_string(&error.to_string())
            ),
        }
    }
    if total > 0 {
        eprintln!(
            "{{\"event\":\"protrus_reconcile\",\"recovered\":{recovered},\"total\":{total}}}"
        );
    }
    Ok(recovered)
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).expect("serializing a string cannot fail")
}

impl<E, T> HostPairWatch for OciCrashWatcher<E, T>
where
    E: OciEngine,
    T: StoredReconcileTrigger,
{
    fn poll_once(&self) -> Result<protrus_runtime_oci::CrashWatchOutcome, String> {
        OciCrashWatcher::poll_once(self).map_err(|error| error.to_string())
    }

    fn poll_once_with_auto_restart(
        &self,
        auto_restart: bool,
    ) -> Result<protrus_runtime_oci::CrashWatchOutcome, String> {
        OciCrashWatcher::poll_once_with_auto_restart(self, auto_restart)
            .map_err(|error| error.to_string())
    }

    fn mark_retiring(&self) {
        OciCrashWatcher::mark_retiring(self);
    }

    fn resume(&self) {
        OciCrashWatcher::resume(self);
    }
}

/// Host-owned collection of pair watchers. `poll_once` snapshots the
/// collection before callbacks run, so a reconciliation path may register or
/// remove a pair without holding the registry lock.
#[derive(Default)]
pub struct OciPairWatchRegistry {
    watches: Mutex<BTreeMap<String, Arc<dyn HostPairWatch>>>,
}

impl OciPairWatchRegistry {
    pub fn register(
        &self,
        container: &OciContainer,
        watcher: Arc<dyn HostPairWatch>,
    ) -> Result<(), String> {
        let mut watches = self.watches.lock().map_err(|_| "watch registry poisoned")?;
        if watches.contains_key(&container.runtime_id) {
            return Err(format!(
                "pair watcher already exists for {}",
                container.runtime_id
            ));
        }
        watches.insert(container.runtime_id.clone(), watcher);
        Ok(())
    }

    /// Fence an intentional drain/stop before the runtime is retired.
    pub fn mark_retiring(&self, runtime_id: &str) -> Result<(), String> {
        let watches = self.watches.lock().map_err(|_| "watch registry poisoned")?;
        let watcher = watches
            .get(runtime_id)
            .ok_or_else(|| format!("pair watcher does not exist for {runtime_id}"))?;
        watcher.mark_retiring();
        Ok(())
    }

    /// Re-enables crash observation when a replacement/stop transaction
    /// fails before it has actually retired the previous pair.
    pub fn resume(&self, runtime_id: &str) -> Result<(), String> {
        let watches = self.watches.lock().map_err(|_| "watch registry poisoned")?;
        let watcher = watches
            .get(runtime_id)
            .ok_or_else(|| format!("pair watcher does not exist for {runtime_id}"))?;
        watcher.resume();
        Ok(())
    }

    /// Removes a watcher after the host has retired a pair or installed its
    /// replacement. It does not stop containers.
    pub fn remove(&self, runtime_id: &str) -> Result<(), String> {
        self.watches
            .lock()
            .map_err(|_| "watch registry poisoned")?
            .remove(runtime_id);
        Ok(())
    }

    pub fn poll_once(&self) -> Result<Vec<PairWatchPoll>, String> {
        self.poll_once_with_auto_restart(true)
    }

    /// The flag is sampled once per host poll; an exited pair consumes the
    /// value that was live when its crash was observed.
    pub fn poll_once_with_auto_restart(
        &self,
        auto_restart: bool,
    ) -> Result<Vec<PairWatchPoll>, String> {
        let snapshot = self
            .watches
            .lock()
            .map_err(|_| "watch registry poisoned")?
            .iter()
            .map(|(runtime_id, watcher)| (runtime_id.clone(), watcher.clone()))
            .collect::<Vec<_>>();
        Ok(snapshot
            .into_iter()
            .map(|(runtime_id, watcher)| {
                (
                    runtime_id,
                    watcher.poll_once_with_auto_restart(auto_restart),
                )
            })
            .collect())
    }
}

/// Background driver for a host-owned registry. It does not own container
/// lifecycles; every observed result is emitted to the caller-supplied sink so
/// the host can audit, meter, or alert on recovery decisions.
pub struct OciPairWatchScheduler {
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl OciPairWatchScheduler {
    pub fn start(
        registry: Arc<OciPairWatchRegistry>,
        auto_restart: Arc<dyn AutoRestartPolicy>,
        interval: Duration,
        sink: Arc<dyn PairWatchEventSink>,
    ) -> Result<Self, String> {
        if interval.is_zero() {
            return Err("pair watch interval must be non-zero".into());
        }
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_shutdown = shutdown.clone();
        let thread = thread::Builder::new()
            .name("protrus-oci-pair-watch".into())
            .spawn(move || {
                while !thread_shutdown.load(Ordering::Acquire) {
                    let enabled = auto_restart.enabled();
                    match registry.poll_once_with_auto_restart(enabled) {
                        Ok(results) => {
                            for result in results {
                                sink.record(PairWatchEvent::Poll(result));
                            }
                        }
                        Err(error) => sink.record(PairWatchEvent::RegistryError(error)),
                    }
                    thread::park_timeout(interval);
                }
            })
            .map_err(|error| error.to_string())?;
        Ok(Self {
            shutdown,
            thread: Some(thread),
        })
    }

    pub fn stop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

impl Drop for OciPairWatchScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::SigningKey;
    use protrus_artifact::{
        ArtifactBundle, FsArtifactRepository, ManifestV1, MemoryArtifactRepository, SignedArtifact,
    };
    use protrus_core::{
        DesiredState, ModuleId, ModuleRecord, ObservedState, Revision, RuntimeError,
    };
    use protrus_gate::{GatePipeline, SignatureGate};
    use protrus_router::RouteRegistry;
    use protrus_runtime_oci::{CrashWatchOutcome, OciEngineError};
    use std::{collections::BTreeMap, sync::Mutex};

    fn temporary_directory(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "protrus-host-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system clock is after epoch")
                .as_nanos()
        ))
    }

    #[derive(Default)]
    struct Store(Mutex<BTreeMap<ModuleId, ModuleRecord>>);

    #[derive(Debug, thiserror::Error)]
    #[error("store failure")]
    struct StoreError;

    impl ModuleStore for Store {
        type Error = StoreError;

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
            Ok(self
                .0
                .lock()
                .unwrap()
                .values()
                .filter(|record| record.desired_state == DesiredState::Active)
                .cloned()
                .collect())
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

    struct Backend;

    impl RuntimeBackend for Backend {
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
            Ok(())
        }
    }

    #[derive(Clone)]
    struct ExitedEngine;

    impl OciEngine for ExitedEngine {
        fn start(
            &self,
            _: &protrus_runtime_oci::OciWorkerLaunch,
        ) -> Result<OciContainer, OciEngineError> {
            unreachable!("host test observes an existing pair")
        }
        fn stop(&self, _: &OciContainer) -> Result<(), OciEngineError> {
            Ok(())
        }
        fn is_running(&self, _: &OciContainer) -> Result<bool, OciEngineError> {
            Ok(false)
        }
    }

    struct RejectingResolver;

    impl OciLaunchResolver for RejectingResolver {
        fn resolve(&self, _: &ModuleRecord) -> Result<ResolvedOciLaunch, String> {
            Err("host launch policy rejected record".into())
        }
    }

    struct FixtureMaterializer;

    impl ArtifactMaterializer for FixtureMaterializer {
        fn materialize(&self, _: &ArtifactDigest, _: &SignedArtifact) -> Result<PathBuf, String> {
            Ok("/private/artifacts/fixture".into())
        }
    }

    struct TestWatch {
        outcome: CrashWatchOutcome,
        retiring: std::sync::atomic::AtomicBool,
    }

    impl HostPairWatch for TestWatch {
        fn poll_once(&self) -> Result<CrashWatchOutcome, String> {
            Ok(
                if self.retiring.load(std::sync::atomic::Ordering::Relaxed) {
                    CrashWatchOutcome::Retiring
                } else {
                    self.outcome
                },
            )
        }

        fn poll_once_with_auto_restart(&self, _: bool) -> Result<CrashWatchOutcome, String> {
            self.poll_once()
        }

        fn mark_retiring(&self) {
            self.retiring
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }

        fn resume(&self) {
            self.retiring
                .store(false, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[test]
    fn trigger_delegates_to_persisted_reconciliation() {
        let service = Arc::new(DeploymentService::new(
            Store::default(),
            Backend,
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        ));
        DeploymentReconcileTrigger::new(service)
            .reconcile_stored()
            .unwrap();
    }

    #[test]
    fn pair_watch_builder_only_requests_stored_reconciliation() {
        let service = Arc::new(DeploymentService::new(
            Store::default(),
            Backend,
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        ));
        let watcher = watch_oci_pair(
            ExitedEngine,
            OciContainer {
                runtime_id: "worker".into(),
                associated_runtime_ids: vec!["gateway".into()],
                control_socket: "/private/control.sock".into(),
                data_plane_address: "127.0.0.1:18080".parse().unwrap(),
            },
            service,
        );
        assert_eq!(
            watcher.poll_once().unwrap(),
            CrashWatchOutcome::ReconcileTriggered
        );
    }

    #[test]
    fn factory_pair_watcher_reaps_local_state_before_persisted_reconciliation() {
        let factory = Arc::new(OciRuntimeFactory::new(ExitedEngine, RejectingResolver));
        let service = Arc::new(DeploymentService::new(
            Store::default(),
            factory.clone(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        ));
        let record = ModuleRecord {
            module_id: ModuleId::parse("factory-watch").unwrap(),
            revision: Revision(2),
            scope: None,
            artifact_digest: "sha256:fixture".into(),
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Active,
        };
        let watcher = watch_oci_factory_pair(
            ExitedEngine,
            OciContainer {
                runtime_id: "worker".into(),
                associated_runtime_ids: vec!["gateway".into()],
                control_socket: "/private/control.sock".into(),
                data_plane_address: "127.0.0.1:18080".parse().unwrap(),
            },
            record.clone(),
            factory.clone(),
            service,
        );
        assert_eq!(
            watcher.poll_once().unwrap(),
            CrashWatchOutcome::ReconcileTriggered
        );
        assert!(factory.container(&record).is_err());
    }

    #[test]
    fn runtime_factory_rejects_before_an_oci_engine_can_start() {
        let factory = OciRuntimeFactory::new(ExitedEngine, RejectingResolver);
        let error = factory
            .prepare(&ModuleRecord {
                module_id: ModuleId::parse("factory-fixture").unwrap(),
                revision: Revision(1),
                scope: None,
                artifact_digest: "sha256:fixture".into(),
                dependency_generations: vec![],
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Preparing,
            })
            .unwrap_err();
        assert_eq!(error.phase, "oci_resolve");
        assert!(error.message.contains("host launch policy"));
    }

    #[test]
    fn bootstrap_config_rejects_relative_paths_and_invalid_signers() {
        let config = HostBootstrapConfig {
        module_store_url: None,
            state_root: "relative".into(),
            artifact_root: "/private/artifacts".into(),
            control_socket_root: "/private/control".into(),
            control_secret_file: "/private/control/secret".into(),
            worker_image_digest: "sha256:worker".into(),
            gateway_image_digest: "sha256:gateway".into(),
            gateway_profile_artifact_digest: "sha256:profile".into(),
            worker_network: "internal".into(),
            worker_command: vec![],
            gateway_command: vec![],
            allowed_capabilities: BTreeSet::new(),
            pair_watch_interval_ms: 1_000,
            trusted_signers_hex: BTreeMap::from([("test".into(), "zz".into())]),
            database_provisioning: None,
            config: Default::default(),
            identity: None,
        };
        assert!(config.validate().unwrap_err().contains("absolute"));
    }

    #[test]
    fn filesystem_materializer_writes_a_verified_bundle_once() {
        let root = temporary_directory("materializer");
        let artifact = SignedArtifact {
            bundle: ArtifactBundle {
                manifest: ManifestV1 {
                    verification: None,
                    tests: Vec::new(),
                    module_kind: None,
                    exports: Vec::new(),
                    uses: Vec::new(),
                    isolation_mode: None,
                    bridged_services: Vec::new(),
                    api_version: "protrus/v1".into(),
                    kind: "component".into(),
                    id: ModuleId::parse("materializer-fixture").unwrap(),
                    version: "1".into(),
                    component_abi_version: 1,
                    scope: None,
                    routes: vec![],
                    capabilities: vec![],
                    dependencies: Vec::new(),
                },
                files: BTreeMap::from([("module/component.wasm".into(), vec![1, 2, 3])]),
            },
            signer_key_id: "unused-for-materialization".into(),
            signature: vec![],
        };
        let digest = artifact.bundle.digest().unwrap();
        let materializer = FsArtifactMaterializer::new(root.clone());

        let directory = materializer.materialize(&digest, &artifact).unwrap();
        assert_eq!(
            std::fs::read(directory.join("module/component.wasm")).unwrap(),
            vec![1, 2, 3]
        );
        assert_eq!(
            materializer.materialize(&digest, &artifact).unwrap(),
            directory
        );

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn bootstrap_accepts_only_a_signed_gateway_profile_from_its_state_store() {
        let root = temporary_directory("bootstrap");
        let key = SigningKey::from_bytes(&[12; 32]);
        let gateway_image = "sha256:gateway-image";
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
            "gateway-signer",
            &key,
        )
        .unwrap();
        let repository = FsArtifactRepository::new(&root);
        let profile_digest = repository.publish(&profile).unwrap();
        let config = HostBootstrapConfig {
        module_store_url: None,
            state_root: root.clone(),
            artifact_root: root.join("materialized"),
            control_socket_root: root.join("control"),
            control_secret_file: root.join("control/secret"),
            worker_image_digest: "sha256:worker-image".into(),
            gateway_image_digest: gateway_image.into(),
            gateway_profile_artifact_digest: profile_digest.0,
            worker_network: "protrus-internal".into(),
            worker_command: vec!["node".into(), "/fixture/worker.js".into()],
            gateway_command: vec!["node".into(), "/gateway.js".into()],
            allowed_capabilities: BTreeSet::new(),
            pair_watch_interval_ms: 1_000,
            trusted_signers_hex: BTreeMap::from([(
                "gateway-signer".into(),
                key.verifying_key()
                    .as_bytes()
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect(),
            )]),
            database_provisioning: None,
            config: Default::default(),
            identity: None,
        };

        let bootstrap = DockerOciBootstrap::from_config(
            config,
            Arc::new(|| Ok(b"control-secret".to_vec())),
            BTreeSet::new(),
        )
        .unwrap();
        assert_eq!(
            bootstrap.engine.gateway.as_ref().unwrap().image_digest,
            gateway_image
        );
        assert_eq!(
            bootstrap.engine.gateway.as_ref().unwrap().worker_network,
            "protrus-internal"
        );
        let deployment = bootstrap.into_deployment(64 * 1024);
        assert!(Arc::ptr_eq(deployment.service.router(), &deployment.router));
        assert_eq!(
            deployment.engine.gateway.as_ref().unwrap().command,
            vec!["node", "/gateway.js"]
        );
        assert_eq!(
            deployment.engine.command,
            vec!["node", "/fixture/worker.js"]
        );
        // Startup recovery runs over the control plane; an empty store launches nothing.
        let control = deployment.control_plane(Arc::new(OciPairWatchRegistry::default()));
        assert_eq!(control.reconcile_stored().unwrap(), 0);

        std::fs::remove_dir_all(root).unwrap();
    }

    fn host_policy(
        artifacts: Arc<dyn ArtifactRepository>,
        trusted_signers: BTreeMap<String, VerifyingKey>,
        allowed_capabilities: BTreeSet<String>,
    ) -> VerifiedOciLaunchPolicy {
        VerifiedOciLaunchPolicy {
            gate_switches: Arc::default(),
            spawn: Arc::new(protrus_runtime_oci::OciSpawnSettings::new(
                protrus_runtime_oci::OciSpawnValues {
                    image_digest: "sha256:worker".into(),
                    ..Default::default()
                },
            )),
            artifact_root: "/private/artifacts".into(),
            materializer: Arc::new(FixtureMaterializer),
            control_socket_root: "/private/control".into(),
            control_secret_file: "/private/control/secret".into(),
            security_profile: OciSecurityProfile {
                run_as_non_root: true,
                read_only_rootfs: true,
                drop_all_capabilities: true,
                writable_tmpfs: vec!["/tmp".into()],
                private_control_network: true,
            },
            required_component_abi_version: 1,
            allowed_capabilities,
            artifacts,
            trusted_signers: Arc::new(protrus_gate::TrustStore::new(trusted_signers)),
            control_secret: Arc::new(|| Ok(b"host-secret".to_vec())),
            database_credentials: None,
            shared_libs: None,
        }
    }

    fn spawn_settings(image: &str, db_host: &str) -> Arc<protrus_runtime_oci::OciSpawnSettings> {
        Arc::new(protrus_runtime_oci::OciSpawnSettings::new(
            protrus_runtime_oci::OciSpawnValues {
                image_digest: image.into(),
                container_db_host: db_host.into(),
                network: "boot-internal".into(),
                ..Default::default()
            },
        ))
    }

    #[test]
    fn container_spawn_keys_seed_from_bootstrap_and_apply_to_the_next_spawn() {
        let spawn = spawn_settings("sha256:boot", "host.docker.internal");
        let mut registry = config_registry(&serde_json::Map::new()).unwrap();
        bind_spawn_settings(&spawn, &mut registry).unwrap();
        let entry = registry.get("worker.container.image").unwrap();
        assert_eq!(entry.value(), serde_json::json!("sha256:boot"));
        assert!(entry.live_applicable());
        let network = registry.get("worker.container.network").unwrap();
        assert_eq!(network.value(), serde_json::json!("boot-internal"));
        assert!(network.live_applicable());

        let service = protrus_config::ConfigService::new(registry);
        let result = service.apply(
            &serde_json::from_value(serde_json::json!({
                "worker.container.image": "sha256:next",
                "worker.container.memory": "1g",
                "worker.container.pids-limit": 64,
                "worker.container.seccomp": "/etc/protrus/seccomp.json",
                "worker.container.network": "tenant-internal"
            }))
            .unwrap(),
            "test",
        );
        assert!(result.applied);
        assert!(result
            .outcomes
            .iter()
            .all(|outcome| outcome.outcome == protrus_config::Outcome::AppliedFuture));
        let values = spawn.values();
        assert_eq!(values.image_digest, "sha256:next");
        assert_eq!(values.memory, "1g");
        assert_eq!(values.pids_limit, 64);
        assert_eq!(values.seccomp_profile, Some("/etc/protrus/seccomp.json".into()));
        assert_eq!(values.network, "tenant-internal");
    }

    #[test]
    fn a_config_map_image_that_differs_from_the_bootstrap_digest_is_a_startup_error() {
        let spawn = spawn_settings("sha256:boot", "pg");
        let initial = serde_json::from_value(serde_json::json!({"worker.container.image": "sha256:other"})).unwrap();
        let mut registry = config_registry(&initial).unwrap();
        let error = bind_spawn_settings(&spawn, &mut registry).unwrap_err();
        assert!(error.contains("conflicts with bootstrap worker_image_digest"));

        let initial = serde_json::from_value(serde_json::json!({"worker.container.db-host": "db"})).unwrap();
        let mut registry = config_registry(&initial).unwrap();
        let error = bind_spawn_settings(&spawn, &mut registry).unwrap_err();
        assert!(error.contains("conflicts with bootstrap container_db_host"));

        let other_network = serde_json::from_value(serde_json::json!({"worker.container.network": "other"})).unwrap();
        let mut registry = config_registry(&other_network).unwrap();
        let error = bind_spawn_settings(&spawn, &mut registry).unwrap_err();
        assert!(error.contains("conflicts with bootstrap worker_network"), "{error}");

        let defaulted = spawn_settings("sha256:boot", "host.docker.internal");
        let mut registry = config_registry(&initial).unwrap();
        bind_spawn_settings(&defaulted, &mut registry).unwrap();
        assert_eq!(defaulted.values().container_db_host, "db");
    }

    fn provisioning_root(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "protrus-db-keys-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    fn provisioning_section_at(root: &std::path::Path) -> DatabaseProvisioningBootstrapConfig {
        let password_file = root.join("admin-password");
        std::fs::write(&password_file, "from-file\n").unwrap();
        DatabaseProvisioningBootstrapConfig {
            database_url: "postgres://db.internal:5432/postgres".into(),
            admin_user: "provisioner".into(),
            admin_password_file: Some(password_file),
            secret_directory: root.join("secrets"),
            container_db_host: default_container_db_host(),
        }
    }

    fn config_map(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn db_admin_keys_seed_from_the_bootstrap_and_apply_to_the_next_provision() {
        let root = provisioning_root("live");
        let database = provisioning_section_at(&root);
        let initial = serde_json::Map::new();
        let credentials = build_db_scope_credentials(Some(&database), &root, &initial)
            .unwrap()
            .unwrap();
        let mut registry = config_registry(&initial).unwrap();
        bind_database_keys(Some(&credentials), &mut registry).unwrap();

        let url = registry.get("worker.db.admin-url").unwrap();
        assert_eq!(url.value(), serde_json::json!("postgres://db.internal:5432/postgres"));
        assert!(url.live_applicable());
        assert_eq!(
            registry.get("worker.db.admin-username").unwrap().value(),
            serde_json::json!("provisioner")
        );
        // An empty password key means the bootstrap file supplies it.
        assert_eq!(registry.get("worker.db.admin-password").unwrap().value(), serde_json::json!(""));
        assert_eq!(registry.get("worker.db.auto-provision").unwrap().value(), serde_json::json!(true));

        let service = protrus_config::ConfigService::new(registry);
        let result = service.apply(
            &config_map(serde_json::json!({
                "worker.db.admin-url": "postgres://rotated.internal:5432/postgres",
                "worker.db.admin-username": "rotated",
                "worker.db.admin-password": "rotated-secret"
            })),
            "test",
        );
        assert!(result.applied);
        assert!(result
            .outcomes
            .iter()
            .all(|outcome| outcome.outcome == protrus_config::Outcome::AppliedFuture));
        assert_eq!(
            credentials.provisioner().settings(),
            db_scope::AdminSettings {
                url: "postgres://rotated.internal:5432/postgres".into(),
                username: "rotated".into(),
                password: "rotated-secret".into(),
            }
        );
        assert_eq!(
            service.get("worker.db.admin-password").unwrap().value,
            serde_json::json!("***")
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn db_admin_keys_can_replace_the_bootstrap_fields_and_must_agree_with_them() {
        let root = provisioning_root("keys");
        let mut database = provisioning_section_at(&root);
        database.database_url.clear();
        database.admin_user.clear();
        database.admin_password_file = None;
        let initial = config_map(serde_json::json!({
            "worker.db.admin-url": "postgres://from-key:5432/postgres",
            "worker.db.admin-username": "key-user",
            "worker.db.admin-password": "key-secret"
        }));
        let credentials = build_db_scope_credentials(Some(&database), &root, &initial)
            .unwrap()
            .unwrap();
        assert_eq!(credentials.provisioner().settings().url, "postgres://from-key:5432/postgres");
        assert_eq!(credentials.provisioner().settings().password, "key-secret");
        let mut registry = config_registry(&initial).unwrap();
        bind_database_keys(Some(&credentials), &mut registry).unwrap();

        let without_password = config_map(serde_json::json!({
            "worker.db.admin-url": "postgres://from-key:5432/postgres",
            "worker.db.admin-username": "key-user"
        }));
        let error = build_db_scope_credentials(Some(&database), &root, &without_password)
            .err()
            .unwrap();
        assert!(error.contains("worker.db.admin-password"), "{error}");

        let bootstrap = provisioning_section_at(&root);
        let conflicting = config_map(serde_json::json!({"worker.db.admin-url": "postgres://other:5432/postgres"}));
        let error = build_db_scope_credentials(Some(&bootstrap), &root, &conflicting)
            .err()
            .unwrap();
        assert!(error.contains("conflicts with bootstrap database_provisioning.database_url"), "{error}");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn auto_provision_turns_scope_provisioning_on_or_off_at_startup() {
        let root = provisioning_root("auto");
        let database = provisioning_section_at(&root);

        let off = config_map(serde_json::json!({"worker.db.auto-provision": false}));
        assert!(build_db_scope_credentials(Some(&database), &root, &off).unwrap().is_none());
        let mut registry = config_registry(&off).unwrap();
        bind_database_keys(None, &mut registry).unwrap();
        assert_eq!(registry.get("worker.db.auto-provision").unwrap().value(), serde_json::json!(false));
        assert!(!registry.get("worker.db.admin-url").unwrap().live_applicable());

        let on = config_map(serde_json::json!({"worker.db.auto-provision": true}));
        assert!(build_db_scope_credentials(Some(&database), &root, &on).unwrap().is_some());
        let error = build_db_scope_credentials(None, &root, &on).err().unwrap();
        assert!(error.contains("no database_provisioning"), "{error}");

        // Unset, the bootstrap section decides, as before the key was read.
        let unset = serde_json::Map::new();
        assert!(build_db_scope_credentials(Some(&database), &root, &unset).unwrap().is_some());
        assert!(build_db_scope_credentials(None, &root, &unset).unwrap().is_none());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn verified_policy_derives_grants_only_from_the_signed_artifact() {
        let key = SigningKey::from_bytes(&[7; 32]);
        let artifact = SignedArtifact::sign(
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
                    kind: "component".into(),
                    id: ModuleId::parse("policy-fixture").unwrap(),
                    version: "1".into(),
                    component_abi_version: 1,
                    scope: None,
                    routes: vec![],
                    capabilities: vec!["observe".into()],
                    dependencies: Vec::new(),
                },
                files: BTreeMap::from([("component.wasm".into(), vec![0])]),
            },
            "test",
            &key,
        )
        .unwrap();
        let digest = artifact.bundle.digest().unwrap().0;
        let repository = Arc::new(MemoryArtifactRepository::default());
        repository.publish(&artifact).unwrap();
        let policy = host_policy(
            repository,
            BTreeMap::from([("test".into(), key.verifying_key())]),
            BTreeSet::from(["observe".into()]),
        );
        let record = ModuleRecord {
            module_id: ModuleId::parse("policy-fixture").unwrap(),
            revision: Revision(3),
            scope: None,
            artifact_digest: digest,
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Preparing,
        };
        let resolved = policy.resolve(&record).unwrap();
        assert_eq!(
            resolved.launch.worker_expectation.granted_capabilities,
            BTreeSet::from(["observe".into()])
        );
        assert_eq!(resolved.launch.worker_expectation.revision, Revision(3));
        assert_eq!(resolved.launch.shared_lib_directory, None);

        // A record bound to a shared lib needs the store; the container reads its blobs.
        use protrus_web::SharedLibSource;
        let mut linked = record.clone();
        let mut policy = policy;
        let directory = std::env::temp_dir().join(format!(
            "protrus-oci-libs-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = Arc::new(shared_lib::SharedLibStore::open(&directory, BTreeMap::new()).unwrap());
        store
            .deploy(vec![protrus_web::IncomingLib {
                name: "math".into(),
                version: "1".into(),
                bytes: b"lib".to_vec(),
                signer_key_id: None,
                signature: None,
            }])
            .unwrap();
        linked.dependency_generations = vec![protrus_gate::SharedLibCatalog::current(&*store, "math").unwrap()];
        assert_eq!(
            policy.resolve(&linked).err().as_deref(),
            Some("this deployment links no shared libs")
        );
        policy.shared_libs = Some(store.clone());
        let resolved = policy.resolve(&linked).unwrap();
        assert_eq!(resolved.launch.shared_lib_directory, Some(store.blob_directory()));
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn verified_policy_rejects_disallowed_signed_capability() {
        let key = SigningKey::from_bytes(&[8; 32]);
        let artifact = SignedArtifact::sign(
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
                    kind: "component".into(),
                    id: ModuleId::parse("policy-denied").unwrap(),
                    version: "1".into(),
                    component_abi_version: 1,
                    scope: None,
                    routes: vec![],
                    capabilities: vec!["observe".into()],
                    dependencies: Vec::new(),
                },
                files: BTreeMap::from([("component.wasm".into(), vec![0])]),
            },
            "test",
            &key,
        )
        .unwrap();
        let digest = artifact.bundle.digest().unwrap().0;
        let repository = Arc::new(MemoryArtifactRepository::default());
        repository.publish(&artifact).unwrap();
        let policy = host_policy(
            repository,
            BTreeMap::from([("test".into(), key.verifying_key())]),
            BTreeSet::new(),
        );
        let error = policy
            .resolve(&ModuleRecord {
                module_id: ModuleId::parse("policy-denied").unwrap(),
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
                observed_state: ObservedState::Preparing,
            })
            .unwrap_err();
        assert!(error.contains("disallowed capability"));
    }

    #[test]
    fn a_launch_applies_the_gate_switches_current_at_that_launch() {
        let key = SigningKey::from_bytes(&[8; 32]);
        let mut artifact = SignedArtifact::sign(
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
                    kind: "component".into(),
                    id: ModuleId::parse("unsigned").unwrap(),
                    version: "1".into(),
                    component_abi_version: 1,
                    scope: None,
                    routes: vec![],
                    capabilities: vec!["observe".into()],
                    dependencies: Vec::new(),
                },
                files: BTreeMap::from([("component.wasm".into(), vec![0])]),
            },
            "test",
            &key,
        )
        .unwrap();
        artifact.signer_key_id.clear();
        artifact.signature.clear();
        let digest = artifact.bundle.digest().unwrap().0;
        let repository = Arc::new(MemoryArtifactRepository::default());
        repository.publish(&artifact).unwrap();
        let policy = host_policy(
            repository,
            BTreeMap::from([("test".into(), key.verifying_key())]),
            BTreeSet::new(),
        );
        let record = ModuleRecord {
            module_id: ModuleId::parse("unsigned").unwrap(),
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
            observed_state: ObservedState::Preparing,
        };
        let refusal = |policy: &VerifiedOciLaunchPolicy| policy.resolve(&record).err().unwrap_or_default();

        assert!(refusal(&policy).contains("unsigned OCI artifact"));
        policy.gate_switches.set_signature_required(false);
        assert!(refusal(&policy).contains("disallowed capability"));
        policy.gate_switches.set_review_enabled(false);
        let later = refusal(&policy);
        assert!(!later.contains("unsigned") && !later.contains("disallowed capability"), "{later}");
    }

    #[test]
    fn gateway_provenance_requires_an_exact_signed_image_digest() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let image_digest = "sha256:gateway";
        let artifact = SignedArtifact::sign(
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
                    image_digest.as_bytes().to_vec(),
                )]),
            },
            "gateway-signer",
            &key,
        )
        .unwrap();
        let profile_artifact_digest = artifact.bundle.digest().unwrap().0;
        let repository = Arc::new(MemoryArtifactRepository::default());
        repository.publish(&artifact).unwrap();
        let provenance = GatewayImageProvenance {
            image_digest: image_digest.into(),
            profile_artifact_digest,
            artifacts: repository,
            trusted_signers: BTreeMap::from([("gateway-signer".into(), key.verifying_key())]),
        };
        let engine = docker_engine_with_verified_gateway(
            DockerCliEngine::default(),
            &provenance,
            "worker-internal".into(),
            vec!["gateway".into()],
        )
        .unwrap();
        let gateway = engine.gateway.unwrap();
        assert_eq!(gateway.image_digest, image_digest);
        assert_eq!(gateway.worker_network, "worker-internal");
        assert_eq!(gateway.command, ["gateway"]);
    }

    #[test]
    fn gateway_provenance_rejects_a_profile_for_another_image() {
        let key = SigningKey::from_bytes(&[10; 32]);
        let artifact = SignedArtifact::sign(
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
                    b"sha256:another".to_vec(),
                )]),
            },
            "gateway-signer",
            &key,
        )
        .unwrap();
        let profile_artifact_digest = artifact.bundle.digest().unwrap().0;
        let repository = Arc::new(MemoryArtifactRepository::default());
        repository.publish(&artifact).unwrap();
        let error = GatewayImageProvenance {
            image_digest: "sha256:gateway".into(),
            profile_artifact_digest,
            artifacts: repository,
            trusted_signers: BTreeMap::from([("gateway-signer".into(), key.verifying_key())]),
        }
        .verify("worker-internal".into(), vec![])
        .unwrap_err();
        assert!(error.contains("does not attest"));
    }

    #[test]
    fn registry_snapshots_pairs_and_fences_intentional_retirement() {
        let registry = OciPairWatchRegistry::default();
        let container = OciContainer {
            runtime_id: "worker".into(),
            associated_runtime_ids: vec!["gateway".into()],
            control_socket: "/private/control.sock".into(),
            data_plane_address: "127.0.0.1:18080".parse().unwrap(),
        };
        registry
            .register(
                &container,
                Arc::new(TestWatch {
                    outcome: CrashWatchOutcome::Running,
                    retiring: std::sync::atomic::AtomicBool::new(false),
                }),
            )
            .unwrap();
        assert_eq!(
            registry.poll_once().unwrap(),
            vec![("worker".into(), Ok(CrashWatchOutcome::Running))]
        );
        registry.mark_retiring("worker").unwrap();
        assert_eq!(
            registry.poll_once().unwrap(),
            vec![("worker".into(), Ok(CrashWatchOutcome::Retiring))]
        );
        registry.remove("worker").unwrap();
        assert!(registry.poll_once().unwrap().is_empty());
    }

    #[test]
    fn scheduler_emits_pair_observation_and_stops() {
        let registry = Arc::new(OciPairWatchRegistry::default());
        let container = OciContainer {
            runtime_id: "worker".into(),
            associated_runtime_ids: vec![],
            control_socket: "/private/control.sock".into(),
            data_plane_address: "127.0.0.1:18080".parse().unwrap(),
        };
        registry
            .register(
                &container,
                Arc::new(TestWatch {
                    outcome: CrashWatchOutcome::Running,
                    retiring: AtomicBool::new(false),
                }),
            )
            .unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let event_sink = events.clone();
        let mut scheduler = OciPairWatchScheduler::start(
            registry,
            Arc::new(LiveAutoRestart::new(true)),
            Duration::from_millis(1),
            Arc::new(move |event| event_sink.lock().unwrap().push(event)),
        )
        .unwrap();
        for _ in 0..100 {
            if !events.lock().unwrap().is_empty() {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        scheduler.stop();
        assert!(events.lock().unwrap().iter().any(|event| {
            matches!(event, PairWatchEvent::Poll((id, Ok(CrashWatchOutcome::Running))) if id == "worker")
        }));
    }

    #[test]
    fn pair_watch_metrics_keep_supervision_outcomes_separate_from_requests() {
        let metrics = PairWatchMetrics::default();
        metrics.record(PairWatchEvent::Poll((
            "worker".into(),
            Ok(CrashWatchOutcome::ReconcileTriggered),
        )));
        metrics.record(PairWatchEvent::Poll((
            "worker".into(),
            Ok(CrashWatchOutcome::RestartSuppressed),
        )));
        metrics.record(PairWatchEvent::RegistryError("docker unavailable".into()));
        assert_eq!(
            metrics.snapshot(),
            PairWatchMetricsSnapshot {
                polls: 2,
                reconcile_triggered: 1,
                restart_suppressed: 1,
                failures: 1,
                ..Default::default()
            }
        );
    }

    #[test]
    fn trigger_surfaces_signed_artifact_reconciliation_failure() {
        let store = Store::default();
        store
            .save(&ModuleRecord {
                module_id: ModuleId::parse("host-fixture").unwrap(),
                revision: Revision(1),
                scope: None,
                artifact_digest: "sha256:fixture".into(),
                dependency_generations: vec![],
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Preparing,
            })
            .unwrap();
        let service = Arc::new(DeploymentService::new(
            store,
            Backend,
            Arc::new(RouteRegistry::default()),
            GatePipeline::new(vec![Arc::new(SignatureGate::new(BTreeMap::new()))]),
        ));
        let error = DeploymentReconcileTrigger::new(service)
            .reconcile_stored()
            .unwrap_err();
        assert!(error.contains("signed artifact"), "{error}");
    }

    #[test]
    fn startup_reconcile_skips_a_failing_module_as_protean_does() {
        let store = Store::default();
        let failing = ModuleId::parse("host-fixture").unwrap();
        store
            .save(&ModuleRecord {
                module_id: failing.clone(),
                revision: Revision(1),
                scope: None,
                artifact_digest: "sha256:fixture".into(),
                dependency_generations: vec![],
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Preparing,
            })
            .unwrap();
        let service = DeploymentService::new(
            store,
            Backend,
            Arc::new(RouteRegistry::default()),
            GatePipeline::new(vec![Arc::new(SignatureGate::new(BTreeMap::new()))]),
        );

        // Startup survives the failure; the module stays ACTIVE-desired but DEGRADED with its reason.
        assert_eq!(startup_reconcile(&service).unwrap(), 0);
        let record = service.module_record(&failing).unwrap().unwrap();
        assert_eq!(record.desired_state, DesiredState::Active);
        assert_eq!(record.observed_state, ObservedState::Degraded);
        assert!(record.sticky_reason.is_some());
    }
}
