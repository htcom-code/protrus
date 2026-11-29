//! P2 technical-risk proof only. This crate deliberately exposes no stable
//! guest SDK or component/WIT API until the lifecycle gates are proven.
pub mod async_component_host;
pub mod component_host;
pub mod debug_session;
pub mod request_db;
pub mod shared_lib;
mod trap;
pub mod stream;
pub mod unit_tests;
use protrus_artifact::SignedArtifact;
use protrus_core::{ModuleId, ModuleRecord, Revision, RuntimeBackend, RuntimeError};
use protrus_observe::{TraceInput, TraceStore};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use wasmtime::{
    Config, Engine, Instance, Module, Store, StoreLimits, StoreLimitsBuilder, TypedFunc,
};

const ABI_VERSION: i32 = 1;

/// Records a completed WASM invocation without collapsing deadline, fuel, and trap failures.
#[allow(clippy::too_many_arguments)] // Mirrors the trace record boundary without an allocation-only DTO.
pub fn record_invocation_trace(
    store: &TraceStore,
    record: &ModuleRecord,
    method: impl Into<String>,
    uri: impl Into<String>,
    epoch_millis: u64,
    latency_ms: u64,
    result: &Result<u16, RuntimeError>,
    trace_id: Option<String>,
) {
    if !store.enabled() {
        return;
    }
    let (status, error) = match result {
        Ok(status) => (*status, None),
        Err(error) => (
            match error.phase {
                "deadline" => 504,
                "http" => 400,
                "fuel" | "queue" | "drain" | "cancelled" | "timeout" => 503,
                _ => 500,
            },
            Some(error.phase.to_owned()),
        ),
    };
    store.record(TraceInput {
        epoch_millis,
        method: method.into(),
        uri: uri.into(),
        pattern: None,
        module_id: Some(record.module_id.to_string()),
        status,
        latency_ms,
        error,
        trace_id,
    });
}

#[derive(Clone, Debug)]
pub struct WasmArtifact {
    pub bytes: Vec<u8>,
    pub declared_capabilities: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug)]
pub struct RuntimeLimits {
    pub memory_bytes: usize,
    pub table_elements: usize,
    pub max_idle_instances: usize,
    /// Maximum calls admitted to one active module generation at once.
    /// Excess calls are rejected; this runtime does not maintain an unbounded wait queue.
    pub max_in_flight_instances: usize,
    /// Maximum time a lifecycle drain waits for already-admitted calls to complete.
    pub drain_deadline: Duration,
}

/// Bounded operational gauges for pool, admission, and drain leak checks.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WasmRuntimeSnapshot {
    pub active_generations: usize,
    pub prepared_generations: usize,
    pub draining_generations: usize,
    pub idle_instances: usize,
    pub in_flight_invocations: usize,
}

impl Default for RuntimeLimits {
    fn default() -> Self {
        Self {
            memory_bytes: 16 * 1024 * 1024,
            table_elements: 10_000,
            max_idle_instances: 16,
            max_in_flight_instances: 64,
            drain_deadline: Duration::from_secs(30),
        }
    }
}

struct StoreState {
    limits: StoreLimits,
}

struct PreparedGeneration {
    module: Module,
    pool: Mutex<Vec<InstanceSlot>>,
    in_flight: Mutex<usize>,
    closing: AtomicBool,
}

struct InvocationPermit<'a> {
    in_flight: &'a Mutex<usize>,
}

impl Drop for InvocationPermit<'_> {
    fn drop(&mut self) {
        let mut in_flight = self
            .in_flight
            .lock()
            .expect("in-flight lock is not poisoned");
        *in_flight -= 1;
    }
}

struct InstanceSlot {
    store: Store<StoreState>,
    instance: Instance,
}

/// A lease intentionally retains its generation after an atomic swap. A request
/// that acquired A before B is activated can therefore finish against A.
pub struct GenerationLease(Arc<PreparedGeneration>, RuntimeLimits);

pub struct WasmBackend {
    engine: Engine,
    artifacts: Mutex<BTreeMap<String, WasmArtifact>>,
    prepared: Mutex<BTreeMap<(ModuleId, Revision), Arc<PreparedGeneration>>>,
    active: RwLock<BTreeMap<ModuleId, Arc<PreparedGeneration>>>,
    verification_fuel: u64,
    limits: RuntimeLimits,
}

impl WasmBackend {
    pub fn new(verification_fuel: u64) -> Result<Self, RuntimeError> {
        Self::with_limits(verification_fuel, RuntimeLimits::default())
    }

    pub fn with_limits(
        verification_fuel: u64,
        limits: RuntimeLimits,
    ) -> Result<Self, RuntimeError> {
        let mut config = Config::new();
        config.consume_fuel(true);
        config.epoch_interruption(true);
        let engine = Engine::new(&config).map_err(|error| runtime("engine", error))?;
        Ok(Self {
            engine,
            artifacts: Mutex::new(BTreeMap::new()),
            prepared: Mutex::new(BTreeMap::new()),
            active: RwLock::new(BTreeMap::new()),
            verification_fuel,
            limits,
        })
    }

    pub fn register_artifact(&self, digest: impl Into<String>, artifact: WasmArtifact) {
        self.artifacts
            .lock()
            .expect("artifact lock is not poisoned")
            .insert(digest.into(), artifact);
    }

    /// Registers the P2 payload and capability set from an artifact that has already passed the
    /// deployment signature gate. The runtime never accepts a separately supplied capability set
    /// on this path.
    pub fn register_verified_signed_artifact(
        &self,
        signed: &SignedArtifact,
    ) -> Result<String, RuntimeError> {
        let digest = signed.bundle.digest().map_err(|error| RuntimeError {
            phase: "artifact",
            message: error.to_string(),
        })?;
        let bytes = signed
            .bundle
            .files
            .get("component.wasm")
            .cloned()
            .ok_or_else(|| RuntimeError {
                phase: "artifact",
                message: "signed artifact is missing component.wasm".into(),
            })?;
        self.register_artifact(
            digest.0.clone(),
            WasmArtifact {
                bytes,
                declared_capabilities: signed
                    .bundle
                    .manifest
                    .capabilities
                    .iter()
                    .cloned()
                    .collect(),
            },
        );
        Ok(digest.0)
    }

    pub fn acquire(&self, module_id: &ModuleId) -> Option<GenerationLease> {
        self.active
            .read()
            .expect("active lock is not poisoned")
            .get(module_id)
            .cloned()
            .map(|generation| GenerationLease(generation, self.limits))
    }

    /// Returns gauges that let an operator distinguish normal idle pooling from a stuck drain.
    pub fn runtime_snapshot(&self) -> WasmRuntimeSnapshot {
        let generations = self
            .prepared
            .lock()
            .expect("prepared lock is not poisoned")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let active_generations = self
            .active
            .read()
            .expect("active lock is not poisoned")
            .len();
        let mut snapshot = WasmRuntimeSnapshot {
            active_generations,
            prepared_generations: generations.len(),
            ..WasmRuntimeSnapshot::default()
        };
        for generation in generations {
            snapshot.idle_instances += generation
                .pool
                .lock()
                .expect("instance pool lock is not poisoned")
                .len();
            snapshot.in_flight_invocations += *generation
                .in_flight
                .lock()
                .expect("in-flight lock is not poisoned");
            snapshot.draining_generations +=
                usize::from(generation.closing.load(Ordering::Acquire));
        }
        snapshot
    }

    pub fn invoke_version(&self, module_id: &ModuleId, fuel: u64) -> Result<i32, RuntimeError> {
        self.invoke_i32_export(module_id, "version", fuel)
    }

    pub fn invoke_i32_export(
        &self,
        module_id: &ModuleId,
        export: &'static str,
        fuel: u64,
    ) -> Result<i32, RuntimeError> {
        let lease = self.acquire(module_id).ok_or_else(|| RuntimeError {
            phase: "invoke",
            message: format!("no active generation for {module_id}"),
        })?;
        lease.invoke_i32_export(&self.engine, self.limits, export, fuel)
    }
    pub fn invoke_i32_export_with_deadline(
        &self,
        module_id: &ModuleId,
        export: &'static str,
        fuel: u64,
        deadline: Duration,
    ) -> Result<i32, RuntimeError> {
        let lease = self.acquire(module_id).ok_or_else(|| RuntimeError {
            phase: "invoke",
            message: format!("no active generation for {module_id}"),
        })?;
        invoke_generation(
            &self.engine,
            &lease.0,
            self.limits,
            export,
            fuel,
            Some(deadline),
        )
    }

    #[cfg(test)]
    fn active_pool_len(&self, module_id: &ModuleId) -> usize {
        self.acquire(module_id)
            .map(|lease| {
                lease
                    .0
                    .pool
                    .lock()
                    .expect("instance pool lock is not poisoned")
                    .len()
            })
            .unwrap_or(0)
    }

    fn generation_for(
        &self,
        record: &ModuleRecord,
    ) -> Result<Arc<PreparedGeneration>, RuntimeError> {
        self.prepared
            .lock()
            .expect("prepared lock is not poisoned")
            .get(&(record.module_id.clone(), record.revision.clone()))
            .cloned()
            .ok_or_else(|| RuntimeError {
                phase: "activate",
                message: format!(
                    "{} revision {} was not prepared",
                    record.module_id, record.revision.0
                ),
            })
    }
}

impl GenerationLease {
    pub fn invoke_version(&self, engine: &Engine, fuel: u64) -> Result<i32, RuntimeError> {
        self.invoke_i32_export(engine, self.1, "version", fuel)
    }

    fn invoke_i32_export(
        &self,
        engine: &Engine,
        limits: RuntimeLimits,
        export: &'static str,
        fuel: u64,
    ) -> Result<i32, RuntimeError> {
        invoke_generation(engine, &self.0, limits, export, fuel, None)
    }
}

impl RuntimeBackend for WasmBackend {
    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let artifact = self
            .artifacts
            .lock()
            .expect("artifact lock is not poisoned")
            .get(&record.artifact_digest)
            .cloned()
            .ok_or_else(|| RuntimeError {
                phase: "prepare",
                message: format!("unknown artifact digest {}", record.artifact_digest),
            })?;
        let module =
            Module::new(&self.engine, artifact.bytes).map_err(|error| runtime("compile", error))?;
        for import in module.imports() {
            if import.module().starts_with("wasi") {
                return Err(RuntimeError {
                    phase: "prepare",
                    message: format!("WASI import is forbidden: {}", import.module()),
                });
            }
            if import.module() == "protrus:capability"
                && !artifact.declared_capabilities.contains(import.name())
            {
                return Err(RuntimeError {
                    phase: "prepare",
                    message: format!("undeclared capability import: {}", import.name()),
                });
            }
        }
        if module.get_export("abi_version").is_none() || module.get_export("version").is_none() {
            return Err(RuntimeError {
                phase: "prepare",
                message: "guest must export abi_version and version".into(),
            });
        }
        self.prepared
            .lock()
            .expect("prepared lock is not poisoned")
            .insert(
                (record.module_id.clone(), record.revision.clone()),
                Arc::new(PreparedGeneration {
                    module,
                    pool: Mutex::new(vec![]),
                    in_flight: Mutex::new(0),
                    closing: AtomicBool::new(false),
                }),
            );
        Ok(())
    }

    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let generation = self.generation_for(record)?;
        let abi = invoke_generation(
            &self.engine,
            &generation,
            self.limits,
            "abi_version",
            self.verification_fuel,
            None,
        )?;
        if abi != ABI_VERSION {
            return Err(RuntimeError {
                phase: "verify",
                message: format!("ABI mismatch: host {ABI_VERSION}, guest {abi}"),
            });
        }
        invoke_generation(
            &self.engine,
            &generation,
            self.limits,
            "version",
            self.verification_fuel,
            None,
        )
        .map(|_| ())
    }

    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let generation = self.generation_for(record)?;
        self.active
            .write()
            .expect("active lock is not poisoned")
            .insert(record.module_id.clone(), generation);
        Ok(())
    }

    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        let key = (record.module_id.clone(), record.revision.clone());
        let drained = self
            .prepared
            .lock()
            .expect("prepared lock is not poisoned")
            .get(&key)
            .cloned();
        let mut active = self.active.write().expect("active lock is not poisoned");
        if let Some(drained) = &drained
            && active
                .get(&record.module_id)
                .is_some_and(|generation| Arc::ptr_eq(generation, drained))
        {
            active.remove(&record.module_id);
        }
        drop(active);
        let Some(drained) = drained else {
            return Ok(());
        };
        // Removing the active entry stops new acquisitions. This flag also closes leases acquired
        // immediately before that removal, so the drain has a finite set of admitted calls.
        drained.closing.store(true, Ordering::Release);
        let deadline = Instant::now() + self.limits.drain_deadline;
        loop {
            let in_flight = *drained
                .in_flight
                .lock()
                .expect("in-flight lock is not poisoned");
            if in_flight == 0 {
                self.prepared
                    .lock()
                    .expect("prepared lock is not poisoned")
                    .remove(&key);
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(RuntimeError {
                    phase: "drain",
                    message: format!(
                        "drain deadline exceeded with {in_flight} invocation(s) still running"
                    ),
                });
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn runtime_id(&self, _record: &ModuleRecord) -> Option<String> {
        Some("main".into())
    }
}

/// Cloneable runtime handle for integration boundaries that need to deploy and
/// observe the same WASM backend.
#[derive(Clone)]
pub struct SharedWasmBackend(Arc<WasmBackend>);

impl SharedWasmBackend {
    pub fn new(backend: WasmBackend) -> Self {
        Self(Arc::new(backend))
    }
}

impl std::ops::Deref for SharedWasmBackend {
    type Target = WasmBackend;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

// The deployment service owns its runtime by value. This local wrapper keeps
// a shareable handle usable as a backend without an adapter per caller.
impl RuntimeBackend for SharedWasmBackend {
    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.0.prepare(record)
    }

    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.0.verify(record)
    }

    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.0.activate(record)
    }

    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        self.0.drain_and_stop(record)
    }

    fn runtime_id(&self, record: &ModuleRecord) -> Option<String> {
        self.0.runtime_id(record)
    }
}

fn invoke_generation(
    engine: &Engine,
    generation: &PreparedGeneration,
    limits: RuntimeLimits,
    export: &'static str,
    fuel: u64,
    deadline: Option<Duration>,
) -> Result<i32, RuntimeError> {
    // Admission is bounded before an instance is removed or created. This prevents a burst of
    // callers from turning instance creation into an implicit, unbounded queue.
    let _permit = acquire_invocation(generation, limits)?;
    let mut slot = match generation
        .pool
        .lock()
        .expect("instance pool lock is not poisoned")
        .pop()
    {
        Some(slot) => slot,
        None => {
            let state = StoreState {
                limits: StoreLimitsBuilder::new()
                    .memory_size(limits.memory_bytes)
                    .table_elements(limits.table_elements)
                    .build(),
            };
            let mut store = Store::new(engine, state);
            store.limiter(|state| &mut state.limits);
            store.set_epoch_deadline(u64::MAX);
            store
                .set_fuel(fuel)
                .map_err(|error| runtime("fuel", error))?;
            let instance = Instance::new(&mut store, &generation.module, &[])
                .map_err(|error| runtime("instantiate", error))?;
            // Core-WASM reactors (including TinyGo's `-buildmode=c-shared`) initialize through
            // this optional export. Plain modules do not expose it and retain the existing ABI.
            if let Ok(initialize) = instance.get_typed_func::<(), ()>(&mut store, "_initialize") {
                initialize
                    .call(&mut store, ())
                    .map_err(|error| runtime("initialize", error))?;
            }
            InstanceSlot { store, instance }
        }
    };
    slot.store
        .set_fuel(fuel)
        .map_err(|error| runtime("fuel", error))?;
    let completed = Arc::new(AtomicBool::new(false));
    let deadline_fired = Arc::new(AtomicBool::new(false));
    if let Some(deadline) = deadline {
        slot.store.set_epoch_deadline(1);
        let engine = engine.clone();
        let completed = completed.clone();
        let deadline_fired = deadline_fired.clone();
        std::thread::spawn(move || {
            std::thread::sleep(deadline);
            if !completed.load(Ordering::Acquire) {
                deadline_fired.store(true, Ordering::Release);
                engine.increment_epoch();
            }
        });
    }
    let function: TypedFunc<(), i32> = slot
        .instance
        .get_typed_func(&mut slot.store, export)
        .map_err(|error| runtime("verify", error))?;
    let result = function
        .call(&mut slot.store, ())
        .map_err(|error| runtime("invoke", error));
    completed.store(true, Ordering::Release);
    let result = if deadline_fired.load(Ordering::Acquire) && result.is_err() {
        Err(RuntimeError {
            phase: "deadline",
            message: "wall-clock deadline exceeded".into(),
        })
    } else {
        result
    };
    if result.is_ok() {
        let mut pool = generation
            .pool
            .lock()
            .expect("instance pool lock is not poisoned");
        if pool.len() < limits.max_idle_instances {
            pool.push(slot);
        }
    }
    result
}

fn acquire_invocation(
    generation: &PreparedGeneration,
    limits: RuntimeLimits,
) -> Result<InvocationPermit<'_>, RuntimeError> {
    if generation.closing.load(Ordering::Acquire) {
        return Err(RuntimeError {
            phase: "drain",
            message: "module generation is draining".into(),
        });
    }
    let mut in_flight = generation
        .in_flight
        .lock()
        .expect("in-flight lock is not poisoned");
    // Recheck under the admission lock so a drain cannot race a just-acquired lease into a new
    // invocation after it has made the generation closing.
    if generation.closing.load(Ordering::Acquire) {
        return Err(RuntimeError {
            phase: "drain",
            message: "module generation is draining".into(),
        });
    }
    if *in_flight >= limits.max_in_flight_instances {
        return Err(RuntimeError {
            phase: "queue",
            message: "in-flight invocation limit reached".into(),
        });
    }
    *in_flight += 1;
    Ok(InvocationPermit {
        in_flight: &generation.in_flight,
    })
}
fn runtime(phase: &'static str, error: impl std::fmt::Display) -> RuntimeError {
    RuntimeError {
        phase,
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use protrus_artifact::{ArtifactBundle, ManifestV1, SignedArtifact};
    use protrus_core::{DesiredState, ObservedState};
    fn module(abi: i32, version: i32, body: &str) -> Vec<u8> {
        wat::parse_str(format!("(module (func (export \"abi_version\") (result i32) i32.const {abi}) (func (export \"version\") (result i32) {body} i32.const {version}))")).unwrap()
    }
    pub(crate) fn record(revision: u64, digest: &str) -> ModuleRecord {
        ModuleRecord {
            module_id: ModuleId::parse("hello").unwrap(),
            revision: Revision(revision),
            scope: None,
            artifact_digest: digest.into(),
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Preparing,
        }
    }
    fn backend() -> WasmBackend {
        WasmBackend::new(20_000).unwrap()
    }
    #[test]
    fn verified_artifact_registration_binds_manifest_capabilities() {
        let backend = backend();
        let signed = SignedArtifact {
            bundle: ArtifactBundle {
                manifest: ManifestV1 {
                    verification: None,
                    tests: Vec::new(),
                    module_kind: None,
                    exports: Vec::new(),
                    uses: Vec::new(),
                    isolation_mode: None,
                    bridged_services: Vec::new(),
                    api_version: "protrus.io/v1alpha1".into(),
                    kind: "Module".into(),
                    id: ModuleId::parse("hello").unwrap(),
                    version: "1.0.0".into(),
                component_abi_version: 1,
                    scope: None,
                    routes: vec![],
                    capabilities: vec!["config.read".into()],
                    dependencies: Vec::new(),
                },
                files: BTreeMap::from([(
                    "component.wasm".into(),
                    wat::parse_str("(module (import \"protrus:capability\" \"config.read\" (func)) (func (export \"abi_version\") (result i32) i32.const 1) (func (export \"version\") (result i32) i32.const 1))").unwrap(),
                )]),
            },
            signer_key_id: "verified-by-gate".into(),
            signature: vec![],
        };
        let digest = backend.register_verified_signed_artifact(&signed).unwrap();
        backend.prepare(&record(1, &digest)).unwrap();
    }
    #[test]
    fn atomic_swap_keeps_a_leased_old_generation_alive() {
        let backend = backend();
        backend.register_artifact(
            "a",
            WasmArtifact {
                bytes: module(1, 1, ""),
                declared_capabilities: BTreeSet::new(),
            },
        );
        backend.register_artifact(
            "b",
            WasmArtifact {
                bytes: module(1, 2, ""),
                declared_capabilities: BTreeSet::new(),
            },
        );
        let a = record(1, "a");
        let b = record(2, "b");
        backend.prepare(&a).unwrap();
        backend.verify(&a).unwrap();
        backend.activate(&a).unwrap();
        let old = backend.acquire(&a.module_id).unwrap();
        backend.prepare(&b).unwrap();
        backend.verify(&b).unwrap();
        backend.activate(&b).unwrap();
        assert_eq!(backend.invoke_version(&a.module_id, 20_000).unwrap(), 2);
        assert_eq!(old.invoke_version(&backend.engine, 20_000).unwrap(), 1);
    }
    #[test]
    fn failed_candidate_and_bad_abi_do_not_replace_active_generation() {
        let backend = backend();
        backend.register_artifact(
            "good",
            WasmArtifact {
                bytes: module(1, 1, ""),
                declared_capabilities: BTreeSet::new(),
            },
        );
        backend.register_artifact(
            "bad",
            WasmArtifact {
                bytes: module(2, 2, ""),
                declared_capabilities: BTreeSet::new(),
            },
        );
        let good = record(1, "good");
        let bad = record(2, "bad");
        backend.prepare(&good).unwrap();
        backend.verify(&good).unwrap();
        backend.activate(&good).unwrap();
        backend.prepare(&bad).unwrap();
        assert!(backend.verify(&bad).is_err());
        assert_eq!(backend.invoke_version(&good.module_id, 20_000).unwrap(), 1);
    }
    #[test]
    fn fuel_exhaustion_does_not_poison_following_invocation() {
        let backend = backend();
        backend.register_artifact(
            "good",
            WasmArtifact {
                bytes: module(1, 7, ""),
                declared_capabilities: BTreeSet::new(),
            },
        );
        let good = record(1, "good");
        backend.prepare(&good).unwrap();
        backend.verify(&good).unwrap();
        backend.activate(&good).unwrap();
        assert_eq!(backend.invoke_version(&good.module_id, 20_000).unwrap(), 7);
        assert_eq!(backend.active_pool_len(&good.module_id), 1);
        assert!(backend.invoke_version(&good.module_id, 0).is_err());
        assert_eq!(backend.active_pool_len(&good.module_id), 0);
        assert_eq!(backend.invoke_version(&good.module_id, 20_000).unwrap(), 7);
        assert_eq!(backend.active_pool_len(&good.module_id), 1);
    }
    #[test]
    fn idle_pool_respects_the_configured_bound() {
        let backend = WasmBackend::with_limits(
            20_000,
            RuntimeLimits {
                max_idle_instances: 0,
                ..RuntimeLimits::default()
            },
        )
        .unwrap();
        backend.register_artifact(
            "bounded",
            WasmArtifact {
                bytes: module(1, 7, ""),
                declared_capabilities: BTreeSet::new(),
            },
        );
        let record = record(1, "bounded");
        backend.prepare(&record).unwrap();
        backend.verify(&record).unwrap();
        backend.activate(&record).unwrap();
        backend.invoke_version(&record.module_id, 20_000).unwrap();
        assert_eq!(backend.active_pool_len(&record.module_id), 0);
    }
    #[test]
    fn invocation_admission_rejects_calls_over_the_generation_bound() {
        let backend = WasmBackend::with_limits(
            20_000,
            RuntimeLimits {
                max_in_flight_instances: 0,
                ..RuntimeLimits::default()
            },
        )
        .unwrap();
        backend.register_artifact(
            "queue-bound",
            WasmArtifact {
                bytes: module(1, 7, ""),
                declared_capabilities: BTreeSet::new(),
            },
        );
        let record = record(1, "queue-bound");
        backend.prepare(&record).unwrap();
        backend.activate(&record).unwrap();
        let error = backend
            .invoke_version(&record.module_id, 20_000)
            .unwrap_err();
        assert_eq!(error.phase, "queue");
        assert_eq!(error.message, "in-flight invocation limit reached");
    }
    #[test]
    fn concurrent_invocation_is_rejected_while_a_generation_slot_is_busy() {
        let backend = Arc::new(
            WasmBackend::with_limits(
                20_000,
                RuntimeLimits {
                    max_in_flight_instances: 1,
                    ..RuntimeLimits::default()
                },
            )
            .unwrap(),
        );
        backend.register_artifact(
            "busy",
            WasmArtifact {
                bytes: module(1, 0, "(loop br 0)"),
                declared_capabilities: BTreeSet::new(),
            },
        );
        let record = record(1, "busy");
        backend.prepare(&record).unwrap();
        backend.activate(&record).unwrap();
        let running_backend = backend.clone();
        let running_id = record.module_id.clone();
        let running = std::thread::spawn(move || {
            running_backend.invoke_i32_export_with_deadline(
                &running_id,
                "version",
                u64::MAX,
                Duration::from_millis(50),
            )
        });
        let wait_deadline = Instant::now() + Duration::from_secs(1);
        while backend.runtime_snapshot().in_flight_invocations == 0
            && Instant::now() < wait_deadline
        {
            std::thread::yield_now();
        }
        assert_eq!(backend.runtime_snapshot().in_flight_invocations, 1);
        let error = backend
            .invoke_version(&record.module_id, 20_000)
            .unwrap_err();
        assert_eq!(error.phase, "queue");
        assert_eq!(running.join().unwrap().unwrap_err().phase, "deadline");
        assert_eq!(backend.runtime_snapshot().in_flight_invocations, 0);
    }
    #[test]
    fn drain_rejects_new_work_and_reports_its_deadline_until_retry() {
        let backend = WasmBackend::with_limits(
            20_000,
            RuntimeLimits {
                drain_deadline: Duration::from_millis(2),
                ..RuntimeLimits::default()
            },
        )
        .unwrap();
        backend.register_artifact(
            "draining",
            WasmArtifact {
                bytes: module(1, 7, ""),
                declared_capabilities: BTreeSet::new(),
            },
        );
        let record = record(1, "draining");
        backend.prepare(&record).unwrap();
        backend.activate(&record).unwrap();
        let lease = backend.acquire(&record.module_id).unwrap();
        let generation = backend.generation_for(&record).unwrap();
        *generation.in_flight.lock().unwrap() = 1;
        let error = backend.drain_and_stop(&record).unwrap_err();
        assert_eq!(error.phase, "drain");
        assert!(error.message.contains("deadline exceeded"));
        assert_eq!(
            backend.runtime_snapshot(),
            WasmRuntimeSnapshot {
                active_generations: 0,
                prepared_generations: 1,
                draining_generations: 1,
                idle_instances: 0,
                in_flight_invocations: 1,
            }
        );
        let error = lease.invoke_version(&backend.engine, 20_000).unwrap_err();
        assert_eq!(error.phase, "drain");
        *generation.in_flight.lock().unwrap() = 0;
        backend.drain_and_stop(&record).unwrap();
        assert!(backend.generation_for(&record).is_err());
        assert_eq!(backend.runtime_snapshot(), WasmRuntimeSnapshot::default());
    }
    #[test]
    fn wall_clock_deadline_is_reported_and_discards_the_instance() {
        let backend = backend();
        let bytes = module(1, 0, "(loop br 0)");
        backend.register_artifact(
            "slow",
            WasmArtifact {
                bytes,
                declared_capabilities: BTreeSet::new(),
            },
        );
        let record = record(1, "slow");
        backend.prepare(&record).unwrap();
        // The lifecycle gate normally prevents this candidate from activation; activate directly to
        // exercise the runtime timeout boundary itself.
        backend.activate(&record).unwrap();
        let error = backend
            .invoke_i32_export_with_deadline(
                &record.module_id,
                "version",
                u64::MAX,
                Duration::from_millis(1),
            )
            .unwrap_err();
        assert_eq!(error.phase, "deadline");
        assert_eq!(backend.active_pool_len(&record.module_id), 0);
    }
    #[test]
    fn invocation_trace_keeps_deadline_reason_distinct() {
        let store = TraceStore::new(4);
        let result = Err(RuntimeError {
            phase: "deadline",
            message: "wall-clock deadline exceeded".into(),
        });
        record_invocation_trace(
            &store,
            &record(1, "trace"),
            "GET",
            "/slow",
            10,
            4,
            &result,
            None,
        );
        let trace = store.after(0).pop().unwrap();
        assert_eq!(trace.status, 504);
        assert_eq!(trace.error.as_deref(), Some("deadline"));

        store.set_enabled(false);
        let off = record(1, "trace");
        record_invocation_trace(&store, &off, "GET", "/off", 11, 1, &Ok(200), None);
        assert_eq!(store.after(0).len(), 1, "trace.enabled off skips the record");
    }

    #[test]
    fn invocation_trace_preserves_async_db_outcome_classes() {
        let store = TraceStore::new(8);
        let record = record(1, "async-db-trace");
        let outcomes = [
            (Ok(200), 200, None),
            (
                Err(RuntimeError {
                    phase: "invoke",
                    message: "driver operation failed".into(),
                }),
                500,
                Some("invoke"),
            ),
            (
                Err(RuntimeError {
                    phase: "cancelled",
                    message: "request cancelled".into(),
                }),
                503,
                Some("cancelled"),
            ),
            (
                Err(RuntimeError {
                    phase: "deadline",
                    message: "deadline exceeded".into(),
                }),
                504,
                Some("deadline"),
            ),
        ];

        for (result, expected_status, expected_error) in outcomes {
            record_invocation_trace(&store, &record, "GET", "/db", 10, 2, &result, None);
            let trace = store.after(0).last().unwrap().clone();
            assert_eq!(trace.status, expected_status);
            assert_eq!(trace.error.as_deref(), expected_error);
        }
    }
    #[test]
    fn undeclared_capability_import_is_rejected_before_activation() {
        let backend = backend();
        let bytes = wat::parse_str("(module (import \"protrus:capability\" \"secret.read\" (func)) (func (export \"abi_version\") (result i32) i32.const 1) (func (export \"version\") (result i32) i32.const 1))").unwrap();
        backend.register_artifact(
            "capability",
            WasmArtifact {
                bytes,
                declared_capabilities: BTreeSet::new(),
            },
        );
        assert!(backend.prepare(&record(1, "capability")).is_err());
    }
    #[test]
    fn wasi_import_is_rejected_before_instantiation() {
        let backend = backend();
        let bytes = wat::parse_str("(module (import \"wasi_snapshot_preview1\" \"fd_write\" (func)) (func (export \"abi_version\") (result i32) i32.const 1) (func (export \"version\") (result i32) i32.const 1))").unwrap();
        backend.register_artifact(
            "wasi",
            WasmArtifact {
                bytes,
                declared_capabilities: BTreeSet::new(),
            },
        );
        let error = backend.prepare(&record(1, "wasi")).unwrap_err();
        assert_eq!(error.phase, "prepare");
        assert!(error.message.contains("WASI import is forbidden"));
    }
    #[test]
    fn store_memory_limit_rejects_growth_beyond_the_policy() {
        let backend = WasmBackend::with_limits(
            20_000,
            RuntimeLimits {
                memory_bytes: 65_536,
                table_elements: 10,
                max_idle_instances: 1,
                max_in_flight_instances: 1,
                drain_deadline: Duration::from_secs(1),
            },
        )
        .unwrap();
        let bytes = wat::parse_str("(module (memory 1) (func (export \"abi_version\") (result i32) i32.const 1) (func (export \"version\") (result i32) i32.const 1) (func (export \"grow\") (result i32) i32.const 1 memory.grow))").unwrap();
        backend.register_artifact(
            "memory",
            WasmArtifact {
                bytes,
                declared_capabilities: BTreeSet::new(),
            },
        );
        let record = record(1, "memory");
        backend.prepare(&record).unwrap();
        backend.verify(&record).unwrap();
        backend.activate(&record).unwrap();
        assert_eq!(
            backend
                .invoke_i32_export(&record.module_id, "grow", 20_000)
                .unwrap(),
            -1
        );
    }
}
