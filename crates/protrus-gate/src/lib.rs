use protrus_artifact::{
    ArtifactDigest, ArtifactRepository, MemoryArtifactRepository, SignedArtifact,
};
use protrus_core::{
    AuditEvent, AuditSink, DependencyRegistry, DesiredState, GenerationLease, MemoryAuditSink,
    ModuleId, ModuleRecord, ModuleStore, ObservedBinding, ObservedState, PendingCleanup, Revision,
    RouteSpec, RuntimeBackend,
};
use protrus_router::{RouteKey, RouteRegistry, RouterError};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("gate {gate} rejected deployment: {reason}")]
pub struct GateRejection {
    pub gate: &'static str,
    pub reason: String,
}

pub trait Gate: Send + Sync {
    fn name(&self) -> &'static str;
    fn check(&self, request: &DeployRequest) -> Result<(), GateRejection>;
}

/// Optional data-plane companion for a deployment. It is activated after the runtime candidate
/// and before routes become visible; it is removed only after the generation has drained.
/// Implementations must key their targets by module ID and revision.
/// What a candidate revision answered one verification request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProbeResponse {
    pub status: u16,
    pub body: String,
}

/// Sends a verification request straight to a candidate revision that is activated but not yet
/// routed (design 04 §3.1), through the same dispatch the data plane uses.
pub trait CandidateProbe: Send + Sync {
    fn send(&self, record: &ModuleRecord, method: &str, path: &str) -> Result<ProbeResponse, String>;
}

const VERIFICATION_GATE: &str = "verification";
/// Protean's executor `awaitTermination(60, SECONDS)` for the multi-request load.
const VERIFICATION_LOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Protean `VerificationGate.verify`: the integration probes, then the multi-request load with its
/// latency and memory limits. Messages are Protean's.
pub fn run_verification_plan(
    probe: Option<&dyn CandidateProbe>,
    record: &ModuleRecord,
    plan: &protrus_artifact::VerificationPlan,
) -> Result<(), GateRejection> {
    let fail = |reason: String| GateRejection {
        gate: VERIFICATION_GATE,
        reason,
    };
    let Some(probe) = probe else {
        return Err(fail(
            "server port not resolved (verification needs a live server environment)".into(),
        ));
    };
    for check in plan.integration.iter().flatten() {
        let method = check.method.as_deref().unwrap_or("GET");
        let response = probe
            .send(record, method, &check.path)
            .map_err(|error| fail(format!("request failed: {} - {error}", check.path)))?;
        if response.status != check.expected_status {
            return Err(fail(format!(
                "integration failed: {method} {} expected {} actual {}",
                check.path, check.expected_status, response.status
            )));
        }
        if let Some(expected) = &check.body_contains
            && !response.body.contains(expected.as_str())
        {
            return Err(fail(format!(
                "integration failed: {} body does not contain '{expected}'",
                check.path
            )));
        }
    }
    let (Some(threads), Some(path)) = (plan.concurrency, plan.load_path.as_deref()) else {
        return Ok(());
    };
    let per_thread = plan.requests_per_thread.unwrap_or(10);
    let heap_before = resident_bytes();
    let deadline = std::time::Instant::now() + VERIFICATION_LOAD_TIMEOUT;
    let errors = std::sync::atomic::AtomicU64::new(0);
    let latency_ms = std::sync::atomic::AtomicU64::new(0);
    let count = std::sync::atomic::AtomicU64::new(0);
    let timed_out = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    if std::time::Instant::now() >= deadline {
                        timed_out.store(true, Ordering::SeqCst);
                        return;
                    }
                    let start = std::time::Instant::now();
                    match probe.send(record, "GET", path) {
                        Ok(response) if response.status / 100 == 2 => {}
                        _ => {
                            errors.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    latency_ms.fetch_add(start.elapsed().as_millis() as u64, Ordering::SeqCst);
                    count.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
    });
    if timed_out.load(Ordering::SeqCst) {
        return Err(fail("multi-request load: timed out".into()));
    }
    let (errors, count) = (errors.into_inner(), count.into_inner());
    if errors > 0 {
        return Err(fail(format!(
            "multi-request load failed: non-2xx responses {errors}/{count}"
        )));
    }
    if let Some(limit) = plan.max_avg_latency_ms {
        let average = latency_ms.into_inner().checked_div(count).unwrap_or(0);
        if average > limit {
            return Err(fail(format!("latency failed: avg {average}ms > {limit}ms")));
        }
    }
    if let Some(limit) = plan.max_heap_growth_bytes {
        let growth = match (heap_before, resident_bytes()) {
            (Some(before), Some(after)) => after - before,
            _ => 0,
        };
        if growth > limit as i64 {
            return Err(fail(format!(
                "memory failed: heap growth {growth}B > {limit}B"
            )));
        }
    }
    Ok(())
}

/// The host process's resident memory, standing in for Protean's JVM heap (design 04 §3.1):
/// the current RSS on Linux, the peak RSS elsewhere.
fn resident_bytes() -> Option<i64> {
    #[cfg(target_os = "linux")]
    {
        let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
        let pages: i64 = statm.split_whitespace().nth(1)?.parse().ok()?;
        // SAFETY: sysconf has no preconditions.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        Some(pages * page_size as i64)
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        // SAFETY: getrusage writes a full rusage into the pointer it is given.
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
            return None;
        }
        // SAFETY: getrusage succeeded and initialised it.
        // `c_long` is i64 on the 64-bit targets this host supports.
        #[allow(clippy::useless_conversion)]
        let max_rss: i64 = unsafe { usage.assume_init() }.ru_maxrss.into();
        // macOS reports bytes; the other BSDs report kilobytes.
        Some(if cfg!(target_os = "macos") { max_rss } else { max_rss * 1024 })
    }
    #[cfg(not(unix))]
    {
        None
    }
}

pub trait DataPlaneActivation: Send + Sync {
    fn activate(&self, record: &ModuleRecord, artifact: &SignedArtifact) -> Result<(), String>;
    fn deactivate(&self, record: &ModuleRecord);
}

#[derive(Default)]
pub struct GatePipeline {
    gates: Vec<Arc<dyn Gate>>,
}

impl GatePipeline {
    pub fn new(gates: Vec<Arc<dyn Gate>>) -> Self {
        Self { gates }
    }
    pub fn check(&self, request: &DeployRequest) -> Result<(), GateRejection> {
        for gate in &self.gates {
            gate.check(request)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeployRequest {
    pub idempotency_key: String,
    pub expected_revision: Option<protrus_core::Revision>,
    pub record: ModuleRecord,
    pub routes: Vec<RouteKey>,
    pub signed_artifact: Option<SignedArtifact>,
}

/// Protean's live `protean.gate.*` switches, read at every deploy (`PromotionPipeline.runGates`).
/// Signatures and review start on: Protean's default for the review gate, and Protrus's for
/// signatures (design 30 D1). The test gate starts off, Protrus's default (design 30 D9), and
/// `mcp.capture-test-output` starts off as in Protean.
#[derive(Debug)]
pub struct GateSwitches {
    signature_required: AtomicBool,
    review_enabled: AtomicBool,
    tests_enabled: AtomicBool,
    capture_test_output: AtomicBool,
}

impl Default for GateSwitches {
    fn default() -> Self {
        Self {
            signature_required: AtomicBool::new(true),
            review_enabled: AtomicBool::new(true),
            tests_enabled: AtomicBool::new(false),
            capture_test_output: AtomicBool::new(false),
        }
    }
}

impl GateSwitches {
    pub fn signature_required(&self) -> bool {
        self.signature_required.load(Ordering::SeqCst)
    }
    pub fn set_signature_required(&self, required: bool) {
        self.signature_required.store(required, Ordering::SeqCst);
    }
    pub fn review_enabled(&self) -> bool {
        self.review_enabled.load(Ordering::SeqCst)
    }
    pub fn set_review_enabled(&self, enabled: bool) {
        self.review_enabled.store(enabled, Ordering::SeqCst);
    }
    pub fn tests_enabled(&self) -> bool {
        self.tests_enabled.load(Ordering::SeqCst)
    }
    pub fn set_tests_enabled(&self, enabled: bool) {
        self.tests_enabled.store(enabled, Ordering::SeqCst);
    }
    pub fn capture_test_output(&self) -> bool {
        self.capture_test_output.load(Ordering::SeqCst)
    }
    pub fn set_capture_test_output(&self, capture: bool) {
        self.capture_test_output.store(capture, Ordering::SeqCst);
    }
}

/// What a module's bundled unit tests did (Protean `ModuleTestRunner.Result`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnitTestReport {
    pub succeeded: u64,
    pub failed: u64,
    pub failures: Vec<String>,
    pub output: String,
}

impl UnitTestReport {
    /// Protean `Result.green`: nothing failed and something passed.
    pub fn green(&self) -> bool {
        self.failed == 0 && self.succeeded > 0
    }
}

/// Runs the tests a signed artifact bundles. `Err` means they could not run at all.
pub trait UnitTestRunner: Send + Sync {
    fn run(
        &self,
        request: &DeployRequest,
        artifact: &SignedArtifact,
        capture_output: bool,
    ) -> Result<UnitTestReport, String>;
}

const TESTS_GATE: &str = "tests";

/// Protean promotion gate 1 (`PromotionPipeline.enforceTestGate`), following
/// `gate.tests-enabled` and `mcp.capture-test-output` live. Messages are Protean's.
pub struct UnitTestGate {
    runner: Arc<dyn UnitTestRunner>,
    switches: Arc<GateSwitches>,
}

impl UnitTestGate {
    pub fn new(runner: Arc<dyn UnitTestRunner>, switches: Arc<GateSwitches>) -> Self {
        Self { runner, switches }
    }
}

impl Gate for UnitTestGate {
    fn name(&self) -> &'static str {
        TESTS_GATE
    }
    fn check(&self, request: &DeployRequest) -> Result<(), GateRejection> {
        let reject = |reason: String| GateRejection {
            gate: TESTS_GATE,
            reason,
        };
        if !self.switches.tests_enabled() {
            // Protean logs the skip so a disabled gate is never a silent bypass.
            // Module ids are lowercase letters, digits and hyphens, so they need no escaping.
            eprintln!(
                "{{\"event\":\"protrus_gate_skipped\",\"gate\":\"{TESTS_GATE}\",\"key\":\"gate.tests-enabled\",\"module_id\":\"{}\"}}",
                request.record.module_id
            );
            return Ok(());
        }
        let required = || reject("unit tests are required (tests must be bundled)".into());
        let signed = request.signed_artifact.as_ref().ok_or_else(required)?;
        if signed.bundle.manifest.tests.is_empty() {
            return Err(required());
        }
        let capture = self.switches.capture_test_output();
        let report = self.runner.run(request, signed, capture).map_err(reject)?;
        if report.green() {
            return Ok(());
        }
        let mut detail = format!(
            "unit tests failed {}/{} [{}]",
            report.failed,
            report.succeeded + report.failed,
            report.failures.join(", ")
        );
        if capture && !report.output.trim().is_empty() {
            detail.push_str("\n--- test output ---\n");
            detail.push_str(&report.output);
        }
        Err(reject(detail))
    }
}

/// The signers a host trusts: its bootstrap signers, fixed for the process, together with
/// Protean's live `gate.signature.keys` (design 30 D8). A key id in both resolves to the
/// bootstrap key, so a config change cannot replace a signer the host was started with.
#[derive(Debug, Default)]
pub struct TrustStore {
    bootstrap: BTreeMap<String, ed25519_dalek::VerifyingKey>,
    configured: std::sync::RwLock<BTreeMap<String, ed25519_dalek::VerifyingKey>>,
}

impl TrustStore {
    pub fn new(bootstrap: BTreeMap<String, ed25519_dalek::VerifyingKey>) -> Self {
        Self {
            bootstrap,
            configured: Default::default(),
        }
    }
    /// The key a signer id names, read at each use.
    pub fn key(&self, key_id: &str) -> Option<ed25519_dalek::VerifyingKey> {
        self.bootstrap.get(key_id).copied().or_else(|| {
            self.configured
                .read()
                .expect("trust store lock is not poisoned")
                .get(key_id)
                .copied()
        })
    }
    /// Replaces the `gate.signature.keys` signers.
    pub fn set_configured(&self, keys: BTreeMap<String, ed25519_dalek::VerifyingKey>) {
        *self
            .configured
            .write()
            .expect("trust store lock is not poisoned") = keys;
    }
}

pub struct SignatureGate {
    trust: Arc<TrustStore>,
    switches: Arc<GateSwitches>,
}

impl SignatureGate {
    pub fn new(trusted_keys: BTreeMap<String, ed25519_dalek::VerifyingKey>) -> Self {
        Self::with_switches(trusted_keys, Arc::default())
    }

    /// A gate that follows `gate.signature.required` live.
    pub fn with_switches(
        trusted_keys: BTreeMap<String, ed25519_dalek::VerifyingKey>,
        switches: Arc<GateSwitches>,
    ) -> Self {
        Self::with_trust(Arc::new(TrustStore::new(trusted_keys)), switches)
    }

    /// A gate that follows `gate.signature.required` and the trusted signers live.
    pub fn with_trust(trust: Arc<TrustStore>, switches: Arc<GateSwitches>) -> Self {
        Self { trust, switches }
    }
}

impl Gate for SignatureGate {
    fn name(&self) -> &'static str {
        "signature"
    }
    fn check(&self, request: &DeployRequest) -> Result<(), GateRejection> {
        let reject = |reason: String| GateRejection {
            gate: "signature",
            reason,
        };
        let required = self.switches.signature_required();
        let Some(signed) = request.signed_artifact.as_ref() else {
            return if required {
                Err(reject("signed artifact is required".into()))
            } else {
                Ok(())
            };
        };
        if signed.is_unsigned() {
            if required {
                return Err(reject(format!(
                    "signature missing (signerKeyId/signature required) — module {}",
                    request.record.module_id
                )));
            }
        } else {
            // A signature that is present is never downgraded to unsigned (design 03 §4).
            let key = self
                .trust
                .key(&signed.signer_key_id)
                .ok_or_else(|| reject(format!("untrusted signer {}", signed.signer_key_id)))?;
            signed.verify(&key).map_err(|error| reject(error.to_string()))?;
        }
        let digest = signed
            .bundle
            .digest()
            .map_err(|error| reject(error.to_string()))?;
        if signed.bundle.manifest.id != request.record.module_id
            || digest.0 != request.record.artifact_digest
            || signed.bundle.manifest.scope != request.record.scope
        {
            return Err(reject(
                "signed artifact does not match deployment record (id, digest, or scope)".into(),
            ));
        }
        Ok(())
    }
}

pub struct CapabilityPolicyGate {
    allowed_capabilities: BTreeSet<String>,
    max_capabilities: usize,
    switches: Arc<GateSwitches>,
}

impl CapabilityPolicyGate {
    pub fn new(allowed_capabilities: impl IntoIterator<Item = String>) -> Self {
        Self {
            allowed_capabilities: allowed_capabilities.into_iter().collect(),
            max_capabilities: usize::MAX,
            switches: Arc::default(),
        }
    }

    /// Follows `gate.review-enabled` live: while it is off the policy is not checked, as
    /// Protean skips its review gate (design 30 D4).
    pub fn following(mut self, switches: Arc<GateSwitches>) -> Self {
        self.switches = switches;
        self
    }

    /// Bounds the signed manifest's capability set before any runtime preparation occurs.
    pub fn with_max_capabilities(
        allowed_capabilities: impl IntoIterator<Item = String>,
        max_capabilities: usize,
    ) -> Self {
        Self {
            allowed_capabilities: allowed_capabilities.into_iter().collect(),
            max_capabilities,
            switches: Arc::default(),
        }
    }
}

impl Gate for CapabilityPolicyGate {
    fn name(&self) -> &'static str {
        "policy"
    }
    fn check(&self, request: &DeployRequest) -> Result<(), GateRejection> {
        if !self.switches.review_enabled() {
            return Ok(());
        }
        let signed = request
            .signed_artifact
            .as_ref()
            .ok_or_else(|| GateRejection {
                gate: self.name(),
                reason: "signed artifact is required for capability policy".into(),
            })?;
        let capabilities = &signed.bundle.manifest.capabilities;
        if capabilities.len() > self.max_capabilities {
            return Err(GateRejection {
                gate: self.name(),
                reason: format!(
                    "capability count {} exceeds policy limit {}",
                    capabilities.len(),
                    self.max_capabilities
                ),
            });
        }
        let mut declared = BTreeSet::new();
        if let Some(capability) = capabilities
            .iter()
            .find(|capability| !declared.insert(capability.as_str()))
        {
            return Err(GateRejection {
                gate: self.name(),
                reason: format!("capability {capability} is declared more than once"),
            });
        }
        if let Some(capability) = capabilities
            .iter()
            .find(|capability| !self.allowed_capabilities.contains(*capability))
        {
            return Err(GateRejection {
                gate: self.name(),
                reason: format!("capability {capability} is not allowed"),
            });
        }
        Ok(())
    }
}

/// Protean `ModulePlatform.addChangeListener`'s listener: told the module id after an
/// operation that changed a module succeeds.
pub type ModuleChangeListener = Arc<dyn Fn(&ModuleId) + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeploymentDisposition {
    Activated,
    PendingApproval,
    Duplicate,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeploymentOutcome {
    pub record: ModuleRecord,
    pub disposition: DeploymentDisposition,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditRecord {
    pub operation: &'static str,
    pub module_id: ModuleId,
    pub revision: u64,
    pub artifact_digest: String,
    pub desired_state: DesiredState,
    pub observed_state: ObservedState,
    pub observed_binding: Option<ObservedBinding>,
    pub sticky_reason: Option<String>,
    pub outcome: String,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DeploymentError {
    #[error("store failure: {0}")]
    Store(String),
    #[error(transparent)]
    Gate(#[from] GateRejection),
    #[error(transparent)]
    Router(#[from] RouterError),
    #[error("runtime failure: {0}")]
    Runtime(String),
    #[error("dependency resolution failure: {0}")]
    Dependency(String),
    #[error("artifact repository failure: {0}")]
    ArtifactRepository(String),
    #[error("idempotency key {0} was reused for another deployment")]
    IdempotencyConflict(String),
    #[error("revision conflict: expected {expected:?}, actual {actual:?}")]
    RevisionConflict {
        expected: Option<protrus_core::Revision>,
        actual: Option<protrus_core::Revision>,
    },
    #[error("deployment was superseded by a newer module record")]
    Superseded,
    #[error("invalid lifecycle operation: {0}")]
    InvalidState(String),
    /// A state conflict reported in Protean's own words (its `IllegalStateException`, which the
    /// boundary answers as `STATE_CONFLICT`), such as a `uses` cycle or an inactive library.
    #[error("{0}")]
    Conflict(String),
    /// The caller cancelled at a safe point (Protean's `McpCancellation.Cancelled`); the text is
    /// the cancellation message.
    #[error("{0}")]
    Cancelled(String),
}

/// Protean `ModuleProgress`: told each deploy stage. A `checkpoint` is also where the caller may
/// cancel, by answering `Err` with the cancellation message; checkpoints sit only where stopping
/// leaves the old revision serving (design 17 §4.6).
pub trait DeployProgress {
    fn checkpoint(&self, stage: &str) -> Result<(), String>;
    /// A stage reported after the point of no return; it cannot cancel.
    fn report(&self, stage: &str);
}

/// Progress nobody listens to: a deploy without stage reports or cancellation.
pub struct NoDeployProgress;
impl DeployProgress for NoDeployProgress {
    fn checkpoint(&self, _stage: &str) -> Result<(), String> {
        Ok(())
    }
    fn report(&self, _stage: &str) {}
}

/// Where a deploy finds the shared libs its manifest declares (design 17 §4.4).
pub trait SharedLibCatalog: Send + Sync {
    /// The generation of the lib `name` as stored now, which a deploy binds to, as Protean
    /// compiles every module against the store's current generation. `None` if not stored.
    fn current(&self, name: &str) -> Option<protrus_core::GenerationId>;
    /// The store's generation id now (0 before anything is published), which Protean reports as
    /// the `boundGeneration` of each module (re)compiled against it.
    fn generation(&self) -> u64;
}

pub struct DeploymentService<S: ModuleStore, B: RuntimeBackend> {
    store: S,
    backend: B,
    router: Arc<RouteRegistry>,
    gates: GatePipeline,
    dependencies: Arc<DependencyRegistry>,
    artifacts: Arc<dyn ArtifactRepository>,
    data_plane: Option<Arc<dyn DataPlaneActivation>>,
    shared_libs: Option<Arc<dyn SharedLibCatalog>>,
    /// Whether LIBRARY modules and `uses` are served (the in-process topology, design 01 §6).
    libraries: bool,
    /// Per-module isolation routing (Protean `strategies` + `moduleMode`). `None` serves every
    /// module under the backend's one mode, as a single-topology host does.
    isolation: Option<Arc<protrus_core::IsolationModes>>,
    /// Live `worker.db.auto-provision`, for Protean's in-process scope guard.
    auto_provision: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// `worker.rpc-bridge` (read at startup): whether worker modules may reach host services.
    rpc_bridge: bool,
    /// Each artifact's `bridged_services`, by digest, for module status.
    bridged_by_digest: Mutex<BTreeMap<String, Vec<String>>>,
    candidate_probe: Option<Arc<dyn CandidateProbe>>,
    active_leases: Mutex<BTreeMap<ModuleId, Vec<GenerationLease>>>,
    draining_leases: Mutex<BTreeMap<(ModuleId, protrus_core::Revision), Vec<GenerationLease>>>,
    draining_targets: Mutex<BTreeMap<(ModuleId, protrus_core::Revision), ModuleRecord>>,
    idempotency: Mutex<BTreeMap<String, DeployRequest>>,
    audit: Mutex<Vec<AuditRecord>>,
    audit_sink: Arc<dyn AuditSink>,
    /// Protean `gate.approval.required` (LIVE, default off). Read on every install so a change
    /// applies to the next one; updates of an active module are not parked, as in Protean.
    approval_required: AtomicBool,
    /// When this host process started serving, reported as the `main` runtime's uptime.
    started_epoch_ms: u64,
    change_listeners: Mutex<Vec<ModuleChangeListener>>,
    /// The shared-lib store generation each module's serving revision was activated against
    /// (Protean `RuntimeCompiler.boundGeneration`): in memory, re-learned by reconcile.
    shared_lib_generations: Mutex<BTreeMap<ModuleId, u64>>,
}

impl<S: ModuleStore, B: RuntimeBackend> DeploymentService<S, B> {
    pub fn new(store: S, backend: B, router: Arc<RouteRegistry>, gates: GatePipeline) -> Self {
        Self::new_with_dependencies(
            store,
            backend,
            router,
            gates,
            Arc::new(DependencyRegistry::default()),
        )
    }
    pub fn new_with_dependencies(
        store: S,
        backend: B,
        router: Arc<RouteRegistry>,
        gates: GatePipeline,
        dependencies: Arc<DependencyRegistry>,
    ) -> Self {
        Self::new_with_dependencies_artifacts_and_audit(
            store,
            backend,
            router,
            gates,
            dependencies,
            Arc::new(MemoryArtifactRepository::default()),
            Arc::new(MemoryAuditSink::default()),
        )
    }
    pub fn new_with_dependencies_and_artifacts(
        store: S,
        backend: B,
        router: Arc<RouteRegistry>,
        gates: GatePipeline,
        dependencies: Arc<DependencyRegistry>,
        artifacts: Arc<dyn ArtifactRepository>,
    ) -> Self {
        Self::new_with_dependencies_artifacts_and_audit(
            store,
            backend,
            router,
            gates,
            dependencies,
            artifacts,
            Arc::new(MemoryAuditSink::default()),
        )
    }
    pub fn new_with_dependencies_artifacts_and_audit(
        store: S,
        backend: B,
        router: Arc<RouteRegistry>,
        gates: GatePipeline,
        dependencies: Arc<DependencyRegistry>,
        artifacts: Arc<dyn ArtifactRepository>,
        audit_sink: Arc<dyn AuditSink>,
    ) -> Self {
        Self {
            store,
            backend,
            router,
            gates,
            dependencies,
            artifacts,
            data_plane: None,
            isolation: None,
            auto_provision: None,
            rpc_bridge: false,
            bridged_by_digest: Mutex::new(BTreeMap::new()),
            shared_libs: None,
            libraries: false,
            candidate_probe: None,
            active_leases: Mutex::new(BTreeMap::new()),
            draining_leases: Mutex::new(BTreeMap::new()),
            draining_targets: Mutex::new(BTreeMap::new()),
            idempotency: Mutex::new(BTreeMap::new()),
            audit: Mutex::new(vec![]),
            audit_sink,
            approval_required: AtomicBool::new(false),
            started_epoch_ms: protrus_core::epoch_millis_now(),
            change_listeners: Mutex::new(vec![]),
            shared_lib_generations: Mutex::new(BTreeMap::new()),
        }
    }
    pub fn approval_required(&self) -> bool {
        self.approval_required.load(Ordering::SeqCst)
    }
    pub fn set_approval_required(&self, required: bool) {
        self.approval_required.store(required, Ordering::SeqCst);
    }
    pub fn router(&self) -> &Arc<RouteRegistry> {
        &self.router
    }
    pub fn dependencies(&self) -> &Arc<DependencyRegistry> {
        &self.dependencies
    }
    pub fn artifacts(&self) -> &Arc<dyn ArtifactRepository> {
        &self.artifacts
    }
    /// Adds an opt-in module-serving data-plane companion. Existing hosts that use lifecycle
    /// only retain their previous behavior.
    pub fn with_data_plane_activation(mut self, data_plane: Arc<dyn DataPlaneActivation>) -> Self {
        self.data_plane = Some(data_plane);
        self
    }
    /// Routes each module to the isolation mode its manifest names (else the live default), as
    /// Protean's `ModulePlatform` does over its strategies. The backend and data plane read the
    /// routed mode from `modes`.
    pub fn with_isolation_modes(mut self, modes: Arc<protrus_core::IsolationModes>) -> Self {
        self.isolation = Some(modes);
        self
    }
    /// The live `worker.db.auto-provision`: while on, an in-process module that declares a scope
    /// is refused, as Protean's `InProcessIsolation.checkScope` does.
    pub fn with_auto_provision(mut self, enabled: Arc<dyn Fn() -> bool + Send + Sync>) -> Self {
        self.auto_provision = Some(enabled);
        self
    }
    /// `worker.rpc-bridge`: worker modules that declare bridged services may deploy (Protean
    /// `WorkerProcessIsolation.supports`). Container modules never may.
    pub fn with_rpc_bridge(mut self, enabled: bool) -> Self {
        self.rpc_bridge = enabled;
        self
    }
    pub fn isolation_modes(&self) -> Option<&Arc<protrus_core::IsolationModes>> {
        self.isolation.as_ref()
    }
    /// Protean `effectiveMode`: the mode a module is deployed under, else the one its manifest
    /// would resolve to now; a single-topology host answers its backend's mode.
    pub fn isolation_mode_of(&self, record: &ModuleRecord) -> String {
        let Some(modes) = &self.isolation else {
            return self.backend.isolation_mode().to_owned();
        };
        modes.mode_of(&record.module_id).unwrap_or_else(|| {
            let requested = self
                .artifacts
                .load(&ArtifactDigest(record.artifact_digest.clone()))
                .ok()
                .flatten()
                .and_then(|signed| signed.bundle.manifest.isolation_mode);
            modes.resolve(requested.as_deref())
        })
    }
    /// Protean's mode routing ahead of the gates: the mode the request runs under, or `None` on
    /// a single-topology host. `inherit` is set for the server's own redeploys (propagation,
    /// rollback, crash restart), which keep the mode the module runs under as Java's
    /// `moduleMode.getOrDefault` does.
    fn route_isolation_mode(
        &self,
        request: &DeployRequest,
        inherit: bool,
    ) -> Result<Option<String>, DeploymentError> {
        let Some(modes) = &self.isolation else {
            return Ok(None);
        };
        let manifest = request.signed_artifact.as_ref().map(|signed| &signed.bundle.manifest);
        let module_id = &request.record.module_id;
        let current = modes.mode_of(module_id);
        let mode = match (&current, inherit) {
            (Some(current), true) => current.clone(),
            _ => modes.resolve(manifest.and_then(|manifest| manifest.isolation_mode.as_deref())),
        };
        if !modes.is_available(&mode) {
            return Err(DeploymentError::Conflict(format!(
                "unknown isolation mode: {mode} (available: {})",
                modes.available_list()
            )));
        }
        if let Some(current) = current
            && current != mode
        {
            return Err(DeploymentError::Conflict(format!(
                "cannot change the isolation mode of module '{module_id}' via update ({current} -> {mode}); uninstall and install to change the mode"
            )));
        }
        // Protean `IsolationStrategy.supports`: a module that needs host services (shared beans)
        // runs in-process, or in a worker while the RPC bridge is on; never in a container.
        if let Some(manifest) = manifest
            && !manifest.bridged_services.is_empty()
        {
            if manifest.bridged_service_keys().is_none() {
                return Err(DeploymentError::InvalidState(
                    "bridged services must be named service@version".into(),
                ));
            }
            let supported = match mode.as_str() {
                protrus_core::IN_PROCESS_MODE => true,
                "worker" => self.rpc_bridge,
                _ => false,
            };
            if !supported {
                return Err(DeploymentError::Conflict(format!(
                    "isolation mode '{mode}' does not support module '{module_id}' (e.g. shared-bean dependency). Deployment rejected."
                )));
            }
        }
        let scope = request
            .record
            .scope
            .clone()
            .or_else(|| manifest.and_then(|manifest| manifest.scope.clone()))
            .filter(|scope| !scope.trim().is_empty());
        if mode == protrus_core::IN_PROCESS_MODE
            && let Some(scope) = scope
        {
            if self.auto_provision.as_ref().is_some_and(|enabled| enabled()) {
                return Err(DeploymentError::Conflict(format!(
                    "module '{module_id}' declares scope '{scope}' but is routed to in-process isolation, which cannot bind to a per-scope database — deploy it with worker or container isolation (isolation.mode / the module's isolation_mode)"
                )));
            }
            eprintln!(
                "{{\"event\":\"protrus_in_process_scope_ignored\",\"module_id\":\"{module_id}\",\"scope\":\"{scope}\"}}"
            );
        }
        Ok(Some(mode))
    }
    /// Binds the shared libs a signed manifest declares to `catalog`'s current generations.
    pub fn with_shared_lib_catalog(mut self, catalog: Arc<dyn SharedLibCatalog>) -> Self {
        self.shared_libs = Some(catalog);
        self
    }
    /// How gate 3 reaches a candidate revision (design 04 §3.1). Without it, a module that
    /// declares a verification plan does not deploy, as Protean's gate without a server port.
    pub fn with_candidate_probe(mut self, probe: Arc<dyn CandidateProbe>) -> Self {
        self.candidate_probe = Some(probe);
        self
    }
    /// Shared-lib generations are the server's to choose: whatever the caller put in the record
    /// is replaced by the current generation of each lib the signed manifest declares, in its
    /// order. A record without a signed artifact keeps its generations.
    fn bind_shared_libs(
        &self,
        request: &mut DeployRequest,
        mode: Option<&str>,
    ) -> Result<(), DeploymentError> {
        self.bind_libraries(request, mode)?;
        let Some(signed) = &request.signed_artifact else {
            return Ok(());
        };
        let generations = &mut request.record.dependency_generations;
        generations.retain(|generation| generation.as_shared_lib().is_none());
        for dependency in &signed.bundle.manifest.dependencies {
            let catalog = self.shared_libs.as_ref().ok_or_else(|| {
                DeploymentError::Dependency(format!(
                    "shared lib {} cannot be linked: this deployment links no shared libs",
                    dependency.name
                ))
            })?;
            let generation = catalog.current(&dependency.name).ok_or_else(|| {
                DeploymentError::Dependency(format!("shared lib not found: {}", dependency.name))
            })?;
            self.dependencies.publish(generation.clone());
            generations.push(generation);
        }
        Ok(())
    }
    /// LIBRARY modules (design 01 §6, Protean `ModuleKind.LIBRARY`): a LIBRARY publishes the
    /// generation `library:<id>@<revision>:<digest>`; a module's signed `uses` binds each named
    /// library's current generation, as Protean's `resolveParentTier` does. Messages are Protean's.
    fn bind_libraries(
        &self,
        request: &mut DeployRequest,
        mode: Option<&str>,
    ) -> Result<(), DeploymentError> {
        let Some(signed) = &request.signed_artifact else {
            return Ok(());
        };
        let manifest = &signed.bundle.manifest;
        if let Some(kind) = manifest.module_kind.as_deref()
            && kind != "NORMAL"
            && kind != protrus_artifact::LIBRARY_KIND
        {
            return Err(DeploymentError::InvalidState(format!(
                "unknown module kind {kind} (NORMAL or LIBRARY)"
            )));
        }
        let library = manifest.is_library();
        if (library || !manifest.uses.is_empty()) && !self.libraries {
            return Err(DeploymentError::Conflict(
                "LIBRARY modules and `uses` run on the in-process (async-wasm) topology (design 01 §6)"
                    .into(),
            ));
        }
        // A LIBRARY serves nothing and runs nowhere: it is published from this process. Its
        // dependents may run in any mode; a worker or container links the library's component.
        if library
            && let Some(mode) = mode
            && mode != protrus_core::IN_PROCESS_MODE
        {
            return Err(DeploymentError::Conflict(format!(
                "LIBRARY modules run on in-process isolation (design 01 §6); module '{}' is routed to {mode} (pin isolation_mode: in-process)",
                request.record.module_id
            )));
        }
        if library && !request.routes.is_empty() {
            return Err(DeploymentError::InvalidState(
                "a LIBRARY module serves no routes".into(),
            ));
        }
        let module_id = request.record.module_id.clone();
        self.check_uses_cycle(&module_id, &manifest.uses)?;
        let generations = &mut request.record.dependency_generations;
        generations.retain(|generation| generation.as_library().is_none());
        let mut exported: BTreeMap<String, String> = BTreeMap::new();
        for used in &manifest.uses {
            let inactive = || {
                DeploymentError::Conflict(format!(
                    "module uses library '{used}', which is not an active library module (deploy it first)"
                ))
            };
            let used_id = ModuleId::parse(used).map_err(|_| inactive())?;
            let provider = self
                .store
                .load(&used_id)
                .map_err(Self::store_error)?
                .filter(|record| {
                    record.desired_state == DesiredState::Active
                        && record.observed_state == ObservedState::Active
                })
                .ok_or_else(inactive)?;
            let generation = provider
                .provided_generation
                .clone()
                .filter(|generation| generation.as_library().is_some())
                .ok_or_else(inactive)?;
            let library_artifact = self
                .artifacts
                .load(&ArtifactDigest(provider.artifact_digest.clone()))
                .map_err(|error| DeploymentError::ArtifactRepository(error.to_string()))?
                .ok_or_else(inactive)?;
            for export in &library_artifact.bundle.manifest.exports {
                if let Some(other) = exported.insert(export.clone(), used.clone())
                    && other != *used
                {
                    return Err(DeploymentError::Conflict(format!(
                        "libraries used together export the same package '{export}' — ambiguous shared type route"
                    )));
                }
            }
            self.dependencies.publish(generation.clone());
            generations.push(generation);
        }
        if library {
            request.record.provided_generation = Some(protrus_core::GenerationId::library(
                &module_id,
                request.record.revision.0,
                &request.record.artifact_digest,
            ));
        }
        Ok(())
    }
    /// Protean `assertNoUsesCycle`: the `uses` graph over the active modules plus the incoming
    /// one must stay a DAG.
    fn check_uses_cycle(&self, module_id: &ModuleId, uses: &[String]) -> Result<(), DeploymentError> {
        if uses.is_empty() {
            return Ok(());
        }
        let mut graph: BTreeMap<String, Vec<String>> = self
            .store
            .list_active()
            .map_err(Self::store_error)?
            .into_iter()
            .map(|record| {
                let used = record
                    .dependency_generations
                    .iter()
                    .filter_map(|generation| generation.as_library().map(|(id, _, _)| id.to_owned()))
                    .collect();
                (record.module_id.as_str().to_owned(), used)
            })
            .collect();
        graph.insert(module_id.as_str().to_owned(), uses.to_vec());
        for used in uses {
            let mut stack = vec![used.clone()];
            let mut seen = std::collections::BTreeSet::new();
            while let Some(next) = stack.pop() {
                if next == module_id.as_str() {
                    return Err(DeploymentError::Conflict(format!(
                        "module '{module_id}' declares a cyclic `uses` dependency (via '{used}') — library dependencies must form a DAG"
                    )));
                }
                if seen.insert(next.clone()) {
                    stack.extend(graph.get(&next).cloned().unwrap_or_default());
                }
            }
        }
        Ok(())
    }
    /// The WIT interfaces a LIBRARY record's signed manifest lends (Protean `exports`); empty for
    /// any other record or when the artifact cannot be read.
    /// Protean `ModuleStatus.bridgedInterfaces`: the host services the module's signed manifest
    /// declares (`needsSharedBeans` when any).
    pub fn bridged_services(&self, record: &ModuleRecord) -> Vec<String> {
        let mut cache = self
            .bridged_by_digest
            .lock()
            .expect("bridged service cache lock is not poisoned");
        if let Some(services) = cache.get(&record.artifact_digest) {
            return services.clone();
        }
        let services = self
            .artifacts
            .load(&ArtifactDigest(record.artifact_digest.clone()))
            .ok()
            .flatten()
            .map(|artifact| artifact.bundle.manifest.bridged_services)
            .unwrap_or_default();
        cache.insert(record.artifact_digest.clone(), services.clone());
        services
    }
    pub fn library_exports(&self, record: &ModuleRecord) -> Vec<String> {
        if record
            .provided_generation
            .as_ref()
            .and_then(|generation| generation.as_library())
            .is_none()
        {
            return Vec::new();
        }
        self.artifacts
            .load(&ArtifactDigest(record.artifact_digest.clone()))
            .ok()
            .flatten()
            .map(|artifact| artifact.bundle.manifest.exports)
            .unwrap_or_default()
    }
    /// Lets this deployment run LIBRARY modules and resolve `uses` (the in-process topology).
    pub fn with_libraries(mut self) -> Self {
        self.libraries = true;
        self
    }
    fn activate_data_plane(
        &self,
        record: &ModuleRecord,
        artifact: Option<&SignedArtifact>,
    ) -> Result<(), DeploymentError> {
        let Some(data_plane) = &self.data_plane else {
            return Ok(());
        };
        let artifact = artifact.ok_or_else(|| {
            DeploymentError::InvalidState("data-plane activation requires a signed artifact".into())
        })?;
        data_plane
            .activate(record, artifact)
            .map_err(DeploymentError::Runtime)
    }
    fn deactivate_data_plane(&self, record: &ModuleRecord) {
        if let Some(data_plane) = &self.data_plane {
            data_plane.deactivate(record);
        }
    }
    pub fn audit(&self) -> Vec<AuditRecord> {
        self.audit
            .lock()
            .expect("audit lock is not poisoned")
            .clone()
    }
    pub fn module_record(
        &self,
        module_id: &ModuleId,
    ) -> Result<Option<ModuleRecord>, DeploymentError> {
        self.store.load(module_id).map_err(Self::store_error)
    }
    pub fn runtime_id(&self, record: &ModuleRecord) -> Option<String> {
        if record.observed_state != protrus_core::ObservedState::Active {
            return None;
        }
        self.backend.runtime_id(record)
    }
    /// Protean `ModulePlatform.boundGeneration`: the shared-lib store generation the serving
    /// revision was activated against, or `None` when the module is not serving or this
    /// deployment links no shared libs. A sticky rebind leaves the earlier generation, as Plan B.
    pub fn bound_shared_lib_generation(&self, record: &ModuleRecord) -> Option<u64> {
        if record.observed_state != protrus_core::ObservedState::Active {
            return None;
        }
        self.shared_lib_generations
            .lock()
            .expect("shared-lib generation lock is not poisoned")
            .get(&record.module_id)
            .copied()
    }
    /// Protean's isolation mode for this service's modules (`in-process`, `worker`, `container`).
    pub fn isolation_mode(&self) -> &'static str {
        self.backend.isolation_mode()
    }
    /// Protean `ModulePlatform.runtimes()`: the host process (`main`) and every runtime the
    /// backend holds, warm and retiring ones included. Membership comes from grouping the active
    /// modules by the runtime id module status reports, so the two views cannot disagree.
    pub fn runtimes(&self) -> Result<Vec<protrus_core::RuntimeInfo>, DeploymentError> {
        let mut hosted: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for record in self.active_module_records()? {
            if let Some(runtime_id) = self.runtime_id(&record) {
                hosted
                    .entry(runtime_id)
                    .or_default()
                    .push(record.module_id.to_string());
            }
        }
        let mut runtimes = vec![protrus_core::RuntimeInfo {
            runtime_id: protrus_core::MAIN_RUNTIME_ID.into(),
            mode: protrus_core::IN_PROCESS_MODE.into(),
            scope: None,
            state: protrus_core::RuntimeState::Live,
            since_epoch_ms: self.started_epoch_ms,
            module_ids: vec![],
        }];
        runtimes.extend(self.backend.runtimes());
        for runtime in &mut runtimes {
            runtime.module_ids = hosted.remove(&runtime.runtime_id).unwrap_or_default();
        }
        Ok(runtimes)
    }
    pub fn active_module_records(&self) -> Result<Vec<ModuleRecord>, DeploymentError> {
        self.store.list_active().map_err(Self::store_error)
    }
    pub fn module_history(
        &self,
        module_id: &ModuleId,
    ) -> Result<Vec<ModuleRecord>, DeploymentError> {
        self.store.history(module_id).map_err(Self::store_error)
    }
    fn store_error(error: S::Error) -> DeploymentError {
        DeploymentError::Store(error.to_string())
    }
    fn resolve_dependency_leases(
        &self,
        record: &ModuleRecord,
    ) -> Result<Vec<GenerationLease>, DeploymentError> {
        record
            .dependency_generations
            .iter()
            .map(|generation| {
                self.dependencies
                    .resolve(generation)
                    .map_err(|error| DeploymentError::Dependency(error.to_string()))
            })
            .collect()
    }
    fn route_specs(routes: &[RouteKey]) -> Vec<RouteSpec> {
        routes
            .iter()
            .map(|route| RouteSpec {
                method: route.method.clone(),
                path: route.path.clone(),
            })
            .collect()
    }
    fn propagate_generation(
        &self,
        provider: &ModuleRecord,
        previous: &protrus_core::GenerationId,
        current: &protrus_core::GenerationId,
    ) {
        self.redeploy_dependents(previous, Some(current), "propagate", |module_id, expected| {
            format!(
                "propagate:{}:{}:{}:{}",
                provider.module_id, provider.revision.0, module_id, expected.0
            )
        });
    }
    /// Protean's `SharedLibInvalidator` for one changed or removed lib: every active module bound
    /// to any bytes of the lib `name` (Java's usage index spans every sha) is redeployed under a
    /// new revision, which binds it to the lib as stored now (Java's rebind recompiles against
    /// the current generation). A module that fails keeps serving its bound revision with a
    /// sticky reason, as Java's Plan B leaves it on the old generation. Returns each affected
    /// module with its outcome.
    #[allow(clippy::type_complexity)] // One outcome per module, under the store's own failure.
    pub fn rebind_shared_lib(
        &self,
        name: &str,
    ) -> Result<Vec<(ModuleId, Result<(), DeploymentError>)>, DeploymentError> {
        let bound: std::collections::BTreeSet<_> = self
            .store
            .list_active()
            .map_err(Self::store_error)?
            .into_iter()
            .flat_map(|record| record.dependency_generations)
            .filter(|generation| generation.as_shared_lib().is_some_and(|(lib, _)| lib == name))
            .collect();
        Ok(bound
            .iter()
            .flat_map(|previous| {
                self.redeploy_dependents(previous, None, "rebind", |module_id, expected| {
                    format!("rebind:{}:{}:{}", previous.0, module_id, expected.0)
                })
            })
            .collect())
    }
    /// The generations of every installed module's current record (active or awaiting
    /// approval), which must stay resolvable.
    pub fn bound_generations(
        &self,
    ) -> Result<std::collections::BTreeSet<protrus_core::GenerationId>, DeploymentError> {
        Ok(self
            .store
            .list_current()
            .map_err(Self::store_error)?
            .into_iter()
            .flat_map(|record| record.dependency_generations)
            .collect())
    }
    /// Redeploys each active dependent of `previous` under the next revision, with `previous`
    /// replaced by `current` when there is one; a failure leaves the module sticky.
    fn redeploy_dependents(
        &self,
        previous: &protrus_core::GenerationId,
        current: Option<&protrus_core::GenerationId>,
        action: &'static str,
        idempotency_key: impl Fn(&ModuleId, &Revision) -> String,
    ) -> Vec<(ModuleId, Result<(), DeploymentError>)> {
        let mut outcomes = Vec::new();
        for module_id in self.dependencies.dependents(previous) {
            let result = (|| -> Result<bool, DeploymentError> {
                let Some(mut consumer) = self.store.load(&module_id).map_err(Self::store_error)?
                else {
                    return Ok(false);
                };
                if consumer.observed_state != ObservedState::Active
                    || !consumer.dependency_generations.contains(previous)
                {
                    return Ok(false);
                }
                let expected = consumer.revision.clone();
                consumer.revision = Revision(expected.0.checked_add(1).ok_or_else(|| {
                    DeploymentError::InvalidState("consumer revision overflow".into())
                })?);
                if let Some(current) = current {
                    for generation in &mut consumer.dependency_generations {
                        if generation == previous {
                            *generation = current.clone();
                        }
                    }
                }
                let routes = consumer
                    .routes
                    .iter()
                    .map(|route| RouteKey::parse(&route.method, &route.path))
                    .collect::<Result<Vec<_>, _>>()?;
                let signed_artifact = self
                    .artifacts
                    .load(&ArtifactDigest(consumer.artifact_digest.clone()))
                    .map_err(|error| DeploymentError::ArtifactRepository(error.to_string()))?;
                self.redeploy(DeployRequest {
                    idempotency_key: idempotency_key(&module_id, &expected),
                    expected_revision: Some(expected),
                    record: consumer,
                    routes,
                    signed_artifact,
                })?;
                Ok(true)
            })();
            match result {
                Ok(false) => {}
                Ok(true) => outcomes.push((module_id, Ok(()))),
                Err(error) => {
                    // A failed candidate may already have restored the active record. A preflight
                    // failure has not, so record the same sticky state here as well.
                    if let Ok(Some(mut active)) = self.store.load(&module_id)
                        && active.observed_state == ObservedState::Active
                        && active.dependency_generations.contains(previous)
                    {
                        active.sticky_reason = Some(error.to_string());
                        let _ = self.store.save(&active);
                        self.audit_event(action, &active, format!("sticky: {error}"));
                    }
                    outcomes.push((module_id, Err(error)));
                }
            }
        }
        outcomes
    }
    fn partition_reconcile_records(
        records: Vec<ModuleRecord>,
    ) -> (Vec<ModuleRecord>, Vec<ModuleRecord>) {
        let providers: BTreeMap<_, _> = records
            .iter()
            .filter_map(|record| {
                record
                    .provided_generation
                    .as_ref()
                    .map(|generation| (generation.clone(), record.module_id.clone()))
            })
            .collect();
        let mut remaining: BTreeMap<_, _> = records
            .into_iter()
            .map(|record| (record.module_id.clone(), record))
            .collect();
        let mut ordered = Vec::with_capacity(remaining.len());
        while !remaining.is_empty() {
            let ready: Vec<_> = remaining
                .iter()
                .filter(|(_, record)| {
                    record.dependency_generations.iter().all(|generation| {
                        providers
                            .get(generation)
                            .is_none_or(|provider| !remaining.contains_key(provider))
                    })
                })
                .map(|(module_id, _)| module_id.clone())
                .collect();
            if ready.is_empty() {
                return (ordered, remaining.into_values().collect());
            }
            for module_id in ready {
                ordered.push(
                    remaining
                        .remove(&module_id)
                        .expect("ready module must remain present"),
                );
            }
        }
        (ordered, vec![])
    }
    fn duplicate_outcome(
        &self,
        request: &DeployRequest,
    ) -> Result<DeploymentOutcome, DeploymentError> {
        let record = self
            .store
            .load(&request.record.module_id)
            .map_err(Self::store_error)?
            .unwrap_or_else(|| request.record.clone());
        Ok(DeploymentOutcome {
            record,
            disposition: DeploymentDisposition::Duplicate,
        })
    }
    fn retry_draining_target(
        &self,
        key: &(ModuleId, protrus_core::Revision),
    ) -> Result<(), DeploymentError> {
        let target = self
            .draining_targets
            .lock()
            .expect("draining target lock is not poisoned")
            .get(key)
            .cloned()
            .ok_or_else(|| {
                DeploymentError::InvalidState("draining target does not exist".into())
            })?;
        self.backend
            .drain_and_stop(&target)
            .map_err(|error| DeploymentError::Runtime(error.to_string()))?;
        self.deactivate_data_plane(&target);
        if let Some(mut current) = self.store.load(&key.0).map_err(Self::store_error)? {
            current
                .pending_cleanup
                .retain(|cleanup| cleanup.revision != key.1);
            self.store.save(&current).map_err(Self::store_error)?;
        }
        self.draining_targets
            .lock()
            .expect("draining target lock is not poisoned")
            .remove(key);
        self.draining_leases
            .lock()
            .expect("draining lease lock is not poisoned")
            .remove(key);
        self.audit_event("drain_cleanup", &target, "stopped");
        Ok(())
    }
    fn restore_persisted_cleanup(&self, record: &ModuleRecord) -> Result<(), DeploymentError> {
        for cleanup in &record.pending_cleanup {
            let key = (record.module_id.clone(), cleanup.revision.clone());
            if self
                .draining_targets
                .lock()
                .expect("draining target lock is not poisoned")
                .contains_key(&key)
            {
                continue;
            }
            let leases = cleanup
                .dependency_generations
                .iter()
                .map(|generation| {
                    self.dependencies
                        .resolve(generation)
                        .map_err(|error| DeploymentError::Dependency(error.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut target = record.clone();
            target.revision = cleanup.revision.clone();
            target.artifact_digest = cleanup.artifact_digest.clone();
            target.dependency_generations = cleanup.dependency_generations.clone();
            target.observed_state = ObservedState::Draining;
            target.pending_cleanup = vec![];
            self.draining_targets
                .lock()
                .expect("draining target lock is not poisoned")
                .insert(key.clone(), target);
            self.draining_leases
                .lock()
                .expect("draining lease lock is not poisoned")
                .insert(key, leases);
        }
        Ok(())
    }
    fn audit_event(
        &self,
        operation: &'static str,
        record: &ModuleRecord,
        outcome: impl Into<String>,
    ) {
        let outcome = outcome.into();
        let event = AuditRecord {
            operation,
            module_id: record.module_id.clone(),
            revision: record.revision.0,
            artifact_digest: record.artifact_digest.clone(),
            desired_state: record.desired_state,
            observed_state: record.observed_state,
            observed_binding: record.observed_binding.clone(),
            sticky_reason: record.sticky_reason.clone(),
            outcome: outcome.clone(),
        };
        let _ = self.audit_sink.append(&AuditEvent {
            actor: None,
            action: operation.into(),
            module_id: event.module_id.clone(),
            revision: protrus_core::Revision(event.revision),
            artifact_digest: event.artifact_digest.clone(),
            desired_state: event.desired_state,
            observed_state: event.observed_state,
            outcome,
        });
        self.audit
            .lock()
            .expect("audit lock is not poisoned")
            .push(event);
    }

    pub fn deploy(&self, request: DeployRequest) -> Result<DeploymentOutcome, DeploymentError> {
        self.deploy_with_approval(request, false, &NoDeployProgress, false)
    }
    /// `deploy` for the server's own redeploy of an installed module (propagation, rollback,
    /// crash restart): the module keeps the isolation mode it runs under.
    fn redeploy(&self, request: DeployRequest) -> Result<DeploymentOutcome, DeploymentError> {
        self.deploy_with_approval(request, false, &NoDeployProgress, true)
    }
    /// `deploy`, telling `progress` each stage: gates, prepare, and verification are checkpoints;
    /// awaiting approval and active are reported after the fact.
    pub fn deploy_with_progress(
        &self,
        request: DeployRequest,
        progress: &dyn DeployProgress,
    ) -> Result<DeploymentOutcome, DeploymentError> {
        self.deploy_with_approval(request, false, progress, false)
    }
    /// Protean `ModulePlatform.addChangeListener`: after a deploy (install, update, rollback,
    /// propagation), approval, rejection, or uninstall succeeds, the listener is told the module
    /// id. A replayed request changes nothing and tells no one. A panicking listener is ignored,
    /// as Java swallows a listener's exception.
    pub fn add_change_listener(&self, listener: ModuleChangeListener) {
        self.change_listeners
            .lock()
            .expect("change listener lock is not poisoned")
            .push(listener);
    }
    fn notify_changed(&self, module_id: &ModuleId) {
        let listeners = self
            .change_listeners
            .lock()
            .expect("change listener lock is not poisoned")
            .clone();
        for listener in listeners {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| listener(module_id)));
        }
    }
    /// `approved` is set only by `approve`, whose request already passed the approval gate.
    fn deploy_with_approval(
        &self,
        request: DeployRequest,
        approved: bool,
        progress: &dyn DeployProgress,
        inherit_mode: bool,
    ) -> Result<DeploymentOutcome, DeploymentError> {
        // A failed install leaves no mode behind; an update keeps the one it already had.
        let module_id = request.record.module_id.clone();
        let mode_before = self
            .isolation
            .as_ref()
            .map(|modes| modes.mode_of(&module_id));
        let outcome = self
            .deploy_unobserved(request, approved, progress, inherit_mode)
            .inspect_err(|_| {
                if let (Some(modes), Some(before)) = (&self.isolation, mode_before) {
                    match before {
                        Some(mode) => {
                            modes.assign(&module_id, &mode);
                        }
                        None => {
                            modes.release(&module_id);
                        }
                    }
                }
            })?;
        if outcome.disposition != DeploymentDisposition::Duplicate {
            self.notify_changed(&outcome.record.module_id);
        }
        Ok(outcome)
    }
    fn deploy_unobserved(
        &self,
        mut request: DeployRequest,
        approved: bool,
        progress: &dyn DeployProgress,
        inherit_mode: bool,
    ) -> Result<DeploymentOutcome, DeploymentError> {
        // Routes are part of the signed surface (design 03 §3): a deployment serves exactly the
        // routes its signed manifest declares, never a different set supplied beside it.
        if let Some(signed) = &request.signed_artifact {
            let signed_routes = signed
                .bundle
                .manifest
                .routes
                .iter()
                .map(|route| RouteKey::parse(&route.method, &route.path))
                .collect::<Result<BTreeSet<_>, _>>()?;
            let requested: BTreeSet<_> = request.routes.iter().cloned().collect();
            if requested != signed_routes || requested.len() != request.routes.len() {
                return Err(DeploymentError::InvalidState(
                    "deployment routes must match the signed manifest routes".into(),
                ));
            }
        }
        request.record.routes = Self::route_specs(&request.routes);
        request.record.sticky_reason = None;
        // Protean routes the mode first: mode -> compatibility -> gates.
        let mode = self.route_isolation_mode(&request, inherit_mode)?;
        if !approved {
            self.bind_shared_libs(&mut request, mode.as_deref())?;
        }
        let mut keys = self
            .idempotency
            .lock()
            .expect("idempotency lock is not poisoned");
        if let Some(previous) = keys.get(&request.idempotency_key) {
            if previous.record == request.record && previous.routes == request.routes {
                return self.duplicate_outcome(previous);
            }
            return Err(DeploymentError::IdempotencyConflict(
                request.idempotency_key,
            ));
        }
        progress
            .checkpoint("gates (signature/capability)")
            .map_err(DeploymentError::Cancelled)?;
        // Protean's approve promotes the pending descriptor without re-running the promotion
        // gates: the deploy that parked it already passed them.
        if !approved && let Err(error) = self.gates.check(&request) {
            self.audit_event(
                "deploy",
                &request.record,
                format!("gate_rejected:{}:{}", error.gate, error.reason),
            );
            return Err(error.into());
        }
        if let Some(signed) = &request.signed_artifact {
            let digest = self
                .artifacts
                .publish(signed)
                .map_err(|error| DeploymentError::ArtifactRepository(error.to_string()))?;
            if digest.0 != request.record.artifact_digest {
                return Err(DeploymentError::InvalidState(
                    "published artifact digest does not match deployment record".into(),
                ));
            }
        }
        // The server decides the desired state, as Protean's install does: a caller cannot skip the
        // approval gate by submitting an active record, nor park a module that needs no approval.
        let installing = !self
            .store
            .load(&request.record.module_id)
            .map_err(Self::store_error)?
            .is_some_and(|current| current.desired_state == DesiredState::Active);
        if installing && !approved && self.approval_required() {
            let mut pending = request.record.clone();
            pending.desired_state = DesiredState::PendingApproval;
            pending.observed_state = ObservedState::Absent;
            self.store.save(&pending).map_err(Self::store_error)?;
            keys.insert(request.idempotency_key.clone(), request);
            self.audit_event("deploy", &pending, "pending_approval");
            progress.report("awaiting approval (PENDING_APPROVAL)");
            return Ok(DeploymentOutcome {
                record: pending,
                disposition: DeploymentDisposition::PendingApproval,
            });
        }
        request.record.desired_state = DesiredState::Active;
        let leases = self.resolve_dependency_leases(&request.record)?;
        let old = self
            .store
            .load(&request.record.module_id)
            .map_err(Self::store_error)?;
        if old.as_ref().is_some_and(|old| {
            old.revision == request.record.revision
                && old.artifact_digest != request.record.artifact_digest
        }) {
            return Err(DeploymentError::InvalidState(
                "a module revision cannot be rebound to another artifact".into(),
            ));
        }
        if let Some(expected) = &request.expected_revision
            && old.as_ref().map(|record| &record.revision) != Some(expected)
        {
            return Err(DeploymentError::RevisionConflict {
                expected: Some(expected.clone()),
                actual: old.as_ref().map(|record| record.revision.clone()),
            });
        }
        let previous_generation = old
            .as_ref()
            .and_then(|record| record.provided_generation.clone());
        // Nothing is written yet, so stopping here changes nothing.
        progress
            .checkpoint("prepare")
            .map_err(DeploymentError::Cancelled)?;
        if let (Some(modes), Some(mode)) = (&self.isolation, &mode) {
            modes.assign(&request.record.module_id, mode);
        }
        let mut preparing = request.record.clone();
        preparing.observed_state = ObservedState::Preparing;
        self.store.save(&preparing).map_err(Self::store_error)?;
        let lifecycle = (|| -> Result<(), DeploymentError> {
            self.backend
                .prepare(&preparing)
                .map_err(|e| DeploymentError::Runtime(e.to_string()))?;
            // The candidate is prepared but not serving: stopping takes the failed-candidate path.
            progress
                .checkpoint("verification")
                .map_err(DeploymentError::Cancelled)?;
            self.backend
                .verify(&preparing)
                .map_err(|e| DeploymentError::Runtime(e.to_string()))?;
            let current = self
                .store
                .load(&preparing.module_id)
                .map_err(Self::store_error)?;
            if current.as_ref() != Some(&preparing) {
                return Err(DeploymentError::Superseded);
            }
            self.backend
                .activate(&preparing)
                .map_err(|e| DeploymentError::Runtime(e.to_string()))?;
            self.activate_data_plane(&preparing, request.signed_artifact.as_ref())?;
            // Gate 3 calls the candidate while it is reachable but not routed, so a failing
            // revision never serves (design 04 §3.1).
            if let Some(plan) = request
                .signed_artifact
                .as_ref()
                .and_then(|signed| signed.bundle.manifest.verification.as_ref())
            {
                run_verification_plan(self.candidate_probe.as_deref(), &preparing, plan)?;
            }
            self.router.install_or_replace(
                preparing.module_id.clone(),
                preparing.revision.clone(),
                request.routes.clone(),
            )?;
            Ok(())
        })();
        if let Err(error) = lifecycle {
            let _ = self.backend.drain_and_stop(&preparing);
            self.deactivate_data_plane(&preparing);
            if error == DeploymentError::Superseded {
                self.audit_event("deploy", &preparing, "superseded");
                return Err(error);
            }
            let restored = old.map_or_else(
                || {
                    let mut absent = preparing.clone();
                    absent.observed_state = ObservedState::Absent;
                    absent.observed_binding = None;
                    absent
                },
                |mut old| {
                    // A cancelled candidate is not a failure of the serving revision.
                    if old.observed_state == ObservedState::Active
                        && !matches!(error, DeploymentError::Cancelled(_))
                    {
                        old.sticky_reason = Some(error.to_string());
                    }
                    old
                },
            );
            self.store.save(&restored).map_err(Self::store_error)?;
            self.audit_event("deploy", &restored, format!("failed: {error}"));
            return Err(error);
        }
        let mut active = preparing;
        active.observed_state = ObservedState::Active;
        active.sticky_reason = None;
        if let Some(catalog) = &self.shared_libs {
            self.shared_lib_generations
                .lock()
                .expect("shared-lib generation lock is not poisoned")
                .insert(active.module_id.clone(), catalog.generation());
        }
        active.observed_binding = Some(ObservedBinding {
            artifact_digest: active.artifact_digest.clone(),
            dependency_generations: active.dependency_generations.clone(),
        });
        self.store.save(&active).map_err(Self::store_error)?;
        self.dependencies
            .bind(
                active.module_id.clone(),
                active.dependency_generations.clone(),
            )
            .map_err(|error| DeploymentError::Dependency(error.to_string()))?;
        if let Some(generation) = &active.provided_generation {
            self.dependencies.publish(generation.clone());
        }
        let old_leases = self
            .active_leases
            .lock()
            .expect("active lease lock is not poisoned")
            .insert(active.module_id.clone(), leases);
        keys.insert(request.idempotency_key.clone(), request);
        self.audit_event("deploy", &active, "active");
        if let Some(old) = old.filter(|old| {
            old.observed_state != ObservedState::Absent && old.revision != active.revision
        }) {
            let old_key = (old.module_id.clone(), old.revision.clone());
            self.draining_targets
                .lock()
                .expect("draining target lock is not poisoned")
                .insert(old_key.clone(), old.clone());
            if let Some(leases) = old_leases {
                self.draining_leases
                    .lock()
                    .expect("draining lease lock is not poisoned")
                    .insert(old_key.clone(), leases);
            }
            if let Err(error) = self.retry_draining_target(&old_key) {
                active.pending_cleanup.push(PendingCleanup {
                    revision: old.revision.clone(),
                    artifact_digest: old.artifact_digest.clone(),
                    dependency_generations: old.dependency_generations.clone(),
                });
                self.store.save(&active).map_err(Self::store_error)?;
                self.audit_event("deploy", &old, format!("previous_stop_failed: {error}"));
            }
        }
        drop(keys);
        progress.report("active (ACTIVE)");
        if let (Some(previous), Some(current)) =
            (previous_generation, active.provided_generation.clone())
            && previous != current
        {
            self.propagate_generation(&active, &previous, &current);
        }
        Ok(DeploymentOutcome {
            record: active,
            disposition: DeploymentDisposition::Activated,
        })
    }

    pub fn approve(&self, request: DeployRequest) -> Result<DeploymentOutcome, DeploymentError> {
        let mut active_request = request.clone();
        active_request.record.desired_state = DesiredState::Active;
        active_request.record.routes = Self::route_specs(&active_request.routes);
        if let Some(previous) = self
            .idempotency
            .lock()
            .expect("idempotency lock is not poisoned")
            .get(&request.idempotency_key)
        {
            if previous.record == active_request.record && previous.routes == active_request.routes
            {
                return self.duplicate_outcome(previous);
            }
            return Err(DeploymentError::IdempotencyConflict(
                request.idempotency_key,
            ));
        }
        let pending = self
            .store
            .load(&request.record.module_id)
            .map_err(Self::store_error)?
            .ok_or_else(|| {
                DeploymentError::InvalidState("approval target does not exist".into())
            })?;
        if pending.desired_state != DesiredState::PendingApproval
            || pending.revision != request.record.revision
            || pending.artifact_digest != request.record.artifact_digest
            || pending.dependency_generations != request.record.dependency_generations
            || pending.routes != Self::route_specs(&request.routes)
        {
            return Err(DeploymentError::InvalidState(
                "approval target does not match the pending artifact binding".into(),
            ));
        }
        active_request.record = pending;
        active_request.record.desired_state = DesiredState::Active;
        self.deploy_with_approval(active_request, true, &NoDeployProgress, false)
    }
    pub fn approve_pending(
        &self,
        module_id: &ModuleId,
        approver: &str,
    ) -> Result<DeploymentOutcome, DeploymentError> {
        let pending = self
            .store
            .load(module_id)
            .map_err(Self::store_error)?
            .ok_or_else(|| {
                DeploymentError::InvalidState("approval target does not exist".into())
            })?;
        if pending.desired_state != DesiredState::PendingApproval {
            return Err(DeploymentError::InvalidState(
                "approval target is not pending approval".into(),
            ));
        }
        let signed_artifact = self
            .artifacts
            .load(&ArtifactDigest(pending.artifact_digest.clone()))
            .map_err(|error| DeploymentError::ArtifactRepository(error.to_string()))?;
        let routes = pending
            .routes
            .iter()
            .map(|route| RouteKey::parse(&route.method, &route.path))
            .collect::<Result<Vec<_>, _>>()?;
        let outcome = self.approve(DeployRequest {
            idempotency_key: format!("approve:{}:{}:{approver}", module_id, pending.revision.0),
            expected_revision: Some(pending.revision.clone()),
            record: pending,
            routes,
            signed_artifact,
        })?;
        let _ = self.audit_sink.append(&AuditEvent {
            actor: Some(approver.into()),
            action: "approve".into(),
            module_id: outcome.record.module_id.clone(),
            revision: outcome.record.revision.clone(),
            artifact_digest: outcome.record.artifact_digest.clone(),
            desired_state: outcome.record.desired_state,
            observed_state: outcome.record.observed_state,
            outcome: "active".into(),
        });
        Ok(outcome)
    }

    pub fn reject(&self, module_id: &ModuleId) -> Result<(), DeploymentError> {
        self.stop("reject", module_id, DesiredState::Inactive)
    }
    pub fn reject_pending(
        &self,
        module_id: &ModuleId,
        approver: &str,
    ) -> Result<(), DeploymentError> {
        let pending = self
            .store
            .load(module_id)
            .map_err(Self::store_error)?
            .ok_or_else(|| {
                DeploymentError::InvalidState("rejection target does not exist".into())
            })?;
        if pending.desired_state != DesiredState::PendingApproval {
            return Err(DeploymentError::InvalidState(
                "rejection target is not pending approval".into(),
            ));
        }
        self.reject(module_id)?;
        let record = self
            .store
            .load(module_id)
            .map_err(Self::store_error)?
            .expect("rejection persists module record");
        let _ = self.audit_sink.append(&AuditEvent {
            actor: Some(approver.into()),
            action: "reject".into(),
            module_id: record.module_id.clone(),
            revision: record.revision.clone(),
            artifact_digest: record.artifact_digest.clone(),
            desired_state: record.desired_state,
            observed_state: record.observed_state,
            outcome: "absent".into(),
        });
        Ok(())
    }
    pub fn uninstall(&self, module_id: &ModuleId) -> Result<(), DeploymentError> {
        self.stop("uninstall", module_id, DesiredState::Inactive)
    }
    fn stop(
        &self,
        operation: &'static str,
        module_id: &ModuleId,
        desired_state: DesiredState,
    ) -> Result<(), DeploymentError> {
        let mut record = self
            .store
            .load(module_id)
            .map_err(Self::store_error)?
            .ok_or_else(|| {
                DeploymentError::InvalidState(format!("{} target does not exist", operation))
            })?;
        if record.observed_state != ObservedState::Absent {
            record.observed_state = ObservedState::Draining;
            self.store.save(&record).map_err(Self::store_error)?;
            self.router.remove(module_id);
            if let Err(error) = self.backend.drain_and_stop(&record) {
                let error = DeploymentError::Runtime(error.to_string());
                self.audit_event(operation, &record, format!("failed: {error}"));
                return Err(error);
            }
            self.deactivate_data_plane(&record);
        }
        record.desired_state = desired_state;
        record.observed_state = ObservedState::Absent;
        record.observed_binding = None;
        record.sticky_reason = None;
        self.store.save(&record).map_err(Self::store_error)?;
        self.active_leases
            .lock()
            .expect("active lease lock is not poisoned")
            .remove(module_id);
        self.dependencies.unbind(module_id);
        if let Some(modes) = &self.isolation {
            modes.release(module_id);
        }
        self.audit_event(operation, &record, "absent");
        self.notify_changed(module_id);
        Ok(())
    }

    /// The caller resolves the historical artifact and routes, then submits it as
    /// a normal active candidate. This keeps storage independent of artifact IO.
    pub fn rollback(&self, request: DeployRequest) -> Result<DeploymentOutcome, DeploymentError> {
        self.redeploy(request)
    }
    pub fn rollback_stored(
        &self,
        module_id: &ModuleId,
        target_revision: Revision,
    ) -> Result<DeploymentOutcome, DeploymentError> {
        let current = self
            .store
            .load(module_id)
            .map_err(Self::store_error)?
            .ok_or_else(|| {
                DeploymentError::InvalidState("rollback target is not installed".into())
            })?;
        let mut target = self
            .store
            .history(module_id)
            .map_err(Self::store_error)?
            .into_iter()
            .find(|record| record.revision == target_revision)
            .ok_or_else(|| {
                DeploymentError::InvalidState("rollback version does not exist".into())
            })?;
        target.revision = Revision(current.revision.0 + 1);
        target.desired_state = DesiredState::Active;
        let routes = target
            .routes
            .iter()
            .map(|route| RouteKey::parse(&route.method, &route.path))
            .collect::<Result<Vec<_>, _>>()?;
        let signed_artifact = self
            .artifacts
            .load(&ArtifactDigest(target.artifact_digest.clone()))
            .map_err(|error| DeploymentError::ArtifactRepository(error.to_string()))?;
        self.rollback(DeployRequest {
            idempotency_key: format!("rollback:{module_id}:{}", target_revision.0),
            expected_revision: Some(current.revision),
            record: target,
            routes,
            signed_artifact,
        })
    }
    pub fn reconcile(
        &self,
        requests: impl IntoIterator<Item = DeployRequest>,
    ) -> Vec<Result<DeploymentOutcome, DeploymentError>> {
        requests
            .into_iter()
            .filter(|request| request.record.desired_state == DesiredState::Active)
            .map(|request| self.deploy(request))
            .collect()
    }
    /// Protean's `redeployAfterCrash`: the stored active revision of `module_id`, whose runtime
    /// died, is stopped and deployed again onto a fresh runtime. The record keeps its revision; only
    /// the runtime is new. `attempt` keeps each restart's idempotency key distinct.
    pub fn redeploy_after_crash(
        &self,
        module_id: &ModuleId,
        revision: &Revision,
        attempt: &str,
    ) -> Result<DeploymentOutcome, DeploymentError> {
        self.restart_crashed(module_id, revision, attempt, true)?
            .ok_or_else(|| {
                DeploymentError::InvalidState(format!(
                    "{module_id} revision {} is no longer the active revision",
                    revision.0
                ))
            })
    }
    /// `redeploy_after_crash` for a runtime its owner has already reaped, as the OCI pair watcher
    /// drops the dead pair before it asks for recovery: there is nothing left to stop. Only this
    /// module is brought back; the other modules' runtimes are untouched, as Protean's container
    /// watcher restarts only the container that exited. `None` when the revision is no longer the
    /// active one (uninstalled or replaced since), so there is nothing to restore.
    pub fn redeploy_reaped_after_crash(
        &self,
        module_id: &ModuleId,
        revision: &Revision,
        attempt: &str,
    ) -> Result<Option<DeploymentOutcome>, DeploymentError> {
        self.restart_crashed(module_id, revision, attempt, false)
    }
    fn restart_crashed(
        &self,
        module_id: &ModuleId,
        revision: &Revision,
        attempt: &str,
        stop: bool,
    ) -> Result<Option<DeploymentOutcome>, DeploymentError> {
        let Some(record) = self
            .store
            .load(module_id)
            .map_err(Self::store_error)?
            .filter(|record| {
                record.desired_state == DesiredState::Active
                    && record.observed_state == ObservedState::Active
                    && &record.revision == revision
            })
        else {
            return Ok(None);
        };
        if stop {
            self.backend
                .drain_and_stop(&record)
                .map_err(|error| DeploymentError::Runtime(error.to_string()))?;
        }
        self.deactivate_data_plane(&record);
        let result = self.redeploy(self.stored_request(
            &record,
            format!(
                "restart:{}:{}:{attempt}",
                record.module_id.as_str(),
                record.revision.0
            ),
        )?);
        self.audit_event(
            "restart",
            &record,
            match &result {
                Ok(_) => "active".to_owned(),
                Err(error) => format!("failed: {error}"),
            },
        );
        result.map(Some)
    }

    /// The deploy request that brings a stored record back: its own revision, routes, and signed
    /// artifact, under `idempotency_key`.
    fn stored_request(
        &self,
        record: &ModuleRecord,
        idempotency_key: String,
    ) -> Result<DeployRequest, DeploymentError> {
        let routes = record
            .routes
            .iter()
            .map(|route| RouteKey::parse(&route.method, &route.path))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(DeployRequest {
            idempotency_key,
            expected_revision: Some(record.revision.clone()),
            record: record.clone(),
            routes,
            signed_artifact: self
                .artifacts
                .load(&ArtifactDigest(record.artifact_digest.clone()))
                .map_err(|error| DeploymentError::ArtifactRepository(error.to_string()))?,
        })
    }

    pub fn reconcile_stored(
        &self,
    ) -> Result<Vec<Result<DeploymentOutcome, DeploymentError>>, DeploymentError> {
        let (records, cyclic) =
            Self::partition_reconcile_records(self.store.list_active().map_err(Self::store_error)?);
        let mut outcomes = Vec::new();
        for mut record in cyclic {
            record.observed_state = ObservedState::Degraded;
            record.observed_binding = None;
            record.sticky_reason = Some("dependency cycle".into());
            self.store.save(&record).map_err(Self::store_error)?;
            self.audit_event("reconcile", &record, "dependency_cycle");
            outcomes.push(Err(DeploymentError::InvalidState(
                "dependency cycle".into(),
            )));
        }
        outcomes.extend(
            records
                .into_iter()
                .filter(|record| record.desired_state == DesiredState::Active)
                .map(|record| {
                    self.restore_persisted_cleanup(&record)?;
                    let result = self.deploy(self.stored_request(
                        &record,
                        format!(
                            "reconcile:{}:{}",
                            record.module_id.as_str(),
                            record.revision.0
                        ),
                    )?);
                    if let Err(error) = &result {
                        let mut degraded = self
                            .store
                            .load(&record.module_id)
                            .map_err(Self::store_error)?
                            .unwrap_or(record);
                        degraded.observed_state = ObservedState::Degraded;
                        degraded.observed_binding = None;
                        degraded.sticky_reason = Some(error.to_string());
                        self.store.save(&degraded).map_err(Self::store_error)?;
                    } else {
                        self.retry_draining(&record.module_id)?;
                    }
                    result
                }),
        );
        Ok(outcomes)
    }
    pub fn retry_draining(&self, module_id: &ModuleId) -> Result<usize, DeploymentError> {
        let targets: Vec<_> = self
            .draining_targets
            .lock()
            .expect("draining target lock is not poisoned")
            .keys()
            .filter(|(draining_module, _)| draining_module == module_id)
            .cloned()
            .collect();
        for target in &targets {
            self.retry_draining_target(target)?;
        }
        Ok(targets.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FixedRunner(UnitTestReport);

    impl UnitTestRunner for FixedRunner {
        fn run(
            &self,
            _: &DeployRequest,
            _: &SignedArtifact,
            _: bool,
        ) -> Result<UnitTestReport, String> {
            Ok(self.0.clone())
        }
    }

    fn tested_request(tests: Vec<String>) -> DeployRequest {
        let mut request = DeployRequest {
            idempotency_key: "tests".into(),
            expected_revision: None,
            record: ModuleRecord {
                module_id: ModuleId::parse("tested").unwrap(),
                revision: Revision(1),
                scope: None,
                artifact_digest: "sha256:tested".into(),
                dependency_generations: vec![],
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: Vec::new(),
            signed_artifact: None,
        };
        let mut artifact = SignedArtifact {
            signer_key_id: String::new(),
            signature: Vec::new(),
            bundle: protrus_artifact::ArtifactBundle {
            manifest: protrus_artifact::ManifestV1 {
                api_version: "protrus/v1".into(),
                kind: "module".into(),
                id: ModuleId::parse("tested").unwrap(),
                version: "1".into(),
                component_abi_version: 1,
                scope: None,
                routes: Vec::new(),
                capabilities: Vec::new(),
                dependencies: Vec::new(),
                verification: None,
                tests: Vec::new(),
                module_kind: None,
                exports: Vec::new(),
                uses: Vec::new(),
                isolation_mode: None,
                bridged_services: Vec::new(),
            },
            files: BTreeMap::new(),
            },
        };
        artifact.bundle.manifest.tests = tests;
        request.signed_artifact = Some(artifact);
        request
    }

    fn test_gate(report: UnitTestReport, enabled: bool, capture: bool) -> UnitTestGate {
        let switches = Arc::new(GateSwitches::default());
        switches.set_tests_enabled(enabled);
        switches.set_capture_test_output(capture);
        UnitTestGate::new(Arc::new(FixedRunner(report)), switches)
    }

    #[test]
    fn the_test_gate_follows_protean_messages_and_switches() {
        let failing = UnitTestReport {
            succeeded: 1,
            failed: 1,
            failures: vec!["deliberately_false: boom".into()],
            output: "[info] MARKER\n".into(),
        };
        let request = tested_request(vec!["a".into(), "b".into()]);
        // Off by default (design 30 D9): nothing runs.
        assert!(!GateSwitches::default().tests_enabled());
        assert!(test_gate(failing.clone(), false, false).check(&request).is_ok());

        let rejection = test_gate(failing.clone(), true, false).check(&request).unwrap_err();
        assert_eq!(rejection.gate, "tests");
        assert_eq!(rejection.reason, "unit tests failed 1/2 [deliberately_false: boom]");

        let captured = test_gate(failing, true, true).check(&request).unwrap_err();
        assert_eq!(
            captured.reason,
            "unit tests failed 1/2 [deliberately_false: boom]\n--- test output ---\n[info] MARKER\n"
        );

        let green = UnitTestReport { succeeded: 2, ..UnitTestReport::default() };
        assert!(test_gate(green, true, true).check(&request).is_ok());
        // Protean `green()` also needs something to have passed.
        let nothing = test_gate(UnitTestReport::default(), true, false).check(&request).unwrap_err();
        assert_eq!(nothing.reason, "unit tests failed 0/0 []");

        let untested = test_gate(UnitTestReport::default(), true, false)
            .check(&tested_request(Vec::new()))
            .unwrap_err();
        assert_eq!(untested.reason, "unit tests are required (tests must be bundled)");
    }
    use ed25519_dalek::SigningKey;
    use protrus_artifact::{
        ArtifactBundle, FsArtifactRepository, ManifestV1, MemoryArtifactRepository, Route,
    };
    use protrus_core::{GenerationId, Revision, RuntimeError};
    use protrus_runtime_wasm::{SharedWasmBackend, WasmArtifact, WasmBackend};
    use protrus_store_fs::{FsAuditSink, FsModuleStore};
    use std::{
        path::PathBuf,
        sync::{
            Mutex,
            atomic::{AtomicU64, Ordering},
        },
    };

    static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

    fn persistent_test_root() -> PathBuf {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "protrus-gate-persistence-test-{}-{sequence}",
            std::process::id()
        ))
    }
    #[derive(Clone, Default)]
    struct MemoryStore(Arc<Mutex<BTreeMap<ModuleId, ModuleRecord>>>);
    impl ModuleStore for MemoryStore {
        type Error = std::convert::Infallible;
        fn save(&self, r: &ModuleRecord) -> Result<(), Self::Error> {
            self.0
                .lock()
                .unwrap()
                .insert(r.module_id.clone(), r.clone());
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
    impl MemoryStore {
        fn record(&self, id: &ModuleId) -> Option<ModuleRecord> {
            self.0.lock().unwrap().get(id).cloned()
        }
    }
    #[derive(Default)]
    struct Backend {
        fail_verify: bool,
    }
    impl RuntimeBackend for Backend {
        fn prepare(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn verify(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            if self.fail_verify {
                Err(RuntimeError {
                    phase: "verify",
                    message: "fixture".into(),
                })
            } else {
                Ok(())
            }
        }
        fn activate(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn drain_and_stop(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
    }
    struct CountingBackend {
        stops: Arc<Mutex<u32>>,
    }
    struct FailingStopBackend;
    impl RuntimeBackend for FailingStopBackend {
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
            Err(RuntimeError {
                phase: "stop",
                message: "fixture".into(),
            })
        }
    }
    impl RuntimeBackend for CountingBackend {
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
            *self.stops.lock().unwrap() += 1;
            Ok(())
        }
    }
    struct SelectiveBackend {
        failing_module: ModuleId,
    }
    struct FailsOnceStopBackend(Mutex<bool>);
    impl RuntimeBackend for FailsOnceStopBackend {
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
            let mut failed = self.0.lock().unwrap();
            if !*failed {
                *failed = true;
                Err(RuntimeError {
                    phase: "stop",
                    message: "fixture".into(),
                })
            } else {
                Ok(())
            }
        }
    }
    struct ArtifactSelectiveBackend;
    struct GenerationSelectiveBackend {
        rejected: Arc<Mutex<Option<GenerationId>>>,
    }
    impl RuntimeBackend for GenerationSelectiveBackend {
        fn prepare(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
            if self
                .rejected
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|generation| record.dependency_generations.contains(generation))
            {
                return Err(RuntimeError {
                    phase: "verify",
                    message: "dependent gate rejected generation".into(),
                });
            }
            Ok(())
        }
        fn activate(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn drain_and_stop(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
    }
    impl RuntimeBackend for ArtifactSelectiveBackend {
        fn prepare(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
            if record.artifact_digest == "sha256:2" {
                Err(RuntimeError {
                    phase: "verify",
                    message: "fixture".into(),
                })
            } else {
                Ok(())
            }
        }
        fn activate(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn drain_and_stop(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
    }
    struct MutatingBackend {
        store: MemoryStore,
        mutate_on_verify: Mutex<bool>,
    }
    impl MutatingBackend {
        fn supersede_next_candidate(&self) {
            *self.mutate_on_verify.lock().unwrap() = true;
        }
    }
    impl RuntimeBackend for MutatingBackend {
        fn prepare(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
            let mut mutate = self.mutate_on_verify.lock().unwrap();
            if *mutate {
                *mutate = false;
                let mut external = record.clone();
                external.revision = Revision(99);
                external.artifact_digest = "sha256:external".into();
                external.observed_state = ObservedState::Active;
                self.store.save(&external).unwrap();
            }
            Ok(())
        }
        fn activate(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn drain_and_stop(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
    }
    struct OrderingBackend {
        prepared: Arc<Mutex<Vec<ModuleId>>>,
    }
    impl RuntimeBackend for OrderingBackend {
        fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
            self.prepared.lock().unwrap().push(record.module_id.clone());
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
    struct EventBackend {
        events: Arc<Mutex<Vec<&'static str>>>,
    }
    impl RuntimeBackend for EventBackend {
        fn prepare(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            self.events.lock().unwrap().push("prepare");
            Ok(())
        }
        fn verify(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            self.events.lock().unwrap().push("verify");
            Ok(())
        }
        fn activate(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            self.events.lock().unwrap().push("activate");
            Ok(())
        }
        fn drain_and_stop(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            self.events.lock().unwrap().push("stop");
            Ok(())
        }
    }
    struct RecordingDataPlane {
        events: Arc<Mutex<Vec<String>>>,
    }
    impl DataPlaneActivation for RecordingDataPlane {
        fn activate(&self, record: &ModuleRecord, _: &SignedArtifact) -> Result<(), String> {
            self.events
                .lock()
                .unwrap()
                .push(format!("activate:{}", record.revision.0));
            Ok(())
        }
        fn deactivate(&self, record: &ModuleRecord) {
            self.events
                .lock()
                .unwrap()
                .push(format!("deactivate:{}", record.revision.0));
        }
    }
    struct RejectingGate;
    impl Gate for RejectingGate {
        fn name(&self) -> &'static str {
            "reject"
        }
        fn check(&self, _: &DeployRequest) -> Result<(), GateRejection> {
            Err(GateRejection {
                gate: self.name(),
                reason: "fixture".into(),
            })
        }
    }
    impl RuntimeBackend for SelectiveBackend {
        fn prepare(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
            if record.module_id == self.failing_module {
                Err(RuntimeError {
                    phase: "verify",
                    message: "fixture".into(),
                })
            } else {
                Ok(())
            }
        }
        fn activate(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn drain_and_stop(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
    }
    fn request(key: &str, revision: u64, path: &str) -> DeployRequest {
        let id = ModuleId::parse("hello").unwrap();
        DeployRequest {
            idempotency_key: key.into(),
            expected_revision: None,
            record: ModuleRecord {
                module_id: id,
                revision: Revision(revision),
                scope: None,
                artifact_digest: format!("sha256:{revision}"),
                dependency_generations: vec![],
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: DesiredState::Active,
                observed_state: ObservedState::Absent,
            },
            routes: vec![RouteKey::parse("GET", path).unwrap()],
            signed_artifact: None,
        }
    }
    fn signed_request(
        key: &str,
        revision: u64,
        path: &str,
        capabilities: Vec<&str>,
        signing_key: &SigningKey,
    ) -> DeployRequest {
        let mut request = request(key, revision, path);
        let bundle = ArtifactBundle {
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
                id: request.record.module_id.clone(),
                version: format!("{revision}.0.0"),
                component_abi_version: 1,
                scope: None,
                routes: vec![Route {
                    method: "GET".into(),
                    path: path.into(),
                }],
                capabilities: capabilities.into_iter().map(str::to_owned).collect(),
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), b"wasm".to_vec())]),
        };
        let signed = SignedArtifact::sign(bundle, "release", signing_key).unwrap();
        request.record.artifact_digest = signed.bundle.digest().unwrap().0;
        request.signed_artifact = Some(signed);
        request
    }
    struct PooledBackend;
    impl RuntimeBackend for PooledBackend {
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
        fn runtime_id(&self, _: &ModuleRecord) -> Option<String> {
            Some("worker-1".into())
        }
        fn isolation_mode(&self) -> &'static str {
            "worker"
        }
        fn runtimes(&self) -> Vec<protrus_core::RuntimeInfo> {
            let runtime = |id: &str, state| protrus_core::RuntimeInfo {
                runtime_id: id.into(),
                mode: "worker".into(),
                scope: Some("orders".into()),
                state,
                since_epoch_ms: 1,
                module_ids: vec!["stale".into()],
            };
            vec![
                runtime("worker-1", protrus_core::RuntimeState::Live),
                runtime("worker-0", protrus_core::RuntimeState::Retiring),
            ]
        }
    }

    /// A signed request whose manifest names `mode` and `scope`, re-signed so the digest holds.
    fn mode_request(
        key: &str,
        revision: u64,
        mode: Option<&str>,
        scope: Option<&str>,
    ) -> DeployRequest {
        let signing_key = SigningKey::from_bytes(&[5; 32]);
        let mut request = signed_request(key, revision, "/mode", vec![], &signing_key);
        let mut bundle = request.signed_artifact.take().unwrap().bundle;
        bundle.manifest.isolation_mode = mode.map(str::to_owned);
        bundle.manifest.scope = scope.map(str::to_owned);
        let signed = SignedArtifact::sign(bundle, "release", &signing_key).unwrap();
        request.record.artifact_digest = signed.bundle.digest().unwrap().0;
        request.signed_artifact = Some(signed);
        request
    }
    /// Records the routed mode each prepare sees, as a mode-routing backend reads it.
    struct ModeBackend {
        modes: Arc<protrus_core::IsolationModes>,
        prepared: Arc<Mutex<Vec<String>>>,
        fail_verify: bool,
    }
    impl RuntimeBackend for ModeBackend {
        fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
            self.prepared
                .lock()
                .unwrap()
                .push(self.modes.mode_of(&record.module_id).unwrap_or_default());
            Ok(())
        }
        fn verify(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            if self.fail_verify {
                return Err(RuntimeError { phase: "verify", message: "fixture".into() });
            }
            Ok(())
        }
        fn activate(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
        fn drain_and_stop(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
            Ok(())
        }
    }
    type ModeService = DeploymentService<MemoryStore, ModeBackend>;
    fn mixed_service(
        fail_verify: bool,
    ) -> (ModeService, Arc<protrus_core::IsolationModes>, Arc<Mutex<Vec<String>>>) {
        let modes = Arc::new(
            protrus_core::IsolationModes::new(["in-process", "worker"], "worker").unwrap(),
        );
        let prepared = Arc::new(Mutex::new(Vec::new()));
        let service = DeploymentService::new(
            MemoryStore::default(),
            ModeBackend {
                modes: modes.clone(),
                prepared: prepared.clone(),
                fail_verify,
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        )
        .with_isolation_modes(modes.clone());
        (service, modes, prepared)
    }

    #[test]
    fn each_module_runs_under_its_manifest_mode_or_the_live_default() {
        let (service, modes, prepared) = mixed_service(false);
        let hello = ModuleId::parse("hello").unwrap();
        service.deploy(mode_request("default", 1, None, None)).unwrap();
        assert_eq!(*prepared.lock().unwrap(), ["worker"]);
        let record = service.module_record(&hello).unwrap().unwrap();
        assert_eq!(service.isolation_mode_of(&record), "worker");

        // isolation.mode is FUTURE: the deployed module keeps its mode, and an update that
        // resolves to the new default is Protean's mode change, refused before any work.
        modes.set_default("in-process");
        let refused = service.deploy(mode_request("update", 2, None, None)).unwrap_err();
        assert!(matches!(refused, DeploymentError::Conflict(_)), "{refused}");
        assert_eq!(
            refused.to_string(),
            "cannot change the isolation mode of module 'hello' via update (worker -> in-process); uninstall and install to change the mode"
        );
        assert_eq!(prepared.lock().unwrap().len(), 1);
        assert_eq!(modes.mode_of(&hello).as_deref(), Some("worker"));

        // The server's own redeploys keep the mode the module runs under.
        service.rollback(mode_request("rollback", 2, None, None)).unwrap();
        assert_eq!(*prepared.lock().unwrap(), ["worker", "worker"]);

        // Uninstall frees the id; the next install resolves afresh.
        service.uninstall(&hello).unwrap();
        assert_eq!(modes.mode_of(&hello), None);
        service.deploy(mode_request("again", 3, None, None)).unwrap();
        assert_eq!(*prepared.lock().unwrap(), ["worker", "worker", "in-process"]);
    }

    #[test]
    fn a_mode_the_host_does_not_serve_and_a_failed_install_leave_no_mode_behind() {
        let (service, modes, prepared) = mixed_service(false);
        let hello = ModuleId::parse("hello").unwrap();
        let refused = service
            .deploy(mode_request("container", 1, Some("container"), None))
            .unwrap_err();
        assert_eq!(
            refused.to_string(),
            "unknown isolation mode: container (available: [in-process, worker])"
        );
        assert!(prepared.lock().unwrap().is_empty());
        assert_eq!(modes.mode_of(&hello), None);

        let (failing, modes, _) = mixed_service(true);
        assert!(failing.deploy(mode_request("broken", 1, Some("in-process"), None)).is_err());
        assert_eq!(modes.mode_of(&hello), None);
    }

    #[test]
    fn an_in_process_module_with_a_scope_is_refused_while_auto_provision_is_on() {
        let (service, _, _) = mixed_service(false);
        let service = service.with_auto_provision(Arc::new(|| true));
        let refused = service
            .deploy(mode_request("scoped", 1, Some("in-process"), Some("tenant-a")))
            .unwrap_err();
        assert_eq!(
            refused.to_string(),
            "module 'hello' declares scope 'tenant-a' but is routed to in-process isolation, which cannot bind to a per-scope database — deploy it with worker or container isolation (isolation.mode / the module's isolation_mode)"
        );
        // A worker module keeps its scope; with auto-provision off the scope is inert.
        service.deploy(mode_request("worker", 1, Some("worker"), Some("tenant-a"))).unwrap();
        let (lenient, _, _) = mixed_service(false);
        lenient
            .with_auto_provision(Arc::new(|| false))
            .deploy(mode_request("inert", 1, Some("in-process"), Some("tenant-a")))
            .unwrap();
    }

    #[test]
    fn a_module_that_needs_host_services_runs_where_protean_supports_it() {
        let bridged = |key: &str, mode: &str, services: &[&str]| {
            let signing_key = SigningKey::from_bytes(&[5; 32]);
            let mut request = mode_request(key, 1, Some(mode), None);
            let mut bundle = request.signed_artifact.take().unwrap().bundle;
            bundle.manifest.bridged_services = services.iter().map(|s| (*s).into()).collect();
            let signed = SignedArtifact::sign(bundle, "release", &signing_key).unwrap();
            request.record.artifact_digest = signed.bundle.digest().unwrap().0;
            request.signed_artifact = Some(signed);
            request
        };
        let modes = Arc::new(
            protrus_core::IsolationModes::new(["in-process", "container"], "container").unwrap(),
        );
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        )
        .with_isolation_modes(modes)
        .with_rpc_bridge(true);
        // Protean's container track never supports shared beans, bridge or not.
        assert_eq!(
            service.deploy(bridged("container", "container", &["echo@1"])).unwrap_err().to_string(),
            "isolation mode 'container' does not support module 'hello' (e.g. shared-bean dependency). Deployment rejected."
        );
        assert!(matches!(
            service.deploy(bridged("malformed", "in-process", &["echo"])).unwrap_err(),
            DeploymentError::InvalidState(_)
        ));
        service.deploy(bridged("in-process", "in-process", &["echo@1"])).unwrap();
        let record = service.module_record(&ModuleId::parse("hello").unwrap()).unwrap().unwrap();
        assert_eq!(service.bridged_services(&record), ["echo@1"]);
    }

    #[test]
    fn library_modules_run_in_process_only_on_a_host_that_mixes_modes() {
        let (service, _, _) = mixed_service(false);
        let service = service.with_libraries();
        let library = |key: &str, mode: &str| {
            let signing_key = SigningKey::from_bytes(&[5; 32]);
            let mut request = mode_request(key, 1, Some(mode), None);
            request.routes.clear();
            let mut bundle = request.signed_artifact.take().unwrap().bundle;
            bundle.manifest.routes.clear();
            bundle.manifest.module_kind = Some(protrus_artifact::LIBRARY_KIND.into());
            let signed = SignedArtifact::sign(bundle, "release", &signing_key).unwrap();
            request.record.artifact_digest = signed.bundle.digest().unwrap().0;
            request.signed_artifact = Some(signed);
            request
        };
        let refused = service.deploy(library("worker-lib", "worker")).unwrap_err();
        assert_eq!(
            refused.to_string(),
            "LIBRARY modules run on in-process isolation (design 01 §6); module 'hello' is routed to worker (pin isolation_mode: in-process)"
        );
        service.deploy(library("in-process-lib", "in-process")).unwrap();
    }

    #[test]
    fn a_signed_deployment_serves_only_the_routes_its_manifest_signs() {
        let signing_key = SigningKey::from_bytes(&[9; 32]);
        let router = Arc::new(RouteRegistry::default());
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            router.clone(),
            GatePipeline::default(),
        );
        // The envelope names a route the signature does not cover.
        let mut extra = signed_request("extra", 1, "/signed", vec![], &signing_key);
        extra.routes.push(RouteKey::parse("POST", "/admin").unwrap());
        assert_eq!(
            service.deploy(extra).unwrap_err().to_string(),
            "invalid lifecycle operation: deployment routes must match the signed manifest routes"
        );
        // Or swaps the signed route for another.
        let mut swapped = signed_request("swapped", 1, "/signed", vec![], &signing_key);
        swapped.routes = vec![RouteKey::parse("GET", "/elsewhere").unwrap()];
        assert!(service.deploy(swapped).is_err());
        assert!(router.resolve(&RouteKey::parse("GET", "/elsewhere").unwrap()).is_none());
        // The signed set deploys.
        service
            .deploy(signed_request("signed", 1, "/signed", vec![], &signing_key))
            .unwrap();
        assert!(router.resolve(&RouteKey::parse("GET", "/signed").unwrap()).is_some());
    }

    #[test]
    fn library_modules_and_uses_need_a_deployment_that_serves_them() {
        let signing_key = SigningKey::from_bytes(&[3; 32]);
        let service = DeploymentService::new(
            MemoryStore::default(),
            PooledBackend,
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        let mut library = signed_request("library", 1, "/unused", vec![], &signing_key);
        library.routes.clear();
        if let Some(signed) = library.signed_artifact.as_mut() {
            signed.bundle.manifest.module_kind = Some(protrus_artifact::LIBRARY_KIND.into());
            signed.bundle.manifest.routes.clear();
        }
        let refused = service.deploy(library).unwrap_err();
        assert!(matches!(refused, DeploymentError::Conflict(_)), "{refused}");
        assert!(refused.to_string().contains("in-process (async-wasm) topology"), "{refused}");

        let mut consumer = signed_request("consumer", 1, "/shop", vec![], &signing_key);
        if let Some(signed) = consumer.signed_artifact.as_mut() {
            signed.bundle.manifest.uses = vec!["library".into()];
        }
        assert!(matches!(service.deploy(consumer).unwrap_err(), DeploymentError::Conflict(_)));

        // With libraries on, the same consumer gets Protean's resolveParentTier message.
        let service = DeploymentService::new(
            MemoryStore::default(),
            PooledBackend,
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        )
        .with_libraries();
        let mut consumer = signed_request("consumer", 1, "/shop", vec![], &signing_key);
        if let Some(signed) = consumer.signed_artifact.as_mut() {
            signed.bundle.manifest.uses = vec!["library".into()];
        }
        assert_eq!(
            service.deploy(consumer).unwrap_err().to_string(),
            "module uses library 'library', which is not an active library module (deploy it first)"
        );
    }

    #[test]
    fn runtimes_report_main_and_backend_runtimes_with_membership_by_runtime_id() {
        let service = DeploymentService::new(
            MemoryStore::default(),
            PooledBackend,
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        assert_eq!(service.isolation_mode(), "worker");
        service.deploy(request("one", 1, "/hello")).unwrap();

        let runtimes = service.runtimes().unwrap();
        let summary: Vec<_> = runtimes
            .iter()
            .map(|runtime| (runtime.runtime_id.as_str(), runtime.module_ids.clone()))
            .collect();
        // `main` is always listed; membership replaces whatever the backend reported.
        assert_eq!(
            summary,
            [
                ("main", vec![]),
                ("worker-1", vec!["hello".to_owned()]),
                ("worker-0", vec![]),
            ]
        );
        assert_eq!(runtimes[0].mode, protrus_core::IN_PROCESS_MODE);
        assert_eq!(runtimes[0].scope, None);
        assert!(runtimes[0].since_epoch_ms > 0);
        assert_eq!(runtimes[2].state, protrus_core::RuntimeState::Retiring);
    }

    #[test]
    fn failed_candidate_keeps_old_route() {
        let router = Arc::new(RouteRegistry::default());
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            router.clone(),
            GatePipeline::default(),
        );
        service.deploy(request("one", 1, "/old")).unwrap();
        let failing = DeploymentService::new(
            MemoryStore::default(),
            Backend { fail_verify: true },
            router.clone(),
            GatePipeline::default(),
        );
        assert!(failing.deploy(request("two", 2, "/new")).is_err());
        assert_eq!(
            router
                .resolve(&RouteKey::parse("GET", "/old").unwrap())
                .unwrap()
                .revision
                .0,
            1
        );
        assert!(
            router
                .resolve(&RouteKey::parse("GET", "/new").unwrap())
                .is_none()
        );
    }
    #[test]
    fn signature_and_capability_gates_allow_a_trusted_candidate() {
        let signing_key = SigningKey::from_bytes(&[8; 32]);
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::new(vec![
                Arc::new(SignatureGate::new(BTreeMap::from([(
                    "release".into(),
                    signing_key.verifying_key(),
                )]))),
                Arc::new(CapabilityPolicyGate::new(["net.read".into()])),
            ]),
        );
        let deploy = signed_request("signed", 1, "/signed", vec!["net.read"], &signing_key);
        assert_eq!(
            service.deploy(deploy).unwrap().disposition,
            DeploymentDisposition::Activated
        );
    }
    #[test]
    fn the_gate_switches_are_read_at_each_deploy() {
        let signing_key = SigningKey::from_bytes(&[8; 32]);
        let switches = Arc::new(GateSwitches::default());
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::new(vec![
                Arc::new(SignatureGate::with_switches(
                    BTreeMap::from([("release".into(), signing_key.verifying_key())]),
                    switches.clone(),
                )),
                Arc::new(CapabilityPolicyGate::new(["net.read".into()]).following(switches.clone())),
            ]),
        );
        let unsigned = |id: &str, route: &str, capabilities: Vec<&str>| {
            let mut request = signed_request(id, 1, route, capabilities, &signing_key);
            let signed = request.signed_artifact.as_mut().unwrap();
            signed.signer_key_id.clear();
            signed.signature.clear();
            request
        };
        let rejected_by = |request: DeployRequest| match service.deploy(request) {
            Err(DeploymentError::Gate(rejection)) => (rejection.gate, rejection.reason),
            other => panic!("expected a gate rejection, got {other:?}"),
        };

        // Both gates are on by default.
        assert_eq!(
            rejected_by(unsigned("plain", "/plain", vec![])),
            (
                "signature",
                "signature missing (signerKeyId/signature required) — module hello".into()
            )
        );
        assert_eq!(
            rejected_by(signed_request("wide", 1, "/wide", vec!["fs.write"], &signing_key)).0,
            "policy"
        );

        // `gate.signature.required=false` admits an unsigned artifact, but a signature that is
        // present is still verified (design 03 §4).
        switches.set_signature_required(false);
        assert_eq!(
            service.deploy(unsigned("plain", "/plain", vec![])).unwrap().disposition,
            DeploymentDisposition::Activated
        );
        let mut forged = signed_request("forged", 1, "/forged", vec![], &signing_key);
        forged.signed_artifact.as_mut().unwrap().signature = vec![0; 64];
        assert_eq!(rejected_by(forged).0, "signature");
        let mut stranger = signed_request("stranger", 1, "/stranger", vec![], &signing_key);
        stranger.signed_artifact.as_mut().unwrap().signer_key_id = "unknown".into();
        assert_eq!(
            rejected_by(stranger),
            ("signature", "untrusted signer unknown".into())
        );

        // `gate.review-enabled=false` skips the capability policy.
        switches.set_review_enabled(false);
        let mut wide = signed_request("wide-again", 2, "/wide", vec!["fs.write"], &signing_key);
        wide.expected_revision = Some(Revision(1));
        assert_eq!(
            service.deploy(wide).unwrap().disposition,
            DeploymentDisposition::Activated
        );
    }
    #[test]
    fn configured_signers_join_the_bootstrap_signers_live() {
        let release = SigningKey::from_bytes(&[8; 32]);
        let rotated = SigningKey::from_bytes(&[9; 32]);
        let trust = Arc::new(TrustStore::new(BTreeMap::from([(
            "release".into(),
            release.verifying_key(),
        )])));
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::new(vec![Arc::new(SignatureGate::with_trust(
                trust.clone(),
                Arc::default(),
            ))]),
        );
        let signed_by = |id: &str, revision: u64, key: &SigningKey, key_id: &str| {
            let mut request = signed_request(id, revision, &format!("/{id}"), vec![], key);
            let bundle = request.signed_artifact.take().unwrap().bundle;
            request.signed_artifact = Some(SignedArtifact::sign(bundle, key_id, key).unwrap());
            request
        };
        assert!(matches!(
            service.deploy(signed_by("rotated", 1, &rotated, "rotated")),
            Err(DeploymentError::Gate(rejection)) if rejection.reason == "untrusted signer rotated"
        ));
        trust.set_configured(BTreeMap::from([("rotated".into(), rotated.verifying_key())]));
        let mut retry = signed_by("rotated", 1, &rotated, "rotated");
        retry.idempotency_key = "rotated-retry".into();
        assert!(service.deploy(retry).is_ok());
        // A configured key cannot replace a bootstrap signer.
        trust.set_configured(BTreeMap::from([("release".into(), rotated.verifying_key())]));
        assert!(matches!(
            service.deploy(signed_by("other", 1, &rotated, "release")),
            Err(DeploymentError::Gate(rejection)) if rejection.gate == "signature"
        ));
        assert_eq!(trust.key("release"), Some(release.verifying_key()));
    }
    #[test]
    fn candidate_is_superseded_without_overwriting_a_newer_record() {
        let store = MemoryStore::default();
        let backend = MutatingBackend {
            store: store.clone(),
            mutate_on_verify: Mutex::new(false),
        };
        let router = Arc::new(RouteRegistry::default());
        let service = DeploymentService::new(
            store.clone(),
            backend,
            router.clone(),
            GatePipeline::default(),
        );
        service.deploy(request("first", 1, "/fenced")).unwrap();
        service.backend.supersede_next_candidate();
        let mut candidate = request("candidate", 2, "/fenced");
        candidate.expected_revision = Some(Revision(1));

        assert_eq!(service.deploy(candidate), Err(DeploymentError::Superseded));
        let stored = store.record(&ModuleId::parse("hello").unwrap()).unwrap();
        assert_eq!(stored.revision, Revision(99));
        assert_eq!(stored.artifact_digest, "sha256:external");
        assert_eq!(
            router
                .resolve(&RouteKey::parse("GET", "/fenced").unwrap())
                .unwrap()
                .revision,
            Revision(1)
        );
    }
    #[test]
    fn capability_policy_rejects_before_routing() {
        let signing_key = SigningKey::from_bytes(&[6; 32]);
        let router = Arc::new(RouteRegistry::default());
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            router.clone(),
            GatePipeline::new(vec![
                Arc::new(SignatureGate::new(BTreeMap::from([(
                    "release".into(),
                    signing_key.verifying_key(),
                )]))),
                Arc::new(CapabilityPolicyGate::new(Vec::new())),
            ]),
        );
        let deploy = signed_request("forbidden", 1, "/forbidden", vec!["db.query"], &signing_key);
        assert!(matches!(
            service.deploy(deploy),
            Err(DeploymentError::Gate(_))
        ));
        assert!(
            router
                .resolve(&RouteKey::parse("GET", "/forbidden").unwrap())
                .is_none()
        );
        assert!(service.audit().iter().any(|event| {
            event
                .outcome
                .starts_with("gate_rejected:policy:capability db.query is not allowed")
        }));
    }
    #[test]
    fn capability_policy_enforces_manifest_quota_and_unique_declarations() {
        let signing_key = SigningKey::from_bytes(&[4; 32]);
        let gate = CapabilityPolicyGate::with_max_capabilities(
            ["config.read".into(), "observe.write".into()],
            1,
        );
        let over_limit = signed_request(
            "quota",
            1,
            "/quota",
            vec!["config.read", "observe.write"],
            &signing_key,
        );
        assert!(
            gate.check(&over_limit)
                .unwrap_err()
                .reason
                .contains("count 2")
        );
        let duplicate = signed_request(
            "duplicate",
            1,
            "/duplicate",
            vec!["config.read", "config.read"],
            &signing_key,
        );
        let gate = CapabilityPolicyGate::with_max_capabilities(["config.read".into()], 2);
        assert!(
            gate.check(&duplicate)
                .unwrap_err()
                .reason
                .contains("more than once")
        );
    }
    #[test]
    fn failed_replacement_keeps_the_observed_binding_with_a_sticky_reason() {
        let router = Arc::new(RouteRegistry::default());
        let service = DeploymentService::new(
            MemoryStore::default(),
            ArtifactSelectiveBackend,
            router.clone(),
            GatePipeline::default(),
        );
        service.deploy(request("first", 1, "/sticky")).unwrap();
        assert!(matches!(
            service.deploy(request("replacement", 2, "/sticky")),
            Err(DeploymentError::Runtime(_))
        ));

        let stored = service
            .store
            .record(&ModuleId::parse("hello").unwrap())
            .unwrap();
        assert_eq!(stored.observed_state, ObservedState::Active);
        assert_eq!(stored.observed_binding.unwrap().artifact_digest, "sha256:1");
        assert!(stored.sticky_reason.unwrap().contains("verify"));
        assert_eq!(
            router
                .resolve(&RouteKey::parse("GET", "/sticky").unwrap())
                .unwrap()
                .revision,
            Revision(1)
        );
        let audit = service.audit().pop().unwrap();
        assert_eq!(audit.artifact_digest, "sha256:1");
        assert_eq!(audit.observed_state, ObservedState::Active);
        assert_eq!(audit.observed_binding.unwrap().artifact_digest, "sha256:1");
        assert!(audit.sticky_reason.unwrap().contains("verify"));
    }
    #[test]
    fn pending_is_never_routed_and_key_is_idempotent() {
        let router = Arc::new(RouteRegistry::default());
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            router.clone(),
            GatePipeline::default(),
        );
        let req = request("once", 1, "/x");
        service.set_approval_required(true);
        assert_eq!(
            service.deploy(req.clone()).unwrap().disposition,
            DeploymentDisposition::PendingApproval
        );
        assert!(router.resolve(&req.routes[0]).is_none());
        assert_eq!(
            service.deploy(req).unwrap().disposition,
            DeploymentDisposition::Duplicate
        );
    }
    #[test]
    fn approval_cannot_replace_the_pending_artifact_or_dependencies() {
        let registry = Arc::new(DependencyRegistry::default());
        let expected_generation = GenerationId("sha256:approved-library".into());
        registry.publish(expected_generation.clone());
        let service = DeploymentService::new_with_dependencies(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            registry,
        );
        let mut pending = request("pending-artifact", 1, "/approved");
        service.set_approval_required(true);
        pending.record.dependency_generations = vec![expected_generation];
        let module_id = pending.record.module_id.clone();
        service.deploy(pending.clone()).unwrap();

        let mut altered = pending;
        altered.idempotency_key = "approve-altered".into();
        altered.record.artifact_digest = "sha256:unapproved".into();
        altered.record.dependency_generations = vec![];
        altered.routes = vec![RouteKey::parse("GET", "/unapproved").unwrap()];
        assert!(matches!(
            service.approve(altered),
            Err(DeploymentError::InvalidState(_))
        ));
        let stored = service.store.record(&module_id).unwrap();
        assert_eq!(stored.desired_state, DesiredState::PendingApproval);
        assert_eq!(
            stored.routes,
            vec![RouteSpec {
                method: "GET".into(),
                path: "/approved".into(),
            }]
        );
        assert!(service.router().snapshot().is_empty());
    }
    #[test]
    fn approval_activates_the_pending_record_and_is_idempotent() {
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        let pending = request("deploy-pending", 1, "/approved");
        service.set_approval_required(true);
        service.deploy(pending.clone()).unwrap();

        let mut approval = pending;
        approval.idempotency_key = "approve-pending".into();
        assert_eq!(
            service.approve(approval.clone()).unwrap().disposition,
            DeploymentDisposition::Activated
        );
        assert_eq!(
            service.approve(approval).unwrap().disposition,
            DeploymentDisposition::Duplicate
        );
        assert_eq!(
            service
                .router()
                .resolve(&RouteKey::parse("GET", "/approved").unwrap())
                .unwrap()
                .revision,
            Revision(1)
        );
    }
    type ProbeAnswer = dyn Fn(&ModuleRecord, &str) -> Result<ProbeResponse, String> + Send + Sync;
    /// Answers verification requests by revision and path, counting them.
    struct ScriptedProbe {
        answer: Box<ProbeAnswer>,
        calls: std::sync::atomic::AtomicU64,
    }
    impl ScriptedProbe {
        fn new(
            answer: impl Fn(&ModuleRecord, &str) -> Result<ProbeResponse, String> + Send + Sync + 'static,
        ) -> Self {
            Self { answer: Box::new(answer), calls: Default::default() }
        }
    }
    impl CandidateProbe for ScriptedProbe {
        fn send(&self, record: &ModuleRecord, _: &str, path: &str) -> Result<ProbeResponse, String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            (self.answer)(record, path)
        }
    }
    fn ok(body: &str) -> Result<ProbeResponse, String> {
        Ok(ProbeResponse { status: 200, body: body.into() })
    }
    fn plan(integration: &[(&str, u16, Option<&str>)]) -> protrus_artifact::VerificationPlan {
        protrus_artifact::VerificationPlan {
            integration: Some(
                integration
                    .iter()
                    .map(|(path, status, body)| protrus_artifact::VerificationProbe {
                        method: None,
                        path: (*path).into(),
                        expected_status: *status,
                        body_contains: body.map(str::to_owned),
                    })
                    .collect(),
            ),
            ..Default::default()
        }
    }
    fn reason(result: Result<(), GateRejection>) -> String {
        let rejection = result.unwrap_err();
        assert_eq!(rejection.gate, "verification");
        rejection.reason
    }

    #[test]
    fn a_verification_plan_runs_protean_checks_with_protean_messages() {
        let record = request("plan", 1, "/v").record;
        let probe = ScriptedProbe::new(|_, path| match path {
            "/v" => ok("vok"),
            "/down" => Err("connection refused".into()),
            "/slow" => {
                std::thread::sleep(std::time::Duration::from_millis(15));
                ok("slow")
            }
            _ => Ok(ProbeResponse { status: 404, body: String::new() }),
        });
        let mut passing = plan(&[("/v", 200, Some("vok"))]);
        passing.load_path = Some("/v".into());
        passing.concurrency = Some(2);
        passing.requests_per_thread = Some(3);
        passing.max_avg_latency_ms = Some(2_000);
        passing.max_heap_growth_bytes = Some(200_000_000);
        run_verification_plan(Some(&probe), &record, &passing).unwrap();
        assert_eq!(probe.calls.load(Ordering::SeqCst), 1 + 2 * 3);

        assert_eq!(
            reason(run_verification_plan(None, &record, &passing)),
            "server port not resolved (verification needs a live server environment)"
        );
        assert_eq!(
            reason(run_verification_plan(Some(&probe), &record, &plan(&[("/missing", 200, None)]))),
            "integration failed: GET /missing expected 200 actual 404"
        );
        assert_eq!(
            reason(run_verification_plan(Some(&probe), &record, &plan(&[("/v", 200, Some("nope"))]))),
            "integration failed: /v body does not contain 'nope'"
        );
        assert_eq!(
            reason(run_verification_plan(Some(&probe), &record, &plan(&[("/down", 200, None)]))),
            "request failed: /down - connection refused"
        );
        let load = |path: &str| protrus_artifact::VerificationPlan {
            load_path: Some(path.into()),
            concurrency: Some(2),
            requests_per_thread: Some(3),
            max_avg_latency_ms: Some(1),
            ..Default::default()
        };
        assert_eq!(
            reason(run_verification_plan(Some(&probe), &record, &load("/missing"))),
            "multi-request load failed: non-2xx responses 6/6"
        );
        let latency = reason(run_verification_plan(Some(&probe), &record, &load("/slow")));
        assert!(latency.starts_with("latency failed: avg ") && latency.ends_with("ms > 1ms"), "{latency}");
        // Without a load path or concurrency there is no load, as in Protean.
        let calls = probe.calls.load(Ordering::SeqCst);
        let mut idle = load("/missing");
        idle.concurrency = None;
        run_verification_plan(Some(&probe), &record, &idle).unwrap();
        assert_eq!(probe.calls.load(Ordering::SeqCst), calls);
    }

    #[test]
    fn memory_growth_over_the_limit_fails_verification() {
        let record = request("memory", 1, "/v").record;
        // Each request keeps 8 MiB the process touched, so resident memory grows.
        let probe = ScriptedProbe::new(|_, _| {
            std::mem::forget(vec![1u8; 8 << 20]);
            ok("")
        });
        let plan = protrus_artifact::VerificationPlan {
            load_path: Some("/v".into()),
            concurrency: Some(1),
            requests_per_thread: Some(4),
            max_heap_growth_bytes: Some(1),
            ..Default::default()
        };
        let reason = reason(run_verification_plan(Some(&probe), &record, &plan));
        assert!(reason.starts_with("memory failed: heap growth ") && reason.ends_with("B > 1B"), "{reason}");
    }

    #[test]
    fn a_failing_verification_plan_keeps_the_old_revision_serving() {
        let key = SigningKey::from_bytes(&[47; 32]);
        let router = Arc::new(RouteRegistry::default());
        let seen = router.clone();
        // Revision 2 fails; while it is probed, the route still serves revision 1.
        let probe = Arc::new(ScriptedProbe::new(move |record, _| {
            let serving = seen.resolve(&RouteKey::parse("GET", "/v").unwrap()).map(|target| target.revision);
            if record.revision == Revision(2) {
                assert_eq!(serving, Some(Revision(1)), "the candidate is not routed while probed");
                return Ok(ProbeResponse { status: 500, body: String::new() });
            }
            ok("vok")
        }));
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            router.clone(),
            GatePipeline::default(),
        )
        .with_candidate_probe(probe.clone());
        let with_plan = |key_name: &str, revision: u64| {
            let mut request = signed_request(key_name, revision, "/v", vec![], &key);
            let mut bundle = request.signed_artifact.take().unwrap().bundle;
            bundle.manifest.verification = Some(plan(&[("/v", 200, None)]));
            let signed = SignedArtifact::sign(bundle, "release", &key).unwrap();
            request.record.artifact_digest = signed.bundle.digest().unwrap().0;
            request.signed_artifact = Some(signed);
            request
        };
        service.deploy(with_plan("v1", 1)).unwrap();
        let mut update = with_plan("v2", 2);
        update.expected_revision = Some(Revision(1));
        let error = service.deploy(update).unwrap_err();
        assert_eq!(
            error,
            DeploymentError::Gate(GateRejection {
                gate: "verification",
                reason: "integration failed: GET /v expected 200 actual 500".into(),
            })
        );
        assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
        let serving = router.resolve(&RouteKey::parse("GET", "/v").unwrap()).unwrap();
        assert_eq!(serving.revision, Revision(1));
        let record = service.module_record(&ModuleId::parse("hello").unwrap()).unwrap().unwrap();
        assert_eq!(record.revision, Revision(1));
        assert!(record.sticky_reason.unwrap().contains("verification"));

        // Without a probe, a plan cannot run and the deploy is refused.
        let unprobed = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        assert!(matches!(
            unprobed.deploy(with_plan("unprobed", 1)),
            Err(DeploymentError::Gate(rejection)) if rejection.reason.starts_with("server port not resolved")
        ));
    }
    #[test]
    fn approval_promotes_without_rerunning_the_promotion_gates() {
        // Passes the deploy, then rejects everything, as a gate setting changed while pending.
        struct Closing(std::sync::atomic::AtomicBool);
        impl Gate for Closing {
            fn name(&self) -> &'static str {
                "policy"
            }
            fn check(&self, _: &DeployRequest) -> Result<(), GateRejection> {
                if self.0.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(GateRejection { gate: "policy", reason: "closed".into() });
                }
                Ok(())
            }
        }
        let gate = Arc::new(Closing(std::sync::atomic::AtomicBool::new(false)));
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::new(vec![gate.clone()]),
        );
        service.set_approval_required(true);
        let pending = request("deploy-gated", 1, "/gated");
        service.deploy(pending.clone()).unwrap();
        gate.0.store(true, std::sync::atomic::Ordering::SeqCst);

        let mut approval = pending;
        approval.idempotency_key = "approve-gated".into();
        assert_eq!(
            service.approve(approval).unwrap().disposition,
            DeploymentDisposition::Activated
        );
        // A deploy still meets the gate.
        assert!(matches!(
            service.deploy(request("deploy-closed", 2, "/gated")),
            Err(DeploymentError::Gate(_))
        ));
    }
    #[test]
    fn approval_policy_not_the_caller_decides_whether_an_install_waits() {
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        // Off by default: a caller asking for approval still gets an active install.
        let mut asks_for_approval = request("asks", 1, "/asks");
        asks_for_approval.record.desired_state = DesiredState::PendingApproval;
        assert_eq!(
            service.deploy(asks_for_approval).unwrap().disposition,
            DeploymentDisposition::Activated
        );

        // On: an install submitted as active is parked and not routed.
        service.set_approval_required(true);
        let mut bypass = request("bypass", 1, "/bypass");
        bypass.record.module_id = ModuleId::parse("bypass").unwrap();
        let outcome = service.deploy(bypass.clone()).unwrap();
        assert_eq!(outcome.disposition, DeploymentDisposition::PendingApproval);
        assert_eq!(outcome.record.desired_state, DesiredState::PendingApproval);
        assert!(
            service
                .router()
                .resolve(&RouteKey::parse("GET", "/bypass").unwrap())
                .is_none()
        );
    }
    #[test]
    fn approval_applies_to_installs_not_updates_of_an_active_module() {
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        service.deploy(request("v1", 1, "/updated")).unwrap();
        service.set_approval_required(true);
        let mut update = request("v2", 2, "/updated");
        update.expected_revision = Some(Revision(1));
        assert_eq!(
            service.deploy(update).unwrap().disposition,
            DeploymentDisposition::Activated
        );
        assert_eq!(
            service
                .router()
                .resolve(&RouteKey::parse("GET", "/updated").unwrap())
                .unwrap()
                .revision,
            Revision(2)
        );
        // Turning the gate off again applies to the next install (LIVE).
        service.set_approval_required(false);
        let mut install = request("fresh", 1, "/fresh");
        install.record.module_id = ModuleId::parse("fresh").unwrap();
        assert_eq!(
            service.deploy(install).unwrap().disposition,
            DeploymentDisposition::Activated
        );
    }
    #[test]
    fn duplicate_active_deploy_returns_the_observed_active_record() {
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        let deploy = request("active-duplicate", 1, "/active-duplicate");
        service.deploy(deploy.clone()).unwrap();

        let duplicate = service.deploy(deploy).unwrap();
        assert_eq!(duplicate.disposition, DeploymentDisposition::Duplicate);
        assert_eq!(duplicate.record.observed_state, ObservedState::Active);
        assert!(duplicate.record.observed_binding.is_some());
    }
    #[test]
    fn change_listeners_hear_each_successful_change_but_not_a_replay() {
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        let heard = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink = heard.clone();
        service.add_change_listener(Arc::new(move |id: &ModuleId| {
            sink.lock().unwrap().push(id.to_string())
        }));
        // A failing listener does not stop the next one or the operation.
        service.add_change_listener(Arc::new(|_: &ModuleId| panic!("listener failure")));
        let deploy = request("changes", 1, "/changes");
        let module_id = deploy.record.module_id.clone();
        service.deploy(deploy.clone()).unwrap();
        service.deploy(deploy).unwrap();
        service.uninstall(&module_id).unwrap();
        let pending = request("parked", 1, "/parked");
        service.set_approval_required(true);
        service.deploy(pending.clone()).unwrap();
        service.reject(&pending.record.module_id).unwrap();
        // deploy, uninstall, parked install, reject; the replayed deploy is not heard.
        assert_eq!(*heard.lock().unwrap(), ["hello"; 4]);
    }
    #[test]
    fn stored_reconcile_restores_only_desired_active_routes() {
        let store = MemoryStore::default();
        let first = DeploymentService::new(
            store.clone(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        first.deploy(request("active", 1, "/restore")).unwrap();
        let mut pending = request("pending", 2, "/not-restored");
        pending.record.module_id = ModuleId::parse("pending").unwrap();
        first.set_approval_required(true);
        first.deploy(pending).unwrap();
        drop(first);

        let restarted = DeploymentService::new(
            store,
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        let outcomes = restarted.reconcile_stored().unwrap();
        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].is_ok());
        assert!(
            restarted
                .router()
                .resolve(&RouteKey::parse("GET", "/restore").unwrap())
                .is_some()
        );
        assert!(
            restarted
                .router()
                .resolve(&RouteKey::parse("GET", "/not-restored").unwrap())
                .is_none()
        );
    }
    #[test]
    fn stored_reconcile_reloads_and_verifies_the_signed_artifact() {
        let signing_key = SigningKey::from_bytes(&[3; 32]);
        let store = MemoryStore::default();
        let dependencies = Arc::new(DependencyRegistry::default());
        let artifacts = Arc::new(MemoryArtifactRepository::default());
        let gates = || {
            GatePipeline::new(vec![Arc::new(SignatureGate::new(BTreeMap::from([(
                "release".into(),
                signing_key.verifying_key(),
            )])))])
        };
        let first = DeploymentService::new_with_dependencies_and_artifacts(
            store.clone(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            gates(),
            dependencies.clone(),
            artifacts.clone(),
        );
        first
            .deploy(signed_request(
                "signed-first",
                1,
                "/signed-reconcile",
                vec![],
                &signing_key,
            ))
            .unwrap();
        drop(first);

        let restarted = DeploymentService::new_with_dependencies_and_artifacts(
            store,
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            gates(),
            dependencies,
            artifacts,
        );
        let outcomes = restarted.reconcile_stored().unwrap();
        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].is_ok());
        assert!(
            restarted
                .router()
                .resolve(&RouteKey::parse("GET", "/signed-reconcile").unwrap())
                .is_some()
        );
    }
    #[test]
    fn restart_reconciles_signed_deployment_from_filesystem_repositories() {
        let root = persistent_test_root();
        let _ = std::fs::remove_dir_all(&root);
        let signing_key = SigningKey::from_bytes(&[4; 32]);
        let gates = || {
            GatePipeline::new(vec![Arc::new(SignatureGate::new(BTreeMap::from([(
                "release".into(),
                signing_key.verifying_key(),
            )])))])
        };
        let first = DeploymentService::new_with_dependencies_and_artifacts(
            FsModuleStore::new(root.join("state")),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            gates(),
            Arc::new(DependencyRegistry::default()),
            Arc::new(FsArtifactRepository::new(root.join("artifacts"))),
        );
        first
            .deploy(signed_request(
                "filesystem-first",
                1,
                "/filesystem-reconcile",
                vec![],
                &signing_key,
            ))
            .unwrap();
        drop(first);

        let restarted = DeploymentService::new_with_dependencies_and_artifacts(
            FsModuleStore::new(root.join("state")),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            gates(),
            Arc::new(DependencyRegistry::default()),
            Arc::new(FsArtifactRepository::new(root.join("artifacts"))),
        );
        let outcomes = restarted.reconcile_stored().unwrap();
        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].is_ok());
        assert!(
            restarted
                .router()
                .resolve(&RouteKey::parse("GET", "/filesystem-reconcile").unwrap())
                .is_some()
        );
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn deployment_emits_a_durable_audit_event() {
        let root = persistent_test_root();
        let _ = std::fs::remove_dir_all(&root);
        let service = DeploymentService::new_with_dependencies_artifacts_and_audit(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            Arc::new(DependencyRegistry::default()),
            Arc::new(MemoryArtifactRepository::default()),
            Arc::new(FsAuditSink::new(&root)),
        );
        service.deploy(request("audited", 1, "/audited")).unwrap();
        assert_eq!(std::fs::read_dir(root.join("audit")).unwrap().count(), 1);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn stored_reconcile_prepares_generation_providers_before_consumers() {
        let store = MemoryStore::default();
        let generation = GenerationId("sha256:library".into());
        let mut provider = request("provider", 1, "/library").record;
        provider.module_id = ModuleId::parse("z-library").unwrap();
        provider.provided_generation = Some(generation.clone());
        provider.routes = vec![];
        let mut consumer = request("consumer", 1, "/consumer").record;
        consumer.module_id = ModuleId::parse("consumer").unwrap();
        consumer.dependency_generations = vec![generation.clone()];
        consumer.routes = vec![RouteSpec {
            method: "GET".into(),
            path: "/consumer".into(),
        }];
        store.save(&provider).unwrap();
        store.save(&consumer).unwrap();
        let dependencies = Arc::new(DependencyRegistry::default());
        dependencies.publish(generation);
        let prepared = Arc::new(Mutex::new(vec![]));
        let service = DeploymentService::new_with_dependencies(
            store,
            OrderingBackend {
                prepared: prepared.clone(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            dependencies,
        );

        assert!(
            service
                .reconcile_stored()
                .unwrap()
                .into_iter()
                .all(|outcome| outcome.is_ok())
        );
        assert_eq!(
            *prepared.lock().unwrap(),
            vec![
                ModuleId::parse("z-library").unwrap(),
                ModuleId::parse("consumer").unwrap(),
            ]
        );
    }
    #[test]
    fn provider_update_rebinds_only_its_dependents_and_keeps_rejected_consumer_sticky() {
        let old_generation = GenerationId("sha256:library-one".into());
        let rejected_generation = GenerationId("sha256:library-two".into());
        let final_generation = GenerationId("sha256:library-three".into());
        let rejected = Arc::new(Mutex::new(Some(rejected_generation.clone())));
        let service = DeploymentService::new_with_dependencies(
            MemoryStore::default(),
            GenerationSelectiveBackend {
                rejected: rejected.clone(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            Arc::new(DependencyRegistry::default()),
        );
        let mut library = request("library-one", 1, "/library");
        library.record.module_id = ModuleId::parse("library").unwrap();
        library.record.provided_generation = Some(old_generation.clone());
        service.deploy(library.clone()).unwrap();
        let mut consumer = request("consumer", 1, "/consumer");
        consumer.record.module_id = ModuleId::parse("consumer").unwrap();
        consumer.record.dependency_generations = vec![old_generation.clone()];
        service.deploy(consumer).unwrap();
        let unrelated = request("unrelated", 1, "/unrelated");
        service.deploy(unrelated).unwrap();

        library.idempotency_key = "library-two".into();
        library.expected_revision = Some(Revision(1));
        library.record.revision = Revision(2);
        library.record.provided_generation = Some(rejected_generation.clone());
        service.deploy(library.clone()).unwrap();
        let sticky = service
            .module_record(&ModuleId::parse("consumer").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(sticky.revision, Revision(1));
        assert_eq!(
            sticky.observed_binding.unwrap().dependency_generations,
            vec![old_generation.clone()]
        );
        assert!(
            sticky
                .sticky_reason
                .unwrap()
                .contains("dependent gate rejected generation")
        );
        assert!(
            service
                .router()
                .resolve(&RouteKey::parse("GET", "/consumer").unwrap())
                .is_some()
        );

        *rejected.lock().unwrap() = None;
        library.idempotency_key = "library-three".into();
        library.expected_revision = Some(Revision(2));
        library.record.revision = Revision(3);
        library.record.provided_generation = Some(final_generation.clone());
        service.deploy(library).unwrap();
        let sticky = service
            .module_record(&ModuleId::parse("consumer").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(sticky.revision, Revision(1));
        assert_eq!(sticky.dependency_generations, vec![old_generation]);
        let mut repair = request("consumer-repair", 2, "/consumer");
        repair.record.module_id = ModuleId::parse("consumer").unwrap();
        repair.record.dependency_generations = vec![final_generation];
        repair.expected_revision = Some(Revision(1));
        service.deploy(repair).unwrap();
        assert_eq!(
            service
                .module_record(&ModuleId::parse("consumer").unwrap())
                .unwrap()
                .unwrap()
                .revision,
            Revision(2)
        );
        assert_eq!(
            service
                .module_record(&ModuleId::parse("hello").unwrap())
                .unwrap()
                .unwrap()
                .revision,
            Revision(1)
        );
    }
    #[test]
    fn stored_reconcile_degrades_dependency_cycles_without_preparing_them() {
        let store = MemoryStore::default();
        let first_generation = GenerationId("sha256:first".into());
        let second_generation = GenerationId("sha256:second".into());
        let mut first = request("first", 1, "/first").record;
        first.module_id = ModuleId::parse("first").unwrap();
        first.provided_generation = Some(first_generation.clone());
        first.dependency_generations = vec![second_generation.clone()];
        let mut second = request("second", 1, "/second").record;
        second.module_id = ModuleId::parse("second").unwrap();
        second.provided_generation = Some(second_generation.clone());
        second.dependency_generations = vec![first_generation.clone()];
        store.save(&first).unwrap();
        store.save(&second).unwrap();
        let dependencies = Arc::new(DependencyRegistry::default());
        dependencies.publish(first_generation);
        dependencies.publish(second_generation);
        let prepared = Arc::new(Mutex::new(vec![]));
        let service = DeploymentService::new_with_dependencies(
            store.clone(),
            OrderingBackend {
                prepared: prepared.clone(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            dependencies,
        );

        let outcomes = service.reconcile_stored().unwrap();
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes.into_iter().all(|outcome| outcome.is_err()));
        assert!(prepared.lock().unwrap().is_empty());
        for module in ["first", "second"] {
            let record = store.record(&ModuleId::parse(module).unwrap()).unwrap();
            assert_eq!(record.observed_state, ObservedState::Degraded);
            assert_eq!(record.sticky_reason.as_deref(), Some("dependency cycle"));
        }
    }
    #[test]
    fn stored_reconcile_degrades_a_failed_module_without_stopping_others() {
        let store = MemoryStore::default();
        let first = DeploymentService::new(
            store.clone(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        first.deploy(request("good", 1, "/good")).unwrap();
        let mut bad = request("bad", 1, "/bad");
        bad.record.module_id = ModuleId::parse("bad").unwrap();
        first.deploy(bad).unwrap();
        drop(first);

        let restarted = DeploymentService::new(
            store.clone(),
            SelectiveBackend {
                failing_module: ModuleId::parse("bad").unwrap(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        let outcomes = restarted.reconcile_stored().unwrap();
        assert_eq!(outcomes.len(), 2);
        assert_eq!(outcomes.iter().filter(|result| result.is_err()).count(), 1);
        assert!(
            restarted
                .router()
                .resolve(&RouteKey::parse("GET", "/good").unwrap())
                .is_some()
        );
        assert!(
            restarted
                .router()
                .resolve(&RouteKey::parse("GET", "/bad").unwrap())
                .is_none()
        );
        let bad = store.record(&ModuleId::parse("bad").unwrap()).unwrap();
        assert_eq!(bad.desired_state, DesiredState::Active);
        assert_eq!(bad.observed_state, ObservedState::Degraded);
        assert!(bad.observed_binding.is_none());
    }
    #[test]
    fn active_deployment_holds_dependency_lease_until_uninstall() {
        let registry = Arc::new(DependencyRegistry::default());
        let dependency = GenerationId("sha256:shared-library".into());
        registry.publish(dependency.clone());
        let service = DeploymentService::new_with_dependencies(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            registry.clone(),
        );
        let mut deploy = request("lease", 1, "/lease");
        deploy.record.dependency_generations = vec![dependency.clone()];
        let module_id = deploy.record.module_id.clone();

        let outcome = service.deploy(deploy).unwrap();
        assert_eq!(
            outcome.record.observed_binding,
            Some(ObservedBinding {
                artifact_digest: "sha256:1".into(),
                dependency_generations: vec![dependency.clone()],
            })
        );
        assert_eq!(registry.dependents(&dependency), vec![module_id.clone()]);
        assert!(matches!(
            registry.retire(&dependency),
            Err(protrus_core::DomainError::Conflict(_))
        ));

        service.uninstall(&module_id).unwrap();
        assert!(registry.dependents(&dependency).is_empty());
        registry.retire(&dependency).unwrap();
    }
    #[test]
    fn successful_replacement_releases_only_the_previous_generation() {
        let registry = Arc::new(DependencyRegistry::default());
        let old_generation = GenerationId("sha256:library-v1".into());
        let new_generation = GenerationId("sha256:library-v2".into());
        registry.publish(old_generation.clone());
        registry.publish(new_generation.clone());
        let service = DeploymentService::new_with_dependencies(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            registry.clone(),
        );
        let mut first = request("first", 1, "/consumer");
        first.record.dependency_generations = vec![old_generation.clone()];
        service.deploy(first).unwrap();

        let mut replacement = request("replacement", 2, "/consumer");
        replacement.record.dependency_generations = vec![new_generation.clone()];
        let module_id = replacement.record.module_id.clone();
        service.deploy(replacement).unwrap();

        registry.retire(&old_generation).unwrap();
        assert_eq!(registry.dependents(&new_generation), vec![module_id]);
        assert!(matches!(
            registry.retire(&new_generation),
            Err(protrus_core::DomainError::Conflict(_))
        ));
    }
    #[test]
    fn a_crashed_revision_is_stopped_and_brought_back_at_the_same_revision() {
        let stops = Arc::new(Mutex::new(0));
        let routes = Arc::new(RouteRegistry::default());
        let service = DeploymentService::new(
            MemoryStore::default(),
            CountingBackend {
                stops: stops.clone(),
            },
            routes.clone(),
            GatePipeline::default(),
        );
        service.deploy(request("first", 1, "/crash")).unwrap();
        let module_id = ModuleId::parse("hello").unwrap();

        // Each crash has its own runtime, so each restart is a distinct deployment.
        for (attempt, expected_stops) in [("runtime-a", 1), ("runtime-b", 2)] {
            let outcome = service
                .redeploy_after_crash(&module_id, &Revision(1), attempt)
                .unwrap();
            assert_eq!(outcome.record.revision, Revision(1));
            assert_eq!(outcome.record.observed_state, ObservedState::Active);
            assert_eq!(*stops.lock().unwrap(), expected_stops, "{attempt}");
        }
        assert!(
            routes
                .resolve(&RouteKey::parse("GET", "/crash").unwrap())
                .is_some(),
            "the route serves again"
        );

        // A revision that is no longer the active one is left alone.
        assert!(matches!(
            service.redeploy_after_crash(&module_id, &Revision(7), "runtime-c"),
            Err(DeploymentError::InvalidState(_))
        ));
        assert_eq!(*stops.lock().unwrap(), 2);
    }
    #[test]
    fn a_reaped_crash_brings_back_only_that_module() {
        let stops = Arc::new(Mutex::new(0));
        let service = DeploymentService::new(
            MemoryStore::default(),
            CountingBackend {
                stops: stops.clone(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        service.deploy(request("crashed", 1, "/crashed")).unwrap();
        let mut neighbour = request("neighbour", 1, "/neighbour");
        neighbour.record.module_id = ModuleId::parse("neighbour").unwrap();
        service.deploy(neighbour).unwrap();
        let crashed = ModuleId::parse("hello").unwrap();

        let outcome = service
            .redeploy_reaped_after_crash(&crashed, &Revision(1), "pair-a")
            .unwrap()
            .expect("the active revision is brought back");
        assert_eq!(outcome.record.observed_state, ObservedState::Active);
        assert_eq!(*stops.lock().unwrap(), 0, "the reaped runtime is not stopped again");
        let neighbour = service
            .store
            .load(&ModuleId::parse("neighbour").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(
            (neighbour.observed_state, neighbour.sticky_reason),
            (ObservedState::Active, None),
            "the other module is not redeployed"
        );

        // Nothing to restore once the revision is no longer the active one.
        assert!(
            service
                .redeploy_reaped_after_crash(&crashed, &Revision(7), "pair-b")
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn successful_replacement_stops_the_previous_active_target() {
        let stops = Arc::new(Mutex::new(0));
        let service = DeploymentService::new(
            MemoryStore::default(),
            CountingBackend {
                stops: stops.clone(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        service.deploy(request("first", 1, "/replace")).unwrap();
        service
            .deploy(request("replacement", 2, "/replace"))
            .unwrap();
        assert_eq!(*stops.lock().unwrap(), 1);
    }
    /// Records each stage and cancels at `cancel_at`, as Protean's guarded progress sink does.
    struct Stages {
        seen: Mutex<Vec<String>>,
        cancel_at: Option<&'static str>,
    }
    impl DeployProgress for Stages {
        fn checkpoint(&self, stage: &str) -> Result<(), String> {
            if self.cancel_at == Some(stage) {
                return Err("Request cancelled: client cancelled".into());
            }
            self.seen.lock().unwrap().push(stage.into());
            Ok(())
        }
        fn report(&self, stage: &str) {
            self.seen.lock().unwrap().push(stage.into());
        }
    }
    #[test]
    fn deploy_reports_stages_and_cancels_only_while_the_old_revision_serves() {
        let stops = Arc::new(Mutex::new(0));
        let service = DeploymentService::new(
            MemoryStore::default(),
            CountingBackend {
                stops: stops.clone(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        let progress = |cancel_at| Stages { seen: Mutex::new(vec![]), cancel_at };
        let all = progress(None);
        service.deploy_with_progress(request("first", 1, "/stages"), &all).unwrap();
        assert_eq!(
            *all.seen.lock().unwrap(),
            ["gates (signature/capability)", "prepare", "verification", "active (ACTIVE)"]
        );
        let module_id = ModuleId::parse("hello").unwrap();
        let serving = service.module_record(&module_id).unwrap().unwrap();

        for stage in ["gates (signature/capability)", "prepare", "verification"] {
            let error = service
                .deploy_with_progress(request(stage, 2, "/stages"), &progress(Some(stage)))
                .unwrap_err();
            assert_eq!(error.to_string(), "Request cancelled: client cancelled");
            // The old revision keeps serving and is not marked as a failed replacement.
            assert_eq!(service.module_record(&module_id).unwrap().unwrap(), serving, "{stage}");
            let key = RouteKey::parse("GET", "/stages").unwrap();
            assert_eq!(service.router().resolve(&key).unwrap().revision, Revision(1));
        }
        // Only the verification cancel had a candidate to stop.
        assert_eq!(*stops.lock().unwrap(), 1);

        service.set_approval_required(true);
        service.uninstall(&module_id).unwrap();
        let parked = progress(None);
        service.deploy_with_progress(request("parked", 3, "/stages"), &parked).unwrap();
        assert_eq!(
            *parked.seen.lock().unwrap(),
            ["gates (signature/capability)", "awaiting approval (PENDING_APPROVAL)"]
        );
    }
    #[test]
    fn failed_previous_stop_keeps_lease_until_cleanup_retry() {
        let registry = Arc::new(DependencyRegistry::default());
        let old_generation = GenerationId("sha256:draining-v1".into());
        let new_generation = GenerationId("sha256:draining-v2".into());
        registry.publish(old_generation.clone());
        registry.publish(new_generation.clone());
        let service = DeploymentService::new_with_dependencies(
            MemoryStore::default(),
            FailsOnceStopBackend(Mutex::new(false)),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            registry.clone(),
        );
        let mut first = request("first", 1, "/draining-replace");
        first.record.dependency_generations = vec![old_generation.clone()];
        service.deploy(first).unwrap();
        let mut replacement = request("replacement", 2, "/draining-replace");
        replacement.record.dependency_generations = vec![new_generation];
        let module_id = replacement.record.module_id.clone();
        service.deploy(replacement).unwrap();

        assert!(matches!(
            registry.retire(&old_generation),
            Err(protrus_core::DomainError::Conflict(_))
        ));
        assert_eq!(
            service
                .store
                .record(&module_id)
                .unwrap()
                .pending_cleanup
                .len(),
            1
        );
        assert_eq!(service.retry_draining(&module_id).unwrap(), 1);
        assert!(
            service
                .store
                .record(&module_id)
                .unwrap()
                .pending_cleanup
                .is_empty()
        );
        registry.retire(&old_generation).unwrap();
    }
    #[test]
    fn failed_first_deployment_is_absent_and_releases_candidate_lease() {
        let registry = Arc::new(DependencyRegistry::default());
        let dependency = GenerationId("sha256:unverified-library".into());
        registry.publish(dependency.clone());
        let store = MemoryStore::default();
        let service = DeploymentService::new_with_dependencies(
            store,
            Backend { fail_verify: true },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            registry.clone(),
        );
        let mut deploy = request("failed-first", 1, "/never-visible");
        deploy.record.dependency_generations = vec![dependency.clone()];
        let module_id = deploy.record.module_id.clone();

        assert!(matches!(
            service.deploy(deploy),
            Err(DeploymentError::Runtime(_))
        ));
        let stored = service.store.record(&module_id).unwrap();
        assert_eq!(stored.desired_state, DesiredState::Active);
        assert_eq!(stored.observed_state, ObservedState::Absent);
        assert!(stored.observed_binding.is_none());
        assert!(
            service
                .router()
                .resolve(&RouteKey::parse("GET", "/never-visible").unwrap())
                .is_none()
        );
        registry.retire(&dependency).unwrap();
    }
    #[test]
    fn pending_rejection_and_repeated_uninstall_do_not_stop_absent_targets() {
        let stops = Arc::new(Mutex::new(0));
        let service = DeploymentService::new(
            MemoryStore::default(),
            CountingBackend {
                stops: stops.clone(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        let pending = request("pending", 1, "/pending");
        service.set_approval_required(true);
        let module_id = pending.record.module_id.clone();
        service.deploy(pending).unwrap();

        service.reject(&module_id).unwrap();
        service.uninstall(&module_id).unwrap();
        assert_eq!(*stops.lock().unwrap(), 0);
    }
    #[test]
    fn failed_stop_is_recorded_as_draining_and_keeps_dependency_lease() {
        let registry = Arc::new(DependencyRegistry::default());
        let dependency = GenerationId("sha256:still-draining".into());
        registry.publish(dependency.clone());
        let service = DeploymentService::new_with_dependencies(
            MemoryStore::default(),
            FailingStopBackend,
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
            registry.clone(),
        );
        let mut deploy = request("draining", 1, "/draining");
        deploy.record.dependency_generations = vec![dependency.clone()];
        let module_id = deploy.record.module_id.clone();
        service.deploy(deploy).unwrap();

        assert!(matches!(
            service.uninstall(&module_id),
            Err(DeploymentError::Runtime(_))
        ));
        assert_eq!(
            service.store.record(&module_id).unwrap().observed_state,
            ObservedState::Draining
        );
        assert!(matches!(
            registry.retire(&dependency),
            Err(protrus_core::DomainError::Conflict(_))
        ));
    }
    struct RecordingGate {
        name: &'static str,
        events: Arc<Mutex<Vec<&'static str>>>,
    }
    impl Gate for RecordingGate {
        fn name(&self) -> &'static str {
            self.name
        }
        fn check(&self, _: &DeployRequest) -> Result<(), GateRejection> {
            self.events.lock().unwrap().push(self.name);
            Ok(())
        }
    }
    #[test]
    fn pipeline_preserves_declared_gate_order() {
        let events = Arc::new(Mutex::new(vec![]));
        let pipeline = GatePipeline::new(vec![
            Arc::new(RecordingGate {
                name: "signature",
                events: events.clone(),
            }),
            Arc::new(RecordingGate {
                name: "policy",
                events: events.clone(),
            }),
        ]);
        pipeline.check(&request("gate", 1, "/gate")).unwrap();
        assert_eq!(*events.lock().unwrap(), ["signature", "policy"]);
    }
    #[test]
    fn gate_pipeline_runs_before_live_runtime_verification() {
        let events = Arc::new(Mutex::new(vec![]));
        let service = DeploymentService::new(
            MemoryStore::default(),
            EventBackend {
                events: events.clone(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::new(vec![
                Arc::new(RecordingGate {
                    name: "test",
                    events: events.clone(),
                }),
                Arc::new(RecordingGate {
                    name: "policy",
                    events: events.clone(),
                }),
            ]),
        );
        service.deploy(request("ordered", 1, "/ordered")).unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            ["test", "policy", "prepare", "verify", "activate"]
        );
    }
    #[test]
    fn data_plane_activation_tracks_active_and_drained_revisions() {
        let signing_key = SigningKey::from_bytes(&[42; 32]);
        let events = Arc::new(Mutex::new(vec![]));
        let service = DeploymentService::new(
            MemoryStore::default(),
            Backend::default(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        )
        .with_data_plane_activation(Arc::new(RecordingDataPlane {
            events: events.clone(),
        }));
        let first = signed_request("data-plane-one", 1, "/data-plane", vec![], &signing_key);
        let module_id = first.record.module_id.clone();
        service.deploy(first).unwrap();
        service
            .deploy(signed_request(
                "data-plane-two",
                2,
                "/data-plane",
                vec![],
                &signing_key,
            ))
            .unwrap();
        service.uninstall(&module_id).unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            ["activate:1", "activate:2", "deactivate:1", "deactivate:2"]
        );
    }
    #[test]
    fn rejected_gate_never_starts_the_runtime() {
        let events = Arc::new(Mutex::new(vec![]));
        let service = DeploymentService::new(
            MemoryStore::default(),
            EventBackend {
                events: events.clone(),
            },
            Arc::new(RouteRegistry::default()),
            GatePipeline::new(vec![Arc::new(RejectingGate)]),
        );
        assert!(matches!(
            service.deploy(request("rejected", 1, "/rejected")),
            Err(DeploymentError::Gate(_))
        ));
        assert!(events.lock().unwrap().is_empty());
    }

    #[test]
    fn deployment_service_activates_an_invocable_wasm_generation() {
        let backend = SharedWasmBackend::new(WasmBackend::new(20_000).unwrap());
        backend.register_artifact(
            "wasm:hello",
            WasmArtifact {
                bytes: wat::parse_str(
                    "(module (func (export \"abi_version\") (result i32) i32.const 1) (func (export \"version\") (result i32) i32.const 7))",
                )
                .unwrap(),
                declared_capabilities: BTreeSet::new(),
            },
        );
        let service = DeploymentService::new(
            MemoryStore::default(),
            backend.clone(),
            Arc::new(RouteRegistry::default()),
            GatePipeline::default(),
        );
        let mut deploy = request("wasm", 1, "/wasm");
        deploy.record.artifact_digest = "wasm:hello".into();
        let module_id = deploy.record.module_id.clone();

        assert_eq!(
            service.deploy(deploy).unwrap().disposition,
            DeploymentDisposition::Activated
        );
        assert_eq!(backend.invoke_version(&module_id, 20_000).unwrap(), 7);
    }
}
