use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex};

/// A module id is a path segment of the stores and worker sockets, so it deserializes through
/// [`ModuleId::parse`]: a body or manifest can never carry an id `parse` would refuse.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct ModuleId(String);

impl TryFrom<String> for ModuleId {
    type Error = DomainError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl From<ModuleId> for String {
    fn from(id: ModuleId) -> Self {
        id.0
    }
}

impl ModuleId {
    pub fn parse(value: impl Into<String>) -> Result<Self, DomainError> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= 63
            && value
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && !value.starts_with('-')
            && !value.ends_with('-');
        if valid {
            Ok(Self(value))
        } else {
            Err(DomainError::InvalidModuleId(value))
        }
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ModuleId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredState {
    Inactive,
    PendingApproval,
    Active,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedState {
    Absent,
    Preparing,
    Active,
    Draining,
    Degraded,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Revision(pub u64);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct GenerationId(pub String);

/// Prefix of a shared lib's generation id, `shared-lib:<name>@<sha256>` (design 17 §4.4).
const SHARED_LIB_GENERATION_PREFIX: &str = "shared-lib:";

impl GenerationId {
    /// The generation of the shared lib `name` whose bytes hash to `sha256`.
    pub fn shared_lib(name: &str, sha256: &str) -> Self {
        Self(format!("{SHARED_LIB_GENERATION_PREFIX}{name}@{sha256}"))
    }
    /// The lib name and sha256 of a shared-lib generation; `None` for any other generation.
    pub fn as_shared_lib(&self) -> Option<(&str, &str)> {
        self.0
            .strip_prefix(SHARED_LIB_GENERATION_PREFIX)?
            .rsplit_once('@')
    }
    /// The generation a LIBRARY module publishes when `revision` of it activates on the artifact
    /// `artifact_digest`: `library:<id>@<revision>:<digest>` (design 01 §6). The revision is
    /// Protean's per-library generation number (`libraryGeneration`).
    pub fn library(module_id: &ModuleId, revision: u64, artifact_digest: &str) -> Self {
        Self(format!(
            "{LIBRARY_GENERATION_PREFIX}{module_id}@{revision}:{artifact_digest}"
        ))
    }
    /// The library module id, its generation number and artifact digest; `None` for any other
    /// generation.
    pub fn as_library(&self) -> Option<(&str, u64, &str)> {
        let (module_id, rest) = self
            .0
            .strip_prefix(LIBRARY_GENERATION_PREFIX)?
            .split_once('@')?;
        let (revision, digest) = rest.split_once(':')?;
        Some((module_id, revision.parse().ok()?, digest))
    }
}

/// Prefix of a LIBRARY module's generation id (design 01 §6).
const LIBRARY_GENERATION_PREFIX: &str = "library:";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedBinding {
    pub artifact_digest: String,
    pub dependency_generations: Vec<GenerationId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteSpec {
    pub method: String,
    pub path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingCleanup {
    pub revision: Revision,
    pub artifact_digest: String,
    pub dependency_generations: Vec<GenerationId>,
}

#[derive(Clone, Debug)]
pub struct GenerationLease(Arc<GenerationEntry>);

#[derive(Debug)]
struct GenerationEntry {
    id: GenerationId,
}

#[derive(Default)]
pub struct DependencyRegistry {
    state: Mutex<DependencyRegistryState>,
}

#[derive(Default)]
struct DependencyRegistryState {
    entries: BTreeMap<GenerationId, Arc<GenerationEntry>>,
    dependents_by_generation: BTreeMap<GenerationId, BTreeSet<ModuleId>>,
    generations_by_module: BTreeMap<ModuleId, BTreeSet<GenerationId>>,
}

impl DependencyRegistry {
    pub fn publish(&self, id: GenerationId) {
        self.state
            .lock()
            .expect("generation registry lock is not poisoned")
            .entries
            .entry(id.clone())
            .or_insert_with(|| Arc::new(GenerationEntry { id }));
    }
    pub fn resolve(&self, id: &GenerationId) -> Result<GenerationLease, DomainError> {
        self.state
            .lock()
            .expect("generation registry lock is not poisoned")
            .entries
            .get(id)
            .cloned()
            .map(GenerationLease)
            .ok_or_else(|| DomainError::NotFound(format!("generation {}", id.0)))
    }
    pub fn retire(&self, id: &GenerationId) -> Result<(), DomainError> {
        let mut state = self
            .state
            .lock()
            .expect("generation registry lock is not poisoned");
        let entry = state
            .entries
            .get(id)
            .ok_or_else(|| DomainError::NotFound(format!("generation {}", id.0)))?;
        if Arc::strong_count(entry) != 1 {
            return Err(DomainError::Conflict(format!(
                "generation {} still has leases",
                id.0
            )));
        }
        if state
            .dependents_by_generation
            .get(id)
            .is_some_and(|dependents| !dependents.is_empty())
        {
            return Err(DomainError::Conflict(format!(
                "generation {} still has active dependents",
                id.0
            )));
        }
        state.entries.remove(id);
        Ok(())
    }
    pub fn bind(
        &self,
        module_id: ModuleId,
        generations: impl IntoIterator<Item = GenerationId>,
    ) -> Result<(), DomainError> {
        let generations: BTreeSet<_> = generations.into_iter().collect();
        let mut state = self
            .state
            .lock()
            .expect("generation registry lock is not poisoned");
        for generation in &generations {
            if !state.entries.contains_key(generation) {
                return Err(DomainError::NotFound(format!(
                    "generation {}",
                    generation.0
                )));
            }
        }
        if let Some(previous) = state.generations_by_module.remove(&module_id) {
            for generation in previous {
                if let Some(dependents) = state.dependents_by_generation.get_mut(&generation) {
                    dependents.remove(&module_id);
                    if dependents.is_empty() {
                        state.dependents_by_generation.remove(&generation);
                    }
                }
            }
        }
        if !generations.is_empty() {
            for generation in &generations {
                state
                    .dependents_by_generation
                    .entry(generation.clone())
                    .or_default()
                    .insert(module_id.clone());
            }
            state.generations_by_module.insert(module_id, generations);
        }
        Ok(())
    }
    pub fn unbind(&self, module_id: &ModuleId) {
        let mut state = self
            .state
            .lock()
            .expect("generation registry lock is not poisoned");
        if let Some(previous) = state.generations_by_module.remove(module_id) {
            for generation in previous {
                if let Some(dependents) = state.dependents_by_generation.get_mut(&generation) {
                    dependents.remove(module_id);
                    if dependents.is_empty() {
                        state.dependents_by_generation.remove(&generation);
                    }
                }
            }
        }
    }
    pub fn dependents(&self, generation: &GenerationId) -> Vec<ModuleId> {
        self.state
            .lock()
            .expect("generation registry lock is not poisoned")
            .dependents_by_generation
            .get(generation)
            .map(|dependents| dependents.iter().cloned().collect())
            .unwrap_or_default()
    }
}

impl GenerationLease {
    pub fn id(&self) -> &GenerationId {
        &self.0.id
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModuleRecord {
    pub module_id: ModuleId,
    pub revision: Revision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub artifact_digest: String,
    #[serde(default)]
    pub dependency_generations: Vec<GenerationId>,
    #[serde(default)]
    pub provided_generation: Option<GenerationId>,
    #[serde(default)]
    pub observed_binding: Option<ObservedBinding>,
    #[serde(default)]
    pub sticky_reason: Option<String>,
    #[serde(default)]
    pub routes: Vec<RouteSpec>,
    #[serde(default)]
    pub pending_cleanup: Vec<PendingCleanup>,
    pub desired_state: DesiredState,
    pub observed_state: ObservedState,
}

#[derive(Debug, thiserror::Error)]
pub enum DomainError {
    #[error("invalid module id: {0}")]
    InvalidModuleId(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid state: {0}")]
    InvalidState(String),
}

pub trait ModuleStore: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;
    fn save(&self, record: &ModuleRecord) -> Result<(), Self::Error>;
    fn load(&self, module_id: &ModuleId) -> Result<Option<ModuleRecord>, Self::Error>;
    fn list_active(&self) -> Result<Vec<ModuleRecord>, Self::Error>;
    /// Every installed module's current record: the active ones and those awaiting approval.
    /// A store that does not keep pending records apart answers `list_active`.
    fn list_current(&self) -> Result<Vec<ModuleRecord>, Self::Error> {
        self.list_active()
    }
    fn history(&self, module_id: &ModuleId) -> Result<Vec<ModuleRecord>, Self::Error>;
}

/// Execution boundary used by the P1 lifecycle.  P2 supplies the Wasmtime
/// implementation; P1 deliberately uses a deterministic fixture instead.
pub trait RuntimeBackend: Send + Sync {
    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError>;
    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError>;
    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError>;
    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError>;
    /// Opaque identity of the live runtime that loaded this exact revision.
    /// Backends without a separately addressable runtime return `None`.
    fn runtime_id(&self, _record: &ModuleRecord) -> Option<String> {
        None
    }
    /// Protean's isolation mode name for the modules this backend runs: `in-process`, `worker`,
    /// or `container`. Module status and `/platform/runtimes` report it.
    fn isolation_mode(&self) -> &'static str {
        IN_PROCESS_MODE
    }
    /// The separately addressable runtimes this backend currently holds (Protean's
    /// `IsolationStrategy.runtimes()`), with `module_ids` left empty for the deployment owner
    /// to fill. The host process itself (`main`) is reported by the owner, not here.
    fn runtimes(&self) -> Vec<RuntimeInfo> {
        Vec::new()
    }
}

/// Protean's `in-process` isolation mode, which hosts modules in the host process (`main`).
pub const IN_PROCESS_MODE: &str = "in-process";
/// Protean's runtime id for the host process.
pub const MAIN_RUNTIME_ID: &str = "main";

/// Protean's per-module isolation routing (`ModulePlatform.strategies` + `moduleMode`): the modes
/// this host serves, the live default (`isolation.mode`) for a module whose manifest names none,
/// and the mode each deployed module actually runs under. The table is in memory, as Java's is;
/// startup reconcile fills it again from each stored module's manifest and the default then.
#[derive(Debug)]
pub struct IsolationModes {
    available: Vec<String>,
    default_mode: Mutex<String>,
    modules: Mutex<BTreeMap<ModuleId, String>>,
}

impl IsolationModes {
    /// Protean `validateMode`: the default must be one of the available modes.
    pub fn new(
        available: impl IntoIterator<Item = impl Into<String>>,
        default_mode: impl Into<String>,
    ) -> Result<Self, String> {
        let modes = Self {
            available: available.into_iter().map(Into::into).collect(),
            default_mode: Mutex::new(default_mode.into()),
            modules: Mutex::new(BTreeMap::new()),
        };
        modes.validate_default()?;
        Ok(modes)
    }

    /// Protean `validateMode`, as startup checks the configured default.
    pub fn validate_default(&self) -> Result<(), String> {
        let default_mode = self.default_mode();
        if self.is_available(&default_mode) {
            Ok(())
        } else {
            Err(format!(
                "no strategy for default isolation.mode='{default_mode}' (available: {})",
                self.available_list()
            ))
        }
    }

    /// Java's `Set.toString` of the strategy modes: `[in-process, worker]`.
    pub fn available_list(&self) -> String {
        format!("[{}]", self.available.join(", "))
    }

    pub fn available(&self) -> &[String] {
        &self.available
    }

    pub fn is_available(&self, mode: &str) -> bool {
        self.available.iter().any(|available| available == mode)
    }

    /// The live `isolation.mode`.
    pub fn default_mode(&self) -> String {
        self.default_mode.lock().expect("isolation default lock").clone()
    }

    /// Sets `isolation.mode` (FUTURE): the next deploy that names no mode resolves to it. As in
    /// Protean, a mode this host does not serve is taken here and refused by that deploy.
    pub fn set_default(&self, mode: &str) {
        *self.default_mode.lock().expect("isolation default lock") = mode.to_owned();
    }

    /// Protean `resolveMode`: the manifest's mode, else the live default.
    pub fn resolve(&self, requested: Option<&str>) -> String {
        requested.map_or_else(|| self.default_mode(), str::to_owned)
    }

    /// The mode `module_id` is deployed under, when it is in the table.
    pub fn mode_of(&self, module_id: &ModuleId) -> Option<String> {
        self.modules
            .lock()
            .expect("isolation table lock")
            .get(module_id)
            .cloned()
    }

    /// Records the mode `module_id` runs under and returns the one it replaces.
    pub fn assign(&self, module_id: &ModuleId, mode: &str) -> Option<String> {
        self.modules
            .lock()
            .expect("isolation table lock")
            .insert(module_id.clone(), mode.to_owned())
    }

    /// Drops `module_id` from the table (uninstall), returning its mode.
    pub fn release(&self, module_id: &ModuleId) -> Option<String> {
        self.modules
            .lock()
            .expect("isolation table lock")
            .remove(module_id)
    }
}

/// Protean's `RuntimeInfo.State`: `LIVE` accepts modules; `RETIRING` is draining before teardown.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RuntimeState {
    Live,
    Retiring,
}

/// One runtime that can host modules (Protean's `RuntimeInfo`). `runtime_id` is the same
/// opaque value module status reports and joins the two views.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeInfo {
    pub runtime_id: String,
    pub mode: String,
    pub scope: Option<String>,
    pub state: RuntimeState,
    pub since_epoch_ms: u64,
    pub module_ids: Vec<String>,
}

/// Milliseconds since the Unix epoch on the host clock, for `RuntimeInfo::since_epoch_ms`.
pub fn epoch_millis_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

/// Shared host composition may retain a runtime backend for supervision while
/// the deployment owner uses the same backend for lifecycle transitions.
/// Delegation preserves the backend's revision fencing; it adds no lifecycle
/// behavior of its own.
impl<T: RuntimeBackend + ?Sized> RuntimeBackend for Arc<T> {
    fn prepare(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        (**self).prepare(record)
    }

    fn verify(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        (**self).verify(record)
    }

    fn activate(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        (**self).activate(record)
    }

    fn drain_and_stop(&self, record: &ModuleRecord) -> Result<(), RuntimeError> {
        (**self).drain_and_stop(record)
    }

    fn runtime_id(&self, record: &ModuleRecord) -> Option<String> {
        (**self).runtime_id(record)
    }

    fn isolation_mode(&self) -> &'static str {
        (**self).isolation_mode()
    }

    fn runtimes(&self) -> Vec<RuntimeInfo> {
        (**self).runtimes()
    }
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("runtime {phase} failed: {message}")]
pub struct RuntimeError {
    pub phase: &'static str,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    #[serde(default)]
    pub actor: Option<String>,
    pub action: String,
    pub module_id: ModuleId,
    pub revision: Revision,
    pub artifact_digest: String,
    pub desired_state: DesiredState,
    pub observed_state: ObservedState,
    pub outcome: String,
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("audit sink: {0}")]
pub struct AuditSinkError(pub String);

pub trait AuditSink: Send + Sync {
    fn append(&self, event: &AuditEvent) -> Result<(), AuditSinkError>;
}

pub trait AuditQuery: Send + Sync {
    fn list(&self, limit: usize) -> Result<Vec<AuditEvent>, AuditSinkError>;
}

#[derive(Default)]
pub struct MemoryAuditSink(Mutex<Vec<AuditEvent>>);

impl MemoryAuditSink {
    pub fn events(&self) -> Vec<AuditEvent> {
        self.0.lock().expect("audit lock is not poisoned").clone()
    }
}

impl AuditSink for MemoryAuditSink {
    fn append(&self, event: &AuditEvent) -> Result<(), AuditSinkError> {
        self.0
            .lock()
            .expect("audit lock is not poisoned")
            .push(event.clone());
        Ok(())
    }
}

impl AuditQuery for MemoryAuditSink {
    fn list(&self, limit: usize) -> Result<Vec<AuditEvent>, AuditSinkError> {
        Ok(self.events().into_iter().rev().take(limit).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn module_id_deserializes_only_through_parse() {
        let id: ModuleId = serde_json::from_str("\"hello-2\"").unwrap();
        assert_eq!(id, ModuleId::parse("hello-2").unwrap());
        assert_eq!(serde_json::to_string(&id).unwrap(), "\"hello-2\"");
        for invalid in ["\"../../escaped\"", "\"a/b\"", "\"..\"", "\"\"", "\"Hello\""] {
            let error = serde_json::from_str::<ModuleId>(invalid).unwrap_err();
            assert!(error.to_string().contains("invalid module id"), "{invalid}: {error}");
        }
    }

    #[test]
    fn isolation_modes_validate_the_default_and_resolve_like_protean() {
        assert_eq!(
            IsolationModes::new(["container"], "in-process").unwrap_err(),
            "no strategy for default isolation.mode='in-process' (available: [container])"
        );
        let modes = IsolationModes::new(["in-process", "worker"], "worker").unwrap();
        assert_eq!(modes.resolve(None), "worker");
        assert_eq!(modes.resolve(Some("in-process")), "in-process");
        // A live change is taken as is; the deploy that resolves to it refuses it.
        modes.set_default("container");
        assert_eq!(modes.resolve(None), "container");
        assert!(!modes.is_available("container"));
        assert!(modes.validate_default().is_err());

        let id = ModuleId::parse("hello").unwrap();
        assert_eq!(modes.assign(&id, "worker"), None);
        assert_eq!(modes.assign(&id, "worker").as_deref(), Some("worker"));
        assert_eq!(modes.release(&id).as_deref(), Some("worker"));
        assert_eq!(modes.mode_of(&id), None);
    }
    #[test]
    fn module_id_is_strict() {
        assert!(ModuleId::parse("hello-1").is_ok());
        for invalid in ["", "Hello", "-hello", "hello-", "a/b", "a..b"] {
            assert!(ModuleId::parse(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn generation_cannot_retire_while_a_lease_is_live() {
        let registry = DependencyRegistry::default();
        let id = GenerationId("sha256:library-a".into());
        registry.publish(id.clone());
        let lease = registry.resolve(&id).unwrap();
        assert_eq!(lease.id(), &id);
        assert!(matches!(
            registry.retire(&id),
            Err(DomainError::Conflict(_))
        ));
        drop(lease);
        registry.retire(&id).unwrap();
        assert!(matches!(
            registry.resolve(&id),
            Err(DomainError::NotFound(_))
        ));
    }

    #[test]
    fn module_record_without_dependency_field_is_backward_compatible() {
        let record: ModuleRecord = serde_json::from_str(
            r#"{
                "module_id":"hello",
                "revision":1,
                "artifact_digest":"sha256:hello",
                "desired_state":"active",
                "observed_state":"active"
            }"#,
        )
        .unwrap();
        assert!(record.dependency_generations.is_empty());
        assert!(record.provided_generation.is_none());
        assert!(record.observed_binding.is_none());
        assert!(record.sticky_reason.is_none());
        assert!(record.routes.is_empty());
        assert!(record.pending_cleanup.is_empty());
    }

    #[test]
    fn dependency_reverse_index_replaces_and_removes_bindings() {
        let registry = DependencyRegistry::default();
        let first = GenerationId("sha256:first".into());
        let second = GenerationId("sha256:second".into());
        let module = ModuleId::parse("consumer").unwrap();
        registry.publish(first.clone());
        registry.publish(second.clone());

        registry.bind(module.clone(), [first.clone()]).unwrap();
        assert_eq!(registry.dependents(&first), vec![module.clone()]);

        registry.bind(module.clone(), [second.clone()]).unwrap();
        assert!(registry.dependents(&first).is_empty());
        assert_eq!(registry.dependents(&second), vec![module.clone()]);

        registry.unbind(&module);
        assert!(registry.dependents(&second).is_empty());
    }

    #[test]
    fn memory_audit_sink_preserves_complete_events() {
        let sink = MemoryAuditSink::default();
        sink.append(&AuditEvent {
            actor: None,
            action: "deploy".into(),
            module_id: ModuleId::parse("audit-module").unwrap(),
            revision: Revision(1),
            artifact_digest: "sha256:artifact".into(),
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Active,
            outcome: "active".into(),
        })
        .unwrap();
        assert_eq!(sink.events().len(), 1);
    }
}
