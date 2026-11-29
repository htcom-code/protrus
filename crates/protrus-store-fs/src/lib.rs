use fs2::FileExt;
use protrus_core::{
    AuditEvent, AuditQuery, AuditSink, AuditSinkError, DesiredState, ModuleId, ModuleRecord,
    ModuleStore,
};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

static AUDIT_SEQUENCE: AtomicU64 = AtomicU64::new(0);

pub struct FsAuditSink {
    root: PathBuf,
}

impl FsAuditSink {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }
}

impl AuditSink for FsAuditSink {
    fn append(&self, event: &AuditEvent) -> Result<(), AuditSinkError> {
        let dir = self.root.join("audit");
        fs::create_dir_all(&dir).map_err(|e| AuditSinkError(e.to_string()))?;
        let sequence = AUDIT_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let id = format!(
            "{:020}-{}-{sequence}.json",
            event.revision.0,
            std::process::id()
        );
        let path = dir.join(id);
        let bytes = serde_json::to_vec(event).map_err(|e| AuditSinkError(e.to_string()))?;
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .map_err(|e| AuditSinkError(e.to_string()))?;
        io::Write::write_all(&mut file, &bytes).map_err(|e| AuditSinkError(e.to_string()))?;
        file.sync_all().map_err(|e| AuditSinkError(e.to_string()))?;
        fs::File::open(dir)
            .and_then(|directory| directory.sync_all())
            .map_err(|e| AuditSinkError(e.to_string()))
    }
}

impl AuditQuery for FsAuditSink {
    fn list(&self, limit: usize) -> Result<Vec<AuditEvent>, AuditSinkError> {
        let dir = self.root.join("audit");
        let mut paths: Vec<_> = match fs::read_dir(dir) {
            Ok(entries) => entries
                .map(|entry| entry.map(|entry| entry.path()))
                .collect::<Result<_, _>>()
                .map_err(|error| AuditSinkError(error.to_string()))?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
            Err(error) => return Err(AuditSinkError(error.to_string())),
        };
        paths.sort();
        paths.reverse();
        paths
            .into_iter()
            .take(limit)
            .map(|path| {
                serde_json::from_slice(&fs::read(path).map_err(|e| AuditSinkError(e.to_string()))?)
                    .map_err(|e| AuditSinkError(e.to_string()))
            })
            .collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WritePhase {
    HistoryDurable,
    BeforeCurrentPublish,
}
pub type WriteHook = Arc<dyn Fn(WritePhase, &ModuleRecord) -> Result<(), String> + Send + Sync>;

pub struct FsModuleStore {
    root: PathBuf,
    hook: Option<WriteHook>,
}

#[derive(Debug, thiserror::Error)]
pub enum FsStoreError {
    #[error("filesystem error: {0}")]
    Io(#[from] io::Error),
    #[error("record serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("injected write interruption: {0}")]
    Injected(String),
    #[error("module id is not a single path segment: {0}")]
    UnsafeModuleId(String),
}

impl FsModuleStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            hook: None,
        }
    }
    pub fn with_write_hook(root: impl Into<PathBuf>, hook: WriteHook) -> Self {
        Self {
            root: root.into(),
            hook: Some(hook),
        }
    }

    fn modules_dir(&self) -> PathBuf {
        self.root.join("modules")
    }
    /// The directory of `id`, which must stay a direct child of `modules/`. `ModuleId::parse`
    /// already guarantees that; checking it again here keeps the store safe on its own.
    fn module_dir(&self, id: &ModuleId) -> Result<PathBuf, FsStoreError> {
        let mut components = Path::new(id.as_str()).components();
        match (components.next(), components.next()) {
            (Some(std::path::Component::Normal(_)), None) => {
                Ok(self.modules_dir().join(id.as_str()))
            }
            _ => Err(FsStoreError::UnsafeModuleId(id.as_str().to_owned())),
        }
    }
    fn current_path(&self, id: &ModuleId) -> Result<PathBuf, FsStoreError> {
        Ok(self.module_dir(id)?.join("current.json"))
    }
    fn hook(&self, phase: WritePhase, record: &ModuleRecord) -> Result<(), FsStoreError> {
        match &self.hook {
            Some(hook) => hook(phase, record).map_err(FsStoreError::Injected),
            None => Ok(()),
        }
    }

    fn lock_module(&self, module_id: &ModuleId) -> Result<fs::File, FsStoreError> {
        let directory = self.module_dir(module_id)?;
        fs::create_dir_all(&directory)?;
        let lock = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(directory.join(".publish.lock"))?;
        lock.lock_exclusive()?;
        Ok(lock)
    }

    fn atomic_write(path: &Path, data: &[u8]) -> Result<(), FsStoreError> {
        let parent = path.parent().expect("paths always have a parent");
        fs::create_dir_all(parent)?;
        let temp = parent.join(format!(
            ".{}.{}.tmp",
            path.file_name().unwrap().to_string_lossy(),
            std::process::id()
        ));
        let result = (|| -> Result<(), io::Error> {
            let mut file = fs::File::create(&temp)?;
            io::Write::write_all(&mut file, data)?;
            file.sync_all()?;
            fs::rename(&temp, path)?;
            fs::File::open(parent)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        result.map_err(FsStoreError::Io)
    }
}

impl FsModuleStore {
    /// Current records whose desired state `keep` accepts, in module id order.
    fn list_where(
        &self,
        keep: impl Fn(DesiredState) -> bool,
    ) -> Result<Vec<ModuleRecord>, FsStoreError> {
        let dir = self.modules_dir();
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
            Err(error) => return Err(error.into()),
        };
        let mut records = Vec::new();
        for entry in entries {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                let path = entry.path().join("current.json");
                if path.exists() {
                    let record: ModuleRecord = serde_json::from_slice(&fs::read(path)?)?;
                    if keep(record.desired_state) {
                        records.push(record);
                    }
                }
            }
        }
        records.sort_by(|a, b| a.module_id.cmp(&b.module_id));
        Ok(records)
    }
}

impl ModuleStore for FsModuleStore {
    type Error = FsStoreError;

    fn save(&self, record: &ModuleRecord) -> Result<(), Self::Error> {
        let _lock = self.lock_module(&record.module_id)?;
        let bytes = serde_json::to_vec_pretty(record)?;
        let history = self
            .module_dir(&record.module_id)?
            .join("history")
            .join(format!("{:020}.json", record.revision.0));
        Self::atomic_write(&history, &bytes)?;
        self.hook(WritePhase::HistoryDurable, record)?;
        self.hook(WritePhase::BeforeCurrentPublish, record)?;
        Self::atomic_write(&self.current_path(&record.module_id)?, &bytes)
    }

    fn load(&self, module_id: &ModuleId) -> Result<Option<ModuleRecord>, Self::Error> {
        let path = self.current_path(module_id)?;
        match fs::read(path) {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn list_active(&self) -> Result<Vec<ModuleRecord>, Self::Error> {
        self.list_where(|state| state == DesiredState::Active)
    }
    fn list_current(&self) -> Result<Vec<ModuleRecord>, Self::Error> {
        self.list_where(|state| {
            matches!(state, DesiredState::Active | DesiredState::PendingApproval)
        })
    }
    fn history(&self, module_id: &ModuleId) -> Result<Vec<ModuleRecord>, Self::Error> {
        let directory = self.module_dir(module_id)?.join("history");
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
            Err(error) => return Err(error.into()),
        };
        let mut records = entries
            .map(|entry| -> Result<ModuleRecord, FsStoreError> {
                let entry = entry?;
                Ok(serde_json::from_slice(&fs::read(entry.path())?)?)
            })
            .collect::<Result<Vec<_>, _>>()?;
        records.sort_by(|left, right| right.revision.cmp(&left.revision));
        Ok(records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use protrus_core::{AuditEvent, DesiredState, ObservedState, Revision};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;
    static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);
    fn root() -> PathBuf {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "protrus-store-test-{}-{sequence}",
            std::process::id()
        ))
    }
    fn record(revision: u64) -> ModuleRecord {
        ModuleRecord {
            module_id: ModuleId::parse("hello").unwrap(),
            revision: Revision(revision),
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
        }
    }
    #[test]
    fn current_and_history_are_complete_revisions() {
        let root = root();
        let _ = fs::remove_dir_all(&root);
        let store = FsModuleStore::new(&root);
        store.save(&record(1)).unwrap();
        store.save(&record(2)).unwrap();
        assert_eq!(
            store
                .load(&ModuleId::parse("hello").unwrap())
                .unwrap()
                .unwrap()
                .revision
                .0,
            2
        );
        assert!(
            root.join("modules/hello/history/00000000000000000001.json")
                .exists()
        );
        assert_eq!(store.list_active().unwrap().len(), 1);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn current_records_include_those_awaiting_approval() {
        let root = root();
        let _ = fs::remove_dir_all(&root);
        let store = FsModuleStore::new(&root);
        let with = |id: &str, desired_state| ModuleRecord {
            module_id: ModuleId::parse(id).unwrap(),
            desired_state,
            ..record(1)
        };
        store.save(&with("active", DesiredState::Active)).unwrap();
        store.save(&with("pending", DesiredState::PendingApproval)).unwrap();
        store.save(&with("gone", DesiredState::Inactive)).unwrap();
        let ids = |records: Vec<ModuleRecord>| -> Vec<String> {
            records.into_iter().map(|record| record.module_id.to_string()).collect()
        };
        assert_eq!(ids(store.list_active().unwrap()), ["active"]);
        assert_eq!(ids(store.list_current().unwrap()), ["active", "pending"]);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn interrupted_publish_leaves_the_previous_current_revision() {
        let root = root();
        let _ = fs::remove_dir_all(&root);
        FsModuleStore::new(&root).save(&record(1)).unwrap();
        let hook: WriteHook = Arc::new(|phase, record| {
            if phase == WritePhase::BeforeCurrentPublish && record.revision.0 == 2 {
                Err("simulated crash".into())
            } else {
                Ok(())
            }
        });
        let interrupted = FsModuleStore::with_write_hook(&root, hook);
        assert!(matches!(
            interrupted.save(&record(2)),
            Err(FsStoreError::Injected(_))
        ));
        assert_eq!(
            FsModuleStore::new(&root)
                .load(&ModuleId::parse("hello").unwrap())
                .unwrap()
                .unwrap()
                .revision
                .0,
            1
        );
        assert!(
            root.join("modules/hello/history/00000000000000000002.json")
                .exists()
        );
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn independent_store_instances_publish_complete_revisions() {
        let root = root();
        let first_root = root.clone();
        let second_root = root.clone();
        let first = thread::spawn(move || FsModuleStore::new(first_root).save(&record(1)));
        let second = thread::spawn(move || FsModuleStore::new(second_root).save(&record(2)));
        first.join().unwrap().unwrap();
        second.join().unwrap().unwrap();

        let store = FsModuleStore::new(&root);
        let current = store
            .load(&ModuleId::parse("hello").unwrap())
            .unwrap()
            .unwrap();
        assert!(matches!(current.revision.0, 1 | 2));
        assert!(
            root.join("modules/hello/history/00000000000000000001.json")
                .exists()
        );
        assert!(
            root.join("modules/hello/history/00000000000000000002.json")
                .exists()
        );
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn a_record_cannot_carry_a_module_id_that_escapes_the_store() {
        let root = root();
        let _ = fs::remove_dir_all(&root);
        let store = FsModuleStore::new(root.join("store"));
        let mut value = serde_json::to_value(record(1)).unwrap();
        value["module_id"] = "../../escaped".into();
        let error = serde_json::from_value::<ModuleRecord>(value).unwrap_err();
        assert!(error.to_string().contains("invalid module id"), "{error}");
        store.save(&record(1)).unwrap();
        let module_dir = store.module_dir(&ModuleId::parse("hello").unwrap()).unwrap();
        assert_eq!(module_dir, root.join("store/modules/hello"));
        assert!(!root.join("escaped").exists());
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn audit_sink_appends_durable_distinct_events() {
        let root = root();
        let _ = fs::remove_dir_all(&root);
        let sink = FsAuditSink::new(&root);
        let event = AuditEvent {
            actor: None,
            action: "deploy".into(),
            module_id: ModuleId::parse("hello").unwrap(),
            revision: Revision(1),
            artifact_digest: "sha256:artifact".into(),
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Active,
            outcome: "active".into(),
        };
        sink.append(&event).unwrap();
        sink.append(&event).unwrap();
        let paths: Vec<_> = fs::read_dir(root.join("audit")).unwrap().collect();
        assert_eq!(paths.len(), 2);
        let bytes = fs::read(paths[0].as_ref().unwrap().path()).unwrap();
        let restored: AuditEvent = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(restored, event);
        assert_eq!(sink.list(1).unwrap(), vec![event]);
        fs::remove_dir_all(root).unwrap();
    }
}
