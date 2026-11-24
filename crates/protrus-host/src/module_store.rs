//! Protean's `module-store.*` keys: the host picks its module store at startup (design 03 §5).
//!
//! `module-store.backend` is `filesystem` (default) or `jdbc`, Protean's names. `jdbc` opens
//! [`SqlModuleStore`] on the bootstrap `module_store_url` (SQLite, PostgreSQL or MySQL), since
//! Protrus has no `spring.datasource`; `module-store.dialect` overrides the vendor detected from
//! that URL. `filesystem` keeps records under `module-store.dir`, or the host's `state_root` when
//! the key is empty. All three are read once at startup (RESTART_CONDITIONAL / RESTART_ARTIFACT).

use protrus_core::{ModuleId, ModuleRecord, ModuleStore};
use protrus_store_fs::{FsModuleStore, FsStoreError};
use protrus_store_sql::{SqlModuleStore, SqlStoreError};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

/// What the host resolved from the keys and the bootstrap, reported back through the registry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleStoreSettings {
    pub backend: String,
    pub dir: PathBuf,
    pub dialect: String,
    pub url: Option<String>,
}

impl ModuleStoreSettings {
    pub fn resolve(
        state_root: &Path,
        initial: &Map<String, Value>,
        url: Option<&str>,
    ) -> Result<Self, String> {
        let registry = crate::config_registry(initial)?;
        let key = |name: &str| {
            registry
                .get(name)
                .and_then(|entry| entry.value().as_str().map(str::to_owned))
                .unwrap_or_default()
        };
        let backend = key("module-store.backend");
        let dir = match key("module-store.dir") {
            dir if dir.is_empty() => state_root.to_path_buf(),
            dir => PathBuf::from(dir),
        };
        if !dir.is_absolute() {
            return Err("module-store.dir must be an absolute path".into());
        }
        let url = url.filter(|url| !url.trim().is_empty()).map(str::to_owned);
        let mut dialect = key("module-store.dialect");
        match backend.as_str() {
            "jdbc" => {
                let url = url.as_deref().ok_or_else(|| {
                    "module-store.backend is jdbc but the bootstrap has no module_store_url".to_owned()
                })?;
                dialect = protrus_store_sql::Dialect::resolve(url, &dialect)?
                    .id()
                    .to_owned();
            }
            _ if url.is_some() => {
                return Err(
                    "the bootstrap sets module_store_url but module-store.backend is not jdbc".into(),
                );
            }
            _ => {}
        }
        Ok(Self { backend, dir, dialect, url })
    }

    pub fn open(&self) -> Result<HostModuleStore, String> {
        match (self.backend.as_str(), &self.url) {
            ("jdbc", Some(url)) => SqlModuleStore::open(url, &self.dialect)
                .map(HostModuleStore::Sql)
                .map_err(|error| error.to_string()),
            _ => Ok(HostModuleStore::Fs(FsModuleStore::new(&self.dir))),
        }
    }

    /// Reports the store the host actually opened through the three keys.
    pub fn report(&self, registry: &protrus_config::ConfigRegistry) -> Result<(), String> {
        registry.initialize("module-store.backend", &json!(self.backend))?;
        registry.initialize("module-store.dialect", &json!(self.dialect))?;
        if self.backend != "jdbc" {
            registry.initialize("module-store.dir", &json!(self.dir.display().to_string()))?;
        }
        Ok(())
    }
}

/// The store a host runs on, chosen at startup.
pub enum HostModuleStore {
    Fs(FsModuleStore),
    Sql(SqlModuleStore),
}

#[derive(Debug)]
pub enum HostStoreError {
    Fs(FsStoreError),
    Sql(SqlStoreError),
}

impl std::fmt::Display for HostStoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HostStoreError::Fs(error) => error.fmt(formatter),
            HostStoreError::Sql(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for HostStoreError {}

macro_rules! dispatch {
    ($store:expr, $call:ident ( $($argument:expr),* )) => {
        match $store {
            HostModuleStore::Fs(store) => store.$call($($argument),*).map_err(HostStoreError::Fs),
            HostModuleStore::Sql(store) => store.$call($($argument),*).map_err(HostStoreError::Sql),
        }
    };
}

impl ModuleStore for HostModuleStore {
    type Error = HostStoreError;
    fn save(&self, record: &ModuleRecord) -> Result<(), Self::Error> {
        dispatch!(self, save(record))
    }
    fn load(&self, module_id: &ModuleId) -> Result<Option<ModuleRecord>, Self::Error> {
        dispatch!(self, load(module_id))
    }
    fn list_active(&self) -> Result<Vec<ModuleRecord>, Self::Error> {
        dispatch!(self, list_active())
    }
    fn list_current(&self) -> Result<Vec<ModuleRecord>, Self::Error> {
        dispatch!(self, list_current())
    }
    fn history(&self, module_id: &ModuleId) -> Result<Vec<ModuleRecord>, Self::Error> {
        dispatch!(self, history(module_id))
    }
}

impl From<FsModuleStore> for HostModuleStore {
    fn from(store: FsModuleStore) -> Self {
        HostModuleStore::Fs(store)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(value: Value) -> Map<String, Value> {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn the_keys_pick_the_store_like_protean_backend_and_dir() {
        let root = Path::new("/srv/protrus/state");
        let default = ModuleStoreSettings::resolve(root, &Map::new(), None).unwrap();
        assert_eq!(default.backend, "filesystem");
        assert_eq!(default.dir, root);

        let moved = ModuleStoreSettings::resolve(root, &map(json!({"module-store.dir": "/srv/modules"})), None).unwrap();
        assert_eq!(moved.dir, Path::new("/srv/modules"));
        let relative = ModuleStoreSettings::resolve(root, &map(json!({"module-store.dir": "modules"})), None);
        assert!(relative.unwrap_err().contains("absolute"));

        let jdbc = map(json!({"module-store.backend": "jdbc"}));
        let missing = ModuleStoreSettings::resolve(root, &jdbc, None).unwrap_err();
        assert!(missing.contains("module_store_url"), "{missing}");
        let sql = ModuleStoreSettings::resolve(root, &jdbc, Some("postgres://db/protrus")).unwrap();
        assert_eq!(sql.dialect, "postgresql");
        let overridden = map(json!({"module-store.backend": "jdbc", "module-store.dialect": "mysql"}));
        assert_eq!(
            ModuleStoreSettings::resolve(root, &overridden, Some("postgres://db/protrus")).unwrap().dialect,
            "mysql"
        );
        // A URL without the jdbc backend is a mistake, not a silent file store.
        let stray = ModuleStoreSettings::resolve(root, &Map::new(), Some("sqlite://x.db")).unwrap_err();
        assert!(stray.contains("not jdbc"), "{stray}");
    }

    #[test]
    fn a_sql_store_opens_and_reports_itself() {
        let path = std::env::temp_dir().join(format!("protrus-host-store-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let url = format!("sqlite://{}?mode=rwc", path.display());
        let settings = ModuleStoreSettings::resolve(
            Path::new("/srv/protrus/state"),
            &map(json!({"module-store.backend": "jdbc"})),
            Some(&url),
        )
        .unwrap();
        assert!(matches!(settings.open().unwrap(), HostModuleStore::Sql(_)));
        let registry = crate::config_registry(&Map::new()).unwrap();
        settings.report(&registry).unwrap();
        assert_eq!(registry.get("module-store.backend").unwrap().value(), json!("jdbc"));
        assert_eq!(registry.get("module-store.dialect").unwrap().value(), json!("sqlite"));
        let _ = std::fs::remove_file(path);
    }
}
