use protrus_web::{ModuleListSource, ScopeAdminSource, ScopeError, ScopeState, ScopeView, UninstallSource};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

/// Protean's `PostgresDialect.id()`.
pub const POSTGRES_DIALECT_ID: &str = "postgresql";

/// PostgreSQL schema + login implementation. The admin URL must omit embedded credentials;
/// the privileged identity is supplied separately and is never returned to a worker.
///
/// The admin coordinates are the `worker.db.admin-*` keys and are read at each provision,
/// detach and destroy, so a rotation applies to the next operation without a restart, as in
/// Protean's `DbScopeProvisioner`. An empty password key falls back to the bootstrap
/// `admin_password_file`, read at that moment too.
pub struct PostgresDbScopeProvisioner {
    settings: RwLock<AdminSettings>,
    password_file: Option<PathBuf>,
}

/// The `worker.db.admin-url`, `admin-username` and `admin-password` values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdminSettings {
    pub url: String,
    pub username: String,
    pub password: String,
}

type AdminField = (&'static str, fn(&AdminSettings) -> &String, fn(&mut AdminSettings) -> &mut String);

const ADMIN_KEYS: [AdminField; 3] = [
    ("worker.db.admin-url", |settings| &settings.url, |settings| &mut settings.url),
    ("worker.db.admin-username", |settings| &settings.username, |settings| &mut settings.username),
    ("worker.db.admin-password", |settings| &settings.password, |settings| &mut settings.password),
];

impl PostgresDbScopeProvisioner {
    pub fn new(
        database_url: String,
        admin_user: String,
        admin_password: String,
    ) -> Result<Self, String> {
        Self::with_password_file(
            AdminSettings {
                url: database_url,
                username: admin_user,
                password: admin_password,
            },
            None,
        )
    }

    /// `settings.password` may be empty when `password_file` holds the password.
    pub fn with_password_file(
        settings: AdminSettings,
        password_file: Option<PathBuf>,
    ) -> Result<Self, String> {
        reject_embedded_credentials(&settings.url)?;
        Ok(Self {
            settings: RwLock::new(settings),
            password_file,
        })
    }

    pub fn settings(&self) -> AdminSettings {
        self.settings
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Binds the three `worker.db.admin-*` keys (FUTURE) to this provisioner. A key the
    /// bootstrap left empty starts from the provisioner's value; the password key is masked
    /// on every surface by the registry.
    pub fn bind_admin_keys(
        self: &Arc<Self>,
        registry: &mut protrus_config::ConfigRegistry,
    ) -> Result<(), String> {
        let current = self.settings();
        for (key, get, set) in ADMIN_KEYS {
            let configured = registry
                .get(key)
                .and_then(|entry| entry.value().as_str().map(str::to_owned))
                .unwrap_or_default();
            if configured.is_empty() {
                registry.initialize(key, &serde_json::json!(get(&current)))?;
            } else if &configured != get(&current) {
                return Err(format!("{key} does not match the database provisioning settings"));
            }
            let (reader, writer) = (self.clone(), self.clone());
            registry.bind(
                key,
                Arc::new(protrus_config::FnCell {
                    get: move || serde_json::json!(get(&reader.settings())),
                    set: move |value: &serde_json::Value| {
                        *set(&mut writer
                            .settings
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())) =
                            value.as_str().unwrap_or_default().to_owned();
                    },
                }),
            )?;
        }
        Ok(())
    }

    /// Connects with the admin settings of this moment and returns the URL it used, so a
    /// provisioned scope reports the URL its login was created on.
    fn connect(&self) -> Result<(postgres::Client, String), String> {
        let settings = self.settings();
        if settings.url.is_empty() || settings.username.is_empty() {
            return Err(
                "worker.db.admin-url and worker.db.admin-username are required for scope provisioning"
                    .into(),
            );
        }
        reject_embedded_credentials(&settings.url)?;
        let password = if !settings.password.is_empty() {
            settings.password
        } else {
            let path = self.password_file.as_ref().ok_or_else(|| {
                "worker.db.admin-password is empty and no admin_password_file is configured"
                    .to_owned()
            })?;
            fs::read_to_string(path)
                .map_err(|error| format!("database admin password file: {error}"))?
                .trim_end_matches(['\r', '\n'])
                .to_owned()
        };
        let mut config: postgres::Config = settings
            .url
            .parse()
            .map_err(|error| format!("invalid PostgreSQL URL: {error}"))?;
        config.user(&settings.username).password(&password);
        let client = config
            .connect(postgres::NoTls)
            .map_err(|error| describe_postgres_error(&error))?;
        Ok((client, settings.url))
    }
}

fn reject_embedded_credentials(database_url: &str) -> Result<(), String> {
    let authority = database_url
        .split("://")
        .nth(1)
        .unwrap_or_default()
        .split('/')
        .next()
        .unwrap_or_default();
    if database_url.contains("://") && authority.contains('@') {
        return Err("PostgreSQL admin URL must not embed credentials".into());
    }
    Ok(())
}

impl DbScopeProvisioner for PostgresDbScopeProvisioner {
    fn dialect_id(&self) -> &'static str {
        POSTGRES_DIALECT_ID
    }

    fn provision(&self, scope: &str) -> Result<ProvisionedDbCredentials, String> {
        validate_scope(scope)?;
        let mut entropy = [0_u8; 24];
        getrandom::fill(&mut entropy).map_err(|error| error.to_string())?;
        let password = entropy
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let (mut admin, url) = self.connect()?;
        let role = quote_identifier(scope);
        let schema = quote_identifier(scope);
        let password_literal = quote_literal(&password);
        admin
            .batch_execute(&format!(
                "CREATE SCHEMA IF NOT EXISTS {schema};\
             DO $$ BEGIN CREATE ROLE {role} LOGIN PASSWORD {password_literal};\
             EXCEPTION WHEN duplicate_object THEN NULL; END $$;\
             ALTER ROLE {role} WITH LOGIN PASSWORD {password_literal};\
             GRANT ALL ON SCHEMA {schema} TO {role};\
             ALTER ROLE {role} SET search_path TO {schema};"
            ))
            .map_err(|error| describe_postgres_error(&error))?;
        Ok(ProvisionedDbCredentials {
            scope: scope.into(),
            url,
            username: scope.into(),
            password,
        })
    }

    /// Revokes only the login; a no-op when the role was never provisioned, as in Java's
    /// `PostgresDialect.detachScope`.
    fn detach(&self, scope: &str) -> Result<(), String> {
        validate_scope(scope)?;
        self.connect()?
            .0
            .batch_execute(&format!(
                "DO $$ BEGIN IF EXISTS (SELECT FROM pg_roles WHERE rolname = {}) THEN \
                 ALTER ROLE {} WITH NOLOGIN; END IF; END $$",
                quote_literal(scope),
                quote_identifier(scope)
            ))
            .map_err(|error| describe_postgres_error(&error))
    }

    fn destroy(&self, scope: &str) -> Result<(), String> {
        validate_scope(scope)?;
        let (mut admin, _) = self.connect()?;
        let role = quote_identifier(scope);
        admin
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {role} CASCADE; DROP ROLE IF EXISTS {role}"
            ))
            .map_err(|error| describe_postgres_error(&error))
    }
}

/// Renders a PostgreSQL error without its statement context. The provisioning DDL carries the
/// scope role's password as a literal, and PostgreSQL echoes a failing PL/pgSQL statement in the
/// error's `where` field, so `Debug` output would put that password in deployment errors.
fn describe_postgres_error(error: &postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!("{} {}: {}", db.severity(), db.code().code(), db.message()),
        None => error.to_string(),
    }
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvisionedDbCredentials {
    pub scope: String,
    pub url: String,
    pub username: String,
    pub password: String,
}

/// Vendor implementation owns DDL and admin credentials; callers never receive admin credentials.
pub trait DbScopeProvisioner: Send + Sync {
    /// The dialect id a scope records when it is provisioned (`ScopeRecord.dialectId`).
    fn dialect_id(&self) -> &'static str;
    fn provision(&self, scope: &str) -> Result<ProvisionedDbCredentials, String>;
    fn detach(&self, scope: &str) -> Result<(), String>;
    fn destroy(&self, scope: &str) -> Result<(), String>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeCredentialFile {
    pub scope: String,
    pub path: PathBuf,
}

/// AP-on worker/container credential lifecycle. Scope credentials are reused across revisions and
/// written only to a private file; launchers pass this path or mount it read-only.
pub struct DbScopeCredentialLifecycle<P: DbScopeProvisioner> {
    provisioner: Arc<P>,
    secret_directory: PathBuf,
    scopes: Mutex<BTreeMap<String, ScopeCredentialFile>>,
    registry: Arc<ScopeRegistry>,
}

impl<P: DbScopeProvisioner> DbScopeCredentialLifecycle<P> {
    pub fn new(
        provisioner: Arc<P>,
        secret_directory: impl Into<PathBuf>,
        registry: Arc<ScopeRegistry>,
    ) -> Result<Self, String> {
        let secret_directory = secret_directory.into();
        fs::create_dir_all(&secret_directory).map_err(|error| error.to_string())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&secret_directory, fs::Permissions::from_mode(0o700))
                .map_err(|error| error.to_string())?;
        }
        Ok(Self {
            provisioner,
            secret_directory,
            scopes: Mutex::new(BTreeMap::new()),
            registry,
        })
    }

    /// The scope registry deployments consult before provisioning.
    pub fn registry(&self) -> &Arc<ScopeRegistry> {
        &self.registry
    }

    pub fn provisioner(&self) -> &Arc<P> {
        &self.provisioner
    }

    pub fn is_detached(&self, scope: &str) -> bool {
        validate_scope(scope).is_ok() && self.detached_marker(scope).exists()
    }

    pub fn ensure(&self, scope: &str) -> Result<ScopeCredentialFile, String> {
        validate_scope(scope)?;
        if self.detached_marker(scope).exists() {
            return Err(format!("database scope {scope} is detached"));
        }
        let mut scopes = self.scopes.lock().map_err(|_| "scope lock poisoned")?;
        if let Some(existing) = scopes.get(scope) {
            return Ok(existing.clone());
        }
        let credentials = self.provisioner.provision(scope)?;
        if credentials.scope != scope {
            return Err("provisioner returned credentials for a different scope".into());
        }
        // Java's `acquireWorkerFor` records the scope ACTIVE when it first provisions it.
        self.registry.save(&ScopeRecord {
            name: scope.to_owned(),
            state: ScopeState::Active,
            dialect_id: Some(self.provisioner.dialect_id().to_owned()),
        })?;
        let path = self.secret_directory.join(format!("scope-{scope}.json"));
        write_secret_file(&path, &credentials)?;
        let file = ScopeCredentialFile {
            scope: scope.to_owned(),
            path,
        };
        scopes.insert(scope.to_owned(), file.clone());
        Ok(file)
    }

    pub fn ensure_record_scope(
        &self,
        record: &protrus_core::ModuleRecord,
    ) -> Result<ScopeCredentialFile, String> {
        let scope = record
            .scope
            .as_deref()
            .ok_or_else(|| "database auto-provision requires a signed module scope".to_owned())?;
        self.ensure(scope)
    }

    /// Produces a read-only bind-mount copy for one non-root OCI worker. The containing host
    /// directory remains mode 0700; the mounted file is readable by the configured container UID.
    pub fn ensure_container_record_scope(
        &self,
        record: &protrus_core::ModuleRecord,
    ) -> Result<ScopeCredentialFile, String> {
        self.ensure_container_record_scope_with_host(record, "host.docker.internal")
    }

    pub fn ensure_container_record_scope_with_host(
        &self,
        record: &protrus_core::ModuleRecord,
        container_db_host: &str,
    ) -> Result<ScopeCredentialFile, String> {
        let scope_file = self.ensure_record_scope(record)?;
        let target = self
            .secret_directory
            .join(format!("oci-scope-{}.json", scope_file.scope));
        let mut credentials: ProvisionedDbCredentials =
            serde_json::from_slice(&fs::read(&scope_file.path).map_err(|error| error.to_string())?)
                .map_err(|error| error.to_string())?;
        credentials.url = rewrite_loopback_database_host(&credentials.url, container_db_host);
        let bytes = serde_json::to_vec(&credentials).map_err(|error| error.to_string())?;
        write_container_secret_file(&target, &bytes)?;
        Ok(ScopeCredentialFile {
            scope: scope_file.scope,
            path: target,
        })
    }

    pub fn detach(&self, scope: &str) -> Result<(), String> {
        validate_scope(scope)?;
        self.provisioner.detach(scope)?;
        self.remove_credential(scope)?;
        write_marker(&self.detached_marker(scope))
    }

    pub fn open(&self, scope: &str) -> Result<(), String> {
        validate_scope(scope)?;
        match fs::remove_file(self.detached_marker(scope)) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    }

    pub fn destroy(&self, scope: &str) -> Result<(), String> {
        validate_scope(scope)?;
        self.provisioner.destroy(scope)?;
        self.remove_credential(scope)?;
        self.open(scope)
    }

    fn detached_marker(&self, scope: &str) -> PathBuf {
        self.secret_directory.join(format!("detached-{scope}"))
    }

    pub(crate) fn remove_credential(&self, scope: &str) -> Result<(), String> {
        let file = self
            .scopes
            .lock()
            .map_err(|_| "scope lock poisoned")?
            .remove(scope);
        let container_file = self
            .secret_directory
            .join(format!("oci-scope-{scope}.json"));
        match fs::remove_file(container_file) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.to_string()),
        }
        if let Some(file) = file {
            match fs::remove_file(file.path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
        }
        Ok(())
    }
}

/// Protean's `ScopeRecord`: persisted metadata only, never secrets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopeRecord {
    pub name: String,
    pub state: ScopeState,
    pub dialect_id: Option<String>,
}

/// Protean's implicit scope when `worker.db.scopes` is empty (`ScopeManager.DEFAULT_SCOPE`).
pub const DEFAULT_SCOPE: &str = "default";

/// Protean's `ScopeManager` over `FileSystemScopeStore`: records at `<state_root>/scopes/<name>.json`
/// unioned with the seed scopes of `worker.db.scopes`. A seed scope without a record is ACTIVE,
/// so a lost record never removes a configured scope.
pub struct ScopeRegistry {
    directory: PathBuf,
    seed: RwLock<Vec<String>>,
}

impl ScopeRegistry {
    /// `seed` is the configured `worker.db.scopes`; `bind_seed` makes it follow the key.
    pub fn new(state_root: impl AsRef<Path>, seed: BTreeSet<String>) -> Self {
        Self {
            directory: state_root.as_ref().join("scopes"),
            seed: RwLock::new(seed.into_iter().collect()),
        }
    }

    /// Java's `seedNames`: the configured scopes, or [`DEFAULT_SCOPE`] alone when none are.
    /// Read on every check, so a change to the LIVE key applies to the next deploy.
    pub fn seed_names(&self) -> BTreeSet<String> {
        let configured = self
            .seed
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if configured.is_empty() {
            BTreeSet::from([DEFAULT_SCOPE.to_owned()])
        } else {
            configured.iter().cloned().collect()
        }
    }

    /// Binds `worker.db.scopes` (LIVE), the seed, to this registry.
    pub fn bind_seed(
        self: &Arc<Self>,
        registry: &mut protrus_config::ConfigRegistry,
    ) -> Result<(), String> {
        let reader = self.clone();
        let writer = self.clone();
        registry.bind(
            "worker.db.scopes",
            Arc::new(protrus_config::FnCell {
                get: move || {
                    serde_json::json!(
                        *reader
                            .seed
                            .read()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                    )
                },
                set: move |value: &serde_json::Value| {
                    let names = value
                        .as_array()
                        .map(|names| {
                            names
                                .iter()
                                .filter_map(|name| name.as_str().map(str::to_owned))
                                .collect()
                        })
                        .unwrap_or_default();
                    *writer
                        .seed
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = names;
                },
            }),
        )
    }

    /// A name outside the scope rule cannot have a record, which also keeps it out of the path.
    pub fn load(&self, name: &str) -> Result<Option<ScopeRecord>, String> {
        if validate_scope(name).is_err() {
            return Ok(None);
        }
        match fs::read(self.directory.join(format!("{name}.json"))) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|error| format!("failed to load scope: {name}: {error}")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(format!("failed to load scope: {name}: {error}")),
        }
    }

    /// Records sorted by name.
    pub fn records(&self) -> Result<Vec<ScopeRecord>, String> {
        let entries = match fs::read_dir(&self.directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(format!("failed to list scopes: {error}")),
        };
        let mut records = Vec::new();
        for entry in entries {
            let path = entry.map_err(|error| error.to_string())?.path();
            if path.extension().is_some_and(|extension| extension == "json") {
                let bytes = fs::read(&path).map_err(|error| error.to_string())?;
                records.push(
                    serde_json::from_slice::<ScopeRecord>(&bytes).map_err(|error| {
                        format!("failed to parse scope: {}: {error}", path.display())
                    })?,
                );
            }
        }
        records.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(records)
    }

    /// Seed names, then names known only from records.
    pub fn known_names(&self) -> Result<Vec<String>, String> {
        let seed = self.seed_names();
        let mut names: Vec<String> = seed.iter().cloned().collect();
        for record in self.records()? {
            if !seed.contains(&record.name) {
                names.push(record.name);
            }
        }
        Ok(names)
    }

    pub fn is_known(&self, name: &str) -> Result<bool, String> {
        Ok(self.seed_names().contains(name) || self.load(name)?.is_some())
    }

    /// The record's state, else ACTIVE for a seed scope, else `None`.
    pub fn state_of(&self, name: &str) -> Result<Option<ScopeState>, String> {
        Ok(match self.load(name)? {
            Some(record) => Some(record.state),
            None => self
                .seed_names()
                .contains(name)
                .then_some(ScopeState::Active),
        })
    }

    /// Java's `resolveScope` check: only a known, ACTIVE scope accepts a module.
    pub fn check_deployable(&self, scope: &str, module_id: &str) -> Result<(), String> {
        match self.state_of(scope)? {
            Some(ScopeState::Active) => Ok(()),
            Some(_) => Err(format!(
                "scope '{scope}' is not ACTIVE (closed/detached) — reopen it via the scope admin API (module '{module_id}')"
            )),
            None => Err(format!(
                "unknown scope '{scope}' — declare it in protean.worker.db.scopes or create it via the scope admin API (module '{module_id}')"
            )),
        }
    }

    /// Writes the record atomically.
    pub fn save(&self, record: &ScopeRecord) -> Result<(), String> {
        validate_scope(&record.name)?;
        let failed = |error: std::io::Error| format!("failed to save scope: {}: {error}", record.name);
        fs::create_dir_all(&self.directory).map_err(failed)?;
        let bytes = serde_json::to_vec_pretty(record).map_err(|error| error.to_string())?;
        let target = self.directory.join(format!("{}.json", record.name));
        let temporary = self
            .directory
            .join(format!("{}.{}.tmp", record.name, std::process::id()));
        let result = (|| {
            let mut file = fs::File::create(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&temporary, &target)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result.map_err(failed)
    }

    pub fn remove(&self, name: &str) -> Result<(), String> {
        validate_scope(name)?;
        match fs::remove_file(self.directory.join(format!("{name}.json"))) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!("failed to delete scope: {name}: {error}")),
        }
    }

    /// Every known scope as a record; a seed scope without one is ACTIVE under `default_dialect_id`.
    pub fn list_all(&self, default_dialect_id: &str) -> Result<Vec<ScopeRecord>, String> {
        self.known_names()?
            .into_iter()
            .map(|name| {
                Ok(self.load(&name)?.unwrap_or(ScopeRecord {
                    name,
                    state: ScopeState::Active,
                    dialect_id: Some(default_dialect_id.to_owned()),
                }))
            })
            .collect()
    }
}

/// The module operations a scope admin needs: the topology's control-plane source, so OCI keeps
/// its pair-retiring fence when a scope's modules are taken down.
pub trait ScopeModules: ModuleListSource + UninstallSource {}
impl<T: ModuleListSource + UninstallSource + ?Sized> ScopeModules for T {}

/// Protean's `ScopeAdminService` (design 29): the scope lifecycle behind `/platform/scopes` and
/// the `protean.scope_*` tools.
pub struct DbScopeAdmin<P: DbScopeProvisioner> {
    credentials: Arc<DbScopeCredentialLifecycle<P>>,
    modules: Arc<dyn ScopeModules>,
    allow_destroy: AtomicBool,
    operations: Mutex<()>,
}

impl<P: DbScopeProvisioner + 'static> DbScopeAdmin<P> {
    /// A scope detached by an earlier build carries only the private marker; it becomes a
    /// DETACHED record so the registry and the deploy gate agree.
    pub fn new(
        credentials: Arc<DbScopeCredentialLifecycle<P>>,
        modules: Arc<dyn ScopeModules>,
    ) -> Result<Self, String> {
        let registry = credentials.registry().clone();
        for name in registry.known_names()? {
            if credentials.is_detached(&name)
                && registry.state_of(&name)? != Some(ScopeState::Detached)
            {
                registry.save(&ScopeRecord {
                    state: ScopeState::Detached,
                    dialect_id: registry
                        .load(&name)?
                        .and_then(|record| record.dialect_id)
                        .or_else(|| Some(credentials.provisioner.dialect_id().to_owned())),
                    name,
                })?;
            }
        }
        Ok(Self {
            credentials,
            modules,
            allow_destroy: AtomicBool::new(false),
            operations: Mutex::new(()),
        })
    }

    /// Binds `worker.db.allow-destroy` (LIVE), the destroy guard.
    pub fn bind_config(
        self: &Arc<Self>,
        registry: &mut protrus_config::ConfigRegistry,
    ) -> Result<(), String> {
        let reader = self.clone();
        let writer = self.clone();
        registry.bind(
            "worker.db.allow-destroy",
            Arc::new(protrus_config::FnCell {
                get: move || serde_json::json!(reader.allow_destroy.load(Ordering::SeqCst)),
                set: move |value: &serde_json::Value| {
                    writer
                        .allow_destroy
                        .store(value.as_bool().unwrap_or(false), Ordering::SeqCst)
                },
            }),
        )
    }

    pub fn set_allow_destroy(&self, allowed: bool) {
        self.allow_destroy.store(allowed, Ordering::SeqCst);
    }

    fn registry(&self) -> &ScopeRegistry {
        self.credentials.registry()
    }

    fn dialect_id(&self) -> &'static str {
        self.credentials.provisioner.dialect_id()
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, ()>, ScopeError> {
        self.operations
            .lock()
            .map_err(|_| ScopeError::Internal("scope admin lock poisoned".into()))
    }

    fn module_ids_in(&self, name: &str) -> Result<Vec<protrus_core::ModuleId>, ScopeError> {
        Ok(self
            .modules
            .active_modules()
            .map_err(ScopeError::Internal)?
            .into_iter()
            .filter(|record| record.scope.as_deref() == Some(name))
            .map(|record| record.module_id)
            .collect())
    }

    fn view(&self, record: ScopeRecord) -> Result<ScopeView, ScopeError> {
        let modules = self.module_ids_in(&record.name)?.len();
        Ok(ScopeView {
            name: record.name,
            state: record.state,
            dialect_id: record.dialect_id,
            modules,
        })
    }

    fn current(&self, name: &str) -> Result<ScopeView, ScopeError> {
        self.get(name)?
            .ok_or_else(|| ScopeError::Internal(format!("scope '{name}' vanished")))
    }

    fn save(&self, name: &str, state: ScopeState) -> Result<(), ScopeError> {
        self.registry()
            .save(&ScopeRecord {
                name: name.to_owned(),
                state,
                dialect_id: Some(self.dialect_id().to_owned()),
            })
            .map_err(ScopeError::Internal)
    }

    fn require_name(name: &str) -> Result<(), ScopeError> {
        if name.trim().is_empty() {
            return Err(ScopeError::InvalidArgument("scope name must not be blank".into()));
        }
        Ok(())
    }

    fn require_known(&self, name: &str) -> Result<(), ScopeError> {
        Self::require_name(name)?;
        if !self.registry().is_known(name).map_err(ScopeError::Internal)? {
            return Err(ScopeError::InvalidArgument(format!("unknown scope '{name}'")));
        }
        Ok(())
    }

    /// Uninstalls every module bound to the scope and drops its cached credential so a later
    /// deploy provisions it again. Returns how many modules were taken down.
    fn take_down_modules(&self, name: &str) -> Result<usize, ScopeError> {
        let module_ids = self.module_ids_in(name)?;
        for module_id in &module_ids {
            self.modules
                .uninstall(module_id)
                .map_err(ScopeError::Internal)?;
        }
        self.credentials
            .remove_credential(name)
            .map_err(ScopeError::Internal)?;
        Ok(module_ids.len())
    }
}

fn scope_admin_event(operation: &str, scope: &str, modules: Option<usize>) {
    let modules = modules.map_or_else(String::new, |count| format!(",\"modules\":{count}"));
    eprintln!(
        "{{\"event\":\"protrus_scope_admin\",\"operation\":\"{operation}\",\"scope\":{}{modules}}}",
        serde_json::Value::String(scope.to_owned())
    );
}

impl<P: DbScopeProvisioner + 'static> ScopeAdminSource for DbScopeAdmin<P> {
    fn list(&self) -> Result<Vec<ScopeView>, ScopeError> {
        self.registry()
            .list_all(self.dialect_id())
            .map_err(ScopeError::Internal)?
            .into_iter()
            .map(|record| self.view(record))
            .collect()
    }

    fn get(&self, name: &str) -> Result<Option<ScopeView>, ScopeError> {
        if !self.registry().is_known(name).map_err(ScopeError::Internal)? {
            return Ok(None);
        }
        let record = self
            .registry()
            .load(name)
            .map_err(ScopeError::Internal)?
            .unwrap_or(ScopeRecord {
                name: name.to_owned(),
                state: ScopeState::Active,
                dialect_id: Some(self.dialect_id().to_owned()),
            });
        self.view(record).map(Some)
    }

    /// Creates or reopens the scope as ACTIVE; the schema is provisioned on the next deploy.
    fn create(&self, name: &str) -> Result<ScopeView, ScopeError> {
        Self::require_name(name)?;
        validate_scope(name).map_err(ScopeError::InvalidArgument)?;
        let _guard = self.lock()?;
        self.save(name, ScopeState::Active)?;
        self.credentials.open(name).map_err(ScopeError::Internal)?;
        scope_admin_event("create", name, None);
        self.current(name)
    }

    fn close(&self, name: &str) -> Result<ScopeView, ScopeError> {
        self.require_known(name)?;
        let _guard = self.lock()?;
        self.save(name, ScopeState::Closed)?;
        scope_admin_event("close", name, None);
        self.current(name)
    }

    fn open(&self, name: &str) -> Result<ScopeView, ScopeError> {
        self.require_known(name)?;
        let _guard = self.lock()?;
        self.save(name, ScopeState::Active)?;
        self.credentials.open(name).map_err(ScopeError::Internal)?;
        scope_admin_event("open", name, None);
        self.current(name)
    }

    fn detach(&self, name: &str) -> Result<ScopeView, ScopeError> {
        self.require_known(name)?;
        let _guard = self.lock()?;
        let undeployed = self.take_down_modules(name)?;
        self.credentials.detach(name).map_err(ScopeError::Internal)?;
        self.save(name, ScopeState::Detached)?;
        scope_admin_event("detach", name, Some(undeployed));
        self.current(name)
    }

    /// Guarded by `worker.db.allow-destroy` and `confirm == name`; detaches first so no new
    /// login can open during teardown, then drops the schema and role.
    fn destroy(&self, name: &str, confirm: Option<&str>) -> Result<(), ScopeError> {
        self.require_known(name)?;
        if !self.allow_destroy.load(Ordering::SeqCst) {
            return Err(ScopeError::StateConflict(
                "scope destroy is disabled — data deletion requires protean.worker.db.allow-destroy=true (DBA-owned action)".into(),
            ));
        }
        if confirm != Some(name) {
            return Err(ScopeError::StateConflict(format!(
                "destroy confirmation mismatch: pass confirm='{name}' to acknowledge irreversible deletion of scope '{name}'"
            )));
        }
        let _guard = self.lock()?;
        let undeployed = self.take_down_modules(name)?;
        self.credentials.detach(name).map_err(ScopeError::Internal)?;
        self.credentials.destroy(name).map_err(ScopeError::Internal)?;
        self.registry().remove(name).map_err(ScopeError::Internal)?;
        scope_admin_event("destroy", name, Some(undeployed));
        if self.registry().seed_names().contains(name) {
            // Java warns that a seed scope is deployable again at once (as an empty ACTIVE scope).
            scope_admin_event("destroyed_seed_scope_still_deployable", name, None);
        }
        Ok(())
    }
}

fn rewrite_loopback_database_host(url: &str, container_db_host: &str) -> String {
    if container_db_host.trim().is_empty() {
        return url.to_owned();
    }
    let Some((scheme, remainder)) = url.split_once("://") else {
        return url.to_owned();
    };
    let authority_end = remainder.find(['/', '?', '#']).unwrap_or(remainder.len());
    let authority = &remainder[..authority_end];
    let (userinfo, host_port) = authority
        .rsplit_once('@')
        .map_or((None, authority), |(userinfo, host_port)| {
            (Some(userinfo), host_port)
        });
    let (host, port) = if let Some(bracket_end) = host_port.find(']') {
        (&host_port[..=bracket_end], &host_port[bracket_end + 1..])
    } else if let Some((host, _port)) = host_port.rsplit_once(':') {
        (host, &host_port[host.len()..])
    } else {
        (host_port, "")
    };
    if host != "localhost" && host != "127.0.0.1" {
        return url.to_owned();
    }
    let mut rewritten = format!("{scheme}://");
    if let Some(userinfo) = userinfo {
        rewritten.push_str(userinfo);
        rewritten.push('@');
    }
    rewritten.push_str(container_db_host);
    rewritten.push_str(port);
    rewritten.push_str(&remainder[authority_end..]);
    rewritten
}

fn write_marker(path: &Path) -> Result<(), String> {
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path).map_err(|error| error.to_string())?;
    file.sync_all().map_err(|error| error.to_string())
}

fn write_container_secret_file(path: &Path, bytes: &[u8]) -> Result<(), String> {
    static SECRET_FILE_SEQUENCE: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(1);
    let temporary = path.with_extension(format!(
        "{}.{}.tmp",
        std::process::id(),
        SECRET_FILE_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o444);
    }
    let result = (|| {
        let mut file = options
            .open(&temporary)
            .map_err(|error| error.to_string())?;
        file.write_all(bytes).map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        fs::rename(&temporary, path).map_err(|error| error.to_string())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

pub(crate) fn validate_scope(scope: &str) -> Result<(), String> {
    if scope.is_empty()
        || scope.len() > 48
        || !scope
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        || !scope.as_bytes()[0].is_ascii_lowercase()
    {
        return Err("scope must start with a lowercase letter and contain only lowercase letters, digits, or hyphens (max 48)".into());
    }
    Ok(())
}

fn write_secret_file(path: &Path, credentials: &ProvisionedDbCredentials) -> Result<(), String> {
    let bytes = serde_json::to_vec(credentials).map_err(|error| error.to_string())?;
    static SECRET_FILE_SEQUENCE: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(1);
    let temporary = path.with_extension(format!(
        "{}.{}.tmp",
        std::process::id(),
        SECRET_FILE_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let result = (|| {
        let mut file = options
            .open(&temporary)
            .map_err(|error| error.to_string())?;
        file.write_all(&bytes).map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        fs::rename(&temporary, path).map_err(|error| error.to_string())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FakeProvisioner(AtomicUsize);
    impl DbScopeProvisioner for FakeProvisioner {
        fn dialect_id(&self) -> &'static str {
            POSTGRES_DIALECT_ID
        }
        fn provision(&self, scope: &str) -> Result<ProvisionedDbCredentials, String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ProvisionedDbCredentials {
                scope: scope.into(),
                url: "postgres://127.0.0.1/db".into(),
                username: scope.into(),
                password: "fixture-secret".into(),
            })
        }
        fn detach(&self, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn destroy(&self, _: &str) -> Result<(), String> {
            Ok(())
        }
    }

    #[test]
    fn scope_credentials_are_reused_private_and_removed_on_detach() {
        let root = std::env::temp_dir().join(format!("protrus-db-scope-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let provisioner = Arc::new(FakeProvisioner(AtomicUsize::new(0)));
        let lifecycle = DbScopeCredentialLifecycle::new(
            provisioner.clone(),
            &root,
            Arc::new(ScopeRegistry::new(&root, BTreeSet::new())),
        )
        .unwrap();
        let first = lifecycle.ensure("tenant-a").unwrap();
        let second = lifecycle.ensure("tenant-a").unwrap();
        assert_eq!(first, second);
        assert_eq!(provisioner.0.load(Ordering::SeqCst), 1);
        let document: ProvisionedDbCredentials =
            serde_json::from_slice(&fs::read(&first.path).unwrap()).unwrap();
        assert_eq!(document.password, "fixture-secret");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&first.path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(
                fs::metadata(&root).unwrap().permissions().mode() & 0o777,
                0o700
            );
        }
        lifecycle.detach("tenant-a").unwrap();
        assert!(!first.path.exists());
        let _ = fs::remove_dir_all(root);
    }


    fn temp_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("protrus-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        root
    }

    #[derive(Default)]
    struct FakeModules(Mutex<Vec<protrus_core::ModuleRecord>>);
    impl FakeModules {
        fn deploy(&self, id: &str, scope: &str) {
            self.0.lock().unwrap().push(protrus_core::ModuleRecord {
                module_id: protrus_core::ModuleId::parse(id).unwrap(),
                revision: protrus_core::Revision(1),
                scope: Some(scope.into()),
                artifact_digest: "digest".into(),
                dependency_generations: vec![],
                provided_generation: None,
                observed_binding: None,
                sticky_reason: None,
                routes: vec![],
                pending_cleanup: vec![],
                desired_state: protrus_core::DesiredState::Active,
                observed_state: protrus_core::ObservedState::Active,
            });
        }
    }
    impl ModuleListSource for FakeModules {
        fn active_modules(&self) -> Result<Vec<protrus_core::ModuleRecord>, String> {
            Ok(self.0.lock().unwrap().clone())
        }
    }
    impl UninstallSource for FakeModules {
        fn uninstall(&self, id: &protrus_core::ModuleId) -> Result<(), String> {
            self.0.lock().unwrap().retain(|record| &record.module_id != id);
            Ok(())
        }
    }

    fn admin(
        root: &Path,
        seed: &[&str],
    ) -> (Arc<DbScopeAdmin<FakeProvisioner>>, Arc<FakeModules>) {
        let registry = Arc::new(ScopeRegistry::new(
            root,
            seed.iter().map(|name| (*name).to_owned()).collect(),
        ));
        let credentials = Arc::new(
            DbScopeCredentialLifecycle::new(
                Arc::new(FakeProvisioner(AtomicUsize::new(0))),
                root.join("secrets"),
                registry,
            )
            .unwrap(),
        );
        let modules = Arc::new(FakeModules::default());
        let admin = DbScopeAdmin::new(credentials, modules.clone()).unwrap();
        (Arc::new(admin), modules)
    }

    #[test]
    fn seed_scopes_are_known_and_active_without_a_record() {
        let root = temp_root("scope-seed");
        let registry = ScopeRegistry::new(&root, BTreeSet::from(["default".to_owned()]));
        assert_eq!(registry.state_of("default").unwrap(), Some(ScopeState::Active));
        assert!(registry.check_deployable("default", "hello").is_ok());
        assert_eq!(
            registry.check_deployable("other", "hello").unwrap_err(),
            "unknown scope 'other' — declare it in protean.worker.db.scopes or create it via the scope admin API (module 'hello')"
        );
        // A name outside the scope rule is never read from disk.
        assert!(!registry.is_known("../default").unwrap());
        assert_eq!(
            registry.list_all(POSTGRES_DIALECT_ID).unwrap(),
            vec![ScopeRecord {
                name: "default".into(),
                state: ScopeState::Active,
                dialect_id: Some("postgresql".into()),
            }]
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn the_seed_defaults_to_default_and_follows_the_live_key() {
        let root = temp_root("scope-seed-key");
        let registry = Arc::new(ScopeRegistry::new(&root, BTreeSet::new()));
        // Java's `seedNames`: an empty `worker.db.scopes` is the single `default` scope.
        assert_eq!(
            registry.seed_names(),
            BTreeSet::from(["default".to_owned()])
        );

        let mut config = protrus_config::ConfigRegistry::protean();
        config
            .initialize(
                "worker.db.scopes",
                &serde_json::json!(["orders", "billing"]),
            )
            .unwrap();
        registry.bind_seed(&mut config).unwrap();
        assert!(registry.check_deployable("orders", "hello").is_ok());
        assert!(registry.check_deployable("default", "hello").is_err());

        // LIVE: a `config.set` applies to the next deploy, and an empty list is `default` again.
        let service = protrus_config::ConfigService::new(config);
        let set = |value: serde_json::Value| {
            let patch = serde_json::Map::from_iter([("worker.db.scopes".to_owned(), value)]);
            service.apply(&patch, "test")
        };
        set(serde_json::json!(["billing"]));
        assert!(registry.check_deployable("orders", "hello").is_err());
        assert_eq!(
            service.get("worker.db.scopes").unwrap().value,
            serde_json::json!(["billing"])
        );
        set(serde_json::json!([]));
        assert!(registry.check_deployable("default", "hello").is_ok());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn first_provision_records_the_scope_active_with_its_dialect() {
        let root = temp_root("scope-mark-active");
        let (admin, _) = admin(&root, &["default"]);
        admin.credentials.ensure("default").unwrap();
        let record: serde_json::Value =
            serde_json::from_slice(&fs::read(root.join("scopes/default.json")).unwrap()).unwrap();
        assert_eq!(
            record,
            serde_json::json!({"name": "default", "state": "ACTIVE", "dialectId": "postgresql"})
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn scope_state_machine_follows_protean_scope_admin_service() {
        let root = temp_root("scope-admin");
        let (admin, modules) = admin(&root, &["default"]);
        let created = admin.create("tenant-a").unwrap();
        assert_eq!(
            created,
            ScopeView {
                name: "tenant-a".into(),
                state: ScopeState::Active,
                dialect_id: Some("postgresql".into()),
                modules: 0,
            }
        );
        let names: Vec<_> = admin.list().unwrap().into_iter().map(|view| view.name).collect();
        assert_eq!(names, ["default", "tenant-a"]);

        modules.deploy("hello", "tenant-a");
        assert_eq!(admin.get("tenant-a").unwrap().unwrap().modules, 1);
        assert_eq!(admin.close("tenant-a").unwrap().state, ScopeState::Closed);
        assert_eq!(
            admin
                .credentials
                .registry()
                .check_deployable("tenant-a", "hello")
                .unwrap_err(),
            "scope 'tenant-a' is not ACTIVE (closed/detached) — reopen it via the scope admin API (module 'hello')"
        );
        // Closing keeps running modules.
        assert_eq!(admin.get("tenant-a").unwrap().unwrap().modules, 1);
        assert_eq!(admin.open("tenant-a").unwrap().state, ScopeState::Active);

        let detached = admin.detach("tenant-a").unwrap();
        assert_eq!((detached.state, detached.modules), (ScopeState::Detached, 0));
        assert!(admin.credentials.is_detached("tenant-a"));
        // `create` reopens a detached scope.
        assert_eq!(admin.create("tenant-a").unwrap().state, ScopeState::Active);
        assert!(!admin.credentials.is_detached("tenant-a"));

        assert_eq!(admin.get("missing").unwrap(), None);
        assert_eq!(
            admin.close("missing").unwrap_err(),
            ScopeError::InvalidArgument("unknown scope 'missing'".into())
        );
        assert_eq!(
            admin.create(" ").unwrap_err(),
            ScopeError::InvalidArgument("scope name must not be blank".into())
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn scope_create_rejects_names_outside_the_scope_rule() {
        let root = temp_root("scope-name-rule");
        let (admin, _) = admin(&root, &["default"]);
        assert!(matches!(
            admin.create("Tenant_A"),
            Err(ScopeError::InvalidArgument(detail)) if detail.starts_with("scope must start with a lowercase letter")
        ));
        assert!(!root.join("scopes/Tenant_A.json").exists());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn scope_destroy_is_guarded_by_allow_destroy_and_confirmation() {
        let root = temp_root("scope-destroy");
        let (admin, modules) = admin(&root, &["default"]);
        admin.create("tenant-a").unwrap();
        modules.deploy("hello", "tenant-a");
        assert_eq!(
            admin.destroy("tenant-a", Some("tenant-a")).unwrap_err(),
            ScopeError::StateConflict(
                "scope destroy is disabled — data deletion requires protean.worker.db.allow-destroy=true (DBA-owned action)".into()
            )
        );
        let mut config = protrus_config::ConfigRegistry::protean();
        admin.bind_config(&mut config).unwrap();
        config
            .initialize("worker.db.allow-destroy", &serde_json::json!(true))
            .unwrap();
        assert_eq!(
            config.get("protean.worker.db.allow-destroy").unwrap().value(),
            serde_json::json!(true)
        );
        assert_eq!(
            admin.destroy("tenant-a", Some("tenant-b")).unwrap_err(),
            ScopeError::StateConflict(
                "destroy confirmation mismatch: pass confirm='tenant-a' to acknowledge irreversible deletion of scope 'tenant-a'".into()
            )
        );
        assert_eq!(admin.get("tenant-a").unwrap().unwrap().modules, 1);
        admin.destroy("tenant-a", Some("tenant-a")).unwrap();
        assert_eq!(admin.get("tenant-a").unwrap(), None);
        assert!(modules.active_modules().unwrap().is_empty());
        // A destroyed seed scope is deployable again at once, as Java warns.
        admin.destroy("default", Some("default")).unwrap();
        assert_eq!(admin.get("default").unwrap().unwrap().state, ScopeState::Active);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn a_detach_marker_from_an_earlier_build_becomes_a_detached_record() {
        let root = temp_root("scope-marker-migration");
        fs::create_dir_all(root.join("secrets")).unwrap();
        write_marker(&root.join("secrets/detached-default")).unwrap();
        let (admin, _) = admin(&root, &["default"]);
        assert_eq!(admin.get("default").unwrap().unwrap().state, ScopeState::Detached);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn invalid_scope_is_rejected_before_provisioning() {
        let root =
            std::env::temp_dir().join(format!("protrus-db-scope-invalid-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let provisioner = Arc::new(FakeProvisioner(AtomicUsize::new(0)));
        let lifecycle = DbScopeCredentialLifecycle::new(
            provisioner.clone(),
            &root,
            Arc::new(ScopeRegistry::new(&root, BTreeSet::new())),
        )
        .unwrap();
        assert!(lifecycle.ensure("../escape").is_err());
        assert_eq!(provisioner.0.load(Ordering::SeqCst), 0);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn container_database_url_rewrites_only_loopback_host() {
        assert_eq!(
            rewrite_loopback_database_host(
                "postgres://127.0.0.1:5433/db?sslmode=disable",
                "pg-service"
            ),
            "postgres://pg-service:5433/db?sslmode=disable"
        );
        assert_eq!(
            rewrite_loopback_database_host("postgres://db.internal:5432/db", "pg-service"),
            "postgres://db.internal:5432/db"
        );
        assert_eq!(
            rewrite_loopback_database_host("postgres://localhost/db", ""),
            "postgres://localhost/db"
        );
    }
}

#[cfg(test)]
mod postgres_integration_tests {
    use super::*;
    use std::{process::Command, thread, time::Duration};

    struct PostgresContainer(String);

    impl Drop for PostgresContainer {
        fn drop(&mut self) {
            let _ = Command::new("docker").args(["rm", "-f", &self.0]).output();
        }
    }

    fn docker(args: &[&str]) -> Option<String> {
        let output = Command::new("docker").args(args).output().ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
    }

    #[test]
    fn postgres_provision_detach_reprovision_and_destroy() {
        if docker(&["info", "--format", "{{.ServerVersion}}"]).is_none() {
            return;
        }
        let name = format!("protrus-pg-{}", std::process::id());
        let Some(container_id) = docker(&[
            "run",
            "-d",
            "--rm",
            "--name",
            &name,
            "-e",
            "POSTGRES_PASSWORD=protrus-test-admin",
            "-p",
            "127.0.0.1::5432",
            "postgres:16-alpine",
        ]) else {
            return;
        };
        let _container = PostgresContainer(container_id);
        let Some(port) = docker(&[
            "inspect",
            "--format",
            "{{(index (index .NetworkSettings.Ports \"5432/tcp\") 0).HostPort}}",
            &name,
        ]) else {
            return;
        };
        let provisioner = PostgresDbScopeProvisioner::new(
            format!("postgres://127.0.0.1:{port}/postgres"),
            "postgres".into(),
            "protrus-test-admin".into(),
        )
        .unwrap();

        let mut last_error = String::new();
        let first = (0..30)
            .find_map(|_| match provisioner.provision("p4-scope") {
                Ok(credentials) => Some(credentials),
                Err(error) => {
                    last_error = error;
                    thread::sleep(Duration::from_millis(300));
                    None
                }
            })
            .unwrap_or_else(|| panic!("PostgreSQL did not provision scope: {last_error}"));
        // Java's `detachScope` is a no-op for a role that was never provisioned.
        provisioner.detach("never-provisioned").unwrap();
        let mut scoped: postgres::Config = first.url.parse().unwrap();
        scoped.user(&first.username).password(&first.password);
        let mut client = scoped.connect(postgres::NoTls).unwrap();
        client
            .batch_execute("CREATE TABLE isolated (v integer); INSERT INTO isolated VALUES (42)")
            .unwrap();
        assert_eq!(
            client
                .query_one("SELECT v FROM isolated", &[])
                .unwrap()
                .get::<_, i32>(0),
            42
        );
        assert!(
            client
                .batch_execute("CREATE TABLE public.should_not_exist (v integer)")
                .is_err()
        );
        drop(client);

        provisioner.detach("p4-scope").unwrap();
        assert!(scoped.connect(postgres::NoTls).is_err());
        let second = provisioner.provision("p4-scope").unwrap();
        assert_ne!(first.password, second.password);
        let mut scoped: postgres::Config = second.url.parse().unwrap();
        scoped.user(&second.username).password(&second.password);
        assert_eq!(
            scoped
                .connect(postgres::NoTls)
                .unwrap()
                .query_one("SELECT v FROM isolated", &[])
                .unwrap()
                .get::<_, i32>(0),
            42
        );
        provisioner.destroy("p4-scope").unwrap();
        assert!(scoped.connect(postgres::NoTls).is_err());
    }

    /// Protean's `DbScopeProvisioner` re-reads the admin coordinates at each operation, so a
    /// rotation through `worker.db.admin-*` applies to the next provision without a restart.
    #[test]
    fn rotated_admin_keys_apply_to_the_next_provision() {
        if docker(&["info", "--format", "{{.ServerVersion}}"]).is_none() {
            return;
        }
        let name = format!("protrus-pg-rotate-{}", std::process::id());
        let Some(container_id) = docker(&[
            "run",
            "-d",
            "--rm",
            "--name",
            &name,
            "-e",
            "POSTGRES_PASSWORD=protrus-test-admin",
            "-p",
            "127.0.0.1::5432",
            "postgres:16-alpine",
        ]) else {
            return;
        };
        let _container = PostgresContainer(container_id);
        let Some(port) = docker(&[
            "inspect",
            "--format",
            "{{(index (index .NetworkSettings.Ports \"5432/tcp\") 0).HostPort}}",
            &name,
        ]) else {
            return;
        };
        let provisioner = Arc::new(
            PostgresDbScopeProvisioner::new(
                format!("postgres://127.0.0.1:{port}/postgres"),
                "postgres".into(),
                "protrus-test-admin".into(),
            )
            .unwrap(),
        );
        let mut registry = protrus_config::ConfigRegistry::protean();
        provisioner.bind_admin_keys(&mut registry).unwrap();
        let service = protrus_config::ConfigService::new(registry);
        let mut last_error = String::new();
        (0..30)
            .find_map(|_| match provisioner.provision("rotate-ready") {
                Ok(credentials) => Some(credentials),
                Err(error) => {
                    last_error = error;
                    thread::sleep(Duration::from_millis(300));
                    None
                }
            })
            .unwrap_or_else(|| panic!("PostgreSQL did not provision scope: {last_error}"));

        let set = |patch: serde_json::Value| {
            assert!(service.apply(&serde_json::from_value(patch).unwrap(), "test").applied);
        };
        set(serde_json::json!({"worker.db.admin-password": "wrong-admin-password"}));
        let error = provisioner.provision("rotate-scope").unwrap_err();
        assert!(!error.contains("wrong-admin-password"), "{error}");

        set(serde_json::json!({
            "worker.db.admin-password": "protrus-test-admin",
            "worker.db.admin-url": format!("postgres://localhost:{port}/postgres")
        }));
        let credentials = provisioner.provision("rotate-scope").unwrap();
        // The scope reports the URL its login was created on.
        assert_eq!(credentials.url, format!("postgres://localhost:{port}/postgres"));
        provisioner.destroy("rotate-scope").unwrap();
        provisioner.destroy("rotate-ready").unwrap();
    }

    #[test]
    fn failed_provisioning_does_not_echo_the_role_password() {
        if docker(&["info", "--format", "{{.ServerVersion}}"]).is_none() {
            return;
        }
        let name = format!("protrus-pg-leak-{}", std::process::id());
        let Some(container_id) = docker(&[
            "run",
            "-d",
            "--rm",
            "--name",
            &name,
            "-e",
            "POSTGRES_PASSWORD=protrus-test-admin",
            "-p",
            "127.0.0.1::5432",
            "postgres:16-alpine",
        ]) else {
            return;
        };
        let _container = PostgresContainer(container_id);
        let Some(port) = docker(&[
            "inspect",
            "--format",
            "{{(index (index .NetworkSettings.Ports \"5432/tcp\") 0).HostPort}}",
            &name,
        ]) else {
            return;
        };
        let url = format!("postgres://127.0.0.1:{port}/postgres");
        let mut superuser: postgres::Config = url.parse().unwrap();
        superuser.user("postgres").password("protrus-test-admin");
        let mut admin = (0..30)
            .find_map(|_| {
                superuser.connect(postgres::NoTls).ok().or_else(|| {
                    thread::sleep(Duration::from_millis(300));
                    None
                })
            })
            .expect("PostgreSQL did not accept connections");
        // An operator-supplied admin that may create schemas but not roles.
        admin
            .batch_execute(
                "CREATE ROLE limited_admin LOGIN PASSWORD 'limited-admin'; \
                 GRANT CREATE ON DATABASE postgres TO limited_admin",
            )
            .unwrap();
        let provisioner =
            PostgresDbScopeProvisioner::new(url, "limited_admin".into(), "limited-admin".into())
                .unwrap();

        let error = provisioner
            .provision("leak-scope")
            .expect_err("an admin without CREATEROLE cannot provision a scope role");
        assert!(
            !error.to_ascii_uppercase().contains("PASSWORD"),
            "provisioning error echoed the role statement: {error}"
        );
        assert!(
            error.contains("42501"),
            "error should keep the SQLSTATE: {error}"
        );
    }
}
