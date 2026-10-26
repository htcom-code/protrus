use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

/// PostgreSQL schema + login implementation. The admin URL must omit embedded credentials;
/// the privileged identity is supplied separately and is never returned to a worker.
pub struct PostgresDbScopeProvisioner {
    database_url: String,
    admin_user: String,
    admin_password: String,
}

impl PostgresDbScopeProvisioner {
    pub fn new(
        database_url: String,
        admin_user: String,
        admin_password: String,
    ) -> Result<Self, String> {
        if database_url.contains('@') && database_url.contains("://") {
            let authority = database_url
                .split("://")
                .nth(1)
                .unwrap_or_default()
                .split('/')
                .next()
                .unwrap_or_default();
            if authority.contains('@') {
                return Err("PostgreSQL admin URL must not embed credentials".into());
            }
        }
        Ok(Self {
            database_url,
            admin_user,
            admin_password,
        })
    }

    fn connect(&self) -> Result<postgres::Client, String> {
        let mut config: postgres::Config = self
            .database_url
            .parse()
            .map_err(|error| format!("invalid PostgreSQL URL: {error}"))?;
        config.user(&self.admin_user).password(&self.admin_password);
        config
            .connect(postgres::NoTls)
            .map_err(|error| describe_postgres_error(&error))
    }
}

impl DbScopeProvisioner for PostgresDbScopeProvisioner {
    fn provision(&self, scope: &str) -> Result<ProvisionedDbCredentials, String> {
        validate_scope(scope)?;
        let mut entropy = [0_u8; 24];
        getrandom::fill(&mut entropy).map_err(|error| error.to_string())?;
        let password = entropy
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let mut admin = self.connect()?;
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
            url: self.database_url.clone(),
            username: scope.into(),
            password,
        })
    }

    fn detach(&self, scope: &str) -> Result<(), String> {
        validate_scope(scope)?;
        self.connect()?
            .batch_execute(&format!(
                "ALTER ROLE {} WITH NOLOGIN",
                quote_identifier(scope)
            ))
            .map_err(|error| describe_postgres_error(&error))
    }

    fn destroy(&self, scope: &str) -> Result<(), String> {
        validate_scope(scope)?;
        let mut admin = self.connect()?;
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
}

impl<P: DbScopeProvisioner> DbScopeCredentialLifecycle<P> {
    pub fn new(provisioner: Arc<P>, secret_directory: impl Into<PathBuf>) -> Result<Self, String> {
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
        })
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

    fn remove_credential(&self, scope: &str) -> Result<(), String> {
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
        let lifecycle = DbScopeCredentialLifecycle::new(provisioner.clone(), &root).unwrap();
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

    #[test]
    fn invalid_scope_is_rejected_before_provisioning() {
        let root =
            std::env::temp_dir().join(format!("protrus-db-scope-invalid-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let provisioner = Arc::new(FakeProvisioner(AtomicUsize::new(0)));
        let lifecycle = DbScopeCredentialLifecycle::new(provisioner.clone(), &root).unwrap();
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
