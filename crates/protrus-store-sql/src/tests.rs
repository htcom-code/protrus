use super::*;
use protrus_core::{ObservedState, Revision};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn record(id: &str, revision: u64, desired_state: DesiredState) -> ModuleRecord {
    ModuleRecord {
        module_id: ModuleId::parse(id).unwrap(),
        revision: Revision(revision),
        scope: None,
        artifact_digest: format!("sha256:{id}-{revision}"),
        dependency_generations: vec![],
        provided_generation: None,
        observed_binding: None,
        sticky_reason: None,
        routes: vec![],
        pending_cleanup: vec![],
        desired_state,
        observed_state: ObservedState::Active,
    }
}

fn sqlite_url() -> (String, std::path::PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "protrus-sql-store-{}-{}.db",
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_file(&path);
    (format!("sqlite://{}?mode=rwc", path.display()), path)
}

/// Protean `JdbcModuleStoreTest` and the file store's contract: history newest first, the
/// current row follows the last save, and the listings filter on the desired state.
fn contract(store: &SqlModuleStore) {
    let id = ModuleId::parse("hello").unwrap();
    assert_eq!(store.load(&id).unwrap(), None);
    assert!(store.history(&id).unwrap().is_empty());

    store.save(&record("hello", 1, DesiredState::Active)).unwrap();
    store.save(&record("hello", 2, DesiredState::Active)).unwrap();
    assert_eq!(store.load(&id).unwrap().unwrap().revision, Revision(2));
    let history: Vec<_> = store.history(&id).unwrap().iter().map(|r| r.revision.0).collect();
    assert_eq!(history, vec![2, 1]);

    // Saving a revision again replaces its history entry, as the file store overwrites it.
    let mut sticky = record("hello", 2, DesiredState::Active);
    sticky.sticky_reason = Some("lib rebind failed".into());
    store.save(&sticky).unwrap();
    assert_eq!(store.history(&id).unwrap().len(), 2);
    assert_eq!(store.load(&id).unwrap().unwrap(), sticky);

    store.save(&record("pending", 1, DesiredState::PendingApproval)).unwrap();
    store.save(&record("gone", 1, DesiredState::Inactive)).unwrap();
    store.save(&record("alpha", 1, DesiredState::Active)).unwrap();
    let ids = |records: Vec<ModuleRecord>| {
        records.into_iter().map(|r| r.module_id.as_str().to_owned()).collect::<Vec<_>>()
    };
    assert_eq!(ids(store.list_active().unwrap()), vec!["alpha", "hello"]);
    assert_eq!(ids(store.list_current().unwrap()), vec!["alpha", "hello", "pending"]);

    // A whole record round-trips, large fields included.
    let mut large = record("large", 1, DesiredState::Active);
    large.sticky_reason = Some("y".repeat(200 * 1024));
    store.save(&large).unwrap();
    assert_eq!(store.load(&large.module_id).unwrap().unwrap(), large);
}

#[test]
fn sqlite_store_keeps_the_module_store_contract() {
    let (url, path) = sqlite_url();
    let store = SqlModuleStore::open(&url, "").unwrap();
    assert_eq!(store.dialect(), Dialect::Sqlite);
    contract(&store);
    drop(store);
    // Reopening reuses the tables and the data (CREATE TABLE IF NOT EXISTS, as Protean).
    let reopened = SqlModuleStore::open(&url, "sqlite").unwrap();
    let id = ModuleId::parse("hello").unwrap();
    assert_eq!(reopened.history(&id).unwrap().len(), 2);
    drop(reopened);
    let _ = std::fs::remove_file(path);
}

#[test]
fn the_store_answers_from_inside_an_async_runtime() {
    let (url, path) = sqlite_url();
    let store = SqlModuleStore::open(&url, "").unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    runtime.block_on(async {
        store.save(&record("async", 1, DesiredState::Active)).unwrap();
        assert!(store.load(&ModuleId::parse("async").unwrap()).unwrap().is_some());
    });
    drop(store);
    let _ = std::fs::remove_file(path);
}

/// Protean `ModuleStoreDialectsTest`: an override wins (with the `postgres` alias), otherwise
/// the vendor is detected, and an unknown vendor fails fast with guidance.
#[test]
fn dialects_resolve_like_protean() {
    assert_eq!(Dialect::resolve("postgres://db/x", "").unwrap(), Dialect::Postgresql);
    assert_eq!(Dialect::resolve("mysql://db/x", "").unwrap(), Dialect::Mysql);
    assert_eq!(Dialect::resolve("sqlite://x.db", "").unwrap(), Dialect::Sqlite);
    assert_eq!(Dialect::resolve("mysql://db/x", "postgres").unwrap(), Dialect::Postgresql);
    assert_eq!(Dialect::resolve("anything", " MySQL ").unwrap(), Dialect::Mysql);
    assert!(Dialect::resolve("oracle://db", "").unwrap_err().contains("set module-store.dialect"));
    assert!(Dialect::resolve("sqlite://x.db", "h2").unwrap_err().contains("sqlite in its place"));
    assert!(Dialect::resolve("sqlite://x.db", "db2").unwrap_err().contains("unknown module-store.dialect"));
    assert_eq!(
        Dialect::Postgresql.sql("UPDATE module SET a = ? WHERE id = ?"),
        "UPDATE module SET a = $1 WHERE id = $2"
    );
}

struct Container(String);

impl Drop for Container {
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

/// Starts `image` publishing `port`, then retries `open` until the server accepts connections.
fn vendor_store(
    image: &str,
    port: &str,
    env: &[&str],
    command: &[&str],
    url: impl Fn(&str) -> String,
) -> Option<(Container, SqlModuleStore)> {
    docker(&["info", "--format", "{{.ServerVersion}}"])?;
    let name = format!(
        "protrus-sql-store-{}-{}",
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    );
    let mut args = vec!["run", "-d", "--rm", "--name", &name];
    for variable in env {
        args.extend(["-e", variable]);
    }
    let publish = format!("127.0.0.1::{port}");
    args.extend(["-p", &publish, image]);
    args.extend(command);
    let container = Container(docker(&args)?);
    let template = format!("{{{{(index (index .NetworkSettings.Ports \"{port}/tcp\") 0).HostPort}}}}");
    let host_port = docker(&["inspect", "--format", &template, &name])?;
    let mut last = String::new();
    for _ in 0..90 {
        match SqlModuleStore::open(&url(&host_port), "") {
            Ok(store) => return Some((container, store)),
            Err(failure) => {
                last = failure.to_string();
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
    }
    panic!("{image} did not accept the module store: {last}");
}

/// Protean `JdbcModuleStoreVendorTest` (Testcontainers MySQL 8.0 and Postgres 16).
#[test]
fn postgres_store_keeps_the_module_store_contract() {
    let Some((_container, store)) = vendor_store(
        "postgres:16-alpine",
        "5432",
        &["POSTGRES_PASSWORD=protrus"],
        &[],
        |port| format!("postgres://postgres:protrus@127.0.0.1:{port}/postgres"),
    ) else {
        return;
    };
    assert_eq!(store.dialect(), Dialect::Postgresql);
    contract(&store);
}

#[test]
fn mysql_store_keeps_the_module_store_contract() {
    let Some((_container, store)) = vendor_store(
        "mysql:8.0",
        "3306",
        &["MYSQL_ROOT_PASSWORD=protrus", "MYSQL_DATABASE=protrus"],
        // sqlx's MySQL RSA password exchange needs the `rsa` crate (RUSTSEC-2023-0071), which
        // Protrus leaves out; without TLS the account must use mysql_native_password.
        &["--default-authentication-plugin=mysql_native_password"],
        |port| format!("mysql://root:protrus@127.0.0.1:{port}/protrus"),
    ) else {
        return;
    };
    assert_eq!(store.dialect(), Dialect::Mysql);
    contract(&store);
}
