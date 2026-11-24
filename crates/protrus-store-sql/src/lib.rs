//! Protean's JDBC module store (`module-store.backend=jdbc`, `JdbcModuleStore`) for Protrus: the
//! same `module` / `module_version` tables on SQLite, PostgreSQL or MySQL (design 03 §5).
//!
//! SQLite stands in for Protean's embedded H2. Each row holds the whole [`ModuleRecord`] as JSON,
//! as Protean keeps the whole descriptor; `desired_state` is also kept in its own column for the
//! listing queries. Unlike Protean, a save writes the history row and the current row in one
//! transaction, so a crash cannot leave a current row without its history.
//!
//! [`ModuleStore`] is synchronous and may be called from inside an async runtime, so the store
//! owns a thread with its own runtime and connection pool and hands each call to it.

use protrus_core::{DesiredState, ModuleId, ModuleRecord, ModuleStore};
use sqlx::any::{AnyPoolOptions, install_default_drivers};
use sqlx::{AnyPool, Row};
use std::sync::mpsc;
use std::thread;

/// Protean's `ModuleStoreDialect`, for the vendors Protrus supports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Sqlite,
    Postgresql,
    Mysql,
}

impl Dialect {
    pub fn id(self) -> &'static str {
        match self {
            Dialect::Sqlite => "sqlite",
            Dialect::Postgresql => "postgresql",
            Dialect::Mysql => "mysql",
        }
    }

    /// Protean `ModuleStoreDialects.resolve`: an explicit `module-store.dialect` wins (with the
    /// `postgres` alias), otherwise the vendor is detected from the URL; an unknown vendor fails
    /// fast. `h2` names a JVM database and is rejected with the SQLite counterpart.
    pub fn resolve(url: &str, configured: &str) -> Result<Dialect, String> {
        let configured = configured.trim().to_ascii_lowercase();
        if !configured.is_empty() {
            return match configured.as_str() {
                "sqlite" => Ok(Dialect::Sqlite),
                "postgresql" | "postgres" => Ok(Dialect::Postgresql),
                "mysql" => Ok(Dialect::Mysql),
                "h2" => Err(
                    "module-store.dialect h2 is a JVM database; Protrus uses sqlite in its place"
                        .into(),
                ),
                other => Err(format!(
                    "unknown module-store.dialect '{other}' (supported: sqlite, postgresql, mysql)"
                )),
            };
        }
        let scheme = url.split(':').next().unwrap_or_default().to_ascii_lowercase();
        match scheme.as_str() {
            "sqlite" => Ok(Dialect::Sqlite),
            "postgres" | "postgresql" => Ok(Dialect::Postgresql),
            "mysql" | "mariadb" => Ok(Dialect::Mysql),
            other => Err(format!(
                "cannot detect a module-store dialect from the URL scheme '{other}'; \
                 set module-store.dialect (sqlite, postgresql, mysql)"
            )),
        }
    }

    fn json_text(self) -> &'static str {
        match self {
            Dialect::Mysql => "LONGTEXT",
            Dialect::Sqlite | Dialect::Postgresql => "TEXT",
        }
    }

    fn auto_increment(self) -> &'static str {
        match self {
            Dialect::Sqlite => "INTEGER PRIMARY KEY AUTOINCREMENT",
            Dialect::Postgresql => "BIGSERIAL PRIMARY KEY",
            Dialect::Mysql => "BIGINT AUTO_INCREMENT PRIMARY KEY",
        }
    }

    /// Rewrites `?` placeholders into PostgreSQL's `$n`.
    fn sql(self, statement: &str) -> String {
        if self != Dialect::Postgresql {
            return statement.to_owned();
        }
        let mut numbered = String::with_capacity(statement.len() + 8);
        let mut index = 0;
        for character in statement.chars() {
            if character == '?' {
                index += 1;
                numbered.push_str(&format!("${index}"));
            } else {
                numbered.push(character);
            }
        }
        numbered
    }

    fn tables(self) -> [String; 2] {
        [
            format!(
                "CREATE TABLE IF NOT EXISTS module (id VARCHAR(255) PRIMARY KEY, revision BIGINT NOT NULL, \
                 desired_state VARCHAR(32) NOT NULL, record_json {} NOT NULL)",
                self.json_text()
            ),
            format!(
                "CREATE TABLE IF NOT EXISTS module_version (seq {}, module_id VARCHAR(255) NOT NULL, \
                 revision BIGINT NOT NULL, saved_at BIGINT NOT NULL, desired_state VARCHAR(32) NOT NULL, \
                 record_json {} NOT NULL)",
                self.auto_increment(),
                self.json_text()
            ),
        ]
    }
}

#[derive(Debug)]
pub struct SqlStoreError(pub String);

impl std::fmt::Display for SqlStoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "module store: {}", self.0)
    }
}

impl std::error::Error for SqlStoreError {}

fn error(error: impl std::fmt::Display) -> SqlStoreError {
    SqlStoreError(error.to_string())
}

type Job = Box<dyn FnOnce(&tokio::runtime::Runtime, &AnyPool) + Send>;

pub struct SqlModuleStore {
    jobs: mpsc::Sender<Job>,
    dialect: Dialect,
}

/// Protean's dialect self-check row id, never a valid module id.
const PROBE_MODULE: &str = "__protean_dialect_probe__";
/// Protean writes 128 KiB to prove the record column does not truncate.
const PROBE_BYTES: usize = 128 * 1024;

impl SqlModuleStore {
    /// Connects, creates the tables if they are missing and runs Protean's dialect self-check.
    pub fn open(url: &str, configured_dialect: &str) -> Result<Self, SqlStoreError> {
        let dialect = Dialect::resolve(url, configured_dialect).map_err(SqlStoreError)?;
        let (jobs, receiver) = mpsc::channel::<Job>();
        let (ready, started) = mpsc::channel::<Result<(), SqlStoreError>>();
        let url = url.to_owned();
        thread::Builder::new()
            .name("protrus-module-store".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(failure) => {
                        let _ = ready.send(Err(error(failure)));
                        return;
                    }
                };
                let pool = runtime.block_on(async {
                    install_default_drivers();
                    let pool = AnyPoolOptions::new()
                        .max_connections(4)
                        .connect(&url)
                        .await
                        .map_err(error)?;
                    for statement in dialect.tables() {
                        sqlx::query(sqlx::AssertSqlSafe(statement))
                            .execute(&pool)
                            .await
                            .map_err(error)?;
                    }
                    verify_dialect(&pool, dialect).await?;
                    Ok::<_, SqlStoreError>(pool)
                });
                let pool = match pool {
                    Ok(pool) => {
                        let _ = ready.send(Ok(()));
                        pool
                    }
                    Err(failure) => {
                        let _ = ready.send(Err(failure));
                        return;
                    }
                };
                while let Ok(job) = receiver.recv() {
                    job(&runtime, &pool);
                }
                runtime.block_on(pool.close());
            })
            .map_err(error)?;
        started
            .recv()
            .map_err(|_| SqlStoreError("store thread stopped during startup".into()))??;
        Ok(Self { jobs, dialect })
    }

    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    fn call<R: Send + 'static>(
        &self,
        work: impl AsyncFnOnce(&AnyPool, Dialect) -> Result<R, SqlStoreError> + Send + 'static,
    ) -> Result<R, SqlStoreError> {
        let (reply, answer) = mpsc::channel();
        let dialect = self.dialect;
        self.jobs
            .send(Box::new(move |runtime, pool| {
                let _ = reply.send(runtime.block_on(work(pool, dialect)));
            }))
            .map_err(|_| SqlStoreError("store thread stopped".into()))?;
        answer
            .recv()
            .map_err(|_| SqlStoreError("store thread stopped".into()))?
    }

    fn list_where(&self, states: &'static [&'static str]) -> Result<Vec<ModuleRecord>, SqlStoreError> {
        self.call(async move |pool, dialect| {
            let marks = vec!["?"; states.len()].join(", ");
            let statement = dialect.sql(&format!(
                "SELECT record_json FROM module WHERE desired_state IN ({marks}) ORDER BY id"
            ));
            let mut query = sqlx::query(sqlx::AssertSqlSafe(statement));
            for state in states {
                query = query.bind(*state);
            }
            let rows = query.fetch_all(pool).await.map_err(error)?;
            rows.iter().map(record_from_row).collect()
        })
    }
}

/// Protean `verifyDialect`: two 128 KiB probe rows inside a transaction that is rolled back must
/// read back whole and get distinct sequence numbers.
async fn verify_dialect(pool: &AnyPool, dialect: Dialect) -> Result<(), SqlStoreError> {
    let probe = "x".repeat(PROBE_BYTES);
    let mut transaction = pool.begin().await.map_err(error)?;
    let insert = dialect.sql(
        "INSERT INTO module_version (module_id, revision, saved_at, desired_state, record_json) \
         VALUES (?, ?, ?, ?, ?)",
    );
    for revision in [1_i64, 2] {
        sqlx::query(sqlx::AssertSqlSafe(insert.clone()))
            .bind(PROBE_MODULE)
            .bind(revision)
            .bind(0_i64)
            .bind("inactive")
            .bind(probe.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(error)?;
    }
    let rows = sqlx::query(sqlx::AssertSqlSafe(dialect.sql(
        "SELECT seq, record_json FROM module_version WHERE module_id = ? ORDER BY revision",
    )))
    .bind(PROBE_MODULE)
    .fetch_all(&mut *transaction)
    .await
    .map_err(error)?;
    let result = (|| {
        if rows.len() != 2 {
            return Err(format!("expected 2 probe rows, read {}", rows.len()));
        }
        let mut sequences = Vec::new();
        for row in &rows {
            let text: String = row.try_get("record_json").map_err(|e| e.to_string())?;
            if text.len() != PROBE_BYTES {
                return Err(format!(
                    "record_json truncated a {PROBE_BYTES}-byte value to {} bytes",
                    text.len()
                ));
            }
            sequences.push(row.try_get::<i64, _>("seq").map_err(|e| e.to_string())?);
        }
        if sequences[0] == sequences[1] {
            return Err("module_version.seq did not auto-increment".into());
        }
        Ok(())
    })();
    transaction.rollback().await.map_err(error)?;
    result.map_err(|reason| {
        SqlStoreError(format!(
            "dialect {} failed its self-check: {reason}",
            dialect.id()
        ))
    })
}

fn state_name(state: DesiredState) -> &'static str {
    match state {
        DesiredState::Inactive => "inactive",
        DesiredState::PendingApproval => "pending_approval",
        DesiredState::Active => "active",
    }
}

fn record_from_row(row: &sqlx::any::AnyRow) -> Result<ModuleRecord, SqlStoreError> {
    let text: String = row.try_get("record_json").map_err(error)?;
    serde_json::from_str(&text).map_err(error)
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

impl ModuleStore for SqlModuleStore {
    type Error = SqlStoreError;

    /// Protean `save`: a history row, then the current row (update, else insert). A repeated save
    /// of the same revision replaces its history row, as the file store overwrites that file.
    fn save(&self, record: &ModuleRecord) -> Result<(), Self::Error> {
        let json = serde_json::to_string(record).map_err(error)?;
        let id = record.module_id.as_str().to_owned();
        let revision = i64::try_from(record.revision.0).map_err(error)?;
        let state = state_name(record.desired_state);
        self.call(async move |pool, dialect| {
            let mut transaction = pool.begin().await.map_err(error)?;
            sqlx::query(sqlx::AssertSqlSafe(dialect.sql(
                "DELETE FROM module_version WHERE module_id = ? AND revision = ?",
            )))
            .bind(id.as_str())
            .bind(revision)
            .execute(&mut *transaction)
            .await
            .map_err(error)?;
            sqlx::query(sqlx::AssertSqlSafe(dialect.sql(
                "INSERT INTO module_version (module_id, revision, saved_at, desired_state, record_json) \
                 VALUES (?, ?, ?, ?, ?)",
            )))
            .bind(id.as_str())
            .bind(revision)
            .bind(now_millis())
            .bind(state)
            .bind(json.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(error)?;
            let updated = sqlx::query(sqlx::AssertSqlSafe(dialect.sql(
                "UPDATE module SET revision = ?, desired_state = ?, record_json = ? WHERE id = ?",
            )))
            .bind(revision)
            .bind(state)
            .bind(json.as_str())
            .bind(id.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(error)?;
            if updated.rows_affected() == 0 {
                sqlx::query(sqlx::AssertSqlSafe(dialect.sql(
                    "INSERT INTO module (id, revision, desired_state, record_json) VALUES (?, ?, ?, ?)",
                )))
                .bind(id.as_str())
                .bind(revision)
                .bind(state)
                .bind(json.as_str())
                .execute(&mut *transaction)
                .await
                .map_err(error)?;
            }
            transaction.commit().await.map_err(error)
        })
    }

    fn load(&self, module_id: &ModuleId) -> Result<Option<ModuleRecord>, Self::Error> {
        let id = module_id.as_str().to_owned();
        self.call(async move |pool, dialect| {
            let row = sqlx::query(sqlx::AssertSqlSafe(
                dialect.sql("SELECT record_json FROM module WHERE id = ?"),
            ))
            .bind(id.as_str())
            .fetch_optional(pool)
            .await
            .map_err(error)?;
            row.as_ref().map(record_from_row).transpose()
        })
    }

    fn list_active(&self) -> Result<Vec<ModuleRecord>, Self::Error> {
        self.list_where(&["active"])
    }

    fn list_current(&self) -> Result<Vec<ModuleRecord>, Self::Error> {
        self.list_where(&["active", "pending_approval"])
    }

    fn history(&self, module_id: &ModuleId) -> Result<Vec<ModuleRecord>, Self::Error> {
        let id = module_id.as_str().to_owned();
        self.call(async move |pool, dialect| {
            let rows = sqlx::query(sqlx::AssertSqlSafe(dialect.sql(
                "SELECT record_json FROM module_version WHERE module_id = ? ORDER BY revision DESC",
            )))
            .bind(id.as_str())
            .fetch_all(pool)
            .await
            .map_err(error)?;
            rows.iter().map(record_from_row).collect()
        })
    }
}

#[cfg(test)]
mod tests;
