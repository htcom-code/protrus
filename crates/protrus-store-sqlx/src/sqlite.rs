use crate::query::{bind_parameters, decode_parameters};
use protrus_runtime_wasm::request_db::{AsyncDbExecutor, AsyncDbTransaction, DbFailure, DbFuture};
use sqlx::{Row, SqlitePool};
use std::collections::BTreeMap;

/// Host-owned SQLite pools mapped to exact database scopes. The host must ensure each mapped
/// pool has the database privileges required for that scope.
#[derive(Clone)]
pub struct SqliteExecutor {
    pools: BTreeMap<String, SqlitePool>,
}

impl SqliteExecutor {
    pub fn new(pools: BTreeMap<String, SqlitePool>) -> Self {
        Self { pools }
    }
}

impl AsyncDbExecutor for SqliteExecutor {
    fn begin(&self, scope: &str) -> DbFuture<'_, Box<dyn AsyncDbTransaction>> {
        let Some(pool) = self.pools.get(scope).cloned() else {
            return Box::pin(async {
                Err(DbFailure::new(
                    "scope_forbidden",
                    "database scope is not registered",
                ))
            });
        };
        Box::pin(async move {
            let mut connection = pool.acquire().await.map_err(driver_error)?;
            sqlx::query("BEGIN")
                .execute(&mut *connection)
                .await
                .map_err(driver_error)?;
            Ok(Box::new(SqliteTransaction {
                connection: Some(connection),
            }) as Box<dyn AsyncDbTransaction>)
        })
    }
}

struct SqliteTransaction {
    connection: Option<sqlx::pool::PoolConnection<sqlx::Sqlite>>,
}

impl AsyncDbTransaction for SqliteTransaction {
    fn query(&mut self, statement: &str, parameters: &[u8]) -> DbFuture<'_, Vec<u8>> {
        let Some(connection) = self.connection.as_mut() else {
            return Box::pin(async {
                Err(DbFailure::new(
                    "transaction_not_found",
                    "transaction is closed",
                ))
            });
        };
        let statement = statement.to_owned();
        let parameters = match decode_parameters(parameters) {
            Ok(parameters) => parameters,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        Box::pin(async move {
            // Guest SQL by design: it runs on the module's own scoped login, bound parameters only.
            let query = bind_parameters!(sqlx::query(sqlx::AssertSqlSafe(statement)), parameters);
            let row = query
                .fetch_one(&mut **connection)
                .await
                .map_err(driver_error)?;
            let value: Vec<u8> = row.try_get(0).map_err(driver_error)?;
            Ok(value)
        })
    }

    fn commit(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async move {
            let Some(mut connection) = self.connection.take() else {
                return Err(DbFailure::new(
                    "transaction_not_found",
                    "transaction is closed",
                ));
            };
            sqlx::query("COMMIT")
                .execute(&mut *connection)
                .await
                .map_err(driver_error)?;
            Ok(())
        })
    }

    fn rollback(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async move {
            let Some(mut connection) = self.connection.take() else {
                return Err(DbFailure::new(
                    "transaction_not_found",
                    "transaction is closed",
                ));
            };
            sqlx::query("ROLLBACK")
                .execute(&mut *connection)
                .await
                .map_err(driver_error)?;
            Ok(())
        })
    }
}

fn driver_error(_error: sqlx::Error) -> DbFailure {
    DbFailure {
        code: "driver_error".into(),
        message: "database driver operation failed".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use protrus_runtime_wasm::async_component_host::{
        AsyncBridgeCapability, AsyncBridgeService, AsyncComponentInvocation,
        AsyncDatabaseCapability, BridgeFuture, invoke_component_http_async,
    };
    use protrus_runtime_wasm::component_host::{
        BridgeFailure, BridgeLimits, CancellationToken, HttpLimits, HttpRequest,
    };
    use protrus_runtime_wasm::request_db::{AsyncDbExecutor, DbPolicy};
    use sqlx::sqlite::SqlitePoolOptions;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    #[tokio::test(flavor = "current_thread")]
    async fn sqlite_executor_owns_transaction_and_returns_bounded_bytes() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE records (payload BLOB NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO records (payload) VALUES (?)")
            .bind(b"hello".to_vec())
            .execute(&pool)
            .await
            .unwrap();

        let executor = SqliteExecutor::new(BTreeMap::from([("test".into(), pool)]));
        let mut transaction = executor.begin("test").await.unwrap();
        assert_eq!(
            transaction
                .query("SELECT payload FROM records", b"[]")
                .await
                .unwrap(),
            b"hello"
        );
        transaction.rollback().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sqlite_executor_binds_canonical_typed_parameters() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let executor = SqliteExecutor::new(BTreeMap::from([("test".into(), pool)]));
        let mut transaction = executor.begin("test").await.unwrap();
        assert_eq!(
            transaction
                .query("SELECT CAST(? AS TEXT)", br#"[42]"#)
                .await
                .unwrap(),
            b"42"
        );
        assert_eq!(
            transaction
                .query("SELECT ?", br#"[{"$bytes":"aGVsbG8="}]"#)
                .await
                .unwrap(),
            b"hello"
        );
        transaction.rollback().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sqlite_executor_rejects_unknown_scope_before_acquiring_a_connection() {
        let executor = SqliteExecutor::new(BTreeMap::new());
        let error = match executor.begin("missing").await {
            Ok(_) => panic!("unknown scope must be rejected"),
            Err(error) => error,
        };
        assert_eq!(error.code, "scope_forbidden");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sqlite_executor_reaches_the_async_component_db_capability() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE records (payload BLOB NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO records (payload) VALUES (?)")
            .bind(b"guest-db".to_vec())
            .execute(&pool)
            .await
            .unwrap();
        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("async fixture must be built before the integration test");
        let capability = AsyncDatabaseCapability::new(
            Arc::new(SqliteExecutor::new(BTreeMap::from([("test".into(), pool)]))),
            DbPolicy {
                allowed_scopes: BTreeSet::from(["test".into()]),
                ..DbPolicy::default()
            },
        );
        let response = invoke_component_http_async(
            &bytes,
            HttpRequest {
                method: "GET".into(),
                path: "/db".into(),
                headers: vec![],
                body: vec![],
            },
            HttpLimits::default(),
            100_000,
            None,
            CancellationToken::default(),
            Some(&capability),
            None,
        )
        .await
        .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"guest-db");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn guest_resource_drop_and_component_trap_roll_back_open_sqlite_transactions() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE records (id INTEGER PRIMARY KEY, payload BLOB NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO records (id, payload) VALUES (1, ?)")
            .bind(b"must-survive".to_vec())
            .execute(&pool)
            .await
            .unwrap();

        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("async fixture must be built before the integration test");
        let capability = AsyncDatabaseCapability::new(
            Arc::new(SqliteExecutor::new(BTreeMap::from([(
                "test".into(),
                pool.clone(),
            )]))),
            DbPolicy {
                allowed_scopes: BTreeSet::from(["test".into()]),
                ..DbPolicy::default()
            },
        );

        let dropped = invoke_component_http_async(
            &bytes,
            HttpRequest {
                method: "GET".into(),
                path: "/db-drop".into(),
                headers: vec![],
                body: vec![],
            },
            HttpLimits::default(),
            100_000,
            None,
            CancellationToken::default(),
            Some(&capability),
            None,
        )
        .await
        .unwrap();
        assert_eq!(dropped.body, b"resource dropped");

        let trapped = invoke_component_http_async(
            &bytes,
            HttpRequest {
                method: "GET".into(),
                path: "/db-trap".into(),
                headers: vec![],
                body: vec![],
            },
            HttpLimits::default(),
            100_000,
            None,
            CancellationToken::default(),
            Some(&capability),
            None,
        )
        .await;
        assert!(trapped.is_err(), "fixture must trap after its DB write");

        let row = sqlx::query("SELECT payload FROM records WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let payload: Vec<u8> = sqlx::Row::try_get(&row, 0).unwrap();
        assert_eq!(payload, b"must-survive");
        let lease = tokio::time::timeout(std::time::Duration::from_secs(1), pool.acquire())
            .await
            .expect("resource drop and trap must release the only pool lease")
            .unwrap();
        drop(lease);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sqlite_driver_failure_and_deadline_are_traced_and_release_leases() {
        use protrus_core::{DesiredState, ModuleId, ModuleRecord, ObservedState, Revision};
        use protrus_observe::TraceStore;

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE records (id INTEGER PRIMARY KEY, payload BLOB NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO records (id, payload) VALUES (1, ?)")
            .bind(b"trace-db".to_vec())
            .execute(&pool)
            .await
            .unwrap();
        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("async fixture must be built before the integration test");
        let record = ModuleRecord {
            module_id: ModuleId::parse("sqlx-trace").unwrap(),
            revision: Revision(1),
            scope: None,
            artifact_digest: "test-digest".into(),
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Active,
        };
        let database = AsyncDatabaseCapability::new(
            Arc::new(SqliteExecutor::new(BTreeMap::from([(
                "test".into(),
                pool.clone(),
            )]))),
            DbPolicy {
                allowed_scopes: BTreeSet::from(["test".into()]),
                ..DbPolicy::default()
            },
        );

        let success_traces = Arc::new(TraceStore::new(4));
        let successful = AsyncComponentInvocation::new(
            record.clone(),
            bytes.clone(),
            HttpLimits::default(),
            100_000,
            std::time::Duration::from_secs(2),
            success_traces.clone(),
        )
        .with_database(database.clone());
        assert_eq!(
            successful
                .invoke(
                    HttpRequest {
                        method: "GET".into(),
                        path: "/db".into(),
                        headers: vec![],
                        body: vec![],
                    },
                    0,
                    None,
                )
                .await
                .unwrap()
                .body,
            b"trace-db"
        );
        let success = success_traces.after(0).pop().unwrap();
        assert_eq!(success.status, 200);
        assert_eq!(success.error, None);

        let failure_traces = Arc::new(protrus_observe::TraceStore::new(4));
        let failing = AsyncComponentInvocation::new(
            record.clone(),
            bytes.clone(),
            HttpLimits::default(),
            100_000,
            std::time::Duration::from_secs(2),
            failure_traces.clone(),
        )
        .with_database(database.clone());
        assert!(
            failing
                .invoke(
                    HttpRequest {
                        method: "GET".into(),
                        path: "/db-fail".into(),
                        headers: vec![],
                        body: vec![],
                    },
                    1,
                    None,
                )
                .await
                .is_err()
        );
        let driver_failure = failure_traces.after(0).pop().unwrap();
        assert_eq!(driver_failure.status, 500);
        assert_eq!(driver_failure.error.as_deref(), Some("invoke"));
        let lease = tokio::time::timeout(std::time::Duration::from_secs(1), pool.acquire())
            .await
            .expect("driver failure must release its transaction lease")
            .unwrap();
        drop(lease);

        let deadline_traces = Arc::new(TraceStore::new(4));
        let expiring = AsyncComponentInvocation::new(
            record,
            bytes,
            HttpLimits::default(),
            u64::MAX,
            std::time::Duration::from_millis(50),
            deadline_traces.clone(),
        )
        .with_database(database);
        assert!(
            expiring
                .invoke(
                    HttpRequest {
                        method: "GET".into(),
                        path: "/db-deadline".into(),
                        headers: vec![],
                        body: vec![],
                    },
                    2,
                    None,
                )
                .await
                .is_err()
        );
        let deadline = deadline_traces.after(0).pop().unwrap();
        assert_eq!(deadline.status, 504);
        assert_eq!(deadline.error.as_deref(), Some("deadline"));
        let row = sqlx::query("SELECT payload FROM records WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let payload: Vec<u8> = sqlx::Row::try_get(&row, 0).unwrap();
        assert_eq!(payload, b"trace-db");
        let lease = tokio::time::timeout(std::time::Duration::from_secs(1), pool.acquire())
            .await
            .expect("deadline finalizer must roll back and release the transaction lease")
            .unwrap();
        drop(lease);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn async_request_finalizer_releases_sqlite_lease_after_cancellation() {
        struct WaitingBridge(Arc<tokio::sync::Notify>);

        impl AsyncBridgeService for WaitingBridge {
            fn call(&self, _input: &[u8]) -> BridgeFuture<'_> {
                let called = self.0.clone();
                Box::pin(async move {
                    called.notify_one();
                    std::future::pending::<Result<Vec<u8>, BridgeFailure>>().await
                })
            }
        }

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE records (payload BLOB NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO records (payload) VALUES (?)")
            .bind(b"held-by-old-request".to_vec())
            .execute(&pool)
            .await
            .unwrap();

        let bytes = std::fs::read("../../poc/module-component/target/protrus-async-fixture.wasm")
            .expect("async fixture must be built before the integration test");
        let database = AsyncDatabaseCapability::new(
            Arc::new(SqliteExecutor::new(BTreeMap::from([(
                "test".into(),
                pool.clone(),
            )]))),
            DbPolicy {
                allowed_scopes: BTreeSet::from(["test".into()]),
                ..DbPolicy::default()
            },
        );
        let bridge_started = Arc::new(tokio::sync::Notify::new());
        let bridge = AsyncBridgeCapability {
            service: "wait".into(),
            version: "1".into(),
            handler: Arc::new(WaitingBridge(bridge_started.clone())),
            limits: BridgeLimits::default(),
        };
        let cancellation = CancellationToken::default();
        let invocation = invoke_component_http_async(
            &bytes,
            HttpRequest {
                method: "GET".into(),
                path: "/db-bridge".into(),
                headers: vec![],
                body: vec![],
            },
            HttpLimits::default(),
            100_000,
            None,
            cancellation.clone(),
            Some(&database),
            Some(&bridge),
        );
        tokio::pin!(invocation);
        tokio::select! {
            result = &mut invocation => panic!("invocation should wait for bridge cancellation: {result:?}"),
            _ = bridge_started.notified() => cancellation.cancel(),
        }
        assert_eq!(invocation.await.unwrap_err(), "invocation cancelled");
        let lease = tokio::time::timeout(std::time::Duration::from_secs(1), pool.acquire())
            .await
            .expect("finalizer should return the only pool lease")
            .unwrap();
        drop(lease);
    }
}
