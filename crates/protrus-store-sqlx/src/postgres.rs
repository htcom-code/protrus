use crate::query::{bind_parameters, decode_parameters};
use protrus_runtime_wasm::request_db::{AsyncDbExecutor, AsyncDbTransaction, DbFailure, DbFuture};
use sqlx::{PgPool, Row};
use std::collections::BTreeMap;

/// Host-owned PostgreSQL pools mapped to exact database scopes. Scope provisioning and database
/// grants are configured by the embedding host.
#[derive(Clone)]
pub struct PostgresExecutor {
    pools: BTreeMap<String, PgPool>,
}

impl PostgresExecutor {
    pub fn new(pools: BTreeMap<String, PgPool>) -> Self {
        Self { pools }
    }
}

impl AsyncDbExecutor for PostgresExecutor {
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
            Ok(Box::new(PostgresTransaction {
                connection: Some(connection),
            }) as Box<dyn AsyncDbTransaction>)
        })
    }
}

struct PostgresTransaction {
    connection: Option<sqlx::pool::PoolConnection<sqlx::Postgres>>,
}

impl AsyncDbTransaction for PostgresTransaction {
    fn query(&mut self, statement: &str, parameters: &[u8]) -> DbFuture<'_, Vec<u8>> {
        let Some(connection) = self.connection.as_mut() else {
            return Box::pin(async {
                Err(DbFailure::new(
                    "transaction_not_found",
                    "transaction is closed",
                ))
            });
        };
        let parameters = match decode_parameters(parameters) {
            Ok(parameters) => parameters,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let statement = statement.to_owned();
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
    DbFailure::new("driver_error", "database driver operation failed")
}
