#![cfg(feature = "postgres")]

use protrus_runtime_wasm::request_db::AsyncDbExecutor;
use protrus_store_sqlx::PostgresExecutor;
use sqlx::postgres::PgPoolOptions;
use std::collections::BTreeMap;

#[tokio::test]
async fn postgres_scoped_executor_binds_parameters_enforces_grants_and_releases_lease() {
    let Ok(url) = std::env::var("PROTRUS_TEST_POSTGRES_SCOPE_URL") else {
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("Postgres test scope must be reachable");
    let executor = PostgresExecutor::new(BTreeMap::from([("orders".into(), pool.clone())]));

    let error = match executor.begin("unregistered").await {
        Ok(_) => panic!("unregistered scope must be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.code, "scope_forbidden");

    let mut transaction = executor.begin("orders").await.unwrap();
    assert_eq!(
        transaction
            .query(
                "SELECT convert_to(payload, 'UTF8') FROM orders.records WHERE id = $1",
                b"[1]",
            )
            .await
            .unwrap(),
        b"postgres-live"
    );
    assert_eq!(
        transaction
            .query(
                "SELECT convert_to(($1::boolean::text || ':' || $2::text), 'UTF8')",
                b"[true,42]",
            )
            .await
            .unwrap(),
        b"true:42"
    );
    assert_eq!(
        transaction
            .query(
                "SELECT convert_to(payload, 'UTF8') FROM other.records WHERE id = $1",
                b"[1]",
            )
            .await
            .unwrap_err()
            .code,
        "driver_error"
    );
    transaction.rollback().await.unwrap();

    let lease = tokio::time::timeout(std::time::Duration::from_secs(2), pool.acquire())
        .await
        .expect("Postgres lease must return after rollback")
        .unwrap();
    drop(lease);
}
