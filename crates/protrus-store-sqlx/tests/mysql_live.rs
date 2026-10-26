#![cfg(feature = "mysql")]

use protrus_runtime_wasm::request_db::AsyncDbExecutor;
use protrus_store_sqlx::MySqlExecutor;
use sqlx::mysql::MySqlPoolOptions;
use std::collections::BTreeMap;

#[tokio::test]
async fn mysql_scoped_executor_binds_parameters_enforces_grants_and_releases_lease() {
    let Ok(url) = std::env::var("PROTRUS_TEST_MYSQL_SCOPE_URL") else {
        return;
    };
    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("MySQL test scope must be reachable");
    let executor = MySqlExecutor::new(BTreeMap::from([("orders".into(), pool.clone())]));

    let error = match executor.begin("unregistered").await {
        Ok(_) => panic!("unregistered scope must be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.code, "scope_forbidden");

    let mut transaction = executor.begin("orders").await.unwrap();
    assert_eq!(
        transaction
            .query(
                "SELECT CAST(payload AS BINARY) FROM orders.records WHERE id = ?",
                b"[1]",
            )
            .await
            .unwrap(),
        b"mysql-live"
    );
    assert_eq!(
        transaction
            .query("SELECT CAST(CONCAT(?, ':', ?) AS BINARY)", b"[true,42]")
            .await
            .unwrap(),
        b"1:42"
    );
    assert_eq!(
        transaction
            .query(
                "SELECT CAST(payload AS BINARY) FROM other.records WHERE id = ?",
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
        .expect("MySQL lease must return after rollback")
        .unwrap();
    drop(lease);
}
