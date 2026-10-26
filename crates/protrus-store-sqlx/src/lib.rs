//! Optional SQLx database capability adapters.
//!
//! The crate is intentionally feature-gated: the default workspace build has no SQLx or database
//! driver dependency. Adapters route only to exact host-registered scope pools; provisioning and
//! database identity policy remain owned by the embedding host.

#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
mod query;

#[cfg(feature = "sqlite")]
pub mod sqlite;

#[cfg(feature = "sqlite")]
pub use sqlite::SqliteExecutor;

#[cfg(feature = "postgres")]
pub mod postgres;

#[cfg(feature = "postgres")]
pub use postgres::PostgresExecutor;

#[cfg(feature = "mysql")]
pub mod mysql;

#[cfg(feature = "mysql")]
pub use mysql::MySqlExecutor;
