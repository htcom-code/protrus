# Async SQLx scope pool operations

This guide applies to embedding hosts that already compose the async Wasm data plane and inject
`AsyncDatabaseCapability`. The current `protrus-host` binary serves OCI workers through
`router_with_worker_dispatch`; it does not activate async Wasm components or consume SQLx pools.
Adding pool values to its bootstrap config alone would have no effect. Production `protrus-host`
support depends on a separate decision and implementation for async Wasm deployment composition.

`protrus-store-sqlx` uses host-owned pools mapped to exact `scope` names. It does not create or
delete databases, schemas, users, or grants. The host must provision a dedicated database identity
for every scope before installing the matching pool. Never map one privileged pool to multiple
scope names.

This deliberately differs from Protean's `DbScopeProvisioner`: Protean provisions PostgreSQL
schemas and MySQL databases with dedicated roles/users. In Protrus, scope provisioning remains an
operator/host responsibility and is not exposed as a new HTTP or Console operation.

## Provision least-privilege identities

For PostgreSQL, create a dedicated role and schema for each scope. This example uses a role that
owns its schema and grants only the required table access; add privileges only when a module's SQL
requires them.

```sql
CREATE ROLE orders_app LOGIN PASSWORD '<from-secret-manager>';
CREATE SCHEMA orders AUTHORIZATION orders_app;
GRANT CONNECT ON DATABASE protrus TO orders_app;
GRANT USAGE ON SCHEMA orders TO orders_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA orders TO orders_app;
ALTER DEFAULT PRIVILEGES FOR ROLE orders_app IN SCHEMA orders
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO orders_app;
```

For MySQL, use a dedicated database and account, granting only that database's required privileges.

```sql
CREATE DATABASE orders;
CREATE USER 'orders_app'@'%' IDENTIFIED BY '<from-secret-manager>';
GRANT SELECT, INSERT, UPDATE, DELETE ON orders.* TO 'orders_app'@'%';
```

Use vendor-specific quoting and secret rotation practices for the actual account names and passwords.
Keep administrative credentials outside the worker and outside artifact manifests. Revoke the old
credential only after the host has replaced the corresponding pool and drained its old requests.

## Register pools in the embedding host

Load URLs from the host secret manager and construct one pool per scope. The pool must authenticate
as that scope's restricted identity. Never accept a guest-provided URL or put credentials into the
scope name.

```rust,ignore
let pools = BTreeMap::from([
    ("orders".to_owned(), PgPoolOptions::new().connect(&orders_secret_url).await?),
    ("billing".to_owned(), PgPoolOptions::new().connect(&billing_secret_url).await?),
]);
let database = AsyncDatabaseCapability::new(
    Arc::new(PostgresExecutor::new(pools)),
    DbPolicy { allowed_scopes: BTreeSet::from(["orders".into(), "billing".into()]), ..Default::default() },
);
```

For MySQL, substitute `MySqlPoolOptions` and `MySqlExecutor`. Keep the DB policy allow-list aligned
with the registered pool keys. An unknown scope fails before pool acquisition, but this check does
not replace database grants: each registered pool also needs its own database-enforced isolation.

## Live adapter tests

Run `crates/protrus-store-sqlx/test-live-backends.sh` from the repository. It starts disposable
PostgreSQL and MySQL containers with separate scoped users, verifies typed binds and cross-scope
denial, checks rollback and lease return, and removes the containers and volumes on exit. The
Postgres/MySQL live tests are separate from the default workspace suite and do not provision any
production database.
