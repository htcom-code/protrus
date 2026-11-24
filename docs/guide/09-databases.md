# 9. Databases

Databases appear in two unrelated places:

- **Module data:** a module reaches a database through the `protrus:module/db` import, inside a
  named **scope**. How scopes are backed depends on the topology.
- **The module store:** where the host keeps its module records. A file store by default, or
  SQLite, PostgreSQL or MySQL.

## Module data access

### The guest API

```wit
interface db {
  record failure { code: string, message: string }
  resource transaction {
    query: func(statement: string, parameters: list<u8>) -> result<list<u8>, failure>;
    commit: func() -> result<_, failure>;
    rollback: func() -> result<_, failure>;
  }
  begin: func(scope: string) -> result<transaction, failure>;
}
```

- `begin(scope)` opens a transaction in a scope the module was granted. A transaction lives at
  most as long as the request; one not committed is rolled back.
- `parameters` is a **compact JSON array** (exactly as `serde_json::to_vec` writes it, no extra
  whitespace): `null`, booleans,
  64-bit integers, finite floats, strings, and `{"$bytes": "<base64>"}` for binary. For
  example `[42,"alice",{"$bytes":"aGVsbG8="}]`. Anything else fails with `invalid_parameters`.
- `query` returns the **first column of the first row** as bytes. A statement must return a
  row: use `RETURNING` for writes, and build structured results in SQL (for example a JSON
  document) when you need more than one value.
- Driver errors are reported as `driver_error` without details, so SQL text and connection data
  do not leak to the module. An unknown or ungranted scope is `scope_forbidden`.

The module must declare the `db` capability in its signed manifest, and the host must allow it
(`"allowed_capabilities": ["db"]` while `gate.review-enabled` is on).

### async-wasm: host-owned SQLite scopes

The `async-wasm` topology maps scope names to SQLite databases in its bootstrap, and grants
scopes per module id:

```json
"allowed_capabilities": ["db"],
"sqlite_scopes": {
  "orders": "sqlite:///srv/protrus/db/orders.sqlite?mode=rwc"
},
"module_db_scopes": {
  "orders-api": ["orders"]
}
```

| Field | Rule |
| --- | --- |
| `sqlite_scopes` | Scope name to SQLite URL. The database path must be absolute |
| `module_db_scopes` | Exact module id to the scopes its revisions may open. Every scope must exist in `sqlite_scopes` |

A module that declares `db` but has no grant fails to deploy
(`artifact requests database capability but the module has no host scope grant`). The manifest's
`scope` field is ignored on this topology (a `protrus_wasm_scope_ignored` event is logged); access
comes only from these grants. The schema is yours to create.

### worker and oci: auto-provisioned scopes

On `worker` and `oci` hosts the host can create a PostgreSQL schema and a restricted login per
scope, and hand each worker only its own scope's credentials. PostgreSQL is the only supported
database for provisioning.

Enable it with a `database_provisioning` section:

```json
"allowed_capabilities": ["db"],
"database_provisioning": {
  "database_url": "postgres://db.internal:5432/postgres",
  "admin_user": "provisioner",
  "admin_password_file": "/etc/protrus/db-admin-password",
  "secret_directory": "/var/lib/protrus/db-secrets",
  "container_db_host": "host.docker.internal"
},
"config": {
  "worker.db.scopes": ["orders", "billing"]
}
```

| Field | Meaning |
| --- | --- |
| `database_url` | Admin connection URL, without credentials in it |
| `admin_user`, `admin_password_file` | The privileged identity; the password file path must be absolute |
| `secret_directory` | Absolute, private directory where per-scope credentials are written |
| `container_db_host` | `oci` only: replaces `localhost`/`127.0.0.1` in the URL given to containers (default `host.docker.internal`) |

Related keys:

| Key | Tier | Meaning |
| --- | --- | --- |
| `worker.db.auto-provision` | RESTART_CONDITIONAL | Unset: on when the section exists. `false` turns it off; `true` without the section fails startup |
| `worker.db.scopes` | LIVE | Seed scopes. Empty means one scope, `default` |
| `worker.db.admin-url`, `admin-username`, `admin-password` | FUTURE | Override the section's admin settings; read at each provision, detach and destroy, so you can rotate them live. A key and a field that are both set must agree |
| `worker.db.allow-destroy` | LIVE (`false`) | Required for `destroy` |

A scoped module:

- declares `scope` in its signed manifest **and** in the deploy record (they must be equal), and
  the `db` capability;
- deploys only into a known scope in state `ACTIVE`;
- runs as `worker` or `container`; an `in-process` module with a scope is refused while the host
  auto-provisions;
- shares a worker only with modules of the same scope.

The worker receives the path of an owner-only credential file and the scope name; passwords never
appear in arguments or environment variables. In a container the file is mounted read-only.

### Scope administration

These routes exist only while the host auto-provisions. The MCP tools `protean.scope_*` are
always listed and answer `STATE_CONFLICT` otherwise.

| Route | MCP tool | Does |
| --- | --- | --- |
| `GET /platform/scopes` | `protean.scope_list` | All scopes: `{name, state, dialectId, modules}` |
| `GET /platform/scopes/{name}` | `protean.scope_get` | One scope; empty `404` if unknown |
| `POST /platform/scopes` with `{"name": "..."}` | `protean.scope_create` | Add a scope; `201` with `Location` |
| `POST /platform/scopes/{name}/close` | `protean.scope_close` | Refuse new deploys; running modules keep serving |
| `POST /platform/scopes/{name}/open` | `protean.scope_open` | Back to `ACTIVE` |
| `POST /platform/scopes/{name}/detach` | `protean.scope_detach` | Uninstall the scope's modules and disable its login; data kept |
| `POST /platform/scopes/{name}/destroy?confirm={name}` | `protean.scope_destroy` | Drop the schema and login, irreversibly. Needs `worker.db.allow-destroy: true` and `confirm` equal to the name |

States are `ACTIVE`, `CLOSED` and `DETACHED`. Scopes created through the API are recorded under
`<state_root>/scopes/`. A host restarted while a scope is `CLOSED` still starts; that scope's
modules stay `degraded` until it is reopened and the host restarts.

[Design 29](../design/29-db-scope-provisioning-contract.md) has the provisioning contract and
[`docs/operations/async-sqlx-scope-pools.md`](../operations/async-sqlx-scope-pools.md) shows how an
embedding host registers its own PostgreSQL or MySQL pools per scope.

## Module store backends

By default the host keeps module records as files under `state_root` (or `module-store.dir`).
To keep them in a database instead, set `module_store_url` in the bootstrap **and**
`module-store.backend: "jdbc"` in `config`; one without the other stops startup.

```json
"module_store_url": "sqlite:///tmp/protrus-demo/modules.db?mode=rwc",
"config": {
  "mcp.enabled": true,
  "module-store.backend": "jdbc"
}
```

```text
{"key":"module-store.backend","value":"jdbc","tier":"RESTART_CONDITIONAL","liveApplicable":false}
{"key":"module-store.dir","value":"","tier":"RESTART_ARTIFACT","liveApplicable":false}
{"key":"module-store.dialect","value":"sqlite","tier":"RESTART_ARTIFACT","liveApplicable":false}
```

| Database | URL form | Notes |
| --- | --- | --- |
| SQLite | `sqlite:///abs/path/modules.db?mode=rwc` | `mode=rwc` creates the file |
| PostgreSQL | `postgres://user:password@host:5432/db` | |
| MySQL, MariaDB | `mysql://user:password@host:3306/db` | Without TLS the account must use `mysql_native_password`: Protrus disables the RSA password exchange that other MySQL authentication plugins need over plain connections |

The dialect is detected from the URL scheme; `module-store.dialect` (`sqlite`, `postgresql`,
`mysql`) overrides it. At startup the host creates the `module` and `module_version` tables if
they are missing and runs a self-check that writes and rolls back two 128 KiB rows; a database
that cannot store them fails startup. Artifacts, shared libs and scope records stay on the file
system under `state_root` either way.

The URL is in the bootstrap file, so protect that file like any other credential.

[Design 03](../design/03-artifact-and-store.md) section 5 (in Korean) is the store contract.

Back to the [guide index](README.md).
