//! Protean's DB scope admin surface: `ScopeAdminController` (`/platform/scopes`) and the
//! `protean.scope_*` MCP tools (`ScopeTools`), both over one host-provided service (design 29).
use super::{
    AuthenticatedPrincipal, ControlAuthorizer, ControlAction, forbidden_problem, jackson_text,
    mcp_authorize, mcp_error_code, mcp_tool_error, mcp_tool_ok, mcp_tool_problem,
    problem_response,
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderValue, StatusCode, header::LOCATION},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

/// Protean's `ScopeRecord.State`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ScopeState {
    /// Provisioned or provisionable; accepts deploys.
    Active,
    /// New deploys rejected; running modules keep serving.
    Closed,
    /// Login dropped and modules undeployed; schema and data retained.
    Detached,
}

impl ScopeState {
    fn name(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Closed => "CLOSED",
            Self::Detached => "DETACHED",
        }
    }
}

/// Protean's `ScopeAdminService.ScopeView`: a scope's registry state plus the number of stored
/// modules bound to it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopeView {
    pub name: String,
    pub state: ScopeState,
    pub dialect_id: Option<String>,
    pub modules: usize,
}

/// How a scope operation failed, by the Java exception it stands for: `IllegalArgumentException`
/// (400), `IllegalStateException` (409), or anything else, such as a provisioner failure (500).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScopeError {
    InvalidArgument(String),
    StateConflict(String),
    Internal(String),
}

impl ScopeError {
    fn detail(&self) -> &str {
        match self {
            Self::InvalidArgument(detail) | Self::StateConflict(detail) | Self::Internal(detail) => {
                detail
            }
        }
    }
}

/// Protean's `ScopeAdminService`, implemented by the host that owns DB provisioning.
pub trait ScopeAdminSource: Send + Sync {
    fn list(&self) -> Result<Vec<ScopeView>, ScopeError>;
    /// `None` when the name is not a known scope.
    fn get(&self, name: &str) -> Result<Option<ScopeView>, ScopeError>;
    fn create(&self, name: &str) -> Result<ScopeView, ScopeError>;
    fn close(&self, name: &str) -> Result<ScopeView, ScopeError>;
    fn open(&self, name: &str) -> Result<ScopeView, ScopeError>;
    fn detach(&self, name: &str) -> Result<ScopeView, ScopeError>;
    fn destroy(&self, name: &str, confirm: Option<&str>) -> Result<(), ScopeError>;
}

#[derive(Clone)]
struct ScopeRouteState {
    admin: Arc<dyn ScopeAdminSource>,
    authorizer: Arc<dyn ControlAuthorizer>,
}

/// Protean's `ScopeAdminController`.
pub fn scope_router(
    admin: Arc<dyn ScopeAdminSource>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    Router::new()
        .route("/platform/scopes", get(scope_list).post(scope_create))
        .route("/platform/scopes/{name}", get(scope_get))
        .route("/platform/scopes/{name}/close", post(scope_close))
        .route("/platform/scopes/{name}/open", post(scope_open))
        .route("/platform/scopes/{name}/detach", post(scope_detach))
        .route("/platform/scopes/{name}/destroy", post(scope_destroy))
        .with_state(ScopeRouteState { admin, authorizer })
}

/// Mounts the scope surface on a control-plane router: `/platform/scopes` and, when that router
/// serves MCP, the service behind the `protean.scope_*` tools. Java registers the REST controller
/// only under auto-provision, so a host mounts this only when it provisions DB scopes; the tools
/// are listed regardless and answer `STATE_CONFLICT` without it.
pub fn with_scopes(
    router: Router,
    admin: Arc<dyn ScopeAdminSource>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    router
        .merge(scope_router(admin.clone(), authorizer))
        .layer(axum::Extension(admin))
}

fn scope_problem(error: &ScopeError) -> Response {
    let (status, code) = match error {
        ScopeError::InvalidArgument(_) => (StatusCode::BAD_REQUEST, "INVALID_ARGUMENT"),
        ScopeError::StateConflict(_) => (StatusCode::CONFLICT, "STATE_CONFLICT"),
        ScopeError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
    };
    let (_, title) = mcp_error_code(code);
    problem_response(
        status,
        json!({
            "type": format!("urn:protean:error:{}", code.to_ascii_lowercase().replace('_', "-")),
            "title": title,
            "status": status.as_u16(),
            "code": code,
            "detail": error.detail()
        }),
    )
}

fn scope_respond<T: Serialize>(result: Result<T, ScopeError>) -> Response {
    match result {
        Ok(body) => Json(body).into_response(),
        Err(error) => scope_problem(&error),
    }
}

/// Java's controller has no authorization; Rust authorizes scope changes as it does module and
/// config changes (design 29). Returns the 403 response when denied.
fn scope_denied(
    state: &ScopeRouteState,
    principal: Option<&axum::Extension<AuthenticatedPrincipal>>,
    action: ControlAction,
) -> Option<Response> {
    state
        .authorizer
        .authorize(principal.map(|principal| &principal.0), action, None)
        .err()
        .map(|detail| forbidden_problem(&detail))
}

async fn scope_list(State(state): State<ScopeRouteState>) -> Response {
    scope_respond(state.admin.list())
}

async fn scope_get(State(state): State<ScopeRouteState>, Path(name): Path<String>) -> Response {
    match state.admin.get(&name) {
        Ok(Some(view)) => Json(view).into_response(),
        // `ResponseEntity.of(Optional.empty())`: 404 with no body.
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => scope_problem(&error),
    }
}

async fn scope_create(
    State(state): State<ScopeRouteState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(denied) = scope_denied(&state, principal.as_ref(), ControlAction::ManageScope) {
        return denied;
    }
    // Jackson binds `CreateScopeRequest.name` as text; absent or null reaches the service as null.
    let name = body.get("name").and_then(jackson_text).unwrap_or_default();
    match state.admin.create(&name) {
        Ok(view) => {
            let mut response = (StatusCode::CREATED, Json(&view)).into_response();
            if let Ok(location) = HeaderValue::from_str(&format!("/platform/scopes/{}", view.name)) {
                response.headers_mut().insert(LOCATION, location);
            }
            response
        }
        Err(error) => scope_problem(&error),
    }
}

fn scope_transition(
    state: &ScopeRouteState,
    principal: Option<&axum::Extension<AuthenticatedPrincipal>>,
    action: ControlAction,
    operation: impl FnOnce(&dyn ScopeAdminSource) -> Result<ScopeView, ScopeError>,
) -> Response {
    match scope_denied(state, principal, action) {
        Some(denied) => denied,
        None => scope_respond(operation(&*state.admin)),
    }
}

async fn scope_close(
    State(state): State<ScopeRouteState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(name): Path<String>,
) -> Response {
    scope_transition(&state, principal.as_ref(), ControlAction::ManageScope, |admin| {
        admin.close(&name)
    })
}

async fn scope_open(
    State(state): State<ScopeRouteState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(name): Path<String>,
) -> Response {
    scope_transition(&state, principal.as_ref(), ControlAction::ManageScope, |admin| {
        admin.open(&name)
    })
}

async fn scope_detach(
    State(state): State<ScopeRouteState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(name): Path<String>,
) -> Response {
    scope_transition(&state, principal.as_ref(), ControlAction::DetachScope, |admin| {
        admin.detach(&name)
    })
}

#[derive(Deserialize)]
struct DestroyParams {
    confirm: Option<String>,
}

async fn scope_destroy(
    State(state): State<ScopeRouteState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(name): Path<String>,
    Query(params): Query<DestroyParams>,
) -> Response {
    if let Some(denied) = scope_denied(&state, principal.as_ref(), ControlAction::DestroyScope) {
        return denied;
    }
    // `@RequestParam String confirm` is required; an empty value still binds.
    let Some(confirm) = params.confirm else {
        return scope_problem(&ScopeError::InvalidArgument(
            "Required request parameter 'confirm' for method parameter type String is not present"
                .into(),
        ));
    };
    match state.admin.destroy(&name, Some(&confirm)) {
        Ok(()) => Json(json!({"name": name, "destroyed": true})).into_response(),
        Err(error) => scope_problem(&error),
    }
}

pub(super) const MCP_SCOPE_TOOLS: [&str; 7] = [
    "protean.scope_list",
    "protean.scope_get",
    "protean.scope_create",
    "protean.scope_open",
    "protean.scope_close",
    "protean.scope_detach",
    "protean.scope_destroy",
];

/// `ScopeTools`' descriptors: names, titles, descriptions, schemas, and annotations as Java
/// declares them.
pub(super) fn mcp_scope_tools() -> Vec<Value> {
    let view = json!({
        "type": "object",
        "properties": {
            "name": {"type": "string", "description": "Scope name."},
            "state": {"type": "string", "description": "Lifecycle state.", "enum": ["ACTIVE", "CLOSED", "DETACHED"]},
            "dialectId": {"type": ["string", "null"]},
            "modules": {"type": "integer", "description": "ACTIVE modules bound to the scope."}
        },
        "required": ["name", "state", "modules"],
        "additionalProperties": false
    });
    let name_only = json!({
        "type": "object",
        "properties": {"name": {"type": "string", "description": "Scope name."}},
        "required": ["name"],
        "additionalProperties": false
    });
    let read_only = json!({"readOnlyHint": true, "idempotentHint": true, "openWorldHint": false});
    let reversible = json!({"readOnlyHint": false, "destructiveHint": false, "idempotentHint": true, "openWorldHint": false});
    let tool = |name: &str, title: &str, description: &str, input: &Value, output: &Value, annotations: &Value| {
        json!({
            "name": name,
            "title": title,
            "description": description,
            "inputSchema": input,
            "outputSchema": output,
            "annotations": annotations
        })
    };
    vec![
        tool(
            "protean.scope_list",
            "List Scopes",
            "Lists all known DB scopes (registry ∪ startup seed) with state (ACTIVE/CLOSED/DETACHED), dialect, and current module count. Requires worker.db.auto-provision.",
            &json!({"type": "object", "properties": {}, "additionalProperties": false}),
            &json!({
                "type": "object",
                "properties": {"scopes": {"type": "array", "items": view}},
                "required": ["scopes"],
                "additionalProperties": false
            }),
            &read_only,
        ),
        tool(
            "protean.scope_get",
            "Get Scope",
            "Returns one scope's state, dialect, and module count (error if the scope is unknown). Requires worker.db.auto-provision.",
            &name_only,
            &view,
            &read_only,
        ),
        tool(
            "protean.scope_create",
            "Create Scope",
            "Creates (or reopens) a scope as ACTIVE. The database is provisioned lazily on the first deploy. Idempotent. Requires worker.db.auto-provision.",
            &name_only,
            &view,
            &reversible,
        ),
        tool(
            "protean.scope_open",
            "Open Scope",
            "Reopens a CLOSED scope back to ACTIVE so modules can deploy to it again. Requires worker.db.auto-provision.",
            &name_only,
            &view,
            &reversible,
        ),
        tool(
            "protean.scope_close",
            "Close Scope",
            "Closes a scope: new deploys are rejected, running modules keep serving. Reversible via protean.scope_open. Data untouched. Requires worker.db.auto-provision.",
            &name_only,
            &view,
            &reversible,
        ),
        tool(
            "protean.scope_detach",
            "Detach Scope",
            "Detaches a scope: undeploys its modules and drops its DB login, but retains the database and all data. Reversible — re-create and redeploy re-provisions the login. Requires worker.db.auto-provision.",
            &name_only,
            &view,
            &reversible,
        ),
        tool(
            "protean.scope_destroy",
            "Destroy Scope",
            "IRREVERSIBLY drops a scope's database/schema after undeploying its modules — all data is lost. Guarded: requires worker.db.allow-destroy=true and 'confirm' equal to the scope name.",
            &json!({
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "Scope name."},
                    "confirm": {"type": "string", "description": "Must equal 'name' to acknowledge irreversible deletion."}
                },
                "required": ["name", "confirm"],
                "additionalProperties": false
            }),
            &json!({
                "type": "object",
                "properties": {"name": {"type": "string"}, "destroyed": {"type": "boolean"}},
                "required": ["name", "destroyed"],
                "additionalProperties": false
            }),
            &json!({"readOnlyHint": false, "destructiveHint": true, "idempotentHint": false, "openWorldHint": false}),
        ),
    ]
}

/// Runs one scope tool in `ScopeTools.Base.call`'s order, after the dispatcher's authorization:
/// declared required fields, then the auto-provision gate, then the service. Service failures are
/// code-less `isError` text, as Java's dispatcher renders a plain `RuntimeException`.
pub(super) fn mcp_scope_call(
    admin: Option<&dyn ScopeAdminSource>,
    authorizer: &dyn ControlAuthorizer,
    principal: Option<&AuthenticatedPrincipal>,
    name: &str,
    arguments: Option<&Value>,
) -> Value {
    if let Some(denied) = mcp_authorize(authorizer, principal, name, arguments) {
        return denied;
    }
    let required: &[&str] = match name {
        "protean.scope_list" => &[],
        "protean.scope_destroy" => &["name", "confirm"],
        _ => &["name"],
    };
    for field in required {
        let missing = match arguments.and_then(|arguments| arguments.get(*field)) {
            None | Some(Value::Null) => true,
            Some(Value::String(text)) => text.trim().is_empty(),
            Some(_) => false,
        };
        if missing {
            return mcp_tool_problem("INVALID_ARGUMENT", &format!("'{field}' is required"), json!({}));
        }
    }
    let Some(admin) = admin else {
        return mcp_tool_problem(
            "STATE_CONFLICT",
            "scope tools require worker.db.auto-provision=true — auto-provision is disabled, so there are no scopes to manage",
            json!({}),
        );
    };
    if name == "protean.scope_list" {
        return match admin.list() {
            Ok(scopes) => mcp_tool_ok(
                format!("Known scopes: {}", scopes.len()),
                json!({"scopes": scopes}),
            ),
            Err(error) => mcp_tool_error(error.detail()),
        };
    }
    // `requiredName`: a non-text value that passed the field check but reads as blank text.
    let Some(scope) = arguments
        .and_then(|arguments| arguments.get("name"))
        .and_then(jackson_text)
        .filter(|text| !text.trim().is_empty())
    else {
        return mcp_tool_error("'name' is required");
    };
    let view = |result: Result<ScopeView, ScopeError>, text: &str| match result {
        Ok(view) => mcp_tool_ok(text.to_owned(), json!(view)),
        Err(error) => mcp_tool_error(error.detail()),
    };
    match name {
        "protean.scope_get" => match admin.get(&scope) {
            Ok(Some(found)) => mcp_tool_ok(
                format!("Scope {scope} ({})", found.state.name()),
                json!(found),
            ),
            Ok(None) => mcp_tool_error(&format!("unknown scope '{scope}'")),
            Err(error) => mcp_tool_error(error.detail()),
        },
        "protean.scope_create" => view(
            admin.create(&scope),
            &format!("Scope {scope} created/opened (ACTIVE)"),
        ),
        "protean.scope_open" => view(admin.open(&scope), &format!("Scope {scope} reopened (ACTIVE)")),
        "protean.scope_close" => view(
            admin.close(&scope),
            &format!("Scope {scope} closed (new deploys rejected)"),
        ),
        "protean.scope_detach" => view(
            admin.detach(&scope),
            &format!("Scope {scope} detached (data retained)"),
        ),
        _ => {
            let confirm = arguments
                .and_then(|arguments| arguments.get("confirm"))
                .and_then(jackson_text);
            match admin.destroy(&scope, confirm.as_deref()) {
                Ok(()) => mcp_tool_ok(
                    format!("Scope {scope} destroyed (database dropped, irreversible)"),
                    json!({"name": scope, "destroyed": true}),
                ),
                Err(error) => mcp_tool_error(error.detail()),
            }
        }
    }
}
