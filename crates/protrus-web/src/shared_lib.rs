//! Protean's live shared-lib store surface: `SharedLibAdminController` (`/platform/shared-libs`)
//! and the `protean.*_shared_lib(s)` MCP tools, both over one host-provided store (design 17
//! §4.4). A lib is a named, versioned blob; each store change publishes a new generation id.
use super::{
    AuthenticatedPrincipal, ControlAction, ControlAuthorizer, forbidden_problem, mcp_authorize,
    mcp_error_code, mcp_required, mcp_tool_error, mcp_tool_ok, mcp_tool_problem, problem_response,
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Multipart, Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::sync::Arc;

/// Protean's `SharedLibStore.StoredLib`: metadata for one stored lib. `signerKeyId` and
/// `signature` are null when the upload was unsigned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredLib {
    pub name: String,
    pub version: String,
    pub sha256: String,
    pub size: u64,
    pub signer_key_id: Option<String>,
    pub signature: Option<String>,
}

/// Protean's `SharedLibStore.IncomingLib`: one lib submitted for deployment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncomingLib {
    pub name: String,
    pub version: String,
    pub bytes: Vec<u8>,
    pub signer_key_id: Option<String>,
    pub signature: Option<String>,
}

/// Protean's `SharedLibStore.SharedLibsView`: the current generation id and the live libs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SharedLibsView {
    pub generation: u64,
    pub libs: Vec<StoredLib>,
}

/// How a store operation failed: a Protean `ProteanException` (stable code, formatted detail,
/// extension members), or anything else, such as an I/O failure (Java's `UncheckedIOException`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SharedLibError {
    Problem {
        code: &'static str,
        detail: String,
        extensions: Map<String, Value>,
    },
    Internal(String),
}

impl SharedLibError {
    pub fn invalid_argument(detail: impl Into<String>) -> Self {
        Self::problem("INVALID_ARGUMENT", detail, json!({}))
    }
    /// `SHARED_LIB_NOT_FOUND` with Java's `shared lib not found: {0}` detail and `name` member.
    pub fn not_found(name: &str) -> Self {
        Self::problem(
            "SHARED_LIB_NOT_FOUND",
            format!("shared lib not found: {name}"),
            json!({"name": name}),
        )
    }
    /// `STATE_CONFLICT` for a coordinate whose bytes differ from the stored ones.
    pub fn coordinate_conflict(name: &str, version: &str) -> Self {
        Self::problem(
            "STATE_CONFLICT",
            format!(
                "shared lib {name} version {version} already exists with different content (sha256 mismatch)"
            ),
            json!({"name": name, "version": version}),
        )
    }
    /// `GATE_FAILED` from the `shared-lib-signature` gate, with Java's detail format.
    pub fn signature_rejected(name: &str, reason: &str) -> Self {
        Self::problem(
            "GATE_FAILED",
            format!("promotion gate shared-lib-signature failed: {reason} — shared lib {name}"),
            json!({"name": name}),
        )
    }
    fn problem(code: &'static str, detail: impl Into<String>, extensions: Value) -> Self {
        Self::Problem {
            code,
            detail: detail.into(),
            extensions: match extensions {
                Value::Object(extensions) => extensions,
                _ => Map::new(),
            },
        }
    }
}

/// Protean's `SharedLibStore` together with its `SharedLibSignatureGate`, implemented by the host
/// that persists the libs. `deploy` and `remove` return the resulting current generation id.
pub trait SharedLibSource: Send + Sync {
    fn view(&self) -> Result<SharedLibsView, SharedLibError>;
    /// `None` when the name is not stored.
    fn get(&self, name: &str) -> Result<Option<StoredLib>, SharedLibError>;
    /// Enforces the signature gate on every lib, then stores the bundle as one generation, or
    /// publishes none when every lib already matches the store.
    fn deploy(&self, bundle: Vec<IncomingLib>) -> Result<u64, SharedLibError>;
    fn remove(&self, name: &str) -> Result<u64, SharedLibError>;
}

#[derive(Clone)]
struct SharedLibRouteState {
    store: Arc<dyn SharedLibSource>,
    authorizer: Arc<dyn ControlAuthorizer>,
}

/// Spring's default `max-request-size`, which bounds Java's multipart upload.
const MAX_UPLOAD_BYTES: usize = 10 * 1024 * 1024;

/// Protean's `SharedLibAdminController`.
pub fn shared_lib_router(
    store: Arc<dyn SharedLibSource>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    Router::new()
        .route(
            "/platform/shared-libs",
            get(shared_lib_list)
                .post(shared_lib_deploy)
                .layer(DefaultBodyLimit::max(MAX_UPLOAD_BYTES)),
        )
        .route(
            "/platform/shared-libs/{name}",
            get(shared_lib_get).delete(shared_lib_remove),
        )
        .with_state(SharedLibRouteState { store, authorizer })
}

/// Mounts the shared-lib surface on a control-plane router: `/platform/shared-libs` and, when
/// that router serves MCP, the store behind the shared-lib tools.
pub fn with_shared_libs(
    router: Router,
    store: Arc<dyn SharedLibSource>,
    authorizer: Arc<dyn ControlAuthorizer>,
) -> Router {
    router
        .merge(shared_lib_router(store.clone(), authorizer))
        .layer(axum::Extension(store))
}

/// `ProteanAdminErrorAdvice`: the code's HTTP status, its title, and the extension members.
fn shared_lib_problem(error: &SharedLibError) -> Response {
    let (status, code, detail, extensions) = match error {
        SharedLibError::Problem {
            code,
            detail,
            extensions,
        } => {
            let status = match *code {
                "INVALID_ARGUMENT" => StatusCode::BAD_REQUEST,
                "SHARED_LIB_NOT_FOUND" => StatusCode::NOT_FOUND,
                "STATE_CONFLICT" => StatusCode::CONFLICT,
                "GATE_FAILED" => StatusCode::UNPROCESSABLE_ENTITY,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (status, *code, detail.as_str(), extensions.clone())
        }
        SharedLibError::Internal(detail) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            detail.as_str(),
            Map::new(),
        ),
    };
    let (_, title) = mcp_error_code(code);
    let mut body = json!({
        "type": format!("urn:protean:error:{}", code.to_ascii_lowercase().replace('_', "-")),
        "title": title,
        "status": status.as_u16(),
        "code": code,
        "detail": detail
    });
    if let Some(body) = body.as_object_mut() {
        body.extend(extensions);
    }
    problem_response(status, body)
}

/// Java's controller has no authorization; Rust authorizes store changes as it does module,
/// config, and scope changes. Returns the 403 response when denied.
fn shared_lib_denied(
    state: &SharedLibRouteState,
    principal: Option<&axum::Extension<AuthenticatedPrincipal>>,
    action: ControlAction,
) -> Option<Response> {
    state
        .authorizer
        .authorize(principal.map(|principal| &principal.0), action, None)
        .err()
        .map(|detail| forbidden_problem(&detail))
}

async fn shared_lib_list(State(state): State<SharedLibRouteState>) -> Response {
    match state.store.view() {
        Ok(view) => Json(view).into_response(),
        Err(error) => shared_lib_problem(&error),
    }
}

async fn shared_lib_get(
    State(state): State<SharedLibRouteState>,
    Path(name): Path<String>,
) -> Response {
    match state.store.get(&name) {
        Ok(Some(lib)) => Json(lib).into_response(),
        Ok(None) => shared_lib_problem(&SharedLibError::not_found(&name)),
        Err(error) => shared_lib_problem(&error),
    }
}

/// The multipart form `deploy` binds: parallel `name`/`version` (and optional
/// `signerKeyId`/`signature`) fields, and one `file` part per lib.
#[derive(Default)]
struct DeployForm {
    names: Vec<String>,
    versions: Vec<String>,
    signer_key_ids: Vec<String>,
    signatures: Vec<String>,
    files: Vec<Vec<u8>>,
}

impl DeployForm {
    async fn read(mut multipart: Multipart) -> Result<Self, SharedLibError> {
        let unreadable = |error: axum::extract::multipart::MultipartError| {
            SharedLibError::invalid_argument(format!("failed to read multipart request: {error}"))
        };
        let mut form = Self::default();
        while let Some(field) = multipart.next_field().await.map_err(unreadable)? {
            let Some(name) = field.name().map(str::to_owned) else {
                continue;
            };
            // Spring binds `@RequestPart("file")` to file parts and `@RequestParam` to text
            // fields; a field of any other name is not bound.
            match name.as_str() {
                "file" => form
                    .files
                    .push(field.bytes().await.map_err(unreadable)?.to_vec()),
                "name" => form.names.push(field.text().await.map_err(unreadable)?),
                "version" => form.versions.push(field.text().await.map_err(unreadable)?),
                "signerKeyId" => form
                    .signer_key_ids
                    .push(field.text().await.map_err(unreadable)?),
                "signature" => form
                    .signatures
                    .push(field.text().await.map_err(unreadable)?),
                _ => {}
            }
        }
        Ok(form)
    }

    /// The controller's binding and count checks, in Spring's parameter order.
    fn into_bundle(self) -> Result<Vec<IncomingLib>, SharedLibError> {
        for (field, values) in [("name", &self.names), ("version", &self.versions)] {
            if values.is_empty() {
                return Err(SharedLibError::invalid_argument(format!(
                    "Required request parameter '{field}' for method parameter type List is not present"
                )));
            }
        }
        if self.files.is_empty() {
            return Err(SharedLibError::invalid_argument(
                "Required part 'file' is not present.",
            ));
        }
        let n = self.files.len();
        if self.names.len() != n || self.versions.len() != n {
            return Err(SharedLibError::invalid_argument(format!(
                "shared-lib deploy: name ({}), version ({}) and file ({n}) counts must match",
                self.names.len(),
                self.versions.len()
            )));
        }
        for (field, values) in [
            ("signerKeyId", &self.signer_key_ids),
            ("signature", &self.signatures),
        ] {
            if !values.is_empty() && values.len() != n {
                return Err(SharedLibError::invalid_argument(format!(
                    "shared-lib deploy: {field} ({}) must be parallel to file ({n})",
                    values.len()
                )));
            }
        }
        let mut signer_key_ids = self.signer_key_ids.into_iter();
        let mut signatures = self.signatures.into_iter();
        Ok(self
            .names
            .into_iter()
            .zip(self.versions)
            .zip(self.files)
            .map(|((name, version), bytes)| IncomingLib {
                name,
                version,
                bytes,
                signer_key_id: signer_key_ids.next(),
                signature: signatures.next(),
            })
            .collect())
    }
}

async fn shared_lib_deploy(
    State(state): State<SharedLibRouteState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    multipart: Result<Multipart, axum::extract::multipart::MultipartRejection>,
) -> Response {
    if let Some(denied) =
        shared_lib_denied(&state, principal.as_ref(), ControlAction::DeploySharedLib)
    {
        return denied;
    }
    let deployed = async {
        let multipart = multipart
            .map_err(|rejection| SharedLibError::invalid_argument(rejection.body_text()))?;
        let bundle = DeployForm::read(multipart).await?.into_bundle()?;
        state.store.deploy(bundle)?;
        state.store.view()
    };
    match deployed.await {
        Ok(view) => (StatusCode::CREATED, Json(view)).into_response(),
        Err(error) => shared_lib_problem(&error),
    }
}

async fn shared_lib_remove(
    State(state): State<SharedLibRouteState>,
    principal: Option<axum::Extension<AuthenticatedPrincipal>>,
    Path(name): Path<String>,
) -> Response {
    if let Some(denied) =
        shared_lib_denied(&state, principal.as_ref(), ControlAction::RemoveSharedLib)
    {
        return denied;
    }
    match state.store.remove(&name) {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => shared_lib_problem(&error),
    }
}

pub(super) const MCP_SHARED_LIB_TOOLS: [&str; 4] = [
    "protean.deploy_shared_lib",
    "protean.list_shared_libs",
    "protean.get_shared_lib",
    "protean.remove_shared_lib",
];

/// The shared-lib tools' descriptors as Java declares them (`SharedLibToolSchemas` and each
/// tool's schema, title, and annotations).
pub(super) fn mcp_shared_lib_tools() -> Vec<Value> {
    let stored_lib = json!({
        "type": "object",
        "properties": {
            "name": {"type": "string"},
            "version": {"type": "string"},
            "sha256": {"type": "string"},
            "size": {"type": "integer"},
            "signerKeyId": {"type": ["string", "null"]},
            "signature": {"type": ["string", "null"]}
        },
        "required": ["name", "version", "sha256", "size"]
    });
    let view = json!({
        "type": "object",
        "properties": {
            "generation": {"type": "integer", "description": "The current parent-tier generation id"},
            "libs": {"type": "array", "items": stored_lib}
        },
        "required": ["generation", "libs"]
    });
    let read_only = json!({"readOnlyHint": true, "idempotentHint": true, "openWorldHint": false});
    let tool = |name: &str,
                title: &str,
                description: &str,
                input: Value,
                output: &Value,
                annotations: Value| {
        json!({
            "name": name,
            "title": title,
            "description": description,
            "inputSchema": input,
            "outputSchema": output,
            "annotations": annotations
        })
    };
    let name_input = |description: &str| {
        json!({
            "type": "object",
            "properties": {"name": {"type": "string", "minLength": 1, "description": description}},
            "required": ["name"]
        })
    };
    vec![
        tool(
            "protean.deploy_shared_lib",
            "Deploy Shared Lib",
            "Uploads a native jar (Base64) to the live shared-lib store and publishes a new shared-lib generation. For large jars prefer the REST multipart endpoint POST /platform/shared-libs.",
            json!({
                "type": "object",
                "properties": {
                    "name": {"type": "string", "minLength": 1, "description": "Logical lib name (unique key in the store)"},
                    "version": {"type": "string", "minLength": 1, "description": "Lib version"},
                    "bytesBase64": {"type": "string", "minLength": 1, "description": "Base64 of the jar file bytes"},
                    "signerKeyId": {"type": "string", "description": "Optional Ed25519 signer key id (trust seam)"},
                    "signature": {"type": "string", "description": "Optional Base64 signature (trust seam)"}
                },
                "required": ["name", "version", "bytesBase64"]
            }),
            &view,
            json!({"readOnlyHint": false, "destructiveHint": false, "idempotentHint": false, "openWorldHint": false}),
        ),
        tool(
            "protean.list_shared_libs",
            "List Shared Libs",
            "Lists the live shared-lib store: the current parent-tier generation id and every stored lib.",
            json!({"type": "object", "properties": {}}),
            &view,
            read_only.clone(),
        ),
        tool(
            "protean.get_shared_lib",
            "Get Shared Lib",
            "Retrieves the metadata (version, sha256, size, signer) of a single stored shared lib by name.",
            name_input("Stored lib name"),
            &stored_lib,
            read_only,
        ),
        tool(
            "protean.remove_shared_lib",
            "Remove Shared Lib",
            "Removes a lib from the shared-lib store (future generations only; in-use generations keep it).",
            name_input("Stored lib name to remove"),
            &view,
            json!({"readOnlyHint": false, "destructiveHint": true, "idempotentHint": false, "openWorldHint": false}),
        ),
    ]
}

/// A store failure as Java's dispatcher renders it: a `ProteanException` becomes a stable-code
/// problem result, anything else code-less `isError` text.
fn mcp_shared_lib_error(error: SharedLibError) -> Value {
    match error {
        SharedLibError::Problem {
            code,
            detail,
            extensions,
        } => mcp_tool_problem(code, &detail, Value::Object(extensions)),
        SharedLibError::Internal(detail) => mcp_tool_error(&detail),
    }
}

/// Runs one shared-lib tool after the dispatcher's authorization. `Err` is a protocol-level
/// `INVALID_ARGUMENT` (Java's `McpException.invalidParams`); everything else is a tool result.
/// Without a mounted store the tools answer `STATE_CONFLICT`: Java always has its store bean.
pub(super) fn mcp_shared_lib_call(
    store: Option<&dyn SharedLibSource>,
    authorizer: &dyn ControlAuthorizer,
    principal: Option<&AuthenticatedPrincipal>,
    name: &str,
    arguments: Option<&Value>,
) -> Result<Value, String> {
    if let Some(denied) = mcp_authorize(authorizer, principal, name, arguments) {
        return Ok(denied);
    }
    let Some(store) = store else {
        return Ok(mcp_tool_problem(
            "STATE_CONFLICT",
            "shared-lib tools require a shared-lib store — this host did not mount one",
            json!({}),
        ));
    };
    let view = || store.view().map_err(mcp_shared_lib_error);
    Ok(match name {
        "protean.list_shared_libs" => match view() {
            Ok(view) => mcp_tool_ok(
                format!(
                    "Shared libs: {} (generation {})",
                    view.libs.len(),
                    view.generation
                ),
                json!(view),
            ),
            Err(error) => error,
        },
        "protean.get_shared_lib" => {
            let lib = mcp_required(arguments, "get_shared_lib", "name")?;
            match store.get(&lib) {
                Ok(Some(found)) => mcp_tool_ok(format!("Shared lib {lib}"), json!(found)),
                Ok(None) => mcp_shared_lib_error(SharedLibError::not_found(&lib)),
                Err(error) => mcp_shared_lib_error(error),
            }
        }
        "protean.remove_shared_lib" => {
            let lib = mcp_required(arguments, "remove_shared_lib", "name")?;
            match store
                .remove(&lib)
                .map_err(mcp_shared_lib_error)
                .and_then(|generation| {
                    view().map(|view| {
                        mcp_tool_ok(
                            format!("Shared lib {lib} removed → generation {generation}"),
                            json!(view),
                        )
                    })
                }) {
                Ok(result) | Err(result) => result,
            }
        }
        _ => {
            let lib = mcp_required(arguments, "deploy_shared_lib", "name")?;
            let version = mcp_required(arguments, "deploy_shared_lib", "version")?;
            let encoded = mcp_required(arguments, "deploy_shared_lib", "bytesBase64")?;
            let bytes = java_base64_decode(&encoded)
                .ok_or_else(|| "deploy_shared_lib: bytesBase64 is not valid Base64".to_owned())?;
            // `hasNonNull(field) ? get(field).asText() : null`.
            let optional = |field: &str| {
                arguments
                    .and_then(|arguments| arguments.get(field))
                    .filter(|value| !value.is_null())
                    .and_then(super::jackson_text)
            };
            let incoming = IncomingLib {
                name: lib.clone(),
                version: version.clone(),
                bytes,
                signer_key_id: optional("signerKeyId"),
                signature: optional("signature"),
            };
            match store
                .deploy(vec![incoming])
                .map_err(mcp_shared_lib_error)
                .and_then(|generation| {
                    view().map(|view| {
                        mcp_tool_ok(
                            format!("Shared lib {lib} {version} stored → generation {generation}"),
                            json!(view),
                        )
                    })
                }) {
                Ok(result) | Err(result) => result,
            }
        }
    })
}

/// `java.util.Base64.getDecoder()`: the standard alphabet, padding optional, no line breaks.
pub fn java_base64_decode(text: &str) -> Option<Vec<u8>> {
    use base64::Engine as _;
    base64::engine::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::GeneralPurposeConfig::new()
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    )
    .decode(text)
    .ok()
}
