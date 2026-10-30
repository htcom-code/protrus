//! Protean `McpDispatcher`'s server-global features: list pagination, `logging/setLevel` with
//! `notifications/message`, `completion/complete`, and `resources/subscribe` with
//! `notifications/resources/updated` (design 17 §4.6).
use super::{ControlPlaneSource, McpSessionStore, jackson_text, mcp_list_modules};
use serde_json::{Value, json};
use std::sync::atomic::Ordering;

/// Protean's `McpDispatcher.DEFAULT_PAGE_SIZE`.
pub const MCP_DEFAULT_PAGE_SIZE: usize = 100;

/// Protean's `McpLogLevel`, in severity order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum McpLogLevel {
    Debug,
    Info,
    Notice,
    Warning,
    Error,
    Critical,
    Alert,
    Emergency,
}

impl McpLogLevel {
    const ALL: [Self; 8] = [
        Self::Debug,
        Self::Info,
        Self::Notice,
        Self::Warning,
        Self::Error,
        Self::Critical,
        Self::Alert,
        Self::Emergency,
    ];

    /// `fromWire`: the level name in any case, or `None`.
    pub fn from_wire(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|level| level.wire().eq_ignore_ascii_case(name))
    }

    /// The lowercase MCP wire name.
    pub fn wire(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Notice => "notice",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Critical => "critical",
            Self::Alert => "alert",
            Self::Emergency => "emergency",
        }
    }

    pub(super) fn from_index(index: u8) -> Self {
        Self::ALL[usize::from(index).min(Self::ALL.len() - 1)]
    }
}

impl McpSessionStore {
    /// The server-global log threshold (`INFO` until `logging/setLevel`).
    pub fn log_level(&self) -> McpLogLevel {
        McpLogLevel::from_index(self.log_level.load(Ordering::SeqCst))
    }

    /// `setPageSize`: the list page size; zero is ignored.
    pub fn set_page_size(&self, size: usize) {
        if size > 0 {
            self.page_size.store(size, Ordering::SeqCst);
        }
    }

    /// `emitLog`: sends `notifications/message` to every session when `level` is at or above the
    /// threshold. `logger` is omitted when `None`; `data` is any JSON.
    pub async fn emit_log(&self, level: McpLogLevel, logger: Option<&str>, data: Value) {
        if level < self.log_level() {
            return;
        }
        let mut params = json!({"level": level.wire()});
        if let Some(logger) = logger {
            params["logger"] = json!(logger);
        }
        params["data"] = data;
        self.broadcast(json!({
            "jsonrpc": "2.0",
            "method": "notifications/message",
            "params": params
        }))
        .await;
    }

    /// `notifyResourceUpdated`: sends `notifications/resources/updated` to every session, only for
    /// a subscribed uri. Subscriptions are server-global, as in Java.
    pub async fn notify_resource_updated(&self, uri: &str) {
        let subscribed = self
            .subscriptions
            .lock()
            .expect("MCP subscription lock is not poisoned")
            .contains(uri);
        if subscribed {
            self.broadcast(json!({
                "jsonrpc": "2.0",
                "method": "notifications/resources/updated",
                "params": {"uri": uri}
            }))
            .await;
        }
    }

    /// `logging/setLevel`.
    pub(super) fn set_log_level(&self, params: Option<&Value>) -> Result<Value, String> {
        let level = params
            .and_then(|params| params.get("level"))
            .and_then(jackson_text);
        let parsed = level
            .as_deref()
            .and_then(McpLogLevel::from_wire)
            .ok_or_else(|| format!("unknown log level: {}", level.as_deref().unwrap_or("null")))?;
        self.log_level.store(parsed as u8, Ordering::SeqCst);
        Ok(json!({}))
    }

    /// `resources/subscribe` (`subscribe: true`) and `resources/unsubscribe`. Idempotent.
    pub(super) fn set_subscription(
        &self,
        params: Option<&Value>,
        subscribe: bool,
    ) -> Result<Value, String> {
        let method = if subscribe {
            "resources/subscribe"
        } else {
            "resources/unsubscribe"
        };
        let uri = params
            .and_then(|params| params.get("uri"))
            .and_then(jackson_text)
            .ok_or_else(|| format!("{method}: uri required"))?;
        let mut subscriptions = self
            .subscriptions
            .lock()
            .expect("MCP subscription lock is not poisoned");
        if subscribe {
            subscriptions.insert(uri);
        } else {
            subscriptions.remove(&uri);
        }
        Ok(json!({}))
    }

    /// `paginate`: the page of `result[field]` after `params.cursor`, with `nextCursor` (a URL-safe
    /// Base64 offset) when more remain.
    pub(super) fn paginate(
        &self,
        result: &mut Value,
        field: &str,
        params: Option<&Value>,
    ) -> Result<(), String> {
        let Some(all) = result.get_mut(field).and_then(Value::as_array_mut) else {
            return Ok(());
        };
        let offset = decode_cursor(params)?.min(all.len());
        let end = offset
            .saturating_add(self.page_size.load(Ordering::SeqCst))
            .min(all.len());
        let total = all.len();
        if offset > 0 || end < total {
            *all = all.drain(offset..end).collect();
        }
        if end < total {
            result["nextCursor"] = json!(encode_cursor(end));
        }
        Ok(())
    }
}

fn cursor_engine() -> base64::engine::GeneralPurpose {
    base64::engine::GeneralPurpose::new(
        &base64::alphabet::URL_SAFE,
        base64::engine::GeneralPurposeConfig::new()
            .with_encode_padding(false)
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    )
}

/// `decodeCursor`: Java's URL decoder, then `Integer.parseInt` of the UTF-8 text; a negative
/// offset or anything unparsable is `invalid cursor`.
fn decode_cursor(params: Option<&Value>) -> Result<usize, String> {
    use base64::Engine as _;
    let Some(cursor) = params
        .and_then(|params| params.get("cursor"))
        .and_then(jackson_text)
    else {
        return Ok(0);
    };
    let invalid = || "invalid cursor".to_owned();
    let decoded = cursor_engine().decode(cursor).map_err(|_| invalid())?;
    let text = String::from_utf8_lossy(&decoded);
    let offset = text.parse::<i32>().map_err(|_| invalid())?;
    usize::try_from(offset).map_err(|_| invalid())
}

fn encode_cursor(offset: usize) -> String {
    use base64::Engine as _;
    cursor_engine().encode(offset.to_string())
}

/// `completion/complete`: `ref/prompt` has no candidates (the `create-module` purpose is free
/// text); `ref/resource` completes the `id` of a `protean://modules/` template by prefix over the
/// deployed module ids, sorted, at most 100.
pub(super) fn complete(
    source: &dyn ControlPlaneSource,
    params: Option<&Value>,
) -> Result<Value, (&'static str, String)> {
    let Some(params) = params else {
        return Err((
            "INVALID_ARGUMENT",
            "completion/complete: params required".into(),
        ));
    };
    let text = |value: Option<&Value>| value.and_then(jackson_text);
    let reference = params.get("ref");
    let argument = params.get("argument");
    let argument_name = text(argument.and_then(|argument| argument.get("name")));
    let values: Vec<String> =
        match text(reference.and_then(|reference| reference.get("type"))).as_deref() {
            Some("ref/prompt") => Vec::new(),
            Some("ref/resource") => {
                let uri = text(reference.and_then(|reference| reference.get("uri")));
                if uri.is_some_and(|uri| uri.starts_with("protean://modules/"))
                    && argument_name.as_deref() == Some("id")
                {
                    let prefix = text(argument.and_then(|argument| argument.get("value")))
                        .unwrap_or_default();
                    let mut ids: Vec<String> = mcp_list_modules(source)
                        .map_err(|error| ("INTERNAL_ERROR", error))?
                        .into_iter()
                        .map(|module| module.id)
                        .filter(|id| id.starts_with(&prefix))
                        .collect();
                    ids.sort();
                    ids.truncate(100);
                    ids
                } else {
                    Vec::new()
                }
            }
            other => {
                return Err((
                    "INVALID_ARGUMENT",
                    format!("unknown completion ref type: {}", other.unwrap_or("null")),
                ));
            }
        };
    Ok(json!({"completion": {"total": values.len(), "values": values, "hasMore": false}}))
}

/// What a runtime-registered tool reports back: Java's `McpToolResult` (text, structured content,
/// `isError`, or a stable-code problem), or a protocol error (Java's `McpException`).
#[derive(Clone, Debug, PartialEq)]
pub enum McpToolOutcome {
    /// The tool result as sent: `{content, structuredContent?, isError}`.
    Result(Value),
    /// A domain failure with a stable code: Java's `ProteanException`, rendered as a problem
    /// result with the extension members.
    Problem {
        code: String,
        detail: String,
        extensions: Value,
    },
    /// Any other failure: Java's plain `RuntimeException`, a code-less `isError` text.
    Failure(String),
    /// Java's `McpException.invalidParams`: a protocol-level `INVALID_ARGUMENT` error.
    InvalidParams(String),
}

impl McpToolOutcome {
    /// `McpToolResult.ok(text)`.
    pub fn text(text: impl Into<String>) -> Self {
        Self::Result(super::mcp_tool_text(text.into()))
    }
    /// `McpToolResult.ok(text, structured)`.
    pub fn structured(text: impl Into<String>, structured: Value) -> Self {
        Self::Result(super::mcp_tool_ok(text.into(), structured))
    }
}

/// Java's `McpCallContext` for a runtime-registered tool: the caller, the session, the request's
/// `_meta`, and its progress sink, which also carries the request's cancellation.
#[derive(Clone, Default)]
pub struct McpCallContext {
    pub principal: Option<super::AuthenticatedPrincipal>,
    pub session_id: Option<String>,
    pub meta: Option<Value>,
    pub(super) progress: Option<std::sync::Arc<McpProgress>>,
}

impl McpCallContext {
    /// `ctx.progress().report(current, total, message)`: `Err` once the request was cancelled
    /// (Java's `McpCancellation.Cancelled`); return it as `McpToolOutcome::Failure`.
    pub fn report_progress(
        &self,
        current: u64,
        total: u64,
        message: Option<&str>,
    ) -> Result<(), String> {
        match &self.progress {
            Some(progress) => progress.report(current, total, message),
            None => Ok(()),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.progress
            .as_ref()
            .is_some_and(|progress| progress.cancellation.is_cancelled())
    }
}

/// Protean's `McpTool`: a tool an embedder registers at runtime with
/// `McpSessionStore::register_tool` (Java's `McpDispatcher.registerTool`).
pub trait McpTool: Send + Sync {
    fn name(&self) -> String;
    fn description(&self) -> String;
    fn input_schema(&self) -> Value;
    fn title(&self) -> Option<String> {
        None
    }
    fn output_schema(&self) -> Option<Value> {
        None
    }
    /// The `annotations` object, e.g. `{"readOnlyHint": true}`.
    fn annotations(&self) -> Option<Value> {
        None
    }
    /// Java's default is `CUSTOM`.
    fn action(&self) -> super::ControlAction {
        super::ControlAction::Custom
    }
    /// Java's default: the `id` argument read as text.
    fn target_module_id(&self, arguments: &Value) -> Option<String> {
        arguments.get("id").and_then(jackson_text)
    }
    fn call(&self, arguments: &Value, context: &McpCallContext) -> McpToolOutcome;
}

impl McpSessionStore {
    /// `registerTool`: adds or replaces (by name, built-in tools included) a tool, then sends
    /// `notifications/tools/list_changed` to every session.
    pub async fn register_tool(&self, tool: std::sync::Arc<dyn McpTool>) {
        {
            let mut tools = self.tools.write().expect("MCP tool lock is not poisoned");
            let name = tool.name();
            match tools.iter().position(|existing| existing.name() == name) {
                Some(index) => tools[index] = tool,
                None => tools.push(tool),
            }
        }
        self.notify_tools_changed().await;
    }

    /// `unregisterTool`: removes a registered tool; sends nothing when the name was not there.
    pub async fn unregister_tool(&self, name: &str) {
        let removed = {
            let mut tools = self.tools.write().expect("MCP tool lock is not poisoned");
            let before = tools.len();
            tools.retain(|tool| tool.name() != name);
            tools.len() != before
        };
        if removed {
            self.notify_tools_changed().await;
        }
    }

    async fn notify_tools_changed(&self) {
        self.broadcast(json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}))
            .await;
    }

    pub(super) fn registered_tool(&self, name: &str) -> Option<std::sync::Arc<dyn McpTool>> {
        self.tools
            .read()
            .expect("MCP tool lock is not poisoned")
            .iter()
            .find(|tool| tool.name() == name)
            .cloned()
    }

    /// Lays the registered tools over the built-in list: a registered name replaces the built-in
    /// entry in place, a new name is appended, as Java's name-keyed tool map holds one per name.
    pub(super) fn overlay_registered_tools(&self, tools: &mut Vec<Value>) {
        for tool in self
            .tools
            .read()
            .expect("MCP tool lock is not poisoned")
            .iter()
        {
            let mut descriptor = json!({"name": tool.name()});
            if let Some(title) = tool.title() {
                descriptor["title"] = json!(title);
            }
            descriptor["description"] = json!(tool.description());
            descriptor["inputSchema"] = tool.input_schema();
            if let Some(output) = tool.output_schema() {
                descriptor["outputSchema"] = output;
            }
            if let Some(annotations) = tool.annotations() {
                descriptor["annotations"] = annotations;
            }
            match tools
                .iter()
                .position(|existing| existing["name"] == descriptor["name"])
            {
                Some(index) => tools[index] = descriptor,
                None => tools.push(descriptor),
            }
        }
    }

    /// Java's `McpResourceUpdateBridge` as a module-change listener: each changed module updates
    /// `protean://modules` and `protean://modules/{id}/versions` for their subscribers. Java also
    /// updates `.../source`, a resource Protrus does not have (§4). The notifications go out in
    /// order from a task on the current Tokio runtime, so the listener never blocks the caller.
    pub fn resource_update_bridge(
        self: &std::sync::Arc<Self>,
    ) -> impl Fn(&str) + Send + Sync + 'static {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<String>();
        let store = self.clone();
        tokio::spawn(async move {
            while let Some(module_id) = receiver.recv().await {
                store.notify_resource_updated("protean://modules").await;
                store
                    .notify_resource_updated(&format!("protean://modules/{module_id}/versions"))
                    .await;
            }
        });
        move |module_id: &str| {
            let _ = sender.send(module_id.to_owned());
        }
    }
}

/// Runs a registered tool in Java's `callTool` order: authorization, then the call. `Err` is a
/// protocol-level `INVALID_ARGUMENT`.
pub(super) fn call_registered_tool(
    tool: &dyn McpTool,
    authorizer: &dyn super::ControlAuthorizer,
    context: &McpCallContext,
    arguments: Option<&Value>,
) -> Result<Value, String> {
    // Java substitutes `{}` for absent or null arguments.
    let empty = json!({});
    let arguments = arguments.unwrap_or(&empty);
    let action = tool.action();
    if let Err(reason) = authorizer.authorize(
        context.principal.as_ref(),
        action,
        tool.target_module_id(arguments).as_deref(),
    ) {
        let reason = if reason.is_empty() {
            "authorizer denied".to_owned()
        } else {
            reason
        };
        return Ok(super::mcp_tool_problem(
            "PERMISSION_DENIED",
            &reason,
            json!({"action": action.java_name(), "tool": tool.name()}),
        ));
    }
    match tool.call(arguments, context) {
        McpToolOutcome::Result(result) => Ok(result),
        McpToolOutcome::Problem {
            code,
            detail,
            extensions,
        } => Ok(super::mcp_tool_problem(&code, &detail, extensions)),
        McpToolOutcome::Failure(text) => Ok(super::mcp_tool_error(&text)),
        McpToolOutcome::InvalidParams(detail) => Err(detail),
    }
}

/// Protean's `McpCancellation`: set by `notifications/cancelled`, observed at the next progress
/// checkpoint.
#[derive(Default)]
pub struct McpCancellation {
    reason: std::sync::Mutex<Option<String>>,
}

impl McpCancellation {
    pub fn cancel(&self, reason: &str) {
        *self
            .reason
            .lock()
            .expect("cancellation lock is not poisoned") = Some(reason.to_owned());
    }

    pub fn is_cancelled(&self) -> bool {
        self.reason
            .lock()
            .expect("cancellation lock is not poisoned")
            .is_some()
    }

    /// `throwIfCancelled`'s message: `Request cancelled: <reason>`.
    fn check(&self) -> Result<(), String> {
        match &*self
            .reason
            .lock()
            .expect("cancellation lock is not poisoned")
        {
            Some(reason) => Err(format!("Request cancelled: {reason}")),
            None => Ok(()),
        }
    }
}

/// One request's progress sink: `notifications/progress` on the request's own stream when the
/// call carried `_meta.progressToken`, guarded by the request's cancellation as Java's
/// dispatcher wraps the sink.
pub struct McpProgress {
    stream: Option<(Value, tokio::sync::mpsc::UnboundedSender<Value>)>,
    step: std::sync::atomic::AtomicU64,
    pub(super) cancellation: std::sync::Arc<McpCancellation>,
}

impl McpProgress {
    pub(super) fn new(stream: Option<(Value, tokio::sync::mpsc::UnboundedSender<Value>)>) -> Self {
        Self {
            stream,
            step: std::sync::atomic::AtomicU64::new(0),
            cancellation: std::sync::Arc::default(),
        }
    }

    /// `ProgressSink.report(current, total, message)`: `total` is sent only when positive.
    pub fn report(&self, current: u64, total: u64, message: Option<&str>) -> Result<(), String> {
        self.cancellation.check()?;
        if let Some((token, sender)) = &self.stream {
            let mut params = json!({"progressToken": token, "progress": current});
            if total > 0 {
                params["total"] = json!(total);
            }
            if let Some(message) = message {
                params["message"] = json!(message);
            }
            let _ = sender.send(json!({
                "jsonrpc": "2.0",
                "method": "notifications/progress",
                "params": params
            }));
        }
        Ok(())
    }

    /// The deploy tools' stage counter: Java's `report(++step, 0, stage)`.
    fn stage(&self, stage: &str) -> Result<(), String> {
        let step = self.step.fetch_add(1, Ordering::SeqCst) + 1;
        self.report(step, 0, Some(stage))
    }
}

impl protrus_gate::DeployProgress for McpProgress {
    fn checkpoint(&self, stage: &str) -> Result<(), String> {
        self.stage(stage)
    }
    fn report(&self, stage: &str) {
        let step = self.step.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some((token, sender)) = &self.stream {
            let _ = sender.send(json!({
                "jsonrpc": "2.0",
                "method": "notifications/progress",
                "params": {"progressToken": token, "progress": step, "message": stage}
            }));
        }
    }
}

/// Java's in-flight key: the session id (or `null`) and the request id as text.
fn inflight_key(session_id: Option<&str>, request_id: &str) -> String {
    format!("{}|{request_id}", session_id.unwrap_or("null"))
}

impl McpSessionStore {
    /// Registers a request that has an id, so `notifications/cancelled` can reach it.
    pub(super) fn begin_request(
        &self,
        session_id: Option<&str>,
        request_id: &Value,
        cancellation: std::sync::Arc<McpCancellation>,
    ) -> Option<String> {
        let key = inflight_key(session_id, &jackson_text(request_id)?);
        self.inflight
            .lock()
            .expect("MCP in-flight lock is not poisoned")
            .insert(key.clone(), cancellation);
        Some(key)
    }

    pub(super) fn end_request(&self, key: Option<String>) {
        if let Some(key) = key {
            self.inflight
                .lock()
                .expect("MCP in-flight lock is not poisoned")
                .remove(&key);
        }
    }

    /// `notifications/cancelled`: cancels the session's in-flight request with that id. An
    /// unknown or finished id is ignored.
    pub(super) fn cancel_request(&self, session_id: Option<&str>, params: Option<&Value>) {
        let Some(request_id) = params
            .and_then(|params| params.get("requestId"))
            .filter(|id| !id.is_null())
            .and_then(jackson_text)
        else {
            return;
        };
        let reason = params
            .and_then(|params| params.get("reason"))
            .and_then(jackson_text)
            .unwrap_or_else(|| "client cancelled".into());
        if let Some(cancellation) = self
            .inflight
            .lock()
            .expect("MCP in-flight lock is not poisoned")
            .get(&inflight_key(session_id, &request_id))
        {
            cancellation.cancel(&reason);
        }
    }
}

impl McpSessionStore {
    /// `mcp.strict-schema` (LIVE, default off): full JSON Schema checks of tool input and output.
    pub fn strict_schema(&self) -> bool {
        self.strict_schema.load(Ordering::SeqCst)
    }

    pub fn set_strict_schema(&self, strict: bool) {
        self.strict_schema.store(strict, Ordering::SeqCst);
    }
}

/// Every message of validating `instance` against `schema` (draft 2020-12, as Java's networknt
/// validator), or the reason the schema itself does not compile.
pub(super) fn schema_violations(schema: &Value, instance: &Value) -> Vec<String> {
    match jsonschema::draft202012::new(schema) {
        Ok(validator) => validator
            .iter_errors(instance)
            // Java's networknt messages lead with the JSON path of the offending value.
            .map(|error| {
                format!(
                    "${}: {error}",
                    error.instance_path().as_str().replace('/', ".")
                )
            })
            .collect(),
        Err(error) => vec![format!("invalid schema: {error}")],
    }
}

/// Strict mode's input check: the arguments (`{}` when absent or null, as Java substitutes)
/// against the tool's `inputSchema`, violations joined by `; `.
pub(super) fn input_schema_violations(tool: &Value, arguments: Option<&Value>) -> Option<String> {
    let schema = tool.get("inputSchema")?;
    let empty = json!({});
    let arguments = arguments
        .filter(|arguments| !arguments.is_null())
        .unwrap_or(&empty);
    let violations = schema_violations(schema, arguments);
    (!violations.is_empty()).then(|| violations.join("; "))
}

/// Java's `outputSchemaViolation`, or under strict mode a full validation: a successful result of
/// a tool that declares `outputSchema` must carry an object `structuredContent` that conforms.
pub(super) fn output_schema_violation(
    tool: &Value,
    structured: Option<&Value>,
    strict: bool,
) -> Option<String> {
    let schema = tool.get("outputSchema")?;
    let Some(structured) = structured.filter(|structured| structured.is_object()) else {
        return Some("structuredContent missing or not an object (outputSchema declared)".into());
    };
    if strict {
        let violations = schema_violations(schema, structured);
        return (!violations.is_empty()).then(|| violations.join("; "));
    }
    schema
        .get("required")
        .and_then(Value::as_array)?
        .iter()
        .map(|field| jackson_text(field).unwrap_or_default())
        .find(|field| structured.get(field).is_none())
        .map(|field| format!("missing required field: {field}"))
}
