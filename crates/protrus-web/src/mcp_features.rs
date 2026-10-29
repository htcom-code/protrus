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
